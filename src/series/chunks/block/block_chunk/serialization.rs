//! Persisting a [`BlockChunk`], to the wire and to an RDB file.
//!
//! Both formats carry the same thing: the two encoded columns verbatim, the block metadata
//! a reader would otherwise have to decode a column to recover, and the append buffer's
//! pending writes one by one. Neither re-encodes anything - a chunk is saved as it sits, so
//! a save costs no compression work and a load hands back the same two tiers.
//!
//! What a payload cannot be trusted about is its envelope, so a load verifies its structural
//! invariants without decoding its columns: bounded counts, present and ordered metadata, and
//! ordered pending writes. Column codecs validate their bytes when a reader first opens them.

use super::{BlockChunk, DeltaOp};
use crate::common::encoding::{
    try_read_byte_slice, try_read_f64_le, try_read_signed_varint, try_read_u8, try_read_uvarint,
    write_byte_slice, write_f64_le, write_signed_varint, write_u8, write_uvarint,
};
use crate::common::rdb::{
    RdbSerializable, rdb_load_len, rdb_load_string, rdb_load_u8, rdb_load_usize, rdb_save_string,
    rdb_save_u8, rdb_save_usize,
};
use crate::common::{SAMPLE_SIZE, Timestamp};
use crate::error::{TsdbError, TsdbResult};
use crate::series::chunks::block::types::{DoubleCodec, TimestampCodec};
use crate::series::chunks::chunk::MAX_CHUNK_SIZE;
use valkey_module::{RedisModuleIO, ValkeyError, ValkeyResult, raw};

/// Tag bytes for pending writes persisted alongside the encoded block.
const PENDING_UPDATE: u8 = 1;
const PENDING_TOMBSTONE: u8 = 2;

/// Upper bound on pending writes declared by a serialized payload.
///
/// Interior deletes become tombstones without flushing, so the chunk's sample budget,
/// rather than the append-buffer threshold, is the only safe bound.
const MAX_PENDING_WRITES: usize = MAX_CHUNK_SIZE / SAMPLE_SIZE;

/// Slack above [`MAX_CHUNK_SIZE`] a persisted budget may claim.
///
/// The configured ceiling is exactly `MAX_CHUNK_SIZE`, but a chunk built at the limit
/// can record a budget rounded up to alignment or padded by codec overhead, so a load
/// accepts budgets up to a small percentage over the ceiling rather than rejecting a
/// chunk that was legitimately persisted at the cap.
const MAX_SIZE_OVER_ALLOCATION_SLACK: usize = MAX_CHUNK_SIZE / 100;

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    /// Checks the persisted envelope without decoding the compressed columns.
    ///
    /// A complete decode would prove that catalog metadata exactly matches the columns, but
    /// would put a chunk-sized latency spike on every load. The persisted metadata is written
    /// atomically by this module, so loading verifies the inexpensive structural conditions
    /// here and leaves codec-byte validation to the first operation that reads a column.
    fn validate_loaded_state(&self) -> TsdbResult<()> {
        if self.max_size > MAX_CHUNK_SIZE + MAX_SIZE_OVER_ALLOCATION_SLACK {
            return Err(TsdbError::ChunkDecoding);
        }
        if self.buffer.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
            return Err(TsdbError::ChunkDecoding);
        }
        if self.shadowed_count > self.buffer.len() || self.shadowed_count > self.compressed_len {
            return Err(TsdbError::ChunkDecoding);
        }

        if self.compressed_len == 0 {
            if !self.encoded_timestamps.is_empty()
                || !self.encoded_values.is_empty()
                || self.compressed_first_timestamp.is_some()
                || self.compressed_last_timestamp.is_some()
                || self.compressed_last_value.is_some()
                || self.shadowed_count != 0
            {
                return Err(TsdbError::ChunkDecoding);
            }
            return Ok(());
        }

        let (Some(first), Some(last), Some(_)) = (
            self.compressed_first_timestamp,
            self.compressed_last_timestamp,
            self.compressed_last_value,
        ) else {
            return Err(TsdbError::ChunkDecoding);
        };
        if self.encoded_timestamps.is_empty()
            || self.encoded_values.is_empty()
            || first > last
            || self.buffer.iter().any(|(timestamp, operation)| {
                matches!(operation, DeltaOp::Tombstone) && (*timestamp < first || *timestamp > last)
            })
        {
            return Err(TsdbError::ChunkDecoding);
        }

        Ok(())
    }

    /// The cached bounds and last value of a non-empty compressed block.
    ///
    /// Only two writers touch these fields: clearing sets all three to `None` alongside a
    /// zero `compressed_len`, and committing encoded columns fills all three from the same
    /// non-empty slices. A non-zero `compressed_len` therefore means all three are present,
    /// which is what lets both payload formats write them unconditionally rather than
    /// reserving a sentinel a real timestamp or value could collide with. Both formats
    /// persist the tuple in the same order - first, then last, then value - so a reader of
    /// either format reads the fields in struct order.
    fn compressed_metadata(&self) -> (Timestamp, Timestamp, f64) {
        debug_assert_ne!(self.compressed_len, 0);
        let (Some(first), Some(last), Some(last_value)) = (
            self.compressed_first_timestamp,
            self.compressed_last_timestamp,
            self.compressed_last_value,
        ) else {
            unreachable!("a non-empty compressed block has cached bounds and a last value")
        };
        (first, last, last_value)
    }

    /// Appends the encoded columns and pending writes to the wire payload.
    pub(crate) fn serialize(&self, dest: &mut Vec<u8>) {
        write_uvarint(dest, self.max_size as u64);
        write_uvarint(dest, self.compressed_len as u64);
        write_uvarint(dest, self.shadowed_count as u64);

        write_byte_slice(dest, self.timestamp_codec.id().as_bytes());
        write_byte_slice(dest, &self.encoded_timestamps);

        write_byte_slice(dest, self.double_codec.id().as_bytes());
        write_byte_slice(dest, &self.encoded_values);

        if self.compressed_len != 0 {
            let (first, last, last_value) = self.compressed_metadata();
            write_signed_varint(dest, first);
            write_signed_varint(dest, last);
            write_f64_le(dest, last_value);
        }

        write_uvarint(dest, self.buffer.len() as u64);
        for (timestamp, operation) in &self.buffer {
            write_signed_varint(dest, *timestamp);
            match operation {
                DeltaOp::Update(value) => {
                    write_u8(dest, PENDING_UPDATE);
                    write_f64_le(dest, *value);
                }
                DeltaOp::Tombstone => write_u8(dest, PENDING_TOMBSTONE),
            }
        }
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    /// Decodes an chunk written by [`serialize`](Self::serialize).
    pub(crate) fn deserialize(buf: &[u8]) -> TsdbResult<Self> {
        let mut buf = buf;

        let double_codec = D::default();
        let timestamp_codec = T::default();

        let max_size = try_read_uvarint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)? as usize;
        let compressed_len =
            try_read_uvarint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)? as usize;
        let shadowed_count =
            try_read_uvarint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)? as usize;

        let timestamp_codec_id =
            try_read_byte_slice(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;

        if timestamp_codec_id != timestamp_codec.id().as_bytes() {
            return Err(TsdbError::ChunkDecoding);
        }
        let encoded_timestamps = try_read_byte_slice(&mut buf)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .to_vec();

        let double_codec_id =
            try_read_byte_slice(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;
        if double_codec_id != double_codec.id().as_bytes() {
            return Err(TsdbError::ChunkDecoding);
        }
        let encoded_values = try_read_byte_slice(&mut buf)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .to_vec();

        let (compressed_first_timestamp, compressed_last_timestamp, compressed_last_value) =
            if compressed_len == 0 {
                (None, None, None)
            } else {
                let first =
                    try_read_signed_varint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;
                let last =
                    try_read_signed_varint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;
                let value = try_read_f64_le(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;
                (Some(first), Some(last), Some(value))
            };

        let count = try_read_uvarint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)? as usize;
        if count > MAX_PENDING_WRITES || shadowed_count > count || shadowed_count > compressed_len {
            return Err(TsdbError::ChunkDecoding);
        }

        let mut buffer = Vec::with_capacity(count);
        for _ in 0..count {
            let timestamp =
                try_read_signed_varint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;
            let operation = match try_read_u8(&mut buf).map_err(|_| TsdbError::ChunkDecoding)? {
                PENDING_UPDATE => DeltaOp::Update(
                    try_read_f64_le(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?,
                ),
                PENDING_TOMBSTONE => DeltaOp::Tombstone,
                _ => return Err(TsdbError::ChunkDecoding),
            };
            buffer.push((timestamp, operation));
        }

        if !buf.is_empty() {
            return Err(TsdbError::ChunkDecoding);
        }

        let mut chunk = Self::with_codecs(double_codec, timestamp_codec, max_size);
        chunk.compressed_len = compressed_len;
        chunk.compressed_last_timestamp = compressed_last_timestamp;
        chunk.compressed_first_timestamp = compressed_first_timestamp;
        chunk.compressed_last_value = compressed_last_value;
        chunk.encoded_timestamps = encoded_timestamps;
        chunk.encoded_values = encoded_values;
        chunk.buffer = buffer;
        chunk.shadowed_count = shadowed_count;

        chunk.validate_loaded_state()?;
        Ok(chunk)
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> RdbSerializable for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    fn rdb_save(&self, rdb: *mut RedisModuleIO) {
        rdb_save_usize(rdb, self.max_size);
        rdb_save_usize(rdb, self.compressed_len);
        rdb_save_usize(rdb, self.shadowed_count);

        rdb_save_string(rdb, self.timestamp_codec.id());
        raw::save_slice(rdb, &self.encoded_timestamps);

        rdb_save_string(rdb, self.double_codec.id());
        raw::save_slice(rdb, &self.encoded_values);

        if self.compressed_len != 0 {
            let (first, last, last_value) = self.compressed_metadata();
            raw::save_signed(rdb, first);
            raw::save_signed(rdb, last);
            raw::save_double(rdb, last_value);
        }

        rdb_save_usize(rdb, self.buffer.len());
        for (timestamp, operation) in &self.buffer {
            raw::save_signed(rdb, *timestamp);
            match operation {
                DeltaOp::Update(value) => {
                    rdb_save_u8(rdb, PENDING_UPDATE);
                    raw::save_double(rdb, *value);
                }
                DeltaOp::Tombstone => rdb_save_u8(rdb, PENDING_TOMBSTONE),
            }
        }
    }

    fn rdb_load(rdb: *mut RedisModuleIO) -> ValkeyResult<Self> {
        let double_codec = D::default();
        let timestamp_codec = T::default();

        let max_size = rdb_load_usize(rdb)?;
        let compressed_len = rdb_load_usize(rdb)?;
        let shadowed_count = rdb_load_usize(rdb)?;

        let timestamp_codec_id = rdb_load_string(rdb)?;
        if timestamp_codec_id != timestamp_codec.id() {
            return Err(ValkeyError::String(format!(
                "TSDB: BlockChunk timestamp codec mismatch: expected {}, found {timestamp_codec_id}",
                timestamp_codec.id()
            )));
        }
        let encoded_timestamps = raw::load_string_buffer(rdb)?.as_ref().to_vec();

        let double_codec_id = rdb_load_string(rdb)?;
        if double_codec_id != double_codec.id() {
            return Err(ValkeyError::String(format!(
                "TSDB: BlockChunk double codec mismatch: expected {}, found {double_codec_id}",
                double_codec.id(),
            )));
        }
        let encoded_values = raw::load_string_buffer(rdb)?.as_ref().to_vec();

        let (compressed_first_timestamp, compressed_last_timestamp, compressed_last_value) =
            if compressed_len == 0 {
                (None, None, None)
            } else {
                let first = raw::load_signed(rdb)?;
                let last = raw::load_signed(rdb)?;
                let value = raw::load_double(rdb)?;
                (Some(first), Some(last), Some(value))
            };

        let count = rdb_load_len(rdb, MAX_PENDING_WRITES)?;
        if shadowed_count > count || shadowed_count > compressed_len {
            return Err(ValkeyError::String(
                "TSDB: BlockChunk shadowed count is invalid".to_owned(),
            ));
        }
        let mut buffer = Vec::with_capacity(count);
        for _ in 0..count {
            let timestamp = raw::load_signed(rdb)?;
            let operation = match rdb_load_u8(rdb)? {
                PENDING_UPDATE => DeltaOp::Update(raw::load_double(rdb)?),
                PENDING_TOMBSTONE => DeltaOp::Tombstone,
                tag => {
                    return Err(ValkeyError::String(format!(
                        "TSDB: invalid pending write tag in block chunk: {tag}"
                    )));
                }
            };
            buffer.push((timestamp, operation));
        }

        let mut chunk = Self::with_codecs(double_codec, timestamp_codec, max_size);
        chunk.compressed_len = compressed_len;
        chunk.compressed_last_timestamp = compressed_last_timestamp;
        chunk.compressed_first_timestamp = compressed_first_timestamp;
        chunk.compressed_last_value = compressed_last_value;
        chunk.encoded_timestamps = encoded_timestamps;
        chunk.encoded_values = encoded_values;
        chunk.buffer = buffer;
        chunk.shadowed_count = shadowed_count;

        chunk
            .validate_loaded_state()
            .map_err(|_| ValkeyError::String("TSDB: invalid block chunk payload".to_owned()))?;
        Ok(chunk)
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{SERIES, flushed};
    use super::super::{BlockChunk, DeltaOp};
    use super::{MAX_PENDING_WRITES, MAX_SIZE_OVER_ALLOCATION_SLACK};
    use crate::common::Sample;
    use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
    use crate::series::DuplicatePolicy;
    use crate::series::chunks::block::test_codecs::{CountingTimestampCodec, RawDoubleCodec};
    use crate::series::chunks::chunk::MAX_CHUNK_SIZE;
    use crate::series::chunks::pco::PcoChunk;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn serialization_round_trips_compressed_metadata_and_pending_writes() {
        let compressed_last_value = f64::from_bits(0x7ff8_0000_0000_0042);
        let mut chunk = BlockChunk::<RawDoubleCodec, 4>::new();
        for sample in [
            Sample::new(10, 1.0),
            Sample::new(20, f64::NEG_INFINITY),
            Sample::new(30, -0.0),
            Sample::new(40, compressed_last_value),
        ] {
            chunk.add_sample_inner(sample).unwrap();
        }
        // This remains pending, so the round trip covers both storage tiers.
        chunk
            .add_sample_inner(Sample::new(50, f64::MIN_POSITIVE))
            .unwrap();
        assert!(chunk.delete_sample(20).unwrap());
        assert_eq!(chunk.shadowed_count, 1);

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);
        let decoded = BlockChunk::<RawDoubleCodec, 4>::deserialize(&encoded).unwrap();

        assert_eq!(decoded.compressed_len, chunk.compressed_len);
        assert_eq!(
            decoded.compressed_first_timestamp,
            chunk.compressed_first_timestamp
        );
        assert_eq!(
            decoded.compressed_last_timestamp,
            chunk.compressed_last_timestamp
        );
        assert_eq!(
            decoded.compressed_last_value.map(f64::to_bits),
            chunk.compressed_last_value.map(f64::to_bits)
        );
        assert_eq!(decoded.shadowed_count, chunk.shadowed_count);
        assert_eq!(decoded.pending(), chunk.pending());
        assert_eq!(
            decoded
                .iter()
                .unwrap()
                .map(|sample| (sample.timestamp, sample.value.to_bits()))
                .collect::<Vec<_>>(),
            chunk
                .iter()
                .unwrap()
                .map(|sample| (sample.timestamp, sample.value.to_bits()))
                .collect::<Vec<_>>()
        );
    }

    /// A single-sample block puts the sentinel timestamp in the `last` slot as well.
    #[test]
    fn serialization_round_trips_a_lone_sample_at_the_former_sentinel_timestamp() {
        let chunk = flushed(&[Sample::new(i64::MIN, 7.0)]);

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);
        let decoded = BlockChunk::<RawDoubleCodec, 16>::deserialize(&encoded).unwrap();

        assert_eq!(decoded.compressed_first_timestamp, Some(i64::MIN));
        assert_eq!(decoded.compressed_last_timestamp, Some(i64::MIN));
        assert_eq!(decoded.samples().unwrap(), [Sample::new(i64::MIN, 7.0)]);
    }

    #[test]
    fn deserialization_rejects_a_truncated_payload() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);
        encoded.truncate(encoded.len() - 1);

        assert!(BlockChunk::<RawDoubleCodec, 2>::deserialize(&encoded).is_err());
    }

    #[test]
    fn deserialization_rejects_unordered_pending_writes() {
        let mut chunk = flushed(&SERIES);
        chunk.buffer = vec![(50, DeltaOp::Update(5.0)), (40, DeltaOp::Update(4.0))];

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);

        assert!(BlockChunk::<RawDoubleCodec, 16>::deserialize(&encoded).is_err());
    }

    #[test]
    fn deserialization_rejects_a_shadow_count_larger_than_the_pending_buffer() {
        let mut chunk = flushed(&SERIES);
        chunk
            .upsert_sample_inner(Sample::new(20, 99.0), DuplicatePolicy::KeepLast)
            .unwrap();
        chunk.shadowed_count = 2;

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);

        assert!(BlockChunk::<RawDoubleCodec, 16>::deserialize(&encoded).is_err());
    }

    #[test]
    fn deserialization_rejects_a_tombstone_without_a_compressed_sample() {
        let mut chunk = flushed(&SERIES);
        chunk.buffer = vec![(50, DeltaOp::Tombstone)];

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);

        assert!(BlockChunk::<RawDoubleCodec, 16>::deserialize(&encoded).is_err());
    }

    #[test]
    fn deserialization_rejects_inverted_cached_timestamp_bounds() {
        let mut chunk = flushed(&SERIES);
        chunk.compressed_first_timestamp = Some(999);

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);

        assert!(BlockChunk::<RawDoubleCodec, 16>::deserialize(&encoded).is_err());
    }

    #[test]
    fn deserialization_accepts_a_budget_within_the_over_allocation_slack() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::with_max_size(
            MAX_CHUNK_SIZE + MAX_SIZE_OVER_ALLOCATION_SLACK,
        );
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);

        assert!(BlockChunk::<RawDoubleCodec, 2>::deserialize(&encoded).is_ok());
    }

    #[test]
    fn deserialization_rejects_a_budget_beyond_the_over_allocation_slack() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::with_max_size(
            MAX_CHUNK_SIZE + MAX_SIZE_OVER_ALLOCATION_SLACK + 1,
        );
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);

        assert!(BlockChunk::<RawDoubleCodec, 2>::deserialize(&encoded).is_err());
    }

    #[test]
    fn load_validation_does_not_decode_compressed_columns() {
        let decoded = Arc::new(AtomicUsize::new(0));
        let mut chunk = BlockChunk::<RawDoubleCodec, 16, CountingTimestampCodec>::with_codecs(
            RawDoubleCodec,
            CountingTimestampCodec::new(Arc::clone(&decoded)),
            DEFAULT_CHUNK_SIZE_BYTES,
        );
        chunk.set_data(&SERIES).unwrap();
        decoded.store(0, Ordering::Relaxed);

        chunk.validate_loaded_state().unwrap();

        assert_eq!(decoded.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn pco_constant_chunk_larger_than_the_pending_write_limit_round_trips() {
        let samples = (0..=MAX_PENDING_WRITES)
            .map(|index| Sample::new(index as i64, 1.0))
            .collect::<Vec<_>>();
        let mut chunk = PcoChunk::with_max_size(MAX_CHUNK_SIZE);
        chunk.set_data(&samples).unwrap();
        assert!(chunk.compressed_len > MAX_PENDING_WRITES);

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);

        assert!(PcoChunk::deserialize(&encoded).is_ok());
    }

    #[test]
    fn a_shadowing_write_survives_a_round_trip_and_a_later_delete() {
        let mut chunk = flushed(&SERIES);
        chunk
            .upsert_sample_inner(Sample::new(20, 99.0), DuplicatePolicy::KeepLast)
            .unwrap();
        assert_eq!(chunk.shadowed_count, 1);

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);
        let mut decoded = BlockChunk::<RawDoubleCodec, 16>::deserialize(&encoded).unwrap();

        assert_eq!(decoded.shadowed_count, 1);
        assert_eq!(decoded.pending(), chunk.pending());
        assert_eq!(decoded.samples().unwrap(), chunk.samples().unwrap());

        assert!(decoded.delete_sample(20).unwrap());
        assert_eq!(decoded.len(), SERIES.len() - 1);
        assert_eq!(
            decoded.samples().unwrap(),
            [
                Sample::new(10, 1.0),
                Sample::new(30, 3.0),
                Sample::new(40, 4.0)
            ]
        );
    }
}
