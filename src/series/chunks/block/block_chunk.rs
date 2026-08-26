//! A [`Chunk`] backed by a pair of block codecs.
//!
//! Block codecs compress a whole column at once rather than a sample at a time, so they
//! cannot absorb an append in place the way the XOR encodings do. [`BlockChunkAdapter`]
//! bridges that gap - it buffers writes and re-encodes on flush - and `BlockChunk` wraps
//! it in the chunk contract the series layer expects: byte-budgeted capacity, splitting,
//! and persistence.

use super::block_adapter::{BlockChunkAdapter, DeltaOp};
use super::delta_for_codec::DeltaForCodec;
use super::double_codec::DoubleCodec;
use super::timestamp_codec::TimestampCodec;
use crate::common::encoding::{
    try_read_byte_slice, try_read_f64_le, try_read_signed_varint, try_read_u8, try_read_uvarint,
    write_byte_slice, write_f64_le, write_signed_varint, write_u8, write_uvarint,
};
use crate::common::rdb::{rdb_load_len, rdb_load_u8, rdb_load_usize, rdb_save_u8, rdb_save_usize};
use crate::common::{SAMPLE_SIZE, Sample, Timestamp};
use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
use crate::error::{TsdbError, TsdbResult};
use crate::series::chunks::chunk::{Chunk, ChunkOps, MAX_CHUNK_SIZE, MIN_SAMPLES_FOR_BPS_ESTIMATE};
use crate::series::{DuplicatePolicy, SampleAddResult};
use valkey_module::digest::Digest;
use valkey_module::{RedisModuleIO, ValkeyError, ValkeyResult, raw};

/// Appends buffered before the block is re-encoded.
///
/// Every flush re-encodes the whole block, so this trades write amplification against how
/// much of the chunk is left sitting uncompressed between flushes.
pub const DEFAULT_APPEND_BUFFER_SIZE: usize = 128;

/// Tag bytes for the pending writes carried alongside the encoded block.
const PENDING_UPDATE: u8 = 1;
const PENDING_TOMBSTONE: u8 = 2;

/// A chunk whose samples are stored as two independently compressed columns.
///
/// `D` compresses the values, `T` the timestamps. `T` defaults to [`DeltaForCodec`], so
/// naming a value codec is enough: `BlockChunk::<MyCodec>::new()`. The alternative,
/// [`DeltaBitpackCodec`](super::timestamp_codec::DeltaBitpackCodec), sizes one bit width
/// for the whole block - cheaper to decode, but a single outage in the cadence widens
/// every gap, so it only wins where gaps carry no structure at all.
/// `APPEND_BUFFER_SIZE` is how many appends accumulate before the block is re-encoded.
#[derive(Debug, Clone)]
pub struct BlockChunk<
    D,
    const APPEND_BUFFER_SIZE: usize = DEFAULT_APPEND_BUFFER_SIZE,
    T = DeltaForCodec,
> {
    adapter: BlockChunkAdapter<D, APPEND_BUFFER_SIZE, T>,
    max_size: usize,
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> Default for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    fn default() -> Self {
        Self::with_max_size(DEFAULT_CHUNK_SIZE_BYTES)
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_size(max_size: usize) -> Self {
        Self::with_codecs(D::default(), T::default(), max_size)
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    pub fn with_codecs(double_codec: D, timestamp_codec: T, max_size: usize) -> Self {
        Self {
            adapter: BlockChunkAdapter::with_codecs(double_codec, timestamp_codec),
            max_size,
        }
    }

    /// Iterates every sample in ascending timestamp order.
    ///
    /// Unlike the streaming encodings this can fail: the encoded columns are validated
    /// when the iterator is built, so a corrupt block is reported once here rather than
    /// per sample.
    pub fn iter(&self) -> TsdbResult<impl Iterator<Item = Sample> + '_> {
        self.adapter.iter()
    }

    pub fn range_iter(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> TsdbResult<impl Iterator<Item = Sample> + '_> {
        Ok(self
            .adapter
            .iter()?
            .skip_while(move |sample| sample.timestamp < start)
            .take_while(move |sample| sample.timestamp <= end))
    }

    /// Bytes the stored samples occupy: the encoded columns plus the pending writes.
    ///
    /// This is the figure [`max_size`](ChunkOps::max_size) budgets against. It excludes
    /// capacity the append buffer has reserved but not used, which
    /// [`memory_usage`](Self::memory_usage) does account for.
    pub fn data_size(&self) -> usize {
        self.adapter.data_size()
    }

    pub fn memory_usage(&self) -> usize {
        size_of::<Self>() + self.data_size()
    }

    /// Ratio of the samples' raw footprint to what this chunk actually occupies.
    pub fn compression_ratio(&self) -> f64 {
        let compressed_size = self.data_size();
        if self.is_empty() || compressed_size == 0 {
            return 0.0;
        }
        (self.len() * SAMPLE_SIZE) as f64 / compressed_size as f64
    }

    /// Bytes still available before the chunk reports itself full.
    pub fn remaining_capacity(&self) -> usize {
        self.max_size.saturating_sub(self.data_size())
    }

    /// Estimated number of samples the remaining capacity still holds.
    ///
    /// Rests on [`bytes_per_sample`](ChunkOps::bytes_per_sample), so it is only meaningful
    /// once the chunk carries enough samples for that estimate to have settled.
    pub fn remaining_samples(&self) -> usize {
        if self.is_empty() {
            return 0;
        }
        self.remaining_capacity() / self.bytes_per_sample()
    }

    /// Removes the sample at `timestamp`, reporting whether one was there to remove.
    pub fn delete_sample(&mut self, timestamp: Timestamp) -> TsdbResult<bool> {
        self.adapter.delete_sample(timestamp)
    }

    /// Folds the append buffer in once it takes up too much of the chunk's byte budget.
    ///
    /// `APPEND_BUFFER_SIZE` bounds the buffer in samples, which is the right unit for
    /// amortizing rebuilds but says nothing about the budget the buffer is spending: a
    /// pending write is an uncompressed entry, so on a small chunk a sample-count bound
    /// alone would let pending writes crowd out the encoded block they exist to amortize,
    /// and the chunk would report itself full while holding very few samples. This is the
    /// budget-relative bound underneath it - whichever binds first wins.
    fn flush_if_buffer_is_costly(&mut self) -> TsdbResult<()> {
        if self.adapter.buffered_size() > self.max_size / 4 {
            self.adapter.flush()?;
        }
        Ok(())
    }

    fn serialize_pending(&self, dest: &mut Vec<u8>) {
        let pending = self.adapter.pending();
        write_uvarint(dest, pending.len() as u64);
        for (timestamp, operation) in pending {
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

    fn deserialize_pending(buf: &mut &[u8]) -> TsdbResult<Vec<(Timestamp, DeltaOp)>> {
        let count = try_read_uvarint(buf).map_err(|_| TsdbError::ChunkDecoding)? as usize;
        if count > MAX_PENDING_WRITES {
            return Err(TsdbError::ChunkDecoding);
        }

        let mut pending = Vec::with_capacity(count);
        for _ in 0..count {
            let timestamp = try_read_signed_varint(buf).map_err(|_| TsdbError::ChunkDecoding)?;
            let operation = match try_read_u8(buf).map_err(|_| TsdbError::ChunkDecoding)? {
                PENDING_UPDATE => {
                    DeltaOp::Update(try_read_f64_le(buf).map_err(|_| TsdbError::ChunkDecoding)?)
                }
                PENDING_TOMBSTONE => DeltaOp::Tombstone,
                _ => return Err(TsdbError::ChunkDecoding),
            };
            pending.push((timestamp, operation));
        }
        Ok(pending)
    }
}

/// Upper bound on the pending writes a serialized chunk may declare.
///
/// The buffer flushes at `APPEND_BUFFER_SIZE` appends, but interior deletes tombstone
/// without flushing, so the live bound is the chunk's own sample budget rather than the
/// append threshold. This only exists to keep a corrupt length from driving an allocation.
const MAX_PENDING_WRITES: usize = MAX_CHUNK_SIZE / SAMPLE_SIZE;

impl<D, const APPEND_BUFFER_SIZE: usize, T> ChunkOps for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    fn first_timestamp(&self) -> Timestamp {
        self.adapter.first_timestamp().unwrap_or(0)
    }

    fn last_timestamp(&self) -> Timestamp {
        self.adapter.last_timestamp().unwrap_or(0)
    }

    fn len(&self) -> usize {
        self.adapter.len()
    }

    fn is_empty(&self) -> bool {
        self.adapter.is_empty()
    }

    fn last_value(&self) -> f64 {
        self.adapter.last_value().unwrap_or(0.0)
    }

    fn size(&self) -> usize {
        self.data_size()
    }

    fn max_size(&self) -> usize {
        self.max_size
    }

    fn remove_range(&mut self, start_ts: Timestamp, end_ts: Timestamp) -> TsdbResult<usize> {
        self.adapter.remove_range(start_ts, end_ts)
    }

    fn add_sample(&mut self, sample: &Sample) -> TsdbResult<()> {
        self.adapter.add_sample(*sample)?;
        self.flush_if_buffer_is_costly()
    }

    fn get_range(&self, start: Timestamp, end: Timestamp) -> TsdbResult<Vec<Sample>> {
        self.adapter.get_range(start, end)
    }

    fn upsert_sample(&mut self, sample: Sample, dp_policy: DuplicatePolicy) -> TsdbResult<usize> {
        self.adapter.upsert_sample(sample, dp_policy)?;
        self.flush_if_buffer_is_costly()?;
        // The series layer subtracts the pre-upsert length from this to learn whether the
        // sample was new, so it has to be the resulting total, not the delta.
        Ok(self.len())
    }

    fn merge_samples(
        &mut self,
        samples: &[Sample],
        dp_policy: Option<DuplicatePolicy>,
    ) -> TsdbResult<Vec<SampleAddResult>> {
        let results = self.adapter.merge_samples(samples, dp_policy)?;
        self.flush_if_buffer_is_costly()?;
        Ok(results)
    }

    fn optimize(&mut self) -> TsdbResult<()> {
        // Folding the buffer in is the compaction that matters here: pending writes are
        // stored one uncompressed entry per sample.
        self.adapter.flush()?;
        self.adapter.shrink_to_fit();
        Ok(())
    }

    fn is_full(&self) -> bool {
        self.data_size() >= self.max_size
    }

    fn bytes_per_sample(&self) -> usize {
        let count = self.len();
        if count < MIN_SAMPLES_FOR_BPS_ESTIMATE {
            return SAMPLE_SIZE / 2;
        }
        (self.data_size() / count).max(1)
    }

    fn clear(&mut self) {
        self.adapter.clear();
    }

    fn set_data(&mut self, samples: &[Sample]) -> TsdbResult<()> {
        self.adapter.set_data(samples)
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> Chunk for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    fn split(&mut self) -> TsdbResult<Self> {
        let samples = self.adapter.samples()?;
        let (left, right) = samples.split_at(samples.len() / 2);

        let mut result = Self::with_max_size(self.max_size);
        result.adapter.set_data(right)?;
        self.adapter.set_data(left)?;
        Ok(result)
    }

    fn save_rdb(&self, rdb: *mut RedisModuleIO) {
        rdb_save_usize(rdb, self.max_size);
        raw::save_slice(rdb, self.adapter.encoded_timestamps());
        raw::save_slice(rdb, self.adapter.encoded_values());

        let pending = self.adapter.pending();
        rdb_save_usize(rdb, pending.len());
        for (timestamp, operation) in pending {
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

    fn load_rdb(rdb: *mut RedisModuleIO, _enc_ver: i32) -> ValkeyResult<Self> {
        let max_size = rdb_load_usize(rdb)?;
        let encoded_timestamps = raw::load_string_buffer(rdb)?.as_ref().to_vec();
        let encoded_values = raw::load_string_buffer(rdb)?.as_ref().to_vec();

        let count = rdb_load_len(rdb, MAX_PENDING_WRITES)?;
        let mut pending = Vec::with_capacity(count);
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
            pending.push((timestamp, operation));
        }

        let adapter = BlockChunkAdapter::from_parts(
            D::default(),
            T::default(),
            encoded_timestamps,
            encoded_values,
            pending,
        )
        .map_err(|e| ValkeyError::String(format!("TSDB: cannot load block chunk: {e}")))?;
        Ok(Self { adapter, max_size })
    }

    fn serialize(&self, dest: &mut Vec<u8>) {
        write_uvarint(dest, self.max_size as u64);
        write_byte_slice(dest, self.adapter.encoded_timestamps());
        write_byte_slice(dest, self.adapter.encoded_values());
        self.serialize_pending(dest);
    }

    fn deserialize(buf: &[u8]) -> TsdbResult<Self> {
        let mut buf = buf;
        let max_size = try_read_uvarint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)? as usize;
        let encoded_timestamps = try_read_byte_slice(&mut buf)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .to_vec();
        let encoded_values = try_read_byte_slice(&mut buf)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .to_vec();
        let pending = Self::deserialize_pending(&mut buf)?;

        let adapter = BlockChunkAdapter::from_parts(
            D::default(),
            T::default(),
            encoded_timestamps,
            encoded_values,
            pending,
        )?;
        Ok(Self { adapter, max_size })
    }

    fn debug_digest(&self, dig: &mut Digest) {
        // Digest the samples rather than the encoded bytes: whether a write has been
        // flushed yet is an internal detail, and two replicas must not disagree over it.
        dig.add_string_buffer(std::any::type_name::<Self>().as_bytes());
        dig.add_long_long(self.max_size as i64);
        if let Ok(samples) = self.adapter.samples() {
            for sample in samples {
                dig.add_long_long(sample.timestamp);
                dig.add_string_buffer(&sample.value.to_bits().to_le_bytes());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::BlockChunk;
    use crate::common::Sample;
    use crate::series::chunks::block::test_codecs::RawDoubleCodec;
    use crate::series::chunks::block::timestamp_codec::DeltaBitpackCodec;
    use crate::series::chunks::chunk::{Chunk, ChunkOps};
    use crate::series::{DuplicatePolicy, SampleAddResult};

    /// Small enough that most tests straddle a flush, so both the encoded block and the
    /// pending buffer are exercised on every path.
    type TestChunk = BlockChunk<RawDoubleCodec, 4>;

    fn samples(count: usize) -> Vec<Sample> {
        (0..count)
            .map(|index| Sample::new((index as i64 + 1) * 10, index as f64))
            .collect()
    }

    fn filled(count: usize) -> TestChunk {
        let mut chunk = TestChunk::new();
        for sample in samples(count) {
            chunk.add_sample(&sample).unwrap();
        }
        chunk
    }

    #[test]
    fn reports_boundaries_across_the_flush_threshold() {
        let mut chunk = TestChunk::new();
        assert!(chunk.is_empty());
        assert_eq!(chunk.first_timestamp(), 0);
        assert_eq!(chunk.last_timestamp(), 0);
        assert_eq!(chunk.last_value(), 0.0);

        // 4 appends flush; the 5th lands in the buffer, so the chunk spans both halves.
        for sample in samples(5) {
            chunk.add_sample(&sample).unwrap();
        }

        assert_eq!(chunk.len(), 5);
        assert_eq!(chunk.first_timestamp(), 10);
        assert_eq!(chunk.last_timestamp(), 50);
        assert_eq!(chunk.last_value(), 4.0);
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(5));
    }

    #[test]
    fn range_reads_clip_to_the_requested_window() {
        let chunk = filled(6);

        assert_eq!(chunk.get_range(25, 45).unwrap(), samples(6)[2..4]);
        assert_eq!(
            chunk.range_iter(25, 45).unwrap().collect::<Vec<_>>(),
            samples(6)[2..4]
        );
        assert!(chunk.get_range(1000, 2000).unwrap().is_empty());
    }

    #[test]
    fn upsert_reports_the_resulting_sample_count() {
        let mut chunk = filled(5);

        // Overwriting an existing timestamp leaves the count alone; a new one raises it.
        assert_eq!(
            chunk
                .upsert_sample(Sample::new(30, 99.0), DuplicatePolicy::KeepLast)
                .unwrap(),
            5
        );
        assert_eq!(
            chunk
                .upsert_sample(Sample::new(35, 7.0), DuplicatePolicy::KeepLast)
                .unwrap(),
            6
        );

        assert_eq!(chunk.len(), 6);
        assert_eq!(
            chunk.get_range(30, 35).unwrap(),
            [Sample::new(30, 99.0), Sample::new(35, 7.0)]
        );
    }

    #[test]
    fn merge_applies_the_duplicate_policy_and_reports_per_sample() {
        let mut chunk = filled(5);

        let results = chunk
            .merge_samples(
                &[Sample::new(60, 5.0), Sample::new(20, 100.0)],
                Some(DuplicatePolicy::Max),
            )
            .unwrap();

        assert!(results.iter().all(SampleAddResult::is_ok));
        assert_eq!(chunk.len(), 6);
        assert_eq!(chunk.get_range(20, 20).unwrap(), [Sample::new(20, 100.0)]);
        assert_eq!(chunk.last_timestamp(), 60);
    }

    #[test]
    fn remove_range_drops_the_inclusive_window() {
        let mut chunk = filled(6);

        assert_eq!(chunk.remove_range(20, 40).unwrap(), 3);
        assert_eq!(chunk.len(), 3);
        assert_eq!(
            chunk.iter().unwrap().collect::<Vec<_>>(),
            [
                Sample::new(10, 0.0),
                Sample::new(50, 4.0),
                Sample::new(60, 5.0),
            ]
        );

        // A window past the end leaves the chunk untouched.
        assert_eq!(chunk.remove_range(1000, 2000).unwrap(), 0);
        assert_eq!(chunk.len(), 3);
    }

    #[test]
    fn deleting_a_sample_lowers_the_reported_length() {
        let mut chunk = filled(5);

        // 30 sits inside the encoded block, so it is tombstoned rather than re-encoded.
        assert!(chunk.delete_sample(30).unwrap());
        assert_eq!(chunk.len(), 4);
        assert_eq!(chunk.iter().unwrap().count(), 4);
        assert!(!chunk.delete_sample(30).unwrap());
        assert!(!chunk.delete_sample(35).unwrap());

        // 50 is still buffered; 10 and 40 are the block's boundaries.
        assert!(chunk.delete_sample(50).unwrap());
        assert!(chunk.delete_sample(10).unwrap());
        assert_eq!(chunk.first_timestamp(), 20);
        assert!(chunk.delete_sample(40).unwrap());
        assert_eq!(chunk.last_timestamp(), 20);
        assert_eq!(chunk.len(), 1);
        assert_eq!(
            chunk.iter().unwrap().collect::<Vec<_>>(),
            [Sample::new(20, 1.0)]
        );
    }

    #[test]
    fn clear_and_set_data_replace_the_whole_chunk() {
        let mut chunk = filled(6);
        chunk.clear();
        assert!(chunk.is_empty());
        assert_eq!(chunk.iter().unwrap().count(), 0);

        chunk.set_data(&samples(3)).unwrap();
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(3));

        // Unordered input is rejected before anything is overwritten.
        assert!(
            chunk
                .set_data(&[Sample::new(20, 1.0), Sample::new(10, 2.0)])
                .is_err()
        );
    }

    #[test]
    fn split_moves_the_upper_half_into_a_new_chunk() {
        let mut chunk = filled(7);
        let right = chunk.split().unwrap();

        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(7)[..3]);
        assert_eq!(right.iter().unwrap().collect::<Vec<_>>(), samples(7)[3..]);
        assert_eq!(chunk.max_size(), right.max_size());
    }

    #[test]
    fn split_of_an_empty_chunk_yields_two_empty_chunks() {
        let mut chunk = TestChunk::new();
        let right = chunk.split().unwrap();

        assert!(chunk.is_empty());
        assert!(right.is_empty());
    }

    #[test]
    fn serialization_round_trips_encoded_and_pending_samples() {
        let mut chunk = TestChunk::with_max_size(4096);
        for sample in samples(5) {
            chunk.add_sample(&sample).unwrap();
        }
        // A tombstone in the pending buffer has to survive the round trip too.
        assert!(chunk.delete_sample(30).unwrap());

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);
        let decoded = TestChunk::deserialize(&encoded).unwrap();

        assert_eq!(decoded.max_size(), 4096);
        assert_eq!(decoded.len(), chunk.len());
        assert_eq!(
            decoded.iter().unwrap().collect::<Vec<_>>(),
            chunk.iter().unwrap().collect::<Vec<_>>()
        );
    }

    #[test]
    fn deserialization_rejects_a_truncated_payload() {
        let chunk = filled(5);
        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);
        encoded.truncate(encoded.len() - 1);

        assert!(TestChunk::deserialize(&encoded).is_err());
    }

    #[test]
    fn iteration_preserves_float_bits() {
        let mut chunk = TestChunk::new();
        let values = [-0.0, f64::NAN, f64::INFINITY, f64::MIN_POSITIVE, 0.0];
        for (index, value) in values.iter().enumerate() {
            chunk
                .add_sample(&Sample::new((index as i64 + 1) * 10, *value))
                .unwrap();
        }

        assert_eq!(
            chunk
                .iter()
                .unwrap()
                .map(|sample| sample.value.to_bits())
                .collect::<Vec<_>>(),
            values.map(f64::to_bits)
        );
    }

    #[test]
    fn optimize_folds_pending_writes_into_the_block() {
        let mut chunk = filled(5);
        assert!(chunk.data_size() > 0);

        chunk.optimize().unwrap();

        assert_eq!(chunk.len(), 5);
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(5));
    }

    #[test]
    fn capacity_is_measured_against_the_configured_byte_budget() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 4>::with_max_size(64);
        assert!(!chunk.is_full());

        for sample in samples(64) {
            chunk.add_sample(&sample).unwrap();
        }

        assert!(chunk.is_full());
        assert_eq!(chunk.remaining_capacity(), 0);
        assert!(chunk.bytes_per_sample() > 0);
        assert!(chunk.compression_ratio() > 0.0);
    }

    #[test]
    fn the_timestamp_codec_is_a_free_choice() {
        // Same chunk, the non-default timestamp encoding: everything above the codec
        // boundary, serialization included, has to behave identically.
        type ForChunk = BlockChunk<RawDoubleCodec, 4, DeltaBitpackCodec>;

        let mut chunk = ForChunk::with_max_size(4096);
        for sample in samples(300) {
            chunk.add_sample(&sample).unwrap();
        }

        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(300));
        assert_eq!(chunk.first_timestamp(), 10);
        assert_eq!(chunk.last_timestamp(), 3000);

        let mut encoded = Vec::new();
        chunk.serialize(&mut encoded);
        assert_eq!(
            ForChunk::deserialize(&encoded)
                .unwrap()
                .iter()
                .unwrap()
                .collect::<Vec<_>>(),
            samples(300)
        );
    }
}
