//! A [`Chunk`] backed by a pair of block codecs.
//!
//! Block codecs compress whole columns rather than individual samples. [`BlockChunk`]
//! buffers writes between block re-encodes while directly providing the byte-budgeted
//! capacity, splitting, iteration, and persistence contracts used by the series layer.

use crate::common::encoding::{
    try_read_byte_slice, try_read_f64_le, try_read_signed_varint, try_read_u8, try_read_uvarint,
    write_byte_slice, write_f64_le, write_signed_varint, write_u8, write_uvarint,
};
use crate::common::rdb::{
    RdbSerializable, rdb_load_len, rdb_load_u8, rdb_load_usize, rdb_save_u8, rdb_save_usize,
};
use crate::common::{SAMPLE_SIZE, Sample, Timestamp};
use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
use crate::error::{TsdbError, TsdbResult};
use crate::series::chunks::chunk::{Chunk, ChunkOps, MAX_CHUNK_SIZE, MIN_SAMPLES_FOR_BPS_ESTIMATE};
use crate::series::{DuplicatePolicy, SampleAddResult};

use super::delta_for_codec::DeltaForCodec;
use super::types::{DoubleCodec, TimestampCodec};
use get_size2::GetSize;
use valkey_module::digest::Digest;
use valkey_module::logging::log_warning;
use valkey_module::{RedisModuleIO, ValkeyError, ValkeyResult, raw};

/// Tag bytes for pending writes persisted alongside the encoded block.
const PENDING_UPDATE: u8 = 1;
const PENDING_TOMBSTONE: u8 = 2;

/// NaN payload used as the sentinel for a `None` double in serialized payloads.
const STALE_NAN: f64 = f64::from_bits(0x7ff0000000000002);

/// Upper bound on pending writes declared by a serialized payload.
///
/// Interior deletes become tombstones without flushing, so the chunk's sample budget,
/// rather than the append-buffer threshold, is the only safe bound.
const MAX_PENDING_WRITES: usize = MAX_CHUNK_SIZE / SAMPLE_SIZE;

/// Appends buffered before the block is re-encoded.
///
/// Every flush re-encodes the whole block, so this trades write amplification against how
/// much of the chunk is left sitting uncompressed between flushes.
pub const DEFAULT_APPEND_BUFFER_SIZE: usize = 128;

#[derive(Debug, Clone, PartialEq, GetSize)]
pub(crate) enum DeltaOp {
    Update(f64),
    Tombstone, // Represents a deleted sample
}

/// A chunk whose samples are stored as two independently compressed columns.
///
/// `D` compresses values and `T` compresses timestamps. Pending writes are buffered until
/// `APPEND_BUFFER_SIZE` is reached, then folded directly into new encoded columns.
#[derive(Debug, Clone, GetSize)]
pub struct BlockChunk<
    D,
    const APPEND_BUFFER_SIZE: usize = DEFAULT_APPEND_BUFFER_SIZE,
    T = DeltaForCodec,
> {
    double_codec: D,
    timestamp_codec: T,
    encoded_values: Vec<u8>,
    encoded_timestamps: Vec<u8>,
    compressed_len: usize,
    compressed_first_timestamp: Option<Timestamp>,
    compressed_last_timestamp: Option<Timestamp>,
    compressed_last_value: Option<f64>,
    /// Count of `buffer` entries that shadow a sample of the compressed block.
    ///
    /// Only tombstones ever shadow: an update is buffered exclusively past
    /// `compressed_last_timestamp`, where nothing sits underneath it. Subtracting the
    /// shadowed entries is what keeps [`len`](Self::len) equal to the number of samples
    /// [`iter`](Self::iter) yields.
    shadowed_count: usize,
    buffer: Vec<(i64, DeltaOp)>,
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
        assert!(
            APPEND_BUFFER_SIZE > 0,
            "append buffer size must be non-zero"
        );
        Self {
            double_codec,
            timestamp_codec,
            encoded_values: Vec::new(),
            encoded_timestamps: Vec::new(),
            buffer: Vec::with_capacity(APPEND_BUFFER_SIZE),
            compressed_len: 0,
            compressed_first_timestamp: None,
            compressed_last_timestamp: None,
            compressed_last_value: None,
            shadowed_count: 0,
            max_size,
        }
    }

    /// Number of samples a full read of this chunk yields.
    pub(crate) fn len(&self) -> usize {
        let buffered_updates = self
            .buffer
            .iter()
            .filter(|(_, operation)| matches!(operation, DeltaOp::Update(_)))
            .count();
        (self.compressed_len + buffered_updates).saturating_sub(self.shadowed_count)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn encoded_len(&self) -> usize {
        self.encoded_timestamps.len() + self.encoded_values.len()
    }

    pub(crate) fn buffered_len(&self) -> usize {
        self.buffer.len()
    }

    /// Bytes the stored samples occupy: the encoded columns plus the pending writes.
    ///
    /// This is what a byte budget should be measured against - unlike
    /// [`heap_size`](Self::heap_size) it ignores reserved-but-unused capacity, so an empty
    /// chunk reports zero however large its append buffer was pre-sized.
    pub fn data_size(&self) -> usize {
        self.encoded_len() + self.buffered_len()
    }

    /// Bytes the writes buffered since the last rebuild occupy, uncompressed.
    pub(crate) fn buffered_size(&self) -> usize {
        self.buffer.len() * size_of::<(Timestamp, DeltaOp)>()
    }

    /// Bytes this chunk holds on the heap, including reserved-but-unused capacity.
    pub(crate) fn heap_size(&self) -> usize {
        self.encoded_timestamps.capacity()
            + self.encoded_values.capacity()
            + self.buffer.capacity() * size_of::<(Timestamp, DeltaOp)>()
    }

    pub(crate) fn encoded_timestamps(&self) -> &[u8] {
        &self.encoded_timestamps
    }

    pub(crate) fn encoded_values(&self) -> &[u8] {
        &self.encoded_values
    }

    /// The writes buffered since the last rebuild, in ascending timestamp order.
    fn pending(&self) -> &[(Timestamp, DeltaOp)] {
        &self.buffer
    }

    /// Appends the encoded columns and pending writes to the wire payload.
    pub(crate) fn serialize(&self, dest: &mut Vec<u8>) {
        write_uvarint(dest, self.max_size as u64);
        write_uvarint(dest, self.compressed_len as u64);
        write_uvarint(dest, self.shadowed_count as u64);
        write_byte_slice(dest, &self.encoded_timestamps);
        write_byte_slice(dest, &self.encoded_values);

        if self.compressed_len != 0 {
            let first = self.compressed_first_timestamp.unwrap_or(i64::MIN);
            let last = self.compressed_last_timestamp.unwrap_or(i64::MIN);
            let last_value = self.compressed_last_value.unwrap_or(STALE_NAN);
            write_signed_varint(dest, last);
            write_signed_varint(dest, first);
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

    fn first_timestamp_opt(&self) -> Option<Timestamp> {
        self.compressed_first_timestamp
            .or_else(|| self.buffer.first().map(|sample| sample.0))
    }

    fn last_timestamp_opt(&self) -> Option<Timestamp> {
        self.buffer
            .iter()
            .rev()
            .filter_map(|sample| {
                if let DeltaOp::Update(_v) = sample.1 {
                    Some(sample.0)
                } else {
                    None
                }
            })
            .next()
            .or(self.compressed_last_timestamp)
    }

    /// Value of the sample at [`last_timestamp`](Self::last_timestamp).
    fn last_value_opt(&self) -> Option<f64> {
        self.buffer
            .iter()
            .rev()
            .find_map(|(_, operation)| match operation {
                DeltaOp::Update(value) => Some(*value),
                DeltaOp::Tombstone => None,
            })
            .or(self.compressed_last_value)
    }

    fn add_sample_inner(&mut self, sample: Sample) -> TsdbResult<()> {
        self.add_with_policy(sample, DuplicatePolicy::Block)
    }

    /// Adds `sample`, resolving a collision with an existing timestamp through `policy`.
    fn upsert_sample_inner(&mut self, sample: Sample, policy: DuplicatePolicy) -> TsdbResult<()> {
        self.add_with_policy(sample, policy)
    }

    fn merge_samples_inner(
        &mut self,
        samples: &[Sample],
        duplicate_policy: Option<DuplicatePolicy>,
    ) -> TsdbResult<Vec<SampleAddResult>> {
        let policy = duplicate_policy.unwrap_or(DuplicatePolicy::KeepLast);
        let mut results = vec![SampleAddResult::default(); samples.len()];
        let mut sorted_samples = samples.iter().copied().enumerate().collect::<Vec<_>>();
        sorted_samples.sort_by_key(|(_, sample)| sample.timestamp);

        for (input_index, sample) in sorted_samples {
            results[input_index] = match self.add_with_policy(sample, policy) {
                Ok(()) => SampleAddResult::Ok(sample),
                Err(TsdbError::DuplicateSample(_)) => SampleAddResult::Duplicate,
                Err(error) => return Err(error),
            };
        }

        Ok(results)
    }

    pub(crate) fn samples(&self) -> TsdbResult<Vec<Sample>> {
        Ok(self.iter()?.collect())
    }

    fn compressed_iter(&self) -> TsdbResult<impl Iterator<Item = Sample> + '_> {
        // Both columns stream. Nothing here decodes ahead of what the caller pulls, so a
        // reader that wants the first few samples of a full chunk - a range query clipped
        // to the head of the block, say - costs whatever granularity the codecs decode at
        // rather than the whole column. Codecs that cannot seek internally decide that for
        // themselves; see [`DoubleCodec::iter`].
        let timestamps = self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        let values = self
            .double_codec
            .iter(&self.encoded_values)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        Ok(timestamps
            .zip(values)
            .map(|(timestamp, value)| Sample { timestamp, value }))
    }

    pub fn iter(&self) -> TsdbResult<impl Iterator<Item = Sample> + '_> {
        let iter = self.compressed_iter()?;
        Ok(MergeSortIterator::new(iter, &self.buffer))
    }

    pub(crate) fn get_range(&self, start: Timestamp, end: Timestamp) -> TsdbResult<Vec<Sample>> {
        Ok(self
            .iter()?
            .filter(|sample| sample.timestamp >= start && sample.timestamp <= end)
            .collect())
    }

    /// Replaces the chunk's contents with `samples`, which must be strictly ascending.
    pub(crate) fn set_data(&mut self, samples: &[Sample]) -> TsdbResult<()> {
        if !samples
            .windows(2)
            .all(|pair| pair[0].timestamp < pair[1].timestamp)
        {
            return Err(TsdbError::ChunkEncoding);
        }

        self.clear();
        if samples.is_empty() {
            return Ok(());
        }

        let pending = samples
            .iter()
            .map(|sample| (sample.timestamp, DeltaOp::Update(sample.value)))
            .collect::<Vec<_>>();
        self.recompress_with(&pending)
    }

    /// Drops every sample in the inclusive range, returning how many were removed.
    ///
    /// Buffered writes inside the window are dropped outright. Block samples are tombstoned,
    /// so reads skip them without paying for a rebuild - except where the window reaches the
    /// block's first or last timestamp, which would leave
    /// [`first_timestamp`](Self::first_timestamp) and [`last_timestamp`](Self::last_timestamp)
    /// reporting a sample reads no longer yield, or where the tombstones would outgrow the
    /// append buffer. Those rebuild the block immediately.
    pub(crate) fn remove_range(&mut self, start: Timestamp, end: Timestamp) -> TsdbResult<usize> {
        if start > end || self.is_empty() {
            return Ok(0);
        }

        if self.first_timestamp_opt().is_some_and(|first| end < first)
            || self.last_timestamp_opt().is_some_and(|last| start > last)
        {
            return Ok(0);
        }

        let length = self.len();
        let (pending, removed) = self.plan_removal(start, end)?;
        if removed == 0 {
            return Ok(0);
        }

        if removed >= length {
            // Nothing survives, so there is no block left to encode.
            self.clear();
            return Ok(removed);
        }

        let rebuild = self
            .compressed_first_timestamp
            .is_some_and(|first| first >= start && first <= end)
            || self
                .compressed_last_timestamp
                .is_some_and(|last| last >= start && last <= end)
            || pending.len() > APPEND_BUFFER_SIZE;

        if rebuild {
            self.recompress_with(&pending)?;
        } else {
            self.shadowed_count = self.count_shadowed(&pending)?;
            self.buffer = pending;
        }

        Ok(removed)
    }

    /// Works out the buffer that removing `[start, end]` leaves behind, and how many samples
    /// that drops from a read.
    ///
    /// The append buffer and the block's timestamps are both ascending, so the two merge in
    /// a single pass. A covered block sample becomes a tombstone unless a buffered entry
    /// already stands in for it; either way the pair counts once, never twice.
    fn plan_removal(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> TsdbResult<(Vec<(Timestamp, DeltaOp)>, usize)> {
        let covered = self.compressed_in_range(start, end)?;
        let mut pending = Vec::with_capacity(self.buffer.len() + covered.len());
        let mut block = covered.iter().copied().peekable();
        let mut removed = 0usize;

        for (timestamp, operation) in &self.buffer {
            while block
                .peek()
                .is_some_and(|candidate| *candidate < *timestamp)
            {
                pending.push((block.next().expect("peeked above"), DeltaOp::Tombstone));
                removed += 1;
            }

            let shadows_block = block.peek() == Some(timestamp);
            if shadows_block {
                block.next();
            }

            if *timestamp < start || *timestamp > end {
                pending.push((*timestamp, operation.clone()));
                continue;
            }

            match operation {
                // The buffered write is the sample a read yields here, so it counts once
                // whether or not the block holds one underneath. What is underneath still
                // needs a tombstone to stay hidden once the write is gone.
                DeltaOp::Update(_) => {
                    removed += 1;
                    if shadows_block {
                        pending.push((*timestamp, DeltaOp::Tombstone));
                    }
                }
                // Already deleted: it does not count again, and the tombstone has to stay or
                // the block sample under it would reappear.
                DeltaOp::Tombstone => pending.push((*timestamp, DeltaOp::Tombstone)),
            }
        }

        for candidate in block {
            pending.push((candidate, DeltaOp::Tombstone));
            removed += 1;
        }

        Ok((pending, removed))
    }

    /// The block's timestamps that fall inside the inclusive window, ascending.
    fn compressed_in_range(&self, start: Timestamp, end: Timestamp) -> TsdbResult<Vec<Timestamp>> {
        if self.compressed_len == 0
            || self
                .compressed_first_timestamp
                .is_some_and(|first| end < first)
            || self
                .compressed_last_timestamp
                .is_some_and(|last| start > last)
        {
            return Ok(Vec::new());
        }

        Ok(self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .skip_while(|timestamp| *timestamp < start)
            .take_while(|timestamp| *timestamp <= end)
            .collect())
    }

    /// Counts `buffer` entries that sit on top of a sample the block already holds.
    fn count_shadowed(&self, buffer: &[(Timestamp, DeltaOp)]) -> TsdbResult<usize> {
        if self.compressed_len == 0 || buffer.is_empty() {
            return Ok(0);
        }

        let mut buffered = buffer.iter().map(|(timestamp, _)| *timestamp).peekable();
        let mut shadowed = 0;
        for timestamp in self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?
        {
            while buffered
                .peek()
                .is_some_and(|candidate| *candidate < timestamp)
            {
                buffered.next();
            }
            match buffered.peek() {
                Some(candidate) if *candidate == timestamp => {
                    buffered.next();
                    shadowed += 1;
                }
                None => break,
                _ => {}
            }
        }

        Ok(shadowed)
    }

    fn clear_compressed(&mut self) {
        self.encoded_timestamps.clear();
        self.encoded_values.clear();
        self.compressed_len = 0;
        self.compressed_first_timestamp = None;
        self.compressed_last_timestamp = None;
        self.compressed_last_value = None;
        self.shadowed_count = 0;
    }

    /// Discards every sample, keeping the configured codecs.
    pub(crate) fn clear(&mut self) {
        self.buffer.clear();
        self.clear_compressed();
    }

    /// Releases the capacity the encoded blocks and the append buffer are not using.
    pub(crate) fn shrink_to_fit(&mut self) {
        self.encoded_timestamps.shrink_to_fit();
        self.encoded_values.shrink_to_fit();
        self.buffer.shrink_to_fit();
    }

    fn add_with_policy(&mut self, mut sample: Sample, policy: DuplicatePolicy) -> TsdbResult<()> {
        if self.compressed_len == 0
            || self
                .compressed_last_timestamp
                .is_some_and(|timestamp| sample.timestamp > timestamp)
        {
            Self::insert_sample(&mut self.buffer, sample, policy)?;
            return self.flush_if_needed();
        }

        // A tombstoned timestamp reads as absent, so the sample underneath it is not a
        // duplicate to resolve against - the write simply revives the slot.
        let tombstoned = matches!(
            self.buffer.binary_search_by_key(&sample.timestamp, |item| item.0),
            Ok(index) if self.buffer[index].1 == DeltaOp::Tombstone
        );
        if !tombstoned {
            let compressed = self.decode_compressed()?;
            if let Ok(index) =
                compressed.binary_search_by_key(&sample.timestamp, |item| item.timestamp)
            {
                sample.value = policy.duplicate_value(
                    sample.timestamp,
                    compressed[index].value,
                    sample.value,
                )?;
            }
        }

        let mut pending = self.buffer.clone();
        Self::insert_sample(&mut pending, sample, DuplicatePolicy::KeepLast)?;
        self.recompress_with(&pending)
    }

    fn insert_sample(
        samples: &mut Vec<(i64, DeltaOp)>,
        sample: Sample,
        policy: DuplicatePolicy,
    ) -> TsdbResult<()> {
        if samples.is_empty() || sample.timestamp > samples.last().unwrap().0 {
            samples.push((sample.timestamp, DeltaOp::Update(sample.value)));
            return Ok(());
        }
        match samples.binary_search_by_key(&sample.timestamp, |item| item.0) {
            Ok(index) => match &mut samples[index].1 {
                DeltaOp::Update(value) => {
                    *value = policy.duplicate_value(sample.timestamp, *value, sample.value)?;
                }
                DeltaOp::Tombstone => {
                    samples[index].1 = DeltaOp::Update(sample.value);
                }
            },
            Err(index) => {
                samples.insert(index, (sample.timestamp, DeltaOp::Update(sample.value)));
            }
        }
        Ok(())
    }

    /// Removes the sample at `timestamp`, reporting whether one was there to remove.
    ///
    /// A sample still sitting in the append buffer is dropped outright. One already
    /// compressed is tombstoned instead, so reads skip it without paying for a rebuild -
    /// except on the block's first or last timestamp, where a deferred delete would leave
    /// [`first_timestamp`](Self::first_timestamp) and [`last_timestamp`](Self::last_timestamp)
    /// reporting a sample that no longer exists. Those rebuild immediately.
    pub fn delete_sample(&mut self, timestamp: Timestamp) -> TsdbResult<bool> {
        let count = self.remove_range(timestamp, timestamp)?;
        Ok(count > 0)
    }

    fn is_in_compressed_range(&self, timestamp: Timestamp) -> bool {
        self.compressed_len > 0
            && self
                .compressed_first_timestamp
                .is_some_and(|first| timestamp >= first)
            && self
                .compressed_last_timestamp
                .is_some_and(|last| timestamp <= last)
    }

    fn compressed_contains(&self, timestamp: Timestamp) -> TsdbResult<bool> {
        if !self.is_in_compressed_range(timestamp) {
            return Ok(false);
        }

        let mut timestamps = self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        Ok(timestamps
            .by_ref()
            .take_while(|candidate| *candidate <= timestamp)
            .any(|candidate| candidate == timestamp))
    }

    fn flush_if_needed(&mut self) -> TsdbResult<()> {
        if self.buffer.len() >= APPEND_BUFFER_SIZE {
            self.flush()
        } else {
            Ok(())
        }
    }

    /// Folds every buffered write into the encoded block.
    pub(crate) fn flush(&mut self) -> TsdbResult<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let pending = std::mem::take(&mut self.buffer);
        if let Err(err) = self.recompress_with(&pending) {
            self.buffer = pending;
            return Err(err);
        }
        self.shadowed_count = 0;
        Ok(())
    }

    fn recompress_with(&mut self, pending: &[(Timestamp, DeltaOp)]) -> TsdbResult<()> {
        let mut compressed_timestamps = self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        let mut compressed_values = self
            .double_codec
            .iter(&self.encoded_values)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        let mut decoded_count = 0;
        let mut previous_compressed_timestamp = None;
        let mut compressed = next_compressed_sample(
            &mut compressed_timestamps,
            &mut compressed_values,
            &mut decoded_count,
            &mut previous_compressed_timestamp,
        )?;

        let capacity = self.compressed_len.saturating_add(pending.len());
        let mut timestamps = Vec::with_capacity(capacity);
        let mut values = Vec::with_capacity(capacity);

        for (pending_timestamp, operation) in pending {
            while compressed.is_some_and(|sample| sample.timestamp < *pending_timestamp) {
                let sample = compressed.take().expect("sample checked above");
                push_ordered_sample(&mut timestamps, &mut values, sample)?;
                compressed = next_compressed_sample(
                    &mut compressed_timestamps,
                    &mut compressed_values,
                    &mut decoded_count,
                    &mut previous_compressed_timestamp,
                )?;
            }

            if compressed.is_some_and(|sample| sample.timestamp == *pending_timestamp) {
                compressed = next_compressed_sample(
                    &mut compressed_timestamps,
                    &mut compressed_values,
                    &mut decoded_count,
                    &mut previous_compressed_timestamp,
                )?;
            }

            if let DeltaOp::Update(value) = operation {
                push_ordered_sample(
                    &mut timestamps,
                    &mut values,
                    Sample::new(*pending_timestamp, *value),
                )?;
            }
        }

        while let Some(sample) = compressed {
            push_ordered_sample(&mut timestamps, &mut values, sample)?;
            compressed = next_compressed_sample(
                &mut compressed_timestamps,
                &mut compressed_values,
                &mut decoded_count,
                &mut previous_compressed_timestamp,
            )?;
        }

        if decoded_count != self.compressed_len {
            return Err(TsdbError::ChunkDecoding);
        }
        drop(compressed_timestamps);
        drop(compressed_values);

        let mut encoded_timestamps = Vec::new();
        let timestamp_metadata = self
            .timestamp_codec
            .compress(&timestamps, &mut encoded_timestamps)
            .map_err(|_| TsdbError::ChunkEncoding)?;
        let mut encoded_values = Vec::new();
        let value_metadata = self
            .double_codec
            .compress(&values, &mut encoded_values)
            .map_err(|_| TsdbError::ChunkEncoding)?;
        if timestamp_metadata.total_count != timestamps.len()
            || value_metadata.total_count != values.len()
        {
            return Err(TsdbError::ChunkEncoding);
        }

        self.commit_encoded(encoded_timestamps, encoded_values, &timestamps, &values);
        Ok(())
    }

    fn decode_compressed(&self) -> TsdbResult<Vec<Sample>> {
        if self.compressed_len == 0 {
            return Ok(Vec::new());
        }
        let values = self.compressed_iter()?.collect::<Vec<_>>();
        Ok(values)
    }

    fn commit_encoded(
        &mut self,
        encoded_timestamps: Vec<u8>,
        encoded_values: Vec<u8>,
        timestamps: &[Timestamp],
        values: &[f64],
    ) {
        self.encoded_timestamps = encoded_timestamps;
        self.encoded_values = encoded_values;
        self.buffer.clear();
        self.compressed_len = timestamps.len();
        self.compressed_first_timestamp = timestamps.first().copied();
        self.compressed_last_timestamp = timestamps.last().copied();
        self.compressed_last_value = values.last().copied();
        self.shadowed_count = 0;
    }
}

fn next_compressed_sample<TI, VI>(
    timestamps: &mut TI,
    values: &mut VI,
    decoded_count: &mut usize,
    previous_timestamp: &mut Option<Timestamp>,
) -> TsdbResult<Option<Sample>>
where
    TI: Iterator<Item = Timestamp>,
    VI: Iterator<Item = f64>,
{
    match (timestamps.next(), values.next()) {
        (Some(timestamp), Some(value)) => {
            *previous_timestamp = Some(timestamp);
            *decoded_count = decoded_count
                .checked_add(1)
                .ok_or(TsdbError::ChunkDecoding)?;
            Ok(Some(Sample::new(timestamp, value)))
        }
        (None, None) => Ok(None),
        _ => Err(TsdbError::ChunkDecoding),
    }
}

fn push_ordered_sample(
    timestamps: &mut Vec<Timestamp>,
    values: &mut Vec<f64>,
    sample: Sample,
) -> TsdbResult<()> {
    if timestamps
        .last()
        .is_some_and(|previous| sample.timestamp <= *previous)
    {
        return Err(TsdbError::ChunkEncoding);
    }
    timestamps.push(sample.timestamp);
    values.push(sample.value);
    Ok(())
}

/// The stateful read-side iterator that merges compressed arrays with the OOO map
pub(crate) struct MergeSortIterator<'a, I: Iterator<Item = Sample> + 'a> {
    block_iter: std::iter::Peekable<I>,
    delta_iter: std::iter::Peekable<std::slice::Iter<'a, (i64, DeltaOp)>>,
}

impl<'a, I: Iterator<Item = Sample> + 'a> MergeSortIterator<'a, I> {
    fn new(block_iter: I, delta_map: &'a [(i64, DeltaOp)]) -> Self {
        Self {
            block_iter: block_iter.peekable(),
            delta_iter: delta_map.iter().peekable(),
        }
    }
}

impl<'a, I: Iterator<Item = Sample> + 'a> Iterator for MergeSortIterator<'a, I> {
    type Item = Sample;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match (self.block_iter.peek(), self.delta_iter.peek()) {
                (Some(sample), Some((timestamp, _))) if sample.timestamp < *timestamp => {
                    return self.block_iter.next();
                }
                (Some(sample), Some((timestamp, _))) if sample.timestamp == *timestamp => {
                    self.block_iter.next();
                }
                (Some(_), None) => return self.block_iter.next(),
                (None, None) => return None,
                _ => {}
            }

            if let Some((timestamp, operation)) = self.delta_iter.next() {
                match operation {
                    DeltaOp::Update(value) => {
                        return Some(Sample {
                            timestamp: *timestamp,
                            value: *value,
                        });
                    }
                    DeltaOp::Tombstone => continue,
                }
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

        let max_size = try_read_uvarint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)? as usize;
        let compressed_len =
            try_read_uvarint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)? as usize;
        let shadowed_count =
            try_read_uvarint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)? as usize;

        let encoded_timestamps = try_read_byte_slice(&mut buf)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .to_vec();
        let encoded_values = try_read_byte_slice(&mut buf)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .to_vec();

        let (compressed_last_timestamp, compressed_first_timestamp, compressed_last_value) =
            if compressed_len == 0 {
                (None, None, None)
            } else {
                let last =
                    try_read_signed_varint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;
                let first =
                    try_read_signed_varint(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;
                let value = try_read_f64_le(&mut buf).map_err(|_| TsdbError::ChunkDecoding)?;
                let last = if last == i64::MIN { None } else { Some(last) };
                let first = if first == i64::MIN { None } else { Some(first) };
                let value = if value.to_bits() == STALE_NAN.to_bits() {
                    None
                } else {
                    Some(value)
                };
                (last, first, value)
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

        if count != buffer.len() {
            log_warning("BlockBuffer::deserialize(): Buffer length does not match count");
            return Err(TsdbError::ChunkDecoding);
        }

        let mut chunk = Self::with_codecs(D::default(), T::default(), max_size);
        chunk.compressed_len = compressed_len;
        chunk.compressed_last_timestamp = compressed_last_timestamp;
        chunk.compressed_first_timestamp = compressed_first_timestamp;
        chunk.compressed_last_value = compressed_last_value;
        chunk.encoded_timestamps = encoded_timestamps;
        chunk.encoded_values = encoded_values;
        chunk.buffer = buffer;
        chunk.shadowed_count = shadowed_count;

        Ok(chunk)
    }
}

fn rdb_save_optional_timestamp(rdb: *mut RedisModuleIO, value: Option<Timestamp>) {
    let v = value.unwrap_or(i64::MIN);
    raw::save_signed(rdb, v);
}

fn rdb_load_optional_timestamp(rdb: *mut RedisModuleIO) -> ValkeyResult<Option<Timestamp>> {
    let v = raw::load_signed(rdb)?;
    if v == i64::MIN { Ok(None) } else { Ok(Some(v)) }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    pub fn range_iter(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> TsdbResult<impl Iterator<Item = Sample> + '_> {
        Ok(self
            .iter()?
            .skip_while(move |sample| sample.timestamp < start)
            .take_while(move |sample| sample.timestamp <= end))
    }

    pub fn memory_usage(&self) -> usize {
        size_of::<Self>() + self.data_size()
    }

    pub fn compression_ratio(&self) -> f64 {
        let compressed_size = self.data_size();
        if self.is_empty() || compressed_size == 0 {
            return 0.0;
        }
        (self.len() * SAMPLE_SIZE) as f64 / compressed_size as f64
    }

    pub fn remaining_capacity(&self) -> usize {
        self.max_size.saturating_sub(self.data_size())
    }

    pub fn remaining_samples(&self) -> usize {
        if self.is_empty() {
            return 0;
        }
        self.remaining_capacity() / self.bytes_per_sample()
    }

    fn flush_if_buffer_is_costly(&mut self) -> TsdbResult<()> {
        if self.buffered_size() > self.max_size / 4 {
            self.flush()?;
        }
        Ok(())
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> ChunkOps for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    fn first_timestamp(&self) -> Timestamp {
        self.first_timestamp_opt().unwrap_or(0)
    }

    fn last_timestamp(&self) -> Timestamp {
        self.last_timestamp_opt().unwrap_or(0)
    }

    fn len(&self) -> usize {
        BlockChunk::len(self)
    }

    fn is_empty(&self) -> bool {
        BlockChunk::is_empty(self)
    }

    fn last_value(&self) -> f64 {
        self.last_value_opt().unwrap_or(0.0)
    }

    fn size(&self) -> usize {
        self.data_size()
    }

    fn max_size(&self) -> usize {
        self.max_size
    }

    fn remove_range(&mut self, start_ts: Timestamp, end_ts: Timestamp) -> TsdbResult<usize> {
        BlockChunk::remove_range(self, start_ts, end_ts)
    }

    fn add_sample(&mut self, sample: &Sample) -> TsdbResult<()> {
        self.add_sample_inner(*sample)?;
        self.flush_if_buffer_is_costly()
    }

    fn get_range(&self, start: Timestamp, end: Timestamp) -> TsdbResult<Vec<Sample>> {
        BlockChunk::get_range(self, start, end)
    }

    fn upsert_sample(&mut self, sample: Sample, dp_policy: DuplicatePolicy) -> TsdbResult<usize> {
        self.upsert_sample_inner(sample, dp_policy)?;
        self.flush_if_buffer_is_costly()?;
        Ok(self.len())
    }

    fn merge_samples(
        &mut self,
        samples: &[Sample],
        dp_policy: Option<DuplicatePolicy>,
    ) -> TsdbResult<Vec<SampleAddResult>> {
        let results = self.merge_samples_inner(samples, dp_policy)?;
        self.flush_if_buffer_is_costly()?;
        Ok(results)
    }

    fn optimize(&mut self) -> TsdbResult<()> {
        self.flush()?;
        self.shrink_to_fit();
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
        BlockChunk::clear(self);
    }

    fn set_data(&mut self, samples: &[Sample]) -> TsdbResult<()> {
        BlockChunk::set_data(self, samples)
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> Chunk for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    fn split(&mut self) -> TsdbResult<Self> {
        let samples = self.samples()?;
        let (left, right) = samples.split_at(samples.len() / 2);

        let mut result = Self::with_max_size(self.max_size);
        result.set_data(right)?;
        self.set_data(left)?;
        Ok(result)
    }

    fn save_rdb(&self, rdb: *mut RedisModuleIO) {
        RdbSerializable::rdb_save(self, rdb);
    }

    fn load_rdb(rdb: *mut RedisModuleIO, _enc_ver: i32) -> ValkeyResult<Self> {
        RdbSerializable::rdb_load(rdb)
    }

    fn serialize(&self, dest: &mut Vec<u8>) {
        BlockChunk::serialize(self, dest);
    }

    fn deserialize(buf: &[u8]) -> TsdbResult<Self> {
        BlockChunk::deserialize(buf)
    }

    fn debug_digest(&self, dig: &mut Digest) {
        dig.add_string_buffer(std::any::type_name::<Self>().as_bytes());
        dig.add_long_long(self.max_size as i64);
        if let Ok(samples) = self.samples() {
            for sample in samples {
                dig.add_long_long(sample.timestamp);
                dig.add_string_buffer(&sample.value.to_bits().to_le_bytes());
            }
        }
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
        raw::save_slice(rdb, &self.encoded_timestamps);
        raw::save_slice(rdb, &self.encoded_values);

        if self.compressed_len != 0 {
            rdb_save_optional_timestamp(rdb, self.compressed_first_timestamp);
            rdb_save_optional_timestamp(rdb, self.compressed_last_timestamp);
            raw::save_double(
                rdb,
                self.compressed_last_value
                    .expect("non-empty compressed block has a last value"),
            );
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
        let max_size = rdb_load_usize(rdb)?;
        let compressed_len = rdb_load_usize(rdb)?;
        let shadowed_count = rdb_load_usize(rdb)?;
        let encoded_timestamps = raw::load_string_buffer(rdb)?.as_ref().to_vec();
        let encoded_values = raw::load_string_buffer(rdb)?.as_ref().to_vec();

        let (compressed_first_timestamp, compressed_last_timestamp, compressed_last_value) =
            if compressed_len == 0 {
                (None, None, None)
            } else {
                let first = rdb_load_optional_timestamp(rdb)?;
                let last = rdb_load_optional_timestamp(rdb)?;
                let value = raw::load_double(rdb)?;
                (first, last, Some(value))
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

        if count != buffer.len() {
            let message =
                "TSDB: BlockChunk pending write count does not match loaded buffer".to_owned();
            log_warning(&message);
            return Err(ValkeyError::String(message));
        }

        let mut chunk = Self::with_codecs(D::default(), T::default(), max_size);
        chunk.compressed_len = compressed_len;
        chunk.compressed_last_timestamp = compressed_last_timestamp;
        chunk.compressed_first_timestamp = compressed_first_timestamp;
        chunk.compressed_last_value = compressed_last_value;
        chunk.encoded_timestamps = encoded_timestamps;
        chunk.encoded_values = encoded_values;
        chunk.buffer = buffer;
        chunk.shadowed_count = shadowed_count;

        Ok(chunk)
    }
}

#[cfg(test)]
mod tests {
    use super::{BlockChunk, DeltaOp};
    use crate::common::Sample;
    use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
    use crate::series::chunks::block::test_codecs::{
        PagedDoubleCodec, RawDoubleCodec, RawTimestampCodec,
    };
    use crate::series::chunks::block::types::DoubleCodec;
    use crate::series::{DuplicatePolicy, SampleAddResult};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn double_codec_iterator_validates_and_decodes_its_buffer() {
        let codec = RawDoubleCodec;
        let values = [-0.0, f64::from_bits(0x7ff8_0000_0000_0042)];
        let mut encoded = Vec::new();
        codec.compress(&values, &mut encoded).unwrap();

        let decoded = codec
            .iter(&encoded)
            .unwrap()
            .map(f64::to_bits)
            .collect::<Vec<_>>();
        assert_eq!(decoded, values.map(f64::to_bits));
        assert!(codec.iter(&encoded[..encoded.len() - 1]).is_err());
    }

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
    fn reading_a_prefix_does_not_decode_the_whole_value_column() {
        const SAMPLES: usize = 1000;
        const PAGE: usize = 16;

        let decoded = Arc::new(AtomicUsize::new(0));
        let mut chunk = BlockChunk::<PagedDoubleCodec, 8, RawTimestampCodec>::with_codecs(
            PagedDoubleCodec::new(PAGE, Arc::clone(&decoded)),
            RawTimestampCodec,
            DEFAULT_CHUNK_SIZE_BYTES,
        );
        for index in 0..SAMPLES as i64 {
            chunk
                .add_sample_inner(Sample::new(index * 10, index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        // Encoding walked the column; the question is what a *read* costs from here.
        decoded.store(0, Ordering::Relaxed);
        let prefix = chunk.iter().unwrap().take(3).collect::<Vec<_>>();

        assert_eq!(
            prefix,
            [
                Sample::new(0, 0.0),
                Sample::new(10, 1.0),
                Sample::new(20, 2.0)
            ]
        );
        assert!(
            decoded.load(Ordering::Relaxed) <= 2 * PAGE,
            "reading 3 samples decoded {} of {SAMPLES} values",
            decoded.load(Ordering::Relaxed)
        );

        // And a full read still yields everything exactly once.
        decoded.store(0, Ordering::Relaxed);
        assert_eq!(chunk.iter().unwrap().count(), SAMPLES);
        assert_eq!(decoded.load(Ordering::Relaxed), SAMPLES);
    }

    #[test]
    fn supports_a_custom_timestamp_codec() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2, RawTimestampCodec>::default();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();

        assert_eq!(
            chunk.samples().unwrap(),
            [Sample::new(10, 1.0), Sample::new(20, 2.0)]
        );
    }

    #[test]
    fn flushes_at_the_configured_sample_count() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        assert_eq!(chunk.buffered_len(), 1);
        assert_eq!(chunk.encoded_len(), 0);

        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();
        assert_eq!(chunk.buffered_len(), 0);
        assert_eq!(
            chunk.samples().unwrap(),
            [Sample::new(10, 1.0), Sample::new(20, 2.0)]
        );
    }

    #[test]
    fn late_insert_recompresses_with_pending_samples() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 3>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(30, 3.0)).unwrap();
        chunk.add_sample_inner(Sample::new(40, 4.0)).unwrap();
        chunk.add_sample_inner(Sample::new(50, 5.0)).unwrap();

        assert_eq!(chunk.buffered_len(), 1);
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();

        assert_eq!(chunk.buffered_len(), 0);
        assert_eq!(
            chunk.iter().unwrap().collect::<Vec<_>>(),
            [
                Sample::new(10, 1.0),
                Sample::new(20, 2.0),
                Sample::new(30, 3.0),
                Sample::new(40, 4.0),
                Sample::new(50, 5.0),
            ]
        );
    }

    #[test]
    fn recompression_applies_tombstones_and_appends() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();

        assert!(chunk.delete_sample(10).unwrap());
        chunk.add_sample_inner(Sample::new(30, 3.0)).unwrap();

        assert_eq!(
            chunk.samples().unwrap(),
            [Sample::new(20, 2.0), Sample::new(30, 3.0)]
        );
    }

    #[test]
    fn remove_range_recompresses_compressed_and_buffered_samples() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();
        chunk.add_sample_inner(Sample::new(30, 3.0)).unwrap();

        // 10 and 20 are encoded; 30 is still an append-buffer entry.
        assert_eq!(chunk.compressed_len, 2);
        assert_eq!(chunk.buffered_len(), 1);

        assert_eq!(chunk.remove_range(10, 20).unwrap(), 2);
        assert_eq!(chunk.buffered_len(), 0);
        assert_eq!(chunk.compressed_len, 1);
        assert_eq!(chunk.samples().unwrap(), [Sample::new(30, 3.0)]);
    }

    #[test]
    fn recompression_rejects_mismatched_compressed_columns() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();
        chunk.encoded_values.truncate(size_of::<f64>());

        assert!(
            chunk
                .recompress_with(&[(30, DeltaOp::Update(3.0))])
                .is_err()
        );
    }

    #[test]
    fn bulk_merge_sorts_input_and_applies_duplicate_policy() {
        let expected_values = [
            (DuplicatePolicy::KeepFirst, 2.0),
            (DuplicatePolicy::KeepLast, 99.0),
            (DuplicatePolicy::Min, 2.0),
            (DuplicatePolicy::Max, 99.0),
            (DuplicatePolicy::Sum, 101.0),
        ];

        for (policy, expected_value) in expected_values {
            let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
            chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
            chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();

            let results = chunk
                .merge_samples_inner(&[Sample::new(30, 3.0), Sample::new(20, 99.0)], Some(policy))
                .unwrap();
            assert!(results.iter().all(SampleAddResult::is_ok));
            assert_eq!(
                chunk.samples().unwrap(),
                [
                    Sample::new(10, 1.0),
                    Sample::new(20, expected_value),
                    Sample::new(30, 3.0),
                ]
            );
        }
    }

    #[test]
    fn block_policy_rejects_late_duplicates_without_mutating_data() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, 1.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, 2.0)).unwrap();

        let result =
            chunk.merge_samples_inner(&[Sample::new(20, 99.0)], Some(DuplicatePolicy::Block));
        assert_eq!(result.unwrap(), [SampleAddResult::Duplicate]);
        assert_eq!(
            chunk.samples().unwrap(),
            [Sample::new(10, 1.0), Sample::new(20, 2.0)]
        );
    }

    #[test]
    fn iteration_preserves_float_bits_across_a_flush() {
        let mut chunk = BlockChunk::<RawDoubleCodec, 2>::new();
        chunk.add_sample_inner(Sample::new(10, -0.0)).unwrap();
        chunk.add_sample_inner(Sample::new(20, f64::NAN)).unwrap();
        chunk
            .add_sample_inner(Sample::new(30, f64::INFINITY))
            .unwrap();

        let values = chunk
            .iter()
            .unwrap()
            .map(|sample| sample.value.to_bits())
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            [
                (-0.0f64).to_bits(),
                f64::NAN.to_bits(),
                f64::INFINITY.to_bits()
            ]
        );
    }
}

#[cfg(test)]
mod chunk_tests {
    use super::BlockChunk;
    use crate::common::Sample;
    use crate::series::chunks::block::delta_bitpack_codec::DeltaBitpackCodec;
    use crate::series::chunks::block::test_codecs::RawDoubleCodec;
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
