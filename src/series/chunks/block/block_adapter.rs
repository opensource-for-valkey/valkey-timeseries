//! Adapter for codecs that compress complete blocks of samples rather than a stream.

use crate::common::{Sample, Timestamp};
use crate::error::{TsdbError, TsdbResult};
use crate::series::{DuplicatePolicy, SampleAddResult};

use super::delta_for_codec::DeltaForCodec;
use super::double_codec::DoubleCodec;
use super::timestamp_codec::TimestampCodec;

#[derive(Debug, Clone, PartialEq)]
pub enum DeltaOp {
    Update(f64),
    Tombstone, // Represents a deleted sample
}
/// Buffers append-oriented writes for a block codec and rebuilds the encoded block on flush.
#[derive(Debug, Clone)]
pub(crate) struct BlockChunkAdapter<D, const APPEND_BUFFER_SIZE: usize, T = DeltaForCodec> {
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
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> Default for BlockChunkAdapter<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    fn default() -> Self {
        Self::with_codecs(D::default(), T::default())
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunkAdapter<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunkAdapter<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    pub(crate) fn with_codecs(double_codec: D, timestamp_codec: T) -> Self {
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
        }
    }

    /// Rebuilds an adapter from previously encoded blocks and their pending writes.
    ///
    /// The encoded columns are decoded once to recover the derived state (sample count,
    /// boundary timestamps, shadowed entries), which doubles as validation: anything that
    /// the codecs cannot decode back into a strictly ascending block is rejected here
    /// rather than surfacing as silent corruption on the first read.
    pub(crate) fn from_parts(
        double_codec: D,
        timestamp_codec: T,
        encoded_timestamps: Vec<u8>,
        encoded_values: Vec<u8>,
        buffer: Vec<(Timestamp, DeltaOp)>,
    ) -> TsdbResult<Self> {
        if !buffer.windows(2).all(|pair| pair[0].0 < pair[1].0) {
            return Err(TsdbError::ChunkDecoding);
        }

        let mut adapter = Self::with_codecs(double_codec, timestamp_codec);
        adapter.encoded_timestamps = encoded_timestamps;
        adapter.encoded_values = encoded_values;

        let timestamps = adapter
            .timestamp_codec
            .iter(&adapter.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .collect::<Vec<_>>();
        let values = adapter
            .double_codec
            .iter(&adapter.encoded_values)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .collect::<Vec<_>>();
        if timestamps.len() != values.len() || !timestamps.windows(2).all(|pair| pair[0] < pair[1])
        {
            return Err(TsdbError::ChunkDecoding);
        }

        adapter.compressed_len = timestamps.len();
        adapter.compressed_first_timestamp = timestamps.first().copied();
        adapter.compressed_last_timestamp = timestamps.last().copied();
        adapter.compressed_last_value = values.last().copied();
        adapter.shadowed_count = buffer
            .iter()
            .filter(|(timestamp, _)| timestamps.binary_search(timestamp).is_ok())
            .count();
        adapter.buffer = buffer;
        Ok(adapter)
    }

    /// Number of samples a full read of this adapter yields.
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
    /// adapter reports zero however large its append buffer was pre-sized.
    pub(crate) fn data_size(&self) -> usize {
        self.encoded_len() + self.buffered_size()
    }

    /// Bytes the writes buffered since the last rebuild occupy, uncompressed.
    pub(crate) fn buffered_size(&self) -> usize {
        self.buffer.len() * size_of::<(Timestamp, DeltaOp)>()
    }

    /// Bytes this adapter holds on the heap, including reserved-but-unused capacity.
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
    pub(crate) fn pending(&self) -> &[(Timestamp, DeltaOp)] {
        &self.buffer
    }

    pub(crate) fn first_timestamp(&self) -> Option<Timestamp> {
        self.compressed_first_timestamp
            .or_else(|| self.buffer.first().map(|sample| sample.0))
    }

    pub(crate) fn last_timestamp(&self) -> Option<Timestamp> {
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
    pub(crate) fn last_value(&self) -> Option<f64> {
        self.buffer
            .iter()
            .rev()
            .find_map(|(_, operation)| match operation {
                DeltaOp::Update(value) => Some(*value),
                DeltaOp::Tombstone => None,
            })
            .or(self.compressed_last_value)
    }

    pub(crate) fn add_sample(&mut self, sample: Sample) -> TsdbResult<()> {
        self.add_with_policy(sample, DuplicatePolicy::Block)
    }

    /// Adds `sample`, resolving a collision with an existing timestamp through `policy`.
    pub(crate) fn upsert_sample(
        &mut self,
        sample: Sample,
        policy: DuplicatePolicy,
    ) -> TsdbResult<()> {
        self.add_with_policy(sample, policy)
    }

    pub(crate) fn merge_samples(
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

    pub(crate) fn iter(&self) -> TsdbResult<impl Iterator<Item = Sample> + '_> {
        let values = self
            .double_codec
            .iter(&self.encoded_values)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        let timestamps = self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?;
        let iter = values
            .zip(timestamps)
            .map(|(value, timestamp)| Sample { timestamp, value });
        Ok(MergeSortIterator::new(iter, &self.buffer))
    }

    pub(crate) fn get_range(&self, start: Timestamp, end: Timestamp) -> TsdbResult<Vec<Sample>> {
        Ok(self
            .iter()?
            .filter(|sample| sample.timestamp >= start && sample.timestamp <= end)
            .collect())
    }

    /// Replaces the adapter's contents with `samples`, which must be strictly ascending.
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
    pub(crate) fn remove_range(&mut self, start: Timestamp, end: Timestamp) -> TsdbResult<usize> {
        if start > end || self.is_empty() {
            return Ok(0);
        }
        if self.first_timestamp().is_some_and(|first| end < first)
            || self.last_timestamp().is_some_and(|last| start > last)
        {
            return Ok(0);
        }

        let samples = self.samples()?;
        let retained = samples
            .iter()
            .copied()
            .filter(|sample| sample.timestamp < start || sample.timestamp > end)
            .collect::<Vec<_>>();
        let removed = samples.len() - retained.len();
        if removed > 0 {
            self.set_data(&retained)?;
        }
        Ok(removed)
    }

    /// Discards every sample, keeping the configured codecs.
    pub(crate) fn clear(&mut self) {
        self.encoded_timestamps.clear();
        self.encoded_values.clear();
        self.buffer.clear();
        self.compressed_len = 0;
        self.compressed_first_timestamp = None;
        self.compressed_last_timestamp = None;
        self.compressed_last_value = None;
        self.shadowed_count = 0;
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
    pub(crate) fn delete_sample(&mut self, timestamp: Timestamp) -> TsdbResult<bool> {
        match self.buffer.binary_search_by_key(&timestamp, |item| item.0) {
            Ok(index) => match self.buffer[index].1 {
                DeltaOp::Update(_) => {
                    // Updates are only ever buffered past the compressed block, so there is
                    // no older sample for this timestamp that the removal would expose.
                    self.buffer.remove(index);
                    Ok(true)
                }
                DeltaOp::Tombstone => Ok(false),
            },
            Err(index) => {
                if !self.compressed_contains(timestamp)? {
                    return Ok(false);
                }
                if self.compressed_first_timestamp == Some(timestamp)
                    || self.compressed_last_timestamp == Some(timestamp)
                {
                    let mut pending = self.buffer.clone();
                    pending.insert(index, (timestamp, DeltaOp::Tombstone));
                    self.recompress_with(&pending)?;
                } else {
                    self.buffer.insert(index, (timestamp, DeltaOp::Tombstone));
                    self.shadowed_count += 1;
                }
                Ok(true)
            }
        }
    }

    fn compressed_contains(&self, timestamp: Timestamp) -> TsdbResult<bool> {
        if self.compressed_len == 0
            || self
                .compressed_first_timestamp
                .is_some_and(|first| timestamp < first)
            || self
                .compressed_last_timestamp
                .is_some_and(|last| timestamp > last)
        {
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
        let pending = self.buffer.clone();
        self.recompress_with(&pending)
    }

    fn recompress_with(&mut self, pending: &[(Timestamp, DeltaOp)]) -> TsdbResult<()> {
        if !pending.is_sorted_by_key(|sample| sample.0) {
            return Err(TsdbError::ChunkEncoding);
        }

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

        let timestamps = self
            .timestamp_codec
            .iter(&self.encoded_timestamps)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .collect::<Vec<_>>();
        let values = self
            .double_codec
            .iter(&self.encoded_values)
            .map_err(|_| TsdbError::ChunkDecoding)?
            .collect::<Vec<_>>();
        if timestamps.len() != self.compressed_len
            || values.len() != self.compressed_len
            || !timestamps.windows(2).all(|pair| pair[0] < pair[1])
        {
            return Err(TsdbError::ChunkDecoding);
        }
        Ok(timestamps
            .into_iter()
            .zip(values)
            .map(|(timestamp, value)| Sample { timestamp, value })
            .collect())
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
            if previous_timestamp.is_some_and(|previous| timestamp <= previous) {
                return Err(TsdbError::ChunkDecoding);
            }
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
pub struct MergeSortIterator<'a, I: Iterator<Item = Sample> + 'a> {
    block_iter: std::iter::Peekable<I>,
    delta_iter: std::iter::Peekable<std::slice::Iter<'a, (i64, DeltaOp)>>,
}

impl<'a, I: Iterator<Item = Sample> + 'a> MergeSortIterator<'a, I> {
    pub fn new(block_iter: I, delta_map: &'a [(i64, DeltaOp)]) -> Self {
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

#[cfg(test)]
mod tests {
    use super::{BlockChunkAdapter, DeltaOp};
    use crate::common::Sample;
    use crate::series::chunks::block::double_codec::DoubleCodec;
    use crate::series::chunks::block::test_codecs::{RawDoubleCodec, RawTimestampCodec};
    use crate::series::{DuplicatePolicy, SampleAddResult};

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
    fn supports_a_custom_timestamp_codec() {
        let mut adapter = BlockChunkAdapter::<RawDoubleCodec, 2, RawTimestampCodec>::default();
        adapter.add_sample(Sample::new(10, 1.0)).unwrap();
        adapter.add_sample(Sample::new(20, 2.0)).unwrap();

        assert_eq!(
            adapter.samples().unwrap(),
            [Sample::new(10, 1.0), Sample::new(20, 2.0)]
        );
    }

    #[test]
    fn flushes_at_the_configured_sample_count() {
        let mut adapter = BlockChunkAdapter::<RawDoubleCodec, 2>::new();
        adapter.add_sample(Sample::new(10, 1.0)).unwrap();
        assert_eq!(adapter.buffered_len(), 1);
        assert_eq!(adapter.encoded_len(), 0);

        adapter.add_sample(Sample::new(20, 2.0)).unwrap();
        assert_eq!(adapter.buffered_len(), 0);
        assert_eq!(
            adapter.samples().unwrap(),
            [Sample::new(10, 1.0), Sample::new(20, 2.0)]
        );
    }

    #[test]
    fn late_insert_recompresses_with_pending_samples() {
        let mut adapter = BlockChunkAdapter::<RawDoubleCodec, 3>::new();
        adapter.add_sample(Sample::new(10, 1.0)).unwrap();
        adapter.add_sample(Sample::new(30, 3.0)).unwrap();
        adapter.add_sample(Sample::new(40, 4.0)).unwrap();
        adapter.add_sample(Sample::new(50, 5.0)).unwrap();

        assert_eq!(adapter.buffered_len(), 1);
        adapter.add_sample(Sample::new(20, 2.0)).unwrap();

        assert_eq!(adapter.buffered_len(), 0);
        assert_eq!(
            adapter.iter().unwrap().collect::<Vec<_>>(),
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
        let mut adapter = BlockChunkAdapter::<RawDoubleCodec, 2>::new();
        adapter.add_sample(Sample::new(10, 1.0)).unwrap();
        adapter.add_sample(Sample::new(20, 2.0)).unwrap();

        assert!(adapter.delete_sample(10).unwrap());
        adapter.add_sample(Sample::new(30, 3.0)).unwrap();

        assert_eq!(
            adapter.samples().unwrap(),
            [Sample::new(20, 2.0), Sample::new(30, 3.0)]
        );
    }

    #[test]
    fn recompression_rejects_mismatched_compressed_columns() {
        let mut adapter = BlockChunkAdapter::<RawDoubleCodec, 2>::new();
        adapter.add_sample(Sample::new(10, 1.0)).unwrap();
        adapter.add_sample(Sample::new(20, 2.0)).unwrap();
        adapter.encoded_values.truncate(size_of::<f64>());

        assert!(
            adapter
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
            let mut adapter = BlockChunkAdapter::<RawDoubleCodec, 2>::new();
            adapter.add_sample(Sample::new(10, 1.0)).unwrap();
            adapter.add_sample(Sample::new(20, 2.0)).unwrap();

            let results = adapter
                .merge_samples(&[Sample::new(30, 3.0), Sample::new(20, 99.0)], Some(policy))
                .unwrap();
            assert!(results.iter().all(SampleAddResult::is_ok));
            assert_eq!(
                adapter.samples().unwrap(),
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
        let mut adapter = BlockChunkAdapter::<RawDoubleCodec, 2>::new();
        adapter.add_sample(Sample::new(10, 1.0)).unwrap();
        adapter.add_sample(Sample::new(20, 2.0)).unwrap();

        let result = adapter.merge_samples(&[Sample::new(20, 99.0)], Some(DuplicatePolicy::Block));
        assert_eq!(result.unwrap(), [SampleAddResult::Duplicate]);
        assert_eq!(
            adapter.samples().unwrap(),
            [Sample::new(10, 1.0), Sample::new(20, 2.0)]
        );
    }

    #[test]
    fn iteration_preserves_float_bits_across_a_flush() {
        let mut adapter = BlockChunkAdapter::<RawDoubleCodec, 2>::new();
        adapter.add_sample(Sample::new(10, -0.0)).unwrap();
        adapter.add_sample(Sample::new(20, f64::NAN)).unwrap();
        adapter.add_sample(Sample::new(30, f64::INFINITY)).unwrap();

        let values = adapter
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
