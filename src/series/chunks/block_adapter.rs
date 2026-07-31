//! Adapter for codecs that compress complete blocks of samples rather than a stream.

use crate::common::{Sample, Timestamp};
use crate::error::{TsdbError, TsdbResult};
use crate::series::{DuplicatePolicy, SampleAddResult};
use std::marker::PhantomData;

/// A stateless codec for an ordered, duplicate-free block of samples.
///
/// The timestamp and value slices represent parallel sample columns and must
/// have identical lengths. Implementations preserve the timestamp order.
pub(crate) trait BlockEncoder {
    fn encode(timestamps: &[Timestamp], values: &[f64]) -> TsdbResult<Vec<u8>>;
    fn decode(data: &[u8]) -> TsdbResult<(Vec<Timestamp>, Vec<f64>)>;
}

/// Buffers append-oriented writes for a block codec and rebuilds the encoded block on flush.
///
/// `encoded` and `append_buffer` are each ordered by timestamp. The latter only contains
/// timestamps greater than the encoded block's last timestamp.
#[derive(Debug, Clone)]
pub(crate) struct BlockChunkAdapter<E, const APPEND_BUFFER_SIZE: usize> {
    encoded: Vec<u8>,
    append_buffer: Vec<Sample>,
    compressed_len: usize,
    compressed_first_timestamp: Option<Timestamp>,
    compressed_last_timestamp: Option<Timestamp>,
    marker: PhantomData<E>,
}

impl<E, const APPEND_BUFFER_SIZE: usize> Default for BlockChunkAdapter<E, APPEND_BUFFER_SIZE>
where
    E: BlockEncoder,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<E, const APPEND_BUFFER_SIZE: usize> BlockChunkAdapter<E, APPEND_BUFFER_SIZE>
where
    E: BlockEncoder,
{
    pub(crate) fn new() -> Self {
        assert!(
            APPEND_BUFFER_SIZE > 0,
            "append buffer size must be non-zero"
        );
        Self {
            encoded: Vec::new(),
            append_buffer: Vec::with_capacity(APPEND_BUFFER_SIZE),
            compressed_len: 0,
            compressed_first_timestamp: None,
            compressed_last_timestamp: None,
            marker: PhantomData,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.compressed_len + self.append_buffer.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn encoded_len(&self) -> usize {
        self.encoded.len()
    }

    pub(crate) fn buffered_len(&self) -> usize {
        self.append_buffer.len()
    }

    pub(crate) fn first_timestamp(&self) -> Option<Timestamp> {
        self.compressed_first_timestamp
            .or_else(|| self.append_buffer.first().map(|sample| sample.timestamp))
    }

    pub(crate) fn last_timestamp(&self) -> Option<Timestamp> {
        self.append_buffer
            .last()
            .map(|sample| sample.timestamp)
            .or(self.compressed_last_timestamp)
    }

    pub(crate) fn add_sample(&mut self, sample: Sample) -> TsdbResult<()> {
        self.add_with_policy(sample, DuplicatePolicy::Block)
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
        Ok(self
            .decode_compressed()?
            .into_iter()
            .chain(self.append_buffer.iter().copied()))
    }

    pub(crate) fn get_range(&self, start: Timestamp, end: Timestamp) -> TsdbResult<Vec<Sample>> {
        Ok(self
            .iter()?
            .filter(|sample| sample.timestamp >= start && sample.timestamp <= end)
            .collect())
    }

    fn add_with_policy(&mut self, sample: Sample, policy: DuplicatePolicy) -> TsdbResult<()> {
        if self.compressed_len == 0
            || self
                .compressed_last_timestamp
                .is_some_and(|timestamp| sample.timestamp > timestamp)
        {
            Self::insert_sample(&mut self.append_buffer, sample, policy)?;
            if self.append_buffer.len() >= APPEND_BUFFER_SIZE {
                self.flush()?;
            }
            return Ok(());
        }

        let mut pending = self.append_buffer.clone();
        Self::insert_sample(&mut pending, sample, policy)?;
        self.recompress_with(&pending, policy)
    }

    fn insert_sample(
        samples: &mut Vec<Sample>,
        sample: Sample,
        policy: DuplicatePolicy,
    ) -> TsdbResult<()> {
        match samples.binary_search_by_key(&sample.timestamp, |item| item.timestamp) {
            Ok(index) => {
                samples[index].value =
                    policy.duplicate_value(sample.timestamp, samples[index].value, sample.value)?;
            }
            Err(index) => samples.insert(index, sample),
        }
        Ok(())
    }

    fn flush(&mut self) -> TsdbResult<()> {
        if self.append_buffer.is_empty() {
            return Ok(());
        }
        let pending = self.append_buffer.clone();
        self.recompress_with(&pending, DuplicatePolicy::KeepLast)
    }

    fn recompress_with(&mut self, pending: &[Sample], policy: DuplicatePolicy) -> TsdbResult<()> {
        let compressed = self.decode_compressed()?;
        let merged = merge_ordered_samples(&compressed, pending, policy)?;
        let timestamps = merged
            .iter()
            .map(|sample| sample.timestamp)
            .collect::<Vec<_>>();
        let values = merged.iter().map(|sample| sample.value).collect::<Vec<_>>();
        let encoded = E::encode(&timestamps, &values)?;
        self.commit_encoded(encoded, &merged);
        Ok(())
    }

    fn decode_compressed(&self) -> TsdbResult<Vec<Sample>> {
        if self.compressed_len == 0 {
            return Ok(Vec::new());
        }

        let (timestamps, values) = E::decode(&self.encoded)?;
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

    fn commit_encoded(&mut self, encoded: Vec<u8>, samples: &[Sample]) {
        self.encoded = encoded;
        self.append_buffer.clear();
        self.compressed_len = samples.len();
        self.compressed_first_timestamp = samples.first().map(|sample| sample.timestamp);
        self.compressed_last_timestamp = samples.last().map(|sample| sample.timestamp);
    }
}

fn merge_ordered_samples(
    left: &[Sample],
    right: &[Sample],
    policy: DuplicatePolicy,
) -> TsdbResult<Vec<Sample>> {
    let mut merged = Vec::with_capacity(left.len() + right.len());
    let mut left_index = 0;
    let mut right_index = 0;

    while left_index < left.len() && right_index < right.len() {
        let left_sample = left[left_index];
        let right_sample = right[right_index];
        if left_sample.timestamp < right_sample.timestamp {
            merged.push(left_sample);
            left_index += 1;
        } else if left_sample.timestamp > right_sample.timestamp {
            merged.push(right_sample);
            right_index += 1;
        } else {
            merged.push(Sample {
                timestamp: left_sample.timestamp,
                value: policy.duplicate_value(
                    left_sample.timestamp,
                    left_sample.value,
                    right_sample.value,
                )?,
            });
            left_index += 1;
            right_index += 1;
        }
    }

    merged.extend_from_slice(&left[left_index..]);
    merged.extend_from_slice(&right[right_index..]);
    Ok(merged)
}

#[cfg(test)]
mod tests {
    use super::{BlockChunkAdapter, BlockEncoder};
    use crate::common::{Sample, Timestamp};
    use crate::error::{TsdbError, TsdbResult};
    use crate::series::{DuplicatePolicy, SampleAddResult};

    struct RawSampleEncoder;

    impl BlockEncoder for RawSampleEncoder {
        fn encode(timestamps: &[Timestamp], values: &[f64]) -> TsdbResult<Vec<u8>> {
            if timestamps.len() != values.len() {
                return Err(TsdbError::ChunkEncoding);
            }

            let mut bytes = Vec::with_capacity(timestamps.len() * 16);
            for (&timestamp, &value) in timestamps.iter().zip(values) {
                bytes.extend_from_slice(&timestamp.to_le_bytes());
                bytes.extend_from_slice(&value.to_bits().to_le_bytes());
            }
            Ok(bytes)
        }

        fn decode(bytes: &[u8]) -> TsdbResult<(Vec<Timestamp>, Vec<f64>)> {
            if !bytes.len().is_multiple_of(16) {
                return Err(TsdbError::ChunkDecoding);
            }
            let mut timestamps = Vec::with_capacity(bytes.len() / 16);
            let mut values = Vec::with_capacity(bytes.len() / 16);
            for chunk in bytes.chunks_exact(16) {
                timestamps.push(i64::from_le_bytes(chunk[..8].try_into().unwrap()));
                values.push(f64::from_bits(u64::from_le_bytes(
                    chunk[8..].try_into().unwrap(),
                )));
            }
            Ok((timestamps, values))
        }
    }

    #[test]
    fn flushes_at_the_configured_sample_count() {
        let mut adapter = BlockChunkAdapter::<RawSampleEncoder, 2>::new();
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
        let mut adapter = BlockChunkAdapter::<RawSampleEncoder, 3>::new();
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
    fn bulk_merge_sorts_input_and_applies_duplicate_policy() {
        let expected_values = [
            (DuplicatePolicy::KeepFirst, 2.0),
            (DuplicatePolicy::KeepLast, 99.0),
            (DuplicatePolicy::Min, 2.0),
            (DuplicatePolicy::Max, 99.0),
            (DuplicatePolicy::Sum, 101.0),
        ];

        for (policy, expected_value) in expected_values {
            let mut adapter = BlockChunkAdapter::<RawSampleEncoder, 2>::new();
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
        let mut adapter = BlockChunkAdapter::<RawSampleEncoder, 2>::new();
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
        let mut adapter = BlockChunkAdapter::<RawSampleEncoder, 2>::new();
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
