//! The contracts the series layer holds a [`BlockChunk`] to.
//!
//! [`ChunkOps`] is the storage-agnostic sample interface every encoding implements, and
//! [`Chunk`] adds what only an owned chunk can do - splitting itself, and persisting.
//! Nothing here decides anything: each method routes to the inherent one that knows about
//! the chunk's two tiers, so this module is where the vocabulary of the series layer meets
//! the vocabulary of the block.
//!
//! That includes when a write pays to be folded in: a write path buffers, decides whether
//! a flush is due, and takes the write back if that flush fails, all in one place
//! (`BlockChunk::flush_if_due`). A second flush here, after the write had returned, would
//! be a second way for a write to fail with nothing left to undo it.

use super::BlockChunk;
use crate::common::logging::log_warning;
use crate::common::rdb::RdbSerializable;
use crate::common::{SAMPLE_SIZE, Sample, Timestamp};
use crate::error::{TsdbError, TsdbResult};
use crate::iterators::SampleIter;
use crate::series::chunks::block::types::{DoubleCodec, TimestampCodec};
use crate::series::chunks::chunk::{Chunk, ChunkOps, MIN_SAMPLES_FOR_BPS_ESTIMATE};
use crate::series::{DuplicatePolicy, SampleAddResult};
use valkey_module::digest::Digest;
use valkey_module::{RedisModuleIO, ValkeyResult};

impl<D, const APPEND_BUFFER_SIZE: usize, T> ChunkOps for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    fn range_iter(&self, start: Timestamp, end: Timestamp) -> SampleIter<'_> {
        SampleIter::Boxed(block_iter(BlockChunk::range_iter(self, start, end)))
    }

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
        self.add_sample_inner(*sample)
    }

    fn get_range(&self, start: Timestamp, end: Timestamp) -> TsdbResult<Vec<Sample>> {
        BlockChunk::get_range(self, start, end)
    }

    fn upsert_sample(&mut self, sample: Sample, dp_policy: DuplicatePolicy) -> TsdbResult<bool> {
        let before = self.len();
        self.upsert_sample_inner(sample, dp_policy)?;
        Ok(self.len() > before)
    }

    fn merge_samples(
        &mut self,
        samples: &[Sample],
        dp_policy: Option<DuplicatePolicy>,
    ) -> TsdbResult<Vec<SampleAddResult>> {
        self.merge_samples_inner(samples, dp_policy)
    }

    fn optimize(&mut self) -> TsdbResult<()> {
        self.flush()?;
        self.shrink_to_fit();
        Ok(())
    }

    fn is_full(&self) -> bool {
        self.data_size() >= self.max_size
    }

    fn append_until_full(&mut self, samples: &[Sample]) -> (usize, Option<TsdbError>) {
        self.fill(samples)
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

/// Adapts the chunk's fallible iterator to the read paths, which hand back an iterator
/// rather than a result.
///
/// Only a corrupt payload gets here - the block codecs validate their buffer up front, and
/// everything past that point decodes infallibly. There is nothing useful to return but an
/// empty read, so the failure goes to the log rather than passing silently.
fn block_iter<'a>(
    decoded: TsdbResult<impl Iterator<Item = Sample> + 'a>,
) -> Box<dyn Iterator<Item = Sample> + 'a> {
    match decoded {
        Ok(iter) => Box::new(iter),
        Err(_) => {
            log_warning("TSDB: could not decode a block chunk; reading it as empty");
            Box::new(std::iter::empty())
        }
    }
}

impl<D, const APPEND_BUFFER_SIZE: usize, T> Chunk for BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec + Default,
    T: TimestampCodec + Default,
{
    fn split(&mut self) -> TsdbResult<Self> {
        // Strictly: both halves are written back from this read, so a short one would
        // drop every sample past it for good.
        let samples = self.decode_all()?;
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

#[cfg(test)]
mod chunk_tests {
    use super::super::DeltaOp;
    use super::BlockChunk;
    use crate::common::{Sample, Timestamp};
    use crate::series::chunks::block::delta_bitpack_codec::DeltaBitpackCodec;
    use crate::series::chunks::block::test_codecs::{FailingDoubleCodec, RawDoubleCodec};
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
    fn a_write_folds_the_buffer_in_once_it_costs_a_quarter_of_the_budget() {
        // A budget one pending write fits comfortably inside, and two do not. Sizing it off
        // the entry the buffer actually stores keeps the test honest if that entry grows.
        let pending = size_of::<(Timestamp, DeltaOp)>();
        let mut chunk = BlockChunk::<RawDoubleCodec, 64>::with_max_size(pending * 6);

        chunk.add_sample(&Sample::new(10, 1.0)).unwrap();
        assert_eq!(
            (chunk.buffered_len(), chunk.encoded_len()),
            (1, 0),
            "one pending write is still cheaper to defer than to fold in"
        );

        chunk.add_sample(&Sample::new(20, 2.0)).unwrap();
        assert_eq!(
            chunk.buffered_len(),
            0,
            "past a quarter of the budget the uncompressed buffer costs more than it saves"
        );
        assert!(chunk.encoded_len() > 0);
        assert_eq!(
            chunk.samples().unwrap(),
            [Sample::new(10, 1.0), Sample::new(20, 2.0)]
        );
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
    fn upsert_reports_whether_the_chunk_grew() {
        let mut chunk = filled(5);

        // Overwriting an existing timestamp leaves the count alone; a new one raises it.
        assert!(
            !chunk
                .upsert_sample(Sample::new(30, 99.0), DuplicatePolicy::KeepLast)
                .unwrap()
        );
        assert_eq!(chunk.len(), 5);
        assert!(
            chunk
                .upsert_sample(Sample::new(35, 7.0), DuplicatePolicy::KeepLast)
                .unwrap()
        );
        assert_eq!(chunk.len(), 6);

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

        // Unordered or duplicate input is rejected before anything is overwritten.
        assert!(
            chunk
                .set_data(&[Sample::new(20, 1.0), Sample::new(10, 2.0)])
                .is_err()
        );
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(3));

        assert!(
            chunk
                .set_data(&[Sample::new(10, 1.0), Sample::new(10, 2.0)])
                .is_err()
        );
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(3));
    }

    #[test]
    fn set_data_preserves_existing_samples_when_compression_fails() {
        let mut chunk = BlockChunk::<FailingDoubleCodec, 4>::new();
        chunk.set_data(&samples(3)).unwrap();

        assert!(
            chunk
                .set_data(&[Sample::new(10, 1.0), Sample::new(20, -999.0)])
                .is_err()
        );
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(3));
    }

    /// A chunk whose value codec refuses [`UNENCODABLE`], so a test can make a flush fail.
    type FailingChunk = BlockChunk<FailingDoubleCodec, 4>;
    const UNENCODABLE: f64 = -999.0;

    // A write is buffered first and folded in afterwards, and the fold can fail. The series
    // layer counts, replicates and reports a write by its result, so a write that returns an
    // error has to leave the chunk reading exactly as it did before.
    #[test]
    fn an_append_whose_flush_fails_is_not_stored() {
        let mut chunk = FailingChunk::new();
        for sample in samples(3) {
            chunk.add_sample(&sample).unwrap();
        }

        // The fourth write fills the buffer, and the flush that triggers cannot encode it.
        assert!(chunk.add_sample(&Sample::new(40, UNENCODABLE)).is_err());

        assert_eq!(chunk.len(), 3);
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(3));

        // Nothing unencodable was left behind, so the chunk still takes the write and folds.
        chunk.add_sample(&Sample::new(40, 3.0)).unwrap();
        assert_eq!(chunk.buffered_len(), 0);
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(4));
    }

    #[test]
    fn an_append_whose_byte_budget_flush_fails_is_not_stored() {
        // Two pending writes are past this budget's share, long before the count threshold.
        let pending = size_of::<(Timestamp, DeltaOp)>();
        let mut chunk = BlockChunk::<FailingDoubleCodec, 64>::with_max_size(pending * 6);
        chunk.add_sample(&Sample::new(10, 1.0)).unwrap();

        assert!(chunk.add_sample(&Sample::new(20, UNENCODABLE)).is_err());

        assert_eq!(chunk.len(), 1);
        assert_eq!(
            chunk.iter().unwrap().collect::<Vec<_>>(),
            [Sample::new(10, 1.0)]
        );
    }

    #[test]
    fn an_upsert_whose_flush_fails_leaves_the_block_sample_it_stood_on() {
        let mut chunk = FailingChunk::new();
        for sample in samples(7) {
            chunk.add_sample(&sample).unwrap();
        }
        assert_eq!((chunk.compressed_len, chunk.buffered_len()), (4, 3));

        // 20 is encoded, so the write is buffered standing over it - the fourth entry.
        assert!(
            chunk
                .upsert_sample(Sample::new(20, UNENCODABLE), DuplicatePolicy::KeepLast)
                .is_err()
        );

        assert_eq!(chunk.len(), 7);
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(7));
    }

    #[test]
    fn an_upsert_whose_flush_fails_restores_the_pending_value_it_replaced() {
        // A loaded chunk can hold more pending writes than this build's threshold - here one
        // written with a larger buffer - so a write that only replaces an entry can be the
        // one that triggers a flush.
        let stored = [
            Sample::new(10, 1.0),
            Sample::new(20, UNENCODABLE),
            Sample::new(30, 3.0),
            Sample::new(40, 4.0),
        ];
        let mut source = BlockChunk::<FailingDoubleCodec, 64>::new();
        for sample in stored {
            source.add_sample(&sample).unwrap();
        }
        let mut encoded = Vec::new();
        source.serialize(&mut encoded);
        let mut chunk = FailingChunk::deserialize(&encoded).unwrap();
        assert_eq!(chunk.buffered_len(), 4);

        assert!(
            chunk
                .upsert_sample(Sample::new(30, 9.0), DuplicatePolicy::KeepLast)
                .is_err()
        );

        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), stored);
    }

    #[test]
    fn a_batch_whose_flush_fails_is_not_stored() {
        let mut chunk = FailingChunk::new();
        for sample in samples(6) {
            chunk.add_sample(&sample).unwrap();
        }
        assert_eq!((chunk.compressed_len, chunk.buffered_len()), (4, 2));

        // One write standing over an encoded sample and one append: four pending entries.
        let batch = [Sample::new(20, UNENCODABLE), Sample::new(70, 6.0)];
        assert!(
            chunk
                .merge_samples(&batch, Some(DuplicatePolicy::KeepLast))
                .is_err()
        );

        assert_eq!(chunk.len(), 6);
        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(6));
    }

    #[test]
    fn split_moves_the_upper_half_into_a_new_chunk() {
        let mut chunk = filled(7);
        let right = chunk.split().unwrap();

        assert_eq!(chunk.iter().unwrap().collect::<Vec<_>>(), samples(7)[..3]);
        assert_eq!(right.iter().unwrap().collect::<Vec<_>>(), samples(7)[3..]);
        assert_eq!(chunk.max_size(), right.max_size());
    }

    // The column iterators end early rather than fail mid-stream, so a block that no longer
    // decodes in full reads as a shorter one. Splitting writes back what it read, which
    // would make the loss permanent while reporting a successful split.
    #[test]
    fn split_refuses_a_block_that_decodes_short() {
        let mut chunk = filled(8);
        assert_eq!((chunk.compressed_len, chunk.buffered_len()), (8, 0));
        let values = chunk.encoded_values.len() - size_of::<f64>();
        chunk.encoded_values.truncate(values);
        let timestamps = chunk.encoded_timestamps.clone();

        assert!(chunk.split().is_err());

        assert_eq!(chunk.compressed_len, 8, "a refused split rewrites nothing");
        assert_eq!(chunk.encoded_timestamps, timestamps);
        assert_eq!(chunk.encoded_values.len(), values);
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
