//! Merging a batch of samples into a [`BlockChunk`].
//!
//! Resolving one write against what the chunk already holds means finding the sample
//! underneath it, and in a block-compressed chunk that means decoding a column. Doing it a
//! sample at a time therefore decodes the block once per sample, which is what this module
//! exists to avoid: the batch is sorted, and block and batch then advance together in a
//! single pass whatever the batch size.
//!
//! Where the batch ends up is a second question, and the duplicate policy answers it.
//! `KeepLast` takes the incoming value outright, so the writes can simply be left standing
//! over the block in the append buffer and the encoded columns never touched. Every other
//! policy has to read what is stored, and reading it is the same walk that rebuilds the
//! block: the batch is resolved and the replacement columns produced together, so the
//! block is decoded once for the batch rather than once to resolve and again to re-encode.

use super::{BlockChunk, DeltaOp, insert_sample};
use crate::common::{Sample, Timestamp};
use crate::error::{TsdbError, TsdbResult};
use crate::series::chunks::block::types::{DoubleCodec, TimestampCodec};
use crate::series::{DuplicatePolicy, SampleAddResult};

impl<D, const APPEND_BUFFER_SIZE: usize, T> BlockChunk<D, APPEND_BUFFER_SIZE, T>
where
    D: DoubleCodec,
    T: TimestampCodec,
{
    /// Merges a whole batch, walking the encoded block once rather than once per sample.
    ///
    /// Sorting the batch is what makes that possible: the block and the batch then advance
    /// together in a single pass, so the cost of resolving `samples` against what is
    /// already encoded is one walk of the block whatever the batch size. Which columns that
    /// walk has to decode depends on the policy - see [`needs_block_values`].
    pub(super) fn merge_samples_inner(
        &mut self,
        samples: &[Sample],
        duplicate_policy: Option<DuplicatePolicy>,
    ) -> TsdbResult<Vec<SampleAddResult>> {
        let policy = duplicate_policy.unwrap_or(DuplicatePolicy::KeepLast);
        let mut results = vec![SampleAddResult::default(); samples.len()];
        if samples.is_empty() {
            return Ok(results);
        }

        let mut sorted = samples.iter().copied().enumerate().collect::<Vec<_>>();
        sorted.sort_by_key(|(_, sample)| sample.timestamp);

        if needs_block_values(&sorted, policy, self.block_horizon()) {
            self.merge_into_block(&sorted, policy, &mut results)?;
        } else {
            self.merge_into_buffer(&sorted, policy, &mut results)?;
        }

        Ok(results)
    }

    /// Applies a batch that never has to read what the block holds.
    ///
    /// The block stays encoded: the writes land in the append buffer, shadowing whatever
    /// sits underneath them, and only the timestamp column is walked - just far enough to
    /// tell which of them shadow anything at all.
    fn merge_into_buffer(
        &mut self,
        sorted: &[(usize, Sample)],
        policy: DuplicatePolicy,
        results: &mut [SampleAddResult],
    ) -> TsdbResult<()> {
        let mut pending = self.buffer.clone();
        let shadowed = {
            let block = self
                .timestamp_codec
                .iter(&self.encoded_timestamps)
                .map_err(|_| TsdbError::ChunkDecoding)?;
            merge_pending(
                &mut pending,
                block,
                self.block_horizon(),
                sorted,
                policy,
                results,
            )?
        };

        // The batch is staged in `pending`, so the buffer it replaces is still whole. It
        // goes back if the flush the batch triggers fails: a merge that returns an error
        // must not leave any of the batch readable (see `insert_buffered`).
        let previous = std::mem::replace(&mut self.buffer, pending);
        self.shadowed_count += shadowed;
        if let Err(error) = self.flush_if_due() {
            self.buffer = previous;
            self.shadowed_count -= shadowed;
            return Err(error);
        }
        Ok(())
    }

    /// Applies a batch that has to resolve against the block's values, folding it back in.
    ///
    /// Resolving the batch and building the columns that replace the block are one walk,
    /// so both columns are decoded once for the whole batch - not once to resolve and
    /// again to re-encode, and not once per sample.
    fn merge_into_block(
        &mut self,
        sorted: &[(usize, Sample)],
        policy: DuplicatePolicy,
        results: &mut [SampleAddResult],
    ) -> TsdbResult<()> {
        let mut rejections = std::iter::repeat_with(|| None)
            .take(results.len())
            .collect::<Vec<_>>();
        let rebuild = self.plan_rebuild(&self.buffer, sorted, policy, &mut rejections)?;

        for (input_index, sample) in sorted {
            results[*input_index] = match rejections[*input_index] {
                None => SampleAddResult::Ok(*sample),
                Some(_) => SampleAddResult::Duplicate,
            };
        }

        // A batch the policy rejected outright leaves the block exactly as it stands, and
        // encoding those columns to write back what it already holds is pure cost.
        if results.iter().any(SampleAddResult::is_ok) {
            self.encode_rebuild(rebuild)?;
        }
        Ok(())
    }
}

/// Whether resolving `sorted` means reading the values the block holds.
///
/// Only a write at or below `block_last` can land on an encoded sample, and only a policy
/// that folds the two values together needs to see the one underneath. When neither holds,
/// the batch never touches the value column.
fn needs_block_values(
    sorted: &[(usize, Sample)],
    policy: DuplicatePolicy,
    block_last: Option<Timestamp>,
) -> bool {
    let Some(last) = block_last else {
        return false;
    };
    sorted.iter().any(|(_, sample)| {
        sample.timestamp <= last && !resolves_without_block_value(policy, sample.value)
    })
}

/// Whether `policy` settles a collision at `value` without consulting the sample underneath
/// it.
///
/// `KeepLast` takes the incoming value outright and never rejects a duplicate, so a write
/// that lands on an encoded sample can wait in the append buffer instead of forcing the
/// block to be decoded and re-encoded around it. NaN is the exception:
/// [`DuplicatePolicy::duplicate_value`] resolves that the other way, keeping the value
/// already stored.
pub(super) fn resolves_without_block_value(policy: DuplicatePolicy, value: f64) -> bool {
    policy == DuplicatePolicy::KeepLast && !value.is_nan()
}

/// Merges `sorted` into `pending`, leaving the block's values encoded.
///
/// The caller has established that `policy` settles every collision here without reading
/// the sample underneath, so `block` yields only that block's timestamps, in ascending
/// order - enough to tell which writes stand on an encoded sample. `sorted` ascends too,
/// so the two advance together in one pass.
///
/// `block_last` bounds how far that walk goes: past the block's last timestamp there is
/// nothing left to collide with, and a batch of plain appends should not decode a
/// column to be told so.
///
/// Returns how many samples landed on top of a block sample the buffer was not already
/// standing on, which is what a caller that buffers `pending` owes the chunk's
/// `shadowed_count`.
fn merge_pending<I>(
    pending: &mut Vec<(Timestamp, DeltaOp)>,
    block: I,
    block_last: Option<Timestamp>,
    sorted: &[(usize, Sample)],
    policy: DuplicatePolicy,
    results: &mut [SampleAddResult],
) -> TsdbResult<usize>
where
    I: Iterator<Item = Timestamp>,
{
    let mut block = block.peekable();
    let mut shadowed = 0;

    for (input_index, sample) in sorted {
        let sample = *sample;
        let covers_block = if block_last.is_some_and(|last| sample.timestamp <= last) {
            while block.peek().is_some_and(|ts| *ts < sample.timestamp) {
                block.next();
            }
            block.peek() == Some(&sample.timestamp)
        } else {
            false
        };

        let outcome = match pending.binary_search_by_key(&sample.timestamp, |item| item.0) {
            // A pending write is what a read yields at this timestamp, so it - not the
            // block sample hidden underneath it - is what the policy resolves against,
            // and it already counts as shadowing whatever is under it. A tombstone
            // reads as absent, and `insert_sample` revives the slot outright.
            Ok(_) => insert_sample(pending, sample, policy).map(|_| false),
            Err(_) => {
                insert_sample(pending, sample, DuplicatePolicy::KeepLast).map(|_| covers_block)
            }
        };

        results[*input_index] = match outcome {
            Ok(shadows_block) => {
                shadowed += usize::from(shadows_block);
                SampleAddResult::Ok(sample)
            }
            Err(TsdbError::DuplicateSample(_)) => SampleAddResult::Duplicate,
            Err(error) => return Err(error),
        };
    }

    Ok(shadowed)
}

#[cfg(test)]
mod tests {
    use super::super::BlockChunk;
    use super::super::test_support::{PAGED_SERIES, SERIES, flushed, paged_chunk};
    use crate::common::Sample;
    use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
    use crate::series::chunks::ChunkOps;
    use crate::series::chunks::block::test_codecs::{CountingTimestampCodec, RawDoubleCodec};
    use crate::series::{DuplicatePolicy, SampleAddResult};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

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
        let mut chunk = flushed(&SERIES);
        // A pending write the block does not hold yet, so folding it in is something a
        // needless re-encode would visibly do.
        chunk.add_sample_inner(Sample::new(50, 5.0)).unwrap();
        let encoded = chunk.encoded_values().to_vec();

        let result =
            chunk.merge_samples_inner(&[Sample::new(20, 99.0)], Some(DuplicatePolicy::Block));

        assert_eq!(result.unwrap(), [SampleAddResult::Duplicate]);
        assert_eq!(
            chunk.samples().unwrap(),
            [
                Sample::new(10, 1.0),
                Sample::new(20, 2.0),
                Sample::new(30, 3.0),
                Sample::new(40, 4.0),
                Sample::new(50, 5.0),
            ]
        );
        // Nothing was accepted, so re-encoding the block would only write back what it
        // already holds.
        assert_eq!(chunk.encoded_values(), encoded);
        assert_eq!(chunk.buffered_len(), 1);
    }

    #[test]
    fn block_policy_rejects_only_the_duplicates_of_a_batch() {
        let mut chunk = flushed(&[Sample::new(10, 1.0), Sample::new(30, 3.0)]);

        let results = chunk
            .merge_samples_inner(
                &[Sample::new(30, 99.0), Sample::new(20, 2.0)],
                Some(DuplicatePolicy::Block),
            )
            .unwrap();

        assert_eq!(
            results,
            [
                SampleAddResult::Duplicate,
                SampleAddResult::Ok(Sample::new(20, 2.0))
            ]
        );
        assert_eq!(
            chunk.samples().unwrap(),
            [
                Sample::new(10, 1.0),
                Sample::new(20, 2.0),
                Sample::new(30, 3.0)
            ]
        );
    }

    #[test]
    fn keep_last_writes_over_the_block_without_re_encoding_it() {
        let mut chunk = flushed(&SERIES);
        let encoded_timestamps = chunk.encoded_timestamps().to_vec();
        let encoded_values = chunk.encoded_values().to_vec();

        let results = chunk
            .merge_samples_inner(
                &[
                    Sample::new(30, 99.0),
                    Sample::new(50, 5.0),
                    Sample::new(20, 88.0),
                ],
                Some(DuplicatePolicy::KeepLast),
            )
            .unwrap();

        assert!(results.iter().all(SampleAddResult::is_ok));
        assert_eq!(chunk.encoded_timestamps(), encoded_timestamps);
        assert_eq!(chunk.encoded_values(), encoded_values);
        assert_eq!(chunk.buffered_len(), 3);
        // Two of the three stand on an encoded sample; the append at 50 does not.
        assert_eq!(chunk.shadowed_count, 2);
        assert_eq!(chunk.len(), 5);
        assert_eq!(
            chunk.samples().unwrap(),
            [
                Sample::new(10, 1.0),
                Sample::new(20, 88.0),
                Sample::new(30, 99.0),
                Sample::new(40, 4.0),
                Sample::new(50, 5.0),
            ]
        );
    }

    #[test]
    fn a_keep_last_batch_never_decodes_the_value_column() {
        let decoded = Arc::new(AtomicUsize::new(0));
        let mut chunk = paged_chunk(&decoded, 16);
        for index in 0..PAGED_SERIES as i64 {
            chunk
                .add_sample_inner(Sample::new(index * 10, index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        // Encoding walked the column; the question is what the merge costs from here. The
        // batch stays inside the buffer's share of the byte budget, so no flush is due:
        // one that was would decode the column to fold the batch in, which is the flush's
        // cost and not the merge's.
        decoded.store(0, Ordering::Relaxed);
        let batch = (0..PAGED_SERIES as i64)
            .step_by(8)
            .map(|index| Sample::new(index * 10, -(index as f64)))
            .collect::<Vec<_>>();
        let results = chunk
            .merge_samples_inner(&batch, Some(DuplicatePolicy::KeepLast))
            .unwrap();
        assert_eq!(chunk.buffered_len(), batch.len());

        assert!(results.iter().all(SampleAddResult::is_ok));
        assert_eq!(
            decoded.load(Ordering::Relaxed),
            0,
            "keep-last takes the incoming value, so no stored value is worth decoding"
        );
        assert_eq!(chunk.len(), PAGED_SERIES);
        assert_eq!(chunk.iter().unwrap().count(), PAGED_SERIES);
        assert_eq!(chunk.samples().unwrap()[8], Sample::new(80, -8.0));
    }

    #[test]
    fn a_batch_of_appends_never_looks_at_the_block() {
        let decoded = Arc::new(AtomicUsize::new(0));
        let mut chunk = BlockChunk::<RawDoubleCodec, 512, CountingTimestampCodec>::with_codecs(
            RawDoubleCodec,
            CountingTimestampCodec::new(Arc::clone(&decoded)),
            DEFAULT_CHUNK_SIZE_BYTES,
        );
        for index in 0..PAGED_SERIES as i64 {
            chunk
                .add_sample_inner(Sample::new(index * 10, index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        decoded.store(0, Ordering::Relaxed);
        let batch = (PAGED_SERIES as i64..PAGED_SERIES as i64 + 30)
            .map(|index| Sample::new(index * 10, index as f64))
            .collect::<Vec<_>>();
        let results = chunk
            .merge_samples_inner(&batch, Some(DuplicatePolicy::KeepLast))
            .unwrap();

        assert!(results.iter().all(SampleAddResult::is_ok));
        assert_eq!(
            decoded.load(Ordering::Relaxed),
            0,
            "an append lands past everything encoded, so nothing there is worth decoding"
        );
        assert_eq!(chunk.len(), PAGED_SERIES + batch.len());
    }

    #[test]
    fn a_batch_that_needs_block_values_walks_the_block_once() {
        const PAGE: usize = 16;
        let decoded = Arc::new(AtomicUsize::new(0));
        let mut chunk = paged_chunk(&decoded, PAGE);
        for index in 0..PAGED_SERIES as i64 {
            chunk
                .add_sample_inner(Sample::new(index * 10, index as f64))
                .unwrap();
        }
        chunk.flush().unwrap();

        decoded.store(0, Ordering::Relaxed);
        let batch = (0..PAGED_SERIES as i64)
            .step_by(4)
            .map(|index| Sample::new(index * 10, 1.0))
            .collect::<Vec<_>>();
        let results = chunk
            .merge_samples_inner(&batch, Some(DuplicatePolicy::Sum))
            .unwrap();

        assert!(results.iter().all(SampleAddResult::is_ok));
        // Resolving the batch and building the columns that replace the block are the same
        // walk, so the value column is decoded once - not once to resolve and again to
        // re-encode, and certainly not that pair once per sample in the batch.
        let walks = decoded.load(Ordering::Relaxed);
        assert!(
            walks <= PAGED_SERIES + PAGE,
            "a {}-sample batch decoded {walks} of {PAGED_SERIES} values",
            batch.len()
        );
        assert_eq!(chunk.len(), PAGED_SERIES);
        assert_eq!(
            chunk.samples().unwrap()[..5],
            [
                Sample::new(0, 1.0),
                Sample::new(10, 1.0),
                Sample::new(20, 2.0),
                Sample::new(30, 3.0),
                Sample::new(40, 5.0),
            ]
        );
    }

    #[test]
    fn a_nan_write_still_resolves_against_the_block() {
        let mut chunk = flushed(&SERIES);

        let results = chunk
            .merge_samples_inner(
                &[Sample::new(20, f64::NAN)],
                Some(DuplicatePolicy::KeepLast),
            )
            .unwrap();

        // `KeepLast` resolves a NaN write the other way, keeping what is stored - which it
        // can only do by reading it.
        assert!(results.iter().all(SampleAddResult::is_ok));
        assert_eq!(chunk.samples().unwrap(), SERIES);
    }

    #[test]
    fn a_repeated_timestamp_resolves_against_the_write_before_it() {
        let mut chunk = flushed(&SERIES);

        let results = chunk
            .merge_samples_inner(
                &[Sample::new(20, 3.0), Sample::new(20, 4.0)],
                Some(DuplicatePolicy::Sum),
            )
            .unwrap();

        assert!(results.iter().all(SampleAddResult::is_ok));
        assert_eq!(chunk.samples().unwrap()[1], Sample::new(20, 9.0));
    }

    #[test]
    fn a_timestamp_repeated_in_a_keep_last_batch_shadows_once() {
        let mut chunk = flushed(&SERIES);

        let results = chunk
            .merge_samples_inner(
                &[Sample::new(20, 3.0), Sample::new(20, 4.0)],
                Some(DuplicatePolicy::KeepLast),
            )
            .unwrap();

        assert!(results.iter().all(SampleAddResult::is_ok));
        assert_eq!(chunk.buffered_len(), 1);
        assert_eq!(chunk.shadowed_count, 1);
        assert_eq!(chunk.len(), SERIES.len());
        assert_eq!(chunk.samples().unwrap()[1], Sample::new(20, 4.0));
    }

    #[test]
    fn a_write_below_the_block_extends_the_first_timestamp() {
        let mut chunk = flushed(&SERIES);

        let results = chunk
            .merge_samples_inner(&[Sample::new(5, 0.5)], Some(DuplicatePolicy::KeepLast))
            .unwrap();

        assert!(results.iter().all(SampleAddResult::is_ok));
        assert_eq!(chunk.buffered_len(), 1);
        // Nothing is encoded below the block, so the write stands on nothing.
        assert_eq!(chunk.shadowed_count, 0);
        assert_eq!(chunk.first_timestamp(), 5);
        assert_eq!(chunk.last_timestamp(), 40);
        assert_eq!(chunk.last_value(), 4.0);
        assert_eq!(chunk.len(), SERIES.len() + 1);
        assert_eq!(chunk.iter().unwrap().count(), SERIES.len() + 1);
    }

    #[test]
    fn reviving_a_tombstoned_slot_does_not_count_twice() {
        let mut chunk = flushed(&SERIES);
        assert!(chunk.delete_sample(20).unwrap());
        assert_eq!(chunk.shadowed_count, 1);

        let results = chunk
            .merge_samples_inner(&[Sample::new(20, 99.0)], Some(DuplicatePolicy::KeepLast))
            .unwrap();

        assert!(results.iter().all(SampleAddResult::is_ok));
        assert_eq!(chunk.buffered_len(), 1);
        assert_eq!(chunk.shadowed_count, 1);
        assert_eq!(chunk.len(), SERIES.len());
        assert_eq!(chunk.samples().unwrap()[1], Sample::new(20, 99.0));
    }
}

#[cfg(test)]
mod properties {
    //! The batched merge has to agree with the obvious specification: apply each sample in
    //! timestamp order, resolving a collision against whatever the chunk already yields
    //! there. Which tier a sample ends up in - folded into the encoded block, or left
    //! standing over it in the append buffer - must not show through, in the samples read
    //! back, in the reported length, or at the chunk's boundaries.

    use super::BlockChunk;
    use crate::common::{Sample, Timestamp};
    use crate::series::chunks::ChunkOps;
    use crate::series::chunks::block::test_codecs::RawDoubleCodec;
    use crate::series::{DuplicatePolicy, SampleAddResult};
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    const POLICIES: [DuplicatePolicy; 6] = [
        DuplicatePolicy::Block,
        DuplicatePolicy::KeepFirst,
        DuplicatePolicy::KeepLast,
        DuplicatePolicy::Min,
        DuplicatePolicy::Max,
        DuplicatePolicy::Sum,
    ];

    /// What a merge should leave behind, worked out one sample at a time.
    fn apply(
        model: &mut BTreeMap<Timestamp, f64>,
        batch: &[Sample],
        policy: DuplicatePolicy,
    ) -> Vec<Option<Timestamp>> {
        let mut results = vec![None; batch.len()];
        let mut order = batch.iter().copied().enumerate().collect::<Vec<_>>();
        order.sort_by_key(|(_, sample)| sample.timestamp);

        for (input_index, sample) in order {
            let resolved = match model.get(&sample.timestamp) {
                Some(existing) => policy.duplicate_value(sample.timestamp, *existing, sample.value),
                None => Ok(sample.value),
            };
            if let Ok(value) = resolved {
                model.insert(sample.timestamp, value);
                results[input_index] = Some(sample.timestamp);
            }
        }

        results
    }

    /// The accepted timestamps, positionally - NaN values make the results themselves
    /// awkward to compare directly.
    fn accepted(results: &[SampleAddResult]) -> Vec<Option<Timestamp>> {
        results
            .iter()
            .map(|result| match result {
                SampleAddResult::Ok(sample) => Some(sample.timestamp),
                _ => None,
            })
            .collect()
    }

    fn bits(samples: impl IntoIterator<Item = Sample>) -> Vec<(Timestamp, u64)> {
        samples
            .into_iter()
            .map(|sample| (sample.timestamp, sample.value.to_bits()))
            .collect()
    }

    fn values() -> impl Strategy<Value = f64> {
        prop_oneof![
            8 => -1e6f64..1e6f64,
            1 => Just(0.0f64),
            1 => Just(f64::NAN),
        ]
    }

    /// A run of samples in strictly ascending order, as a chunk is written.
    fn series() -> impl Strategy<Value = Vec<Sample>> {
        prop::collection::vec((1i64..50i64, values()), 0..40).prop_map(|pairs| {
            let mut timestamp = 0;
            pairs
                .into_iter()
                .map(|(gap, value)| {
                    timestamp += gap;
                    Sample { timestamp, value }
                })
                .collect()
        })
    }

    /// A batch in no particular order, free to repeat a timestamp and to reach above,
    /// below, and into whatever the chunk already holds.
    fn batch() -> impl Strategy<Value = Vec<Sample>> {
        prop::collection::vec((0i64..1200i64, values()), 0..30).prop_map(|pairs| {
            pairs
                .into_iter()
                .map(|(timestamp, value)| Sample { timestamp, value })
                .collect()
        })
    }

    /// `APPEND_BUFFER_SIZE` decides how much of the batch is left standing over the block
    /// when the merge returns, so the property is checked at both extremes: a buffer that
    /// fills and flushes mid-run, and one that never does.
    fn check<const APPEND_BUFFER_SIZE: usize>(
        initial: &[Sample],
        batch: &[Sample],
        policy: DuplicatePolicy,
        delete_index: Option<usize>,
    ) -> Result<(), TestCaseError> {
        let mut chunk = BlockChunk::<RawDoubleCodec, APPEND_BUFFER_SIZE>::new();
        let mut model = BTreeMap::new();
        for sample in initial {
            chunk.add_sample_inner(*sample).unwrap();
            model.insert(sample.timestamp, sample.value);
        }

        // A tombstone left over a still-encoded sample is the case where the block and the
        // buffer disagree about what is there.
        if let Some(deleted) = delete_index.and_then(|index| initial.get(index)) {
            prop_assert!(chunk.delete_sample(deleted.timestamp).unwrap());
            model.remove(&deleted.timestamp);
        }

        let results = chunk.merge_samples_inner(batch, Some(policy)).unwrap();
        let expected = apply(&mut model, batch, policy);

        prop_assert_eq!(accepted(&results), expected);
        prop_assert_eq!(
            bits(chunk.iter().unwrap()),
            bits(
                model
                    .iter()
                    .map(|(timestamp, value)| Sample::new(*timestamp, *value))
            )
        );
        // What `shadowed_count` exists to keep true.
        prop_assert_eq!(chunk.len(), model.len());
        prop_assert_eq!(chunk.iter().unwrap().count(), model.len());

        if let (Some((first, _)), Some((last, last_value))) =
            (model.iter().next(), model.iter().next_back())
        {
            prop_assert_eq!(chunk.first_timestamp(), *first);
            prop_assert_eq!(chunk.last_timestamp(), *last);
            prop_assert_eq!(chunk.last_value().to_bits(), last_value.to_bits());
        }

        Ok(())
    }

    proptest! {
        #[test]
        fn a_merged_batch_reads_back_as_if_it_were_applied_one_sample_at_a_time(
            initial in series(),
            batch in batch(),
            policy_index in 0..POLICIES.len(),
            delete_index in prop::option::of(0usize..40),
        ) {
            let policy = POLICIES[policy_index];
            check::<8>(&initial, &batch, policy, delete_index)?;
            check::<256>(&initial, &batch, policy, delete_index)?;
        }
    }
}
