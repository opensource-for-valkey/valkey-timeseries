use crate::common::context::key_for_display;
use crate::common::logging::log_warning;
use crate::common::threads::{ParMutRayon, request_par_threads};
use crate::common::{Sample, Timestamp};
use crate::series::bulk_add::{
    append_past_last, merge_prepared, merge_samples_into_series, prepare_merge,
};
use crate::series::{DuplicatePolicy, SampleAddResult, TimeSeries};
use orx_parallel::Par;
use smallvec::SmallVec;
use valkey_module::Context;

/// The samples a command carries for one series, with the index each one's result is reported
/// at.
///
/// The samples and indices are borrowed: a command lays every group's samples out in one array
/// and hands each group its part (see `TS.MADD`), so a group is a few words and a batch of a
/// hundred series does not copy a hundred sample buffers around.
pub struct PerSeriesSamples<'a> {
    series: &'a mut TimeSeries,
    /// In argument order.
    samples: &'a [Sample],
    /// `indices[i]` is where the result of `samples[i]` is written.
    indices: &'a [usize],
    /// Samples accepted by the merge, ascending by timestamp; consumed by the post-merge
    /// compaction pass. Left empty for a series without rules, which has no such pass.
    added: SmallVec<[Sample; 2]>,
    /// The accepted timestamps in the order the caller supplied them (MADD argument order),
    /// which `added` discards by sorting. Batch compaction replays it to classify back-fills
    /// (see `CompactionOp::Ingest`). Left empty when `added` is.
    added_order: SmallVec<[Timestamp; 2]>,
    /// The series' last timestamp before the merge: batch compaction uses it to tell
    /// guaranteed-fresh appends apart from samples that may have replaced existing values.
    prev_last: Option<Timestamp>,
}

impl<'a> PerSeriesSamples<'a> {
    /// `samples`, in argument order, for `series`; the result of `samples[i]` is reported at
    /// `indices[i]`. The two slices must be the same length.
    pub fn new(series: &'a mut TimeSeries, samples: &'a [Sample], indices: &'a [usize]) -> Self {
        assert_eq!(
            samples.len(),
            indices.len(),
            "every sample needs the index its result is reported at"
        );
        Self {
            series,
            samples,
            indices,
            added: SmallVec::new(),
            added_order: SmallVec::new(),
            prev_last: None,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }
}

/// Merges a collection of samples into a time series.
///
/// Delegates to the shared bulk-merge core ([`merge_samples_into_series`]) used by
/// `TS.ADDBULK`, so normalization (retention/rounding/IGNORE), chunk grouping and
/// parallel merging behave identically on both ingest paths.
///
/// ## Note
///
/// `samples` is in argument order, which carries meaning: retention and IGNORE are decided
/// item by item in that order, as sequential adds would (see `normalize_batch`). Only the
/// samples handed on to the chunk merge are sorted.
///
/// ### Arguments
///
/// * `samples` - A slice of samples to merge into the time series
/// * `policy_override` - Optional override for the duplicate policy to use when merging
///
/// ### Returns
///
/// A vector of `SampleAddResult` with the outcome for each sample.
///
pub(super) fn merge_samples(
    series: &mut TimeSeries,
    samples: &[Sample],
    policy_override: Option<DuplicatePolicy>,
) -> Vec<SampleAddResult> {
    if samples.is_empty() {
        return Vec::new();
    }

    let results = merge_samples_into_series(series, samples, policy_override);
    split_after_merge(series);
    results
}

/// The samples are stored by now and a failed split only leaves a chunk oversized, so it is
/// logged rather than returned (as in `bulk_insert_samples`): an error would make TS.MADD skip
/// compaction, the retention trim and replication for samples the series keeps.
fn split_after_merge(series: &mut TimeSeries) {
    if let Err(e) = series.split_chunks_if_needed() {
        let key = key_for_display(&series.key);
        log_warning(format!("TSDB: failed to split chunks for key '{key}': {e}"));
    }
}

/// Sample-equivalents one appended sample is worth in the dispatch decision
/// (see `common::threads::PARALLEL_MIN_WORK`): with this weight a batch goes
/// parallel from about 256 samples across at least two series. Settled by a
/// paired A/B of TS.MADD at 16, 128 and 1,024 samples per command.
const MADD_SAMPLE_WORK: usize = 16;

/// Merges samples across multiple series, supporting parallel processing when applicable.
///
/// The merge phase may run on worker threads, but compaction propagation runs afterwards,
/// sequentially on the calling (command) thread: it acquires destination-series guards and
/// must not lock the global context from inside the parallel section (the command thread
/// already holds the GIL, so a `ThreadSafeContext` lock there deadlocks the server).
///
/// ### Parameters
/// - `groups`: A slice of series with their related samples.
/// - `ctx`: Command context; when present, compaction rules are propagated after the merge.
/// - `results`: Where each sample's outcome is written, at the index it was given
///   (`PerSeriesSamples::new`). Slots of samples in no group are left as they are.
///
/// The retention trim is left to the caller, which must run `TimeSeries::apply_retention` on
/// every series afterwards (see the note at the end of the body).
pub fn multi_series_merge_samples(
    groups: Vec<PerSeriesSamples>,
    ctx: Option<&Context>,
    results: &mut [SampleAddResult],
) {
    if groups.is_empty() {
        return;
    }
    let mut groups = groups;
    let mut place = |index: usize, result: SampleAddResult| {
        if let Some(slot) = results.get_mut(index) {
            *slot = result;
        }
    };

    // Dispatch to the pool only when the batch carries real work. An append costs
    // more than decoding a sample (normalisation, duplicate handling, chunk
    // encode), hence the weight; below the threshold a plain loop on the calling
    // thread avoids the pool round trip *and* orx's per-call runner construction.
    let total_samples: usize = groups.iter().map(|g| g.samples.len()).sum();
    let threads = request_par_threads(groups.len(), total_samples * MADD_SAMPLE_WORK);
    if threads == 1 {
        // Straight into the caller's slots, with no per-group vector to fill and copy out of.
        for group in groups.iter_mut() {
            add_samples_internal(group, &mut place);
        }
    } else {
        let collected = groups
            .par_mut_rayon()
            .num_threads(threads)
            .map(add_samples_collected)
            .reduce(|mut acc, item| {
                acc.extend(item);
                acc
            })
            .unwrap_or_default();
        for (index, result) in collected {
            place(index, result);
        }
    }

    if let Some(ctx) = ctx {
        run_group_compactions(ctx, &mut groups);
    }

    // Retention is *not* applied here; the caller runs `TimeSeries::apply_retention` on each
    // series afterwards. The merge deliberately skips the eager trim so that
    // `add_group_sequentially`'s read-back still sees a sample which a later item in the same
    // batch pushed outside the window — that is what lets retention be decided ahead of the
    // duplicate policy (corpus: madd_retention_beats_duplicate_policy). The caller also reads
    // each series' pre-trim sample count first: the trim can drop more samples than the batch
    // added, which would hide the insert from the `TS.READ` wake-up.
    //
    // Deferring it does *not* leak expired samples into the destination buckets: compaction
    // aggregates through the retention-clamped `range_iter`, so a sample the trim is about to
    // evict is already invisible to the bucket recalculation.
}

/// Whether `samples`, in argument order, only extend the series: strictly ascending and all
/// past its last sample. Such a group has no upsert, back-fill or in-batch repeat, so it needs
/// none of the merge's sorting, normalizing and grouping by chunk: it is appended as it stands
/// (see [`append_past_last`]).
fn is_pure_append(series: &TimeSeries, samples: &[Sample]) -> bool {
    let mut newest = series.last_sample.map(|s| s.timestamp);
    samples.iter().all(|sample| {
        let ascending = newest.is_none_or(|ts| sample.timestamp > ts);
        newest = Some(sample.timestamp);
        ascending
    })
}

/// [`add_samples_internal`] for a worker thread, which cannot write the caller's slots.
fn add_samples_collected(input: &mut PerSeriesSamples) -> SmallVec<[(usize, SampleAddResult); 8]> {
    let mut results = SmallVec::new();
    add_samples_internal(input, &mut |index, result| results.push((index, result)));
    results
}

/// Applies one series' group and reports each sample's outcome through `emit`, as
/// `(input index, result)`.
fn add_samples_internal(
    input: &mut PerSeriesSamples,
    emit: &mut impl FnMut(usize, SampleAddResult),
) {
    input.prev_last = input.series.last_sample.map(|s| s.timestamp);
    // Only the compaction pass reads what the group stored, and a series without rules has
    // none.
    let record = !input.series.rules.is_empty();
    let (samples, indices) = (input.samples, input.indices);

    if let ([sample], [index]) = (samples, indices) {
        let result = input
            .series
            .add_deferring_retention(sample.timestamp, sample.value, None);
        if record && let SampleAddResult::Ok(added) = result {
            input.added.push(added);
            input.added_order.push(added.timestamp);
        }
        emit(*index, result);
        return;
    }
    if is_pure_append(input.series, samples) {
        // What single adds would do, encoded a chunk at a time, for a group of any size: the
        // `append_sorted` cases of `benches/ingest_batch.rs` take about 0.4x the time they took
        // through the merge below, from 16 samples to 4,096. The results arrive in timestamp
        // order, so `added` needs no sort.
        let (added, added_order) = (&mut input.added, &mut input.added_order);
        append_past_last(input.series, samples, &mut |at, result| {
            if record && let SampleAddResult::Ok(stored) = result {
                added.push(stored);
                added_order.push(stored.timestamp);
            }
            emit(indices[at], result);
        });
        return;
    }

    // The samples stay in INPUT order: `normalize_batch`'s retention gate is input-order
    // sensitive (it mirrors sequential TS.MADD — an item is TooOld only if it is older than the
    // floor established by items at or before it). The merge returns results in the same order
    // as the samples slice, and sorts internally for grouping, so unsorted input is fully
    // supported here.
    // Normalizing changes nothing, and it is what finds in-batch repeats (with the one sort an
    // unsorted batch needs anyway). RTS applies each MADD item as an independent, sequential
    // upsert under the series' duplicate policy (SUM accumulates, LAST wins, FIRST/MIN/MAX fold,
    // BLOCK errors on the duplicate), so repeats must NOT be collapsed the way the bulk merge
    // does: such a group falls back to sequential single-sample adds in input order, which
    // reproduces RTS exactly.
    let prepared = prepare_merge(input.series, samples, None);
    if prepared.batch.has_repeats {
        return add_group_sequentially(input, record, emit);
    }
    let add_results = merge_prepared(input.series, prepared);
    split_after_merge(input.series);

    if record {
        // Accepted samples feed batch compaction, which requires them ascending by timestamp.
        // `add_results` is parallel to `samples`, i.e. still in input order, so the order is
        // captured before sorting (batch compaction replays it to classify back-fills).
        let mut added: SmallVec<[Sample; 2]> = add_results
            .iter()
            .filter_map(|res| {
                if let SampleAddResult::Ok(s) = res {
                    Some(*s)
                } else {
                    None
                }
            })
            .collect();
        input.added_order = added.iter().map(|s| s.timestamp).collect();
        added.sort_unstable_by_key(|s| s.timestamp);
        input.added = added;
    }

    for (result, &index) in add_results.iter().zip(indices) {
        emit(index, *result);
    }
}

/// Apply a group with in-batch duplicate timestamps as sequential single-sample adds, in input
/// order, so each item folds under the duplicate policy exactly as a standalone TS.ADD would.
///
/// Compaction is fed the *distinct* final stored samples (read back per affected timestamp): the
/// append path streams samples into the open bucket one-by-one, so a duplicate timestamp appearing
/// twice would otherwise be counted twice. Reading the committed value back also yields the
/// policy-folded result (e.g. the summed value for `SUM`) rather than the raw inputs.
///
/// The adds here defer the retention trim (the caller applies it once, after compaction), so the
/// read-back still sees a sample that a later item in the same batch pushed outside the window.
///
/// `record` is whether the series has a compaction pass to feed; without one there is nothing to
/// read back.
fn add_group_sequentially(
    input: &mut PerSeriesSamples,
    record: bool,
    emit: &mut impl FnMut(usize, SampleAddResult),
) {
    let mut touched: SmallVec<[Timestamp; 8]> = SmallVec::new();

    // `input.samples` is in original MADD argument order (never sorted on the merge path).
    for (item, &index) in input.samples.iter().zip(input.indices) {
        let res = input
            .series
            .add_deferring_retention(item.timestamp, item.value, None);
        // Accepted items only. A rejected one — a BLOCK duplicate included — stores nothing, and
        // RedisTimeSeries runs no compaction for it. Replayed, a rejected repeat whose bucket a
        // later item had closed read as a back-fill and recalculated that bucket under the
        // retention floor in force, dropping its older samples (`RETENTION 1000`, sum/1000,
        // `TS.MADD k 1100 1 k 1800 2 k 2500 4 k 1800 8` published 2, not 3). Replicas agree
        // either way: the TS.MADD is propagated with every item that parsed, policy
        // rejections included, and a replica rejects the same items when it replays it.
        if record && res.is_ok() {
            touched.push(item.timestamp);
            input.added_order.push(item.timestamp);
        }
        emit(index, res);
    }
    if !record {
        return;
    }

    touched.sort_unstable();
    touched.dedup();
    let mut added: SmallVec<[Sample; 2]> = SmallVec::new();
    for ts in touched {
        if let Ok(Some(sample)) = input.series.get_sample(ts) {
            added.push(sample);
        }
    }
    input.added = added;
}

/// Propagate each group's merged batch to its compaction destinations, one batch per series
/// (the old per-sample path locked the context once per sample and rebuilt the open bucket
/// for every in-order sample).
fn run_group_compactions(ctx: &Context, groups: &mut [PerSeriesSamples]) {
    for group in groups.iter_mut() {
        if group.series.rules.is_empty() || group.added.is_empty() {
            continue;
        }

        if let Err(e) =
            group
                .series
                .batch_compaction(ctx, &group.added, group.prev_last, &group.added_order)
        {
            let key = key_for_display(&group.series.key);
            let msg = format!("TSDB: error running compaction for key '{key}': {e}");
            ctx.log_warning(&msg);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::series::chunks::ChunkOps;
    use std::time::Duration;

    fn s(timestamp: i64, value: f64) -> Sample {
        Sample { timestamp, value }
    }

    type Outcome = (Vec<SampleAddResult>, Vec<Sample>);

    /// What the samples alone do not show of a series: its count, first timestamp, last sample
    /// (the value by bit pattern) and how its chunks are cut.
    type Shape = (usize, i64, Option<(i64, u64)>, Vec<usize>);

    fn shape(series: &TimeSeries) -> Shape {
        (
            series.total_samples,
            series.first_timestamp,
            series
                .last_sample
                .map(|smp| (smp.timestamp, smp.value.to_bits())),
            series.chunks.iter().map(|c| c.len()).collect(),
        )
    }

    /// `batch` applied to a clone of `series` through the TS.MADD merge path and to another
    /// through sequential single-sample adds (each without the retention trim): the per-input
    /// results and the series, for each.
    fn madd_and_sequential(
        series: &TimeSeries,
        batch: &[Sample],
    ) -> (
        (Vec<SampleAddResult>, TimeSeries),
        (Vec<SampleAddResult>, TimeSeries),
    ) {
        let mut merged = series.clone();
        let indices: Vec<usize> = (0..batch.len()).collect();
        let group = PerSeriesSamples::new(&mut merged, batch, &indices);
        let mut merge_results = vec![SampleAddResult::Error("not reported"); batch.len()];
        multi_series_merge_samples(vec![group], None, &mut merge_results);

        let mut sequential = series.clone();
        let sequential_results = batch
            .iter()
            .map(|smp| sequential.add_deferring_retention(smp.timestamp, smp.value, None))
            .collect();

        ((merge_results, merged), (sequential_results, sequential))
    }

    /// [`madd_and_sequential`] as per-input results and stored samples. How the chunks are cut
    /// is left out: a back-fill older than the series goes to a chunk of its own on the merge
    /// path and into the first chunk as a single add.
    fn madd_vs_sequential(series: &TimeSeries, batch: &[Sample]) -> (Outcome, Outcome) {
        let (merged, sequential) = madd_and_sequential(series, batch);
        (
            (merged.0, merged.1.iter().collect()),
            (sequential.0, sequential.1.iter().collect()),
        )
    }

    fn ignoring_series(retention_ms: u64) -> TimeSeries {
        let mut series = TimeSeries {
            retention: Duration::from_millis(retention_ms),
            ..Default::default()
        };
        series.sample_duplicates.policy = Some(DuplicatePolicy::KeepLast);
        series.sample_duplicates.max_time_delta = 100;
        series.sample_duplicates.max_value_delta = 1.0;
        series
    }

    /// An item is in order (and so subject to IGNORE) by the items before it in argument order,
    /// not by timestamp order: here 1000 arrives after 1002 and is an upsert, which IGNORE never
    /// filters. Deciding IGNORE in sorted order dropped 1002 instead.
    #[test]
    fn madd_decides_ignore_in_argument_order() {
        let series = ignoring_series(0);
        let batch = [s(1002, 1.0), s(1000, 1.0)];

        let (merged, sequential) = madd_vs_sequential(&series, &batch);

        assert_eq!(
            sequential.0,
            vec![SampleAddResult::Ok(batch[0]), SampleAddResult::Ok(batch[1])]
        );
        assert_eq!(sequential.1, vec![s(1000, 1.0), s(1002, 1.0)]);
        assert_eq!(merged, sequential);
    }

    /// An ignored item stores nothing, so it must not raise the retention floor: 960 is within
    /// 50 ms of the stored 1000, whatever the ignored 1040 would have implied.
    #[test]
    fn madd_ignored_items_do_not_raise_the_retention_floor() {
        let mut series = ignoring_series(50);
        series.add(1000, 1.0, None);
        let batch = [s(1040, 1.0), s(960, 5.0)];

        let (merged, sequential) = madd_vs_sequential(&series, &batch);

        assert_eq!(
            sequential.0,
            vec![
                SampleAddResult::Ignored(1000),
                SampleAddResult::Ok(batch[1])
            ]
        );
        assert_eq!(sequential.1, vec![s(960, 5.0), s(1000, 1.0)]);
        assert_eq!(merged, sequential);
    }

    /// An upsert onto the last sample leaves the policy-resolved value as the IGNORE baseline:
    /// a NaN under LAST keeps the stored 1, so 1001 is within the IGNORE bounds of it.
    /// Tracking the NaN input instead accepted 1001.
    #[test]
    fn madd_nan_upsert_keeps_the_stored_value_as_the_ignore_baseline() {
        let mut series = ignoring_series(0);
        series.add(1000, 1.0, None);
        let batch = [s(1000, f64::NAN), s(1001, 1.0)];

        let (merged, sequential) = madd_vs_sequential(&series, &batch);

        assert_eq!(sequential.0[1], SampleAddResult::Ignored(1000));
        assert_eq!(sequential.1, vec![s(1000, 1.0)]);
        assert_eq!(merged.0[1], sequential.0[1]);
        assert_eq!(merged.1, sequential.1);
    }

    /// Seeded batches over every duplicate policy, with and without IGNORE and retention, in
    /// arbitrary argument order: the merge path must answer and store exactly what sequential
    /// adds do.
    #[test]
    fn madd_merge_matches_sequential_adds() {
        let mut state = 0x2545_F491_4F6C_DD1Du64;
        let mut next = |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let policies = [
            DuplicatePolicy::Block,
            DuplicatePolicy::KeepFirst,
            DuplicatePolicy::KeepLast,
            DuplicatePolicy::Min,
            DuplicatePolicy::Max,
            DuplicatePolicy::Sum,
        ];

        for case in 0..5_000 {
            let mut series = TimeSeries {
                retention: Duration::from_millis([0, 50, 500][next(3) as usize]),
                ..Default::default()
            };
            series.sample_duplicates.policy = Some(policies[next(6) as usize]);
            if next(2) == 0 {
                series.sample_duplicates.max_time_delta = 100;
                series.sample_duplicates.max_value_delta = 1.0;
            }
            for _ in 0..next(5) {
                series.add(900 + 20 * next(10) as i64, next(4) as f64, None);
            }

            // Distinct timestamps: a batch with repeats takes the sequential path anyway.
            let mut timestamps: Vec<i64> = Vec::new();
            // Often upsert onto the last sample first: it moves the IGNORE baseline to whatever
            // the policy stores there, which later in-order items are compared against.
            let lead_upsert = series.last_sample.is_some() && next(3) == 0;
            if let Some(last) = series.last_sample.filter(|_| lead_upsert) {
                timestamps.push(last.timestamp);
            }
            for _ in 0..2 + next(10) {
                let ts = 800 + 10 * next(40) as i64;
                if !timestamps.contains(&ts) {
                    timestamps.push(ts);
                }
            }
            if timestamps.len() < 2 {
                continue;
            }
            let mut batch: Vec<Sample> = timestamps
                .iter()
                .map(|&ts| {
                    let value = match next(8) {
                        0 => f64::NAN,
                        v => v as f64 * 0.375,
                    };
                    s(ts, value)
                })
                .collect();
            // The generator's consecutive draws are correlated; pick the leading upsert's value
            // on its own so it is a NaN often enough (NaN under LAST keeps the stored value).
            if lead_upsert && next(2) == 0 {
                batch[0].value = f64::NAN;
            }

            let (merged, sequential) = madd_vs_sequential(&series, &batch);
            // `Ok` carries the stored (merged) value on the merge path and the input value on
            // the sequential one; compare what was decided, not that payload.
            let decided = |results: &[SampleAddResult]| -> Vec<SampleAddResult> {
                results
                    .iter()
                    .map(|r| match r {
                        SampleAddResult::Ok(smp) => SampleAddResult::Ok(s(smp.timestamp, 0.0)),
                        other => *other,
                    })
                    .collect()
            };
            // NaN is stored as-is under some policies; compare it by bit pattern.
            let stored = |samples: &[Sample]| -> Vec<(i64, u64)> {
                samples
                    .iter()
                    .map(|smp| (smp.timestamp, smp.value.to_bits()))
                    .collect()
            };
            assert_eq!(
                (decided(&merged.0), stored(&merged.1)),
                (decided(&sequential.0), stored(&sequential.1)),
                "case {case}: policy {:?}, ignore ({}, {}), retention {:?}, stored {:?}, batch {batch:?}",
                series.sample_duplicates.policy,
                series.sample_duplicates.max_time_delta,
                series.sample_duplicates.max_value_delta,
                series.retention,
                series.iter().collect::<Vec<_>>(),
            );
        }
    }

    #[test]
    fn pure_append_is_strictly_ascending_past_the_last_sample() {
        let extends = |series: &TimeSeries, batch: &[Sample]| is_pure_append(series, batch);

        let mut series = TimeSeries::default();
        // An empty series has no last sample to be past.
        assert!(extends(&series, &[s(10, 1.0), s(20, 1.0)]));

        series.add(100, 1.0, None);
        assert!(extends(&series, &[s(101, 1.0), s(102, 1.0)]));
        // An upsert onto the last sample, a back-fill, a repeat and a descending pair all need
        // the merge: it sorts, groups by chunk and applies the duplicate policy.
        assert!(!extends(&series, &[s(100, 1.0), s(101, 1.0)]));
        assert!(!extends(&series, &[s(99, 1.0), s(101, 1.0)]));
        assert!(!extends(&series, &[s(101, 1.0), s(101, 2.0)]));
        assert!(!extends(&series, &[s(102, 1.0), s(101, 1.0)]));
    }

    /// Ascending batches past the last sample, from two samples to several chunks' worth: the
    /// group must answer and store what sequential adds do, and leave the same chunks.
    #[test]
    fn madd_appends_match_sequential_adds() {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let policies = [
            DuplicatePolicy::Block,
            DuplicatePolicy::KeepFirst,
            DuplicatePolicy::KeepLast,
            DuplicatePolicy::Min,
            DuplicatePolicy::Max,
            DuplicatePolicy::Sum,
        ];

        for case in 0..3_000 {
            let mut series = TimeSeries {
                retention: Duration::from_millis([0, 50, 500][next(3) as usize]),
                ..Default::default()
            };
            series.sample_duplicates.policy = Some(policies[next(6) as usize]);
            if next(2) == 0 {
                series.sample_duplicates.max_time_delta = 100;
                series.sample_duplicates.max_value_delta = 1.0;
            }
            if next(3) == 0 {
                series.rounding = Some(crate::common::rounding::RoundingStrategy::DecimalDigits(1));
            }
            // Small chunks as often as not, so a batch crosses from one into the next.
            series.chunk_size_bytes = [128, 4096][next(2) as usize];
            let mut ts = 1_000i64;
            for _ in 0..next(4) {
                ts += 1 + 40 * next(4) as i64;
                series.add(ts, next(4) as f64, None);
            }

            // Mostly a few samples, as a batch over many series carries, sometimes several
            // chunks' worth.
            let longest = [6, 120, 800][next(3) as usize];
            let len = 2 + next(longest) as usize;
            let batch: Vec<Sample> = (0..len)
                .map(|_| {
                    ts += 1 + 40 * next(4) as i64;
                    let value = match next(8) {
                        0 => f64::NAN,
                        v => v as f64 * 0.375,
                    };
                    s(ts, value)
                })
                .collect();

            let (merged, sequential) = madd_and_sequential(&series, &batch);
            // NaN is stored as-is; compare it by bit pattern. Appends leave the same chunks
            // however they are applied, so the series' shape is compared too.
            type Bits = (Vec<String>, Vec<(i64, u64)>, Shape);
            let bits = |outcome: &(Vec<SampleAddResult>, TimeSeries)| -> Bits {
                (
                    outcome.0.iter().map(|r| format!("{r:?}")).collect(),
                    outcome
                        .1
                        .iter()
                        .map(|smp| (smp.timestamp, smp.value.to_bits()))
                        .collect(),
                    shape(&outcome.1),
                )
            };
            assert_eq!(
                bits(&merged),
                bits(&sequential),
                "case {case}: policy {:?}, ignore ({}, {}), retention {:?}, rounding {:?}, stored {:?}, batch {batch:?}",
                series.sample_duplicates.policy,
                series.sample_duplicates.max_time_delta,
                series.sample_duplicates.max_value_delta,
                series.retention,
                series.rounding,
                series.iter().collect::<Vec<_>>(),
            );
        }
    }

    fn sum_rule() -> crate::series::CompactionRule {
        crate::series::CompactionRule {
            dest: crate::series::SeriesLink::from("dst"),
            aggregator: crate::aggregators::Aggregator::try_from(
                crate::aggregators::AggregationType::Sum,
            )
            .unwrap(),
            bucket_duration: 1000,
            align_timestamp: 0,
            bucket_start: None,
            has_samples: false,
            dirty: false,
        }
    }

    /// Each result is written at the index its sample was given, whatever the group's size and
    /// however the indices of two groups interleave.
    #[test]
    fn results_land_at_each_samples_own_index() {
        for per_series in [1usize, 3, 64, 200] {
            let (mut even, mut odd) = (TimeSeries::default(), TimeSeries::default());
            // The even series takes the even slots and the odd series the odd ones.
            let run = |offset: i64| -> Vec<Sample> {
                (0..per_series as i64)
                    .map(|i| s(1_000 + 10 * i + offset, i as f64))
                    .collect()
            };
            let (even_samples, odd_samples) = (run(0), run(5));
            let even_slots: Vec<usize> = (0..per_series).map(|i| 2 * i).collect();
            let odd_slots: Vec<usize> = (0..per_series).map(|i| 2 * i + 1).collect();
            let groups = vec![
                PerSeriesSamples::new(&mut even, &even_samples, &even_slots),
                PerSeriesSamples::new(&mut odd, &odd_samples, &odd_slots),
            ];

            // One slot more than the samples: it belongs to no group and must be left alone.
            let untouched = SampleAddResult::Error("not reported");
            let mut results = vec![untouched; 2 * per_series + 1];
            multi_series_merge_samples(groups, None, &mut results);

            for i in 0..per_series {
                assert_eq!(results[2 * i], SampleAddResult::Ok(even_samples[i]));
                assert_eq!(results[2 * i + 1], SampleAddResult::Ok(odd_samples[i]));
            }
            assert_eq!(results[2 * per_series], untouched);
            assert_eq!(even.iter().collect::<Vec<_>>(), even_samples);
            assert_eq!(odd.iter().collect::<Vec<_>>(), odd_samples);
        }
    }

    /// What a group hands to batch compaction: the samples it stored, ascending, with the
    /// order they arrived in and the series' last timestamp before the batch. An ignored item
    /// stored nothing and is in neither.
    #[test]
    fn append_group_records_what_it_stored_for_compaction() {
        let mut series = ignoring_series(0);
        series.rules.push(sum_rule());
        series.add(1000, 1.0, None);
        // 1010 is within the IGNORE bounds of the stored 1000; the other two are not.
        let batch = [s(1010, 1.0), s(1200, 5.0), s(1300, 9.0)];
        let mut group = PerSeriesSamples::new(&mut series, &batch, &[0, 1, 2]);

        let mut results = vec![SampleAddResult::Error("not reported"); batch.len()];
        add_samples_internal(&mut group, &mut |index, result| results[index] = result);

        assert_eq!(
            results,
            vec![
                SampleAddResult::Ignored(1000),
                SampleAddResult::Ok(batch[1]),
                SampleAddResult::Ok(batch[2]),
            ]
        );
        assert_eq!(group.added.as_slice(), &batch[1..]);
        assert_eq!(group.added_order.as_slice(), &[1200, 1300]);
        assert_eq!(group.prev_last, Some(1000));
    }

    /// The same record from a group of a couple of hundred samples.
    #[test]
    fn a_large_append_group_records_what_it_stored_for_compaction() {
        let mut series = ignoring_series(0);
        series.rules.push(sum_rule());
        series.add(1000, 1.0, None);
        // 1010 is within the IGNORE bounds of the stored 1000; the rest are 200 ms apart.
        let mut batch = vec![s(1010, 1.0)];
        batch.extend((1..200).map(|i| s(1010 + 200 * i, i as f64)));
        let indices: Vec<usize> = (0..batch.len()).collect();
        let mut group = PerSeriesSamples::new(&mut series, &batch, &indices);

        let mut results = vec![SampleAddResult::Error("not reported"); batch.len()];
        add_samples_internal(&mut group, &mut |index, result| results[index] = result);

        assert_eq!(results[0], SampleAddResult::Ignored(1000));
        let stored: Vec<SampleAddResult> = batch[1..]
            .iter()
            .map(|smp| SampleAddResult::Ok(*smp))
            .collect();
        assert_eq!(&results[1..], stored.as_slice());
        assert_eq!(group.added.as_slice(), &batch[1..]);
        let timestamps: Vec<Timestamp> = batch[1..].iter().map(|smp| smp.timestamp).collect();
        assert_eq!(group.added_order.as_slice(), timestamps.as_slice());
        assert_eq!(group.prev_last, Some(1000));
    }

    /// Only compaction reads what a group stored, so a series without a rule keeps no record
    /// of it, however the group is applied: appended, merged, or item by item for a repeat.
    #[test]
    fn a_group_without_rules_records_nothing_for_compaction() {
        let long: Vec<Sample> = (0..120).map(|i| s(2_000 + i, i as f64)).collect();
        let batches: [&[Sample]; 4] = [
            &[s(1200, 5.0), s(1300, 9.0)],
            &long,
            // A back-fill, which the merge applies.
            &[s(1300, 9.0), s(900, 5.0)],
            // A repeat, which is applied item by item.
            &[s(1300, 9.0), s(1300, 5.0)],
        ];
        for batch in batches {
            let mut series = TimeSeries::default();
            series.sample_duplicates.policy = Some(DuplicatePolicy::KeepLast);
            series.add(1000, 1.0, None);
            let indices: Vec<usize> = (0..batch.len()).collect();
            let mut group = PerSeriesSamples::new(&mut series, batch, &indices);

            let mut accepted = 0;
            add_samples_internal(&mut group, &mut |_, result| {
                accepted += usize::from(result.is_ok());
            });

            assert_eq!(accepted, batch.len());
            assert!(group.added.is_empty() && group.added_order.is_empty());
        }
    }
}
