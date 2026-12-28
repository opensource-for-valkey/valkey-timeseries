//! Compaction (downsampling) rules: a source series aggregates into destination series in fixed
//! time buckets.
//!
//! - this file: the rule type, its persistence, and the `TimeSeries` entry points;
//! - `engine`: one rule against one destination — bucket arithmetic, Context-free;
//! - `cascade`: every rule of a source, then each destination's own rules, with destination
//!   resolution and keyspace notifications;
//! - `links`: `LATEST`, relinking after `RENAME`, and rule-cycle checks;
//! - `write_order`: whether a batch merges or must be applied in parts;
//! - `compaction_policy`: `ts-compaction-policy`, the rules created for a new series.

use crate::aggregators::{AggregationHandler, Aggregator, TwaAggregator, calc_bucket_start};
use crate::common::rdb::{
    RdbSerializable, rdb_load_bool, rdb_load_timestamp, rdb_save_bool, rdb_save_timestamp,
};
use crate::common::{Sample, Timestamp};
use crate::error::{TsdbError, TsdbResult};
use crate::error_consts;
use crate::series::{SeriesLink, TimeSeries};
use get_size2::GetSize;
use std::sync::atomic::AtomicU64;
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString, raw};

mod cascade;
mod compaction_policy;
mod engine;
mod forkless;
mod links;
mod twa;
mod write_order;

pub use cascade::apply_compaction;
pub(crate) use cascade::fail_next_compaction;
pub use compaction_policy::*;
pub use engine::CompactionOp;
#[cfg(feature = "test-utils")]
pub use engine::{bench_ingest_one, bench_rule};
pub(crate) use forkless::compaction_destinations;
pub use forkless::{compaction_writes_need_preparing, prepare_compaction_writes};
pub(crate) use links::has_pending_relinks;
use links::rule_may_be_live;
pub use links::{
    MAX_COMPACTION_CHAIN_LENGTH, MAX_COMPACTION_RULES_PER_SOURCE, MAX_COMPACTION_TREE_RULES,
    check_new_rule_links,
};
pub(crate) use links::{
    adopt_pending_relinks, forget_pending_relinks, forget_pending_relinks_of_db, links_to_save,
    swap_pending_relink_dbs,
};
pub(crate) use links::{
    batch_feeds_itself, get_latest_compaction_sample, live_rule_dest, live_source_key,
    relink_renamed_series,
};
pub(crate) use links::{load_replicated_links, settle_pending_relinks, settle_written_series};
pub(crate) use write_order::BatchOrder;

/// Inline capacity of the per-pass buffers that hold one entry per rule: a source may have
/// [`MAX_COMPACTION_RULES_PER_SOURCE`] rules, and with this many they do not spill to the heap
/// on every write.
const TEMP_VEC_LEN: usize = 8;

#[derive(Debug, Clone, Hash, PartialEq)]
pub struct CompactionRule {
    /// The destination series (see [`SeriesLink`]).
    pub dest: SeriesLink,
    pub aggregator: Aggregator,
    pub bucket_duration: u64,
    pub align_timestamp: Timestamp,
    pub bucket_start: Option<Timestamp>,
    pub has_samples: bool,
    /// Set when the rule's last application returned an error, or could not run because the
    /// server refused to open its destination for writing, so its open-bucket state may not
    /// reflect every sample the source stored. The next `Ingest` rebuilds the open bucket from the
    /// source first (`rebuild_open_bucket_as_of`); a `RemoveRange` rebuilds it anyway. `LATEST`
    /// reads rebuild a temporary copy without clearing the saved dirty flag. Recovery covers the
    /// open bucket only: destination buckets the failed application lost or left stale
    /// (a bucket it should have closed, or one a failed removal should have recalculated) are not
    /// repaired — `ts_compaction_failures_total` is how an operator learns of them. Node-local:
    /// persisted, so a restart does not forget it, but not hashed into the digest, because a
    /// replica's application of the same write may well have succeeded.
    pub dirty: bool,
}

impl GetSize for CompactionRule {
    fn get_size(&self) -> usize {
        self.dest.get_size()
            + self.aggregator.get_size()
            + size_of::<u64>() // bucket_duration
            + size_of::<Timestamp>() // align_timestamp
            + size_of::<Option<Timestamp>>() // bucket_start
            + size_of::<bool>() // has_samples
            + size_of::<bool>() // dirty
    }
}

impl CompactionRule {
    pub(crate) fn calc_bucket_start(&self, ts: Timestamp) -> Timestamp {
        calc_bucket_start(ts, self.align_timestamp, self.bucket_duration)
    }

    /// The exclusive end of a bucket, saturated for the final representable bucket.
    pub(crate) fn bucket_end(&self, bucket_start: Timestamp) -> Timestamp {
        self.bucket_last(bucket_start).saturating_add(1)
    }

    /// Rebuild one closed bucket from `parent`, with the temporal neighbors required by TWA.
    pub(super) fn rebuild_bucket(
        &self,
        parent: &TimeSeries,
        bucket_start: Timestamp,
        min_ts: Timestamp,
    ) -> RebuiltCompactionBucket {
        let last = self.bucket_last(bucket_start);
        let (aggregator, has_samples) =
            self.rebuild_bucket_through(parent, bucket_start, min_ts, last);
        let closing = self
            .aggregator
            .reads_neighbors()
            .then(|| twa::closing(self, parent, bucket_start, min_ts))
            .flatten();
        RebuiltCompactionBucket {
            aggregator,
            has_samples,
            closing,
        }
    }

    /// Makes the bucket at `bucket_start` the open one, aggregated again from `parent` over its
    /// samples at or before `scan_end`.
    pub(super) fn reopen_bucket(
        &mut self,
        parent: &TimeSeries,
        bucket_start: Timestamp,
        min_ts: Timestamp,
        scan_end: Timestamp,
    ) {
        let (aggregator, has_samples) =
            self.rebuild_bucket_through(parent, bucket_start, min_ts, scan_end);
        self.aggregator = aggregator;
        self.has_samples = has_samples;
        self.bucket_start = Some(bucket_start);
    }

    /// The bucket's aggregator over its samples at or before `scan_end`, and whether it accepted
    /// any. A twa bucket starts with the real sample carried in from before it.
    fn rebuild_bucket_through(
        &self,
        parent: &TimeSeries,
        bucket_start: Timestamp,
        min_ts: Timestamp,
        scan_end: Timestamp,
    ) -> (Aggregator, bool) {
        let end = self.bucket_end(bucket_start);
        // A twa state is begun again below, so it is not copied first.
        let mut aggregator = match &self.aggregator {
            Aggregator::Twa(_) => Aggregator::Twa(TwaAggregator::default()),
            other => {
                let mut aggregator = other.clone();
                AggregationHandler::clear(&mut aggregator);
                aggregator
            }
        };
        if let Aggregator::Twa(twa) = &mut aggregator {
            let incoming = twa::carried_in(self, parent, bucket_start, min_ts);
            twa::open(twa, bucket_start, end, incoming);
        } else {
            engine::begin_bucket(&mut aggregator, parent, bucket_start, min_ts);
        }
        let mut has_samples = false;
        for sample in parent.stored_range_iter(bucket_start.max(min_ts), scan_end) {
            has_samples |=
                AggregationHandler::update(&mut aggregator, sample.timestamp, sample.value);
        }
        (aggregator, has_samples)
    }

    /// Last timestamp (inclusive) of the bucket that starts at `bucket_start` (a
    /// [`Self::calc_bucket_start`] result).
    ///
    /// Not `bucket_start + bucket_duration - 1`: with a non-zero align timestamp the first
    /// bucket's true start is negative and `calc_bucket_start` clamps it to 0, so that bucket is
    /// shorter than a full duration — `[0, align % duration)`. Adding a whole duration to it swept
    /// the next bucket's samples into its recomputation, double-counting them. The bucket ends
    /// just before the start of the bucket one duration on.
    ///
    /// Inclusive because the last representable bucket has no exclusive end: one duration on
    /// overflows, and a saturated end equal to the start read as an empty bucket.
    pub(crate) fn bucket_last(&self, bucket_start: Timestamp) -> Timestamp {
        bucket_start
            .checked_add_unsigned(self.bucket_duration)
            .map_or(Timestamp::MAX, |next| self.calc_bucket_start(next) - 1)
    }

    /// The bucket holding `ts`, as inclusive `(first, last)` timestamps.
    pub(super) fn get_bucket_range(&self, ts: Timestamp) -> (Timestamp, Timestamp) {
        let start = self.calc_bucket_start(ts);
        (start, self.bucket_last(start))
    }

    /// Closes the open bucket. A counter aggregator keeps its last sample as the next bucket's
    /// baseline.
    pub(super) fn reset(&mut self) {
        AggregationHandler::reset(&mut self.aggregator);
        self.bucket_start = None;
        self.has_samples = false;
    }

    /// Drops the open bucket and everything the aggregator holds, as a new rule.
    pub(super) fn clear(&mut self) {
        AggregationHandler::clear(&mut self.aggregator);
        self.bucket_start = None;
        self.has_samples = false;
    }

    pub(super) fn update(&mut self, ts: Timestamp, value: f64) {
        if AggregationHandler::update(&mut self.aggregator, ts, value) {
            self.has_samples = true;
        }
    }

    /// Brings a loaded rule's open-bucket state back within what the engine maintains, and
    /// says what it changed.
    ///
    /// The engine never leaves aggregator state behind without an open bucket: `clear` empties
    /// both, and `reset` is always followed by the next bucket's start. A payload that has
    /// such state anyway, `has_samples` included, would have it folded into the next bucket
    /// the rule opens, because starting a bucket does not reset the aggregator. That gives the
    /// destination a wrong value with no error. Clearing it again makes this a new rule, which is
    /// a no-op on any state the engine wrote. An open bucket that is not on the rule's grid
    /// cannot be fixed locally, so the rule is marked `dirty` and the next write rebuilds that
    /// bucket from the source. `LATEST` reads rebuild a temporary copy before finalizing it.
    pub(crate) fn repair_open_bucket(&mut self) -> Option<OpenBucketRepair> {
        match self.bucket_start {
            None => {
                let stale = self.aggregator.clone();
                let had_samples = self.has_samples;
                self.clear();
                (had_samples || stale != self.aggregator).then_some(OpenBucketRepair::Cleared)
            }
            Some(start) if self.calc_bucket_start(start) != start => {
                self.dirty = true;
                Some(OpenBucketRepair::Rebuild)
            }
            Some(_) => None,
        }
    }
}

/// What [`CompactionRule::repair_open_bucket`] changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenBucketRepair {
    /// Aggregator state with no open bucket was dropped.
    Cleared,
    /// An open bucket off the rule's grid was marked for a rebuild from the source.
    Rebuild,
}

/// One bucket aggregated again from the source.
pub(super) struct RebuiltCompactionBucket {
    pub(super) aggregator: Aggregator,
    /// Whether the aggregator accepted any of the bucket's samples.
    pub(super) has_samples: bool,
    /// The first sample after the bucket, which closes a twa bucket.
    pub(super) closing: Option<Sample>,
}

impl RebuiltCompactionBucket {
    /// The bucket's value, or `None` when no sample was accepted.
    pub(super) fn value(mut self) -> Option<f64> {
        self.has_samples.then(|| match &mut self.aggregator {
            Aggregator::Twa(twa) => twa.close(self.closing),
            ordinary => AggregationHandler::finalize(ordinary),
        })
    }
}

impl RdbSerializable for CompactionRule {
    fn rdb_save(&self, rdb: *mut raw::RedisModuleIO) {
        self.dest.rdb_save(rdb);
        self.aggregator.rdb_save(rdb);
        raw::save_unsigned(rdb, self.bucket_duration);
        rdb_save_timestamp(rdb, self.align_timestamp);
        rdb_save_timestamp(rdb, self.bucket_start.unwrap_or(-1));
        rdb_save_bool(rdb, self.has_samples);
        rdb_save_bool(rdb, self.dirty);
    }

    fn rdb_load(rdb: *mut raw::RedisModuleIO) -> ValkeyResult<Self> {
        let dest = SeriesLink::rdb_load(rdb)?;
        let mut aggregator = Aggregator::rdb_load(rdb)?;
        let bucket_duration = raw::load_unsigned(rdb)?;
        // `rate` persists its window in whole seconds; the rule's bucket duration is exact.
        if let Aggregator::Rate(r) = &mut aggregator {
            r.set_window_ms(bucket_duration);
        }
        let align_timestamp = rdb_load_timestamp(rdb)?;
        let start_ts = rdb_load_timestamp(rdb)?;
        let has_samples = rdb_load_bool(rdb)?;
        let dirty = rdb_load_bool(rdb)?;
        let bucket_start = if start_ts == -1 { None } else { Some(start_ts) };

        validate_restored_rule_parameters(bucket_duration, align_timestamp)?;

        Ok(CompactionRule {
            dest,
            aggregator,
            bucket_duration,
            align_timestamp,
            bucket_start,
            has_samples,
            dirty,
        })
    }
}

/// Rebuild `rule`'s open-bucket state from the source as it stood when its last timestamp was
/// `as_of`: the bucket containing `as_of`, aggregated over the stored samples in that bucket at or
/// below `as_of`. Anything above it is the current write's own append, already stored, which the
/// engine is about to stream in. `None` means the source was empty: no open bucket.
///
/// An approximation of the state a rule maintains by streaming — exact for every aggregator, the
/// counters seeded with the sample before the bucket, except where a retention window shorter
/// than a bucket hides samples the stream saw — so it runs only to recover a `dirty` rule.
pub(super) fn rebuild_open_bucket_as_of(
    parent: &TimeSeries,
    rule: &mut CompactionRule,
    as_of: Option<Timestamp>,
) {
    rule.clear();
    let Some(as_of) = as_of else {
        return;
    };
    let (start, last) = rule.get_bucket_range(as_of);
    rule.reopen_bucket(parent, start, parent.get_min_timestamp(), as_of.min(last));
}

/// One bucket rebuilt from `parent`, as a correction does, for the `compaction` benchmark.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn bench_rebuild_bucket(
    rule: &CompactionRule,
    parent: &TimeSeries,
    bucket_start: Timestamp,
) -> Option<f64> {
    rule.rebuild_bucket(parent, bucket_start, parent.get_min_timestamp())
        .value()
}

/// Rule applications that returned an error (`INFO ts_compaction` → `ts_compaction_failures_total`).
/// Non-zero means a destination may be missing a bucket its source should have produced.
pub static COMPACTION_FAILURES: AtomicU64 = AtomicU64::new(0);
/// Open-bucket rebuilds of `dirty` rules (`ts_compaction_state_rebuilds_total`).
pub static COMPACTION_STATE_REBUILDS: AtomicU64 = AtomicU64::new(0);
/// `ts-compaction-policy` destinations not created because, in cluster mode, they would hash to
/// another slot than their source, because the source already held
/// `MAX_COMPACTION_RULES_PER_SOURCE` rules, or because they would hold more than
/// `MAX_LABELS_PER_SERIES` labels (`ts_compaction_policy_skipped_total`).
pub static COMPACTION_POLICY_SKIPS: AtomicU64 = AtomicU64::new(0);

/// Resync `series`' rules after `[start, end]` was removed from it (stored under `key`). The
/// removal is already committed, so a rule failure is logged rather than returned — see
/// [`TimeSeries::remove_range_with_compaction`]. The cascade has already marked the rule `dirty`
/// and counted the failure.
pub(crate) fn resync_rules_after_removal(
    ctx: &Context,
    key: &ValkeyString,
    series: &mut TimeSeries,
    start: Timestamp,
    end: Timestamp,
) {
    if let Err(err) = apply_compaction(ctx, series, CompactionOp::RemoveRange { start, end }) {
        ctx.log_warning(&format!(
            "TSDB: error running compaction after deleting from key '{key}': {err}"
        ));
    }
}

fn validate_restored_rule_parameters(
    bucket_duration: u64,
    align_timestamp: Timestamp,
) -> ValkeyResult<()> {
    if bucket_duration == 0 {
        return Err(ValkeyError::Str(error_consts::BUCKET_DURATION_TOO_SMALL));
    }

    // Durations are i64 everywhere they are reported (TS.INFO, the digest), and the
    // command path cannot produce a larger one.
    if bucket_duration > i64::MAX as u64 {
        return Err(ValkeyError::String(format!(
            "TSDB: compaction rule bucket duration is too large: {bucket_duration}"
        )));
    }

    // TS.CREATERULE parses alignTimestamp as a non-negative timestamp. Keep
    // restored rules within the same domain rather than importing a value that
    // cannot be produced by the command path.
    if align_timestamp < 0 {
        return Err(ValkeyError::Str(error_consts::INVALID_ALIGNMENT_TIMESTAMP));
    }

    Ok(())
}

impl TimeSeries {
    pub fn add_compaction_rule(&mut self, rule: CompactionRule) {
        let mut rule = rule;
        if let Aggregator::Rate(r) = &mut rule.aggregator {
            r.set_window_ms(rule.bucket_duration);
        }
        // Rules are few and rarely added: grow by one slot, not by `Vec`'s minimum of four.
        self.rules.reserve_exact(1);
        self.rules.push(rule);
    }

    /// Removes the rule whose destination is the series stored under `dest_key`.
    pub fn remove_compaction_rule(&mut self, dest_key: &[u8]) -> Option<CompactionRule> {
        let index = self
            .rules
            .iter()
            .position(|rule| rule.dest.points_to(dest_key))?;
        Some(self.rules.remove(index))
    }

    /// Whether a client may delete a range that starts at `start_ts`.
    ///
    /// Refused when a rule's bucket holding `start_ts` starts below the retention floor: the
    /// source no longer holds all of that bucket, so recomputing it after the delete would
    /// rewrite rollup history from what is left. The start of the range alone decides, whether
    /// or not a sample matches, as on the reference.
    ///
    /// Only the bucket's own span counts. The sample before it, which a `twa` bucket or a
    /// counter's baseline also reads, may have expired: the delete is accepted, as on the
    /// reference, and the bucket is rebuilt to what a range query over the source reports.
    ///
    /// Only live rules count: a stale one (its destination was deleted, overwritten or given to
    /// another source) has no rollup to protect, and stays in `rules` until a write next opens
    /// its destination. Destinations are looked up only for a rule that would refuse the delete.
    /// The caller must not hold a guard on any of them.
    ///
    /// Not part of [`Self::remove_range_with_compaction`]: a replica or an AOF replay must apply
    /// the delete its primary already accepted.
    pub(crate) fn check_delete_start(&self, ctx: &Context, start_ts: Timestamp) -> TsdbResult<()> {
        self.check_delete_start_with(start_ts, |rule| rule_may_be_live(ctx, self, rule))
    }

    fn check_delete_start_with(
        &self,
        start_ts: Timestamp,
        may_be_live: impl Fn(&CompactionRule) -> bool,
    ) -> TsdbResult<()> {
        if self.retention.is_zero() || self.rules.is_empty() {
            return Ok(());
        }
        let floor = self.get_min_timestamp();
        if self
            .rules
            .iter()
            .any(|rule| rule.calc_bucket_start(start_ts) < floor && may_be_live(rule))
        {
            return Err(TsdbError::DeleteBeyondRetention);
        }
        Ok(())
    }

    /// Remove `[start_ts, end_ts]` from this series (`key`), then resync its rules.
    ///
    /// Only the source removal can fail the call. Once it is committed, a rule failure is logged
    /// and swallowed, as the write path does (`TS.ADD`/`TS.MADD`/`TS.ADDBULK`): an error here
    /// would skip the caller's replication and keyspace event, leaving the replica and the AOF
    /// with samples this node deleted. The failing rule is left `dirty` and counted in
    /// `ts_compaction_failures_total` by the cascade.
    pub fn remove_range_with_compaction(
        &mut self,
        ctx: &Context,
        key: &ValkeyString,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> TsdbResult<usize> {
        let deleted_count = self.remove_range(start_ts, end_ts)?;

        if deleted_count > 0 {
            resync_rules_after_removal(ctx, key, self, start_ts, end_ts);
        }

        Ok(deleted_count)
    }

    /// Drive this series' rules for one sample just stored at `sample.timestamp`, as a one-item
    /// batch. `prev_last` is the series' last timestamp from *before* the write: at or below it
    /// the write is a back-fill (or an in-place update) and the bucket is recalculated from the
    /// source, above it the sample streams into the open bucket.
    pub fn compact_sample(
        &mut self,
        ctx: &Context,
        sample: Sample,
        prev_last: Option<Timestamp>,
    ) -> TsdbResult<()> {
        // For an append the stored (rounded) value is the last sample; a back-fill only uses the
        // timestamp, since its bucket is re-read from the source.
        let stored = match self.last_sample {
            Some(last) if last.timestamp == sample.timestamp => last,
            _ => sample,
        };
        self.batch_compaction(ctx, &[stored], prev_last, &[stored.timestamp])
    }

    /// Propagate a batch of samples that were already merged into this series.
    ///
    /// `samples` must be sorted by timestamp ascending (unique timestamps) and `prev_last`
    /// must be this series' last timestamp from before the batch was merged. See
    /// [`CompactionOp::Ingest`].
    pub fn batch_compaction(
        &mut self,
        ctx: &Context,
        samples: &[Sample],
        prev_last: Option<Timestamp>,
        input_order: &[Timestamp],
    ) -> TsdbResult<()> {
        if self.rules.is_empty() || samples.is_empty() {
            return Ok(());
        }
        apply_compaction(
            ctx,
            self,
            CompactionOp::Ingest {
                samples,
                prev_last,
                input_order,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregators::AggregationType;

    /// `twa` keeps its state boxed, as `rate` does, so it does not widen every rule.
    #[test]
    fn twa_state_does_not_widen_rules() {
        let aggregator = size_of::<crate::aggregators::Aggregator>();
        let rule = size_of::<CompactionRule>();
        assert!(
            aggregator <= 40,
            "Aggregator grew to {aggregator} bytes: is a state unboxed?"
        );
        assert!(
            rule <= 96,
            "CompactionRule grew to {rule} bytes: is a state unboxed?"
        );
    }

    fn rule(agg: AggregationType, bucket: u64) -> CompactionRule {
        CompactionRule {
            dest: SeriesLink::from("dst"),
            aggregator: crate::aggregators::Aggregator::try_from(agg).unwrap(),
            bucket_duration: bucket,
            align_timestamp: 0,
            bucket_start: None,
            has_samples: false,
            dirty: false,
        }
    }

    /// `Vec`'s own growth would allocate four slots of about 96 bytes for the first rule.
    #[test]
    fn adding_rules_allocates_no_spare_slots() {
        let mut series = TimeSeries::new();
        for count in 1..=MAX_COMPACTION_RULES_PER_SOURCE {
            series.add_compaction_rule(rule(AggregationType::Sum, 10));
            assert_eq!(series.rules.len(), count);
            assert_eq!(series.rules.capacity(), count);
        }
    }

    fn series_with(samples: &[(Timestamp, f64)]) -> TimeSeries {
        let mut series = TimeSeries::new();
        for &(ts, value) in samples {
            assert!(series.add(ts, value, None).is_ok(), "fixture add {ts}");
        }
        series
    }

    #[test]
    fn rebuild_stops_at_as_of_so_the_pending_append_is_not_counted_twice() {
        // 1700 is the current write's own append, already stored; the append path streams it next.
        let series = series_with(&[(1000, 9.0), (1200, 3.0), (1700, 100.0)]);
        let mut rebuilt = rule(AggregationType::Sum, 1000);
        rebuild_open_bucket_as_of(&series, &mut rebuilt, Some(1200));
        assert_eq!(rebuilt.bucket_start, Some(1000));
        assert!(rebuilt.has_samples);
        assert_eq!(AggregationHandler::current(&rebuilt.aggregator), Some(12.0));
    }

    /// A counter's open bucket starts from the last sample before it, as the stream left it, and
    /// not from whatever the dirty rule still held.
    #[test]
    fn rebuild_seeds_a_counter_with_the_sample_before_the_bucket() {
        let series = series_with(&[(500, 10.0), (900, f64::NAN), (1000, 14.0), (1200, 15.0)]);
        let mut rebuilt = rule(AggregationType::Increase, 1000);
        rebuilt.update(0, 1000.0);
        rebuild_open_bucket_as_of(&series, &mut rebuilt, Some(1200));
        assert_eq!(rebuilt.bucket_start, Some(1000));
        assert_eq!(AggregationHandler::current(&rebuilt.aggregator), Some(5.0));

        // With nothing before the bucket there is no baseline at all.
        let mut fresh = rule(AggregationType::Increase, 1000);
        fresh.update(0, 1000.0);
        rebuild_open_bucket_as_of(&series, &mut fresh, Some(500));
        assert_eq!(AggregationHandler::current(&fresh.aggregator), None);
    }

    /// A dirty TWA rule rebuilds with the real sample carried in from the previous bucket.
    #[test]
    fn rebuild_carries_the_previous_sample_into_a_twa_bucket() {
        let series = series_with(&[(0, 0.0), (10, 10.0), (15, 20.0), (25, 0.0)]);
        let mut rebuilt = rule(AggregationType::Twa, 10);
        rebuild_open_bucket_as_of(&series, &mut rebuilt, Some(15));
        assert_eq!(rebuilt.bucket_start, Some(10));
        assert!(rebuilt.has_samples);
        // Segment 10..15 rises from 10 to 20, and the sample at 25 is not read yet.
        assert_eq!(AggregationHandler::current(&rebuilt.aggregator), Some(15.0));
    }

    /// The bucket holding the start of the range decides, on every rule's own grid.
    #[test]
    fn delete_start_must_be_in_a_bucket_retention_still_covers() {
        let live = |_: &CompactionRule| true;
        let mut series = series_with(&[(40, 1.0), (57, 2.0)]);
        series.add_compaction_rule(rule(AggregationType::Sum, 10));
        assert!(
            series.check_delete_start_with(0, live).is_ok(),
            "no retention"
        );

        series.retention = std::time::Duration::from_millis(20); // floor 37
        assert!(series.check_delete_start_with(39, live).is_err());
        assert!(series.check_delete_start_with(40, live).is_ok());

        series.rules[0].align_timestamp = 5; // buckets 35, 45
        assert!(series.check_delete_start_with(44, live).is_err());
        assert!(series.check_delete_start_with(45, live).is_ok());

        series.add_compaction_rule(rule(AggregationType::Sum, 30)); // bucket 30..59
        assert!(series.check_delete_start_with(45, live).is_err());
        assert!(series.check_delete_start_with(60, live).is_ok());

        series.rules.clear();
        assert!(series.check_delete_start_with(0, live).is_ok(), "no rule");
    }

    /// A stale rule protects nothing, but does not hide a live one behind it. A rule whose bucket
    /// retention still covers is not looked up.
    #[test]
    fn delete_start_is_not_refused_by_a_stale_rule() {
        let mut series = series_with(&[(40, 1.0), (57, 2.0)]);
        series.retention = std::time::Duration::from_millis(20); // floor 37
        series.add_compaction_rule(rule(AggregationType::Sum, 30)); // bucket 30..59
        assert!(series.check_delete_start_with(45, |_| false).is_ok());

        series.add_compaction_rule(rule(AggregationType::Sum, 50)); // bucket 0..49
        let only_the_second = |rule: &CompactionRule| rule.bucket_duration == 50;
        assert!(series.check_delete_start_with(45, only_the_second).is_err());
        assert!(series.check_delete_start_with(50, only_the_second).is_ok());
        assert!(
            series
                .check_delete_start_with(60, |_| panic!("looked up a covered rule"))
                .is_ok()
        );
    }

    /// While nothing can have expired the floor is 0, which no bucket starts below, the clamped
    /// first bucket of an aligned rule included.
    #[test]
    fn delete_start_is_free_before_the_retention_window_fills() {
        let mut series = series_with(&[(0, 1.0), (12, 2.0)]);
        series.retention = std::time::Duration::from_millis(20);
        let mut aligned = rule(AggregationType::Sum, 10);
        aligned.align_timestamp = 5;
        series.add_compaction_rule(aligned);
        assert!(series.check_delete_start_with(2, |_| true).is_ok());
    }

    #[test]
    fn bucket_last_is_inclusive_and_covers_the_terminal_bucket() {
        let mut aligned = rule(AggregationType::Sum, 1000);
        assert_eq!(aligned.bucket_last(2000), 2999);
        // align 300: the first bucket is clamped to [0, 300).
        aligned.align_timestamp = 300;
        assert_eq!(aligned.bucket_last(0), 299);
        assert_eq!(aligned.bucket_last(300), 1299);
        // One duration on overflows: the last bucket runs to i64::MAX.
        aligned.align_timestamp = 0;
        assert_eq!(
            aligned.bucket_last(9_223_372_036_854_775_000),
            Timestamp::MAX
        );
        assert_eq!(
            aligned.bucket_last(9_223_372_036_854_774_000),
            9_223_372_036_854_774_999
        );
    }

    #[test]
    fn rebuild_covers_the_terminal_bucket() {
        // [i64::MAX - 807, i64::MAX] at 1000 ms: the last bucket has no exclusive end.
        let start = 9_223_372_036_854_775_000;
        let series = series_with(&[(start + 1, 5.0), (Timestamp::MAX - 1, 7.0)]);
        let mut rebuilt = rule(AggregationType::Sum, 1000);
        rebuild_open_bucket_as_of(&series, &mut rebuilt, Some(Timestamp::MAX - 1));
        assert_eq!(rebuilt.bucket_start, Some(start));
        assert_eq!(AggregationHandler::current(&rebuilt.aggregator), Some(12.0));
    }

    #[test]
    fn rebuild_for_an_empty_source_clears_the_bucket() {
        let series = series_with(&[(1000, 9.0)]);
        let mut rebuilt = rule(AggregationType::Sum, 1000);
        rebuilt.bucket_start = Some(1000);
        rebuilt.update(1000, 9.0);
        rebuild_open_bucket_as_of(&series, &mut rebuilt, None);
        assert_eq!(rebuilt.bucket_start, None);
        assert!(!rebuilt.has_samples);
    }

    #[test]
    fn restored_rule_rejects_zero_bucket_duration() {
        assert!(validate_restored_rule_parameters(0, 0).is_err());
    }

    #[test]
    fn restored_rule_rejects_duration_that_overflows_signed_arithmetic() {
        assert!(validate_restored_rule_parameters(i64::MAX as u64 + 1, 0).is_err());
    }

    #[test]
    fn restored_rule_rejects_negative_alignment() {
        assert!(validate_restored_rule_parameters(1, -1).is_err());
    }

    #[test]
    fn restored_rule_accepts_valid_parameters() {
        assert!(validate_restored_rule_parameters(1, Timestamp::MAX).is_ok());
    }
}
