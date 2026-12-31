use super::{CompactionRule, TEMP_VEC_LEN, twa};
use crate::aggregators::{AggregationHandler, Aggregator};
use crate::common::logging::log_warning;
use crate::common::{Sample, Timestamp};
use crate::error::{TsdbError, TsdbResult};
use crate::series::{DuplicatePolicy, SampleAddResult, TimeSeries};
use smallvec::SmallVec;
use std::cmp::Ordering;

pub(super) struct CompactionContext<'a> {
    pub(super) parent: &'a TimeSeries,
    pub(super) dest: &'a mut TimeSeries,
    pub(super) rule: &'a mut CompactionRule,
    /// Samples actually committed to `dest` during this operation (the stored, rounded
    /// values), in the order they were written. Drives the cascade into `dest`'s own compaction
    /// rules and the wake-up of blocked `TS.READ` readers on `dest` (see
    /// `cascade::process_series_with_compaction`); the `ts.add:dest` notification is keyed on
    /// [`Self::closed_bucket`] instead.
    pub(super) written: Vec<Sample>,
    /// Whether an append closed a bucket and stored it in `dest` during this operation. This,
    /// not `written`, decides the `ts.add:dest` notification: a back-fill that rewrites an
    /// already-closed bucket also lands in `written` (so it still cascades) but is silent.
    pub(super) closed_bucket: bool,
    /// The span `[start, end]` of `dest` a [`CompactionOp::RemoveRange`] rewrote (recomputed from
    /// the parent, or retracted as re-opened), which `dest`'s own rules must resync. Set before
    /// any of it is touched, so a removal that fails partway still names it; `None` again when
    /// the removal left `dest` as it was.
    pub(super) rewritten: Option<(Timestamp, Timestamp)>,
    /// Buckets whose sample was taken out of `dest` because nothing in them counts any more.
    /// That writes nothing to [`Self::written`], so `dest`'s own rules learn of it from here,
    /// through a [`CompactionOp::Recalculate`].
    pub(super) retracted: Vec<Timestamp>,
}

impl<'a> CompactionContext<'a> {
    pub(super) fn new(
        parent: &'a TimeSeries,
        dest: &'a mut TimeSeries,
        rule: &'a mut CompactionRule,
    ) -> Self {
        Self {
            parent,
            dest,
            rule,
            written: Vec::new(),
            closed_bucket: false,
            rewritten: None,
            retracted: Vec::new(),
        }
    }

    /// Takes the sample this rule published for the bucket at `bucket_start` out of `dest`. Only
    /// that one: another sample in the bucket's span is a client's own write, which a back-fill
    /// of the source leaves alone, as on the reference.
    fn retract_bucket(&mut self, bucket_start: Timestamp) -> TsdbResult<()> {
        if !self.dest.is_empty() && self.dest.remove_range(bucket_start, bucket_start)? > 0 {
            self.retracted.push(bucket_start);
        }
        Ok(())
    }

    fn update(&mut self, ts: Timestamp, value: f64) {
        self.rule.update(ts, value);
    }

    fn start_bucket(&mut self, bucket_start: Timestamp, sample: Sample) {
        self.rule.bucket_start = Some(bucket_start);
        let end = self.rule.bucket_end(bucket_start);
        if let Aggregator::Twa(twa) = &mut self.rule.aggregator {
            let incoming = twa.state.last_real;
            twa::open(twa, bucket_start, end, incoming);
            self.rule.has_samples = false;
        }
        self.update(sample.timestamp, sample.value);
    }

    fn has_samples(&self) -> bool {
        self.rule.has_samples
    }

    /// Widens [`Self::rewritten`] to cover `[start, end]`.
    pub(super) fn note_rewritten(&mut self, start: Timestamp, end: Timestamp) {
        self.rewritten = Some(match self.rewritten {
            Some((from, to)) => (from.min(start), to.max(end)),
            None => (start, end),
        });
    }
}

/// Single entry point for all compaction-related mutations.
#[derive(Debug, Clone, Copy)]
pub enum CompactionOp<'a> {
    /// Samples just merged into the source series — one (`TS.ADD`, `TS.INCRBY`) or many
    /// (`TS.MADD`, `TS.ADDBULK`, a cascade level).
    ///
    /// `samples` must be sorted by timestamp ascending with unique timestamps and hold the
    /// stored (rounded) values. `prev_last` is the source series' last timestamp from before
    /// the samples were merged.
    ///
    /// `input_order` holds the accepted timestamps in the order the caller supplied them
    /// (MADD argument order), which sorting `samples` discards. Back-fill classification replays
    /// it: an item at or below the running maximum *when it was applied* is a back-fill, which a
    /// comparison against `prev_last` alone cannot tell.
    Ingest {
        samples: &'a [Sample],
        prev_last: Option<Timestamp>,
        input_order: &'a [Timestamp],
    },
    /// Samples of the parent at `changed` were rewritten or removed by an ingest further up.
    /// Recompute the buckets that hold them from what the parent holds now. Unlike
    /// [`Self::RemoveRange`], this leaves every other sample of the destination alone.
    Recalculate { changed: &'a [Timestamp] },
    /// The parent changed within `[start, end]` (samples removed from the source, or a cascaded
    /// level's destination rewritten): recompute every destination bucket overlapping it from
    /// what the parent holds now, and the rule's open bucket.
    RemoveRange { start: Timestamp, end: Timestamp },
}

/// The "no filtering" filter for bucket recalculation: every stored sample counts.
///
/// Timestamp 0 is a valid sample timestamp and must be included — a previous
/// version excluded it (`ts != 0`), which made any recalculation of a bucket
/// containing a ts=0 sample drop that sample: an out-of-order write into a
/// finalized first bucket produced the wrong downstream value, and overwriting a
/// lone ts=0 sample deleted the downstream bucket entirely.
pub(super) fn null_ts_filter(_ts: Timestamp) -> bool {
    true
}

pub(super) fn apply_op(ctx: &mut CompactionContext<'_>, op: CompactionOp) -> TsdbResult<()> {
    match op {
        CompactionOp::Ingest {
            samples,
            prev_last,
            input_order,
        } => handle_batch_compaction(ctx, samples, prev_last, input_order),
        CompactionOp::Recalculate { changed } => recalculate_changed_buckets(ctx, changed),
        CompactionOp::RemoveRange { start, end } => {
            handle_compaction_range_removal(ctx, start, end)
        }
    }
}

/// Propagate a batch of samples (already merged into the source) through one rule.
///
/// An input that is all appends — the common case, every in-order `TS.ADD`/`TS.INCRBY` and
/// in-order `TS.MADD`/`TS.ADDBULK` — streams straight through the open-bucket aggregator. Anything
/// else is delegated to [`handle_mixed_batch_compaction`].
#[inline]
fn handle_batch_compaction(
    ctx: &mut CompactionContext,
    samples: &[Sample],
    prev_last: Option<Timestamp>,
    input_order: &[Timestamp],
) -> TsdbResult<()> {
    debug_assert!(
        samples.is_sorted_by_key(|s| s.timestamp),
        "batch compaction requires samples sorted by timestamp"
    );

    // Fast path: an all-append input streams directly, skipping the replay's bookkeeping.
    if is_all_appends(prev_last, input_order) {
        for sample in samples {
            handle_sample_compaction(ctx, *sample)?;
        }
        return Ok(());
    }
    handle_mixed_batch_compaction(ctx, samples, prev_last, input_order)
}

/// Whether an `Ingest` batch is all appends: strictly increasing in the caller's order and
/// starting above `prev_last`. The general path's classification would put every sample in
/// `appends` and none in `upserts`. This is every in-order `TS.ADD`/`TS.INCRBY`, and in-order
/// `TS.MADD`/`TS.ADDBULK`.
pub(super) fn is_all_appends(prev_last: Option<Timestamp>, input_order: &[Timestamp]) -> bool {
    input_order
        .first()
        .is_some_and(|&first| prev_last.is_none_or(|last| first > last))
        && input_order.windows(2).all(|w| w[0] < w[1])
}

/// Applies an all-append batch (see [`is_all_appends`]) to `rule` when every sample falls in
/// its open bucket, and says whether it did. That is all such a batch does to the rule: the
/// `Equal` arm of [`handle_sample_compaction`], which reads neither the source nor the
/// destination, so the caller need not open the destination at all.
///
/// Declines, changing nothing, for a `dirty` rule (its open bucket needs a rebuild first), a
/// rule with no open bucket, or a batch that reaches past it.
pub(super) fn feed_open_bucket(rule: &mut CompactionRule, samples: &[Sample]) -> bool {
    debug_assert!(samples.is_sorted_by_key(|s| s.timestamp));
    let (Some(open), Some(first), Some(last)) =
        (rule.bucket_start, samples.first(), samples.last())
    else {
        return false;
    };
    // Bucket starts never decrease with the timestamp, so the ends of a sorted batch bound it.
    if rule.dirty
        || rule.calc_bucket_start(first.timestamp) != open
        || rule.calc_bucket_start(last.timestamp) != open
    {
        return false;
    }
    for sample in samples {
        rule.update(sample.timestamp, sample.value);
    }
    true
}

/// The general case of [`handle_batch_compaction`]: back-fills, repeats or out-of-order items
/// mixed in with appends. Kept out of line so the one-sample append — every in-order `TS.ADD` —
/// doesn't pay this function's stack frame and register saves on its way to the fast path.
///
/// Appends stream through the open-bucket aggregator in O(1) each, exactly like sequential
/// single-sample adds. Back-fills may have replaced existing values, so their buckets are
/// deduplicated and each affected bucket is recalculated from the source once.
///
/// The two are told apart by replaying the batch in the caller's order against a running
/// maximum seeded with `prev_last`, because that is how RedisTimeSeries applies MADD items:
/// one at a time, each item above the running maximum appending and each item at or below it
/// back-filling. Comparing against `prev_last` alone is not equivalent — on a series that the
/// batch itself populates (`prev_last == None`) every item outranks it, so
/// `TS.MADD k 0 v k 2000 v k 1000 v` would stream as three appends and never recalculate the
/// bucket `1000` back-fills. That distinction is consequential under retention: only the
/// recalculation reads the source back through the retention-clamped iterator, which is what
/// drops a sample the pending trim is about to evict.
///
/// Appends are processed first: a bucket recalculation reads the source, which already
/// contains this batch's appends, so recalculating first and then streaming the appends would
/// count them twice. If an append closes a bucket that a pending upsert also touched, the
/// destination value is first written from the (stale) aggregator and then overwritten by the
/// recalculation (destination adds use KeepLast), keeping the batch self-correcting.
#[inline(never)]
fn handle_mixed_batch_compaction(
    ctx: &mut CompactionContext,
    samples: &[Sample],
    prev_last: Option<Timestamp>,
    input_order: &[Timestamp],
) -> TsdbResult<()> {
    // Replay the caller's order to find the back-fills — items at or below the running maximum
    // by the time they are applied — and, with each, the series' last timestamp at that moment.
    // That timestamp fixes the retention floor the recalculation must read the source through:
    // applied sequentially, the trim would have run with exactly that window in force.
    let retention = ctx.parent.retention;
    let mut advanced: SmallVec<[Timestamp; TEMP_VEC_LEN]> = SmallVec::new();
    let mut backfilled: SmallVec<[(Timestamp, Timestamp); TEMP_VEC_LEN]> = SmallVec::new();
    // Open buckets an in-batch repeat folded into while the retention floor then in force
    // reached inside them, with that floor; see the fold arm below.
    let mut refolded: SmallVec<[(Timestamp, Timestamp); TEMP_VEC_LEN]> = SmallVec::new();
    let mut high_water = prev_last;
    // The bucket the rule is still accumulating into, tracked through the replay — not just
    // `ctx.rule.bucket_start`, which is the *pre-batch* value and does not see this batch's own
    // forward advances as they happen one by one.
    let mut open_bucket = ctx.rule.bucket_start;
    for &ts in input_order {
        match high_water {
            // A repeat of a timestamp this same batch already appended is a duplicate-policy
            // fold, not a back-fill, but only while it still lands in the bucket the rule is
            // currently accumulating into. The append is what advances the rule through its
            // buckets, and `samples` carries one entry per timestamp holding the folded value,
            // so classifying an open-bucket repeat as a back-fill would take that entry out of
            // the append stream entirely: the bucket it should have closed stays open and
            // unpublished, while the bucket it opened gets written to the destination as though
            // it were historical. `TS.MADD k 0 0 k 500 0 k 500 0` published bucket 500 and lost
            // bucket 0 that way.
            //
            // A repeat whose bucket a *later* forward advance in this same batch has since
            // closed is a genuine back-fill into already-published history, exactly like a
            // repeat of a distinct earlier timestamp: `TS.MADD k 0 0 k 2000 0 k 1000 0` closes
            // bucket 0 on the middle item, and the trailing `1000` back-fills it.
            //
            // A timestamp this call has *not* itself advanced through — even one that lands in
            // the currently open bucket — is a genuine out-of-order write, not a fold: it must
            // go through recalculation, which replays the bucket's stored samples in timestamp
            // order. Streaming it straight into the open aggregator via the append path assumes
            // call order is timestamp order, which order-sensitive aggregators like `last`/
            // `first` depend on — two separate `TS.MADD` calls, `1999` then `1500`, into the
            // same still-open 500ms bucket must report `last`=1 (`1999`'s value); streaming
            // `1500` straight in overwrites it with `1500`'s value instead.
            Some(max) if ts <= max => {
                // `advanced` only grows past the high-water mark, so it is strictly increasing:
                // a binary search keeps a batch of k back-fills O(k log k), not O(k^2).
                let bucket_start = ctx.rule.calc_bucket_start(ts);
                if Some(bucket_start) != open_bucket || advanced.binary_search(&ts).is_err() {
                    backfilled.push((ts, max));
                } else if !retention.is_zero() || ctx.rule.aggregator.reads_neighbors() {
                    // A fold still streams as the one folded sample, but RedisTimeSeries treats
                    // the repeat as an upsert and re-reads the open bucket through the window in
                    // force at that moment. Where that floor lies inside the bucket, the re-read
                    // drops the expired samples the aggregator has already counted:
                    // `RETENTION 1000`, max/2000, `TS.ADD k 0 0` then `TS.MADD k 1001 0 k 1001 -1`
                    // leaves the open bucket at -1 on RTS, not 0. Any accepted repeat does this,
                    // FIRST included, whether or not the stored value changed. A counter also
                    // re-reads the baseline it carries in from before the bucket, which the floor
                    // can drop even when it lies below the bucket's start. A `twa` re-read, with
                    // or without retention, carries in the sample before the bucket, which the
                    // streamed fold lacks when the rule was created after that sample: rule twa
                    // 10 made after `(5, 10)`, then `TS.MADD s 15 12 s 15 20 s 25 0` gives bucket
                    // 10 = 16.25 on RTS, as single writes do, not 15.
                    let floor = floor_at(retention, max);
                    if floor > bucket_start
                        || ctx.rule.aggregator.carries_baseline()
                        || ctx.rule.aggregator.reads_neighbors()
                    {
                        refolded.push((bucket_start, floor));
                    }
                }
            }
            _ => {
                high_water = Some(ts);
                open_bucket = Some(ctx.rule.calc_bucket_start(ts));
                advanced.push(ts);
            }
        }
    }
    // Later entries win: a timestamp back-filled more than once settles at the floor of its
    // last recalculation. The high-water mark only rises in input order, so that is the
    // largest one — keep the max rather than whichever entry the sort left first (which was
    // the earliest, lowest floor).
    backfilled.sort_by_key(|(ts, _)| *ts);
    backfilled.dedup_by(|dup, kept| {
        if dup.0 == kept.0 {
            kept.1 = kept.1.max(dup.1);
            true
        } else {
            false
        }
    });

    let backfill_floor = |ts: Timestamp| match backfilled.binary_search_by_key(&ts, |(bts, _)| *bts)
    {
        Ok(idx) => Some(floor_at(retention, backfilled[idx].1)),
        Err(_) => None,
    };

    // Both halves keep `samples`' ascending order: appends stream into the open bucket, and the
    // recalculation loop below relies on same-bucket entries being adjacent. Each upsert carries
    // the retention floor its recalculation must use.
    let mut appends: SmallVec<[Sample; TEMP_VEC_LEN]> = SmallVec::new();
    let mut upserts: SmallVec<[(Sample, Timestamp); TEMP_VEC_LEN]> = SmallVec::new();
    for sample in samples {
        match backfill_floor(sample.timestamp) {
            Some(min_ts) => upserts.push((*sample, min_ts)),
            None => appends.push(*sample),
        }
    }

    for sample in &appends {
        handle_sample_compaction(ctx, *sample)?;
    }

    // One recalculation per affected bucket, using the *largest* retention floor across
    // all back-fills to that bucket. When an append between two back-fills advances the
    // retention window past earlier samples (e.g. MADD 0 v 1001 v 2 v with a retention that
    // evicts timestamp 0 after 1001 arrives), the first back-fill's floor sees the earlier
    // samples while the second back-fill's floor does not; the last one the sequential path
    // would run is the one with the highest floor, which matches the source state that
    // survives retention after the batch is complete. That floor is not tied to the bucket's
    // highest timestamp — a lower timestamp can be back-filled later in the batch, after the
    // high-water mark has risen — so it is taken as the max over the whole bucket.
    //
    // A bucket only reaches the destination when it closes, so `recalculate_bucket` (which
    // writes) is for buckets the rule has already moved past, and the rule's open bucket is
    // re-aggregated instead. When the rule has no open bucket at all (it was created on a source
    // that already held samples, and nothing has advanced it since), the one bucket still
    // accepting samples is the one holding the source's last sample: a back-fill into it opens
    // it, as `handle_sample_compaction` does for a rule's first sample, and publishing it would
    // expose a bucket still filling. A back-fill into an older bucket is closed and is published
    // now, as RedisTimeSeries does. It used to open that older bucket instead, so `LATEST` read
    // it after newer published buckets, and a `TS.DEL` of the source's tail discarded it.
    //
    // Buckets are processed newest first, so when this batch opens the rule's bucket it opens
    // the latest one, and the older ones then see it as open.
    //
    // A refolded bucket joins the same pass: the appends have already streamed into it, so the
    // re-read replaces what they counted, and a later advance that published it from the stale
    // aggregator is overwritten like any other recalculated bucket.
    let mut buckets: SmallVec<[(Timestamp, Timestamp); TEMP_VEC_LEN]> = upserts
        .iter()
        .map(|(sample, min_ts)| (ctx.rule.calc_bucket_start(sample.timestamp), *min_ts))
        .chain(refolded)
        .collect();
    buckets.sort_unstable_by_key(|(start, _)| *start);
    buckets.dedup_by(|dup, kept| {
        if dup.0 == kept.0 {
            kept.1 = kept.1.max(dup.1);
            true
        } else {
            false
        }
    });

    for &(bucket_start, min_ts) in buckets.iter().rev() {
        let bucket_last = ctx.rule.bucket_last(bucket_start);
        let accepting = match ctx.rule.bucket_start {
            Some(open) => open == bucket_start,
            None => ctx
                .parent
                .last_sample
                .is_none_or(|last| ctx.rule.calc_bucket_start(last.timestamp) == bucket_start),
        };
        // A neighbor was already recalculated in this pass if it holds a back-fill or a
        // refold of its own, at a floor at least as high: re-reading it at this older
        // bucket's floor would count again a sample that floor dropped. Sequentially its
        // last recalculation is the later one, so the higher floor wins.
        let neighbor_floor = |start| pass_floor(&buckets, min_ts, start);
        if accepting {
            recalculate_current_bucket(ctx, bucket_start, bucket_last, min_ts)?;
        } else {
            recalculate_bucket(ctx, bucket_start, bucket_last, min_ts, null_ts_filter)?;
            refresh_successor(ctx, bucket_last, neighbor_floor)?;
        }
        twa::refresh_after_backfill(ctx, &buckets, &upserts, bucket_start, min_ts)?;
    }

    Ok(())
}

/// The floor to recalculate the bucket at `start` through, in a batch pass over `buckets` (bucket
/// starts with their floors, sorted) that recalculates a bucket through `min_ts`.
pub(super) fn pass_floor(
    buckets: &[(Timestamp, Timestamp)],
    min_ts: Timestamp,
    start: Timestamp,
) -> Timestamp {
    match buckets.binary_search_by_key(&start, |(bucket, _)| *bucket) {
        Ok(idx) => min_ts.max(buckets[idx].1),
        Err(_) => min_ts,
    }
}

/// The retention floor in force once the source's last timestamp is `last_ts`: the oldest
/// timestamp a sequential write at that point would still have kept. 0 without retention.
fn floor_at(retention: std::time::Duration, last_ts: Timestamp) -> Timestamp {
    if retention.is_zero() {
        0
    } else {
        last_ts.saturating_sub(retention.as_millis() as i64).max(0)
    }
}

/// Handle compaction for a genuinely new sample (timestamp > last sample timestamp)
#[inline(always)]
fn handle_sample_compaction(ctx: &mut CompactionContext, sample: Sample) -> TsdbResult<()> {
    let ts = sample.timestamp;
    let sample_bucket_start = ctx.rule.calc_bucket_start(ts);

    let Some(current_bucket_start) = ctx.rule.bucket_start else {
        // First sample for this rule - initialize the aggregation
        ctx.start_bucket(sample_bucket_start, sample);
        return Ok(());
    };

    match sample_bucket_start.cmp(&current_bucket_start) {
        Ordering::Equal => {
            // Sample belongs to the current aggregation bucket
            ctx.update(sample.timestamp, sample.value);
        }
        Ordering::Greater => {
            // Sample starts a new bucket - finalize the current bucket first
            finalize_current_bucket(ctx, current_bucket_start, sample, sample_bucket_start)?;
        }
        Ordering::Less => {
            let bucket_last = ctx.rule.bucket_last(sample_bucket_start);
            // Sample is in an older bucket (shouldn't happen for new samples, but handle gracefully)
            let min_ts = ctx.parent.get_min_timestamp();
            recalculate_bucket(
                ctx,
                sample_bucket_start,
                bucket_last,
                min_ts,
                null_ts_filter,
            )?;
            refresh_successor(ctx, bucket_last, |_| min_ts)?;
            twa::refresh_neighbors(
                ctx,
                twa::Change::Write,
                sample_bucket_start,
                bucket_last,
                min_ts,
                Some((ts, ts)),
                |_| Some(min_ts),
            )?;
        }
    }

    Ok(())
}

/// Finalize the current aggregation bucket, which starts at `current_bucket_start`, and start a
/// new one
fn finalize_current_bucket(
    ctx: &mut CompactionContext<'_>,
    current_bucket_start: Timestamp,
    new_sample: Sample,
    new_bucket_start: Timestamp,
) -> TsdbResult<()> {
    if ctx.has_samples() {
        // Finalize the current bucket
        let aggregated_value = match &mut ctx.rule.aggregator {
            Aggregator::Twa(twa) => twa.close(Some(new_sample)),
            ordinary => AggregationHandler::finalize(ordinary),
        };
        let stored_before = ctx.written.len();
        add_dest_bucket(
            ctx,
            current_bucket_start,
            aggregated_value,
            BucketWrite::Close,
        )?;
        // A bucket the destination refused (a duplicate it ignored, or one below its retention
        // window) was not published, so it does not count as a close.
        ctx.closed_bucket |= ctx.written.len() > stored_before;
    }
    if !ctx.rule.aggregator.reads_neighbors() {
        ctx.rule.reset();
    } else {
        ctx.rule.bucket_start = None;
        ctx.rule.has_samples = false;
    }

    // Start a new bucket with the new sample
    ctx.start_bucket(new_bucket_start, new_sample);

    Ok(())
}

/// Recalculate the current ongoing aggregation bucket, `[bucket_start, bucket_last]`.
pub(super) fn recalculate_current_bucket(
    ctx: &mut CompactionContext,
    bucket_start: Timestamp,
    bucket_last: Timestamp,
    min_ts: Timestamp,
) -> TsdbResult<()> {
    ctx.rule
        .reopen_bucket(ctx.parent, bucket_start, min_ts, bucket_last);
    Ok(())
}

/// Recalculate a historical bucket, `[bucket_start, bucket_last]`, and update the destination
/// series
pub(super) fn recalculate_bucket<F>(
    ctx: &mut CompactionContext,
    bucket_start: Timestamp,
    bucket_last: Timestamp,
    min_ts: Timestamp,
    filter: F,
) -> TsdbResult<()>
where
    F: Fn(Timestamp) -> bool,
{
    let value = if ctx.rule.aggregator.reads_neighbors() {
        ctx.rule
            .rebuild_bucket(ctx.parent, bucket_start, min_ts)
            .value()
    } else {
        let mut bucket_aggregator = ctx.rule.aggregator.clone();
        let has_samples = calculate_range(
            ctx.parent,
            &mut bucket_aggregator,
            bucket_start,
            bucket_last,
            min_ts,
            &filter,
        );
        has_samples.then(|| AggregationHandler::finalize(&mut bucket_aggregator))
    };

    if let Some(aggregated_value) = value {
        add_dest_bucket(
            ctx,
            bucket_start,
            aggregated_value,
            BucketWrite::Recalculation,
        )?;
    } else {
        // No counted sample is left in the bucket, so it leaves the destination.
        ctx.retract_bucket(bucket_start)?;
    }

    Ok(())
}

/// Recompute the buckets holding the parent's samples at `changed`: see
/// [`CompactionOp::Recalculate`].
///
/// When the parent lost its newest sample, the bucket holding what is now the newest is open
/// again, and an open bucket has no destination entry (see [`resync_open_bucket_after_removal`]).
fn recalculate_changed_buckets(
    ctx: &mut CompactionContext,
    changed: &[Timestamp],
) -> TsdbResult<()> {
    let mut buckets: SmallVec<[Timestamp; TEMP_VEC_LEN]> = changed
        .iter()
        .map(|&ts| ctx.rule.calc_bucket_start(ts))
        .collect();
    buckets.sort_unstable();
    buckets.dedup();

    let Some(last) = ctx.parent.last_sample else {
        ctx.rule.clear();
        for bucket in buckets {
            ctx.retract_bucket(bucket)?;
        }
        return Ok(());
    };

    let min_ts = ctx.parent.get_min_timestamp();
    let (newest, newest_last) = ctx.rule.get_bucket_range(last.timestamp);
    // A failed application may have moved a `dirty` rule's open bucket anywhere.
    if ctx.rule.dirty || ctx.rule.bucket_start.is_some_and(|open| open > newest) {
        ctx.retract_bucket(newest)?;
        recalculate_current_bucket(ctx, newest, newest_last, min_ts)?;
    }

    for bucket in buckets {
        let bucket_last = ctx.rule.bucket_last(bucket);
        if bucket == ctx.rule.bucket_start.unwrap_or(newest) {
            recalculate_current_bucket(ctx, bucket, bucket_last, min_ts)?;
        } else {
            recalculate_bucket(ctx, bucket, bucket_last, min_ts, null_ts_filter)?;
            refresh_successor(ctx, bucket_last, |_| min_ts)?;
        }
        twa::refresh_neighbors(
            ctx,
            twa::Change::Write,
            bucket,
            bucket_last,
            min_ts,
            None,
            |_| Some(min_ts),
        )?;
    }
    Ok(())
}

/// Reflect a change to the parent within `[start, end]` into the destination: every destination
/// bucket overlapping it is recomputed from what the parent holds now, and the open bucket is
/// re-established.
///
/// The parent is read as it is, never on the assumption that `[start, end]` is now empty. At the
/// source that is the same thing — the removal is committed before compaction runs — but a
/// cascaded level is not: a parent bucket the removal only partly covered was recalculated and
/// survives with its timestamp inside the range, and a parent whose own application failed still
/// holds everything. Skipping the range there dropped live parent samples from the destination.
fn handle_compaction_range_removal(
    ctx: &mut CompactionContext,
    start: Timestamp,
    end: Timestamp,
) -> TsdbResult<()> {
    let first_bucket_start = ctx.rule.calc_bucket_start(start);
    let last_bucket_start = ctx.rule.calc_bucket_start(end);
    let span_end = ctx.rule.bucket_last(last_bucket_start);
    ctx.rewritten = Some((first_bucket_start, span_end));

    let Some(last) = ctx.parent.last_sample else {
        // No bucket is open. Closed buckets before the range can outlive their samples, so only
        // those from the range on go.
        ctx.rule.clear();
        let removed = ctx.dest.remove_range(first_bucket_start, Timestamp::MAX)?;
        ctx.rewritten = (removed > 0).then_some((first_bucket_start, Timestamp::MAX));
        return Ok(());
    };

    // Buckets from the one holding the parent's last sample onwards are open, not published: the
    // resync below retracts and rebuilds them.
    let open_start = ctx.rule.calc_bucket_start(last.timestamp);
    let mut removed = 0;
    if first_bucket_start < open_start {
        let to = span_end.min(open_start - 1);
        removed += recompute_closed_buckets(ctx, first_bucket_start, to)?;
        let min_ts = ctx.parent.get_min_timestamp();
        if let Some((_, successor_last)) = refresh_successor(ctx, to, |_| min_ts)? {
            ctx.rewritten = Some((first_bucket_start, span_end.max(successor_last)));
        }
    }

    let reopened = resync_open_bucket_after_removal(ctx, open_start)?;
    if reopened > 0 {
        ctx.rewritten = Some((first_bucket_start.min(open_start), Timestamp::MAX));
    }
    removed += reopened;
    let min_ts = ctx.parent.get_min_timestamp();
    twa::refresh_neighbors(
        ctx,
        twa::Change::Removal,
        first_bucket_start,
        span_end,
        min_ts,
        None,
        |_| Some(min_ts),
    )?;

    // A resync rebuilds the next level's open bucket without the samples that expired here, so
    // it runs only if this destination changed.
    if removed == 0 && ctx.written.is_empty() && ctx.retracted.is_empty() {
        ctx.rewritten = None;
    }
    Ok(())
}

/// Rewrite the destination's buckets in `[from, to]` — whole buckets, all closed — from the
/// parent's current samples: drop them, then re-aggregate what the parent holds there, bucket by
/// bucket.
///
/// One pass over the parent's samples in the span, so the cost follows the stored data rather
/// than the number of buckets: `TS.DEL key 0 <huge>` on a rule with a small bucketDuration once
/// walked every bucket in the range and blocked the server (a 1e10-bucket range took ~13s
/// against RTS's 0.02s for the same two samples).
///
/// Returns how many destination samples it dropped.
fn recompute_closed_buckets(
    ctx: &mut CompactionContext,
    from: Timestamp,
    to: Timestamp,
) -> TsdbResult<usize> {
    let removed = ctx.dest.remove_range(from, to)?;

    let parent = ctx.parent;
    let min_ts = parent.get_min_timestamp();
    if ctx.rule.aggregator.reads_neighbors() {
        twa::rebuild_span(ctx, from, to, min_ts)?;
        return Ok(removed);
    }
    let mut aggregator = ctx.rule.aggregator.clone();
    // Seeded once: the per-bucket resets below carry a counter's baseline through the span.
    begin_bucket(&mut aggregator, parent, from, min_ts);
    // The bucket being aggregated, and whether any of its samples counted.
    let mut current: Option<(Timestamp, bool)> = None;
    for sample in parent.stored_range_iter(from.max(min_ts), to) {
        let bucket_start = ctx.rule.calc_bucket_start(sample.timestamp);
        if current.is_none_or(|(open, _)| open != bucket_start) {
            if let Some((open, true)) = current {
                let value = AggregationHandler::finalize(&mut aggregator);
                add_dest_bucket(ctx, open, value, BucketWrite::Recalculation)?;
            }
            AggregationHandler::reset(&mut aggregator);
            current = Some((bucket_start, false));
        }
        if AggregationHandler::update(&mut aggregator, sample.timestamp, sample.value)
            && let Some((_, counted)) = current.as_mut()
        {
            *counted = true;
        }
    }
    if let Some((open, true)) = current {
        let value = AggregationHandler::finalize(&mut aggregator);
        add_dest_bucket(ctx, open, value, BucketWrite::Recalculation)?;
    }

    Ok(removed)
}

/// Re-establish the rule's open bucket from the source's surviving samples, retracting any
/// destination bucket the removal re-opened.
///
/// The invariant this restores (confirmed by black-box probing of the reference): the
/// destination holds exactly the buckets *strictly older* than the bucket containing the
/// source's current last timestamp. That bucket is by definition still open, and an open
/// bucket has no destination entry.
///
/// A removal that deletes the source's trailing samples therefore moves the open bucket
/// *backwards*, and every destination sample at or after the new open bucket belongs to a
/// bucket that is open again — it must be retracted, not left stranded. The differential
/// fuzzer found this via `TS.DEL` deleting the very sample whose arrival had closed the
/// preceding bucket: we kept publishing the closed value where the reference reports nothing.
///
/// Recomputing the aggregation state from the source (rather than patching it against the
/// removed range) is also what makes the re-opened bucket publish the right value when a later
/// write closes it again: its surviving samples are simply re-aggregated.
///
/// Returns how many destination samples it dropped.
fn resync_open_bucket_after_removal(
    ctx: &mut CompactionContext<'_>,
    open_start: Timestamp,
) -> TsdbResult<usize> {
    // The re-opened bucket and anything after it are no longer closed.
    let removed = ctx.dest.remove_range(open_start, Timestamp::MAX)?;

    let open_last = ctx.rule.bucket_last(open_start);
    recalculate_current_bucket(ctx, open_start, open_last, ctx.parent.get_min_timestamp())?;

    Ok(removed)
}

/// Start accumulating the bucket that begins at `bucket_start` from scratch. A counter
/// aggregator carries its baseline across buckets ([`Aggregator::carries_baseline`]), so it is
/// seeded with the sample a streaming rule would have carried in: the last counted one before the
/// bucket, at or above `min_ts`. With a retention window shorter than a bucket, the stream may
/// still hold a baseline that has since fallen below `min_ts`; the recalculation then starts
/// without it, just as it drops the bucket's own expired samples for every aggregator (see
/// `rebuild_open_bucket_as_of`).
pub(super) fn begin_bucket(
    aggregator: &mut Aggregator,
    parent: &TimeSeries,
    bucket_start: Timestamp,
    min_ts: Timestamp,
) {
    AggregationHandler::clear(aggregator);
    if aggregator.carries_baseline()
        && let Some(seed) = parent.last_value_before(bucket_start, min_ts)
    {
        AggregationHandler::update(aggregator, seed.timestamp, seed.value);
        AggregationHandler::reset(aggregator);
    }
}

/// A counter bucket's value depends on the sample before it, so rewriting the bucket that ends at
/// `bucket_last` can change the next bucket holding a counted sample: recompute that one too. Its
/// own samples are unchanged, so nothing after it moves. Returns the span of a closed successor
/// it rewrote; an open one is only re-aggregated.
///
/// With no counted sample after the bucket, an open bucket past it still carries the baseline the
/// rewrite may have changed — it holds only NaNs, which `first_value_after` skips — so it is
/// re-aggregated too.
///
/// `min_ts` gives the retention floor to read the successor through, from its start.
fn refresh_successor(
    ctx: &mut CompactionContext,
    bucket_last: Timestamp,
    min_ts: impl Fn(Timestamp) -> Timestamp,
) -> TsdbResult<Option<(Timestamp, Timestamp)>> {
    if !ctx.rule.aggregator.carries_baseline() {
        return Ok(None);
    }
    let Some(open) = ctx.rule.bucket_start else {
        return Ok(None);
    };
    let start = match ctx.parent.first_value_after(bucket_last) {
        Some(next) => ctx.rule.calc_bucket_start(next.timestamp),
        None if open > bucket_last => open,
        None => return Ok(None),
    };
    let last = ctx.rule.bucket_last(start);
    let min_ts = min_ts(start);
    match start.cmp(&open) {
        Ordering::Less => {
            recalculate_bucket(ctx, start, last, min_ts, null_ts_filter)?;
            Ok(Some((start, last)))
        }
        Ordering::Equal => {
            recalculate_current_bucket(ctx, start, last, min_ts)?;
            Ok(None)
        }
        // Past the open bucket: an append still to stream in.
        Ordering::Greater => Ok(None),
    }
}

/// Write one aggregated bucket to the destination.
///
/// The write replaces whatever the destination holds for the bucket — including with NaN, which
/// a recalculated bucket can finalize to: `std.p`/`std.s`/`var.p`/`var.s` when their
/// accumulation overflows on values near `f64::MAX`, `irate` over a counter reset, and the counters
/// over a lone sample with nothing before it. The duplicate policy cannot express that: every non-`BLOCK` policy, `LAST` included,
/// keeps the old value when the new one is NaN (`DuplicatePolicy::duplicate_value`), yet `add`
/// still reports the NaN as written. A back-fill that turned a published bucket's aggregate into
/// NaN therefore left the stale value in the destination while cascading the NaN downstream. So a
/// NaN first clears the bucket's existing entry and is then written as a fresh sample. Found by
/// `destination_matches_a_recomputation_from_the_source`.
///
/// This deliberately diverges from the reference (DIV-0060), which keeps the stale value although
/// its own `TS.RANGE ... AGGREGATION` over the source reports NaN for the bucket.
///
/// A [`BucketWrite::Close`] goes through the destination's `IGNORE` filter like any new write;
/// a [`BucketWrite::Recalculation`] does not (see `TimeSeries::add_unfiltered`).
pub(super) fn add_dest_bucket(
    ctx: &mut CompactionContext,
    ts: Timestamp,
    value: f64,
    write: BucketWrite,
) -> TsdbResult<()> {
    let bucket_start = ctx.rule.calc_bucket_start(ts);
    if value.is_nan() && !ctx.dest.is_empty() {
        ctx.dest.remove_range(bucket_start, bucket_start)?;
    }
    let policy = Some(DuplicatePolicy::KeepLast);
    let result = match write {
        BucketWrite::Close => ctx.dest.add(bucket_start, value, policy),
        BucketWrite::Recalculation => ctx.dest.add_unfiltered(bucket_start, value, policy),
    };
    match result {
        SampleAddResult::Ok(sample) => {
            ctx.written.push(sample);
            Ok(())
        }
        // A duplicate the destination ignored, or a bucket below its retention window.
        SampleAddResult::Ignored(_) | SampleAddResult::TooOld => Ok(()),
        x => {
            let base_msg = format!("TSDB: failed to add sample @{ts} to destination bucket: {x}",);
            log_warning(base_msg.as_str());
            Err(TsdbError::General(base_msg))
        }
    }
}

/// What an [`add_dest_bucket`] write is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BucketWrite {
    /// A bucket the rule just closed: new to the destination.
    Close,
    /// A bucket the rule had already published, recomputed from the source.
    Recalculation,
}

/// Aggregate the source samples in `[start, end]` that pass `filter`, ignoring anything below
/// `min_ts`.
///
/// The floor is a parameter rather than `series.get_min_timestamp()` because a batch is applied
/// as one sorted run while the retention trim runs after it: the window in force when a given
/// item would have been applied sequentially is not the series' current one. Callers outside the
/// batch path pass the current window, which is the same thing for them.
fn calculate_range<F>(
    series: &TimeSeries,
    aggregator: &mut Aggregator,
    start: Timestamp,
    end: Timestamp,
    min_ts: Timestamp,
    filter: F,
) -> bool
where
    F: Fn(Timestamp) -> bool,
{
    let mut has_samples = false;
    begin_bucket(aggregator, series, start, min_ts);
    for sample in series
        .stored_range_iter(start.max(min_ts), end)
        .filter(|sample| filter(sample.timestamp))
    {
        if aggregator.update(sample.timestamp, sample.value) {
            has_samples = true;
        }
    }
    has_samples
}

/// A fresh rule for the `compaction_ingest` benchmark.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn bench_rule(agg: crate::aggregators::AggregationType, bucket_ms: u64) -> CompactionRule {
    let mut aggregator =
        crate::aggregators::Aggregator::try_from(agg).expect("a rule type needs no condition");
    if let crate::aggregators::Aggregator::Rate(r) = &mut aggregator {
        r.set_window_ms(bucket_ms);
    }
    CompactionRule {
        dest: crate::series::SeriesLink::from("bench:dst"),
        aggregator,
        bucket_duration: bucket_ms,
        align_timestamp: 0,
        bucket_start: None,
        has_samples: false,
        dirty: false,
    }
}

/// One stored sample through one rule, exactly as `TS.ADD` drives it (a one-item batch). The
/// benchmark IDs predate the switch to that path, so criterion compares the two across it.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn bench_ingest_one(
    parent: &TimeSeries,
    dest: &mut TimeSeries,
    rule: &mut CompactionRule,
    sample: Sample,
    prev_last: Option<Timestamp>,
) {
    let samples = [sample];
    let order = [sample.timestamp];
    let mut cctx = CompactionContext::new(parent, dest, rule);
    let op = CompactionOp::Ingest {
        samples: &samples,
        prev_last,
        input_order: &order,
    };
    let _ = apply_op(&mut cctx, op);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregators::{AggregationHandler, AggregationType, Aggregator};
    use crate::series::{DuplicatePolicy, SampleAddResult, SeriesLink};
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    /// Every aggregator a rule accepts without an inline condition, except `twa`.
    const RULE_TYPES: &[AggregationType] = &[
        AggregationType::Avg,
        AggregationType::Sum,
        AggregationType::Min,
        AggregationType::Max,
        AggregationType::Range,
        AggregationType::Count,
        AggregationType::CountAll,
        AggregationType::CountNan,
        AggregationType::First,
        AggregationType::Last,
        AggregationType::StdP,
        AggregationType::StdS,
        AggregationType::VarP,
        AggregationType::VarS,
        AggregationType::Rate,
        AggregationType::IRate,
        AggregationType::Increase,
    ];

    fn fresh_rule(agg: AggregationType, bucket: u64) -> CompactionRule {
        let mut aggregator = crate::aggregators::Aggregator::try_from(agg).unwrap();
        if let Aggregator::Rate(r) = &mut aggregator {
            r.set_window_ms(bucket);
        }
        CompactionRule {
            dest: SeriesLink::from("dst"),
            aggregator,
            bucket_duration: bucket,
            align_timestamp: 0,
            bucket_start: None,
            has_samples: false,
            dirty: false,
        }
    }

    fn dest_samples(dest: &TimeSeries) -> Vec<(Timestamp, u64)> {
        dest.iter()
            .map(|s| (s.timestamp, s.value.to_bits()))
            .collect()
    }

    fn open_state(rule: &CompactionRule) -> (Option<Timestamp>, bool, Option<u64>) {
        let current = if rule.has_samples {
            AggregationHandler::current(&rule.aggregator).map(f64::to_bits)
        } else {
            None
        };
        (rule.bucket_start, rule.has_samples, current)
    }

    /// The path every write takes: a one-item batch.
    fn ingest_batch_of_one(
        parent: &TimeSeries,
        dest: &mut TimeSeries,
        rule: &mut CompactionRule,
        stored: Sample,
        prev_last: Option<Timestamp>,
    ) {
        let samples = [stored];
        let order = [stored.timestamp];
        let mut cctx = CompactionContext::new(parent, dest, rule);
        let op = CompactionOp::Ingest {
            samples: &samples,
            prev_last,
            input_order: &order,
        };
        apply_op(&mut cctx, op).unwrap();
    }

    /// A loaded rule whose aggregator holds state with no open bucket must not fold that state
    /// into the next bucket it opens. Unrepaired, bucket 1000 published 103 (the stale 100 plus
    /// the bucket's own 1 and 2).
    #[test]
    fn stale_state_without_an_open_bucket_is_cleared_before_it_reaches_a_bucket() {
        for has_samples in [true, false] {
            let mut rule = fresh_rule(AggregationType::Sum, 1000);
            rule.update(5, 100.0);
            rule.bucket_start = None;
            rule.has_samples = has_samples;
            assert_eq!(
                rule.repair_open_bucket(),
                Some(crate::series::OpenBucketRepair::Cleared)
            );
            assert_eq!(rule, fresh_rule(AggregationType::Sum, 1000));

            let mut parent = TimeSeries::new();
            let mut dest = TimeSeries::new();
            let mut prev = None;
            for (ts, v) in [(1000, 1.0), (1500, 2.0), (2000, 3.0), (3000, 4.0)] {
                assert!(matches!(parent.add(ts, v, None), SampleAddResult::Ok(_)));
                ingest_batch_of_one(&parent, &mut dest, &mut rule, Sample::new(ts, v), prev);
                prev = Some(ts);
            }
            let published: Vec<_> = dest.iter().map(|s| (s.timestamp, s.value)).collect();
            assert_eq!(
                published,
                [(1000, 3.0), (2000, 3.0)],
                "has_samples={has_samples}"
            );
        }
    }

    #[test]
    fn an_open_bucket_off_the_grid_marks_the_rule_for_a_rebuild() {
        let mut rule = fresh_rule(AggregationType::Sum, 1000);
        rule.update(1234, 1.0);
        rule.bucket_start = Some(1234);
        assert_eq!(
            rule.repair_open_bucket(),
            Some(crate::series::OpenBucketRepair::Rebuild)
        );
        assert!(rule.dirty);
        assert_eq!(
            rule.bucket_start,
            Some(1234),
            "the rebuild replaces it, not the load"
        );
    }

    /// The repair runs on every load, so it must leave anything the engine writes alone: a new
    /// rule, one mid-bucket, one past a closed bucket (a counter carrying its last sample) and a
    /// cleared one.
    #[test]
    fn open_bucket_repair_leaves_engine_written_state_alone() {
        for &agg in RULE_TYPES {
            let mut parent = TimeSeries::new();
            let mut dest = TimeSeries::new();
            let mut rule = fresh_rule(agg, 1000);
            assert_eq!(rule.repair_open_bucket(), None, "{agg:?}: new rule");

            let mut prev = None;
            for (ts, v) in [(100, 1.0), (700, 5.0), (1200, 2.0), (2500, f64::NAN)] {
                assert!(matches!(parent.add(ts, v, None), SampleAddResult::Ok(_)));
                ingest_batch_of_one(&parent, &mut dest, &mut rule, Sample::new(ts, v), prev);
                prev = Some(ts);
                let before = rule.clone();
                assert_eq!(rule.repair_open_bucket(), None, "{agg:?}: after {ts}");
                assert_eq!(rule, before, "{agg:?}: after {ts}");
            }

            rule.clear();
            assert_eq!(rule.repair_open_bucket(), None, "{agg:?}: cleared");
        }
    }

    /// `feed_open_bucket` must leave a rule exactly as an `Ingest` would for an all-append batch
    /// inside its open bucket, write nothing, and decline whatever the general path must handle.
    #[test]
    fn feeding_the_open_bucket_matches_an_ingest_that_stays_in_it() {
        let opening = Sample::new(100, 1.0);
        let inside: Vec<Sample> = [(200, 4.0), (350, f64::NAN), (499, -2.5)]
            .into_iter()
            .map(|(ts, value)| Sample::new(ts, value))
            .collect();
        let order: Vec<Timestamp> = inside.iter().map(|s| s.timestamp).collect();
        let parent = TimeSeries::new();
        let types = RULE_TYPES.iter().chain([&AggregationType::Twa]);

        for &agg in types {
            let open_rule = || {
                let mut rule = fresh_rule(agg, 500);
                ingest_batch_of_one(&parent, &mut TimeSeries::new(), &mut rule, opening, None);
                rule
            };

            let mut general = open_rule();
            let mut dest = TimeSeries::new();
            let mut cctx = CompactionContext::new(&parent, &mut dest, &mut general);
            let op = CompactionOp::Ingest {
                samples: &inside,
                prev_last: Some(opening.timestamp),
                input_order: &order,
            };
            apply_op(&mut cctx, op).unwrap();
            assert!(cctx.written.is_empty() && !cctx.closed_bucket, "{agg:?}");
            assert!(dest_samples(&dest).is_empty(), "{agg:?}");

            let mut fed = open_rule();
            assert!(feed_open_bucket(&mut fed, &inside), "{agg:?}");
            assert_eq!(open_state(&fed), open_state(&general), "{agg:?}");
            assert_eq!(fed.aggregator, general.aggregator, "{agg:?}");

            // Declined, and left untouched: a batch reaching the next bucket, a dirty rule,
            // and a rule with no open bucket yet.
            let mut rule = open_rule();
            let past = [Sample::new(200, 1.0), Sample::new(500, 1.0)];
            assert!(!feed_open_bucket(&mut rule, &past), "{agg:?}");
            assert_eq!(rule, open_rule(), "{agg:?}");
            rule.dirty = true;
            assert!(!feed_open_bucket(&mut rule, &inside), "{agg:?}");
            let mut fresh = fresh_rule(agg, 500);
            assert!(!feed_open_bucket(&mut fresh, &inside), "{agg:?}");
            assert_eq!(fresh, fresh_rule(agg, 500), "{agg:?}");
        }
    }

    #[test]
    fn is_all_appends_requires_increasing_items_above_the_last() {
        assert!(is_all_appends(None, &[5]));
        assert!(is_all_appends(Some(4), &[5, 6]));
        assert!(!is_all_appends(Some(5), &[5]));
        assert!(!is_all_appends(None, &[6, 5]));
        assert!(!is_all_appends(None, &[5, 5]));
        assert!(!is_all_appends(None, &[]));
    }

    /// The all-appends fast path must leave exactly what the general path leaves. A trailing
    /// repeat of the last timestamp is a duplicate-policy fold into the open bucket, not a
    /// back-fill, so it classifies every sample as an append like the fast path does while
    /// defeating the strictly-increasing check and forcing the replay.
    #[test]
    fn all_appends_fast_path_matches_the_general_path() {
        let samples: Vec<Sample> = [
            (100, 1.0),
            (300, 4.0),
            (450, 2.5),
            (600, 8.0),
            (1100, 3.0),
            (1700, 0.5),
        ]
        .into_iter()
        .map(|(ts, value)| Sample::new(ts, value))
        .collect();
        let fast_order: Vec<Timestamp> = samples.iter().map(|s| s.timestamp).collect();
        let mut slow_order = fast_order.clone();
        slow_order.push(*fast_order.last().unwrap());

        let mut published_any = false;
        for &agg in RULE_TYPES {
            // Once into a fresh series, once on top of an earlier write the batch sits above.
            for prev_last in [None, Some(50)] {
                let parent = TimeSeries::new();
                let mut results = Vec::new();
                for order in [&fast_order, &slow_order] {
                    let mut dest = TimeSeries::new();
                    let mut rule = fresh_rule(agg, 500);
                    let mut cctx = CompactionContext::new(&parent, &mut dest, &mut rule);
                    let op = CompactionOp::Ingest {
                        samples: &samples,
                        prev_last,
                        input_order: order,
                    };
                    apply_op(&mut cctx, op).unwrap();
                    let written = cctx
                        .written
                        .iter()
                        .map(|s| (s.timestamp, s.value.to_bits()));
                    let written: Vec<_> = written.collect();
                    results.push((dest_samples(&dest), open_state(&rule), written));
                }
                assert_eq!(
                    results[0], results[1],
                    "{agg:?}, prev_last={prev_last:?}: fast path diverged from the general path"
                );
                published_any |= !results[0].0.is_empty();
            }
        }
        assert!(published_any, "the batch should close at least one bucket");
    }

    /// Applies one TS.MADD already merged into `parent`: `samples` are the distinct stored
    /// results, `order` the accepted timestamps in argument order.
    fn ingest_madd(
        parent: &TimeSeries,
        dest: &mut TimeSeries,
        rule: &mut CompactionRule,
        samples: &[Sample],
        prev_last: Option<Timestamp>,
        order: &[Timestamp],
    ) {
        let mut cctx = CompactionContext::new(parent, dest, rule);
        let op = CompactionOp::Ingest {
            samples,
            prev_last,
            input_order: order,
        };
        apply_op(&mut cctx, op).unwrap();
    }

    /// Regression (fuzzer shrink): an in-batch repeat re-reads the open bucket through the
    /// retention window in force when it is applied, as RedisTimeSeries does for an upsert.
    /// `RETENTION 1000`, max/2000: after `TS.ADD k 0 0`, `TS.MADD k 1001 0 k 1001 -1` leaves
    /// bucket 0 holding only 1001 (0 has expired), so it is -1, not the 0 the aggregator had
    /// counted. Without retention nothing expires and the bucket stays at 0.
    #[test]
    fn in_batch_repeat_rereads_the_open_bucket_through_retention() {
        for (retention_ms, expected) in [(1000, -1.0), (0, 0.0)] {
            let mut parent = TimeSeries {
                retention: std::time::Duration::from_millis(retention_ms),
                ..Default::default()
            };
            let mut dest = TimeSeries::new();
            let mut rule = fresh_rule(AggregationType::Max, 2000);
            assert!(matches!(parent.add(0, 0.0, None), SampleAddResult::Ok(_)));
            ingest_batch_of_one(&parent, &mut dest, &mut rule, Sample::new(0, 0.0), None);

            // The merge has folded both items into one stored sample.
            parent.add_deferring_retention(1001, -1.0, Some(DuplicatePolicy::KeepLast));
            let stored = [Sample::new(1001, -1.0)];
            ingest_madd(
                &parent,
                &mut dest,
                &mut rule,
                &stored,
                Some(0),
                &[1001, 1001],
            );
            let current = AggregationHandler::current(&rule.aggregator);
            assert_eq!(current, Some(expected), "retention={retention_ms}");

            // A later append closes the bucket and publishes what the open bucket held.
            parent.add_deferring_retention(2500, 9.0, None);
            let next = [Sample::new(2500, 9.0)];
            ingest_madd(&parent, &mut dest, &mut rule, &next, Some(1001), &[2500]);
            assert_eq!(dest.iter().next(), Some(Sample::new(0, expected)));
        }
    }

    /// The re-read also covers a repeat whose bucket a later item of the same batch closes: the
    /// bucket is published from the aggregator and then overwritten by the recalculation.
    #[test]
    fn in_batch_repeat_then_advance_publishes_the_reread_bucket() {
        let mut parent = TimeSeries {
            retention: std::time::Duration::from_millis(1000),
            ..Default::default()
        };
        let mut dest = TimeSeries::new();
        let mut rule = fresh_rule(AggregationType::Count, 2000);
        assert!(matches!(parent.add(0, 5.0, None), SampleAddResult::Ok(_)));
        ingest_batch_of_one(&parent, &mut dest, &mut rule, Sample::new(0, 5.0), None);

        parent.add_deferring_retention(1001, 8.0, Some(DuplicatePolicy::KeepLast));
        parent.add_deferring_retention(2100, 1.0, None);
        let stored = [Sample::new(1001, 8.0), Sample::new(2100, 1.0)];
        ingest_madd(
            &parent,
            &mut dest,
            &mut rule,
            &stored,
            Some(0),
            &[1001, 1001, 2100],
        );

        let published: Vec<_> = dest.iter().map(|s| (s.timestamp, s.value)).collect();
        assert_eq!(
            published,
            [(0, 1.0)],
            "0 expired before the repeat re-read bucket 0"
        );
        assert_eq!(rule.bucket_start, Some(2000));
    }

    /// A rule's destination samples and open-bucket state ([`dest_samples`], [`open_state`]).
    type RuleOutcome = (
        Vec<(Timestamp, u64)>,
        (Option<Timestamp>, bool, Option<u64>),
    );

    /// What one rule leaves after `pre` and then `items`, written either as single adds or with
    /// `items` as one TS.MADD batch: the destination and the open bucket.
    fn ingest_counter_case(
        agg: AggregationType,
        retention_ms: u64,
        pre: &[(Timestamp, f64)],
        items: &[(Timestamp, f64)],
        as_batch: bool,
    ) -> RuleOutcome {
        let mut parent = TimeSeries {
            retention: std::time::Duration::from_millis(retention_ms),
            ..Default::default()
        };
        let mut dest = TimeSeries::new();
        let mut rule = fresh_rule(agg, 2000);
        let mut add_one = |parent: &mut TimeSeries, dest: &mut TimeSeries, (ts, v)| {
            let prev = parent.last_sample.map(|s| s.timestamp);
            parent.add_deferring_retention(ts, v, Some(DuplicatePolicy::KeepLast));
            let stored = parent.get_sample(ts).unwrap().unwrap();
            ingest_batch_of_one(parent, dest, &mut rule, stored, prev);
        };
        for &item in pre {
            add_one(&mut parent, &mut dest, item);
        }
        if as_batch {
            let prev = parent.last_sample.map(|s| s.timestamp);
            for &(ts, v) in items {
                parent.add_deferring_retention(ts, v, Some(DuplicatePolicy::KeepLast));
            }
            let mut touched: Vec<Timestamp> = items.iter().map(|(ts, _)| *ts).collect();
            touched.sort_unstable();
            touched.dedup();
            let stored: Vec<Sample> = touched
                .iter()
                .map(|ts| parent.get_sample(*ts).unwrap().unwrap())
                .collect();
            let order: Vec<Timestamp> = items.iter().map(|(ts, _)| *ts).collect();
            ingest_madd(&parent, &mut dest, &mut rule, &stored, prev, &order);
        } else {
            for &item in items {
                add_one(&mut parent, &mut dest, item);
            }
        }
        (dest_samples(&dest), open_state(&rule))
    }

    /// Regression (review): refreshing a recalculated bucket's successor must not read it at a
    /// lower retention floor than the batch already applied to it. With `RETENTION 1000`, the
    /// back-fill at 2500 re-reads open bucket 2000 above 2001; bucket 0's refresh then re-read it
    /// above 1 and counted the expired 2000 again (`increase` 18 or 19, sequentially 5). The
    /// second batch reaches it through a back-fill instead of an in-batch repeat.
    #[test]
    fn successor_refresh_keeps_the_highest_floor_of_the_batch() {
        let batches: [&[(Timestamp, f64)]; 2] = [
            &[
                (1001, 1.0),
                (1001, 2.0),
                (2000, 10.0),
                (3001, 20.0),
                (2500, 15.0),
            ],
            &[
                (1001, 1.0),
                (500, 5.0),
                (2000, 10.0),
                (3001, 20.0),
                (2500, 15.0),
            ],
        ];
        for agg in [AggregationType::Increase, AggregationType::Rate] {
            for items in batches {
                let pre = [(0, 0.0)];
                let batch = ingest_counter_case(agg, 1000, &pre, items, true);
                let sequential = ingest_counter_case(agg, 1000, &pre, items, false);
                assert_eq!(batch, sequential, "{agg:?} {items:?}");
            }
        }
    }

    /// A counter re-reads the baseline it carries into the open bucket on an in-batch repeat,
    /// even where the floor lies below the bucket's start: `RETENTION 1000`, baseline 2700, and
    /// repeats at 4500 put the floor at 3500, so bucket 4000 starts without it, as sequential
    /// adds leave it.
    #[test]
    fn in_batch_repeat_rereads_a_counter_baseline() {
        for agg in [
            AggregationType::IRate,
            AggregationType::Increase,
            AggregationType::Rate,
        ] {
            let pre = [(2700, 0.0)];
            let items = [(4500, 22.0), (4500, 7.0), (4500, 22.0)];
            let batch = ingest_counter_case(agg, 1000, &pre, &items, true);
            let sequential = ingest_counter_case(agg, 1000, &pre, &items, false);
            assert_eq!(batch, sequential, "{agg:?}");
        }
    }

    /// Regression (oracle shrink): a back-fill that turns a published bucket's aggregate into NaN
    /// must replace the destination value, not leave the stale one behind. `irate` over
    /// `3500=1, 3799=0` is a counter reset with no rate.
    #[test]
    fn backfill_turning_a_published_bucket_into_nan_replaces_it() {
        let mut parent = TimeSeries::new();
        let mut dest = TimeSeries::new();
        let mut rule = fresh_rule(AggregationType::IRate, 500);
        for (ts, value) in [(3500, 0.0), (3799, 0.0), (4000, 0.0), (3500, 1.0)] {
            let prev_last = parent.last_sample.map(|s| s.timestamp);
            let SampleAddResult::Ok(stored) =
                parent.add(ts, value, Some(DuplicatePolicy::KeepLast))
            else {
                panic!("sample @{ts} rejected");
            };
            ingest_batch_of_one(&parent, &mut dest, &mut rule, stored, prev_last);
        }
        let samples: Vec<Sample> = dest.iter().collect();
        assert_eq!(samples.len(), 1, "{samples:?}");
        assert_eq!(samples[0].timestamp, 3500);
        assert!(
            samples[0].value.is_nan(),
            "bucket 3500 kept {}",
            samples[0].value
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        /// A batch merged through the TS.MADD/TS.ADDBULK merge path compacts to the same rule
        /// state whatever value its `Ok` results carry for an upsert. The merge path reports the
        /// stored (policy-merged) value, single adds and the in-batch-duplicate fallback report
        /// the input value, and a read-back reports the stored one. All three must agree with a
        /// recomputation from the source: an upsert is always a back-fill, whose bucket is
        /// re-read from the source, and an append's stored value is its input value.
        #[test]
        fn ingest_ignores_the_value_reported_for_an_upsert(
            agg in prop::sample::select(RULE_TYPES),
            bucket in prop::sample::select(&[500u64, 1000][..]),
            policy in prop::sample::select(&[
                DuplicatePolicy::Block,
                DuplicatePolicy::KeepFirst,
                DuplicatePolicy::KeepLast,
                DuplicatePolicy::Min,
                DuplicatePolicy::Max,
                DuplicatePolicy::Sum,
            ][..]),
            history in prop::collection::vec((0i64..4000, -100i32..100), 0..20),
            batch in prop::collection::btree_map(0i64..5000, -100i32..100, 2..12)
                .prop_flat_map(|m| Just(m.into_iter().collect::<Vec<_>>()).prop_shuffle()),
        ) {
            let mut parent = TimeSeries::new();
            parent.sample_duplicates.policy = Some(policy);
            let mut dest = TimeSeries::new();
            let mut rule = fresh_rule(agg, bucket);
            for (ts, value) in history {
                let prev_last = parent.last_sample.map(|s| s.timestamp);
                if let SampleAddResult::Ok(stored) = parent.add(ts, value as f64, None) {
                    let stored = parent.get_sample(stored.timestamp).unwrap().unwrap();
                    ingest_batch_of_one(&parent, &mut dest, &mut rule, stored, prev_last);
                }
            }

            let prev_last = parent.last_sample.map(|s| s.timestamp);
            let input: Vec<Sample> =
                batch.iter().map(|&(ts, v)| Sample::new(ts, v as f64)).collect();
            let results = parent.merge_samples_deferring_retention(&input, None);
            let accepted: Vec<(Sample, Sample)> = results
                .iter()
                .zip(&input)
                .filter_map(|(res, inp)| match res {
                    SampleAddResult::Ok(reported) => Some((*reported, *inp)),
                    _ => None,
                })
                .collect();
            prop_assume!(!accepted.is_empty());
            let order: Vec<Timestamp> = accepted.iter().map(|(r, _)| r.timestamp).collect();

            let variants: [fn(&TimeSeries, Sample, Sample) -> Sample; 3] = [
                |_, reported, _| reported,
                |_, _, input| input,
                |series, reported, _| series.get_sample(reported.timestamp).unwrap().unwrap(),
            ];
            let mut views = Vec::new();
            for payload in variants {
                let mut samples: Vec<Sample> =
                    accepted.iter().map(|&(r, i)| payload(&parent, r, i)).collect();
                samples.sort_by_key(|s| s.timestamp);
                let mut dest = dest.clone();
                let mut rule = rule.clone();
                let mut cctx = CompactionContext::new(&parent, &mut dest, &mut rule);
                let op = CompactionOp::Ingest {
                    samples: &samples,
                    prev_last,
                    input_order: &order,
                };
                apply_op(&mut cctx, op).unwrap();
                views.push(rule_view(&dest, &rule));
            }
            let expected = recompute(&parent, agg, bucket);
            prop_assert_eq!(&views[0], &expected, "merge-path payload");
            prop_assert_eq!(&views[1], &expected, "input payload");
            prop_assert_eq!(&views[2], &expected, "stored payload");
        }

        /// Without retention, the destination holds exactly the buckets strictly older
        /// than the one containing the source's last sample that received at least one counted
        /// sample, each the aggregate of the source's samples in timestamp order, and the rule's
        /// open bucket is the aggregate of the newest bucket. A failure is an engine bug.
        #[test]
        fn destination_matches_a_recomputation_from_the_source(
            agg in prop::sample::select(RULE_TYPES),
            bucket in prop::sample::select(&[500u64, 1000][..]),
            writes in prop::collection::vec((0i64..5000, -100i32..100), 1..40),
        ) {
            let mut parent = TimeSeries::new();
            let mut dest = TimeSeries::new();
            let mut rule = fresh_rule(agg, bucket);
            for (ts, value) in writes {
                let prev_last = parent.last_sample.map(|s| s.timestamp);
                if let SampleAddResult::Ok(stored) =
                    parent.add(ts, value as f64, Some(DuplicatePolicy::KeepLast))
                {
                    ingest_batch_of_one(&parent, &mut dest, &mut rule, stored, prev_last);
                }
            }
            prop_assert_eq!(rule_view(&dest, &rule), recompute(&parent, agg, bucket));
        }

        /// A removal anywhere in `src → mid → dst` leaves every level equal to a recomputation
        /// from its own parent, the cascade handing each level the span the level above
        /// rewrote. Covers a `dst` whose buckets do not nest in `mid`'s (300, 700), whose
        /// recalculated parent bucket can start before the removal, and a `dst` resynced over a
        /// `mid` that did not change — what it sees when `mid`'s own application failed.
        #[test]
        fn removal_cascade_matches_a_recomputation_from_each_parent(
            agg in prop::sample::select(RULE_TYPES),
            mid_bucket in prop::sample::select(&[500u64, 1000][..]),
            dst_bucket in prop::sample::select(&[300u64, 700, 2000][..]),
            writes in prop::collection::vec((0i64..5000, -100i32..100), 1..40),
            removal in (0i64..5500, 0i64..2000),
        ) {
            let mut chain = Chain::new(agg, mid_bucket, dst_bucket);
            for (ts, value) in writes {
                chain.ingest(ts, value as f64);
            }
            chain.check()?;

            let (start, end) = (removal.0, removal.0 + removal.1);
            {
                let mut cctx = CompactionContext::new(&chain.mid, &mut chain.dst, &mut chain.to_dst);
                apply_op(&mut cctx, CompactionOp::RemoveRange { start, end }).unwrap();
            }
            chain.check()?;

            chain.remove(start, end);
            chain.check()?;
        }
    }

    /// A rule's destination samples and open state, as [`recompute`] reports them.
    type RuleView = (
        Vec<(Timestamp, u64)>,
        (Option<Timestamp>, bool, Option<u64>),
    );

    fn rule_view(dest: &TimeSeries, rule: &CompactionRule) -> RuleView {
        (dest_samples(dest), open_state(rule))
    }

    /// What a rule over `parent` must hold, without retention: the destination holds exactly the
    /// buckets strictly older than the one containing the parent's last sample that received at
    /// least one counted sample, each the aggregate of the parent's samples in timestamp order,
    /// and the open bucket is the aggregate of the newest bucket. One aggregator streams the whole
    /// parent, reset at each bucket boundary, so a counter's bucket starts from the sample before
    /// it exactly as a streaming rule's does.
    fn recompute(parent: &TimeSeries, agg: AggregationType, bucket: u64) -> RuleView {
        let rule = fresh_rule(agg, bucket);
        let Some(last) = parent.last_sample else {
            return (Vec::new(), (None, false, None));
        };
        let open = rule.calc_bucket_start(last.timestamp);
        let mut aggregator = fresh_rule(agg, bucket).aggregator;
        let mut expected = Vec::new();
        // The bucket being aggregated, and whether any of its samples counted.
        let mut current: Option<(Timestamp, bool)> = None;
        for sample in parent.iter() {
            let start = rule.calc_bucket_start(sample.timestamp);
            if current.is_none_or(|(open_start, _)| open_start != start) {
                if let Some((closed, true)) = current {
                    expected.push((
                        closed,
                        AggregationHandler::finalize(&mut aggregator).to_bits(),
                    ));
                }
                AggregationHandler::reset(&mut aggregator);
                current = Some((start, false));
            }
            if AggregationHandler::update(&mut aggregator, sample.timestamp, sample.value)
                && let Some((_, counted)) = current.as_mut()
            {
                *counted = true;
            }
        }
        let open_expected = match current {
            Some((start, true)) if start == open => (
                Some(open),
                true,
                AggregationHandler::current(&aggregator).map(f64::to_bits),
            ),
            _ => (Some(open), false, None),
        };
        (expected, open_expected)
    }

    /// `src → mid → dst`, driven the way `cascade::process_series_with_compaction` drives it.
    struct Chain {
        agg: AggregationType,
        mid_bucket: u64,
        dst_bucket: u64,
        src: TimeSeries,
        mid: TimeSeries,
        dst: TimeSeries,
        to_mid: CompactionRule,
        to_dst: CompactionRule,
    }

    impl Chain {
        fn new(agg: AggregationType, mid_bucket: u64, dst_bucket: u64) -> Self {
            Self {
                agg,
                mid_bucket,
                dst_bucket,
                src: TimeSeries::new(),
                mid: TimeSeries::new(),
                dst: TimeSeries::new(),
                to_mid: fresh_rule(agg, mid_bucket),
                to_dst: fresh_rule(agg, dst_bucket),
            }
        }

        /// One write to `src`, cascading what `mid` committed (sorted, the last write of each
        /// timestamp winning, as `dedupe_written_samples` does).
        fn ingest(&mut self, ts: Timestamp, value: f64) {
            let prev_last = self.src.last_sample.map(|s| s.timestamp);
            let SampleAddResult::Ok(stored) =
                self.src.add(ts, value, Some(DuplicatePolicy::KeepLast))
            else {
                return;
            };
            let mid_prev_last = self.mid.last_sample.map(|s| s.timestamp);
            let written = {
                let samples = [stored];
                let order = [stored.timestamp];
                let mut cctx = CompactionContext::new(&self.src, &mut self.mid, &mut self.to_mid);
                let op = CompactionOp::Ingest {
                    samples: &samples,
                    prev_last,
                    input_order: &order,
                };
                apply_op(&mut cctx, op).unwrap();
                std::mem::take(&mut cctx.written)
            };
            let mut by_ts: BTreeMap<Timestamp, Sample> = BTreeMap::new();
            for sample in written {
                by_ts.insert(sample.timestamp, sample);
            }
            if by_ts.is_empty() {
                return;
            }
            let samples: Vec<Sample> = by_ts.into_values().collect();
            let order: Vec<Timestamp> = samples.iter().map(|s| s.timestamp).collect();
            let mut cctx = CompactionContext::new(&self.mid, &mut self.dst, &mut self.to_dst);
            let op = CompactionOp::Ingest {
                samples: &samples,
                prev_last: mid_prev_last,
                input_order: &order,
            };
            apply_op(&mut cctx, op).unwrap();
        }

        /// `TS.DEL src start end`: remove from `src`, then cascade each level's rewritten span.
        fn remove(&mut self, start: Timestamp, end: Timestamp) {
            self.src.remove_range(start, end).unwrap();
            let span = {
                let mut cctx = CompactionContext::new(&self.src, &mut self.mid, &mut self.to_mid);
                apply_op(&mut cctx, CompactionOp::RemoveRange { start, end }).unwrap();
                cctx.rewritten
            };
            // As in the cascade, a level that lost nothing leaves the next one alone.
            let Some((start, end)) = span else {
                return;
            };
            let mut cctx = CompactionContext::new(&self.mid, &mut self.dst, &mut self.to_dst);
            apply_op(&mut cctx, CompactionOp::RemoveRange { start, end }).unwrap();
        }

        fn check(&self) -> Result<(), TestCaseError> {
            prop_assert_eq!(
                rule_view(&self.mid, &self.to_mid),
                recompute(&self.src, self.agg, self.mid_bucket),
                "mid"
            );
            prop_assert_eq!(
                rule_view(&self.dst, &self.to_dst),
                recompute(&self.mid, self.agg, self.dst_bucket),
                "dst"
            );
            Ok(())
        }
    }

    /// A back-fill into a closed bucket must refresh the baseline the open bucket carries even
    /// when that bucket holds only NaNs, which `first_value_after` skips. Rewriting 500 from 3 to
    /// 5 left bucket 1000 counting from 3: 4 instead of 2.
    #[test]
    fn backfill_refreshes_the_baseline_of_a_nan_only_open_bucket() {
        for agg in [
            AggregationType::Increase,
            AggregationType::Rate,
            AggregationType::IRate,
        ] {
            let mut parent = TimeSeries::new();
            let mut dest = TimeSeries::new();
            let mut rule = fresh_rule(agg, 1000);
            for (ts, value) in [
                (0, 1.0),
                (500, 3.0),
                (1000, f64::NAN),
                (500, 5.0),
                (1500, 7.0),
                (2000, 7.0),
            ] {
                let prev_last = parent.last_sample.map(|s| s.timestamp);
                let SampleAddResult::Ok(stored) =
                    parent.add(ts, value, Some(DuplicatePolicy::KeepLast))
                else {
                    panic!("sample @{ts} rejected");
                };
                ingest_batch_of_one(&parent, &mut dest, &mut rule, stored, prev_last);
            }
            // 7 - 5: an increase of 2, over a 1 s bucket (rate) and 1 s between samples (irate).
            let bucket_1000 = dest.iter().find(|s| s.timestamp == 1000).map(|s| s.value);
            assert_eq!(bucket_1000, Some(2.0), "{agg:?}");
        }
    }

    /// `src → mid SUM/1000 → dst SUM/2000`, and a removal reaching
    /// into mid's bucket 1000 without covering it. mid recalculates that bucket and keeps it; dst
    /// must still count it, although its timestamp lies inside the removed range.
    #[test]
    fn removal_keeps_a_recalculated_parent_bucket_inside_the_range() {
        let mut chain = Chain::new(AggregationType::Sum, 1000, 2000);
        for (ts, value) in [
            (0, 1.0),
            (1000, 2.0),
            (1600, 32.0),
            (2000, 4.0),
            (3000, 8.0),
            (4000, 16.0),
        ] {
            chain.ingest(ts, value);
        }
        chain.remove(500, 1500);
        let mid: Vec<_> = chain.mid.iter().map(|s| (s.timestamp, s.value)).collect();
        let dst: Vec<_> = chain.dst.iter().map(|s| (s.timestamp, s.value)).collect();
        assert_eq!(mid, [(0, 1.0), (1000, 32.0), (2000, 4.0), (3000, 8.0)]);
        assert_eq!(dst, [(0, 33.0)]);
    }

    /// The last representable bucket (`[i64::MAX - 807, i64::MAX]` at 1000 ms) has no exclusive
    /// end; recomputing it — for an upsert, or after a removal — must still cover its samples,
    /// not an empty range that clears the open aggregate.
    #[test]
    fn terminal_bucket_recalculates_over_its_samples() {
        const START: Timestamp = 9_223_372_036_854_775_000;
        let mut parent = TimeSeries::new();
        let mut dest = TimeSeries::new();
        let mut rule = fresh_rule(AggregationType::Sum, 1000);
        for (ts, value) in [
            (START + 1, 5.0),
            (Timestamp::MAX - 1, 7.0),
            (Timestamp::MAX - 1, 9.0),
        ] {
            let prev_last = parent.last_sample.map(|s| s.timestamp);
            let SampleAddResult::Ok(stored) =
                parent.add(ts, value, Some(DuplicatePolicy::KeepLast))
            else {
                panic!("sample @{ts} rejected");
            };
            ingest_batch_of_one(&parent, &mut dest, &mut rule, stored, prev_last);
        }
        assert_eq!(
            open_state(&rule),
            (Some(START), true, Some(14f64.to_bits()))
        );

        let removed = Timestamp::MAX - 1;
        parent.remove_range(removed, removed).unwrap();
        let mut cctx = CompactionContext::new(&parent, &mut dest, &mut rule);
        apply_op(
            &mut cctx,
            CompactionOp::RemoveRange {
                start: removed,
                end: removed,
            },
        )
        .unwrap();
        assert_eq!(open_state(&rule), (Some(START), true, Some(5f64.to_bits())));
        assert!(dest.is_empty());
    }

    /// Writes `writes` one by one through a 10 ms rule, then removes `removed` if given, and
    /// returns the [`rule_view`] after each step, with timestamps as offsets from `origin`.
    fn bucket_states(
        agg: AggregationType,
        align: i64,
        origin: Timestamp,
        writes: &[(i64, f64)],
        removed: Option<i64>,
    ) -> Vec<RuleView> {
        let mut parent = TimeSeries::new();
        let mut dest = TimeSeries::new();
        let mut rule = fresh_rule(agg, 10);
        rule.align_timestamp = align;
        let state = |dest: &TimeSeries, rule: &CompactionRule| -> RuleView {
            let (written, (start, has_samples, current)) = rule_view(dest, rule);
            let written = written.into_iter().map(|(t, v)| (t - origin, v)).collect();
            (written, (start.map(|t| t - origin), has_samples, current))
        };
        let mut states = Vec::new();
        for &(offset, value) in writes {
            let prev_last = parent.last_sample.map(|s| s.timestamp);
            let SampleAddResult::Ok(stored) =
                parent.add(origin + offset, value, Some(DuplicatePolicy::KeepLast))
            else {
                panic!("sample at offset {offset} rejected");
            };
            ingest_batch_of_one(&parent, &mut dest, &mut rule, stored, prev_last);
            states.push(state(&dest, &rule));
        }
        if let Some(removed) = removed {
            let at = origin + removed;
            parent.remove_range(at, at).unwrap();
            let mut cctx = CompactionContext::new(&parent, &mut dest, &mut rule);
            apply_op(&mut cctx, CompactionOp::RemoveRange { start: at, end: at }).unwrap();
            states.push(state(&dest, &rule));
        }
        states
    }

    /// A bucket at the top of the timestamp range aggregates like the same bucket anywhere else:
    /// the last one includes `i64::MAX`, and one whose successor starts there ends just before it.
    #[test]
    fn top_of_range_buckets_aggregate_like_any_other() {
        const MAX: Timestamp = Timestamp::MAX;
        for &agg in RULE_TYPES.iter().chain([&AggregationType::Twa]) {
            // MAX % 10 == 7: at align 0 the last bucket starts at MAX - 7 and holds MAX.
            let writes = [(0, 1.0), (7, 3.0), (0, 1.0), (5, 5.0)];
            assert_eq!(
                bucket_states(agg, 0, MAX - 7, &writes, Some(7)),
                bucket_states(agg, 0, 1000, &writes, Some(7)),
                "{agg:?} last bucket"
            );
            // At align 7 a bucket starts at MAX, so the one before it ends at MAX - 1.
            let writes = [(0, 1.0), (9, 5.0), (10, 3.0), (5, 2.0), (9, 4.0)];
            assert_eq!(
                bucket_states(agg, 7, MAX - 10, &writes, Some(0)),
                bucket_states(agg, 7, 1007, &writes, Some(0)),
                "{agg:?} bucket before MAX"
            );
        }
    }

    /// Recalculating the shortened first bucket matches appending the stored samples in order.
    #[test]
    fn shortened_first_bucket_recalculates_over_its_own_samples() {
        for &agg in RULE_TYPES.iter().chain([&AggregationType::Twa]) {
            // Align 3, 10 ms: [0, 3) and [3, 13) are closed, [13, 23) is open.
            let appends = [(0, 1.0), (3, 100.0), (11, 7.0), (15, 9.0)];
            // A back-fill and a rewrite in [0, 3), then the removal of the back-filled sample.
            let writes = [&appends[..], &[(2, 3.0), (0, 2.0)]].concat();
            let states = bucket_states(agg, 3, 0, &writes, Some(2));
            let stored: [&[(i64, f64)]; 3] = [
                &[(0, 1.0), (2, 3.0), (3, 100.0), (11, 7.0), (15, 9.0)],
                &[(0, 2.0), (2, 3.0), (3, 100.0), (11, 7.0), (15, 9.0)],
                &[(0, 2.0), (3, 100.0), (11, 7.0), (15, 9.0)],
            ];
            assert_eq!(states.len(), appends.len() + stored.len());
            for (state, samples) in states[appends.len()..].iter().zip(stored) {
                // Appended in timestamp order, so no bucket is recalculated.
                let appended = bucket_states(agg, 3, 0, samples, None);
                assert_eq!(Some(state), appended.last(), "{agg:?} {samples:?}");
            }
        }
    }
}
