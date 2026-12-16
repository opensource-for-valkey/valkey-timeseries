//! What a `twa` rule changes in compaction. A `twa` bucket draws lines to the nearest samples
//! outside it, so a write changes the buckets beside it too, and a bucket that retention has
//! partly dropped cannot be rebuilt. In the order a write meets them:
//!
//! 1. [`TimeSeries::needs_write_order`]: whether a batch must be applied one write at a time.
//! 2. [`open`], [`carried_in`] and [`closing`]: the samples a bucket opens and closes with.
//! 3. [`refresh_neighbors`], [`refresh_after_backfill`] and [`rebuild_span`]: which published
//!    buckets a change recalculates.
//!
//! The arithmetic of one bucket is `crate::aggregators::twa`'s.
use super::engine::{
    BucketWrite, CompactionContext, add_dest_bucket, null_ts_filter, pass_floor,
    recalculate_bucket, recalculate_current_bucket,
};
use super::{CompactionRule, TEMP_VEC_LEN};
use crate::aggregators::{BucketInterval, TwaAggregator, TwaOpening};
use crate::common::{Sample, Timestamp};
use crate::error::TsdbResult;
use crate::series::{SeriesSampleIterator, TimeSeries};
use smallvec::SmallVec;

// 1. Write order.

impl TimeSeries {
    /// Whether a batch writing `batch`, in write order, must be applied item by item: a `twa`
    /// rule reads the series, and a sample back-fills or repeats a stored timestamp or an earlier
    /// one in the batch. A back-fill refreshes the buckets beside it as they are at that moment:
    /// the retention floor then in force, whether the rule has seen the sample before its
    /// bucket, and which buckets the destination's IGNORE dropped. Only the single writes' order
    /// gives the single writes' result, so such a batch costs what its single writes do.
    /// Appends still merge.
    pub(crate) fn needs_write_order(&self, batch: impl Iterator<Item = Sample>) -> bool {
        if !self
            .rules
            .iter()
            .any(|rule| rule.aggregator.reads_neighbors())
        {
            return false;
        }
        let mut high_water = self.last_sample.map(|last| last.timestamp);
        batch.into_iter().any(|sample| {
            let back_fill = high_water.is_some_and(|max| sample.timestamp <= max);
            high_water = high_water.max(Some(sample.timestamp));
            back_fill
        })
    }
}

// 2. Opening and closing a bucket.

/// Opens `twa` on the bucket `[bucket_start, end)`, carrying `incoming` in.
pub(super) fn open(
    twa: &mut TwaAggregator,
    bucket_start: Timestamp,
    end: Timestamp,
    incoming: Option<Sample>,
) {
    twa.begin(TwaOpening {
        interval: BucketInterval {
            start: bucket_start,
            end: end.max(bucket_start),
        },
        incoming,
    });
}

/// The sample a rebuilt bucket at `bucket_start` carries in: the previous bucket's last real
/// sample, else its last sample, which is NaN. Read through the floor `min_ts`.
pub(super) fn carried_in(
    rule: &CompactionRule,
    parent: &TimeSeries,
    bucket_start: Timestamp,
    min_ts: Timestamp,
) -> Option<Sample> {
    let mut before =
        SeriesSampleIterator::new(parent, min_ts, bucket_start.saturating_sub(1), true)
            .take_while(|p| p.timestamp < bucket_start);
    // The previous bucket's last real sample, else its last sample, which is NaN.
    before.next().map(|raw| {
        let previous_start = rule.calc_bucket_start(raw.timestamp);
        if raw.value.is_nan() {
            before
                .take_while(|p| p.timestamp >= previous_start)
                .find(|p| !p.value.is_nan())
                .unwrap_or(raw)
        } else {
            raw
        }
    })
}

/// The first sample after the bucket at `bucket_start`, which closes it.
pub(super) fn closing(
    rule: &CompactionRule,
    parent: &TimeSeries,
    bucket_start: Timestamp,
    min_ts: Timestamp,
) -> Option<Sample> {
    let end = rule.bucket_end(bucket_start);
    (end > bucket_start)
        .then(|| {
            parent
                .stored_range_iter(end.max(min_ts), Timestamp::MAX)
                .next()
        })
        .flatten()
}

// 3. Recalculating the buckets beside a change.

/// What changed the source, which sets how a rewritten neighbor reaches the next rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Change {
    /// An ingest. The neighbor's new value cascades as a written sample, like the bucket's own.
    Write,
    /// A removal, which cascades only its rewritten span: the neighbor is added to that span.
    Removal,
}

/// A TWA bucket depends on the nearest samples outside it, so a change in
/// `[start, end]` can change the closest bucket on either side. Only buckets the
/// destination already holds, and the open bucket, are refreshed. A closed bucket that
/// starts below its retention floor is kept: the source no longer holds all of it, and the
/// write did not touch it.
///
/// `min_ts` is the retention floor to find the neighbors through; `floor` gives the one to
/// recalculate a neighbor through, from its start, or `None` to leave it as it is.
///
/// `written` is the lowest and highest timestamp a write changed in `[start, end]`, in a series
/// that keeps every sample. The bucket before reads only the first sample of `[start, end]`,
/// and the bucket after only the newest real one, so a write between those leaves that side as
/// it is. Under retention a refresh also applies the floor in force now, so both sides are
/// refreshed.
pub(super) fn refresh_neighbors(
    ctx: &mut CompactionContext,
    change: Change,
    start: Timestamp,
    end: Timestamp,
    min_ts: Timestamp,
    written: Option<(Timestamp, Timestamp)>,
    floor: impl Fn(Timestamp) -> Option<Timestamp>,
) -> TsdbResult<()> {
    if !ctx.rule.aggregator.reads_neighbors() {
        return Ok(());
    }
    let before = (start > min_ts)
        .then(|| SeriesSampleIterator::new(ctx.parent, min_ts, start - 1, true).next())
        .flatten();
    let after = end.checked_add(1).and_then(|next| {
        ctx.parent
            .stored_range_iter(next.max(min_ts), Timestamp::MAX)
            .next()
    });
    let retains_all = ctx.parent.retention.is_zero();
    let written = written.filter(|_| retains_all);
    // Whether the write left the edge sample that side reads: a sample before `low`, or a
    // real one after `high`.
    let unread = |later: bool| {
        written.is_some_and(|(low, high)| {
            if later {
                high < end
                    && ctx
                        .parent
                        .stored_range_iter(high + 1, end)
                        .any(|p| !p.value.is_nan())
            } else {
                low > start
                    && ctx
                        .parent
                        .stored_range_iter(start.max(min_ts), low - 1)
                        .next()
                        .is_some()
            }
        })
    };
    for (point, later) in [(before, false), (after, true)] {
        let Some(point) = point else {
            continue;
        };
        let bucket = ctx.rule.calc_bucket_start(point.timestamp);
        let Some(floor) = floor(bucket).filter(|_| !unread(later)) else {
            continue;
        };
        let last = ctx.rule.bucket_last(bucket);
        let partly_dropped = !retains_all && bucket < floor;
        if ctx.rule.bucket_start == Some(bucket) {
            recalculate_current_bucket(ctx, bucket, last, floor)?;
        } else if !partly_dropped && ctx.dest.get_sample(bucket)?.is_some() {
            recalculate_bucket(ctx, bucket, last, floor, null_ts_filter)?;
            // Marking the span on an ingest would make the next rule rebuild its open bucket.
            if change == Change::Removal {
                ctx.note_rewritten(bucket, last);
            }
        }
    }
    Ok(())
}

/// [`refresh_neighbors`] for the bucket at `bucket_start`, which a batch pass over `buckets`
/// recalculated through `min_ts`. `upserts` is the batch's sorted back-fills with their floors.
pub(super) fn refresh_after_backfill(
    ctx: &mut CompactionContext,
    buckets: &[(Timestamp, Timestamp)],
    upserts: &[(Sample, Timestamp)],
    bucket_start: Timestamp,
    min_ts: Timestamp,
) -> TsdbResult<()> {
    if !ctx.rule.aggregator.reads_neighbors() {
        return Ok(());
    }
    let bucket_last = ctx.rule.bucket_last(bucket_start);
    // A neighbor this pass recalculates through its own floor reads what a refresh would.
    let refresh_floor =
        |start: Timestamp| match buckets.binary_search_by_key(&start, |(bucket, _)| *bucket) {
            Ok(idx) if buckets[idx].1 >= min_ts => None,
            _ => Some(pass_floor(buckets, min_ts, start)),
        };
    // The bucket's lowest and highest back-filled timestamps. Only a series without retention
    // reads them.
    let written = ctx.parent.retention.is_zero().then(|| {
        let first = upserts.partition_point(|(p, _)| p.timestamp < bucket_start);
        let end = upserts.partition_point(|(p, _)| p.timestamp <= bucket_last);
        (first < end).then(|| (upserts[first].0.timestamp, upserts[end - 1].0.timestamp))
    });
    refresh_neighbors(
        ctx,
        Change::Write,
        bucket_start,
        bucket_last,
        min_ts,
        written.flatten(),
        refresh_floor,
    )
}

/// Rebuilds each closed bucket in `[from, to]` that holds a source sample, through `min_ts`. A
/// `twa` bucket needs the samples on both sides of it, so each one is rebuilt alone.
pub(super) fn rebuild_span(
    ctx: &mut CompactionContext,
    from: Timestamp,
    to: Timestamp,
    min_ts: Timestamp,
) -> TsdbResult<()> {
    let parent = ctx.parent;
    let mut starts: SmallVec<[Timestamp; TEMP_VEC_LEN]> = SmallVec::new();
    for sample in parent.stored_range_iter(from.max(min_ts), to) {
        let start = ctx.rule.calc_bucket_start(sample.timestamp);
        if starts.last() != Some(&start) {
            starts.push(start);
        }
    }
    for start in starts {
        if let Some(value) = ctx.rule.rebuild_bucket(parent, start, min_ts).value() {
            add_dest_bucket(ctx, start, value, BucketWrite::Recalculation)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::series::SeriesLink;
    use std::time::Duration;

    /// A series with RETENTION 30 and a `twa` rule of 10, holding `stored`.
    fn twa_series(stored: &[(Timestamp, f64)]) -> TimeSeries {
        let mut series = TimeSeries::new();
        series.retention = Duration::from_millis(30);
        series.rules.push(CompactionRule {
            dest: SeriesLink::from("dst"),
            aggregator: crate::aggregators::Aggregator::try_from(
                crate::aggregators::AggregationType::Twa,
            )
            .unwrap(),
            bucket_duration: 10,
            align_timestamp: 0,
            bucket_start: None,
            has_samples: false,
            dirty: false,
        });
        for &(ts, value) in stored {
            assert!(series.add(ts, value, None).is_ok(), "fixture add {ts}");
        }
        series
    }

    fn batch(writes: &[(Timestamp, f64)]) -> std::vec::IntoIter<Sample> {
        writes
            .iter()
            .map(|&(t, v)| Sample::new(t, v))
            .collect::<Vec<_>>()
            .into_iter()
    }

    #[test]
    fn a_back_fill_or_a_repeat_needs_write_order_with_or_without_retention() {
        for retention in [Duration::ZERO, Duration::from_millis(30)] {
            let mut series = twa_series(&[(30, 0.0)]);
            series.retention = retention;
            assert!(series.needs_write_order(batch(&[(31, f64::NAN), (0, f64::NAN), (40, 1.0)])));
            // A repeat of a stored timestamp, or of one earlier in the batch, is a back-fill.
            assert!(series.needs_write_order(batch(&[(30, 1.0)])));
            assert!(series.needs_write_order(batch(&[(35, 1.0), (35, 2.0)])));
            // Appends alone merge.
            assert!(!series.needs_write_order(batch(&[(35, 1.0), (40, 2.0)])));
            let mut series = twa_series(&[]);
            series.retention = retention;
            assert!(series.needs_write_order(batch(&[(50, 1.0), (20, 2.0)])));
            assert!(!series.needs_write_order(batch(&[(20, 1.0), (50, 2.0)])));
        }
    }

    #[test]
    fn a_series_without_a_twa_rule_always_merges() {
        let mut series = twa_series(&[(30, 0.0)]);
        series.rules.clear();
        assert!(!series.needs_write_order(batch(&[(0, 1.0), (30, 2.0), (30, 3.0)])));
    }
}
