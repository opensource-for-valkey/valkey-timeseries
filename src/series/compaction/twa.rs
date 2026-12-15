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
    /// Whether a batch writing `samples`, in write order, must be applied item by item. A `twa`
    /// rule refreshes the buckets beside each write, but keeps a bucket that the retention floor
    /// in force at that moment has partly dropped. So when a back-fill's recalculation can read
    /// a sample below the batch's final floor, the destination depends on which items came
    /// before it, which a merge cannot tell. The rule also carries the last real sample, which
    /// can be one retention dropped: a neighbor with only NaN or nothing before it counts too.
    /// `batch` is walked more than once, so it is a cheap iterator to clone, not a copy.
    pub(crate) fn needs_write_order(&self, batch: impl Iterator<Item = Sample> + Clone) -> bool {
        if self.retention.is_zero()
            || !self
                .rules
                .iter()
                .any(|rule| rule.aggregator.reads_neighbors())
        {
            return false;
        }
        let mut high_water = self.last_sample.map(|last| last.timestamp);
        let mut earliest_backfill = None;
        for sample in batch.clone() {
            if high_water.is_some_and(|max| sample.timestamp <= max) {
                earliest_backfill = Some(
                    earliest_backfill
                        .map_or(sample.timestamp, |e: Timestamp| e.min(sample.timestamp)),
                );
            }
            high_water = high_water.max(Some(sample.timestamp));
        }
        let (Some(earliest), Some(last)) = (earliest_backfill, high_water) else {
            return false;
        };
        let final_floor = last.saturating_sub(self.retention.as_millis() as i64);
        // The newest sample before `timestamp`, stored or in the batch; and the newest real one,
        // which is what a `twa` bucket carries in.
        let before = |timestamp: Timestamp| -> Option<Timestamp> {
            let stored = timestamp
                .checked_sub(1)
                .and_then(|end| SeriesSampleIterator::new(self, 0, end, true).next())
                .map(|sample| sample.timestamp);
            batch
                .clone()
                .map(|sample| sample.timestamp)
                .filter(|&t| t < timestamp)
                .max()
                .max(stored)
        };
        // Searched down to the final floor only: below it the answer is "needs write order"
        // either way, and `held_samples` gives that. A timestamp the batch writes twice, or
        // over a stored sample, is a back-fill at or after `earliest`, so none is read here.
        let real_before = |timestamp: Timestamp| -> Option<Timestamp> {
            let stored = timestamp.checked_sub(1).and_then(|end| {
                SeriesSampleIterator::new(self, 0, end, true)
                    .take_while(|s| s.timestamp >= final_floor)
                    .find(|s| !s.value.is_nan())
                    .map(|s| s.timestamp)
            });
            batch
                .clone()
                .filter(|s| s.timestamp < timestamp && !s.value.is_nan())
                .map(|s| s.timestamp)
                .max()
                .max(stored)
        };
        // Every bucket a back-fill touches starts at or after the bucket of the sample before
        // the earliest one, and reads at most the real sample before that bucket. With none
        // known, that bucket's own start counts, and a series that held samples before the
        // batch may carry one retention dropped.
        let held_samples = self.last_sample.is_some();
        self.rules
            .iter()
            .filter(|rule| rule.aggregator.reads_neighbors())
            .any(|rule| {
                let start = rule.calc_bucket_start(earliest);
                let neighbor = before(start).map_or(start, |t| rule.calc_bucket_start(t));
                real_before(neighbor).map_or(held_samples || neighbor < final_floor, |incoming| {
                    incoming < final_floor
                })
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
    fn write_order_not_needed_for_a_shuffled_batch_into_a_new_series() {
        let series = twa_series(&[]);
        // 20 back-fills behind 50; nothing is stored, and bucket 20 is at the floor 20.
        assert!(!series.needs_write_order(batch(&[(50, 1.0), (20, 2.0), (35, 3.0)])));
    }

    #[test]
    fn write_order_needed_when_a_new_series_back_fills_below_the_floor() {
        let series = twa_series(&[]);
        assert!(series.needs_write_order(batch(&[(100, 1.0), (20, 2.0)])));
    }

    #[test]
    fn write_order_needed_when_a_nan_hides_the_dropped_sample_a_neighbor_carries_in() {
        // Bucket 10's newest sample before it is the NaN at 8; the real one, at 2, is below
        // the floor 5 that 35 sets.
        let series = twa_series(&[(2, 1.0), (8, f64::NAN), (12, -19.0), (15, -14.0)]);
        assert!(series.needs_write_order(batch(&[(35, 3.0), (35, -9.0)])));
    }

    #[test]
    fn write_order_needed_when_the_batch_carries_in_a_sample_below_the_floor() {
        // Bucket 20 carries in the batch's 5; 100 sets the floor 70.
        let series = twa_series(&[]);
        assert!(series.needs_write_order(batch(&[(5, 1.0), (20, 2.0), (100, 3.0), (50, 4.0)])));
    }

    #[test]
    fn write_order_not_needed_when_the_batch_carries_in_a_sample_above_the_floor() {
        // Bucket 50 carries in the batch's 45, above the floor 40; the stored 10 is not read.
        let series = twa_series(&[(10, 1.0)]);
        assert!(!series.needs_write_order(batch(&[(45, 2.0), (55, 3.0), (70, 4.0), (60, 5.0)])));
        // A NaN at 45 is not what bucket 50 carries in.
        let series = twa_series(&[(10, 1.0)]);
        assert!(series.needs_write_order(batch(&[
            (45, f64::NAN),
            (55, 3.0),
            (70, 4.0),
            (60, 5.0)
        ])));
    }
}
