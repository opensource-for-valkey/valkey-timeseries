//! Prepare temporal context before calling the pure bucket evaluator.
//! Reads for neighbors are independent of the query cursor, so lookahead never
//! consumes a sample that still belongs to a future bucket.
use crate::aggregators::{
    AggregationType, BucketColumns, BucketInterval, TwaGap, TwaNeighbors, TwaOpening,
    bucket_start_for,
};
use crate::common::{MultiSample, Sample, Timestamp};
use crate::iterators::TimestampFilterIterator;
use crate::series::request_types::{AggregationOptions, RangeOptions};
use crate::series::{SeriesSampleIterator, TimeSeries, TimestampValue};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::iter::Peekable;

/// Sample filters shared by bucket reads and neighboring sample searches.
pub(crate) struct TwaFilters {
    timestamp_filter: Option<Vec<Timestamp>>,
    value_filter: Option<crate::series::ValueFilter>,
}

impl From<&RangeOptions> for TwaFilters {
    fn from(options: &RangeOptions) -> Self {
        Self {
            timestamp_filter: options.timestamp_filter.clone(),
            value_filter: options.value_filter,
        }
    }
}

/// A source is stored samples, a slice, or a derived stream (TS.JOIN's joined rows).
/// All expose the same filtered timeline to range and neighbor reads.
pub(crate) enum TwaSource<'a> {
    Series {
        series: &'a TimeSeries,
        filters: TwaFilters,
        latest: Option<Sample>,
    },
    #[cfg(test)]
    Samples(&'a [Sample]),
    /// Read forward only, and made again for each pass, so it is never held in memory.
    Stream(Box<TwaStream<'a>>),
}

/// Makes the derived stream again, from its start, for each pass.
type StreamMaker<'a> = Box<dyn Fn() -> Box<dyn Iterator<Item = Sample> + 'a> + 'a>;

/// A derived stream, with the facts about its window that one survey pass found.
pub(crate) struct TwaStream<'a> {
    make: StreamMaker<'a>,
    facts: WindowFacts,
    /// Gap neighbors, found by cursors that move forward only.
    cursor: RefCell<Option<NeighborCursor<'a>>>,
}

/// What a query needs to know about its window before its first row.
#[derive(Clone, Copy, Default)]
struct WindowFacts {
    first: Option<Sample>,
    /// `None` with a `first` only after a stream survey that stopped at `first`.
    last: Option<Sample>,
    /// The nearest real sample before the window.
    before: Option<Sample>,
    /// EMPTY's bounds: the nearest real stored sample after the window, and whether the
    /// window holds a real stored one. `LATEST`'s open bucket is a bucket of its own, not
    /// data to fill towards, as for the other aggregators.
    after: Option<Sample>,
    has_real: bool,
}

/// The nearest real samples around a gap interval, for intervals that only move forward.
struct NeighborCursor<'a> {
    behind: Peekable<Box<dyn Iterator<Item = Sample> + 'a>>,
    /// The two newest real samples at or before the last interval's start, oldest first.
    left: [Option<Sample>; 2],
    ahead: Box<dyn Iterator<Item = Sample> + 'a>,
    /// Real samples read ahead, at or after the last interval's end, oldest first.
    right: VecDeque<Sample>,
    at: BucketInterval,
}

impl<'a> NeighborCursor<'a> {
    /// Cursors at the start of the stream.
    fn new(make: &StreamMaker<'a>) -> Self {
        Self {
            behind: make().peekable(),
            left: [None; 2],
            ahead: make(),
            right: VecDeque::new(),
            at: BucketInterval {
                start: Timestamp::MIN,
                end: Timestamp::MIN,
            },
        }
    }

    /// The two real samples on each side of `interval`. `interval` must not move back.
    fn neighbors(&mut self, interval: BucketInterval) -> TwaNeighbors {
        while let Some(sample) = self.behind.next_if(|p| p.timestamp <= interval.start) {
            if !sample.value.is_nan() {
                self.left = [self.left[1], Some(sample)];
            }
        }
        while self
            .right
            .front()
            .is_some_and(|p| p.timestamp < interval.end)
        {
            self.right.pop_front();
        }
        while self.right.len() < 2 {
            let Some(sample) = self.ahead.next() else {
                break;
            };
            if sample.timestamp >= interval.end && !sample.value.is_nan() {
                self.right.push_back(sample);
            }
        }
        self.at = interval;
        TwaNeighbors {
            left: self.left.iter().flatten().copied().collect(),
            right: self.right.iter().take(2).copied().collect(),
        }
    }
}

impl<'a> TwaStream<'a> {
    /// Surveys `make`'s stream over `[start, end]`, where `None` is the stream's own first or
    /// last timestamp (0 for an empty stream), and returns the source and its window.
    ///
    /// Without `tail`, which only an open `end` may omit, the survey stops at the window's
    /// first sample: the reader ends the buckets, and the window ends at `Timestamp::MAX`. No
    /// sample is past an open end, so the last bucket has no closing sample, and its lines end
    /// at its last real sample with either window end. EMPTY and `ALIGN end` need `tail`.
    pub(crate) fn survey(
        make: StreamMaker<'a>,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        tail: bool,
    ) -> (TwaSource<'a>, BucketInterval) {
        debug_assert!(tail || end.is_none(), "a closed end needs the whole survey");
        let (low, high) = (
            start.unwrap_or(Timestamp::MIN),
            end.unwrap_or(Timestamp::MAX),
        );
        let mut facts = WindowFacts::default();
        let (mut stream_first, mut stream_last) = (None, None);
        for sample in make() {
            stream_first = stream_first.or(Some(sample));
            stream_last = Some(sample);
            let real = !sample.value.is_nan();
            if sample.timestamp < low {
                if real {
                    facts.before = Some(sample);
                }
            } else if !tail {
                facts.first = (sample.timestamp <= high).then_some(sample);
                break;
            } else if sample.timestamp <= high {
                facts.first = facts.first.or(Some(sample));
                facts.last = Some(sample);
                facts.has_real |= real;
            } else if real {
                facts.after = Some(sample);
                break;
            }
        }
        let open_end = if tail {
            stream_last.map_or(0, |p| p.timestamp)
        } else {
            Timestamp::MAX
        };
        let window = BucketInterval {
            start: start.unwrap_or(stream_first.map_or(0, |p| p.timestamp)),
            end: end.unwrap_or(open_end),
        };
        let source = TwaSource::Stream(Box::new(Self {
            make,
            facts,
            cursor: RefCell::new(None),
        }));
        (source, window)
    }
}

impl<'a> TwaSource<'a> {
    /// The samples in `interval`, `LATEST`'s open bucket included, oldest or newest first.
    fn read(
        &self,
        interval: BucketInterval,
        reverse: bool,
    ) -> Box<dyn Iterator<Item = Sample> + 'a> {
        self.read_from(interval, reverse, true)
    }

    /// [`Self::read`] without `LATEST`'s still-open compaction bucket.
    fn read_stored(
        &self,
        interval: BucketInterval,
        reverse: bool,
    ) -> Box<dyn Iterator<Item = Sample> + 'a> {
        self.read_from(interval, reverse, false)
    }

    /// [`Self::read`], with `LATEST`'s open bucket only when `with_latest`.
    fn read_from(
        &self,
        interval: BucketInterval,
        reverse: bool,
        with_latest: bool,
    ) -> Box<dyn Iterator<Item = Sample> + 'a> {
        if interval.start > interval.end {
            return Box::new(std::iter::empty());
        }
        match self {
            Self::Stream(stream) => {
                let (start, end) = (interval.start, interval.end);
                let forward = (stream.make)()
                    .skip_while(move |p| p.timestamp < start)
                    .take_while(move |p| p.timestamp <= end);
                if reverse {
                    debug_assert!(false, "a stream is read forward only");
                    let mut samples: Vec<_> = forward.collect();
                    samples.reverse();
                    Box::new(samples.into_iter())
                } else {
                    Box::new(forward)
                }
            }
            #[cfg(test)]
            Self::Samples(samples) => {
                let start = samples.partition_point(|p| p.timestamp < interval.start);
                let end = samples.partition_point(|p| p.timestamp <= interval.end);
                if reverse {
                    Box::new(samples[start..end].iter().rev().copied())
                } else {
                    Box::new(samples[start..end].iter().copied())
                }
            }
            Self::Series {
                series,
                filters,
                latest,
            } => {
                let base: Box<dyn Iterator<Item = Sample> + 'a> =
                    if let Some(timestamps) = &filters.timestamp_filter {
                        Box::new(TimestampFilterIterator::new(
                            series,
                            timestamps,
                            interval.start,
                            interval.end,
                            reverse,
                        ))
                    } else {
                        Box::new(SeriesSampleIterator::new(
                            series,
                            interval.start.max(series.get_min_timestamp()),
                            interval.end,
                            reverse,
                        ))
                    };
                // Both readers stay inside `interval`; only LATEST's sample needs the check.
                let value_filter = filters.value_filter;
                let latest = latest.filter(|p| {
                    with_latest
                        && interval.start <= p.timestamp
                        && p.timestamp <= interval.end
                        && value_filter.is_none_or(|f| f.is_match(p.value))
                        && filters
                            .timestamp_filter
                            .as_ref()
                            .is_none_or(|ts| ts.contains(&p.timestamp))
                });
                let base = match value_filter {
                    Some(f) => Box::new(base.filter(move |p| f.is_match(p.value))),
                    None => base,
                };
                match latest {
                    None => base,
                    Some(latest) if reverse => Box::new(std::iter::once(latest).chain(base)),
                    Some(latest) => Box::new(base.chain(std::iter::once(latest))),
                }
            }
        }
    }

    /// The newest real sample in `interval`.
    fn newest_real(&self, interval: BucketInterval) -> Option<Sample> {
        if let Self::Stream(_) = self {
            return self
                .read(interval, false)
                .filter(|p| !p.value.is_nan())
                .last();
        }
        self.read(interval, true).find(|p| !p.value.is_nan())
    }

    /// `empty`: whether to find EMPTY's facts too.
    fn facts(&self, window: BucketInterval, empty: bool) -> WindowFacts {
        if let Self::Stream(stream) = self {
            return stream.facts;
        }
        let past = BucketInterval {
            start: window.end.saturating_add(1),
            end: Timestamp::MAX,
        };
        let real_past = |p: &Sample| !p.value.is_nan() && p.timestamp > window.end;
        WindowFacts {
            first: self.read(window, false).next(),
            last: self.read(window, true).next(),
            before: window.start.checked_sub(1).and_then(|end| {
                self.newest_real(BucketInterval {
                    start: Timestamp::MIN,
                    end,
                })
            }),
            after: empty
                .then(|| self.read_stored(past, false).find(real_past))
                .flatten(),
            has_real: empty && self.read_stored(window, false).any(|p| !p.value.is_nan()),
        }
    }

    /// The nearest real sample after `window`, `LATEST`'s open bucket included: the last
    /// bucket's closing sample.
    fn right(&self, window: BucketInterval) -> Option<Sample> {
        if window.end == Timestamp::MAX {
            return None;
        }
        if let Self::Stream(stream) = self {
            // A stream has no open bucket, so this is EMPTY's bound, which the survey found.
            return stream.facts.after;
        }
        let past = BucketInterval {
            start: window.end + 1,
            end: Timestamp::MAX,
        };
        self.read(past, false)
            .find(|p| !p.value.is_nan() && p.timestamp > window.end)
    }

    /// The two nearest real samples at or before `interval`'s start, and at or after its end.
    fn neighbors(&self, interval: BucketInterval) -> TwaNeighbors {
        if let Self::Stream(stream) = self {
            let mut cursor = stream.cursor.borrow_mut();
            let moved_back = cursor
                .as_ref()
                .is_some_and(|c| interval.start < c.at.start || interval.end < c.at.end);
            if cursor.is_none() || moved_back {
                *cursor = Some(NeighborCursor::new(&stream.make));
            }
            return cursor.as_mut().unwrap().neighbors(interval);
        }
        let mut left: Vec<_> = self
            .read(
                BucketInterval {
                    start: Timestamp::MIN,
                    end: interval.start,
                },
                true,
            )
            .filter(|p| !p.value.is_nan())
            .take(2)
            .collect();
        left.reverse();
        let right = self
            .read(
                BucketInterval {
                    start: interval.end,
                    end: Timestamp::MAX,
                },
                false,
            )
            .filter(|p| !p.value.is_nan())
            .take(2)
            .collect();
        TwaNeighbors { left, right }
    }
}

/// Query bounds, aggregation options, and row order for a TWA read.
pub(crate) struct TwaQuery {
    pub window: BucketInterval,
    pub aggregation: AggregationOptions,
    pub reverse: bool,
}

impl TwaQuery {
    /// A query over `window`, with rows newest first when `reverse`.
    pub fn new(aggregation: &AggregationOptions, window: BucketInterval, reverse: bool) -> Self {
        Self {
            window,
            aggregation: aggregation.clone(),
            reverse,
        }
    }
}

/// A forward read holds no samples: each column streams. Gap rows are generated lazily, so
/// COUNT bounds output work even when two stored samples are billions of buckets apart.
///
/// A bucket's value does not depend on the direction: a reverse read evaluates each
/// bucket in time order, with the same incoming and closing samples a forward read
/// gives it, and only emits the rows newest first. So it holds one bucket's samples, and
/// those of the earlier bucket from its end down to its newest real sample (all of them
/// when it has only NaNs).
pub(crate) struct TwaQueryIterator<'a> {
    source: TwaSource<'a>,
    query: TwaQuery,
    reader: Peekable<Box<dyn Iterator<Item = Sample> + 'a>>,
    /// The bucket grid's alignment, resolved once.
    alignment: Timestamp,
    /// The nearest real sample after the window, found when a bucket first needs it.
    right: Option<Option<Sample>>,
    bounds: Option<(i128, i128)>,
    next_bucket: Option<i128>,
    /// Forward: the incoming sample of the next bucket. Unused in reverse.
    carry: Option<Sample>,
    /// The nearest real sample before the window, the first bucket's incoming sample.
    before: Option<Sample>,
    /// Reverse: the earliest sample read so far, the closing sample of the next bucket.
    later: Option<Sample>,
    /// Reverse: the newest samples of the next earlier bucket that has any, newest first,
    /// down to its newest real one, which is the incoming sample of the buckets after it.
    /// With no real sample, the whole bucket.
    ahead: Vec<Sample>,
    ahead_key: Option<i128>,
    /// Whether a column needs [`Self::real_before_bucket`]: a counter, or a `last` fill.
    counts: bool,
    /// Forward: the last real sample read before the current bucket.
    counted: Option<Sample>,
    /// Reverse: the nearest real sample before a timestamp, from the last fallback read.
    counted_below: Option<(Timestamp, Option<Sample>)>,
    /// Reverse: the current bucket's samples, in time order.
    points: Vec<Sample>,
    gap_neighbors: Option<TwaNeighbors>,
    last_fill: Option<LastFill>,
}

/// EMPTY's value for a `last` column beside `twa` in a gap or a NaN-only bucket: what a
/// forward read of `last` alone gives it (`LastCarry`). It is found per bucket, so a
/// reverse read gives each bucket the same value.
struct LastFill {
    /// Held through a leading run of gaps: the last reading before its first bucket.
    seed: f64,
    /// The last reading before the window, which a later gap holds when nothing else is.
    lookback: f64,
    /// The bucket of the window's first sample.
    first_bucket: Option<i128>,
    /// The first gap after `first_bucket` while every sample before it is NaN.
    first_gap: Option<i128>,
}

impl LastFill {
    /// Finds the readings the fill holds before and at the window's start.
    fn new(
        source: &TwaSource<'_>,
        query: &TwaQuery,
        bounds: Option<(i128, i128)>,
        first: Option<Sample>,
        before: Option<Sample>,
        floor: impl Fn(Timestamp) -> i128,
    ) -> Self {
        let first_bucket = first.map(|p| floor(p.timestamp));
        let leading_run = bounds.is_some_and(|(low, _)| first_bucket.is_none_or(|f| low < f));
        let start_bucket = floor(query.window.start);
        let seed = match before.filter(|_| leading_run) {
            Some(p) if i128::from(p.timestamp) < start_bucket => Some(p),
            Some(_) if start_bucket > i128::from(Timestamp::MIN) => {
                source.newest_real(BucketInterval {
                    start: Timestamp::MIN,
                    end: (start_bucket - 1) as Timestamp,
                })
            }
            _ => None,
        };
        let width = i128::from(query.aggregation.bucket_duration);
        let first_gap = first.filter(|p| p.value.is_nan()).and_then(|first| {
            let mut bucket = floor(first.timestamp);
            for sample in source.read(query.window, false) {
                let next = floor(sample.timestamp);
                if next > bucket + width {
                    break;
                }
                if !sample.value.is_nan() {
                    return None;
                }
                bucket = next;
            }
            Some(bucket + width)
        });
        Self {
            seed: seed.map_or(f64::NAN, |p| p.value),
            lookback: before.map_or(f64::NAN, |p| p.value),
            first_bucket,
            first_gap,
        }
    }

    /// `real` is the last real sample before `key` in the window.
    fn value(&self, key: i128, gap: bool, real: Option<Sample>) -> f64 {
        if let Some(real) = real {
            return real.value;
        }
        if self.first_bucket.is_none_or(|first| first >= key) || !self.seed.is_nan() {
            return self.seed;
        }
        if gap || self.first_gap.is_some_and(|first_gap| first_gap < key) {
            self.lookback
        } else {
            f64::NAN
        }
    }
}

impl<'a> TwaQueryIterator<'a> {
    /// Finds the window's first and last buckets and the samples just outside it. Rows are
    /// read lazily from there.
    pub fn new(source: TwaSource<'a>, query: TwaQuery) -> Self {
        debug_assert!(
            !query.reverse || !matches!(source, TwaSource::Stream(_)),
            "a stream is read forward only"
        );
        let facts = source.facts(query.window, query.aggregation.report_empty);
        let (first, before) = (facts.first, facts.before);
        let alignment = query
            .aggregation
            .alignment
            .get_aligned_timestamp(query.window.start, query.window.end);
        let floor = |t| floor_bucket(t, alignment, query.aggregation.bucket_duration);
        // A survey that stopped at `first` leaves the reader to end the buckets.
        let mut bounds = first.map(|first| {
            let last = facts.last.map_or(query.window.end, |p| p.timestamp);
            (floor(first.timestamp), floor(last))
        });
        if query.aggregation.report_empty {
            let (after, has_real) = (facts.after, facts.has_real);
            if let Some((ref mut low, ref mut high)) = bounds {
                if before.is_some() && after.is_some() || has_real {
                    if before.is_some() {
                        *low = floor(query.window.start);
                    }
                    if after.is_some() {
                        *high = floor(query.window.end);
                    }
                }
            } else if before.is_some() && after.is_some() {
                bounds = Some((floor(query.window.start), floor(query.window.end)));
            }
        }
        if query.window.start > query.window.end {
            bounds = None;
        }
        let reader = source.read(query.window, query.reverse).peekable();
        let next_bucket = bounds.map(|(low, high)| if query.reverse { high } else { low });
        let last_fill = (query.aggregation.report_empty
            && query
                .aggregation
                .aggregations
                .iter()
                .any(|config| config.aggregation_type() == AggregationType::Last))
        .then(|| LastFill::new(&source, &query, bounds, first, before, floor));
        let counts = last_fill.is_some()
            || query
                .aggregation
                .aggregations
                .iter()
                .any(|config| config.aggregation.carries_baseline());
        Self {
            source,
            query,
            reader,
            alignment,
            right: None,
            bounds,
            next_bucket,
            carry: before,
            before,
            later: None,
            ahead: Vec::new(),
            ahead_key: None,
            counts,
            counted: None,
            counted_below: None,
            points: Vec::new(),
            gap_neighbors: None,
            last_fill,
        }
    }

    /// The start of the bucket that holds `timestamp`.
    fn floor(&self, timestamp: Timestamp) -> i128 {
        floor_bucket(
            timestamp,
            self.alignment,
            self.query.aggregation.bucket_duration,
        )
    }

    /// The part of `bucket` inside the query window.
    fn interval(&self, bucket: i128) -> BucketInterval {
        BucketInterval {
            start: i128::from(self.query.window.start).max(bucket) as Timestamp,
            end: i128::from(self.query.window.end)
                .min(bucket + i128::from(self.query.aggregation.bucket_duration))
                as Timestamp,
        }
    }

    /// Reverse: read the next earlier bucket that has samples into `ahead`, down to its
    /// newest real sample.
    fn read_ahead(&mut self) {
        self.ahead.clear();
        let next = self.reader.peek().copied();
        self.ahead_key = next.map(|p| self.floor(p.timestamp));
        let Some(start) = self.ahead_key else {
            return;
        };
        // Read newest first, so the bucket's samples are the ones at or after its start.
        while let Some(sample) = self.reader.next_if(|p| i128::from(p.timestamp) >= start) {
            self.ahead.push(sample);
            if !sample.value.is_nan() {
                break;
            }
        }
    }

    /// The window's last real sample before the current bucket. A counter column carries it in
    /// as its baseline, and a `last` column's EMPTY fill holds it; `None` when neither column
    /// is present. Forward it is tracked while reading; in reverse the earlier bucket read
    /// ahead holds it, and only a NaN-only earlier bucket needs a read past it. That read's
    /// answer stays the nearest real sample until the walk passes it, so it is kept.
    fn real_before_bucket(&mut self) -> Option<Sample> {
        if !self.counts {
            return None;
        }
        if !self.query.reverse {
            return self.counted;
        }
        let earliest = *self.ahead.last()?;
        if let Some(&real) = self.ahead.last().filter(|p| !p.value.is_nan()) {
            return Some(real);
        }
        if let Some((below, found)) = self.counted_below
            && earliest.timestamp <= below
            && found.is_none_or(|p| p.timestamp < earliest.timestamp)
        {
            return found;
        }
        let found = self.source.newest_real(BucketInterval {
            start: self.query.window.start,
            end: earliest.timestamp - 1,
        });
        self.counted_below = Some((earliest.timestamp, found));
        found
    }

    /// A bucket with no real sample, with its neighbors. The last neighbors are kept while they
    /// still bracket the gap, so a run of gaps reads them once.
    fn gap(&mut self, interval: BucketInterval) -> TwaGap {
        let reusable = self.gap_neighbors.as_ref().is_some_and(|neighbors| {
            neighbors
                .left
                .last()
                .is_none_or(|p| p.timestamp <= interval.start)
                && neighbors
                    .right
                    .first()
                    .is_none_or(|p| p.timestamp >= interval.end)
        });
        if !reusable {
            self.gap_neighbors = Some(self.source.neighbors(interval));
        }
        TwaGap {
            interval,
            neighbors: self.gap_neighbors.clone().unwrap(),
        }
    }
}

/// One bucket's columns once all its samples are read, with the sample that closes it and the
/// baseline the bucket carries in.
struct ReadBucket {
    columns: BucketColumns,
    closing: Option<Sample>,
    baseline: Option<Sample>,
}

impl TwaQueryIterator<'_> {
    /// Forward: feeds the bucket at `key` its samples as they are read.
    fn read_forward(&mut self, key: i128, interval: BucketInterval) -> ReadBucket {
        let duration = self.query.aggregation.bucket_duration;
        let baseline = self.real_before_bucket();
        let mut columns = BucketColumns::begin(
            &self.query.aggregation.aggregations,
            duration,
            TwaOpening {
                interval,
                incoming: self.carry,
            },
            baseline,
        );
        // Sorted, so the bucket's samples are the ones before the next bucket starts.
        let next_start = key + i128::from(duration);
        while let Some(sample) = self
            .reader
            .next_if(|p| i128::from(p.timestamp) < next_start)
        {
            columns.push(sample);
        }
        self.carry = columns.carry(self.carry);
        if self.counts
            && let Some(last) = columns.last_real()
        {
            self.counted = Some(last);
        }
        ReadBucket {
            columns,
            closing: self.reader.peek().copied(),
            baseline,
        }
    }

    /// Reverse: reads the bucket at `key` whole, newest first, then feeds it in time order with
    /// the incoming sample a forward read would carry in.
    fn read_reverse(&mut self, key: i128, interval: BucketInterval) -> ReadBucket {
        self.points.clear();
        if self.ahead_key.is_none() {
            self.read_ahead();
        }
        if self.ahead_key == Some(key) {
            // Moved, not swapped: `ahead` holds a few samples, and keeping a whole
            // bucket's capacity there would hold two buckets.
            self.points.append(&mut self.ahead);
            // A NaN-only bucket is read ahead whole; do not keep its capacity either.
            self.ahead.shrink_to(16);
            while let Some(sample) = self.reader.next_if(|p| i128::from(p.timestamp) >= key) {
                self.points.push(sample);
            }
            self.points.reverse();
            self.read_ahead();
        }
        // What a forward read carries in: the earlier bucket's last real sample,
        // else its last NaN, else the real sample before the window. `ahead` is read newest
        // first and stops at a real sample, so only its last entry can be real.
        let incoming = self
            .ahead
            .last()
            .filter(|p| !p.value.is_nan())
            .or(self.ahead.first())
            .copied()
            .or(self.before);
        let baseline = self.real_before_bucket();
        let mut columns = BucketColumns::begin(
            &self.query.aggregation.aggregations,
            self.query.aggregation.bucket_duration,
            TwaOpening { interval, incoming },
            baseline,
        );
        for &sample in &self.points {
            columns.push(sample);
        }
        let closing = self.later;
        self.later = self.points.first().copied().or(self.later);
        ReadBucket {
            columns,
            closing,
            baseline,
        }
    }

    /// The bucket after `key` in row order, if the query has one.
    fn following(&mut self, key: i128) -> Option<i128> {
        let width = i128::from(self.query.aggregation.bucket_duration);
        let next = if self.query.aggregation.report_empty {
            Some(if self.query.reverse {
                key - width
            } else {
                key + width
            })
        } else if self.query.reverse {
            self.ahead_key
        } else {
            self.reader.peek().copied().map(|p| self.floor(p.timestamp))
        };
        next.filter(|next| {
            self.bounds
                .is_some_and(|(low, high)| low <= *next && *next <= high)
        })
    }
}

impl Iterator for TwaQueryIterator<'_> {
    type Item = MultiSample;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let key = self.next_bucket?;
            let interval = self.interval(key);
            let ReadBucket {
                columns,
                closing,
                baseline,
            } = if self.query.reverse {
                self.read_reverse(key, interval)
            } else {
                self.read_forward(key, interval)
            };
            self.next_bucket = self.following(key);
            // A row nothing accepted is omitted without EMPTY: skip its gap neighbors.
            if !(columns.accepted() || self.query.aggregation.report_empty) {
                continue;
            }
            let closing = closing.or_else(|| {
                *self
                    .right
                    .get_or_insert_with(|| self.source.right(self.query.window))
            });
            let gap = if columns.last_real().is_some() {
                self.gap_neighbors = None;
                None
            } else {
                Some(self.gap(self.interval(key.max(0))))
            };
            let in_gap = !columns.has_samples();
            let mut values = columns.finish(closing, gap.as_ref());
            if let Some(fill) = &self.last_fill {
                for (config, value) in self
                    .query
                    .aggregation
                    .aggregations
                    .iter()
                    .zip(values.iter_mut())
                {
                    if config.aggregation_type() == AggregationType::Last && value.is_nan() {
                        *value = fill.value(key, in_gap, baseline);
                    }
                }
            }
            let timestamp = self.query.aggregation.timestamp_output.calculate(
                key.max(0) as Timestamp,
                self.query.aggregation.bucket_duration,
            );
            return Some(MultiSample::new(timestamp, values));
        }
    }
}

/// The bucket grid of [`bucket_start_for`], widened so bucket arithmetic cannot overflow.
fn floor_bucket(timestamp: Timestamp, alignment: Timestamp, width: u64) -> i128 {
    i128::from(bucket_start_for(timestamp, alignment, width))
}

/// A `twa` read of `series` over `options`, with `latest` as `LATEST`'s open bucket.
pub(crate) fn create_twa_series_iterator<'a>(
    series: &'a TimeSeries,
    options: &RangeOptions,
    latest: Option<Sample>,
    reverse: bool,
) -> TwaQueryIterator<'a> {
    let (start, mut end) = options.date_range.get_series_range(series, None, true);
    if matches!(options.date_range.end, TimestampValue::Latest)
        && let Some(latest) = latest
    {
        end = end.max(latest.timestamp);
    }
    let aggregation = options
        .aggregation
        .as_ref()
        .expect("TWA needs aggregation options");
    let query = TwaQuery::new(aggregation, BucketInterval { start, end }, reverse);
    TwaQueryIterator::new(
        TwaSource::Series {
            series,
            filters: options.into(),
            latest,
        },
        query,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregators::{BucketAlignment, BucketTimestamp};
    use smallvec::smallvec;

    fn query(reverse: bool, empty: bool) -> TwaQuery {
        TwaQuery {
            window: BucketInterval { start: 0, end: 30 },
            aggregation: AggregationOptions {
                aggregations: smallvec![AggregationType::Twa.into()],
                bucket_duration: 10,
                alignment: BucketAlignment::Default,
                timestamp_output: BucketTimestamp::Start,
                report_empty: empty,
            },
            reverse,
        }
    }

    #[test]
    fn nan_only_bucket_changes_carry_even_when_its_row_is_omitted() {
        let samples = [
            Sample::new(0, 0.0),
            Sample::new(9, 9.0),
            Sample::new(15, f64::NAN),
            Sample::new(21, 21.0),
            Sample::new(29, 29.0),
        ];
        let rows: Vec<_> =
            TwaQueryIterator::new(TwaSource::Samples(&samples), query(false, false)).collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].values[0], 4.5);
        assert_eq!(rows[1].values[0], 25.0);
    }

    #[test]
    fn reverse_rows_are_forward_rows_newest_first() {
        // Forward, the NaN at 4 stops the line 3 -> 5 for bucket [2, 4); a backward walk
        // that carried 5 into that bucket would report 0.25 instead of 0.
        let mut samples: Vec<_> = (0..9).map(|t| Sample::new(t, f64::NAN)).collect();
        samples[3].value = 0.0;
        samples[5].value = 1.0;
        let mut config = query(false, false);
        config.window = BucketInterval { start: 0, end: 8 };
        config.aggregation.bucket_duration = 2;
        let forward: Vec<_> = TwaQueryIterator::new(TwaSource::Samples(&samples), config).collect();
        let mut config = query(true, false);
        config.window = BucketInterval { start: 0, end: 8 };
        config.aggregation.bucket_duration = 2;
        let backward: Vec<_> =
            TwaQueryIterator::new(TwaSource::Samples(&samples), config).collect();
        let rows = |rows: &[MultiSample]| -> Vec<(i64, u64)> {
            rows.iter()
                .map(|r| (r.timestamp, r.values[0].to_bits()))
                .collect()
        };
        let mut reversed = rows(&forward);
        reversed.reverse();
        assert_eq!(
            rows(&forward),
            vec![(2, 0f64.to_bits()), (4, 0.75f64.to_bits())]
        );
        assert_eq!(rows(&backward), reversed);
    }

    #[test]
    fn count_can_stop_a_billion_bucket_empty_run() {
        let samples = [Sample::new(0, 1.0), Sample::new(10_000_000_000, 3.0)];
        let mut config = query(false, true);
        config.window.end = 10_000_000_000;
        config.aggregation.bucket_duration = 1;
        let rows: Vec<_> = TwaQueryIterator::new(TwaSource::Samples(&samples), config)
            .take(2)
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].timestamp, 1);
        assert!(rows[1].values[0] > 1.0);
    }

    mod stream_properties {
        use super::*;
        use proptest::prelude::*;
        use smallvec::SmallVec;

        const OTHERS: [AggregationType; 8] = [
            AggregationType::Last,
            AggregationType::First,
            AggregationType::Avg,
            AggregationType::Count,
            AggregationType::Max,
            AggregationType::Increase,
            AggregationType::Rate,
            AggregationType::StdS,
        ];

        fn samples() -> impl Strategy<Value = Vec<Sample>> {
            prop::collection::btree_map(
                0i64..300,
                prop_oneof![1 => Just(f64::NAN), 2 => (-50i32..50).prop_map(f64::from)],
                0..40,
            )
            .prop_map(|m| m.into_iter().map(|(t, v)| Sample::new(t, v)).collect())
        }

        fn aggregation() -> impl Strategy<Value = AggregationOptions> {
            (
                prop::sample::subsequence(OTHERS.to_vec(), 0..3),
                any::<bool>(),
                1u64..60,
                prop_oneof![
                    Just(BucketAlignment::Default),
                    Just(BucketAlignment::Start),
                    Just(BucketAlignment::End),
                    (0i64..20).prop_map(BucketAlignment::Timestamp),
                ],
                any::<bool>(),
            )
                .prop_map(|(others, twa_last, width, alignment, empty)| {
                    let mut aggregations: SmallVec<[_; 6]> = smallvec![AggregationType::Twa.into()];
                    for other in others {
                        aggregations.push(other.into());
                    }
                    if twa_last {
                        aggregations.rotate_left(1);
                    }
                    AggregationOptions {
                        aggregations: aggregations.into_iter().collect(),
                        bucket_duration: width,
                        alignment,
                        timestamp_output: BucketTimestamp::Start,
                        report_empty: empty,
                    }
                })
        }

        fn rows(iter: TwaQueryIterator<'_>) -> Vec<(i64, Vec<u64>)> {
            iter.take(400)
                .map(|row| {
                    let bits = row
                        .values
                        .iter()
                        .map(|v| {
                            if v.is_nan() {
                                f64::NAN.to_bits()
                            } else {
                                v.to_bits()
                            }
                        })
                        .collect();
                    (row.timestamp, bits)
                })
                .collect()
        }

        fn stream(samples: &[Sample]) -> StreamMaker<'_> {
            Box::new(move || Box::new(samples.iter().copied()))
        }

        /// Without EMPTY, COUNT ends the read: the survey stops at the window's first sample.
        #[test]
        fn count_stops_reading_a_stream() {
            let samples: Vec<_> = (0..100_000).map(|t| Sample::new(t, t as f64)).collect();
            let samples = &samples;
            let reads = std::rc::Rc::new(std::cell::Cell::new(0usize));
            let counter = reads.clone();
            let make: StreamMaker<'_> = Box::new(move || {
                let counter = counter.clone();
                Box::new(
                    samples
                        .iter()
                        .copied()
                        .inspect(move |_| counter.set(counter.get() + 1)),
                )
            });
            let aggregation = AggregationOptions {
                aggregations: smallvec![AggregationType::Twa.into()],
                bucket_duration: 10,
                ..Default::default()
            };
            let (source, window) = TwaStream::survey(make, None, None, false);
            let got: Vec<_> =
                TwaQueryIterator::new(source, TwaQuery::new(&aggregation, window, false))
                    .take(5)
                    .map(|row| (row.timestamp, row.values[0]))
                    .collect();
            let want: Vec<_> = (0..5).map(|k| (k * 10, k as f64 * 10.0 + 5.0)).collect();
            assert_eq!(got, want);
            assert!(reads.get() < 100, "read {} samples", reads.get());
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(5_000))]

            /// A stream read forward only, in passes, gives the rows a slice of the same
            /// samples gives.
            #[test]
            fn a_stream_gives_the_rows_of_a_slice(
                samples in samples(),
                start in 0i64..320,
                len in 0i64..320,
                aggregation in aggregation(),
            ) {
                let window = BucketInterval { start, end: start + len };
                let query = |aggregation: &AggregationOptions| TwaQuery::new(aggregation, window, false);
                let expected = rows(TwaQueryIterator::new(TwaSource::Samples(&samples), query(&aggregation)));
                let (source, got_window) = TwaStream::survey(stream(&samples), Some(start), Some(start + len), true);
                prop_assert_eq!(got_window, window);
                prop_assert_eq!(rows(TwaQueryIterator::new(source, query(&aggregation))), expected);
            }

            /// `-` and `+` are the stream's own first and last timestamps.
            #[test]
            fn an_open_bound_is_the_streams_own_edge(
                samples in samples(),
                start in prop::option::of(0i64..320),
                end in prop::option::of(0i64..320),
                aggregation in aggregation(),
                lazy in any::<bool>(),
            ) {
                let window = BucketInterval {
                    start: start.unwrap_or(samples.first().map_or(0, |p| p.timestamp)),
                    end: end.unwrap_or(samples.last().map_or(0, |p| p.timestamp)),
                };
                let query = TwaQuery::new(&aggregation, window, false);
                let expected = rows(TwaQueryIterator::new(TwaSource::Samples(&samples), query));
                let tail = !lazy
                    || end.is_some()
                    || aggregation.report_empty
                    || end.is_none() && aggregation.alignment == BucketAlignment::End;
                let (source, got_window) = TwaStream::survey(stream(&samples), start, end, tail);
                if tail || end.is_some() {
                    prop_assert_eq!(got_window, window);
                } else {
                    prop_assert_eq!(got_window, BucketInterval { end: Timestamp::MAX, ..window });
                }
                let query = TwaQuery::new(&aggregation, got_window, false);
                prop_assert_eq!(rows(TwaQueryIterator::new(source, query)), expected);
            }
        }
    }
}
