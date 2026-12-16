//! Prepare temporal context before calling the pure bucket evaluator.
//! Reads for neighbors are independent of the query cursor, so lookahead never
//! consumes a sample that still belongs to a future bucket.
use crate::aggregators::{
    AggregationType, BucketAlignment, BucketColumns, BucketInterval, TwaGap, TwaNeighbors,
    TwaOpening, bucket_start_for,
};
use crate::common::{MultiSample, Sample, Timestamp};
use crate::iterators::TimestampFilterIterator;
use crate::series::request_types::{AggregationOptions, RangeOptions};
use crate::series::{SeriesSampleIterator, TimeSeries, TimestampValue};
use std::cell::OnceCell;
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
    Stream(Box<crate::join::TwaStream<'a>>),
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
        #[cfg(test)]
        tests::count_open(interval, reverse);
        match self {
            Self::Stream(stream) => stream.read(interval, reverse),
            #[cfg(test)]
            Self::Samples(samples) => {
                let start = samples.partition_point(|p| p.timestamp < interval.start);
                let end = samples.partition_point(|p| p.timestamp <= interval.end);
                let slice = &samples[start..end];
                if reverse {
                    Box::new(slice.iter().rev().copied().inspect(tests::count_read))
                } else {
                    Box::new(slice.iter().copied().inspect(tests::count_read))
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
                #[cfg(test)]
                let base: Box<dyn Iterator<Item = Sample> + 'a> =
                    Box::new(base.inspect(tests::count_read));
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
        if let Self::Stream(stream) = self {
            return stream.newest_real(interval);
        }
        self.read(interval, true).find(|p| !p.value.is_nan())
    }

    /// Whether `window` holds a real stored sample. It can read the whole window, so EMPTY asks
    /// only when the answer decides its bounds. It reads in row order (newest first when
    /// `reverse`): the real sample it stops at is the one the first row's bucket reads anyway.
    fn has_real(&self, window: BucketInterval, reverse: bool) -> bool {
        self.read_stored(window, reverse).any(|p| !p.value.is_nan())
    }

    /// Whether `sample`, read from the source, is real and stored: not `LATEST`'s open bucket.
    fn is_stored_real(&self, sample: Sample) -> bool {
        let latest = match self {
            Self::Series { latest, .. } => *latest,
            _ => None,
        };
        !sample.value.is_nan() && latest.is_none_or(|p| p.timestamp != sample.timestamp)
    }

    /// The window's newest sample.
    fn newest(&self, window: BucketInterval) -> Option<Sample> {
        if let Self::Stream(stream) = self {
            debug_assert_eq!(window, stream.window());
            return stream.newest();
        }
        self.read(window, true).next()
    }

    /// The nearest real sample after `window`, `LATEST`'s open bucket included only when
    /// `with_latest`: the last bucket's closing sample.
    fn right(&self, window: BucketInterval, with_latest: bool) -> Option<Sample> {
        if window.end == Timestamp::MAX {
            return None;
        }
        if let Self::Stream(stream) = self {
            debug_assert_eq!(window, stream.window());
            return stream.after();
        }
        let past = BucketInterval {
            start: window.end + 1,
            end: Timestamp::MAX,
        };
        self.read_from(past, false, with_latest)
            .find(|p| !p.value.is_nan() && p.timestamp > window.end)
    }

    /// The two nearest real samples at or before `interval`'s start, and at or after its end.
    fn neighbors(&self, interval: BucketInterval) -> TwaNeighbors {
        if let Self::Stream(stream) = self {
            return stream.neighbors(interval);
        }
        let mut left: Vec<_> = self
            .read_stored(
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
            .read_stored(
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

/// The window's edges, each read on first use, so a read that COUNT stops reads only the edges
/// its first rows need.
struct Edges {
    window: BucketInterval,
    reverse: bool,
    empty: bool,
    alignment: Timestamp,
    width: u64,
    first: OnceCell<Option<Sample>>,
    last: OnceCell<Option<Sample>>,
    /// The nearest real sample before the window.
    before: OnceCell<Option<Sample>>,
    /// EMPTY's bound: the nearest real stored sample after the window. `LATEST`'s open
    /// bucket is a bucket of its own, not data to fill towards, as for the other aggregators.
    after: OnceCell<Option<Sample>>,
    has_real: OnceCell<bool>,
    /// The first and last buckets with a row; `None` when the query has no rows.
    low: OnceCell<Option<i128>>,
    high: OnceCell<Option<i128>>,
}

impl Edges {
    fn new(query: &TwaQuery, alignment: Timestamp) -> Self {
        Self {
            window: query.window,
            reverse: query.reverse,
            empty: query.aggregation.report_empty,
            alignment,
            width: query.aggregation.bucket_duration,
            first: OnceCell::new(),
            last: OnceCell::new(),
            before: OnceCell::new(),
            after: OnceCell::new(),
            has_real: OnceCell::new(),
            low: OnceCell::new(),
            high: OnceCell::new(),
        }
    }

    fn floor(&self, timestamp: Timestamp) -> i128 {
        floor_bucket(timestamp, self.alignment, self.width)
    }

    fn first(&self, source: &TwaSource<'_>) -> Option<Sample> {
        *self.first.get_or_init(|| match source {
            TwaSource::Stream(stream) => stream.head().1,
            _ => source.read(self.window, false).next(),
        })
    }

    fn last(&self, source: &TwaSource<'_>) -> Option<Sample> {
        *self.last.get_or_init(|| source.newest(self.window))
    }

    fn before(&self, source: &TwaSource<'_>) -> Option<Sample> {
        *self.before.get_or_init(|| {
            if let TwaSource::Stream(stream) = source {
                return stream.head().0;
            }
            self.window.start.checked_sub(1).and_then(|end| {
                source.newest_real(BucketInterval {
                    start: Timestamp::MIN,
                    end,
                })
            })
        })
    }

    fn after(&self, source: &TwaSource<'_>) -> Option<Sample> {
        *self.after.get_or_init(|| {
            self.empty
                .then(|| source.right(self.window, false))
                .flatten()
        })
    }

    fn has_real(&self, source: &TwaSource<'_>) -> bool {
        *self
            .has_real
            .get_or_init(|| source.has_real(self.window, self.reverse))
    }

    fn low(&self, source: &TwaSource<'_>) -> Option<i128> {
        *self.low.get_or_init(|| self.bound(source, false))
    }

    fn high(&self, source: &TwaSource<'_>) -> Option<i128> {
        *self.high.get_or_init(|| self.bound(source, true))
    }

    /// The last bucket with a row when `high`, else the first. Without EMPTY, that is the
    /// bucket of the window's last or first sample. With EMPTY, the rows reach the window's
    /// edge when a real sample lies past it, and either the window holds one or one lies past
    /// the other edge too.
    fn bound(&self, source: &TwaSource<'_>, high: bool) -> Option<i128> {
        if self.window.start > self.window.end {
            return None;
        }
        let edge = self.floor(if high {
            self.window.end
        } else {
            self.window.start
        });
        let sample = if high {
            self.last(source)
        } else {
            self.first(source)
        };
        let Some(sample) = sample else {
            let bracketed =
                self.empty && self.before(source).is_some() && self.after(source).is_some();
            return bracketed.then_some(edge);
        };
        let own = self.floor(sample.timestamp);
        let past = |high: bool| {
            if high {
                self.after(source)
            } else {
                self.before(source)
            }
        };
        // The edge sample, when real and stored, settles it. Else a stored series seeks to the
        // far exterior sample, and a stream, which reads to it from its start, scans the window.
        let held = || {
            source.is_stored_real(sample)
                || match source {
                    TwaSource::Stream(_) => self.has_real(source) || past(!high).is_some(),
                    _ => past(!high).is_some() || self.has_real(source),
                }
        };
        let reaches = self.empty && own != edge && past(high).is_some() && held();
        Some(if reaches { edge } else { own })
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
    edges: Edges,
    next_bucket: Option<i128>,
    /// Forward: the incoming sample of the next bucket. Unused in reverse.
    carry: Option<Sample>,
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
    /// Present with a `last` column under EMPTY; built by the first value that needs it.
    last_fill: Option<OnceCell<LastFill>>,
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
    /// The window's first sample, when it is NaN: where [`Self::first_gap`] starts.
    first_nan: Option<Sample>,
    /// The first gap after `first_bucket` while every sample before it is NaN. It can read the
    /// window's whole leading NaN run, so it is read once, by the first value that needs it.
    first_gap: OnceCell<Option<i128>>,
}

impl LastFill {
    /// Finds the readings the fill holds before and at the window's start.
    fn new(source: &TwaSource<'_>, query: &TwaQuery, edges: &Edges) -> Self {
        let floor = |t| edges.floor(t);
        let (first, before) = (edges.first(source), edges.before(source));
        let first_bucket = first.map(|p| floor(p.timestamp));
        let leading_run = edges
            .low(source)
            .is_some_and(|low| first_bucket.is_none_or(|f| low < f));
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
        Self {
            seed: seed.map_or(f64::NAN, |p| p.value),
            lookback: before.map_or(f64::NAN, |p| p.value),
            first_bucket,
            first_nan: first.filter(|p| p.value.is_nan()),
            first_gap: OnceCell::new(),
        }
    }

    /// The first gap after `first_bucket` while every sample before it is NaN, read on first use.
    fn first_gap(
        &self,
        source: &TwaSource<'_>,
        query: &TwaQuery,
        floor: impl Fn(Timestamp) -> i128,
    ) -> Option<i128> {
        let width = i128::from(query.aggregation.bucket_duration);
        *self.first_gap.get_or_init(|| {
            let first = self.first_nan?;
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
        })
    }

    /// The value with no real sample before `key` in the window. `first_gap` gives
    /// [`Self::first_gap`].
    fn value(&self, key: i128, gap: bool, first_gap: impl FnOnce() -> Option<i128>) -> f64 {
        if self.first_bucket.is_none_or(|first| first >= key) || !self.seed.is_nan() {
            return self.seed;
        }
        if gap || first_gap().is_some_and(|first_gap| first_gap < key) {
            self.lookback
        } else {
            f64::NAN
        }
    }
}

impl<'a> TwaQueryIterator<'a> {
    /// Resolves the bucket grid and the first bucket. The other edges are read on first use, and
    /// rows lazily.
    pub fn new(source: TwaSource<'a>, query: TwaQuery) -> Self {
        debug_assert!(
            !query.reverse || !matches!(source, TwaSource::Stream(_)),
            "a stream is read forward only"
        );
        let alignment = query
            .aggregation
            .alignment
            .get_aligned_timestamp(query.window.start, query.window.end);
        let edges = Edges::new(&query, alignment);
        let next_bucket = if query.reverse {
            edges.high(&source)
        } else {
            edges.low(&source)
        };
        // Forward, the first bucket carries in the sample before the window.
        let carry = if query.reverse {
            None
        } else {
            edges.before(&source)
        };
        let reader = source.read(query.window, query.reverse).peekable();
        let last_fill = (query.aggregation.report_empty
            && query
                .aggregation
                .aggregations
                .iter()
                .any(|config| config.aggregation_type() == AggregationType::Last))
        .then(OnceCell::new);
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
            edges,
            next_bucket,
            carry,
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
            .or_else(|| self.edges.before(&self.source));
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
        // While a sample lies past `next` in row order, `next` is inside the bounds.
        let more = if self.query.reverse {
            self.ahead_key.is_some()
        } else {
            self.reader.peek().is_some()
        };
        next.filter(|&next| {
            more || if self.query.reverse {
                self.edges.low(&self.source).is_some_and(|low| low <= next)
            } else {
                self.edges
                    .high(&self.source)
                    .is_some_and(|high| next <= high)
            }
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
                    .get_or_insert_with(|| self.source.right(self.query.window, true))
            });
            let gap = if columns.last_real().is_some() {
                self.gap_neighbors = None;
                None
            } else {
                // As the reference reads it, a gap bucket that starts below 0 spans [0, width):
                // pinned by tests/compat/test_compat_twa_nan.py's three-bucket matrix.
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
                        if let Some(real) = baseline {
                            *value = real.value;
                            continue;
                        }
                        let fill = fill
                            .get_or_init(|| LastFill::new(&self.source, &self.query, &self.edges));
                        *value = fill.value(key, in_gap, || {
                            fill.first_gap(&self.source, &self.query, |t| {
                                floor_bucket(
                                    t,
                                    self.alignment,
                                    self.query.aggregation.bucket_duration,
                                )
                            })
                        });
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
    // A twa line needs its samples in time order. An open bucket before the stored tail (a
    // direct write into the destination) is not, so it is read as the stored data.
    let latest = latest.filter(|p| {
        series
            .last_sample
            .is_none_or(|last| p.timestamp >= last.timestamp)
    });
    let (start, mut end) = options.date_range.get_series_range(series, None, true);
    if matches!(options.date_range.end, TimestampValue::Latest)
        && let Some(latest) = latest
    {
        end = end.max(latest.timestamp);
    }
    let mut aggregation = options
        .aggregation
        .clone()
        .expect("TWA needs aggregation options");
    // The grid is anchored on the requested bounds, as the other aggregators' is, not on the
    // window that retention clips.
    let (requested_start, requested_end) = options.get_timestamp_range();
    aggregation.alignment = BucketAlignment::Timestamp(
        aggregation
            .alignment
            .get_aligned_timestamp(requested_start, requested_end),
    );
    let query = TwaQuery::new(&aggregation, BucketInterval { start, end }, reverse);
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
    use crate::aggregators::BucketTimestamp;
    use proptest::prelude::*;
    use smallvec::smallvec;
    use std::cell::Cell;

    thread_local! {
        /// Samples read on this thread from a `TwaSource::Samples`, or from a stored series
        /// before its value filter.
        static READS: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn count_read(_: &Sample) {
        READS.with(|reads| reads.set(reads.get() + 1));
    }

    thread_local! {
        /// Readers opened on this thread, by interval and direction. A reverse series reader
        /// copies a chunk on open, before it yields a sample.
        static OPENS: std::cell::RefCell<Vec<(BucketInterval, bool)>> = const {
            std::cell::RefCell::new(Vec::new())
        };
    }

    pub(super) fn count_open(interval: BucketInterval, reverse: bool) {
        OPENS.with(|opens| opens.borrow_mut().push((interval, reverse)));
    }

    /// Samples in `slice` from `from` outward (backward when `back`) up to and including the
    /// `reals`-th real sample, or to the slice's edge.
    fn run(samples: &[Sample], from: i64, back: bool, reals: usize) -> usize {
        let mut seen = 0;
        let mut found = 0;
        let mut step = |p: &Sample| {
            seen += 1;
            if !p.value.is_nan() {
                found += 1;
            }
            found < reals
        };
        if back {
            for p in samples.iter().rev().filter(|p| p.timestamp <= from) {
                if !step(p) {
                    break;
                }
            }
        } else {
            for p in samples.iter().filter(|p| p.timestamp >= from) {
                if !step(p) {
                    break;
                }
            }
        }
        seen
    }

    /// Runs of real values and of NaNs, some long, at increasing timestamps.
    fn runs() -> impl Strategy<Value = Vec<Sample>> {
        prop::collection::vec((1usize..80, any::<bool>(), 1i64..4), 1..12).prop_map(|runs| {
            let mut t = 0;
            let mut samples = vec![];
            for (len, nan, step) in runs {
                for i in 0..len {
                    t += step;
                    let value = if nan {
                        f64::NAN
                    } else {
                        (t % 17) as f64 + i as f64
                    };
                    samples.push(Sample::new(t, value));
                }
            }
            samples
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(4000))]

        /// When COUNT stops a read, the reader has read only the samples of the rows it gave,
        /// the neighbor runs those rows and the window need (up to the second real sample on
        /// each side of the rows, the first on each side of the window), and a few more: never
        /// a whole window that the rows do not cover.
        #[test]
        fn count_bounds_the_samples_read(
            samples in runs(),
            (start, len) in (-20i64..400, 0i64..600),
            width in 1u64..40,
            empty in any::<bool>(),
            reverse in any::<bool>(),
            count in 1usize..4,
            columns in prop::sample::select(vec![
                vec![AggregationType::Twa],
                vec![AggregationType::Twa, AggregationType::Last],
                vec![AggregationType::Twa, AggregationType::Count],
            ]),
            in_series in any::<bool>(),
        ) {
            let window = BucketInterval { start, end: start + len };
            let mut config = query(reverse, empty);
            config.window = window;
            config.aggregation.bucket_duration = width;
            config.aggregation.aggregations = columns.into_iter().map(Into::into).collect();
            // The same samples as a slice, or stored in a series, read by its production readers.
            let series = in_series.then(|| stored(samples.iter().copied()));
            let source = series.as_ref().map_or(TwaSource::Samples(&samples), |series| unfiltered(series));
            READS.with(|reads| reads.set(0));
            let rows: Vec<_> = TwaQueryIterator::new(source, config).take(count).collect();
            let read = READS.with(Cell::get);
            // Only a read that COUNT stopped has rows to bound it by.
            if rows.len() < count {
                return Ok(());
            }
            let low = rows.iter().map(|r| r.timestamp).min().unwrap();
            let high = rows.iter().map(|r| r.timestamp).max().unwrap() + width as i64 - 1;
            let inside = samples
                .iter()
                .filter(|p| low <= p.timestamp && p.timestamp <= high)
                .count();
            let allowance = inside
                + run(&samples, low - 1, true, 2)
                + run(&samples, high + 1, false, 2)
                + run(&samples, window.start - 1, true, 1)
                + run(&samples, window.end + 1, false, 1);
            prop_assert!(
                read <= 6 * allowance + 8,
                "read {read} samples for {count} rows {low}..={high} of {window:?}, allowance \
                 {allowance}, {} samples",
                samples.len()
            );
        }
    }

    fn stored(samples: impl IntoIterator<Item = Sample>) -> TimeSeries {
        let mut series = TimeSeries::default();
        for p in samples {
            assert!(series.add(p.timestamp, p.value, None).is_ok());
        }
        series
    }

    fn unfiltered(series: &TimeSeries) -> TwaSource<'_> {
        filtered(series, None)
    }

    fn filtered(
        series: &TimeSeries,
        value_filter: Option<crate::series::ValueFilter>,
    ) -> TwaSource<'_> {
        TwaSource::Series {
            series,
            filters: TwaFilters {
                timestamp_filter: None,
                value_filter,
            },
            latest: None,
        }
    }

    /// The rows of the first `count` and the samples read for them.
    fn counted_rows(
        source: TwaSource<'_>,
        query: TwaQuery,
        count: usize,
    ) -> (Vec<(i64, f64)>, usize) {
        READS.with(|reads| reads.set(0));
        let rows = TwaQueryIterator::new(source, query)
            .take(count)
            .map(|row| (row.timestamp, row.values[0]))
            .collect();
        (rows, READS.with(Cell::get))
    }

    /// COUNT 5 over a stored series' 98,000-sample window reads the 5 rows' samples, the sample
    /// past each end of the rows, and one sample at each of the window's 4 edges: never the
    /// window. In either direction, with and without EMPTY.
    #[test]
    fn a_count_read_of_a_stored_series_reads_its_rows_and_their_edges() {
        let series = stored((0..100_000).map(|t| Sample::new(t, t as f64)));
        for reverse in [false, true] {
            for empty in [false, true] {
                let mut config = query(reverse, empty);
                config.window = BucketInterval {
                    start: 1_000,
                    end: 98_999,
                };
                let (rows, read) = counted_rows(unfiltered(&series), config, 5);
                let first = if reverse { 98_990 } else { 1_000 };
                let step = if reverse { -10 } else { 10 };
                let want: Vec<_> = (0..5)
                    .map(|k| {
                        // The line from `start` to where the bucket or the window ends.
                        let start = first + k * step;
                        let end = (start + 10).min(98_999);
                        (start, (start + end) as f64 / 2.0)
                    })
                    .collect();
                assert_eq!(rows, want, "reverse {reverse} empty {empty}");
                assert!(
                    read <= 5 * 10 + 2 + 4,
                    "reverse {reverse} empty {empty}: read {read} samples"
                );
            }
        }
    }

    /// FILTER_BY_VALUE: a COUNT 1 read at one end of a stored window reads its bucket's 10
    /// samples, the accepted sample past it, and one sample at each of the window's 4 edges.
    /// It does not read the 99,980 samples the filter rejects at the window's other end.
    #[test]
    fn a_value_filter_does_not_read_a_rejected_run_the_rows_do_not_reach() {
        let accept = crate::series::ValueFilter {
            min: 0.0,
            max: 10.0,
        };
        for reverse in [false, true] {
            let accepted = |t: i64| if reverse { t >= 99_980 } else { t < 20 };
            let series = stored(
                (0..100_000).map(|t| Sample::new(t, if accepted(t) { 1.0 } else { 1_000.0 })),
            );
            for empty in [false, true] {
                let mut config = query(reverse, empty);
                config.window = BucketInterval {
                    start: 0,
                    end: 99_999,
                };
                let (rows, read) = counted_rows(filtered(&series, Some(accept)), config, 1);
                let want = if reverse { 99_990 } else { 0 };
                assert_eq!(rows, [(want, 1.0)], "reverse {reverse} empty {empty}");
                assert!(
                    read <= 10 + 1 + 4,
                    "reverse {reverse} empty {empty}: read {read} samples"
                );
            }
        }
    }

    /// EMPTY's first bucket, with a real sample past each window end and a NaN run inside the
    /// window, is bounded by the two exterior samples: the NaN run is not read.
    #[test]
    fn an_empty_bound_settled_outside_the_window_does_not_read_a_nan_run_in_it() {
        let mut samples = vec![Sample::new(0, 1.0)];
        samples.extend((10..=100_005).map(|t| Sample::new(t, f64::NAN)));
        samples.extend([Sample::new(100_006, 2.0), Sample::new(100_007, 3.0)]);
        let series = stored(samples);
        let mut config = query(false, true);
        config.window = BucketInterval {
            start: 1,
            end: 100_005,
        };
        config.aggregation.bucket_duration = 1_000_000;
        config.aggregation.alignment = BucketAlignment::Timestamp(10);
        let (rows, read) = counted_rows(unfiltered(&series), config, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, 0);
        assert!(read < 100, "read {read} samples");
    }

    /// EMPTY's first bucket, whose edge sample is real and stored, reads neither the window nor
    /// a NaN run past it.
    #[test]
    fn an_empty_bound_settled_by_its_edge_sample_does_not_read_a_nan_run_past_the_window() {
        let mut samples = vec![
            Sample::new(0, 1.0),
            Sample::new(20, 2.0),
            Sample::new(21, 2.0),
        ];
        samples.extend((100..100_100).map(|t| Sample::new(t, f64::NAN)));
        let series = stored(samples);
        let mut config = query(false, true);
        config.window = BucketInterval { start: 10, end: 99 };
        config.aggregation.bucket_duration = 10;
        let (rows, read) = counted_rows(unfiltered(&series), config, 1);
        assert_eq!(rows, [(10, 1.75)]);
        assert!(read < 100, "read {read} samples");
    }

    /// A reverse EMPTY read whose first bucket is settled by the real sample before the window
    /// opens a reverse reader over the window twice, for its newest sample and for its rows,
    /// not a third time to look for a real sample in it.
    #[test]
    fn a_reverse_empty_bound_settled_before_the_window_opens_the_window_twice() {
        // The sample just before the window is real, or a NaN with a real sample before it.
        for start in [1, 2] {
            let mut samples: Vec<_> = (0..60_000).map(|t| Sample::new(t, 1.0)).collect();
            samples[1].value = f64::NAN;
            samples.extend([Sample::new(60_000, f64::NAN), Sample::new(60_003, 2.0)]);
            let series = stored(samples);
            let window = BucketInterval { start, end: 60_002 };
            let mut config = query(true, true);
            config.window = window;
            config.aggregation.bucket_duration = 1;
            OPENS.with(|opens| opens.borrow_mut().clear());
            let (rows, _) = counted_rows(unfiltered(&series), config, 1);
            assert_eq!(rows.len(), 1);
            let opens = OPENS.with(|opens| {
                opens
                    .borrow()
                    .iter()
                    .filter(|&&(interval, reverse)| reverse && interval == window)
                    .count()
            });
            assert_eq!(
                opens,
                2,
                "start {start}: {:?}",
                OPENS.with(|o| o.borrow().clone())
            );
        }
    }

    /// EMPTY's bound, when the search past the window ends first, reads on in the window from
    /// where the search stopped, not again from the window's start.
    #[test]
    fn an_empty_bound_reads_the_window_once_when_the_exterior_ends_first() {
        let mut samples = vec![Sample::new(0, 1.0)];
        samples.extend((10..100_010).map(|t| Sample::new(t, f64::NAN)));
        samples.extend([Sample::new(1_000_000, 1.0), Sample::new(1_000_001, 1.0)]);
        samples.extend((1_000_002..1_050_002).map(|t| Sample::new(t, f64::NAN)));
        let series = stored(samples);
        let mut config = query(false, true);
        config.window = BucketInterval {
            start: 1,
            end: 1_000_001,
        };
        config.aggregation.bucket_duration = 1_000_000;
        config.aggregation.alignment = BucketAlignment::Timestamp(10);
        let (rows, read) = counted_rows(unfiltered(&series), config, 1);
        assert_eq!(rows.len(), 1);
        // The exterior run, and the window up to its first real sample, each once.
        assert!(read < 50_000 + 100_000 + 100, "read {read} samples");
    }

    /// EMPTY's two bounds that both need the nearest real sample past the window search for it
    /// once.
    #[test]
    fn empty_bounds_search_past_the_window_once() {
        let mut samples = vec![Sample::new(0, 1.0)];
        samples.extend((20..100_020).map(|t| Sample::new(t, f64::NAN)));
        samples.push(Sample::new(100_020, 1.0));
        samples.extend((300_001..410_001).map(|t| Sample::new(t, f64::NAN)));
        samples.push(Sample::new(410_001, 1.0));
        let series = stored(samples);
        let mut config = query(false, true);
        config.window = BucketInterval {
            start: 1,
            end: 300_000,
        };
        config.aggregation.bucket_duration = 200_000;
        config.aggregation.alignment = BucketAlignment::Timestamp(20);
        let (rows, read) = counted_rows(unfiltered(&series), config, usize::MAX);
        assert_eq!(rows, [(0, 1.0), (20, 1.0), (200_020, 1.0)]);
        // The window's rows and the run past it, each once: a second search adds 200,000.
        assert!(read < 650_000, "read {read} samples");
    }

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
}
