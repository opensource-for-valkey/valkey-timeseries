//! The series `TS.OUTLIERS` analyzes: exactly what `TS.RANGE` returns for the same key, range
//! and options, oldest first.

use crate::aggregators::EmptyFillBounds;
use crate::commands::CommandArgToken;
use crate::commands::command_parser::RANGE_OPTION_TOKENS;
use crate::common::{Sample, Timestamp};
use crate::iterators::{
    TimeSeriesRangeIterator, create_range_iterator_from_base, create_range_iterator_from_snapshot,
    named_empty_fill_bounds, snapshot_empty_fill_bounds, try_range_empty_fill_bounds,
};
use crate::series::request_types::RangeOptions;
use crate::series::{RangeSnapshot, SnapshotKeep, TimeSeries};
use valkey_module::{ValkeyError, ValkeyResult};

/// The tokens that start an outlier clause.
const SPEC_TOKENS: [CommandArgToken; 4] = [
    CommandArgToken::Method,
    CommandArgToken::Output,
    CommandArgToken::Direction,
    CommandArgToken::Seasonality,
];

const fn concat<const A: usize, const B: usize, const N: usize>(
    a: [CommandArgToken; A],
    b: [CommandArgToken; B],
) -> [CommandArgToken; N] {
    assert!(A + B == N);
    let mut out = [CommandArgToken::Invalid; N];
    let mut i = 0;
    while i < A {
        out[i] = a[i];
        i += 1;
    }
    while i < N {
        out[i] = b[i - A];
        i += 1;
    }
    out
}

/// Where a `FILTER_BY_TS` list ends: at any range option or outlier clause.
pub(super) static FILTER_BY_TS_STOPS: [CommandArgToken; 11] =
    concat(RANGE_OPTION_TOKENS, SPEC_TOKENS);

/// The range tokens a method's options end at. `EMPTY` is included although it only follows
/// `AGGREGATION`, so a misplaced one gets the range parser's error rather than the method's.
pub(super) static RANGE_TOKENS: [CommandArgToken; 8] =
    concat(RANGE_OPTION_TOKENS, [CommandArgToken::Empty]);

/// Refuses the range options detection has no single series for.
pub(super) fn check_range_options(options: &RangeOptions) -> ValkeyResult<()> {
    if options.aggregation.as_ref().is_some_and(|a| a.is_multi()) {
        return Err(ValkeyError::Str(
            "TSDB: TS.OUTLIERS takes a single aggregator",
        ));
    }
    Ok(())
}

/// Whether the analyzed series is the stored samples of the range, unchanged: no option
/// filters, aggregates, truncates or extends them.
pub(super) fn is_raw_read(options: &RangeOptions) -> bool {
    options.aggregation.is_none()
        && options.value_filter.is_none()
        && options.timestamp_filter.is_none()
        && options.count.is_none()
        && !options.latest
}

/// Whether the analyzed series is at least as long as the stored samples it is read from
/// (up to `COUNT`), so counting those can refuse it: nothing filters or buckets them.
pub(super) fn tracks_stored_samples(options: &RangeOptions) -> bool {
    options.aggregation.is_none()
        && options.value_filter.is_none()
        && options.timestamp_filter.is_none()
}

/// Bounds on the length of the analyzed series, given bounds on the stored samples in
/// `[start, end]` and `LATEST`'s open bucket, when the read includes one. Decodes nothing.
pub(super) fn input_bounds(
    raw: (usize, usize),
    options: &RangeOptions,
    series: &TimeSeries,
    (start, end): (Timestamp, Timestamp),
    latest: Option<Sample>,
) -> (usize, usize) {
    let (raw_lo, mut hi) = raw;
    let filtered = options.value_filter.is_some() || options.timestamp_filter.is_some();
    let mut lo = if filtered { 0 } else { raw_lo };

    if let Some(filter) = &options.timestamp_filter {
        hi = hi.min(filter.len());
    }
    if let Some(aggregation) = &options.aggregation {
        // `EMPTY` fills every bucket up to the open one, however far past the stored ones.
        let last = latest.map(|sample| sample.timestamp);
        let buckets = bucket_bound(series, start, end, last, aggregation.bucket_duration);
        hi = if aggregation.report_empty {
            buckets
        } else {
            hi.min(buckets)
        };
        // Every stored sample that passes falls in some bucket.
        lo = lo.min(1);
    }
    if latest.is_some() {
        // The compaction's still-open bucket.
        hi = hi.saturating_add(1);
    }
    if let Some(count) = options.count {
        lo = lo.min(count);
        hi = hi.min(count);
    }
    (lo, hi)
}

/// At most how many buckets of `bucket_duration` hold data between `start` and `end`, under
/// any alignment: the window clipped to the stored samples and the open bucket at `open`, if
/// any, plus a partial bucket at each end.
fn bucket_bound(
    series: &TimeSeries,
    start: Timestamp,
    end: Timestamp,
    open: Option<Timestamp>,
    bucket_duration: u64,
) -> usize {
    if series.is_empty() {
        return 0;
    }
    let start = start.max(series.visible_first_timestamp());
    let last = open.map_or(series.last_timestamp(), |open| {
        open.max(series.last_timestamp())
    });
    let end = end.min(last);
    if start > end || bucket_duration == 0 {
        return 0;
    }
    let span = end.abs_diff(start) as u128;
    let buckets = span / bucket_duration as u128 + 2;
    usize::try_from(buckets).unwrap_or(usize::MAX)
}

/// The refusal for an analyzed series longer than `limit`.
pub(super) fn over_limit(limit: usize) -> ValkeyError {
    ValkeyError::String(format!(
        "TSDB: outlier detection: range holds more than the limit of {limit} samples"
    ))
}

/// Reads the analyzed series now, refusing it once it holds more than `limit` samples.
///
/// A raw read decodes the range in one go, and fails the command on a chunk it cannot load:
/// an empty answer would read as a window with no data. Every other read is the `TS.RANGE`
/// pipeline, so it returns exactly what `TS.RANGE` would.
pub(super) fn read_input(
    series: &TimeSeries,
    options: &RangeOptions,
    (start, end): (Timestamp, Timestamp),
    latest: Option<Sample>,
    expected: usize,
    limit: usize,
) -> ValkeyResult<Vec<Sample>> {
    if is_raw_read(options) {
        return capped(series.get_range(start, end).map_err(cannot_read)?, limit);
    }

    let iter = TimeSeriesRangeIterator::new(series, options, latest, false);
    collect_capped(iter, expected, limit)
}

/// Samples `EMPTY`'s fill scans may decode on the main thread before the request copies the
/// whole series for the lane to scan instead: about 0.2 ms. Each scan normally stops at the
/// first sample it reads, after decoding its way into the chunk it starts in.
const FILL_SCAN_BUDGET: usize = 1 << 15;

/// `EMPTY`'s fill bounds, from scans of `series` that stop after [`FILL_SCAN_BUDGET`]
/// samples: `None` when they would read more, which leaves them for the lane.
pub(super) fn budgeted_fill_bounds(
    series: &TimeSeries,
    options: &RangeOptions,
) -> Option<EmptyFillBounds> {
    try_range_empty_fill_bounds(series, options, false, false, FILL_SCAN_BUDGET)
}

/// What reading the analyzed series needs of its series, taken under the lock so the decode,
/// the aggregation and any `EMPTY` fill can run off the main thread.
pub(super) struct LaneInput {
    source: LaneSource,
    latest: Option<Sample>,
    /// `None` until the lane scans the whole-series copy for it.
    empty_fill: Option<EmptyFillBounds>,
}

enum LaneSource {
    /// The chunks the read needs, or every visible chunk when the fill scans need them too.
    Chunks(RangeSnapshot),
    /// The chunks holding a sample `FILTER_BY_TS` names, in or out of the window: its reads
    /// and fill scans look at nothing else.
    Named(RangeSnapshot),
}

impl LaneInput {
    /// Takes what the read needs from `series`: a copy of the chunks of `[start, end]`, or of
    /// all of them when `EMPTY`'s scans ran past [`FILL_SCAN_BUDGET`] (`empty_fill` is the
    /// [`budgeted_fill_bounds`] result), or the samples a `FILTER_BY_TS` list names. Nothing
    /// is decoded but those samples.
    pub(super) fn take(
        series: &TimeSeries,
        options: &RangeOptions,
        (start, end): (Timestamp, Timestamp),
        latest: Option<Sample>,
        empty_fill: Option<EmptyFillBounds>,
    ) -> Self {
        if let Some(timestamps) = options.timestamp_filter.as_deref() {
            // Finding the chunks reads their bounds only: the lookups decode them, on the lane.
            return Self {
                source: LaneSource::Named(series.snapshot_named_chunks(start, end, timestamps)),
                latest,
                empty_fill: None,
            };
        }
        let snapshot = if empty_fill.is_some() {
            // A COUNT over unfiltered samples reads only the oldest `count` of them.
            let keep = match options.count {
                Some(count) if options.aggregation.is_none() && options.value_filter.is_none() => {
                    SnapshotKeep::Oldest(count)
                }
                _ => SnapshotKeep::All,
            };
            series.snapshot_range_keeping(start, end, keep)
        } else {
            series.snapshot_range_with_history(start, end)
        };
        Self {
            source: LaneSource::Chunks(snapshot),
            latest,
            empty_fill,
        }
    }

    /// [`read_input`] over what was taken.
    pub(super) fn read(
        &self,
        options: &RangeOptions,
        expected: usize,
        limit: usize,
    ) -> ValkeyResult<Vec<Sample>> {
        match &self.source {
            LaneSource::Chunks(snapshot) => {
                if is_raw_read(options) {
                    return capped(snapshot.read_range().map_err(cannot_read)?, limit);
                }
                let empty_fill = self
                    .empty_fill
                    .or_else(|| snapshot_empty_fill_bounds(snapshot, options, false, false))
                    .expect("the fill scans have a copy of the whole series");
                let iter = create_range_iterator_from_snapshot(
                    snapshot,
                    options,
                    self.latest,
                    false,
                    empty_fill,
                );
                collect_capped(iter, expected, limit)
            }
            LaneSource::Named(snapshot) => {
                // TS.RANGE's `FILTER_BY_TS` read: look the samples up, fill from what they
                // hold, and run the pipeline over those in the window.
                let named =
                    snapshot.named_samples(options.timestamp_filter.as_deref().unwrap_or_default());
                let empty_fill = named_empty_fill_bounds(&named, options, false, false);
                let (start, end) = options.get_timestamp_range();
                let window = named
                    .iter()
                    .copied()
                    .filter(|sample| (start..=end).contains(&sample.timestamp));
                let options = RangeOptions {
                    timestamp_filter: None,
                    latest: false,
                    ..options.clone()
                };
                let iter = create_range_iterator_from_base(
                    window,
                    &options,
                    self.latest,
                    false,
                    empty_fill,
                );
                collect_capped(iter, expected, limit)
            }
        }
    }
}

fn cannot_read(err: impl std::fmt::Display) -> ValkeyError {
    ValkeyError::String(format!(
        "TSDB: outlier detection: cannot read the range: {err}"
    ))
}

fn capped(samples: Vec<Sample>, limit: usize) -> ValkeyResult<Vec<Sample>> {
    if samples.len() > limit {
        return Err(over_limit(limit));
    }
    Ok(samples)
}

/// The most a read reserves before it has seen its samples: the bounds behind `expected` can
/// be far above what a filtered read returns.
const MAX_PREALLOCATED_SAMPLES: usize = 1 << 16;

/// Collects `iter`, stopping as soon as it yields more than `limit` items.
fn collect_capped(
    iter: impl Iterator<Item = Sample>,
    expected: usize,
    limit: usize,
) -> ValkeyResult<Vec<Sample>> {
    let mut samples = Vec::with_capacity(expected.min(limit).min(MAX_PREALLOCATED_SAMPLES));
    for sample in iter {
        if samples.len() == limit {
            return Err(over_limit(limit));
        }
        samples.push(sample);
    }
    Ok(samples)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregators::AggregationType;
    use crate::series::TimestampRange;
    use crate::series::ValueFilter;
    use crate::series::request_types::{AggregationOptions, AggregatorConfig};

    /// Samples every second from 0 to 99 s.
    fn series() -> TimeSeries {
        let mut series = TimeSeries::default();
        for i in 0..100 {
            assert!(series.add(i * 1000, i as f64, None).is_ok());
        }
        series
    }

    fn range() -> RangeOptions {
        RangeOptions {
            date_range: TimestampRange::from_timestamps(0, 99_000).unwrap(),
            ..Default::default()
        }
    }

    fn aggregation(types: &[AggregationType], bucket: u64, empty: bool) -> AggregationOptions {
        AggregationOptions {
            aggregations: types
                .iter()
                .map(|ty| AggregatorConfig::new(*ty, None).unwrap())
                .collect(),
            bucket_duration: bucket,
            report_empty: empty,
            ..Default::default()
        }
    }

    fn bounds(options: &RangeOptions, raw: (usize, usize)) -> (usize, usize) {
        input_bounds(raw, options, &series(), (0, 99_000), None)
    }

    #[test]
    fn the_token_tables_hold_every_range_option() {
        for token in RANGE_OPTION_TOKENS {
            assert!(FILTER_BY_TS_STOPS.contains(&token), "{token:?}");
            assert!(RANGE_TOKENS.contains(&token), "{token:?}");
        }
        for token in SPEC_TOKENS {
            assert!(FILTER_BY_TS_STOPS.contains(&token), "{token:?}");
        }
        assert!(!FILTER_BY_TS_STOPS.contains(&CommandArgToken::Invalid));
    }

    #[test]
    fn only_a_single_aggregator_is_accepted() {
        let mut options = range();
        options.aggregation = Some(aggregation(&[AggregationType::Avg], 10_000, false));
        check_range_options(&options).expect("one aggregator");
        options.aggregation = Some(aggregation(
            &[AggregationType::Avg, AggregationType::Max],
            10_000,
            false,
        ));
        let err = check_range_options(&options).expect_err("two aggregators");
        assert!(err.to_string().contains("single aggregator"), "{err}");
    }

    #[test]
    fn a_raw_read_is_bounded_by_the_stored_samples() {
        assert!(is_raw_read(&range()));
        assert_eq!(bounds(&range(), (90, 100)), (90, 100));
    }

    #[test]
    fn count_caps_both_bounds() {
        let mut options = range();
        options.count = Some(10);
        assert!(!is_raw_read(&options));
        assert_eq!(bounds(&options, (90, 100)), (10, 10));
        options.count = Some(1_000);
        assert_eq!(bounds(&options, (90, 100)), (90, 100));
    }

    #[test]
    fn filters_lose_the_lower_bound() {
        let mut options = range();
        options.value_filter = Some(ValueFilter::new(0.0, 10.0).unwrap());
        assert_eq!(bounds(&options, (90, 100)), (0, 100));

        let mut options = range();
        options.timestamp_filter = Some(vec![1000, 2000, 3000]);
        assert_eq!(bounds(&options, (90, 100)), (0, 3));
    }

    #[test]
    fn aggregation_is_bounded_by_the_buckets_the_data_spans() {
        // 99 s of data in 10 s buckets: at most 11 buckets, however they are aligned.
        let mut options = range();
        options.aggregation = Some(aggregation(&[AggregationType::Avg], 10_000, false));
        let (lo, hi) = bounds(&options, (90, 100));
        assert_eq!(lo, 1);
        assert!((10..=11).contains(&hi), "{hi}");

        // Buckets wider than the samples are apart leave the sample count the tighter bound.
        options.aggregation = Some(aggregation(&[AggregationType::Avg], 1, false));
        assert_eq!(bounds(&options, (90, 100)).1, 100);
    }

    #[test]
    fn empty_buckets_count_whether_or_not_they_hold_samples() {
        let mut options = range();
        options.aggregation = Some(aggregation(&[AggregationType::Count], 1, true));
        // One bucket per millisecond across the 99 s the data spans.
        assert_eq!(bounds(&options, (90, 100)).1, 99_002);
    }

    #[test]
    fn a_window_beyond_the_data_holds_no_buckets() {
        let mut options = range();
        options.aggregation = Some(aggregation(&[AggregationType::Count], 1, true));
        assert_eq!(
            input_bounds((0, 0), &options, &series(), (200_000, 300_000), None),
            (0, 0)
        );
        assert_eq!(
            input_bounds((0, 0), &options, &TimeSeries::default(), (0, 99_000), None),
            (0, 0)
        );
    }

    #[test]
    fn latest_adds_the_open_bucket_only_when_the_read_has_one() {
        let mut options = range();
        options.latest = true;
        // Not a compaction destination, so no open bucket: LATEST changes nothing.
        assert_eq!(bounds(&options, (90, 100)), (90, 100));
        let open = Some(Sample::new(99_500, 1.0));
        assert_eq!(
            input_bounds((90, 100), &options, &series(), (0, 99_000), open),
            (90, 101)
        );
    }

    #[test]
    fn empty_fills_up_to_the_open_bucket() {
        // Stored samples end at 99 s; the open bucket is at 1,000 s.
        let mut options = range();
        options.latest = true;
        options.aggregation = Some(aggregation(&[AggregationType::Avg], 1_000, true));
        let open = Some(Sample::new(1_000_000, 1.0));
        let window = (0, 2_000_000);
        let (_, hi) = input_bounds((100, 100), &options, &series(), window, open);
        // 1,001 buckets from 0 to 1,000 s, whatever the alignment.
        assert!(hi > 1_001, "{hi}");
        // Without EMPTY the stored samples stay the bound, plus the open bucket.
        options.aggregation = Some(aggregation(&[AggregationType::Avg], 1_000, false));
        let (_, hi) = input_bounds((100, 100), &options, &series(), window, open);
        assert_eq!(hi, 101);
    }

    /// The lane decodes a raw read from a copy: it must return what the live read would.
    #[test]
    fn a_copied_raw_read_returns_what_the_live_read_does() {
        let series = series();
        for (start, end) in [
            (0, 99_000),
            (2_500, 40_000),
            (98_000, 200_000),
            (50_000, 10_000),
        ] {
            let copied = series.snapshot_range(start, end).read_range().unwrap();
            assert_eq!(
                copied,
                series.get_range(start, end).unwrap(),
                "[{start}, {end}]"
            );
        }
    }

    /// The lane's input reads what the main thread would: from the named samples, from a
    /// copy of the window, and from a copy of the whole series when the fill scans need it.
    #[test]
    fn the_lane_reads_what_the_main_thread_would() {
        // Readings no filter below passes, then a stretch it does inside the window.
        let mut series = TimeSeries::default();
        // More than the fill budget, so the last case's scans cannot finish on the main thread.
        for i in 0..60_000 {
            let value = if (30_000..30_050).contains(&i) {
                (i % 5) as f64
            } else {
                100.0
            };
            assert!(series.add(i * 10, value, None).is_ok());
        }
        let window = (299_000, 301_000);
        let empty = |ty, bucket| Some(aggregation(&[ty], bucket, true));
        let cases = [
            // Two lookups in the window and two the fill reaches out to, across 1 ms buckets.
            RangeOptions {
                timestamp_filter: Some(vec![500_000, 300_400, 100, 300_000, 300_400]),
                aggregation: empty(AggregationType::Count, 1),
                ..Default::default()
            },
            // The same lookups, unbucketed.
            RangeOptions {
                timestamp_filter: Some(vec![500_000, 300_400, 100, 300_000]),
                ..Default::default()
            },
            // Scans that stop at once: the window's chunks are enough.
            RangeOptions {
                aggregation: empty(AggregationType::Avg, 100),
                ..Default::default()
            },
            // Scans that read every sample outside the window: past the budget.
            RangeOptions {
                value_filter: Some(ValueFilter::new(0.0, 10.0).unwrap()),
                aggregation: empty(AggregationType::Last, 70),
                ..Default::default()
            },
        ];
        for mut options in cases {
            options.date_range = TimestampRange::from_timestamps(window.0, window.1).unwrap();
            let expected = read_input(&series, &options, window, None, 0, usize::MAX).unwrap();
            assert!(!expected.is_empty());
            let fill = budgeted_fill_bounds(&series, &options);
            let input = LaneInput::take(&series, &options, window, None, fill);
            let whole = match &input.source {
                LaneSource::Chunks(snapshot) => snapshot.holds_whole_series(),
                LaneSource::Named(snapshot) => {
                    // Only the chunks a lookup decodes, not the window's.
                    assert!(snapshot.estimated_samples() < series.total_samples / 2);
                    false
                }
            };
            assert_eq!(whole, options.value_filter.is_some(), "{options:?}");
            let got = input.read(&options, 0, usize::MAX).unwrap();
            let bits = |samples: &[Sample]| -> Vec<(i64, u64)> {
                samples
                    .iter()
                    .map(|s| (s.timestamp, s.value.to_bits()))
                    .collect()
            };
            assert_eq!(bits(&got), bits(&expected), "{options:?}");
        }
    }

    #[test]
    fn collecting_stops_one_past_the_limit() {
        let samples = (0..10).map(|i| Sample::new(i, i as f64));
        assert_eq!(collect_capped(samples.clone(), 10, 10).unwrap().len(), 10);
        let err = collect_capped(samples, 10, 9).expect_err("ten samples, limit nine");
        assert!(err.to_string().contains("limit of 9 samples"), "{err}");
    }
}
