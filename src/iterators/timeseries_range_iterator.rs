use crate::common::{MultiSample, Sample};
use crate::config::is_strict_rts_compat;
use crate::iterators::{create_range_iterator, create_row_iterator};
use crate::series::request_types::RangeOptions;
use crate::series::{TimeSeries, get_latest_compaction_sample};
use valkey_module::Context;

/// Determines and retrieves the latest compaction sample if needed
/// (aggregation-agnostic; shared by the sample and row range iterators, and by the
/// multi-key path in `series::mrange` — see the note there).
pub(crate) fn get_range_latest_sample(
    ctx: &Context,
    series: &TimeSeries,
    options: &RangeOptions,
) -> Option<Sample> {
    let needs_latest = options.latest && series.is_compaction();
    if !needs_latest {
        return None;
    }

    let (mut start_ts, end_ts) = options.date_range.get_timestamps(None);

    if !series.retention.is_zero() {
        start_ts = start_ts.max(series.get_min_timestamp());
    }
    // An inverted window holds nothing, the open bucket included. Raising the end to the
    // retention floor instead made it the one-point window `[start, start]`, which returned
    // a bucket starting there.
    if start_ts > end_ts {
        return None;
    }

    // a partial compaction sample, if it exists, is beyond the last stored sample
    if end_ts > series.last_timestamp() {
        get_latest_compaction_sample(ctx, series)
            .filter(|sample| sample.timestamp >= start_ts && sample.timestamp <= end_ts)
            .filter(|sample| {
                // validate timestamp filter
                if let Some(ts_filter) = options.timestamp_filter.as_ref()
                    && !ts_filter.contains(&sample.timestamp)
                {
                    return false;
                }
                true
            })
    } else {
        None
    }
}

/// Whether RedisTimeSeries answers this read of `series` with no samples at all, a reverse
/// `LATEST` quirk that `ts-compatibility-mode strict` reproduces (DIV-0030/DIV-0031).
///
/// Observed black-box: when a reverse, aggregated `LATEST` read of a compaction destination
/// ends past the destination's last stored sample but before its still-open bucket, RTS
/// replies with no samples, the in-range closed buckets included. It is the one case
/// [`get_range_latest_sample`] drops the open bucket for lying past the range end. `EMPTY`
/// changes the symptom rather than removing it, so it is not reproduced. A `FILTER_BY_VALUE`
/// without `FILTER_BY_TS` and a GROUPBY member do not show it at all; callers keep grouped
/// reads out.
///
/// `reply_reverse` is the order the client sees, which a cluster shard can stream against.
pub(crate) fn rts_reverse_latest_empties_series(
    ctx: &Context,
    series: &TimeSeries,
    options: &RangeOptions,
    reply_reverse: bool,
) -> bool {
    if !reply_reverse || !options.latest || !series.is_compaction() || !is_strict_rts_compat() {
        return false;
    }
    if options.aggregation.as_ref().is_none_or(|a| a.report_empty) {
        return false;
    }
    if options.value_filter.is_some() && options.timestamp_filter.is_none() {
        return false;
    }
    let (start, end) = options.date_range.get_timestamps(None);
    if start > end || end <= series.last_timestamp() {
        return false;
    }
    get_latest_compaction_sample(ctx, series).is_some_and(|open| open.timestamp > end)
}

/// An iterator over a TimeSeries based on RangeOptions.
/// This iterator handles various filters (timestamp, value) and aggregations, as well as the
/// special "LATEST" option for compaction series, whose open bucket the caller resolves with
/// [`get_range_latest_sample`] and passes in.
pub struct TimeSeriesRangeIterator<'a> {
    inner: Box<dyn Iterator<Item = Sample> + 'a>,
}

impl<'a> TimeSeriesRangeIterator<'a> {
    /// Creates a new TimeSeriesRangeIterator based on the provided options.
    /// This is slightly complex due to the various combinations of filters and aggregations, and
    /// the desire to minimize boxing.
    pub fn new(
        series: &'a TimeSeries,
        options: &RangeOptions,
        latest: Option<Sample>,
        is_reverse: bool,
    ) -> Self {
        let inner = create_range_iterator(series, options, latest, is_reverse);
        Self { inner }
    }
}

impl<'a> Iterator for TimeSeriesRangeIterator<'a> {
    type Item = Sample;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

/// Row-yielding sibling of [`TimeSeriesRangeIterator`] for multi-aggregation
/// queries: each item is one bucket with a value per aggregator.
pub struct TimeSeriesRangeRowIterator<'a> {
    inner: Box<dyn Iterator<Item = MultiSample> + 'a>,
}

impl<'a> TimeSeriesRangeRowIterator<'a> {
    pub fn new(
        series: &'a TimeSeries,
        options: &RangeOptions,
        latest: Option<Sample>,
        is_reverse: bool,
    ) -> Self {
        let inner = create_row_iterator(series, options, latest, is_reverse);
        Self { inner }
    }
}

impl<'a> Iterator for TimeSeriesRangeRowIterator<'a> {
    type Item = MultiSample;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregators::AggregationType;
    use crate::common::{Sample, Timestamp};
    use crate::series::request_types::AggregationOptions;
    use crate::series::{TimeSeries, TimestampRange, ValueFilter};

    // Helper function to create a test time series with sample data
    fn create_test_series() -> TimeSeries {
        let mut series = TimeSeries::default();

        // Add some test samples
        for i in 0..10 {
            let _ = series.add(i * 1000, i as f64, None);
        }

        series
    }

    fn date_range(start: Timestamp, end: Timestamp) -> TimestampRange {
        TimestampRange::from_timestamps(start, end).unwrap()
    }

    #[test]
    fn test_basic_iteration() {
        let series = create_test_series();
        let options = RangeOptions {
            date_range: date_range(0, 10000),
            count: None,
            aggregation: None,
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let samples: Vec<Sample> = iter.collect();

        assert_eq!(samples.len(), 10);
        assert_eq!(samples[0].timestamp, 0);
        assert_eq!(samples[9].timestamp, 9000);
    }

    #[test]
    fn test_reverse_iteration() {
        let series = create_test_series();
        let options = RangeOptions {
            date_range: date_range(0, 10000),
            count: None,
            aggregation: None,
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, true);
        let samples: Vec<Sample> = iter.collect();

        assert_eq!(samples.len(), 10);
        assert_eq!(samples[0].timestamp, 9000);
        assert_eq!(samples[9].timestamp, 0);
    }

    #[test]
    fn test_iteration_with_count_limit() {
        let series = create_test_series();
        let options = RangeOptions {
            date_range: date_range(0, 10000),
            count: Some(5),
            aggregation: None,
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let samples: Vec<Sample> = iter.collect();

        assert!(samples.len() <= 5);
    }

    #[test]
    fn test_iteration_with_timestamp_range() {
        let series = create_test_series();
        let options = RangeOptions {
            date_range: date_range(2000, 6000),
            count: None,
            aggregation: None,
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let samples: Vec<Sample> = iter.collect();

        for sample in &samples {
            assert!(sample.timestamp >= 2000 && sample.timestamp <= 6000);
        }
    }

    #[test]
    fn test_iteration_with_value_filter() {
        let series = create_test_series();
        let options = RangeOptions {
            date_range: date_range(0, 10000),
            count: None,
            aggregation: None,
            timestamp_filter: None,
            value_filter: Some(ValueFilter { min: 3.0, max: 7.0 }),
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let samples: Vec<Sample> = iter.collect();

        for sample in &samples {
            assert!(sample.value >= 3.0 && sample.value <= 7.0);
        }
    }

    #[test]
    fn test_iteration_with_timestamp_filter() {
        let mut series = TimeSeries::default();
        series.add(1000, 10.1, None);
        series.add(2000, 20.2, None);
        series.add(3000, 30.3, None);
        series.add(4000, 40.4, None);
        series.add(5000, 50.5, None);

        let options = RangeOptions {
            date_range: date_range(0, 10000),
            count: None,
            aggregation: None,
            timestamp_filter: Some(vec![1000, 3000, 5000]),
            value_filter: None,
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let samples: Vec<Sample> = iter.collect();

        assert_eq!(samples.len(), 3);
        assert_eq!(samples[0].timestamp, 1000);
        assert_eq!(samples[1].timestamp, 3000);
        assert_eq!(samples[2].timestamp, 5000);

        // Test with a single timestamp in filter
        let options_single = RangeOptions {
            date_range: date_range(0, 10000),
            count: None,
            aggregation: None,
            timestamp_filter: Some(vec![2000]),
            value_filter: None,
            latest: false,
        };

        let iter_single = TimeSeriesRangeIterator::new(&series, &options_single, None, false);
        let samples_single: Vec<Sample> = iter_single.collect();
        assert_eq!(samples_single.len(), 1);
        assert_eq!(samples_single[0].timestamp, 2000);

        // test the reverse iteration with a timestamp filter
        let rev_iter = TimeSeriesRangeIterator::new(&series, &options, None, true);
        let rev_samples: Vec<Sample> = rev_iter.collect();

        assert_eq!(rev_samples.len(), 3);
        assert_eq!(rev_samples[0].timestamp, 5000);
        assert_eq!(rev_samples[1].timestamp, 3000);
        assert_eq!(rev_samples[2].timestamp, 1000);
    }

    #[test]
    fn test_iteration_with_aggregation() {
        let series = create_test_series();
        let options = RangeOptions {
            date_range: date_range(0, 10000),
            count: None,
            aggregation: Some(AggregationOptions {
                aggregations: smallvec::SmallVec::from([AggregationType::Avg.into()]),
                bucket_duration: 2000,
                timestamp_output: Default::default(),
                alignment: Default::default(),
                ..Default::default()
            }),
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let samples: Vec<Sample> = iter.collect();

        // With bucket duration of 2000ms, we should have fewer samples than the original
        assert!(samples.len() < 10);
    }

    #[test]
    fn test_iteration_with_nan_values_and_different_aggregations() {
        let mut series = TimeSeries::default();
        series.add(0, 1.0, None);
        series.add(500, f64::NAN, None);
        series.add(1000, 3.0, None);
        series.add(2000, f64::NAN, None);
        series.add(3000, 7.0, None);

        let cases = [
            (AggregationType::Min, 1.0),
            (AggregationType::Max, 3.0),
            (AggregationType::Sum, 4.0),
            (AggregationType::Avg, 2.0),
            (AggregationType::First, 1.0),
            (AggregationType::Last, 3.0),
            (AggregationType::Range, 2.0),
            (AggregationType::CountAll, 3.0),
            (AggregationType::CountNan, 1.0),
            (AggregationType::Count, 2.0),
        ];

        for (aggregation, expected_first_bucket_value) in cases {
            let options = RangeOptions {
                date_range: date_range(0, 4000),
                count: None,
                aggregation: Some(AggregationOptions {
                    aggregations: smallvec::SmallVec::from([aggregation.into()]),
                    bucket_duration: 2000,
                    timestamp_output: Default::default(),
                    alignment: Default::default(),
                    ..Default::default()
                }),
                timestamp_filter: None,
                value_filter: None,
                latest: false,
            };

            let samples: Vec<Sample> =
                TimeSeriesRangeIterator::new(&series, &options, None, false).collect();

            assert_eq!(
                samples.len(),
                2,
                "failed for aggregation: {:?}",
                aggregation
            );
            assert_eq!(
                samples[0].timestamp, 0,
                "failed for aggregation: {:?}",
                aggregation
            );
            assert_eq!(
                samples[0].value, expected_first_bucket_value,
                "failed for aggregation: {:?}",
                aggregation
            );
        }
    }

    #[test]
    fn test_iteration_with_last_aggregation_and_nan_values() {
        let mut series = TimeSeries::default();
        series.add(0, 1.0, None);
        series.add(500, f64::NAN, None);
        series.add(1000, 3.0, None);
        series.add(2000, 5.0, None);
        series.add(2500, f64::NAN, None);
        series.add(3000, 7.0, None);
        series.add(3500, f64::NAN, None);

        let options = RangeOptions {
            date_range: date_range(0, 4000),
            count: None,
            aggregation: Some(AggregationOptions {
                aggregations: smallvec::SmallVec::from([AggregationType::Last.into()]),
                bucket_duration: 2000,
                timestamp_output: Default::default(),
                alignment: Default::default(),
                ..Default::default()
            }),
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let samples: Vec<Sample> =
            TimeSeriesRangeIterator::new(&series, &options, None, false).collect();

        // Bucket [0, 2000): last non-NaN is 3.0 at t=1000
        // Bucket [2000, 4000): last non-NaN is 7.0 at t=3000 (3500 is NaN)
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0].timestamp, 0);
        assert_eq!(samples[0].value, 3.0);
        assert_eq!(samples[1].timestamp, 2000);
        assert_eq!(samples[1].value, 7.0);
    }

    #[test]
    fn test_reverse_iteration_with_last_aggregation_and_nan_values() {
        let mut series = TimeSeries::default();
        series.add(0, 1.0, None);
        series.add(500, f64::NAN, None);
        series.add(1000, 3.0, None);
        series.add(2000, 5.0, None);
        series.add(2500, f64::NAN, None);
        series.add(3000, 7.0, None);
        series.add(3500, f64::NAN, None);

        let options = RangeOptions {
            date_range: date_range(0, 4000),
            count: None,
            aggregation: Some(AggregationOptions {
                aggregations: smallvec::SmallVec::from([AggregationType::Last.into()]),
                bucket_duration: 2000,
                timestamp_output: Default::default(),
                alignment: Default::default(),
                ..Default::default()
            }),
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let samples: Vec<Sample> =
            TimeSeriesRangeIterator::new(&series, &options, None, true).collect();

        // RedisTimeSeries defines first/last chronologically — the bucket's latest non-NaN
        // sample by timestamp — independent of query direction. Buckets come back newest
        // first under TS.REVRANGE, so [2000, 4000) yields 7.0 (at t=3000, the bucket's latest)
        // and [0, 2000) yields 3.0 (at t=1000). Reference-checked against RedisTimeSeries 8.10.
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0].timestamp, 2000);
        assert_eq!(samples[0].value, 7.0);
        assert_eq!(samples[1].timestamp, 0);
        assert_eq!(samples[1].value, 3.0);
    }

    #[test]
    fn test_iteration_with_last_aggregation_all_nans_in_bucket() {
        let mut series = TimeSeries::default();
        // Bucket [0, 2000): all NaN
        series.add(0, f64::NAN, None);
        series.add(500, f64::NAN, None);
        series.add(1000, f64::NAN, None);
        // Bucket [2000, 4000): has valid values
        series.add(2000, 5.0, None);
        series.add(2500, f64::NAN, None);
        series.add(3000, 7.0, None);

        let options = RangeOptions {
            date_range: date_range(0, 4000),
            count: None,
            aggregation: Some(AggregationOptions {
                aggregations: smallvec::SmallVec::from([AggregationType::Last.into()]),
                bucket_duration: 2000,
                timestamp_output: Default::default(),
                alignment: Default::default(),
                ..Default::default()
            }),
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let samples: Vec<Sample> =
            TimeSeriesRangeIterator::new(&series, &options, None, false).collect();

        // Bucket [0, 2000) holds only NaNs, so it is empty and — without EMPTY — omitted
        // entirely rather than reported as NaN (reference-checked).
        // Bucket [2000, 4000) last non-NaN is 7.0.
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].timestamp, 2000);
        assert_eq!(samples[0].value, 7.0);
    }

    #[test]
    fn test_iteration_with_last_aggregation_leading_nan() {
        let mut series = TimeSeries::default();
        // Bucket [0, 2000): NaN first, then valid
        series.add(0, f64::NAN, None);
        series.add(1000, 3.0, None);
        series.add(1500, f64::NAN, None);

        let options = RangeOptions {
            date_range: date_range(0, 2000),
            count: None,
            aggregation: Some(AggregationOptions {
                aggregations: smallvec::SmallVec::from([AggregationType::Last.into()]),
                bucket_duration: 2000,
                timestamp_output: Default::default(),
                alignment: Default::default(),
                ..Default::default()
            }),
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let samples: Vec<Sample> =
            TimeSeriesRangeIterator::new(&series, &options, None, false).collect();

        // Last non-NaN in bucket is 3.0; trailing NaN at 1500 should not override
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].timestamp, 0);
        assert_eq!(samples[0].value, 3.0);
    }

    #[test]
    fn test_empty_series() {
        let series = TimeSeries::default();
        let options = RangeOptions {
            date_range: date_range(0, 10000),
            count: None,
            aggregation: None,
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let samples: Vec<Sample> = iter.collect();

        assert_eq!(samples.len(), 0);
    }

    #[test]
    fn test_iteration_with_retention() {
        let mut series = TimeSeries::default();

        // Add samples with timestamps
        for i in 0..10 {
            let _ = series.add(i * 1000, i as f64, None);
        }

        let options = RangeOptions {
            date_range: date_range(0, 10000),
            count: None,
            aggregation: None,
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let samples: Vec<Sample> = iter.collect();

        // Due to retention, older samples may be filtered
        if !samples.is_empty() {
            assert!(samples[0].timestamp >= series.get_min_timestamp());
        }
    }

    /// An iterator may never yield more than the upper bound it advertises. EMPTY can produce
    /// more buckets than the filter has timestamps.
    #[test]
    fn test_size_hint_upper_bound_holds_under_empty() {
        let mut series = TimeSeries::default();
        series.add(0, 1.0, None);
        series.add(100, 2.0, None);
        let options = RangeOptions {
            date_range: date_range(0, 100),
            timestamp_filter: Some(vec![0, 100]),
            aggregation: Some(AggregationOptions {
                aggregations: smallvec::SmallVec::from([AggregationType::Sum.into()]),
                bucket_duration: 10,
                report_empty: true,
                ..Default::default()
            }),
            ..Default::default()
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let (_, upper) = iter.size_hint();
        let produced = iter.count();

        assert_eq!(produced, 11);
        assert!(
            upper.is_none_or(|upper| produced <= upper),
            "upper bound {upper:?}"
        );
    }

    #[test]
    fn test_multiple_filters_combined() {
        let series = create_test_series();
        let options = RangeOptions {
            date_range: date_range(2000, 8000),
            count: Some(3),
            aggregation: None,
            timestamp_filter: None,
            value_filter: Some(ValueFilter { min: 2.0, max: 8.0 }),
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let samples: Vec<Sample> = iter.collect();

        assert!(samples.len() <= 3);
        for sample in &samples {
            assert!(sample.timestamp >= 2000 && sample.timestamp <= 8000);
            assert!(sample.value >= 2.0 && sample.value <= 8.0);
        }
    }

    #[test]
    fn test_iterator_is_lazy() {
        let series = create_test_series();
        let options = RangeOptions {
            date_range: date_range(0, 10000),
            count: None,
            aggregation: None,
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let mut iter = TimeSeriesRangeIterator::new(&series, &options, None, false);

        // Taking only a few items shouldn't process the entire series
        let first = iter.next();
        assert!(first.is_some());
        assert_eq!(first.unwrap().timestamp, 0);

        let second = iter.next();
        assert!(second.is_some());
        assert_eq!(second.unwrap().timestamp, 1000);
    }

    #[test]
    fn test_latest_sample_is_reported_without_a_context() {
        let series = create_test_series();
        let options = RangeOptions::with_range(0, i64::MAX).unwrap();
        let latest = Sample::new(10_000, 42.0);

        let iter = TimeSeriesRangeIterator::new(&series, &options, Some(latest), false);
        assert_eq!(iter.last(), Some(latest));

        let mut reverse = TimeSeriesRangeIterator::new(&series, &options, Some(latest), true);
        assert_eq!(reverse.next(), Some(latest));
    }

    #[test]
    fn test_boundary_timestamps() {
        let series = create_test_series();

        // Test the exact boundary match
        let options = RangeOptions {
            date_range: date_range(3000, 3000),
            count: None,
            aggregation: None,
            timestamp_filter: None,
            value_filter: None,
            latest: false,
        };

        let iter = TimeSeriesRangeIterator::new(&series, &options, None, false);
        let samples: Vec<Sample> = iter.collect();

        // Should get exactly one sample at timestamp 3000
        assert!(!samples.is_empty());
        assert!(samples.iter().any(|s| s.timestamp == 3000));
    }
}
