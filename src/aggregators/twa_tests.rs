use super::twa::*;
use crate::common::Sample;

fn sample(timestamp: i64, value: f64) -> Sample {
    Sample::new(timestamp, value)
}

fn bucket(start: i64, end: i64, incoming: Option<Sample>, closing: Option<Sample>) -> TwaBucket {
    TwaBucket {
        interval: BucketInterval { start, end },
        incoming,
        closing,
    }
}

#[test]
fn line_is_clipped_and_divided_by_covered_time() {
    let result = twa_bucket(bucket(0, 10, None, None), &[sample(2, 2.0), sample(8, 8.0)]);
    assert_eq!(result, 5.0);
    let result = twa_bucket(
        bucket(5, 10, Some(sample(0, 0.0)), Some(sample(20, 20.0))),
        &[sample(8, 8.0)],
    );
    assert_eq!(result, 7.5);
}

#[test]
fn real_samples_inside_bucket_ignore_nan_but_raw_nan_closes_the_line() {
    let points = [sample(2, 2.0), sample(4, f64::NAN), sample(8, 8.0)];
    let result = twa_bucket(bucket(0, 10, None, Some(sample(12, f64::NAN))), &points);
    assert_eq!(result, 5.0);
}

#[test]
fn carry_is_last_real_or_last_nan_or_incoming() {
    use super::{AggregationType, BucketColumns};
    use crate::series::request_types::AggregatorConfig;
    let configs = [AggregatorConfig::from(AggregationType::Twa)];
    let columns = |samples: &[Sample]| {
        let opening = bucket(10, 20, None, None).opening();
        let mut columns = BucketColumns::begin(&configs, 10, opening, None);
        for &p in samples {
            columns.push(p);
        }
        columns
    };
    let incoming = Some(sample(0, 3.0));
    assert_eq!(columns(&[]).carry(incoming), incoming);
    let only_nan = columns(&[sample(11, f64::NAN), sample(19, f64::NAN)])
        .carry(incoming)
        .unwrap();
    assert_eq!(only_nan.timestamp, 19);
    assert!(only_nan.value.is_nan());
    let mixed = columns(&[sample(11, 7.0), sample(19, f64::NAN)]).carry(incoming);
    assert_eq!(mixed, Some(sample(11, 7.0)));
}

#[test]
fn backward_traversal_uses_the_same_integrator() {
    let points = [sample(2, 2.0), sample(4, f64::NAN), sample(8, 8.0)];
    let forward = twa_bucket(
        bucket(0, 10, Some(sample(-2, -2.0)), Some(sample(12, 12.0))),
        &points,
    );
    let backward = twa_bucket(
        bucket(0, 10, Some(sample(12, 12.0)), Some(sample(-2, -2.0))),
        &points.into_iter().rev().collect::<Vec<_>>(),
    );
    assert_eq!(forward, backward);
}

#[test]
fn zero_width_queries_interpolate_or_report_the_actual_point() {
    assert_eq!(
        twa_bucket(
            bucket(5, 5, Some(sample(0, 0.0)), Some(sample(10, 10.0))),
            &[]
        ),
        5.0
    );
    assert_eq!(twa_bucket(bucket(5, 5, None, None), &[sample(5, 9.0)]), 9.0);
    assert!(twa_bucket(bucket(5, 5, None, None), &[]).is_nan());
}

#[test]
fn one_sided_gap_requires_spacing_and_uses_rounded_down_half_spacing() {
    for (previous, expected) in [(0, 8.0), (18, f64::NAN)] {
        let gap = TwaGap {
            interval: BucketInterval { start: 25, end: 50 },
            neighbors: TwaNeighbors {
                left: vec![sample(previous, 1.0), sample(19, 8.0)],
                right: vec![],
            },
        };
        let actual = twa_gap(&gap);
        assert!(actual == expected || actual.is_nan() && expected.is_nan());
    }
    let gap = TwaGap {
        interval: BucketInterval { start: 28, end: 28 },
        neighbors: TwaNeighbors {
            left: vec![sample(0, 1.0), sample(19, 8.0)],
            right: vec![],
        },
    };
    assert!(twa_gap(&gap).is_nan());
}

#[test]
fn both_sides_gap_interpolates_and_missing_support_is_nan() {
    let mut gap = TwaGap {
        interval: BucketInterval { start: 25, end: 75 },
        neighbors: TwaNeighbors {
            left: vec![sample(0, 0.0)],
            right: vec![sample(100, 100.0)],
        },
    };
    assert_eq!(twa_gap(&gap), 50.0);
    gap.neighbors.right.clear();
    assert!(twa_gap(&gap).is_nan());
    gap.neighbors.left.clear();
    assert!(twa_gap(&gap).is_nan());
}

#[test]
fn state_can_continue_without_storing_the_buckets_raw_points() {
    let context = bucket(0, 10, Some(sample(-2, -2.0)), Some(sample(12, 12.0)));
    let points = [sample(2, 2.0), sample(4, f64::NAN), sample(8, 8.0)];
    let saved = points[..2]
        .iter()
        .copied()
        .fold(TwaState::new(context.opening()), TwaState::step);
    let result = points[2..]
        .iter()
        .copied()
        .fold(saved, TwaState::step)
        .finish(context.closing);
    // The line y = t over [0, 10], NaN skipped.
    assert_eq!(result, 5.0);
    assert_eq!(twa_bucket(context, &points), 5.0);
}

#[test]
fn an_average_of_the_largest_finite_value_stays_finite() {
    // The area overflows and the scaled one rounds the average up past the limit.
    let timestamps = [0, 1, 4_503_599_627_370_493, 9_007_199_254_740_993];
    for value in [f64::MAX, -f64::MAX] {
        let points = timestamps.map(|t| sample(t, value));
        let result = twa_bucket(bucket(0, timestamps[3], None, None), &points);
        assert_eq!(result, value);
    }
    // A line clipped inside the bucket, whose interpolated end overflows when unscaled.
    let closing = Some(sample(9_007_199_254_740_993, f64::MAX));
    let result = twa_bucket(
        bucket(0, 9_007_199_254_740_992, None, closing),
        &[sample(0, -1e308)],
    );
    assert!(
        result.is_finite() && result > 3.98e307 && result < 3.99e307,
        "{result}"
    );
}

#[test]
fn a_line_with_an_infinite_end_is_that_infinity_inside_a_clipped_bucket() {
    let inf = f64::INFINITY;
    // The line from 0 to 10 is clipped at 5, so a point inside it is interpolated.
    for (start, end, expected) in [
        (inf, inf, inf),
        (-inf, -inf, -inf),
        (inf, 1.0, inf),
        (1.0, -inf, -inf),
    ] {
        let closing = Some(sample(10, end));
        let result = twa_bucket(bucket(0, 5, None, closing), &[sample(0, start)]);
        assert_eq!(result, expected, "{start} to {end}");
        let gap = twa_bucket(bucket(2, 5, Some(sample(0, start)), closing), &[]);
        assert_eq!(gap, expected, "gap {start} to {end}");
    }
    let opposite = twa_bucket(
        bucket(0, 5, None, Some(sample(10, -inf))),
        &[sample(0, inf)],
    );
    assert!(opposite.is_nan(), "{opposite}");
}

#[test]
fn timestamp_subtraction_does_not_overflow() {
    let result = twa_bucket(
        bucket(i64::MIN, i64::MAX, None, None),
        &[sample(i64::MIN, 1.0), sample(i64::MAX, 3.0)],
    );
    assert_eq!(result, 2.0);
}

mod properties {
    use super::*;
    use proptest::prelude::*;

    /// A bucket `[start, start + width]` cut from one series the way the range engine
    /// cuts it: the last sample before it, the samples inside, the first sample after.
    #[derive(Debug, Clone)]
    struct Case {
        bucket: TwaBucket,
        inside: Vec<Sample>,
    }

    impl Case {
        fn real_values(&self) -> Vec<f64> {
            let edges = [self.bucket.incoming, self.bucket.closing];
            edges
                .into_iter()
                .flatten()
                .chain(self.inside.iter().copied())
                .map(|p| p.value)
                .filter(|v| !v.is_nan())
                .collect()
        }

        fn reversed(&self) -> Case {
            Case {
                bucket: bucket(
                    self.bucket.interval.start,
                    self.bucket.interval.end,
                    self.bucket.closing,
                    self.bucket.incoming,
                ),
                inside: self.inside.iter().rev().copied().collect(),
            }
        }

        fn map(&self, time: impl Fn(i64) -> i64, value: impl Fn(f64) -> f64) -> Case {
            let move_sample = |p: Sample| sample(time(p.timestamp), value(p.value));
            Case {
                bucket: bucket(
                    time(self.bucket.interval.start),
                    time(self.bucket.interval.end),
                    self.bucket.incoming.map(move_sample),
                    self.bucket.closing.map(move_sample),
                ),
                inside: self.inside.iter().copied().map(move_sample).collect(),
            }
        }

        fn value(&self) -> f64 {
            twa_bucket(self.bucket, &self.inside)
        }

        /// The earliest and latest timestamps the case names.
        fn span(&self) -> (i64, i64) {
            let interval = self.bucket.interval;
            let edges = [self.bucket.incoming, self.bucket.closing];
            let times = edges
                .into_iter()
                .flatten()
                .chain(self.inside.iter().copied());
            times.fold((interval.start, interval.end), |(low, high), p| {
                (low.min(p.timestamp), high.max(p.timestamp))
            })
        }
    }

    /// Any finite value, small integers (exact arithmetic), or NaN.
    fn value() -> BoxedStrategy<f64> {
        prop_oneof![
            4 => (-20i32..=20).prop_map(f64::from),
            4 => prop::num::f64::NORMAL | prop::num::f64::ZERO,
            1 => Just(f64::MAX),
            1 => Just(-f64::MAX),
            1 => Just(f64::NAN),
        ]
        .boxed()
    }

    /// Samples on a grid of up to 320 steps; a step of 2^54 ms makes segments longer than
    /// 2^53 ms, past which a duration is no longer an exact f64.
    fn case_from(values: BoxedStrategy<f64>) -> impl Strategy<Value = Case> {
        (
            prop::collection::btree_set(0i64..200, 0..12),
            0i64..200,
            0i64..120,
            prop_oneof![4 => Just(1i64), 1 => Just(1 << 20), 1 => Just(1 << 54)],
        )
            .prop_flat_map(move |(timestamps, start, width, step)| {
                let n = timestamps.len();
                (
                    Just(timestamps),
                    Just(start * step),
                    Just(width * step),
                    Just(step),
                    prop::collection::vec(values.clone(), n),
                )
            })
            .prop_map(|(timestamps, start, width, step, values)| {
                let end = start + width;
                let points: Vec<Sample> = timestamps
                    .into_iter()
                    .zip(values)
                    .map(|(t, v)| sample(t * step, v))
                    .collect();
                Case {
                    bucket: bucket(
                        start,
                        end,
                        points.iter().rev().find(|p| p.timestamp < start).copied(),
                        points.iter().find(|p| p.timestamp >= end).copied(),
                    ),
                    inside: points
                        .iter()
                        .filter(|p| start <= p.timestamp && p.timestamp < end)
                        .copied()
                        .collect(),
                }
            })
    }

    fn case() -> impl Strategy<Value = Case> {
        case_from(value())
    }

    /// Equal, or both finite and within a few rounding steps of the larger magnitude. The
    /// bound and constant contracts are exact in real arithmetic only: area / duration
    /// rounds, and the reference rounds the same way (a constant 0.1 averages to
    /// 0.10000000000000002 on both).
    fn close(a: f64, b: f64) -> bool {
        a == b
            || a.is_finite()
                && b.is_finite()
                && (a - b).abs() <= 8.0 * f64::EPSILON * a.abs().max(b.abs())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(5_000))]

        /// An average lies between the smallest and largest value it averages, so finite
        /// inputs give a finite result.
        #[test]
        fn result_is_within_the_contributing_values(case in case()) {
            let result = case.value();
            let values = case.real_values();
            if result.is_nan() {
                return Ok(());
            }
            prop_assert!(!values.is_empty(), "{case:?} -> {result}");
            let low = values.iter().copied().fold(f64::INFINITY, f64::min);
            let high = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
            prop_assert!(
                (low <= result || close(low, result)) && (result <= high || close(result, high)),
                "{case:?}: {result} outside [{low}, {high}]"
            );
        }

        /// A real sample inside the bucket is a value the bucket reports, so it has one.
        #[test]
        fn a_real_sample_inside_gives_a_value(case in case()) {
            let has_real = case.inside.iter().any(|p| !p.value.is_nan());
            prop_assert!(!has_real || !case.value().is_nan(), "{:?}", case);
        }

        /// A series that never changes has that value as its average.
        #[test]
        fn constant_series_gives_the_constant(
            case in case_from(Just(1.0).boxed()),
            constant in value().prop_filter("real", |v| !v.is_nan()),
        ) {
            let result = case.map(|t| t, |_| constant).value();
            prop_assert!(result.is_nan() || close(result, constant), "{case:?}: {result} != {constant}");
        }

        /// Feeding a bucket's samples to the calculation in reverse order changes only the
        /// order its segment areas are added in, an error that scales with the largest value,
        /// not with the average. The module's REVRANGE evaluates each bucket in time order,
        /// so its rows keep the forward bits (DIV-0073); this bounds the reversed sum.
        #[test]
        fn reverse_traversal_gives_the_same_value(case in case()) {
            let forward = case.value();
            let backward = case.reversed().value();
            let scale = case.real_values().iter().fold(0.0f64, |m, v| m.max(v.abs()));
            prop_assert!(
                forward == backward
                    || forward.is_nan() && backward.is_nan()
                    || (forward - backward).abs() <= 64.0 * f64::EPSILON * scale,
                "{case:?}: {forward} vs {backward}"
            );
        }

        /// Only distances between timestamps matter, including at the ends of the range.
        #[test]
        fn shifting_time_keeps_the_value(
            case in case(),
            to_top in any::<bool>(),
        ) {
            let (low, high) = case.span();
            let moved = |t: i64| if to_top { t + (i64::MAX - high) } else { (t - low) + i64::MIN };
            let shifted = case.map(moved, |v| v).value();
            prop_assert_eq!(case.value().to_bits(), shifted.to_bits());
        }

        /// Scaling every value by a power of two scales the average exactly, while
        /// the scaled values stay normal.
        #[test]
        fn scaling_by_a_power_of_two_scales_the_value(
            case in case_from(prop_oneof![
                4 => (-20i32..=20).prop_map(f64::from),
                4 => -1.0e3f64..1.0e3,
                1 => Just(f64::NAN),
            ].boxed()),
            exponent in prop_oneof![-1000i32..=-1, 1..=1000i32],
        ) {
            let factor = 2f64.powi(exponent);
            let scaled = case.map(|t| t, |v| v * factor).value();
            let expected = case.value() * factor;
            prop_assert!(
                scaled.to_bits() == expected.to_bits() || (scaled.is_nan() && expected.is_nan()),
                "{case:?} x 2^{exponent}: {scaled} vs {expected}"
            );
        }
    }
}
