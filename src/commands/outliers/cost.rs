//! How much work a `TS.OUTLIERS` request is, before its samples are read.
//!
//! A rough cost in microseconds, used only to choose where the request runs. It is calculated
//! from the method, its options and the seasonality, because those move the work by orders of
//! magnitude for the same sample count.

use crate::analysis::outliers::{
    AnomalyDetectionMethodOptions, AnomalyOptions, MIN_DETECTION_SAMPLES, RCF_DEFAULT_NUM_TREES,
    RCF_DEFAULT_SAMPLE_SIZE, effective_max_outliers,
};
use crate::analysis::seasonality::{MAX_SEASONALITY_PERIODS, Seasonality};

/// A request estimated above this runs on the analysis lane rather than the main thread.
pub(crate) const INLINE_COST_BUDGET_MICROS: u64 = 1_000;

/// Microseconds to decode one stored sample: the compressed chunks decode at 5–9 ns a sample.
const READ_MICROS_PER_SAMPLE: f64 = 1.0 / 150.0;

/// Microseconds per sample of a request that reads, analyzes and answers the same samples,
/// decoding included.
const LINEAR_MICROS_PER_SAMPLE: f64 = 1.0 / 5.0;

/// The estimated cost of reading `stored` samples and running `options` over the `analyzed`
/// ones they make: a linear base for each, plus what the method and the seasonal decomposition
/// add. The two counts differ once the read filters or buckets the stored samples; when they
/// are equal the base is the same `n / 5` it always was.
///
/// Calculated in `f64` so the largest options on the largest range saturate instead of
/// overflowing.
pub(crate) fn estimated_cost_micros(
    stored: usize,
    analyzed: usize,
    options: &AnomalyOptions,
) -> u64 {
    let n = analyzed as f64;
    let read = stored as f64 * READ_MICROS_PER_SAMPLE;
    let base = n * (LINEAR_MICROS_PER_SAMPLE - READ_MICROS_PER_SAMPLE);
    let cost = read + base + method_cost(analyzed, options) + seasonality_cost(n, options);
    cost as u64
}

fn method_cost(samples: usize, options: &AnomalyOptions) -> f64 {
    let n = samples as f64;
    match &options.options {
        AnomalyDetectionMethodOptions::Esd(esd) => {
            let explicit = esd.as_ref().and_then(|esd| esd.max_outliers);
            let k = effective_max_outliers(samples, explicit) as f64;
            let log_n = n.log2().max(1.0);
            // One sort, then each step: a Student-t quantile refined from the last step's
            // (~0.5 µs) and a fit that is O(log n), or O(log² n) once rounding ties move the
            // window to its tree. Fitted to `outliers_esd_plateaus/rounding_ties`, the worst
            // case, with 2-4x headroom over `outliers/esd_*`.
            n * log_n / 400.0 + k * (1.0 + log_n * log_n / 50.0)
        }
        AnomalyDetectionMethodOptions::Rcf(rcf) => {
            // Detection refuses this range before it builds a forest.
            if samples < MIN_DETECTION_SAMPLES {
                return 0.0;
            }
            let trees = rcf.num_trees.unwrap_or(RCF_DEFAULT_NUM_TREES) as f64;
            let sample_size = rcf.sample_size.unwrap_or(RCF_DEFAULT_SAMPLE_SIZE) as f64;
            let shingle = rcf.shingle_size.unwrap_or(1) as f64;
            // Building and dropping the forest, paid once whatever the range. Fitted to the
            // `outliers_rcf_forest` bench; each tree has a fixed part as well as its capacity,
            // so this is not purely `trees * sample_size`. A shingle adds little here, and a
            // shingled range has at least `shingle` samples, so the term below covers it.
            let forest = trees * (3.0 + sample_size / 150.0);
            forest + n * trees * shingle * sample_size.log2() / 10.0
        }
        _ => 0.0,
    }
}

fn seasonality_cost(n: f64, options: &AnomalyOptions) -> f64 {
    let mstl = |periods: usize| n * n * periods as f64 / 50.0;
    match &options.seasonality {
        None => 0.0,
        Some(Seasonality::Auto) => mstl(MAX_SEASONALITY_PERIODS),
        Some(Seasonality::Periods(periods)) => match periods.as_slice() {
            [period] => n * *period as f64 / 10.0,
            periods => mstl(periods.len()),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis::outliers::{
        AnomalyDetectionMethodOptions, AnomalyOptions, ESD_MAX_ITERATIONS, ESDOutlierOptions,
        RCFOptions,
    };
    use crate::analysis::seasonality::Seasonality;

    /// A request that analyzes exactly the samples it reads, as every request did before
    /// the range options.
    fn estimated_cost_micros(samples: usize, options: &AnomalyOptions) -> u64 {
        super::estimated_cost_micros(samples, samples, options)
    }

    /// Splitting the base into a read and an analysis share leaves a plain read where it was.
    #[test]
    fn the_base_is_unchanged_when_every_stored_sample_is_analyzed() {
        let z = AnomalyOptions::default();
        for n in [0, 1, 1_000, 5_000, 6_000, 1_000_000] {
            let old = (n as f64 / 5.0) as u64;
            let new = estimated_cost_micros(n, &z);
            assert!(old.abs_diff(new) <= 1, "{n}: {old} vs {new}");
        }
    }

    /// A long range in coarse buckets is a large read and a small detection: the read alone
    /// can send it off the main thread.
    #[test]
    fn a_large_read_into_few_buckets_is_charged_for_the_read() {
        let z = AnomalyOptions::default();
        let bucketed = super::estimated_cost_micros(1_000_000, 1_000, &z);
        assert!(bucketed > INLINE_COST_BUDGET_MICROS, "{bucketed}");
        assert!(bucketed < estimated_cost_micros(1_000_000, &z));
        // A short read into few buckets stays inline.
        assert!(super::estimated_cost_micros(50_000, 100, &z) <= INLINE_COST_BUDGET_MICROS);
    }

    fn esd_default() -> AnomalyOptions {
        AnomalyOptions {
            options: AnomalyDetectionMethodOptions::Esd(None),
            ..Default::default()
        }
    }

    fn rcf_default() -> AnomalyOptions {
        AnomalyOptions {
            options: AnomalyDetectionMethodOptions::Rcf(RCFOptions::default()),
            ..Default::default()
        }
    }

    #[test]
    fn cheap_methods_keep_the_five_thousand_sample_threshold() {
        let z = AnomalyOptions::default();
        assert!(estimated_cost_micros(5_000, &z) <= INLINE_COST_BUDGET_MICROS);
        assert!(estimated_cost_micros(6_000, &z) > INLINE_COST_BUDGET_MICROS);
    }

    #[test]
    fn two_period_seasonality_goes_to_the_lane_well_below_five_thousand() {
        let o = AnomalyOptions {
            seasonality: Some(Seasonality::Periods(vec![24, 168])),
            ..Default::default()
        };
        assert!(estimated_cost_micros(500, &o) > INLINE_COST_BUDGET_MICROS);
    }

    fn esd(max_outliers: Option<usize>) -> AnomalyOptions {
        AnomalyOptions {
            options: AnomalyDetectionMethodOptions::Esd(Some(ESDOutlierOptions {
                max_outliers,
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    #[test]
    fn rcf_leaves_the_main_thread_early() {
        assert!(estimated_cost_micros(200, &rcf_default()) > INLINE_COST_BUDGET_MICROS);
    }

    /// ESD sorts once, so its steps no longer scale with the range: the default (about
    /// 0.08 ms measured on 1,000 samples) stays inline, while the full step cap does not.
    #[test]
    fn esd_stays_inline_on_a_short_range() {
        assert_eq!(
            estimated_cost_micros(1_000, &esd_default()),
            estimated_cost_micros(1_000, &esd(None))
        );
        assert!(estimated_cost_micros(1_000, &esd_default()) <= INLINE_COST_BUDGET_MICROS);
        assert!(estimated_cost_micros(5_000, &esd_default()) > INLINE_COST_BUDGET_MICROS);
        let capped = esd(Some(ESD_MAX_ITERATIONS));
        assert!(estimated_cost_micros(1_000, &capped) > INLINE_COST_BUDGET_MICROS);
    }

    fn rcf(samples: usize, num_trees: usize, sample_size: usize) -> u64 {
        let options = AnomalyOptions {
            options: AnomalyDetectionMethodOptions::Rcf(RCFOptions {
                num_trees: Some(num_trees),
                sample_size: Some(sample_size),
                ..Default::default()
            }),
            ..Default::default()
        };
        estimated_cost_micros(samples, &options)
    }

    /// Three samples, the fewest detection accepts, spend almost everything on the forest.
    /// 256 trees of 4096 took 8.1 ms and used to be estimated at 922 µs, inline.
    #[test]
    fn a_short_range_through_a_large_forest_leaves_the_main_thread() {
        assert!(rcf(3, 256, 4096) > 5_000, "{}", rcf(3, 256, 4096));
        assert!(rcf(3, 512, 256) > INLINE_COST_BUDGET_MICROS);
        assert!(rcf(3, 100, 4096) > INLINE_COST_BUDGET_MICROS);
    }

    /// The default forest takes about 430 µs on three samples, so it may stay inline there.
    #[test]
    fn a_short_range_through_a_small_forest_stays_inline() {
        assert!(estimated_cost_micros(3, &rcf_default()) <= INLINE_COST_BUDGET_MICROS);
        assert!(rcf(3, 1, 4096) <= INLINE_COST_BUDGET_MICROS);
        assert!(rcf(3, 1, 3) <= INLINE_COST_BUDGET_MICROS);
    }

    /// Detection refuses fewer than three samples before it builds anything, so a large
    /// forest over an empty range costs nothing and must not take a lane slot.
    #[test]
    fn a_range_too_short_to_detect_builds_no_forest() {
        for samples in [0, 1, 2] {
            assert!(rcf(samples, 512, 4096) <= INLINE_COST_BUDGET_MICROS);
        }
    }

    #[test]
    fn auto_seasonality_counts_as_the_most_periods_allowed() {
        let auto = AnomalyOptions {
            seasonality: Some(Seasonality::Auto),
            ..Default::default()
        };
        let four = AnomalyOptions {
            seasonality: Some(Seasonality::Periods(vec![2, 3, 5, 7])),
            ..Default::default()
        };
        assert_eq!(
            estimated_cost_micros(1_000, &auto),
            estimated_cost_micros(1_000, &four)
        );
    }

    #[test]
    fn one_period_costs_by_its_length() {
        let stl = |p| AnomalyOptions {
            seasonality: Some(Seasonality::Periods(vec![p])),
            ..Default::default()
        };
        // 1,000 / 5 + 1,000 * 24 / 10
        assert_eq!(estimated_cost_micros(1_000, &stl(24)), 2_600);
        assert_eq!(estimated_cost_micros(1_000, &stl(168)), 17_000);
    }

    #[test]
    fn empty_and_huge_ranges_do_not_overflow() {
        assert_eq!(estimated_cost_micros(0, &esd_default()), 0);
        assert_eq!(estimated_cost_micros(1, &AnomalyOptions::default()), 0);
        let auto_rcf = AnomalyOptions {
            seasonality: Some(Seasonality::Auto),
            ..rcf_default()
        };
        assert!(estimated_cost_micros(usize::MAX, &auto_rcf) > INLINE_COST_BUDGET_MICROS);
    }
}
