//! The z-score functions, after the experimental Prometheus functions proposed
//! in prometheus/prometheus#20574 (where the median-based pair is spelled
//! `robust_zscore`; here it takes the name the literature gives it, the
//! *modified* z-score).
//!
//! * `zscore(v instant-vector)`: `(v - avg(v)) / stddev(v)`, each sample
//!   against the whole vector at that step.
//! * `zscore_over_time(v range-vector)`: the window's last sample against the
//!   window's mean and population standard deviation.
//! * `modified_zscore(v instant-vector)`:
//!   `(v - median(v)) / (1.4826 * MAD(v))`, with
//!   `MAD(v) = median(|v - median(v)|)`, which a few extreme values cannot drag
//!   the way they drag a mean and standard deviation.
//! * `modified_zscore_over_time(v range-vector)`: the same, of the window's
//!   last sample against the window.
//!
//! A zero spread (a constant input, one sample, or for the modified score a
//! majority of equal values) answers `NaN` rather than dividing by zero. Every
//! result drops `__name__`.
//!
//! The `_over_time` pair depend on one series' window alone, so they are
//! [`RollupKind`](super::rollup_functions::RollupKind)s and push down to the
//! shards. The instant pair compare each series against the whole vector, so
//! they are evaluated on the coordinator, and the filter push-down must not
//! narrow their argument (see `optimizer/filter_pushdown.rs`).
use crate::common::math::{kahan_mean_variance, quantile};
use crate::promql::functions::types::RollupWindow;
use crate::promql::functions::{PromQLArg, PromQLFunction};
use crate::promql::{EvalContext, EvalResult, ExprResult};
use promql_parser::parser::Function;
use promql_parser::parser::value::ValueType;

/// Scales the median absolute deviation into a consistent estimator of the
/// standard deviation for normally distributed data: `1 / Φ⁻¹(0.75)`, rounded
/// to four places as is conventional (and as Prometheus does). See Rousseeuw &
/// Croux (1993), "Alternatives to the median absolute deviation", and Leys et
/// al. (2013), "Detecting outliers: Do not use standard deviation around the
/// mean, use absolute deviation around the median".
const MAD_NORMAL_SCALE: f64 = 1.4826;

pub(super) const ZSCORE: &str = "zscore";
pub(super) const ZSCORE_OVER_TIME: &str = "zscore_over_time";
pub(super) const MODIFIED_ZSCORE: &str = "modified_zscore";
pub(super) const MODIFIED_ZSCORE_OVER_TIME: &str = "modified_zscore_over_time";

/// The parser-side declarations, all experimental and of one argument.
pub(super) fn parser_functions() -> Vec<Function> {
    let declare = |name, arg| Function::new(name, vec![arg], 0, ValueType::Vector, true);
    vec![
        declare(ZSCORE, ValueType::Vector),
        declare(ZSCORE_OVER_TIME, ValueType::Matrix),
        declare(MODIFIED_ZSCORE, ValueType::Vector),
        declare(MODIFIED_ZSCORE_OVER_TIME, ValueType::Matrix),
    ]
}

/// The mean and standard deviation of `values` as a `(center, scale)` pair, or
/// `None` when the spread is zero. `values` is non-empty.
fn mean_and_stddev(values: &mut [f64]) -> Option<(f64, f64)> {
    let (mean, variance) = kahan_mean_variance(values);
    (variance != 0.0).then(|| (mean, variance.sqrt()))
}

/// The median and scaled MAD of `values` as a `(center, scale)` pair, or `None`
/// when the MAD is zero. `values` is non-empty; it is reordered and
/// overwritten.
fn median_and_scaled_mad(values: &mut [f64]) -> Option<(f64, f64)> {
    let median = quantile(values, 0.5);
    for value in values.iter_mut() {
        *value = (*value - median).abs();
    }
    let mad = quantile(values, 0.5);
    (mad != 0.0).then_some((median, MAD_NORMAL_SCALE * mad))
}

/// `(value - center) / scale`, or `NaN` when there is no spread to measure by.
fn score(value: f64, center_scale: Option<(f64, f64)>) -> f64 {
    match center_scale {
        Some((center, scale)) => (value - center) / scale,
        None => f64::NAN,
    }
}

/// `zscore_over_time` over one window. Named so the local and pushed-down
/// paths reduce a window with the same function.
pub(in crate::promql) fn rollup_zscore(rfa: &RollupWindow, _param: Option<f64>) -> f64 {
    let last = *rfa.values.last().expect("a rollup window is never empty");
    let mut values = rfa.values.to_vec();
    score(last, mean_and_stddev(&mut values))
}

/// `modified_zscore_over_time` over one window; see [`rollup_zscore`].
pub(in crate::promql) fn rollup_modified_zscore(rfa: &RollupWindow, _param: Option<f64>) -> f64 {
    let last = *rfa.values.last().expect("a rollup window is never empty");
    let mut values = rfa.values.to_vec();
    score(last, median_and_scaled_mad(&mut values))
}

/// Score each sample of an instant vector against the whole vector, with
/// `center_scale` deriving the reference from a copy of its values.
fn score_vector(
    arg: PromQLArg,
    center_scale: fn(&mut [f64]) -> Option<(f64, f64)>,
) -> EvalResult<ExprResult> {
    let mut samples = arg.into_instant_vector()?;
    if samples.is_empty() {
        return Ok(ExprResult::InstantVector(samples));
    }
    let mut values: Vec<f64> = samples.iter().map(|s| s.value).collect();
    let reference = center_scale(&mut values);
    for sample in &mut samples {
        sample.value = score(sample.value, reference);
        sample.drop_name = true;
    }
    Ok(ExprResult::InstantVector(samples))
}

#[derive(Copy, Clone, Default)]
pub(in crate::promql) struct ZscoreFunction;

impl PromQLFunction for ZscoreFunction {
    fn apply(&self, arg: PromQLArg, _ctx: &EvalContext) -> EvalResult<ExprResult> {
        score_vector(arg, mean_and_stddev)
    }
}

#[derive(Copy, Clone, Default)]
pub(in crate::promql) struct ModifiedZscoreFunction;

impl PromQLFunction for ModifiedZscoreFunction {
    fn apply(&self, arg: PromQLArg, _ctx: &EvalContext) -> EvalResult<ExprResult> {
        score_vector(arg, median_and_scaled_mad)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::promql::{EvalLabels, EvalSample};

    fn window(values: &[f64]) -> f64 {
        let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| i * 1_000).collect();
        let rfa = RollupWindow {
            values,
            timestamps: &timestamps,
        };
        rollup_zscore(&rfa, None)
    }

    fn modified_window(values: &[f64]) -> f64 {
        let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| i * 1_000).collect();
        let rfa = RollupWindow {
            values,
            timestamps: &timestamps,
        };
        rollup_modified_zscore(&rfa, None)
    }

    fn vector(f: &dyn PromQLFunction, values: &[f64]) -> Vec<EvalSample> {
        let samples = values
            .iter()
            .enumerate()
            .map(|(i, &value)| EvalSample {
                timestamp_ms: 0,
                value,
                labels: EvalLabels::from_pairs(&[("__name__", "m"), ("n", &i.to_string())]),
                drop_name: false,
            })
            .collect();
        let ExprResult::InstantVector(out) = f
            .apply(PromQLArg::InstantVector(samples), &EvalContext::at(0))
            .unwrap()
        else {
            panic!("expected an instant vector");
        };
        out
    }

    #[test]
    fn zscore_over_time_scores_the_last_sample_against_its_window() {
        // mean 3, population variance 16.
        assert_eq!(window(&[1.0, 1.0, 1.0, 1.0, 11.0]), 2.0);
        assert_eq!(window(&[10.0, 10.0, 10.0, 10.0, 0.0]), -2.0);
        assert!(window(&[5.0, 5.0, 5.0]).is_nan());
        assert!(window(&[7.0]).is_nan());
        assert!(window(&[1.0, f64::NAN, 3.0]).is_nan());
    }

    #[test]
    fn modified_zscore_over_time_uses_median_and_scaled_mad() {
        // median 3, MAD 1.
        assert_eq!(
            modified_window(&[1.0, 2.0, 3.0, 4.0, 5.0]),
            2.0 / MAD_NORMAL_SCALE
        );
        // Unordered input, and the last sample is not the largest.
        assert_eq!(
            modified_window(&[5.0, 1.0, 4.0, 2.0, 3.0]),
            0.0 / MAD_NORMAL_SCALE
        );
        // A majority of equal values drives the MAD to zero.
        assert!(modified_window(&[1.0, 1.0, 1.0, 1.0, 100.0]).is_nan());
        assert!(modified_window(&[7.0]).is_nan());
    }

    #[test]
    fn instant_scores_compare_each_sample_with_the_whole_vector_and_drop_the_name() {
        let out = vector(&ZscoreFunction, &[4.0, 6.0]);
        assert_eq!(out.iter().map(|s| s.value).collect::<Vec<_>>(), [-1.0, 1.0]);
        assert!(out.iter().all(|s| s.drop_name));
        assert_eq!(out[1].labels.get("n"), Some("1"), "order and labels kept");

        let out = vector(&ModifiedZscoreFunction, &[3.0, 7.0]);
        let expected = 2.0 / (2.0 * MAD_NORMAL_SCALE);
        assert_eq!(
            out.iter().map(|s| s.value).collect::<Vec<_>>(),
            [-expected, expected]
        );
        assert!(out.iter().all(|s| s.drop_name));
    }

    #[test]
    fn instant_scores_answer_nan_without_spread_and_nothing_for_nothing() {
        for f in [
            &ZscoreFunction as &dyn PromQLFunction,
            &ModifiedZscoreFunction,
        ] {
            let out = vector(f, &[5.0, 5.0, 5.0]);
            assert_eq!(out.len(), 3);
            assert!(out.iter().all(|s| s.value.is_nan()));
            assert!(vector(f, &[7.0])[0].value.is_nan());
            assert!(vector(f, &[]).is_empty());
        }
    }
}
