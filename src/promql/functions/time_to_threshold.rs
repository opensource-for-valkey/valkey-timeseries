//! `time_to_threshold(v range-vector, threshold scalar)`
//!
//! Seconds from the evaluation time until a linear-regression extrapolation of
//! each series in `v` reaches `threshold`: the inverse of `predict_linear`. The
//! counterpart of the experimental Prometheus function proposed in
//! prometheus/prometheus#20575, and exactly
//! `(threshold - predict_linear(v, 0)) / deriv(v)`.
//!
//! * Positive answers are in the future; negative ones mean the fitted line
//!   already crossed `threshold` before the evaluation time.
//! * A zero slope never crosses, so the answer is `NaN`. A tiny non-zero slope
//!   gives a huge ETA, as the linear model says.
//! * Fewer than two samples in a window gives no answer for that series.
//!
//! Like `predict_linear`, it is relative to the evaluation timestamp, which
//! `@`/`offset` divorce from the window end, so it is never pushed down.
use crate::promql::common::math::sample_regression;
use crate::promql::functions::range_vector_functions::eval_range;
use crate::promql::functions::utils::{expect_scalar, two_args};
use crate::promql::functions::{PromQLArg, PromQLFunction};
use crate::promql::{EvalContext, EvalResult, ExprResult};
use promql_parser::parser::Function;
use promql_parser::parser::value::ValueType;

const NAME: &str = "time_to_threshold";

/// The parser-side declaration: a range vector and a scalar, both required.
pub(super) fn parser_function() -> Function {
    Function::new(
        NAME,
        vec![ValueType::Matrix, ValueType::Scalar],
        0,
        ValueType::Vector,
        true,
    )
}

#[derive(Copy, Clone)]
pub(in crate::promql) struct TimeToThresholdFunction;

impl PromQLFunction for TimeToThresholdFunction {
    fn apply_args(&self, args: Vec<PromQLArg>, ctx: &EvalContext) -> EvalResult<ExprResult> {
        let (range_arg, threshold_arg) = two_args(NAME, args)?;

        let series = range_arg.into_range_vector()?;
        let threshold = expect_scalar(threshold_arg, NAME, "threshold")?;

        let eval_time = ctx.evaluation_ts as f64 / 1_000f64;
        eval_range(ctx, series, |samples| {
            let (slope, intercept) = sample_regression(samples)?;
            if slope == 0.0 {
                return Some(f64::NAN);
            }
            // `sample_regression` measures x from the window's first sample.
            // Move the intercept to the evaluation time — the value
            // `predict_linear(v, 0)` answers — then solve
            // `slope * dt + intercept_now = threshold` for dt.
            let origin = samples.first()?.timestamp as f64 / 1_000f64;
            let value_now = slope * (eval_time - origin) + intercept;
            Some((threshold - value_now) / slope)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::TimeToThresholdFunction;
    use crate::common::Sample;
    use crate::promql::functions::{PromQLArg, PromQLFunction};
    use crate::promql::{EvalContext, EvalLabels, EvalSamples, ExprResult};

    fn eta(samples: &[(i64, f64)], at_ms: i64, threshold: f64) -> Vec<f64> {
        let series = EvalSamples {
            values: samples
                .iter()
                .map(|&(t, v)| Sample::new(t, v))
                .collect::<Vec<_>>()
                .into(),
            labels: EvalLabels::from_pairs(&[("job", "a")]),
            drop_name: false,
            range_ms: at_ms,
            range_end_ms: at_ms,
        };
        let ctx = EvalContext::at(at_ms);
        let result = TimeToThresholdFunction
            .apply_args(
                vec![
                    PromQLArg::RangeVector(vec![series]),
                    PromQLArg::Scalar(threshold),
                ],
                &ctx,
            )
            .unwrap();
        let ExprResult::InstantVector(samples) = result else {
            panic!("expected an instant vector");
        };
        samples.into_iter().map(|s| s.value).collect()
    }

    /// The ETA is measured from the evaluation time, not from the window's
    /// first or last sample.
    #[test]
    fn eta_is_relative_to_the_evaluation_time() {
        // One per second from 0 at t = 0 s.
        let ramp = [(0, 0.0), (10_000, 10.0), (20_000, 20.0)];
        assert_eq!(eta(&ramp, 20_000, 30.0), vec![10.0]);
        assert_eq!(eta(&ramp, 30_000, 30.0), vec![0.0]);
        assert_eq!(eta(&ramp, 20_000, 0.0), vec![-20.0]);
    }

    #[test]
    fn a_flat_window_never_crosses_and_one_sample_answers_nothing() {
        let flat = eta(&[(0, 5.0), (10_000, 5.0)], 10_000, 0.0);
        assert_eq!(flat.len(), 1);
        assert!(flat[0].is_nan());
        // Even a threshold equal to the flat value: the line does not cross it.
        assert!(eta(&[(0, 5.0), (10_000, 5.0)], 10_000, 5.0)[0].is_nan());
        assert!(eta(&[(0, 5.0)], 10_000, 0.0).is_empty());
    }

    #[test]
    fn a_nan_sample_or_threshold_gives_nan() {
        assert!(eta(&[(0, 1.0), (10_000, f64::NAN)], 10_000, 0.0)[0].is_nan());
        assert!(eta(&[(0, 1.0), (10_000, 2.0)], 10_000, f64::NAN)[0].is_nan());
    }
}
