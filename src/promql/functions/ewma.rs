//! `ewma_over_time(v range-vector, alpha scalar)`
//!
//! The exponentially-weighted moving average of each series' window, after
//! the experimental Prometheus function proposed in
//! prometheus/prometheus#20573:
//!
//! ```text
//! s[0] = x[0]
//! s[i] = alpha * x[i] + (1 - alpha) * s[i-1]
//! ```
//!
//! * A higher `alpha` follows the latest samples more closely; a lower one
//!   smooths more. `alpha = 1` answers the window's last sample.
//! * `alpha` outside `(0, 1]`, or `NaN`, answers `NaN` for every series with
//!   samples. Prometheus adds a warning, which this engine has no way to report.
//! * A `NaN` sample makes the rest of the window `NaN`, as in Prometheus.
//!
//! The answer depends on one series' window alone, so it is a
//! [`RollupKind`](super::rollup_functions::RollupKind) and pushes down to the
//! shards, `alpha` travelling as the grid's scalar parameter.
use crate::promql::functions::RollupKind;
use crate::promql::functions::rollup_functions::eval_rollup;
use crate::promql::functions::types::{
    FunctionCallContext, PromQLArg, PromQLFunction, RollupWindow,
};
use crate::promql::functions::utils::{expect_range_vector, expect_scalar, two_args};
use crate::promql::{EvalResult, ExprResult};
use promql_parser::parser::Function;
use promql_parser::parser::value::ValueType;

const NAME: &str = "ewma_over_time";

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

/// Whether `alpha` is a smoothing factor: in `(0, 1]`, which also refuses NaN.
pub(in crate::promql) fn is_valid_alpha(alpha: f64) -> bool {
    alpha > 0.0 && alpha <= 1.0
}

#[derive(Copy, Clone)]
pub(in crate::promql) struct EwmaOverTimeFunction;

impl PromQLFunction for EwmaOverTimeFunction {
    fn apply_call(
        &self,
        args: Vec<PromQLArg>,
        ctx: &FunctionCallContext,
    ) -> EvalResult<ExprResult> {
        let (range_arg, alpha_arg) = two_args(NAME, args)?;
        let range = expect_range_vector(range_arg, NAME)?;
        let alpha = expect_scalar(alpha_arg, NAME, "alpha")?;

        eval_rollup(ctx, RollupKind::EwmaOverTime, range, Some(alpha), None)
    }
}

/// `ewma_over_time` over one window. Named rather than inline so the
/// pushed-down path reduces a window with the very same function the local
/// path runs.
///
/// The recurrence is Prometheus' own `alpha * x + (1 - alpha) * s`, not the
/// update form `s + alpha * (x - s)`, so answers agree with the reference to
/// the bit, and `alpha = 1` answers the last sample exactly.
pub(in crate::promql) fn rollup_ewma(window: &RollupWindow, alpha: Option<f64>) -> f64 {
    let alpha = alpha.unwrap_or(f64::NAN);
    if !is_valid_alpha(alpha) {
        return f64::NAN;
    }
    let (&first, rest) = window
        .values
        .split_first()
        .expect("a rollup window is never empty");
    rest.iter()
        .fold(first, |s, &x| alpha * x + (1.0 - alpha) * s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::Timestamp;

    fn ewma(values: &[f64], alpha: f64) -> f64 {
        let timestamps: Vec<Timestamp> = (0..values.len() as i64).map(|i| i * 10_000).collect();
        rollup_ewma(
            &RollupWindow {
                values,
                timestamps: &timestamps,
            },
            Some(alpha),
        )
    }

    #[test]
    fn follows_the_recurrence() {
        // s = 10, 15, 15, 20, 19.
        assert_eq!(ewma(&[10.0, 20.0, 15.0, 25.0, 18.0], 0.5), 19.0);
    }

    #[test]
    fn alpha_one_answers_the_last_sample() {
        assert_eq!(ewma(&[1e20, 1.0], 1.0), 1.0);
        assert_eq!(ewma(&[10.0, 20.0, 15.0, 25.0, 18.0], 1.0), 18.0);
    }

    #[test]
    fn single_sample_answers_itself() {
        assert_eq!(ewma(&[42.0], 0.3), 42.0);
    }

    #[test]
    fn alpha_outside_the_unit_interval_is_nan() {
        for alpha in [0.0, -0.1, 1.5, f64::NAN, f64::INFINITY] {
            assert!(ewma(&[1.0, 2.0, 3.0], alpha).is_nan(), "{alpha}");
            assert!(!is_valid_alpha(alpha), "{alpha}");
        }
        assert!(
            rollup_ewma(
                &RollupWindow {
                    values: &[1.0],
                    timestamps: &[0],
                },
                None,
            )
            .is_nan()
        );
    }

    #[test]
    fn nan_sample_poisons_the_rest_of_the_window() {
        assert!(ewma(&[1.0, f64::NAN, 3.0], 0.5).is_nan());
    }
}
