//! `share_gt_over_time(v range-vector, gt scalar)`
//!
//! From VictoriaMetrics' MetricsQL: the share, in `[0, 1]`, of each series'
//! samples in the window that are greater than `gt`. `share_gt_over_time(up[24h], 0)`
//! is the fraction of the last day a target was up — an availability SLI.
//!
//! * The comparison is strict: a sample equal to `gt` does not count.
//! * A `NaN` sample is never greater than `gt`, so it counts towards the
//!   window's samples but never towards the share.
//! * A `NaN` `gt` is greater than nothing, so the answer is `0` for every series
//!   with samples, as MetricsQL answers.
//!
//! The answer depends on one series' window alone, so it is a
//! [`RollupKind`](super::rollup_functions::RollupKind) and pushes down to the
//! shards, `gt` travelling as the grid's scalar parameter.
use crate::promql::functions::RollupKind;
use crate::promql::functions::rollup_functions::eval_rollup;
use crate::promql::functions::types::{
    FunctionCallContext, PromQLArg, PromQLFunction, RollupWindow,
};
use crate::promql::functions::utils::{expect_range_vector, expect_scalar, two_args};
use crate::promql::{EvalResult, ExprResult};
use promql_parser::parser::Function;
use promql_parser::parser::value::ValueType;

const GT_NAME: &str = "share_gt_over_time";

/// The parser-side declaration: a range vector and a scalar, both required.
pub(super) fn gt_parser_function() -> Function {
    Function::new(
        GT_NAME,
        vec![ValueType::Matrix, ValueType::Scalar],
        0,
        ValueType::Vector,
        true,
    )
}

#[derive(Copy, Clone)]
pub(in crate::promql) struct ShareGtOverTimeFunction;

impl PromQLFunction for ShareGtOverTimeFunction {
    fn apply_call(
        &self,
        args: Vec<PromQLArg>,
        ctx: &FunctionCallContext,
    ) -> EvalResult<ExprResult> {
        let (range_arg, gt_arg) = two_args(GT_NAME, args)?;
        let range = expect_range_vector(range_arg, GT_NAME)?;
        let gt = expect_scalar(gt_arg, GT_NAME, "gt")?;

        eval_rollup(ctx, RollupKind::ShareGtOverTime, range, Some(gt), None)
    }
}

/// `share_gt_over_time` over one window. Named rather than inline so the
/// pushed-down path reduces a window with the very same function the local
/// path runs.
///
/// A request without a `gt` never reaches it — `RollupKind::check_params`
/// refuses one — but if it did, NaN says "no meaningful answer" without
/// panicking the server.
pub(in crate::promql) fn rollup_share_gt(window: &RollupWindow, gt: Option<f64>) -> f64 {
    let Some(gt) = gt else {
        return f64::NAN;
    };
    // IEEE `>`: false for a NaN on either side.
    let above = window.values.iter().filter(|&&value| value > gt).count();
    above as f64 / window.values.len() as f64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::Timestamp;

    fn share_gt(values: &[f64], gt: f64) -> f64 {
        let timestamps: Vec<Timestamp> = (0..values.len() as i64).map(|i| i * 10_000).collect();
        rollup_share_gt(
            &RollupWindow {
                values,
                timestamps: &timestamps,
            },
            Some(gt),
        )
    }

    #[test]
    fn answers_the_fraction_above_the_threshold() {
        assert_eq!(share_gt(&[1.0, 0.0, 1.0, 1.0], 0.0), 0.75);
        assert_eq!(share_gt(&[5.0, 10.0, 15.0, 20.0, 25.0], 12.0), 0.6);
    }

    #[test]
    fn comparison_is_strict() {
        assert_eq!(share_gt(&[3.0, 3.0], 3.0), 0.0);
        assert_eq!(share_gt(&[3.0, 3.5], 3.0), 0.5);
    }

    #[test]
    fn spans_zero_to_one() {
        assert_eq!(share_gt(&[1.0, 2.0, 3.0], 10.0), 0.0);
        assert_eq!(share_gt(&[1.0, 2.0, 3.0], -10.0), 1.0);
        assert_eq!(share_gt(&[42.0], 41.0), 1.0);
    }

    #[test]
    fn infinities_compare_as_ieee_says() {
        assert_eq!(share_gt(&[f64::INFINITY, 1.0], 1e308), 0.5);
        assert_eq!(share_gt(&[f64::INFINITY, 1.0], f64::INFINITY), 0.0);
        assert_eq!(share_gt(&[f64::NEG_INFINITY, 1.0], f64::NEG_INFINITY), 0.5);
    }

    /// A NaN sample is one of the window's samples but never above `gt`.
    #[test]
    fn nan_sample_counts_only_in_the_denominator() {
        assert_eq!(share_gt(&[f64::NAN, 2.0, 3.0, f64::NAN], 1.0), 0.5);
        assert_eq!(share_gt(&[f64::NAN], 1.0), 0.0);
    }

    #[test]
    fn nan_threshold_answers_zero() {
        assert_eq!(share_gt(&[1.0, 2.0, 3.0], f64::NAN), 0.0);
    }

    #[test]
    fn missing_threshold_is_nan() {
        assert!(
            rollup_share_gt(
                &RollupWindow {
                    values: &[1.0],
                    timestamps: &[0],
                },
                None,
            )
            .is_nan()
        );
    }
}
