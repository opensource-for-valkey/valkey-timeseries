//! VictoriaMetrics' MetricsQL rollups that compare each sample in the window
//! with a threshold:
//!
//! * `share_gt_over_time(v range-vector, gt scalar)` — the share, in `[0, 1]`,
//!   of the samples greater than `gt`. `share_gt_over_time(up[24h], 0)` is the
//!   fraction of the last day a target was up — an availability SLI.
//! * `share_le_over_time(v range-vector, le scalar)` — the share of the samples
//!   less than or equal to `le`: the complement of `share_gt_over_time` for
//!   samples that are not `NaN`.
//! * `count_gt_over_time(v range-vector, gt scalar)` — the number of samples
//!   greater than `gt`.
//!
//! The comparisons are IEEE's, so a `NaN` sample satisfies none of them: it
//! counts towards a share's denominator but never towards its numerator. A
//! `NaN` threshold is satisfied by nothing, so every answer is `0`, as
//! MetricsQL answers.
//!
//! Each answer depends on one series' window alone, so each is a
//! [`RollupKind`](super::rollup_functions::RollupKind) and pushes down to the
//! shards, the threshold travelling as the grid's scalar parameter.
use crate::promql::functions::RollupKind;
use crate::promql::functions::rollup_functions::eval_rollup;
use crate::promql::functions::types::{
    FunctionCallContext, PromQLArg, PromQLFunction, RollupWindow,
};
use crate::promql::functions::utils::{expect_range_vector, expect_scalar, two_args};
use crate::promql::{EvalResult, ExprResult};
use promql_parser::parser::Function;
use promql_parser::parser::value::ValueType;

/// The parser-side declarations: a range vector and a scalar, both required.
pub(super) fn parser_functions() -> Vec<Function> {
    [
        ShareGtOverTimeFunction::NAME,
        ShareLeOverTimeFunction::NAME,
        CountGtOverTimeFunction::NAME,
    ]
    .into_iter()
    .map(|name| {
        Function::new(
            name,
            vec![ValueType::Matrix, ValueType::Scalar],
            0,
            ValueType::Vector,
            true,
        )
    })
    .collect()
}

/// A threshold rollup's function: `$name(range, $param)`, evaluated as
/// `$kind`.
macro_rules! threshold_function {
    ( $type_name: ident, $name: literal, $param: literal, $kind: ident ) => {
        #[derive(Copy, Clone)]
        pub(in crate::promql) struct $type_name;

        impl $type_name {
            const NAME: &'static str = $name;
        }

        impl PromQLFunction for $type_name {
            fn apply_call(
                &self,
                args: Vec<PromQLArg>,
                ctx: &FunctionCallContext,
            ) -> EvalResult<ExprResult> {
                let (range_arg, threshold_arg) = two_args(Self::NAME, args)?;
                let range = expect_range_vector(range_arg, Self::NAME)?;
                let threshold = expect_scalar(threshold_arg, Self::NAME, $param)?;
                eval_rollup(ctx, RollupKind::$kind, range, Some(threshold), None)
            }
        }
    };
}

threshold_function!(
    ShareGtOverTimeFunction,
    "share_gt_over_time",
    "gt",
    ShareGtOverTime
);
threshold_function!(
    ShareLeOverTimeFunction,
    "share_le_over_time",
    "le",
    ShareLeOverTime
);
threshold_function!(
    CountGtOverTimeFunction,
    "count_gt_over_time",
    "gt",
    CountGtOverTime
);

/// How many of the window's values satisfy `pred`.
fn count_matching(window: &RollupWindow, pred: impl Fn(f64) -> bool) -> f64 {
    window.values.iter().filter(|&&value| pred(value)).count() as f64
}

/// The share of the window's values that satisfy `pred`.
fn share_matching(window: &RollupWindow, pred: impl Fn(f64) -> bool) -> f64 {
    count_matching(window, pred) / window.values.len() as f64
}

// The reductions below are named rather than inline so the pushed-down path
// reduces a window with the very same function the local path runs. A request
// without a threshold never reaches one — `RollupKind::check_params` refuses
// it — but if it did, NaN says "no meaningful answer" without panicking the
// server.

/// `share_gt_over_time` over one window.
pub(in crate::promql) fn rollup_share_gt(window: &RollupWindow, gt: Option<f64>) -> f64 {
    let Some(gt) = gt else {
        return f64::NAN;
    };
    share_matching(window, |value| value > gt)
}

/// `share_le_over_time` over one window.
pub(in crate::promql) fn rollup_share_le(window: &RollupWindow, le: Option<f64>) -> f64 {
    let Some(le) = le else {
        return f64::NAN;
    };
    share_matching(window, |value| value <= le)
}

/// `count_gt_over_time` over one window.
pub(in crate::promql) fn rollup_count_gt(window: &RollupWindow, gt: Option<f64>) -> f64 {
    let Some(gt) = gt else {
        return f64::NAN;
    };
    count_matching(window, |value| value > gt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::Timestamp;

    type Rollup = fn(&RollupWindow, Option<f64>) -> f64;

    fn apply(rollup: Rollup, values: &[f64], threshold: Option<f64>) -> f64 {
        let timestamps: Vec<Timestamp> = (0..values.len() as i64).map(|i| i * 10_000).collect();
        rollup(
            &RollupWindow {
                values,
                timestamps: &timestamps,
            },
            threshold,
        )
    }

    fn share_gt(values: &[f64], gt: f64) -> f64 {
        apply(rollup_share_gt, values, Some(gt))
    }

    fn share_le(values: &[f64], le: f64) -> f64 {
        apply(rollup_share_le, values, Some(le))
    }

    fn count_gt(values: &[f64], gt: f64) -> f64 {
        apply(rollup_count_gt, values, Some(gt))
    }

    #[test]
    fn answers_the_fraction_or_count_past_the_threshold() {
        assert_eq!(share_gt(&[1.0, 0.0, 1.0, 1.0], 0.0), 0.75);
        assert_eq!(share_gt(&[5.0, 10.0, 15.0, 20.0, 25.0], 12.0), 0.6);
        assert_eq!(share_le(&[5.0, 10.0, 15.0, 20.0, 25.0], 12.0), 0.4);
        assert_eq!(count_gt(&[5.0, 10.0, 15.0, 20.0, 25.0], 12.0), 3.0);
    }

    /// `gt` is strict and `le` inclusive, so a sample on the threshold counts
    /// for `share_le` alone.
    #[test]
    fn threshold_belongs_to_le() {
        assert_eq!(share_gt(&[3.0, 3.0], 3.0), 0.0);
        assert_eq!(share_gt(&[3.0, 3.5], 3.0), 0.5);
        assert_eq!(share_le(&[3.0, 3.0], 3.0), 1.0);
        assert_eq!(share_le(&[3.0, 3.5], 3.0), 0.5);
        assert_eq!(count_gt(&[3.0, 3.0, 3.5], 3.0), 1.0);
    }

    #[test]
    fn shares_span_zero_to_one() {
        assert_eq!(share_gt(&[1.0, 2.0, 3.0], 10.0), 0.0);
        assert_eq!(share_gt(&[1.0, 2.0, 3.0], -10.0), 1.0);
        assert_eq!(share_le(&[1.0, 2.0, 3.0], -10.0), 0.0);
        assert_eq!(share_le(&[1.0, 2.0, 3.0], 10.0), 1.0);
        assert_eq!(count_gt(&[1.0, 2.0, 3.0], 10.0), 0.0);
        assert_eq!(count_gt(&[1.0, 2.0, 3.0], -10.0), 3.0);
    }

    #[test]
    fn infinities_compare_as_ieee_says() {
        assert_eq!(share_gt(&[f64::INFINITY, 1.0], 1e308), 0.5);
        assert_eq!(share_gt(&[f64::INFINITY, 1.0], f64::INFINITY), 0.0);
        assert_eq!(share_gt(&[f64::NEG_INFINITY, 1.0], f64::NEG_INFINITY), 0.5);
        assert_eq!(share_le(&[f64::INFINITY, 1.0], f64::INFINITY), 1.0);
        assert_eq!(share_le(&[f64::NEG_INFINITY, 1.0], f64::NEG_INFINITY), 0.5);
        assert_eq!(count_gt(&[f64::INFINITY, 1.0], 1e308), 1.0);
    }

    /// A NaN sample is one of the window's samples but satisfies no
    /// comparison, so `share_gt + share_le` falls short of 1.
    #[test]
    fn nan_sample_satisfies_nothing() {
        let values = [f64::NAN, 2.0, 3.0, f64::NAN];
        assert_eq!(share_gt(&values, 2.0), 0.25);
        assert_eq!(share_le(&values, 2.0), 0.25);
        assert_eq!(count_gt(&values, 1.0), 2.0);
        assert_eq!(share_gt(&[f64::NAN], 1.0), 0.0);
        assert_eq!(share_le(&[f64::NAN], 1.0), 0.0);
        assert_eq!(count_gt(&[f64::NAN], 1.0), 0.0);
    }

    #[test]
    fn nan_threshold_answers_zero() {
        assert_eq!(share_gt(&[1.0, 2.0, 3.0], f64::NAN), 0.0);
        assert_eq!(share_le(&[1.0, 2.0, 3.0], f64::NAN), 0.0);
        assert_eq!(count_gt(&[1.0, 2.0, 3.0], f64::NAN), 0.0);
    }

    #[test]
    fn missing_threshold_is_nan() {
        for rollup in [rollup_share_gt, rollup_share_le, rollup_count_gt] {
            assert!(apply(rollup, &[1.0], None).is_nan());
        }
    }
}
