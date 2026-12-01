use crate::promql::functions::correlation::CorrelationOverTimeFunction;
use crate::promql::functions::date_functions::{
    DayOfMonthFunction, DayOfWeekFunction, DayOfYearFunction, DaysInMonthFunction, HourFunction,
    MinuteFunction, MonthFunction, TimeFunction, TimestampFunction, YearFunction,
};
use crate::promql::functions::ewma::EwmaOverTimeFunction;
use crate::promql::functions::histogram::{
    HistogramAvgFunction, HistogramFractionFunctions, HistogramQuantileFunction,
    HistogramQuantilesFunction, HistogramStddevFunction, HistogramStdvarFunction,
};
use crate::promql::functions::holt_winters::{
    DoubleExponentialSmoothingFunction, HoltWintersFunction,
};
use crate::promql::functions::integral::IntegralFunction;
use crate::promql::functions::labels::{LabelJoinFunction, LabelReplaceFunction};
use crate::promql::functions::math_functions::{
    AbsFunction, AcosFunction, AcoshFunction, AsinFunction, AsinhFunction, AtanFunction,
    AtanhFunction, CeilFunction, ClampFunction, ClampMaxFunction, ClampMinFunction, CosFunction,
    CoshFunction, DegFunction, ExpFunction, FloorFunction, LnFunction, Log2Function, Log10Function,
    MaxOfFunction, MinOfFunction, PiFunction, RadFunction, RoundFunction, SgnFunction, SinFunction,
    SinhFunction, SqrtFunction, TanFunction, TanhFunction,
};
use crate::promql::functions::predict_linear::PredictLinearFunction;
use crate::promql::functions::rollup_functions::{
    AbsentOverTimeFunction, AvgOverTimeFunction, ChangesFunction, CountOverTimeFunction,
    DeltaFunction, DerivFunction, FirstOverTimeFunction, IDeltaFunction, IRateFunction,
    IncreaseFunction, LastOverTimeFunction, MadOverTimeFunction, MaxOverTimeFunction,
    MinOverTimeFunction, ModifiedZscoreOverTimeFunction, PresentOverTimeFunction,
    QuantileOverTimeFunction, RangeOverTimeFunction, RateFunction, ResetsFunction,
    StddevOverTimeFunction, StdvarOverTimeFunction, SumOverTimeFunction, TsOfFirstOverTimeFunction,
    TsOfLastOverTimeFunction, TsOfMaxOverTimeFunction, TsOfMinOverTimeFunction,
    ZscoreOverTimeFunction,
};
use crate::promql::functions::sort::{
    SortByLabelDescFunction, SortByLabelFunction, SortDescFunction, SortFunction,
};
use crate::promql::functions::special_functions::{
    AbsentFunction, EndFunction, RangeFunction, ScalarFunction, StartFunction, StepFunction,
    VectorFunction,
};
use crate::promql::functions::state::{StateCountOverTimeFunction, StateDurationOverTimeFunction};
use crate::promql::functions::threshold::{
    CountGtOverTimeFunction, ShareGtOverTimeFunction, ShareLeOverTimeFunction,
};
use crate::promql::functions::time_to_threshold::TimeToThresholdFunction;
use crate::promql::functions::zscore::{ModifiedZscoreFunction, ZscoreFunction};
use std::fmt::Display;
use strum_macros::EnumIter;
use valkey_module::ValkeyError;

macro_rules! impl_promql_function_kind {
    (
        $( ($Variant:ident, $name:expr, $Ty:ident) ),*
        $(,)?
    ) => {

        #[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, EnumIter)]
        pub enum PromqlFunctionKind {
            $( $Variant, )+
        }

        impl PromqlFunctionKind {
            pub fn name(&self) -> &'static str {
                use PromqlFunctionKind::*;
                match self {
                    $( $Variant => $name, )*
                }
            }
        }

        impl Display for PromqlFunctionKind {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                let s = self.name();
                write!(f, "{}", s)
            }
        }

        impl TryFrom<&str> for PromqlFunctionKind {
            type Error = ValkeyError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                let v = hashify::map!(
                    value.as_bytes(),
                    PromqlFunctionKind,
                    $( $name => PromqlFunctionKind::$Variant, )*
                )
                .copied();

                match v {
                    Some(f) => Ok(f),
                    None => Err(ValkeyError::Str("PromQL: unknown function")),
                }
            }
        }
    };
}

macro_rules! impl_promql_function_impl {
    (
        $( ($Variant:ident, $name:expr, $Ty:ident) ),*
        $(,)?
    ) => {
        use $crate::promql::functions::types::PromQLArg;
        use $crate::promql::{EvalResult, ExprResult};
        use $crate::promql::functions::types::{FunctionCallContext, PromQLFunction};
        use $crate::promql::model::EvalContext;

        #[derive(Copy, Clone)]
        pub(in crate::promql) enum PromQLFunctionImpl {
            $( $Variant($Ty), )*
        }

        impl PromQLFunctionImpl {
            pub fn name(&self) -> &'static str {
                self.kind().name()
            }

            pub(crate) fn kind(&self) -> PromqlFunctionKind {
                match self {
                    $( Self::$Variant(_) => PromqlFunctionKind::$Variant, )*
                }
            }

            /// The implementation of `kind`.
            pub(crate) fn of(kind: PromqlFunctionKind) -> Self {
                match kind {
                    $( PromqlFunctionKind::$Variant => Self::$Variant($Ty), )*
                }
            }
        }

        impl TryFrom<&str> for PromQLFunctionImpl {
            type Error = ValkeyError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                PromqlFunctionKind::try_from(value).map(Self::of)
            }
        }

        impl Display for PromQLFunctionImpl {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}", self.name())
            }
        }

        impl std::fmt::Debug for PromQLFunctionImpl {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                // todo: get metadata from promql_parser
                write!(f, "{}()", self.name())
            }
        }

        impl PromQLFunction for PromQLFunctionImpl {
            fn apply(&self, arg: PromQLArg, ctx: &EvalContext) -> EvalResult<ExprResult> {
                match self {
                    $( Self::$Variant(f) => f.apply(arg, ctx), )*
                }
            }

            fn apply_args(&self, args: Vec<PromQLArg>, ctx: &EvalContext) -> EvalResult<ExprResult> {
                match self {
                    $( Self::$Variant(f) => f.apply_args(args, ctx), )*
                }
            }

            fn apply_call(&self, evaluated_args: Vec<PromQLArg>, ctx: &FunctionCallContext) -> EvalResult<ExprResult> {
                match self {
                    $( Self::$Variant(f) => f.apply_call(evaluated_args, ctx), )*
                }
            }
        }
    };
}
// ─────────────────────────────────────────────────────────────────────────────
// Single canonical list of promql functions. Generate the enum variants, the static dispatch arms, and the
// registry table from this list.
//
// ADD NEW FUNCTIONS HERE.  Each entry:
//   (MyFunction, "my_function", MyFunction)
//
// Import Concrete type:
// use crate:promql::functions::new_function::MyFunction;

// The `promql_function_list!` macro below feeds the full list to whatever
// macro you pass as an argument, enabling reuse for multiple purposes (e.g.,
// also generating the dispatch arms or a registry table).

/// Feeds the canonical function list to `$target_macro` as a comma-separated
/// sequence of `(Variant, name, Type)` tuples.
///
/// ```ignore
/// // Generate from_kind + kind in one shot:
/// promql_function_list!(impl_promql_function_methods);
/// ```
#[macro_export]
macro_rules! promql_function_list {
    ($target_macro:path) => {
        $target_macro!(
            // ── Math / unary ─────────────────────────────────────────────
            (Abs, "abs", AbsFunction),
            (Acos, "acos", AcosFunction),
            (Acosh, "acosh", AcoshFunction),
            (Asin, "asin", AsinFunction),
            (Asinh, "asinh", AsinhFunction),
            (Atan, "atan", AtanFunction),
            (Atanh, "atanh", AtanhFunction),
            (Clamp, "clamp", ClampFunction),
            (ClampMax, "clamp_max", ClampMaxFunction),
            (ClampMin, "clamp_min", ClampMinFunction),
            (Ceil, "ceil", CeilFunction),
            (Cos, "cos", CosFunction),
            (Cosh, "cosh", CoshFunction),
            (Deg, "deg", DegFunction),
            (Exp, "exp", ExpFunction),
            (Floor, "floor", FloorFunction),
            (Ln, "ln", LnFunction),
            (Log10, "log10", Log10Function),
            (Log2, "log2", Log2Function),
            (Pi, "pi", PiFunction),
            (Rad, "rad", RadFunction),
            (Round, "round", RoundFunction),
            (Sgn, "sgn", SgnFunction),
            (Sin, "sin", SinFunction),
            (Sinh, "sinh", SinhFunction),
            (Sqrt, "sqrt", SqrtFunction),
            (MaxOf, "max_of", MaxOfFunction),
            (MinOf, "min_of", MinOfFunction),
            (Tan, "tan", TanFunction),
            (Tanh, "tanh", TanhFunction),
            // ── Date / time ──────────────────────────────────────────────
            (DayOfMonth, "day_of_month", DayOfMonthFunction),
            (DayOfWeek, "day_of_week", DayOfWeekFunction),
            (DayOfYear, "day_of_year", DayOfYearFunction),
            (DaysInMonth, "days_in_month", DaysInMonthFunction),
            (Hour, "hour", HourFunction),
            (Minute, "minute", MinuteFunction),
            (Month, "month", MonthFunction),
            (Year, "year", YearFunction),
            (Timestamp, "timestamp", TimestampFunction),
            (Time, "time", TimeFunction),
            // ── Special ──────────────────────────────────────────────────
            (Absent, "absent", AbsentFunction),
            (Scalar, "scalar", ScalarFunction),
            (Vector, "vector", VectorFunction),
            (Start, "start", StartFunction),
            (End, "end", EndFunction),
            (Range, "range", RangeFunction),
            (Step, "step", StepFunction),
            // ── Cross-series ─────────────────────────────────────────────
            (Zscore, "zscore", ZscoreFunction),
            (ModifiedZscore, "modified_zscore", ModifiedZscoreFunction),
            // ── Histogram ────────────────────────────────────────────────
            (HistogramAvg, "histogram_avg", HistogramAvgFunction),
            (
                HistogramQuantile,
                "histogram_quantile",
                HistogramQuantileFunction
            ),
            (
                HistogramQuantiles,
                "histogram_quantiles",
                HistogramQuantilesFunction
            ),
            (HistogramStddev, "histogram_stddev", HistogramStddevFunction),
            (HistogramStdvar, "histogram_stdvar", HistogramStdvarFunction),
            (
                HistogramFraction,
                "histogram_fraction",
                HistogramFractionFunctions
            ),
            // ── Range-vector ─────────────────────────────────────────────
            (AbsentOverTime, "absent_over_time", AbsentOverTimeFunction),
            (AvgOverTime, "avg_over_time", AvgOverTimeFunction),
            (Changes, "changes", ChangesFunction),
            (
                CorrelationOverTime,
                "correlation_over_time",
                CorrelationOverTimeFunction
            ),
            (
                CountGtOverTime,
                "count_gt_over_time",
                CountGtOverTimeFunction
            ),
            (CountOverTime, "count_over_time", CountOverTimeFunction),
            (Delta, "delta", DeltaFunction),
            (Deriv, "deriv", DerivFunction),
            (
                DoubleExponentialSmoothing,
                "double_exponential_smoothing",
                DoubleExponentialSmoothingFunction
            ),
            (EwmaOverTime, "ewma_over_time", EwmaOverTimeFunction),
            (FirstOverTime, "first_over_time", FirstOverTimeFunction),
            (HoltWinters, "holt_winters", HoltWintersFunction),
            (Integral, "integral", IntegralFunction),
            (IRate, "irate", IRateFunction),
            (IDelta, "idelta", IDeltaFunction),
            (LastOverTime, "last_over_time", LastOverTimeFunction),
            (MadOverTime, "mad_over_time", MadOverTimeFunction),
            (MaxOverTime, "max_over_time", MaxOverTimeFunction),
            (MinOverTime, "min_over_time", MinOverTimeFunction),
            (
                ModifiedZscoreOverTime,
                "modified_zscore_over_time",
                ModifiedZscoreOverTimeFunction
            ),
            (PredictLinear, "predict_linear", PredictLinearFunction),
            (
                PresentOverTime,
                "present_over_time",
                PresentOverTimeFunction
            ),
            (
                QuantileOverTime,
                "quantile_over_time",
                QuantileOverTimeFunction
            ),
            (RangeOverTime, "range_over_time", RangeOverTimeFunction),
            (Rate, "rate", RateFunction),
            (Increase, "increase", IncreaseFunction),
            (Resets, "resets", ResetsFunction),
            (
                ShareGtOverTime,
                "share_gt_over_time",
                ShareGtOverTimeFunction
            ),
            (
                ShareLeOverTime,
                "share_le_over_time",
                ShareLeOverTimeFunction
            ),
            (
                StateCountOverTime,
                "state_count_over_time",
                StateCountOverTimeFunction
            ),
            (
                StateDurationOverTime,
                "state_duration_over_time",
                StateDurationOverTimeFunction
            ),
            (StddevOverTime, "stddev_over_time", StddevOverTimeFunction),
            (StdvarOverTime, "stdvar_over_time", StdvarOverTimeFunction),
            (SumOverTime, "sum_over_time", SumOverTimeFunction),
            (
                TimeToThreshold,
                "time_to_threshold",
                TimeToThresholdFunction
            ),
            (
                TsOfMaxOverTime,
                "ts_of_max_over_time",
                TsOfMaxOverTimeFunction
            ),
            (
                TsOfMinOverTime,
                "ts_of_min_over_time",
                TsOfMinOverTimeFunction
            ),
            (
                TsOfLastOverTime,
                "ts_of_last_over_time",
                TsOfLastOverTimeFunction
            ),
            (
                TsOfFirstOverTime,
                "ts_of_first_over_time",
                TsOfFirstOverTimeFunction
            ),
            (ZscoreOverTime, "zscore_over_time", ZscoreOverTimeFunction),
            // ── Label helpers ─────────────────────────────────────────────
            (LabelJoin, "label_join", LabelJoinFunction),
            (LabelReplace, "label_replace", LabelReplaceFunction),
            // ── Sort helpers ──────────────────────────────────────────────
            (Sort, "sort", SortFunction),
            (SortDesc, "sort_desc", SortDescFunction),
            (SortByLabel, "sort_by_label", SortByLabelFunction),
            (
                SortByLabelDesc,
                "sort_by_label_desc",
                SortByLabelDescFunction
            ),
        );
    };
}

// This will generate the `PromqlFunctionKind` enum and the helper impls for `PromQLFunctionImpl`.
promql_function_list!(impl_promql_function_kind);
promql_function_list!(impl_promql_function_impl);
