//! What to detect and how to answer: the `METHOD`, `OUTPUT`, `DIRECTION` and `SEASONALITY`
//! clauses of an outlier request.
//!
//! The parser is driven one token at a time by its host command ([`OutlierSpecParser::parse_token`]),
//! so a command that reads its samples some other way can embed the same clauses among its own
//! options. A method's options run until the next token either side knows.

use crate::analysis::outliers::{
    AnomalyDetectionMethodOptions, AnomalyDirection, AnomalyMethod, AnomalyOptions,
    ESD_MAX_ITERATIONS, ESDOutlierOptions, MADAnomalyOptions, RCF_DEFAULT_NUM_TREES,
    RCF_DEFAULT_SAMPLE_SIZE, RCF_MIN_SAMPLE_SIZE, RCFOptions, RCFThreshold, SmoothedZScoreOptions,
};
use crate::analysis::seasonality::{MAX_SEASONALITY_PERIODS, MIN_SEASONALITY_PERIOD, Seasonality};
use crate::commands::{CommandArgIterator, CommandArgToken, parse_command_arg_token};
use valkey_module::{NextArg, ValkeyError, ValkeyResult};

// Keep the RCF resource requirements bounded before they reach krcf. In
// particular, krcf allocates storage proportional to sample_size * num_trees
// and shingle_size increases the dimensionality of every point.
const MAX_RCF_NUM_TREES: usize = 512;
const MAX_RCF_SAMPLE_SIZE: usize = 4096;
const MAX_RCF_SHINGLE_SIZE: usize = 128;

// krcf's storage is proportional to num_trees * sample_size * shingle_size
// (point store plus per-tree node stores). Each individual option is bounded
// above, but the maximum combination (512 * 4096 * 128 ~= 268M points) still
// drives multi-gigabyte allocations, so also cap the product directly.
const MAX_RCF_COMBINED_BUDGET: u128 = 16 * 1024 * 1024;

/// The tokens this parser owns. A method's options also end at any of these.
const SPEC_TOKENS: [CommandArgToken; 4] = [
    CommandArgToken::Direction,
    CommandArgToken::Output,
    CommandArgToken::Method,
    CommandArgToken::Seasonality,
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum OutputFormat {
    Full,
    #[default]
    Simple,
    Cleaned,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ZScoreType {
    Standard,
    Modified,
    Smoothed,
}

/// A parsed outlier request, independent of where its samples come from.
#[derive(Clone, Debug)]
pub(crate) struct OutlierSpec {
    /// The method, its options and the seasonality.
    pub options: AnomalyOptions,
    pub direction: AnomalyDirection,
    pub output: OutputFormat,
}

/// Parses the outlier clauses of a host command, one token at a time.
pub(crate) struct OutlierSpecParser {
    /// The host command's own tokens: a method's options end at these too.
    host_tokens: &'static [CommandArgToken],
    direction: AnomalyDirection,
    output: OutputFormat,
    options: Option<AnomalyOptions>,
    seasonality: Option<Seasonality>,
}

impl OutlierSpecParser {
    pub(crate) fn new(host_tokens: &'static [CommandArgToken]) -> Self {
        Self {
            host_tokens,
            direction: AnomalyDirection::Both,
            output: OutputFormat::Simple,
            options: None,
            seasonality: None,
        }
    }

    /// Consumes `token`'s operands if it is one of the outlier clauses, and reports whether it
    /// was. `token` itself has already been taken from `args`.
    pub(crate) fn parse_token(
        &mut self,
        token: CommandArgToken,
        args: &mut CommandArgIterator,
    ) -> ValkeyResult<bool> {
        match token {
            CommandArgToken::Output => {
                self.output = parse_output_format(args.next_str()?)?;
            }
            CommandArgToken::Direction => {
                self.direction = args.next_str()?.parse()?;
            }
            CommandArgToken::Seasonality => {
                self.seasonality = Some(parse_seasonality(args)?);
            }
            CommandArgToken::Method => {
                if self.options.is_some() {
                    return Err(ValkeyError::Str("TSDB: outliers METHOD already specified"));
                }
                let method: AnomalyMethod = args.next_str()?.parse()?;
                let stops = StopTokens(self.host_tokens);
                self.options = Some(parse_method_options(method, args, stops)?);
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// The spec, defaulting to `METHOD ZSCORE` when none was given.
    pub(crate) fn finish(self) -> OutlierSpec {
        let mut options = self.options.unwrap_or_default();
        options.seasonality = self.seasonality;
        OutlierSpec {
            options,
            direction: self.direction,
            output: self.output,
        }
    }
}

/// Where a method's variable-length options end: at a token of either the spec or its host.
#[derive(Clone, Copy)]
struct StopTokens(&'static [CommandArgToken]);

impl StopTokens {
    fn ends_options(self, arg: &[u8]) -> bool {
        parse_command_arg_token(arg)
            .is_some_and(|token| SPEC_TOKENS.contains(&token) || self.0.contains(&token))
    }
}

fn parse_method_options(
    method: AnomalyMethod,
    args: &mut CommandArgIterator,
    stops: StopTokens,
) -> ValkeyResult<AnomalyOptions> {
    match method {
        AnomalyMethod::Ewma => parse_ewma_options(args),
        AnomalyMethod::Cusum => {
            // Cusum has no additional options
            Ok(AnomalyOptions {
                options: AnomalyDetectionMethodOptions::Cusum,
                ..Default::default()
            })
        }
        AnomalyMethod::ZScore => parse_zscore_options(args, stops),
        AnomalyMethod::ModifiedZScore => parse_modified_zscore_options(args),
        AnomalyMethod::SmoothedZScore => parse_smoothed_zscore_options(args, stops),
        AnomalyMethod::Mad => parse_mad_options(args, stops),
        AnomalyMethod::DoubleMAD => parse_double_mad_options(args, stops),
        AnomalyMethod::InterquartileRange => parse_iqr_options(args),
        AnomalyMethod::RandomCutForest => parse_rcf_options(args, stops),
        AnomalyMethod::Esd => parse_esd_options(args, stops),
    }
}

fn parse_seasonality(args: &mut CommandArgIterator) -> ValkeyResult<Seasonality> {
    if let Some(arg) = args.peek() {
        // check for auto
        if arg.as_slice().eq_ignore_ascii_case(b"auto") {
            args.next(); // consume AUTO
            return Ok(Seasonality::Auto);
        }
    }
    let mut periods: Vec<usize> = Vec::with_capacity(4);

    // loop while the next token is a number
    while let Some(v) = args.peek() {
        if let Ok(value) = v.parse_unsigned_integer() {
            periods.push(value as usize);
            args.next();
            continue;
        }
        break;
    }
    if periods.is_empty() || periods.len() > MAX_SEASONALITY_PERIODS {
        return Err(ValkeyError::Str("TSDB: invalid SEASONALITY periods"));
    }
    if periods.iter().any(|&p| p < MIN_SEASONALITY_PERIOD) {
        return Err(ValkeyError::Str(
            "TSDB: SEASONALITY periods must be integers >= 2",
        ));
    }
    // periods should be unique and sorted
    periods.sort_unstable();
    if !periods.windows(2).all(|w| w[0] != w[1]) {
        return Err(ValkeyError::Str("TSDB: SEASONALITY periods must be unique"));
    }

    Ok(Seasonality::Periods(periods))
}

fn parse_output_format(arg: &str) -> ValkeyResult<OutputFormat> {
    match arg.len() {
        4 if arg.eq_ignore_ascii_case("full") => {
            return Ok(OutputFormat::Full);
        }
        6 if arg.eq_ignore_ascii_case("simple") => {
            return Ok(OutputFormat::Simple);
        }
        7 if arg.eq_ignore_ascii_case("cleaned") => {
            return Ok(OutputFormat::Cleaned);
        }
        _ => {}
    }
    Err(ValkeyError::String(format!(
        "TSDB: unknown output format option {arg}"
    )))
}

fn parse_ewma_options(args: &mut CommandArgIterator) -> ValkeyResult<AnomalyOptions> {
    // EWMA [ALPHA <value>]
    let alpha = if let Some(arg) = args.peek() {
        let slice = arg.as_slice();
        if slice.len() == 5 && slice.eq_ignore_ascii_case(b"alpha") {
            args.next(); // consume ALPHA
            Some(parse_half_open_unit_value(args, "ALPHA")?)
        } else {
            None
        }
    } else {
        None
    };

    let mut options = AnomalyOptions {
        ..Default::default()
    };

    options.options = AnomalyDetectionMethodOptions::Ewma(alpha);

    Ok(options)
}

fn parse_modified_zscore_options(args: &mut CommandArgIterator) -> ValkeyResult<AnomalyOptions> {
    let threshold = parse_optional_threshold_option(args)?;

    let options = AnomalyOptions {
        options: AnomalyDetectionMethodOptions::ModifiedZScore(threshold),
        ..Default::default()
    };

    Ok(options)
}

fn parse_zscore_options(
    args: &mut CommandArgIterator,
    stops: StopTokens,
) -> ValkeyResult<AnomalyOptions> {
    let mut threshold: Option<f64> = None;
    let mut influence: Option<f64> = None;
    let mut lag: Option<usize> = None;
    let mut zscore_type: Option<ZScoreType> = None;

    if let Some(arg) = args.peek() {
        zscore_type = hashify::map_ignore_case!(
            arg.as_slice(),
            ZScoreType,
            "STANDARD" => ZScoreType::Standard,
            "MODIFIED" => ZScoreType::Modified,
            "SMOOTHED" => ZScoreType::Smoothed
        )
        .copied();
        if zscore_type.is_some() {
            args.next();
        }
    }

    while let Some(arg) = args.peek() {
        if stops.ends_options(arg.as_slice()) {
            break;
        }
        let arg = args.next().unwrap();
        let arg_slice = arg.as_slice();
        hashify::fnc_map_ignore_case!(arg_slice,
            "THRESHOLD" => {
                threshold = Some(parse_positive_value(args, "THRESHOLD")?);
            },
            "INFLUENCE" => {
                influence = Some(parse_unit_interval_value(args, "INFLUENCE")?);
            },
            "LAG" => {
                lag = Some(parse_bounded_integer(args, "LAG", 1, usize::MAX)?);
            },
            _ => {
                return Err(ValkeyError::String(format!("TSDB: unknown zscore option {arg}")));
            }
        );
    }

    if lag.is_some() || influence.is_some() {
        if zscore_type.is_none() {
            zscore_type = Some(ZScoreType::Smoothed);
        } else if zscore_type != Some(ZScoreType::Smoothed) {
            return Err(ValkeyError::String(
                "TSDB: LAG and INFLUENCE options only apply to smoothed z-score".to_string(),
            ));
        }
    }

    let zscore_type = zscore_type.unwrap_or(ZScoreType::Standard);
    let options = match zscore_type {
        ZScoreType::Standard => AnomalyDetectionMethodOptions::ZScore(threshold),
        ZScoreType::Modified => AnomalyDetectionMethodOptions::ModifiedZScore(threshold),
        ZScoreType::Smoothed => {
            let mut smoothed_options = SmoothedZScoreOptions::default();
            if let Some(threshold) = threshold {
                smoothed_options.threshold = threshold;
            }
            if let Some(influence) = influence {
                smoothed_options.influence = influence;
            }
            if let Some(lag) = lag {
                smoothed_options.lag = lag;
            }
            AnomalyDetectionMethodOptions::SmoothedZScore(smoothed_options)
        }
    };

    Ok(AnomalyOptions {
        options,
        ..Default::default()
    })
}

fn parse_smoothed_zscore_options(
    args: &mut CommandArgIterator,
    stops: StopTokens,
) -> ValkeyResult<AnomalyOptions> {
    let mut smoothed_options = SmoothedZScoreOptions::default();

    while let Some(arg) = args.peek() {
        if stops.ends_options(arg.as_slice()) {
            break;
        }
        let arg = args.next().unwrap();
        let arg_slice = arg.as_slice();
        hashify::fnc_map_ignore_case!(arg_slice,
            "THRESHOLD" => {
                smoothed_options.threshold = parse_positive_value(args, "THRESHOLD")?;
            },
            "INFLUENCE" => {
                smoothed_options.influence = parse_unit_interval_value(args, "INFLUENCE")?;
            },
            "LAG" => {
                smoothed_options.lag = parse_bounded_integer(args, "LAG", 1, usize::MAX)?;
            },
            _ => {
                return Err(ValkeyError::String(format!("TSDB: unknown smoothed zscore option {arg}")));
            }
        );
    }

    Ok(AnomalyOptions {
        options: AnomalyDetectionMethodOptions::SmoothedZScore(smoothed_options),
        ..Default::default()
    })
}

// Mad [ESTIMATOR <mad-estimator>] [<value>], e.g., Mad ESTIMATOR HarrellDavis THRESHOLD 3.0
fn parse_mad_options(
    args: &mut CommandArgIterator,
    stops: StopTokens,
) -> ValkeyResult<AnomalyOptions> {
    let mut mad_options = MADAnomalyOptions::default();
    while let Some(arg) = args.peek() {
        if stops.ends_options(arg.as_slice()) {
            break;
        }
        let arg = args.next().unwrap();
        let arg_slice = arg.as_slice();
        hashify::fnc_map_ignore_case!(arg_slice,
            "ESTIMATOR" => {
                 let estimator_arg = args
                    .next_str()
                    .map_err(|_| ValkeyError::Str("TSDB: Missing Mad estimator type"))?;
                 mad_options.estimator = estimator_arg.parse()?;
            },
            "THRESHOLD" => {
                 mad_options.k = parse_positive_value(args, "THRESHOLD")?;
            },
            _ => {
                 return Err(ValkeyError::String(format!("TSDB: unknown Mad option {arg}")));
            }
        );
    }

    Ok(AnomalyOptions {
        options: AnomalyDetectionMethodOptions::Mad(mad_options),
        ..Default::default()
    })
}

/// doubleMAD [ESTIMATOR <mad-estimator>] [THRESHOLD <value>]
/// e.g., doubleMAD ESTIMATOR HarrellDavis THRESHOLD 3.0
fn parse_double_mad_options(
    args: &mut CommandArgIterator,
    stops: StopTokens,
) -> ValkeyResult<AnomalyOptions> {
    let mut double_mad_options = MADAnomalyOptions::default();

    while let Some(arg) = args.peek() {
        if stops.ends_options(arg.as_slice()) {
            break;
        }
        let arg = args.next().unwrap();
        let arg_slice = arg.as_slice();
        hashify::fnc_map_ignore_case!(arg_slice,
            "ESTIMATOR" => {
                let estimator_arg = args
                    .next_str()
                    .map_err(|_| ValkeyError::Str("TSDB: Missing Double Mad estimator type"))?;
                double_mad_options.estimator = estimator_arg.parse()?;
            },
            "THRESHOLD" => {
                double_mad_options.k = parse_positive_value(args, "THRESHOLD")?;
            },
            _ => {
                return Err(ValkeyError::String(format!("TSDB: unknown Double Mad option {arg}")));
            }
        );
    }

    Ok(AnomalyOptions {
        options: AnomalyDetectionMethodOptions::DoubleMAD(double_mad_options),
        ..Default::default()
    })
}

fn parse_iqr_options(args: &mut CommandArgIterator) -> ValkeyResult<AnomalyOptions> {
    let threshold = parse_optional_threshold_option(args)?;

    Ok(AnomalyOptions {
        options: AnomalyDetectionMethodOptions::InterQuartileRange(threshold),
        ..Default::default()
    })
}

fn parse_rcf_options(
    args: &mut CommandArgIterator,
    stops: StopTokens,
) -> ValkeyResult<AnomalyOptions> {
    let mut rcf_options = RCFOptions::default();

    while let Some(arg) = args.peek() {
        if stops.ends_options(arg.as_slice()) {
            break;
        }
        let arg = args.next().unwrap();
        let arg_slice = arg.as_slice();
        hashify::fnc_map_ignore_case!(arg_slice,
            "NUM_TREES" => {
                rcf_options.num_trees = Some(parse_bounded_integer(
                    args,
                    "NUM_TREES",
                    1,
                    MAX_RCF_NUM_TREES,
                )?);
            },
            "SAMPLE_SIZE" => {
                rcf_options.sample_size = Some(parse_bounded_integer(
                    args,
                    "SAMPLE_SIZE",
                    RCF_MIN_SAMPLE_SIZE,
                    MAX_RCF_SAMPLE_SIZE,
                )?);
            },
            "THRESHOLD" => {
                // Positivity is `RCFThreshold::std_dev`'s job, not this parser's:
                // it produces the specific "std_dev threshold must be positive"
                // message, whereas a generic pre-check here would shadow it with
                // a less informative one for every out-of-range value.
                let val = parse_finite_value(args, "THRESHOLD")?;
                rcf_options.threshold = Some(
                    RCFThreshold::std_dev(val)
                        .map_err(|e| ValkeyError::String(format!("TSDB: {e}")))?
                );
            },
            "CONTAMINATION" => {
                // Same reasoning as THRESHOLD above: `RCFThreshold::contamination`
                // validates the full `(0..0.5]` range and reports it, so this
                // parser only needs to guard against non-finite input.
                let val = parse_finite_value(args, "CONTAMINATION")?;
                rcf_options.threshold = Some(
                    RCFThreshold::contamination(val)
                        .map_err(|e| ValkeyError::String(format!("TSDB: {e}")))?
                );
            },
            "DECAY" => {
                rcf_options.time_decay = Some(parse_unit_interval_value(args, "DECAY")?);
            },
            "SHINGLE_SIZE" => {
                rcf_options.shingle_size = Some(parse_bounded_integer(
                    args,
                    "SHINGLE_SIZE",
                    1,
                    MAX_RCF_SHINGLE_SIZE,
                )?);
            },
            "OUTPUT_AFTER" => {
                rcf_options.output_after = Some(parse_bounded_integer(
                    args,
                    "OUTPUT_AFTER",
                    1,
                    usize::MAX,
                )?);
            },
            _ => {
                return Err(ValkeyError::String(format!("TSDB: unknown RCF option {arg}")));
            }
        );
    }

    Ok(AnomalyOptions {
        options: AnomalyDetectionMethodOptions::Rcf(rcf_options),
        ..Default::default()
    })
}

fn parse_esd_options(
    args: &mut CommandArgIterator,
    stops: StopTokens,
) -> ValkeyResult<AnomalyOptions> {
    let mut options = AnomalyOptions {
        ..Default::default()
    };

    let mut esd_options = ESDOutlierOptions::default();

    // Peek before consuming: a trailing command option (OUTPUT, DIRECTION, ...)
    // belongs to the caller's loop. Consuming it here and then breaking would
    // swallow the token and leave its argument to be parsed as a top-level one.
    while let Some(arg) = args.peek() {
        if stops.ends_options(arg.as_slice()) {
            break;
        }
        let arg = args.next().unwrap();
        let arg_slice = arg.as_slice();

        hashify::fnc_map_ignore_case!(arg_slice,
           "ALPHA" => {
                esd_options.alpha = parse_esd_alpha(args)?;
            },
            "MAX_OUTLIERS" => {
                esd_options.max_outliers = Some(parse_bounded_integer(
                    args,
                    "MAX_OUTLIERS",
                    1,
                    ESD_MAX_ITERATIONS,
                )?);
            },
            _ => {
                return Err(ValkeyError::String(format!("TSDB: unknown ESD option {arg}")));
            }
        );
    }

    options.options = AnomalyDetectionMethodOptions::Esd(Option::from(esd_options));

    Ok(options)
}

fn parse_optional_threshold_option(args: &mut CommandArgIterator) -> ValkeyResult<Option<f64>> {
    if let Some(arg) = args.peek()
        && arg.eq_ignore_ascii_case(b"threshold")
    {
        let _ = args.next();
        Ok(Some(parse_positive_value(args, "THRESHOLD")?))
    } else {
        Ok(None)
    }
}

fn parse_bounded_integer(
    iter: &mut CommandArgIterator,
    option_name: &str,
    min: usize,
    max: usize,
) -> ValkeyResult<usize> {
    let Ok(value_str) = iter.next_str() else {
        return Err(ValkeyError::String(format!(
            "TSDB: Missing value for {option_name}"
        )));
    };

    let value = value_str.parse::<u64>().map_err(|_e| {
        ValkeyError::String(format!(
            "TSDB: invalid integer value for {option_name}: {value_str}"
        ))
    })?;

    if value < min as u64 || value > max as u64 {
        return Err(ValkeyError::String(format!(
            "TSDB: {option_name} must be between {min} and {max}"
        )));
    }

    Ok(value as usize)
}

/// Refuses an RCF forest whose storage would be too large, before any sample is read.
pub(crate) fn validate_rcf_budget(options: &AnomalyOptions) -> ValkeyResult<()> {
    let AnomalyDetectionMethodOptions::Rcf(rcf_options) = &options.options else {
        return Ok(());
    };

    let num_trees = rcf_options.num_trees.unwrap_or(RCF_DEFAULT_NUM_TREES);
    let sample_size = rcf_options.sample_size.unwrap_or(RCF_DEFAULT_SAMPLE_SIZE);
    let shingle_size = rcf_options.shingle_size.unwrap_or(1);

    let combined = (num_trees as u128) * (sample_size as u128) * (shingle_size as u128);
    if combined > MAX_RCF_COMBINED_BUDGET {
        return Err(ValkeyError::String(format!(
            "TSDB: combined NUM_TREES * SAMPLE_SIZE * SHINGLE_SIZE ({num_trees} * {sample_size} * {shingle_size} = {combined}) exceeds the maximum allowed budget of {MAX_RCF_COMBINED_BUDGET}"
        )));
    }

    Ok(())
}

fn parse_single_value(iter: &mut CommandArgIterator, option_name: &str) -> ValkeyResult<f64> {
    let Ok(value_str) = iter.next_str() else {
        return Err(ValkeyError::String(format!(
            "TSDB: Missing value for {option_name}"
        )));
    };

    value_str.parse().map_err(|_e| {
        ValkeyError::String(format!(
            "TSDB: invalid value for {option_name}: {value_str}"
        ))
    })
}

fn parse_positive_value(iter: &mut CommandArgIterator, option_name: &str) -> ValkeyResult<f64> {
    let value = parse_finite_value(iter, option_name)?;
    if value <= 0.0 {
        return Err(ValkeyError::String(format!(
            "TSDB: {option_name} must be positive"
        )));
    }
    Ok(value)
}

/// ESD alpha is a statistical significance level, whose valid range is the
/// open unit interval. In particular, accepting values above one can produce
/// an invalid quantile probability in the ESD detector.
fn parse_esd_alpha(iter: &mut CommandArgIterator) -> ValkeyResult<f64> {
    let value = parse_finite_value(iter, "ALPHA")?;
    if !(value > 0.0 && value < 1.0) {
        return Err(ValkeyError::Str(
            "TSDB: ALPHA must be greater than 0 and less than 1",
        ));
    }
    Ok(value)
}

/// Rejects NaN/infinite input but leaves range validation to the caller.
/// For options backed by a constructor with its own range check (e.g.
/// `RCFThreshold::std_dev`/`::contamination`), pre-filtering here for
/// positivity would shadow that constructor's more specific error message.
fn parse_finite_value(iter: &mut CommandArgIterator, option_name: &str) -> ValkeyResult<f64> {
    let value = parse_single_value(iter, option_name)?;
    if !value.is_finite() {
        return Err(ValkeyError::String(format!(
            "TSDB: {option_name} must be finite"
        )));
    }
    Ok(value)
}

/// A smoothing weight in `(0, 1]`, such as the EWMA `ALPHA`. Zero is excluded
/// because the average would never move; one is the "no smoothing" limit, so it
/// is valid. Rejects NaN and infinities along with the out-of-range values.
fn parse_half_open_unit_value(
    iter: &mut CommandArgIterator,
    option_name: &str,
) -> ValkeyResult<f64> {
    let value = parse_single_value(iter, option_name)?;
    if !(value > 0.0 && value <= 1.0) {
        return Err(ValkeyError::String(format!(
            "TSDB: {option_name} must be greater than 0 and at most 1"
        )));
    }
    Ok(value)
}

/// `INFLUENCE` is a mixing weight — `influence * value + (1 - influence) *
/// prev_value` — so anything outside `[0, 1]` turns that blend into an
/// extrapolation rather than an interpolation. `0` (no influence) is valid and
/// meaningful, which rules out reusing `parse_positive_value`.
fn parse_unit_interval_value(
    iter: &mut CommandArgIterator,
    option_name: &str,
) -> ValkeyResult<f64> {
    let value = parse_single_value(iter, option_name)?;
    if !(0.0..=1.0).contains(&value) {
        return Err(ValkeyError::String(format!(
            "TSDB: {option_name} must be between 0 and 1 inclusive"
        )));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_rcf_budget_rejects_max_combination() {
        let options = AnomalyOptions {
            options: AnomalyDetectionMethodOptions::Rcf(RCFOptions {
                num_trees: Some(MAX_RCF_NUM_TREES),
                sample_size: Some(MAX_RCF_SAMPLE_SIZE),
                shingle_size: Some(MAX_RCF_SHINGLE_SIZE),
                ..Default::default()
            }),
            ..Default::default()
        };

        let err = validate_rcf_budget(&options)
            .expect_err("maximum NUM_TREES/SAMPLE_SIZE/SHINGLE_SIZE combination must be rejected");
        assert!(
            err.to_string().contains("combined"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn validate_rcf_budget_accepts_default_combination() {
        let options = AnomalyOptions {
            options: AnomalyDetectionMethodOptions::Rcf(RCFOptions::default()),
            ..Default::default()
        };

        validate_rcf_budget(&options)
            .expect("default RCF option combination must be within the budget");
    }
}
