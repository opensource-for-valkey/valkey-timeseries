use crate::analysis::outliers::{
    Anomaly, AnomalyDetectionMethodOptions, AnomalyDirection, AnomalyMethod, AnomalyOptions,
    AnomalyResult, ESD_MAX_ITERATIONS, ESDOutlierOptions, EWMA_DEFAULT_ALPHA, MADAnomalyOptions,
    MethodInfo, RCF_DEFAULT_NUM_TREES, RCF_DEFAULT_SAMPLE_SIZE, RCF_MIN_SAMPLE_SIZE, RCFOptions,
    RCFThreshold, SmoothedZScoreOptions, detect_anomalies,
};
use crate::analysis::seasonality::{MAX_SEASONALITY_PERIODS, MIN_SEASONALITY_PERIOD, Seasonality};
use crate::commands::analysis_runner::{reserve_analysis_slot, run_reserved_on_analysis_lane};
use crate::commands::outliers_cost::{INLINE_COST_BUDGET_MICROS, estimated_cost_micros};
use crate::commands::{
    CommandArgIterator, CommandArgToken, parse_command_arg_token, parse_timestamp_range,
};
use crate::common::context::is_blocking_denied;
use crate::common::hash::{IntMap, IntSet};
use crate::common::replies::{ReplyContext, reply_with_counted_array, reply_with_sample};
use crate::common::threads::Reservation;
use crate::common::{Sample, Timestamp};
use crate::config::outliers_max_samples;
use crate::series::{RangeSnapshot, TimeSeries, TimestampRange, get_timeseries};
use valkey_module::{Context, NextArg, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

// Keep the RCF resource requirements bounded before they reach krcf. In
// particular, krcf allocates storage proportional to sample_size * num_trees
// and shingle_size increases the dimensionality of every point.
/// Samples a request may decode to find out whether it can run inline on a full lane: about
/// 1 ms, the inline budget, at the 5–9 ns per sample the compressed chunks decode at. A chunk
/// of the default size stays well inside it.
const BUSY_LANE_SCAN_BUDGET: usize = 1 << 17;

const MAX_RCF_NUM_TREES: usize = 512;
const MAX_RCF_SAMPLE_SIZE: usize = 4096;
const MAX_RCF_SHINGLE_SIZE: usize = 128;

// krcf's storage is proportional to num_trees * sample_size * shingle_size
// (point store plus per-tree node stores). Each individual option is bounded
// above, but the maximum combination (512 * 4096 * 128 ~= 268M points) still
// drives multi-gigabyte allocations, so also cap the product directly.
const MAX_RCF_COMBINED_BUDGET: u128 = 16 * 1024 * 1024;

static COMMAND_OPTIONS: [CommandArgToken; 4] = [
    CommandArgToken::Direction,
    CommandArgToken::Output,
    CommandArgToken::Method,
    CommandArgToken::Seasonality,
];

enum OutputFormat {
    Full,
    Simple,
    Cleaned,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ZScoreType {
    Standard,
    Modified,
    Smoothed,
}

acl_categories!(TS_OUTLIERS, "ts.outliers", "read timeseries");
/// TS.OUTLIERS key fromTimestamp toTimestamp
///     [METHOD <method> [method-specific-options]]
///     [OUTPUT <full|simple|cleaned>]
///     [DIRECTION <positive|negative|both>]
///     [SEASONALITY <period1> [period2] ...]
#[valkey_module_macros::command({
    name: "ts.outliers",
    flags: [ReadOnly],
    summary: "Detect outlier samples in a time series over a timestamp range.",
    complexity: "O(N log N) for the fence-based methods. ESD O(N log N+MAX_OUTLIERS*log N), worst-case O(N log N+MAX_OUTLIERS*log^2 N) on rounding ties. RCF O(N*NUM_TREES*log(SAMPLE_SIZE)). Multi-period SEASONALITY O(N^2).",
    since: "1.0.0",
    arity: -4,
    key_spec: [{
        flags: [ReadOnly, Access],
        begin_search: Index({ index: 1 }),
        find_keys: Range({ last_key: 0, steps: 1, limit: 0 })
    }]
})]
pub fn ts_outliers_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() < 4 {
        return Err(ValkeyError::WrongArity);
    }

    let mut args = args.into_iter().skip(1).peekable();

    let key = args.next_arg()?;
    // Parse timestamps
    let date_range = parse_timestamp_range(&mut args)?;

    let mut anomaly_direction = AnomalyDirection::Both;
    let mut output_format = OutputFormat::Simple;
    let mut options: Option<AnomalyOptions> = None;
    let mut seasonality: Option<Seasonality> = None;

    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        match token {
            CommandArgToken::Output => {
                let format_str = args.next_str()?;
                output_format = parse_output_format(format_str)?;
            }
            CommandArgToken::Direction => {
                let dir_str = args.next_str()?;
                anomaly_direction = dir_str.parse()?;
            }
            CommandArgToken::Seasonality => {
                seasonality = Some(parse_seasonality(&mut args)?);
            }
            CommandArgToken::Method => {
                if options.is_some() {
                    return Err(ValkeyError::Str("TSDB: outliers METHOD already specified"));
                }

                let method: AnomalyMethod = args.next_str()?.parse()?;
                options = Some(parse_method_options(method, &mut args)?);
            }
            _ => {
                return Err(ValkeyError::String(format!(
                    "TSDB: unknown option OUTLIERS {arg}"
                )));
            }
        }
    }

    let mut options = options.unwrap_or_default();
    options.seasonality = seasonality;

    process_request(
        ctx,
        key,
        date_range,
        options,
        anomaly_direction,
        output_format,
    )
}

fn process_request(
    ctx: &Context,
    key: ValkeyString,
    date_range: TimestampRange,
    options: AnomalyOptions,
    anomaly_direction: AnomalyDirection,
    output_format: OutputFormat,
) -> ValkeyResult {
    // Everything that can refuse without the samples runs before the read, which is the expensive
    // part on the main thread: the RCF budget, the sample cap and, for the lane, its queue place.
    let read = {
        // No module-side ACL check: the key spec covers `key` (see TS.RANGE).
        let series = get_timeseries(ctx, &key, None)?;
        // TS.RANGE's window, resolved once for routing and the read: `-` is 0 and `+` the
        // largest timestamp, so `- +30ms` is [0, 30] and `+ +` is empty, never the series'
        // first or last sample. The readers clamp the start to the retention floor themselves.
        let (start, end) = date_range.get_timestamps(None);
        validate_rcf_budget(&options)?;

        let limit = outliers_max_samples();
        let leaves_main_thread =
            |samples| estimated_cost_micros(samples, &options) > INLINE_COST_BUDGET_MICROS;

        // The chunk lengths usually settle both decisions. Counting exactly decodes the chunks at
        // the ends of the range, so it is only for when they cannot.
        let (mut at_least, mut at_most) = series.sample_count_bounds(start, end);
        if at_most > limit {
            // Stops just past the cap, but the cap is exact: this is the one unbudgeted scan.
            let count = series
                .count_samples_in_range(start, end, limit + 1, usize::MAX)
                .unwrap_or(limit + 1);
            if count > limit {
                return Err(ValkeyError::String(format!(
                    "TSDB: outlier detection: range holds more than the limit of {limit} samples"
                )));
            }
            (at_least, at_most) = (count, count);
        }

        // A deny-blocking client (MULTI, a script, an `RM_Call` without the K flag) runs inline
        // whatever the cost: the server asserts on blocking one.
        let lane_slot = if leaves_main_thread(at_most) && !is_blocking_denied(ctx) {
            match reserve_analysis_slot(ctx, "outlier detection") {
                Ok(slot) => Some(slot),
                // Only a full lane is worth a scan, to not refuse a range that would be cheap.
                Err(_)
                    if !leaves_main_thread(at_least)
                        && fits_inline_on_busy_lane(&series, start, end, leaves_main_thread) =>
                {
                    None
                }
                Err(busy) => return Err(busy),
            }
        } else {
            None
        };

        match lane_slot {
            // A lane-bound read copies its chunks under the lock and decodes them on the lane:
            // the copy costs the main thread a memcpy of the compressed bytes, the decode
            // several times that.
            Some(slot) => Read::OnLane(slot, series.snapshot_range(start, end)),
            None => Read::Inline(series.get_range(start, end).map_err(cannot_read)?),
        }
    };

    let (lane_slot, snapshot) = match read {
        Read::OnLane(slot, snapshot) => (slot, snapshot),
        Read::Inline(samples) => {
            // Detection leaves NaN and infinities out, so the shingle must fit the finite samples.
            validate_rcf_shingle_size(&options, finite_sample_count(&samples))?;
            let values: Vec<f64> = samples.iter().map(|s| s.value).collect();
            let reply_ctx = ReplyContext::new(ctx.ctx);
            return match detect_anomalies(&values, &options) {
                Err(err) => Err(ValkeyError::String(format!(
                    "TSDB: outlier detection failed: {err}"
                ))),
                Ok(result) => send_reply(
                    &reply_ctx,
                    result,
                    samples,
                    anomaly_direction,
                    output_format,
                    &options,
                ),
            };
        }
    };

    run_reserved_on_analysis_lane(ctx, lane_slot, move |thread_ctx| {
        let samples = match snapshot
            .read_range()
            .map_err(cannot_read)
            .and_then(|samples| {
                validate_rcf_shingle_size(&options, finite_sample_count(&samples))?;
                Ok(samples)
            }) {
            Ok(samples) => samples,
            Err(err) => {
                thread_ctx.reply(Err(err));
                return;
            }
        };
        let values: Vec<f64> = samples.iter().map(|s| s.value).collect();
        match detect_anomalies(&values, &options) {
            Err(err) => {
                thread_ctx.reply(Err(ValkeyError::String(format!(
                    "TSDB: outlier detection failed: {err}"
                ))));
            }
            Ok(result) => {
                let ctx = thread_ctx.get_reply_context();
                let _ = send_reply(
                    &ctx,
                    result,
                    samples,
                    anomaly_direction,
                    output_format,
                    &options,
                );
            }
        }
    })
}

/// The analyzed samples, read on the main thread, or the chunks they are decoded from on the
/// lane the slot reserves a place on.
enum Read {
    Inline(Vec<Sample>),
    OnLane(Reservation, RangeSnapshot),
}

/// A chunk the read cannot load fails the command: an empty answer would read as a window
/// with no data.
fn cannot_read(err: impl std::fmt::Display) -> ValkeyError {
    ValkeyError::String(format!(
        "TSDB: outlier detection: cannot read the range: {err}"
    ))
}

/// Whether a range the lane has no room for is cheap enough to run inline. Bounded, because a
/// busy lane sees this repeatedly and most of those requests end in a refusal anyway: a range
/// the scan cannot settle in budget is refused like any other.
fn fits_inline_on_busy_lane(
    series: &TimeSeries,
    start: Timestamp,
    end: Timestamp,
    leaves_main_thread: impl Fn(usize) -> bool,
) -> bool {
    series
        .count_samples_in_range(start, end, usize::MAX, BUSY_LANE_SCAN_BUDGET)
        .is_some_and(|samples| !leaves_main_thread(samples))
}

fn parse_method_options(
    method: AnomalyMethod,
    args: &mut CommandArgIterator,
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
        AnomalyMethod::ZScore => parse_zscore_options(args),
        AnomalyMethod::ModifiedZScore => parse_modified_zscore_options(args),
        AnomalyMethod::SmoothedZScore => parse_smoothed_zscore_options(args),
        AnomalyMethod::Mad => parse_mad_options(args),
        AnomalyMethod::DoubleMAD => parse_double_mad_options(args),
        AnomalyMethod::InterquartileRange => parse_iqr_options(args),
        AnomalyMethod::RandomCutForest => parse_rcf_options(args),
        AnomalyMethod::Esd => parse_esd_options(args),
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

#[inline]
fn is_command_option(arg: &[u8]) -> bool {
    parse_command_arg_token(arg).is_some_and(|token| COMMAND_OPTIONS.contains(&token))
}

fn parse_zscore_options(args: &mut CommandArgIterator) -> ValkeyResult<AnomalyOptions> {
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
        if is_command_option(arg.as_slice()) {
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

fn parse_smoothed_zscore_options(args: &mut CommandArgIterator) -> ValkeyResult<AnomalyOptions> {
    let mut smoothed_options = SmoothedZScoreOptions::default();

    while let Some(arg) = args.peek() {
        if is_command_option(arg.as_slice()) {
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
fn parse_mad_options(args: &mut CommandArgIterator) -> ValkeyResult<AnomalyOptions> {
    let mut mad_options = MADAnomalyOptions::default();
    while let Some(arg) = args.peek() {
        if is_command_option(arg.as_slice()) {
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
fn parse_double_mad_options(args: &mut CommandArgIterator) -> ValkeyResult<AnomalyOptions> {
    let mut double_mad_options = MADAnomalyOptions::default();

    while let Some(arg) = args.peek() {
        if is_command_option(arg.as_slice()) {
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

fn parse_rcf_options(args: &mut CommandArgIterator) -> ValkeyResult<AnomalyOptions> {
    let mut rcf_options = RCFOptions::default();

    while let Some(arg) = args.peek() {
        if is_command_option(arg.as_slice()) {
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

fn parse_esd_options(args: &mut CommandArgIterator) -> ValkeyResult<AnomalyOptions> {
    let mut options = AnomalyOptions {
        ..Default::default()
    };

    let mut esd_options = ESDOutlierOptions::default();

    // Peek before consuming: a trailing command option (OUTPUT, DIRECTION, ...)
    // belongs to the caller's loop. Consuming it here and then breaking would
    // swallow the token and leave its argument to be parsed as a top-level one.
    while let Some(arg) = args.peek() {
        if is_command_option(arg.as_slice()) {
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

/// The samples detection will actually see: NaN and infinities are left out of the analysis.
fn finite_sample_count(samples: &[Sample]) -> usize {
    samples.iter().filter(|s| s.value.is_finite()).count()
}

fn validate_rcf_shingle_size(
    options: &AnomalyOptions,
    finite_sample_count: usize,
) -> ValkeyResult<()> {
    let AnomalyDetectionMethodOptions::Rcf(rcf_options) = &options.options else {
        return Ok(());
    };

    if let Some(shingle_size) = rcf_options.shingle_size
        && shingle_size > finite_sample_count
    {
        return Err(ValkeyError::String(format!(
            "TSDB: SHINGLE_SIZE ({shingle_size}) cannot exceed the number of finite samples ({finite_sample_count})"
        )));
    }

    Ok(())
}

fn validate_rcf_budget(options: &AnomalyOptions) -> ValkeyResult<()> {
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

fn send_reply(
    ctx: &ReplyContext,
    result: AnomalyResult,
    samples: Vec<Sample>,
    direction: AnomalyDirection,
    output_format: OutputFormat,
    options: &AnomalyOptions,
) -> ValkeyResult {
    match output_format {
        OutputFormat::Full => reply_output_full(ctx, result, &samples, direction, options),
        OutputFormat::Simple => reply_simple(ctx, result, &samples, direction),
        OutputFormat::Cleaned => reply_cleaned(ctx, &result, &samples, direction),
    }
}

/// Returns anomalies only as a list of tuples (timestamp, value, anomaly_direction, anomaly score)
fn reply_simple(
    ctx: &ReplyContext,
    result: AnomalyResult,
    samples: &[Sample],
    direction: AnomalyDirection,
) -> ValkeyResult {
    reply_with_anomalies(ctx, &result, samples, direction);
    Ok(ValkeyValue::NoReply)
}

/// Returns only samples excluding anomalies in the specified direction.
fn reply_cleaned(
    ctx: &ReplyContext,
    result: &AnomalyResult,
    samples: &[Sample],
    direction: AnomalyDirection,
) -> ValkeyResult {
    reply_with_cleaned_samples(ctx, samples, &result.anomalies, direction);
    Ok(ValkeyValue::NoReply)
}

fn reply_with_cleaned_samples(
    ctx: &ReplyContext,
    samples: &[Sample],
    outliers: &[Anomaly],
    direction: AnomalyDirection,
) {
    if outliers.is_empty() {
        return reply_with_samples(ctx, samples);
    }

    let excluded_indices: IntSet<usize> = outliers
        .iter()
        .filter(|anomaly| anomaly.signal.matches_direction(direction))
        .map(|anomaly| anomaly.index)
        .collect();

    let kept = samples.iter().enumerate().filter_map(|(idx, sample)| {
        if excluded_indices.contains(&idx) {
            None
        } else {
            Some(sample)
        }
    });
    reply_with_counted_array(ctx, kept, |sample| reply_with_sample(ctx, sample));
}

/// Returns anomalies only as a list of tuples (timestamp, value, anomaly_direction, score)
fn reply_with_anomalies(
    ctx: &ReplyContext,
    result: &AnomalyResult,
    samples: &[Sample],
    direction: AnomalyDirection,
) {
    // Collect only the anomalies
    let matching = result.anomalies.iter().filter_map(|outlier| {
        if !outlier.signal.matches_direction(direction) {
            return None;
        }
        samples.get(outlier.index).map(|sample| (outlier, sample))
    });
    reply_with_counted_array(ctx, matching, |(outlier, sample)| {
        reply_with_outlier(ctx, outlier, sample);
    });
}

fn reply_output_full(
    ctx: &ReplyContext,
    result: AnomalyResult,
    samples: &[Sample],
    direction: AnomalyDirection,
    options: &AnomalyOptions,
) -> ValkeyResult {
    let mut map_len = 4; // method, direction, samples, parameters
    if result.method_info.is_some() {
        map_len += 1;
    }
    if options.seasonality.is_some() {
        map_len += 1;
    }

    ctx.reply_with_map(map_len);

    // Add method info
    ctx.reply_with_string("method");
    ctx.reply_with_string(result.method.short_name());
    ctx.reply_with_string("direction");
    ctx.reply_with_string(direction.name());

    // Add samples with scores and signal
    ctx.reply_with_string("samples");
    reply_with_samples_scores_and_signals(
        ctx,
        samples,
        &result.anomalies,
        &result.scores,
        direction,
    );

    // Add parameters
    ctx.reply_with_string("parameters");
    reply_with_parameters(ctx, &options.options, result.threshold);

    // Add seasonality info if available
    if let Some(seasonality) = &options.seasonality {
        ctx.reply_with_string("seasonality");
        match seasonality {
            Seasonality::Auto => {
                ctx.reply_with_map(1);
                ctx.reply_with_string("method");
                ctx.reply_with_string("auto");
            }
            Seasonality::Periods(periods) => {
                ctx.reply_with_map(1);
                ctx.reply_with_string("periods");
                ctx.reply_with_array(periods.len());
                for p in periods {
                    ctx.reply_with_integer(*p as i64);
                }
            }
        }
    }

    // Add method-specific info if available
    if let Some(method_info) = result.method_info {
        ctx.reply_with_string("method_info");
        match method_info {
            MethodInfo::Fenced {
                lower_fence,
                upper_fence,
                center_line,
            } => {
                let mut map_len: usize = 2;
                if center_line.is_some() {
                    map_len += 1;
                }
                ctx.reply_with_map(map_len);
                ctx.reply_with_string("lower_fence");
                ctx.reply_with_double(lower_fence);
                ctx.reply_with_string("upper_fence");
                ctx.reply_with_double(upper_fence);
                if let Some(center) = center_line {
                    ctx.reply_with_string("center_line");
                    ctx.reply_with_double(center);
                }
            }
            MethodInfo::Spc {
                control_limits,
                center_line,
            } => {
                ctx.reply_with_map(2);

                ctx.reply_with_string("control_limits");
                ctx.reply_with_array(2);
                ctx.reply_with_double(control_limits.0);
                ctx.reply_with_double(control_limits.1);

                ctx.reply_with_string("center_line");
                ctx.reply_with_double(center_line);
            }
        }
    }

    Ok(ValkeyValue::NoReply)
}

fn reply_with_samples(ctx: &ReplyContext, samples: &[Sample]) {
    ctx.reply_with_array(samples.len());
    for sample in samples {
        reply_with_sample(ctx, sample);
    }
}

fn reply_with_samples_scores_and_signals(
    ctx: &ReplyContext,
    samples: &[Sample],
    anomalies: &[Anomaly],
    scores: &[f64],
    direction: AnomalyDirection,
) {
    if anomalies.is_empty() {
        ctx.reply_with_array(samples.len());
        for (sample, &score) in samples.iter().zip(scores.iter()) {
            ctx.reply_with_array(4);
            ctx.reply_with_integer(sample.timestamp);
            ctx.reply_with_double(sample.value);
            ctx.reply_with_double(score);
            ctx.reply_with_integer(0);
        }
        return;
    }

    let map: IntMap<usize, &Anomaly> = anomalies
        .iter()
        .map(|anomaly| (anomaly.index, anomaly))
        .collect();

    ctx.reply_with_array(samples.len());

    for (idx, (sample, &score)) in samples.iter().zip(scores.iter()).enumerate() {
        let mut signal = 0;

        if let Some(anomaly) = map
            .get(&idx)
            .filter(|a| a.signal.matches_direction(direction))
        {
            signal = anomaly.signal as i64;
        }

        ctx.reply_with_array(4);
        ctx.reply_with_integer(sample.timestamp);
        ctx.reply_with_double(sample.value);
        ctx.reply_with_double(score);
        ctx.reply_with_integer(signal);
    }
}

fn reply_with_outlier(ctx: &ReplyContext, outlier: &Anomaly, sample: &Sample) {
    ctx.reply_with_array(4);
    ctx.reply_with_integer(sample.timestamp);
    ctx.reply_with_double(sample.value);
    ctx.reply_with_integer(outlier.signal as i64);
    ctx.reply_with_double(outlier.score);
}

fn reply_with_parameters(
    ctx: &ReplyContext,
    options: &AnomalyDetectionMethodOptions,
    threshold: f64,
) {
    match options {
        AnomalyDetectionMethodOptions::Ewma(alpha) => {
            ctx.reply_with_map(1);
            ctx.reply_with_string("alpha");
            ctx.reply_with_double(alpha.unwrap_or(EWMA_DEFAULT_ALPHA));
        }
        AnomalyDetectionMethodOptions::ZScore(_)
        | AnomalyDetectionMethodOptions::ModifiedZScore(_)
        | AnomalyDetectionMethodOptions::InterQuartileRange(_) => {
            ctx.reply_with_map(1);
            ctx.reply_with_string("threshold");
            ctx.reply_with_double(threshold);
        }
        AnomalyDetectionMethodOptions::SmoothedZScore(opts) => {
            ctx.reply_with_map(3);
            ctx.reply_with_string("threshold");
            ctx.reply_with_double(opts.threshold);
            ctx.reply_with_string("lag");
            ctx.reply_with_integer(opts.lag as i64);
            ctx.reply_with_string("influence");
            ctx.reply_with_double(opts.influence);
        }
        AnomalyDetectionMethodOptions::Mad(opts)
        | AnomalyDetectionMethodOptions::DoubleMAD(opts) => {
            ctx.reply_with_map(2);
            ctx.reply_with_string("threshold");
            ctx.reply_with_double(opts.k);
            ctx.reply_with_string("estimator");
            ctx.reply_with_string(opts.estimator.alias());
        }
        AnomalyDetectionMethodOptions::Rcf(opts) => {
            let mut map_len = 3; // num_trees, sample_size, threshold
            if opts.time_decay.is_some() {
                map_len += 1;
            }
            if opts.shingle_size.is_some() {
                map_len += 1;
            }
            if opts.output_after.is_some() {
                map_len += 1;
            }
            ctx.reply_with_map(map_len);

            ctx.reply_with_string("num_trees");
            ctx.reply_with_integer(opts.num_trees.unwrap_or(RCF_DEFAULT_NUM_TREES) as i64);
            ctx.reply_with_string("sample_size");
            ctx.reply_with_integer(opts.sample_size.unwrap_or(RCF_DEFAULT_SAMPLE_SIZE) as i64);

            if let Some(threshold_opt) = &opts.threshold {
                match threshold_opt {
                    RCFThreshold::Contamination(c) => {
                        ctx.reply_with_string("contamination");
                        ctx.reply_with_double(*c);
                    }
                    RCFThreshold::StdDev(s) => {
                        ctx.reply_with_string("threshold");
                        ctx.reply_with_double(*s);
                    }
                }
            } else {
                // Always include threshold, even if default
                ctx.reply_with_string("threshold");
                ctx.reply_with_double(threshold);
            }

            if let Some(decay) = opts.time_decay {
                ctx.reply_with_string("decay");
                ctx.reply_with_double(decay);
            }
            if let Some(shingle) = opts.shingle_size {
                ctx.reply_with_string("shingle_size");
                ctx.reply_with_integer(shingle as i64);
            }
            if let Some(warmup) = opts.output_after {
                ctx.reply_with_string("output_after");
                ctx.reply_with_integer(warmup as i64);
            }
        }
        AnomalyDetectionMethodOptions::Esd(opts) => {
            let o = opts.clone().unwrap_or_default();
            let mut map_len = 1; // alpha
            if o.max_outliers.is_some() {
                map_len += 1;
            }
            ctx.reply_with_map(map_len);
            ctx.reply_with_string("alpha");
            ctx.reply_with_double(o.alpha);
            if let Some(max) = o.max_outliers {
                ctx.reply_with_string("max_outliers");
                ctx.reply_with_integer(max as i64);
            }
        }
        AnomalyDetectionMethodOptions::Cusum => {
            ctx.reply_with_map(0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::series::chunks::{ChunkOps, GorillaChunk, TimeSeriesChunk};

    /// One chunk of `samples` constant values, the cheapest to hold and the slowest to scan.
    fn one_chunk_series(samples: i64) -> TimeSeries {
        let mut chunk = TimeSeriesChunk::Gorilla(GorillaChunk::with_max_size(1 << 20));
        for i in 0..samples {
            let sample = Sample {
                timestamp: i * 1000,
                value: 1.0,
            };
            chunk.add_sample(&sample).unwrap();
        }
        let mut series = TimeSeries::default();
        series.chunks.push(chunk);
        series.update_state_from_chunks();
        series
    }

    #[test]
    fn a_busy_lane_scan_keeps_a_cheap_range_and_refuses_the_rest() {
        let series = one_chunk_series(10_000);
        let over_5000 = |samples| samples > 5000;
        // Narrow, wherever it sits in the chunk.
        assert!(fits_inline_on_busy_lane(&series, 0, 99_000, over_5000));
        assert!(fits_inline_on_busy_lane(
            &series, 9_900_000, 9_999_000, over_5000
        ));
        // Too many samples for the main thread: still the lane's, which is full.
        assert!(!fits_inline_on_busy_lane(&series, 0, 9_999_000, over_5000));
    }

    #[test]
    fn a_busy_lane_scan_gives_up_at_its_budget() {
        let samples = BUSY_LANE_SCAN_BUDGET as i64 + 10;
        let series = one_chunk_series(samples);
        let never = |_| false;
        // In reach of the budget, then just past it.
        let reachable = (BUSY_LANE_SCAN_BUDGET as i64 - 1) * 1000;
        assert!(fits_inline_on_busy_lane(
            &series, reachable, reachable, never
        ));
        let last = (samples - 1) * 1000;
        assert!(!fits_inline_on_busy_lane(&series, last, last, never));
    }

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

    fn rcf_options_with_shingle(shingle_size: usize) -> AnomalyOptions {
        AnomalyOptions {
            options: AnomalyDetectionMethodOptions::Rcf(RCFOptions {
                shingle_size: Some(shingle_size),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn finite_sample_count_skips_nan_and_infinities() {
        let values = [1.0, f64::NAN, 2.0, f64::INFINITY, f64::NEG_INFINITY, 3.0];
        let samples: Vec<Sample> = values
            .iter()
            .enumerate()
            .map(|(i, &v)| Sample::new(i as i64, v))
            .collect();
        assert_eq!(finite_sample_count(&samples), 3);
    }

    #[test]
    fn validate_rcf_shingle_size_is_bounded_by_the_finite_samples() {
        let options = rcf_options_with_shingle(12);

        let err = validate_rcf_shingle_size(&options, 10)
            .expect_err("a shingle larger than the finite samples must be rejected");
        assert!(
            err.to_string()
                .contains("SHINGLE_SIZE (12) cannot exceed the number of finite samples (10)"),
            "unexpected error message: {err}"
        );

        validate_rcf_shingle_size(&options, 12).expect("a shingle equal to the count is valid");
        validate_rcf_shingle_size(&options, 15).expect("a shingle below the count is valid");
    }

    #[test]
    fn validate_rcf_shingle_size_ignores_other_methods() {
        let options = AnomalyOptions {
            options: AnomalyDetectionMethodOptions::Cusum,
            ..Default::default()
        };
        validate_rcf_shingle_size(&options, 0).expect("only RCF has a shingle size");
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
