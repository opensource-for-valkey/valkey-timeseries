use crate::aggregators::{AggregationType, BucketAlignment, BucketTimestamp, ReducerSupport};
use crate::common::Timestamp;
use crate::common::binop::ComparisonOperator;
use crate::common::humanize::humanize_duration;
use crate::common::rounding::{
    MAX_DECIMAL_DIGITS, MAX_SIGNIFICANT_DIGITS, MIN_SIGNIFICANT_DIGITS, RoundingStrategy,
};
use crate::common::time::{current_time_millis, timestamp_to_system_time};
use crate::config::is_strict_rts_compat;
use crate::error_consts;
use crate::join::{AsOfJoinOptions, AsOfJoinStrategy, JoinOptions, JoinReducer, JoinType};
use crate::labels::filters::SeriesSelector;
use crate::labels::{Label, MAX_LABELS_PER_SERIES, parse_series_selector, validate_query_regexes};
use crate::parser::number::parse_number;
use crate::parser::{
    ParseError, metric_name::parse_metric_name as parse_metric, parse_nonnegative_duration_value,
    timestamp::parse_timestamp as parse_timestamp_internal, timestamp::timestamp_error,
};
use crate::promql::engine::promql_config::PromqlConfig;
use crate::promql::{check_operator_chains, check_query_depth, duration_ms};
use crate::series::chunks::{ChunkEncoding, MAX_CHUNK_SIZE, MIN_CHUNK_SIZE};
use crate::series::request_types::{
    AggregationOptions, AggregatorConfig, MAX_AGGREGATIONS, MRangeOptions, MatchFilterOptions,
    MetaDateRangeFilter, NRangeOptions, RangeGroupingOptions, RangeOptions, ValueComparisonFilter,
};
use crate::series::types::{DuplicatePolicy, ValueFilter};
use crate::series::{TimestampRange, TimestampValue};
use ahash::AHashSet;
use promql_parser::parser::{EvalStmt, Expr};
use smallvec::SmallVec;
use std::fmt::Display;
use std::iter::{Peekable, Skip};
use std::time::{Duration, SystemTime};
use std::vec::IntoIter;
use valkey_module::{NextArg, ValkeyError, ValkeyResult, ValkeyString};

pub const MAX_TS_VALUES_FILTER: usize = 128;

macro_rules! command_arg_tokens {
    ( $( $variant:ident => $lit:literal ),+ $(,)? ) => {
        #[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Default)]
        // Only the token round-trip test iterates the variants.
        #[cfg_attr(test, derive(strum_macros::EnumIter))]
        pub enum CommandArgToken {
            $(
                $variant,
            )+
            #[default]
            Invalid,
        }

        impl CommandArgToken {
            #[allow(dead_code)]
            pub fn as_str(&self) -> &'static str {
                match self {
                    $(
                        CommandArgToken::$variant => $lit,
                    )+
                    CommandArgToken::Invalid => "INVALID",
                }
            }
        }

        pub(crate) fn parse_command_arg_token(arg: &[u8]) -> Option<CommandArgToken> {
            hashify::map_ignore_case!(
                arg,
                CommandArgToken,
                $(
                    $lit => CommandArgToken::$variant,
                )+
            ).copied()
        }
    };
}

command_arg_tokens! {
    Aggregation => "AGGREGATION",
    Align => "ALIGN",
    AllowExactMatch => "ALLOW_EXACT_MATCH",
    Anti => "ANTI",
    AsOf => "ASOF",
    BucketTimestamp => "BUCKETTIMESTAMP",
    ChunkSize => "CHUNK_SIZE",
    Compressed => "COMPRESSED",
    Compression => "COMPRESSION",
    Count => "COUNT",
    DecimalDigits => "DECIMAL_DIGITS",
    Direction => "DIRECTION",
    DuplicatePolicy => "DUPLICATE_POLICY",
    Empty => "EMPTY",
    Encoding => "ENCODING",
    End => "END",
    ExcludeEmpty => "EXCLUDEEMPTY",
    False => "FALSE",
    Filter => "FILTER",
    FilterByTs => "FILTER_BY_TS",
    FilterByValue => "FILTER_BY_VALUE",
    FilterByRange => "FILTER_BY_RANGE",
    Full => "FULL",
    GroupBy => "GROUPBY",
    Ignore => "IGNORE",
    Inner => "INNER",
    Label => "LABEL",
    Labels => "LABELS",
    Latest => "LATEST",
    Left => "LEFT",
    Limit => "LIMIT",
    Local => "LOCAL",
    LookbackDelta => "LOOKBACK_DELTA",
    Match => "MATCH",
    Metric => "METRIC",
    Method => "METHOD",
    Name => "NAME",
    Nearest => "NEAREST",
    Next => "NEXT",
    Not => "NOT",
    OnDuplicate => "ON_DUPLICATE",
    Output => "OUTPUT",
    Previous => "PREVIOUS",
    Prior => "PRIOR",
    Reduce => "REDUCE",
    Retention => "RETENTION",
    Right => "RIGHT",
    Rounding => "ROUNDING",
    Seasonality => "SEASONALITY",
    SelectedLabels => "SELECTED_LABELS",
    Semi => "SEMI",
    SignificantDigits => "SIGNIFICANT_DIGITS",
    Start => "START",
    Step => "STEP",
    HashTag => "HASHTAG",
    Time => "TIME",
    Timeout => "TIMEOUT",
    Timestamp => "TIMESTAMP",
    True => "TRUE",
    Uncompressed => "UNCOMPRESSED",
    WithLabels => "WITHLABELS",
}

impl Display for CommandArgToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

pub type CommandArgIterator = Peekable<Skip<IntoIter<ValkeyString>>>;

pub fn parse_timestamp(arg: &str) -> ValkeyResult<Timestamp> {
    if arg == "*" {
        return Ok(current_time_millis());
    }
    parse_timestamp_internal(arg).map_err(|e| ValkeyError::Str(timestamp_error(&e)))
}

pub fn parse_timestamp_arg(arg: &str, name: &str) -> Result<TimestampValue, ValkeyError> {
    parse_timestamp_range_value(arg).map_err(|_e| {
        let msg = format!("TSDB: invalid {name} timestamp");
        ValkeyError::String(msg)
    })
}

/// Parse a PromQL timestamp argument (`TS.QUERY TIME`, `TS.QUERYRANGE START`/`END`).
///
/// A plain integer's unit is judged by its magnitude ([`scale_integer_timestamp`]), so the
/// Prometheus HTTP API's seconds (`TIME 1672531200`) and this module's milliseconds
/// (`TIME 1672531200000`) name the same instant; below 2^32 it is seconds, so `TIME 2` is
/// 2000 ms. Everything else is read as by [`parse_timestamp_arg`]: a number with a fraction
/// or exponent is seconds, and RFC 3339 strings, `*`, `+`, `-` and offsets with a unit
/// (`-1h`) are accepted. A signed integer is not an offset: `+5000` is `5000`, and `-5000`
/// is refused as negative.
pub(super) fn parse_promql_time_arg(arg: &str, name: &str) -> Result<TimestampValue, ValkeyError> {
    match arg.parse::<i64>() {
        Ok(ts) if ts >= 0 => Ok(TimestampValue::Specific(scale_integer_timestamp(ts))),
        _ => parse_timestamp_arg(arg, name),
    }
}

/// A plain integer timestamp in seconds, milliseconds, microseconds or nanoseconds, judged by
/// magnitude, as milliseconds. Below 2^32 it is seconds, as in Prometheus' HTTP API.
fn scale_integer_timestamp(ts: i64) -> i64 {
    match ts {
        ts if ts >= (1 << 32) * 1_000_000 => ts / 1_000_000,
        ts if ts >= (1 << 32) * 1_000 => ts / 1_000,
        ts if ts >= (1 << 32) => ts,
        ts => ts.saturating_mul(1_000),
    }
}

pub fn parse_timestamp_range_value(arg: &str) -> ValkeyResult<TimestampValue> {
    TimestampValue::try_from(arg)
}

fn parse_duration_arg(arg: &ValkeyString) -> ValkeyResult<Duration> {
    if let Ok(value) = arg.parse_integer() {
        if value < 0 {
            return Err(ValkeyError::Str(
                "TSDB: invalid duration, must be a non-negative integer",
            ));
        }
        return Ok(Duration::from_millis(value as u64));
    }
    let value_str = arg.to_string_lossy();
    parse_nonnegative_duration(&value_str)
}

/// Parse a bucket duration (the `AGGREGATION <aggregator> <bucketDuration>` operand,
/// shared by the range family and TS.CREATERULE).
///
/// A zero duration reaches the bucket-boundary modulo in the aggregation iterator,
/// so it must be rejected here rather than deeper: `bucket_duration` is also
/// persisted with a compaction rule, where a zero would survive a reload.
pub fn parse_bucket_duration_arg(arg: &ValkeyString) -> ValkeyResult<Duration> {
    if let Ok(value) = arg.parse_integer() {
        return bucket_duration_from_millis(value);
    }
    parse_bucket_duration_str(&arg.to_string_lossy())
}

/// String form of [`parse_bucket_duration_arg`], for callers holding a `&str`.
pub fn parse_bucket_duration_str(arg: &str) -> ValkeyResult<Duration> {
    if let Ok(value) = arg.parse::<i64>() {
        return bucket_duration_from_millis(value);
    }
    let duration = parse_nonnegative_duration(arg)
        .map_err(|_| ValkeyError::Str(error_consts::CANNOT_PARSE_AGGREGATION))?;
    if duration.is_zero() {
        return Err(ValkeyError::Str(error_consts::BUCKET_DURATION_TOO_SMALL));
    }
    Ok(duration)
}

fn bucket_duration_from_millis(value: i64) -> ValkeyResult<Duration> {
    if value <= 0 {
        return Err(ValkeyError::Str(error_consts::BUCKET_DURATION_TOO_SMALL));
    }
    Ok(Duration::from_millis(value as u64))
}

/// A nonnegative duration operand (`RETENTION`, `IGNORE`, `BLOCK`, ...) as a `Duration`.
pub fn parse_nonnegative_duration(arg: &str) -> ValkeyResult<Duration> {
    parse_nonnegative_duration_ms(arg).map(|d| Duration::from_millis(d as u64))
}

/// A nonnegative duration operand in milliseconds; `TSDB: invalid duration` otherwise.
pub fn parse_nonnegative_duration_ms(arg: &str) -> ValkeyResult<i64> {
    parse_nonnegative_duration_value(arg)
        .map_err(|_| ValkeyError::Str(error_consts::INVALID_DURATION))
}

pub fn parse_metric_name(arg: &str) -> ValkeyResult<Vec<Label>> {
    parse_metric(arg).map_err(|e| {
        ValkeyError::Str(match e {
            ParseError::TooManyLabels => error_consts::TOO_MANY_LABELS,
            _ => error_consts::INVALID_METRIC_NAME,
        })
    })
}

/// Parse a float value for use in a command argument, specifically ADD, MADD, and INCRBY/DECRBY.
pub fn parse_value_arg(arg: &ValkeyString) -> ValkeyResult<f64> {
    hashify::fnc_map_ignore_case!(arg.as_slice(),
        b"inf" => return Ok(f64::INFINITY),
        b"-inf" => return Ok(f64::NEG_INFINITY),
        b"nan" => return Ok(f64::NAN),
        b"+nan" => return Ok(f64::NAN),
        _ => {}
    );
    arg.parse_float()
        .map_err(|_| ValkeyError::Str(error_consts::INVALID_VALUE))
}

pub fn parse_join_operator(arg: &str) -> ValkeyResult<JoinReducer> {
    JoinReducer::try_from(arg)
}

pub fn parse_chunk_size(arg: &str) -> ValkeyResult<usize> {
    fn get_error_result() -> ValkeyResult<usize> {
        let msg = format!(
            "TSDB: CHUNK_SIZE value must be a multiple of 8 in the range [{MIN_CHUNK_SIZE} .. {MAX_CHUNK_SIZE}]"
        );
        Err(ValkeyError::String(msg))
    }

    if arg.is_empty() {
        return Err(ValkeyError::Str(error_consts::CANNOT_PARSE_CHUNK_SIZE));
    }

    let chunk_size =
        parse_number(arg).map_err(|_e| ValkeyError::Str(error_consts::CANNOT_PARSE_CHUNK_SIZE))?;

    if chunk_size != chunk_size.floor() {
        return get_error_result();
    }
    let chunk_size = chunk_size as usize;

    if !(MIN_CHUNK_SIZE..=MAX_CHUNK_SIZE).contains(&chunk_size) || !chunk_size.is_multiple_of(8) {
        return get_error_result();
    }

    Ok(chunk_size)
}

pub fn parse_chunk_compression(args: &mut CommandArgIterator) -> ValkeyResult<ChunkEncoding> {
    if let Ok(next) = args.next_str() {
        ChunkEncoding::try_from(next)
            .map_err(|_| ValkeyError::Str(error_consts::INVALID_CHUNK_ENCODING))
    } else {
        // RTS reports a trailing ENCODING with no value as wrong arity.
        Err(ValkeyError::WrongArity)
    }
}

pub fn parse_duplicate_policy(args: &mut CommandArgIterator) -> ValkeyResult<DuplicatePolicy> {
    if let Ok(next) = args.next_str() {
        DuplicatePolicy::try_from(next)
            .map_err(|_| ValkeyError::Str(error_consts::INVALID_DUPLICATE_POLICY))
    } else {
        Err(ValkeyError::Str(error_consts::MISSING_DUPLICATE_POLICY))
    }
}

pub fn parse_timestamp_range(args: &mut CommandArgIterator) -> ValkeyResult<TimestampRange> {
    let first_arg = args.next_str()?;
    let start = parse_timestamp_range_value(first_arg)
        .map_err(|_e| ValkeyError::Str(error_consts::INVALID_START_TIMESTAMP))?;
    let end_value = if let Ok(arg) = args.next_str() {
        parse_timestamp_range_value(arg)
            .map_err(|_e| ValkeyError::Str(error_consts::INVALID_END_TIMESTAMP))?
    } else {
        TimestampValue::Latest
    };
    TimestampRange::new(start, end_value)
}

pub fn parse_retention(args: &mut CommandArgIterator) -> ValkeyResult<Duration> {
    if let Ok(next) = args.next_str() {
        parse_nonnegative_duration(next)
            .map_err(|_e| ValkeyError::Str(error_consts::CANNOT_PARSE_RETENTION))
    } else {
        Err(ValkeyError::Str(error_consts::CANNOT_PARSE_RETENTION))
    }
}

pub fn parse_timestamp_filter(
    args: &mut CommandArgIterator,
    stop_tokens: &[CommandArgToken],
) -> ValkeyResult<Vec<Timestamp>> {
    // FILTER_BY_TS already seen
    let mut values: Vec<Timestamp> = Vec::new();

    while !is_stop_token_or_end(args, stop_tokens) {
        let arg = args
            .next_str()
            .map_err(|_| ValkeyError::Str(error_consts::INVALID_TIMESTAMP_FILTER))?;

        // An unparseable entry is reported as a FILTER_BY_TS argument problem
        // rather than a bare "invalid timestamp": the list is the operand.
        let timestamp = parse_timestamp(arg)
            .map_err(|_| ValkeyError::Str(error_consts::INVALID_TIMESTAMP_FILTER))?;

        values.push(timestamp);

        if values.len() > MAX_TS_VALUES_FILTER {
            return Err(ValkeyError::Str(
                error_consts::TOO_MANY_TIMESTAMP_FILTER_VALUES,
            ));
        }
    }

    if values.is_empty() {
        return Err(ValkeyError::Str(
            error_consts::MISSING_TIMESTAMP_FILTER_VALUE,
        ));
    }

    Ok(values)
}

pub fn parse_value_filter(args: &mut CommandArgIterator) -> ValkeyResult<ValueFilter> {
    let min_arg = args
        .next_str()
        .map_err(|_| ValkeyError::Str(error_consts::FILTER_BY_VALUE_MISSING_ARGS))?;
    let min =
        parse_number(min_arg).map_err(|_| ValkeyError::Str(error_consts::CANNOT_PARSE_MIN))?;
    let max_arg = args
        .next_str()
        .map_err(|_| ValkeyError::Str(error_consts::FILTER_BY_VALUE_MISSING_ARGS))?;
    let max =
        parse_number(max_arg).map_err(|_| ValkeyError::Str(error_consts::CANNOT_PARSE_MAX))?;
    if min.is_nan() {
        return Err(ValkeyError::Str(error_consts::CANNOT_PARSE_MIN));
    }
    if max.is_nan() {
        return Err(ValkeyError::Str(error_consts::CANNOT_PARSE_MAX));
    }
    // min > max is deliberately not rejected: it matches no sample, which is
    // what RTS replies for the same input.
    ValueFilter::new(min, max)
}

/// Parse a COUNT operand. The value must be >= 1: zero is rejected rather than
/// treated as "return no samples", so that a caller can not silently receive an
/// empty reply from a typo.
pub fn parse_count_arg(args: &mut CommandArgIterator) -> ValkeyResult<usize> {
    let next = args
        .next_arg()
        .map_err(|_| ValkeyError::Str(error_consts::MISSING_COUNT_VALUE))?;
    let count = next
        .parse_integer()
        .map_err(|_| ValkeyError::Str(error_consts::CANNOT_PARSE_COUNT))?;
    if count < 1 {
        return Err(ValkeyError::Str(error_consts::INVALID_COUNT_VALUE));
    }
    Ok(count as usize)
}

fn expect_next_token(args: &mut CommandArgIterator, expected: CommandArgToken) -> ValkeyResult<()> {
    let found = args.next_str()?;
    let Some(found_token) = parse_command_arg_token(found.as_bytes()) else {
        let msg = format!(
            "TSDB: expected \"{}\", found \"{found}\"",
            expected.as_str()
        );
        return Err(ValkeyError::String(msg));
    };

    if found_token != expected {
        let msg = format!(
            "TSDB: expected \"{}\", found \"{found}\"",
            expected.as_str()
        );
        return Err(ValkeyError::String(msg));
    }

    Ok(())
}

pub(crate) fn advance_if_next_token_one_of(
    args: &mut CommandArgIterator,
    tokens: &[CommandArgToken],
) -> Option<CommandArgToken> {
    if let Some(next) = args.peek()
        && let Some(token) = parse_command_arg_token(next)
        && tokens.contains(&token)
    {
        args.next();
        return Some(token);
    }
    None
}

pub(super) fn peek_token(args: &mut CommandArgIterator) -> Option<CommandArgToken> {
    args.peek().and_then(|next| parse_command_arg_token(next))
}

pub(super) fn parse_optional_token_block(
    args: &mut CommandArgIterator,
    valid_tokens: &[CommandArgToken],
    max_tokens: usize,
    mut handle: impl FnMut(CommandArgToken, &mut CommandArgIterator) -> ValkeyResult<()>,
) -> ValkeyResult<()> {
    let mut consumed = 0usize;
    while consumed < max_tokens {
        let Some(token) = advance_if_next_token_one_of(args, valid_tokens) else {
            break;
        };
        handle(token, args)?;
        consumed += 1;
    }
    Ok(())
}

fn is_stop_token_or_end(args: &mut CommandArgIterator, stop_tokens: &[CommandArgToken]) -> bool {
    let Some(token) = peek_token(args) else {
        return args.peek().is_none(); // end => true, non-token => false
    };
    stop_tokens.contains(&token)
}

fn for_each_arg_until_stop(
    args: &mut CommandArgIterator,
    stop_tokens: &[CommandArgToken],
    mut f: impl FnMut(&str) -> ValkeyResult<()>,
) -> ValkeyResult<()> {
    while !is_stop_token_or_end(args, stop_tokens) {
        let arg = args.next_str()?;
        f(arg)?;
    }
    Ok(())
}

pub fn parse_label_list(
    args: &mut CommandArgIterator,
    stop_tokens: &[CommandArgToken],
) -> ValkeyResult<Vec<String>> {
    // Kept in the requested order: SELECTED_LABELS replies list the labels in the order they
    // were asked for (as the reference does), and a set here used to sort them. The set only
    // detects duplicates.
    let mut labels: Vec<String> = Vec::new();
    let mut seen: AHashSet<String> = AHashSet::new();

    for_each_arg_until_stop(args, stop_tokens, |label| {
        if seen.contains(label) {
            return Err(ValkeyError::Str(error_consts::DUPLICATE_LABEL));
        }
        if labels.len() == MAX_LABELS_PER_SERIES {
            return Err(ValkeyError::Str(error_consts::TOO_MANY_LABELS));
        }
        seen.insert(label.to_string());
        labels.push(label.to_string());
        Ok(())
    })?;

    Ok(labels)
}

/// An `AGGREGATION` list element paired with its optional inline condition,
/// e.g. the `(CountIf, Some(>5))` parsed from `countif>5`.
type AggregationListElement = (AggregationType, Option<ValueComparisonFilter>);

/// Split an aggregator token into its bare name and optional inline-condition
/// substring, e.g. `countif>=5` -> (`"countif"`, `Some(">=5")`); a name with no
/// condition at all (`avg`) yields `None`. No aggregator name contains `<`,
/// `>`, `=`, or `!`, so the first such character unambiguously marks where the
/// name ends.
pub(crate) fn split_aggregator_condition(part: &str) -> ValkeyResult<(&str, Option<&str>)> {
    match part.find(['<', '>', '=', '!']) {
        Some(0) => Err(ValkeyError::Str(error_consts::INVALID_AGGREGATION_LIST)),
        Some(op) => Ok((&part[..op], Some(&part[op..]))),
        None => Ok((part, None)),
    }
}

/// Split the suffix of an inline condition (e.g. `>5`, `<=2.5`) into its
/// operator and value substring. Two-character operators are tried before
/// one-character ones so `>=`/`<=` aren't parsed as a truncated `>`/`<`
/// followed by a malformed value.
fn split_condition_operator(cond_str: &str) -> Option<(ComparisonOperator, &str)> {
    [2usize, 1usize].into_iter().find_map(|len| {
        let prefix = cond_str.get(..len)?;
        let operator = ComparisonOperator::try_from(prefix).ok()?;
        Some((operator, &cond_str[len..]))
    })
}

/// Parse the suffix of an inline per-aggregator condition, e.g. `>5` or
/// `<=2.5` (the part following the name in `countif>5`).
pub(crate) fn parse_inline_condition(cond_str: &str) -> ValkeyResult<ValueComparisonFilter> {
    let (operator, value_str) = split_condition_operator(cond_str).ok_or(ValkeyError::Str(
        error_consts::INVALID_AGGREGATION_CONDITION,
    ))?;
    if value_str.is_empty() {
        return Err(ValkeyError::Str(
            error_consts::INVALID_AGGREGATION_CONDITION,
        ));
    }
    let value = value_str
        .parse::<f64>()
        .map_err(|_e| ValkeyError::Str(error_consts::INVALID_AGGREGATION_CONDITION))?;
    Ok(ValueComparisonFilter { operator, value })
}

/// Parse one element of a comma-separated `AGGREGATION` list: either a bare
/// aggregator name (`avg`) or one carrying its own inline condition
/// (`countif>5`). The inline form is the only way to attach a condition to
/// an aggregator; each element in the list can use a different one. Whether
/// the condition is required, optional, or disallowed for a given aggregator
/// is enforced later by [`AggregatorConfig::new`].
fn parse_aggregation_list_element(part: &str) -> ValkeyResult<AggregationListElement> {
    let (name, cond_str) = split_aggregator_condition(part)?;
    let aggregation = AggregationType::try_from(name)?;
    let condition = cond_str.map(parse_inline_condition).transpose()?;
    Ok((aggregation, condition))
}

/// Parse the comma-separated aggregator list of an AGGREGATION clause, e.g.
/// `avg`, `avg,max,count`, or with inline per-aggregator conditions,
/// `countif>5,sumif<=2`. Order is preserved (it defines the output
/// column order), duplicate aggregator *types* are rejected regardless of any
/// inline condition, and the list is capped at [`MAX_AGGREGATIONS`].
fn parse_aggregation_list(agg_str: &str) -> ValkeyResult<SmallVec<[AggregationListElement; 2]>> {
    let mut elements: SmallVec<[AggregationListElement; 2]> = SmallVec::new();
    for part in agg_str.split(',') {
        if part.is_empty() {
            return Err(ValkeyError::Str(error_consts::INVALID_AGGREGATION_LIST));
        }
        let (aggregation, condition) = parse_aggregation_list_element(part)?;
        if elements.iter().any(|(ty, _)| *ty == aggregation) {
            let msg = format!("TSDB: duplicate aggregation '{}'", aggregation.name());
            return Err(ValkeyError::String(msg));
        }
        elements.push((aggregation, condition));
    }
    if elements.len() > MAX_AGGREGATIONS {
        return Err(ValkeyError::Str(error_consts::TOO_MANY_AGGREGATIONS));
    }
    Ok(elements)
}

pub fn parse_aggregation_options(
    args: &mut CommandArgIterator,
) -> ValkeyResult<AggregationOptions> {
    // AGGREGATION token already seen. A missing operand is a parse failure
    // ("Couldn't parse AGGREGATION"); a present but unrecognized aggregator name
    // is the distinct "Unknown aggregation type" reported by parse_aggregation_list.
    let agg_str = args
        .next_str()
        .map_err(|_e| ValkeyError::Str(error_consts::CANNOT_PARSE_AGGREGATION))?;
    let aggregators = parse_aggregation_list(agg_str)?;
    let bucket_duration_arg = args
        .next_arg()
        .map_err(|_e| ValkeyError::Str(error_consts::CANNOT_PARSE_AGGREGATION))?;
    let bucket_duration = parse_bucket_duration_arg(&bucket_duration_arg)?;

    let mut aggr: AggregationOptions = AggregationOptions {
        bucket_duration: bucket_duration.as_millis() as u64,
        timestamp_output: BucketTimestamp::Start,
        ..Default::default()
    };

    parse_aggregation_modifiers(args, &mut aggr)?;

    aggr.aggregations = build_aggregator_configs(aggregators)?;

    Ok(aggr)
}

/// Parse the trailing modifiers of an AGGREGATION clause (`ALIGN`, `BUCKETTIMESTAMP`,
/// `EMPTY`), which follow the bucket duration in any order. Shared by the single-clause
/// form and TS.NRANGE's per-key form, where one set of modifiers governs every key.
fn parse_aggregation_modifiers(
    args: &mut CommandArgIterator,
    aggr: &mut AggregationOptions,
) -> ValkeyResult<()> {
    const VALID_TOKENS: [CommandArgToken; 3] = [
        CommandArgToken::Align,
        CommandArgToken::Empty,
        CommandArgToken::BucketTimestamp,
    ];

    parse_optional_token_block(args, &VALID_TOKENS, 3, |token, args| match token {
        CommandArgToken::Empty => {
            aggr.report_empty = true;
            Ok(())
        }
        CommandArgToken::BucketTimestamp => {
            let next = args.next_str()?;
            aggr.timestamp_output = BucketTimestamp::try_from(next)?;
            Ok(())
        }
        CommandArgToken::Align => {
            let next = args.next_str()?;
            aggr.alignment = next.try_into()?;
            Ok(())
        }
        _ => Ok(()),
    })
}

/// Build the per-aggregator configs of an AGGREGATION clause from the parsed
/// list elements. Each element's inline condition (`countif>5`, parsed by
/// [`parse_aggregation_list_element`]) is passed straight through to
/// [`AggregatorConfig::new`], which rejects a condition-requiring aggregator
/// left without one and a condition attached to an aggregator that doesn't
/// accept one.
fn build_aggregator_configs(
    elements: SmallVec<[AggregationListElement; 2]>,
) -> ValkeyResult<SmallVec<[AggregatorConfig; 2]>> {
    elements
        .into_iter()
        .map(|(ty, condition)| AggregatorConfig::new(ty, condition))
        .collect()
}

/// ALIGN `start`/`end` need an explicit range bound: aligning to `start` is
/// meaningless when the start is `-` (earliest), and likewise `end` with `+`.
/// Shared by TS.RANGE and the TS.MRANGE family so both reject it identically.
fn validate_align_against_bounds(
    date_range: &TimestampRange,
    aggregation: Option<&AggregationOptions>,
) -> ValkeyResult<()> {
    let Some(aggregation) = aggregation else {
        return Ok(());
    };
    if date_range.start == TimestampValue::Earliest
        && aggregation.alignment == BucketAlignment::Start
    {
        return Err(ValkeyError::Str(
            error_consts::START_ALIGN_NEEDS_EXPLICIT_START,
        ));
    }
    if date_range.end == TimestampValue::Latest && aggregation.alignment == BucketAlignment::End {
        return Err(ValkeyError::Str(error_consts::END_ALIGN_NEEDS_EXPLICIT_END));
    }
    Ok(())
}

/// Whether an aggregator may be used as a `GROUPBY ... REDUCE` reducer. Matches
/// RedisTimeSeries' "Invalid reducer type" on the shared surface; the filtered extensions
/// (`countif`, `sumif`, ...) stay valid (tests/test_ts_mrange.py).
fn is_valid_reducer(agg: &AggregationType) -> bool {
    agg.reducer_support() != ReducerSupport::Invalid
}

pub(super) fn parse_grouping_params(
    args: &mut CommandArgIterator,
) -> ValkeyResult<RangeGroupingOptions> {
    // GROUPBY token already seen
    let label = args.next_str()?;

    expect_next_token(args, CommandArgToken::Reduce)
        .map_err(|_| ValkeyError::Str("TSDB: missing REDUCE"))?;

    let agg_str = args
        .next_str()
        .map_err(|_e| ValkeyError::Str("TSDB: error parsing grouping reducer"))?;

    let (name, cond_str) = split_aggregator_condition(agg_str)?;

    // GROUPBY ... REDUCE accepts a strict subset of the aggregators, matching
    // RedisTimeSeries: the scan-order-dependent (first/last) and time-weighted
    // (twa) aggregators are not reducers, and neither is any unknown name — all
    // are rejected with the same "Invalid reducer type" as the reference.
    let aggregator = AggregationType::try_from(name)
        .ok()
        .filter(is_valid_reducer)
        .ok_or(ValkeyError::Str(error_consts::INVALID_REDUCER_TYPE))?;

    let value_filter = cond_str.map(parse_inline_condition).transpose()?;
    let aggregation = AggregatorConfig::new(aggregator, value_filter)?;

    Ok(RangeGroupingOptions {
        group_label: label.to_string(),
        aggregation,
    })
}

pub fn parse_significant_digit_rounding(
    args: &mut CommandArgIterator,
) -> ValkeyResult<RoundingStrategy> {
    let next = args.next_u64()?;
    // Zero is rejected rather than accepted-and-ignored: "no significant digits" is not a
    // quantity. Omit the argument to leave values unrounded.
    if next < MIN_SIGNIFICANT_DIGITS as u64 || next > MAX_SIGNIFICANT_DIGITS as u64 {
        let msg = format!(
            "TSDB: SIGNIFICANT_DIGITS must be between {MIN_SIGNIFICANT_DIGITS} and {MAX_SIGNIFICANT_DIGITS}"
        );
        return Err(ValkeyError::String(msg));
    }
    Ok(RoundingStrategy::SignificantDigits(next as u8))
}

pub fn parse_decimal_digit_rounding(
    args: &mut CommandArgIterator,
) -> ValkeyResult<RoundingStrategy> {
    let next = args.next_u64()?;
    if next > MAX_DECIMAL_DIGITS as u64 {
        let msg = format!("TSDB: DECIMAL_DIGITS must be between 0 and {MAX_DECIMAL_DIGITS}");
        return Err(ValkeyError::String(msg));
    }
    Ok(RoundingStrategy::DecimalDigits(next as u8))
}

pub(crate) fn parse_ignore_options(args: &mut CommandArgIterator) -> ValkeyResult<(i64, f64)> {
    // A missing operand is reported as a parse failure of IGNORE itself, not as
    // wrong arity: that is what RTS replies for both `IGNORE` and `IGNORE <n>` at
    // the end of the argument list.
    let missing = || ValkeyError::Str(error_consts::CANNOT_PARSE_IGNORE);

    // ignoreMaxTimediff
    let mut str = args.next_str().map_err(|_| missing())?;
    let ignore_max_timediff = parse_nonnegative_duration_ms(str).map_err(|_| {
        // A negative time diff does not parse as a duration; report it as the
        // negative-argument case rather than as unparseable (RTS text).
        if parse_number(str).is_ok_and(|n| n < 0.0) {
            ValkeyError::Str(error_consts::NEGATIVE_IGNORE_VALUES)
        } else {
            ValkeyError::Str(error_consts::CANNOT_PARSE_IGNORE)
        }
    })?;
    // ignoreMaxValDiff
    str = args.next_str().map_err(|_| missing())?;
    let ignore_max_val_diff = parse_number(str)
        .ok()
        // NaN passed the `< 0.0` check below and was stored; RTS rejects it as unparseable.
        .filter(|v| !v.is_nan())
        .ok_or(ValkeyError::Str(error_consts::CANNOT_PARSE_IGNORE))?;
    if ignore_max_timediff < 0 || ignore_max_val_diff < 0.0 {
        return Err(ValkeyError::Str(error_consts::NEGATIVE_IGNORE_VALUES));
    }
    Ok((ignore_max_timediff, ignore_max_val_diff))
}

/// Rejects a filter set that has nothing to intersect against but the whole keyspace.
///
/// Commands take their filters as a list of selectors that are ANDed together, so boundedness
/// is a property of the list, not of any single selector: `TS.QUERYINDEX n=1 i!=a` is bounded
/// by `n=1` even though `i!=a` alone is not. One bounded selector anywhere in the list is
/// therefore enough. This mirrors RedisTimeSeries, whose `FILTER` list is conjunctive and
/// requires at least one positive matcher across the whole list.
///
/// Must be called by every command that assembles a complete filter set — validating a single
/// selector as it is parsed would reject legitimate multi-argument queries.
///
/// Reports `MISSING_FILTER`, the same text RTS uses, rather than naming the boundedness rule:
/// the condition is identical on both engines (verified across single- and multi-selector
/// lists), so a more descriptive message would be a gratuitous error-text divergence for a
/// client migrating from RedisTimeSeries. It is also what the empty-list check below reports.
pub fn validate_selector_list(selectors: &[SeriesSelector]) -> ValkeyResult<()> {
    if selectors.iter().any(SeriesSelector::is_bounded) {
        Ok(())
    } else {
        Err(ValkeyError::Str(error_consts::MISSING_FILTER))
    }
}

pub fn parse_series_selector_list(
    args: &mut CommandArgIterator,
    stop_tokens: &[CommandArgToken],
) -> ValkeyResult<Vec<SeriesSelector>> {
    let mut matchers = vec![];

    while args.peek().is_some() {
        if let Some(token) = peek_token(args)
            && stop_tokens.contains(&token)
        {
            break;
        }

        let arg = args.next_str()?;
        if arg.is_empty() {
            return Err(ValkeyError::Str(error_consts::INVALID_SERIES_SELECTOR));
        }

        matchers.push(parse_series_selector(arg)?);
    }

    if matchers.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }

    validate_selector_list(&matchers)?;

    Ok(matchers)
}

fn parse_align_for_aggregation(args: &mut CommandArgIterator) -> ValkeyResult<AggregationOptions> {
    // ALIGN token already seen
    let alignment_str = args.next_str()?;

    expect_next_token(args, CommandArgToken::Aggregation)
        .map_err(|_| ValkeyError::Str(error_consts::ALIGN_REQUIRES_AGGREGATION))?;

    let mut aggregation = parse_aggregation_options(args)?;
    aggregation.alignment = BucketAlignment::try_from(alignment_str)?;
    Ok(aggregation)
}

/// Resolves a *repeated* option the way RedisTimeSeries resolves it (DIV-0014).
///
/// Given `TS.RANGE k - + COUNT 5 COUNT 2`, RTS 8.6 keeps the first occurrence
/// and we keep the last. Both engines accept the input and neither errors, so
/// the divergence is a silently different answer to a query both engines call
/// valid — exactly the case `ts-compatibility-mode strict` exists to close. A
/// query builder that appends an option twice is the realistic way to hit it.
///
/// The duplicate's operands are always parsed regardless of mode: they have to
/// be consumed from the argument stream either way, and a malformed operand is
/// still an error. This only decides whether the parsed value is *stored*.
#[derive(Default)]
struct RepeatedOptions {
    strict: bool,
    seen: SmallVec<[CommandArgToken; 8]>,
}

impl RepeatedOptions {
    fn new() -> Self {
        Self {
            strict: is_strict_rts_compat(),
            seen: SmallVec::new(),
        }
    }

    /// Record `token` and report whether its parsed value should be stored:
    /// always in `extended` mode, only on first occurrence in `strict`.
    fn accept(&mut self, token: CommandArgToken) -> bool {
        let first = !self.seen.contains(&token);
        if first {
            self.seen.push(token);
        }
        first || !self.strict
    }
}

/// The tokens that start a TS.RANGE option, and so end a `FILTER_BY_TS` list.
///
/// `EMPTY` is deliberately absent: it only follows an AGGREGATION clause, and inside a
/// `FILTER_BY_TS` list it is reported as a bad timestamp, as RedisTimeSeries does.
pub(crate) const RANGE_OPTION_TOKENS: [CommandArgToken; 7] = [
    CommandArgToken::Align,
    CommandArgToken::Aggregation,
    CommandArgToken::Count,
    CommandArgToken::BucketTimestamp,
    CommandArgToken::FilterByTs,
    CommandArgToken::FilterByValue,
    CommandArgToken::Latest,
];

/// The options of TS.RANGE, parsed one token at a time so a command can embed them among its
/// own: the host reads a token, offers it to [`Self::parse_token`], and handles it itself only
/// when that declines.
pub(crate) struct RangeOptionParser {
    options: RangeOptions,
    repeated: RepeatedOptions,
    /// Where a `FILTER_BY_TS` list ends: every range option and every option of the host.
    filter_stops: &'static [CommandArgToken],
}

impl RangeOptionParser {
    /// `filter_stops` must hold all of [`RANGE_OPTION_TOKENS`], plus the host's own tokens.
    pub(crate) fn new(
        date_range: TimestampRange,
        filter_stops: &'static [CommandArgToken],
    ) -> Self {
        debug_assert!(
            RANGE_OPTION_TOKENS
                .iter()
                .all(|token| filter_stops.contains(token)),
            "FILTER_BY_TS must stop at every range option"
        );
        Self {
            options: RangeOptions {
                date_range,
                ..Default::default()
            },
            repeated: RepeatedOptions::new(),
            filter_stops,
        }
    }

    /// Consumes `token`'s operands if it starts a range option, and reports whether it did.
    /// `token` itself has already been taken from `args`; a declined token consumes nothing.
    pub(crate) fn parse_token(
        &mut self,
        token: CommandArgToken,
        args: &mut CommandArgIterator,
    ) -> ValkeyResult<bool> {
        let repeated = &mut self.repeated;
        let options = &mut self.options;
        match token {
            CommandArgToken::Align => {
                let value = parse_align_for_aggregation(args)?;
                // ALIGN consumes the AGGREGATION that must follow it, so it fills
                // both option slots. Non-short-circuiting `&` so each is recorded
                // whichever one has already been seen.
                if repeated.accept(CommandArgToken::Align)
                    & repeated.accept(CommandArgToken::Aggregation)
                {
                    options.aggregation = Some(value);
                }
            }
            CommandArgToken::Aggregation => {
                let value = parse_aggregation_options(args)?;
                if repeated.accept(token) {
                    options.aggregation = Some(value);
                }
            }
            CommandArgToken::Count => {
                let value = parse_count_arg(args)?;
                if repeated.accept(token) {
                    options.count = Some(value);
                }
            }
            CommandArgToken::FilterByValue => {
                let value = parse_value_filter(args)?;
                if repeated.accept(token) {
                    options.value_filter = Some(value);
                }
            }
            CommandArgToken::FilterByTs => {
                let value = parse_timestamp_filter(args, self.filter_stops)?;
                if repeated.accept(token) {
                    options.timestamp_filter = Some(value);
                }
            }
            CommandArgToken::Latest => {
                // Idempotent: a repeat sets the same flag, so no resolution needed.
                options.latest = true;
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// The options, once every argument has been read.
    pub(crate) fn finish(self) -> ValkeyResult<RangeOptions> {
        validate_align_against_bounds(&self.options.date_range, self.options.aggregation.as_ref())?;
        Ok(self.options)
    }
}

/// The error TS.RANGE gives for an argument that is not one of its options.
pub(crate) fn invalid_range_argument(token: CommandArgToken) -> ValkeyError {
    if token == CommandArgToken::Invalid {
        ValkeyError::Str(error_consts::INVALID_ARGUMENT)
    } else {
        ValkeyError::String(format!("TSDB: invalid argument '{token}'"))
    }
}

pub fn parse_range_options(args: &mut CommandArgIterator) -> ValkeyResult<RangeOptions> {
    let date_range = parse_timestamp_range(args)?;
    let mut parser = RangeOptionParser::new(date_range, &RANGE_OPTION_TOKENS);

    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        if !parser.parse_token(token, args)? {
            return Err(invalid_range_argument(token));
        }
    }

    parser.finish()
}

/// Parse the `numkeys key [key ...]` prefix of TS.NRANGE.
///
/// Key order and duplicates are preserved: the reply has one column block per key argument, in
/// the order given, so the list is kept verbatim rather than deduplicated (unlike TS.JOIN,
/// which rejects a repeated key because its two sides would then be the same series).
fn parse_numkeys_and_keys(args: &mut CommandArgIterator) -> ValkeyResult<Vec<ValkeyString>> {
    let arg = args.next_arg().map_err(|_| ValkeyError::WrongArity)?;
    let numkeys = arg
        .parse_integer()
        .map_err(|_| ValkeyError::Str(error_consts::INVALID_NUMKEYS))?;
    if numkeys < 1 {
        return Err(ValkeyError::Str(error_consts::INVALID_NUMKEYS));
    }
    let numkeys = numkeys as usize;

    // The two range bounds follow the keys and are mandatory, so a numkeys that would swallow
    // them is wrong arity — which is what RedisTimeSeries reports for it, rather than the
    // unparseable timestamp the overrun turns into.
    if args.len() < numkeys + 2 {
        return Err(ValkeyError::WrongArity);
    }

    let mut keys = Vec::with_capacity(numkeys);
    for _ in 0..numkeys {
        keys.push(args.next_arg()?);
    }
    Ok(keys)
}

/// Parse TS.NRANGE's `AGGREGATION` clause: one aggregator list per key, in key order, followed
/// by the single `bucketDuration` and modifiers that every key shares.
///
/// Each list is the same comma-separated form TS.RANGE accepts (`avg`, `min,max`,
/// `countif>5`), so a key contributes one output column per aggregator it names.
fn parse_nrange_aggregation_options(
    args: &mut CommandArgIterator,
    key_count: usize,
) -> ValkeyResult<Vec<AggregationOptions>> {
    // AGGREGATION token already seen.
    let mut per_key = Vec::with_capacity(key_count);
    for index in 0..key_count {
        let arg = args
            .next_str()
            .map_err(|_e| ValkeyError::Str(error_consts::AGGREGATOR_COUNT_MISMATCH))?;
        let elements = parse_aggregation_list(arg).map_err(|e| {
            // A well-formed bucket duration where an aggregator was expected means fewer
            // aggregators than keys were supplied; say that rather than reporting the
            // duration as an unknown aggregation type.
            if index > 0 && parse_bucket_duration_str(arg).is_ok() {
                ValkeyError::Str(error_consts::AGGREGATOR_COUNT_MISMATCH)
            } else {
                e
            }
        })?;
        per_key.push(elements);
    }

    let bucket_duration_arg = args
        .next_arg()
        .map_err(|_e| ValkeyError::Str(error_consts::AGGREGATOR_COUNT_MISMATCH))?;
    let bucket_duration = parse_bucket_duration_arg(&bucket_duration_arg).map_err(|e| {
        // Symmetrically: another aggregator list where the duration belongs means more
        // aggregators than keys.
        if parse_aggregation_list(&bucket_duration_arg.to_string_lossy()).is_ok() {
            ValkeyError::Str(error_consts::AGGREGATOR_COUNT_MISMATCH)
        } else {
            e
        }
    })?;

    let mut shared: AggregationOptions = AggregationOptions {
        bucket_duration: bucket_duration.as_millis() as u64,
        timestamp_output: BucketTimestamp::Start,
        ..Default::default()
    };
    parse_aggregation_modifiers(args, &mut shared)?;

    per_key
        .into_iter()
        .map(|elements| {
            Ok(AggregationOptions {
                aggregations: build_aggregator_configs(elements)?,
                ..shared.clone()
            })
        })
        .collect()
}

/// TS.NRANGE twin of [`parse_align_for_aggregation`]: `ALIGN align` must be followed by the
/// AGGREGATION clause it aligns, and the alignment then applies to every key.
fn parse_align_for_nrange_aggregation(
    args: &mut CommandArgIterator,
    key_count: usize,
) -> ValkeyResult<Vec<AggregationOptions>> {
    // ALIGN token already seen
    let alignment_str = args.next_str()?;
    let alignment = BucketAlignment::try_from(alignment_str)?;

    expect_next_token(args, CommandArgToken::Aggregation)
        .map_err(|_| ValkeyError::Str(error_consts::ALIGN_REQUIRES_AGGREGATION))?;

    let mut aggregations = parse_nrange_aggregation_options(args, key_count)?;
    for aggregation in aggregations.iter_mut() {
        aggregation.alignment = alignment;
    }
    Ok(aggregations)
}

/// TS.NRANGE / TS.NREVRANGE numkeys key [key ...] fromTimestamp toTimestamp
///   [LATEST]
///   [FILTER_BY_TS ts...]
///   [FILTER_BY_VALUE min max]
///   [COUNT count]
///   [[ALIGN align] AGGREGATION aggregators [aggregators ...] bucketDuration
///   [BUCKETTIMESTAMP bt] [EMPTY]]
pub(super) fn parse_nrange_options(args: &mut CommandArgIterator) -> ValkeyResult<NRangeOptions> {
    const NRANGE_OPTION_ARGS: [CommandArgToken; 7] = [
        CommandArgToken::Align,
        CommandArgToken::Aggregation,
        CommandArgToken::Count,
        CommandArgToken::BucketTimestamp,
        CommandArgToken::FilterByTs,
        CommandArgToken::FilterByValue,
        CommandArgToken::Latest,
    ];

    let keys = parse_numkeys_and_keys(args)?;
    let key_count = keys.len();
    let date_range = parse_timestamp_range(args)?;

    let mut options = NRangeOptions {
        range: RangeOptions {
            date_range,
            ..Default::default()
        },
        keys,
        ..Default::default()
    };

    let mut repeated = RepeatedOptions::new();

    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        match token {
            CommandArgToken::Align => {
                let value = parse_align_for_nrange_aggregation(args, key_count)?;
                // See parse_range_options: ALIGN fills the AGGREGATION slot too.
                if repeated.accept(CommandArgToken::Align)
                    & repeated.accept(CommandArgToken::Aggregation)
                {
                    options.aggregations = value;
                }
            }
            CommandArgToken::Aggregation => {
                let value = parse_nrange_aggregation_options(args, key_count)?;
                if repeated.accept(token) {
                    options.aggregations = value;
                }
            }
            CommandArgToken::Count => {
                let value = parse_count_arg(args)?;
                if repeated.accept(token) {
                    options.range.count = Some(value);
                }
            }
            CommandArgToken::FilterByValue => {
                let value = parse_value_filter(args)?;
                if repeated.accept(token) {
                    options.range.value_filter = Some(value);
                }
            }
            CommandArgToken::FilterByTs => {
                let value = parse_timestamp_filter(args, &NRANGE_OPTION_ARGS)?;
                if repeated.accept(token) {
                    options.range.timestamp_filter = Some(value);
                }
            }
            CommandArgToken::Latest => {
                // Idempotent: a repeat sets the same flag, so no resolution needed.
                options.range.latest = true;
            }
            _ => {
                return if token == CommandArgToken::Invalid {
                    Err(ValkeyError::Str(error_consts::INVALID_ARGUMENT))
                } else {
                    let msg = format!("TSDB: invalid argument '{token}'");
                    Err(ValkeyError::String(msg))
                };
            }
        }
    }

    // Every key shares one alignment, so checking the first is checking all of them.
    validate_align_against_bounds(&options.range.date_range, options.aggregations.first())?;

    Ok(options)
}

pub(super) fn parse_filter_by_range_options(
    args: &mut CommandArgIterator,
) -> ValkeyResult<MetaDateRangeFilter> {
    let mut exclude_range = false;
    // see if we want to negate the condition
    if let Some(peek) = peek_token(args)
        && peek == CommandArgToken::Not
    {
        exclude_range = true;
        args.next();
    }

    let range = parse_timestamp_range(args)?.resolve(None);
    match exclude_range {
        true => Ok(MetaDateRangeFilter::Excludes(range)),
        false => Ok(MetaDateRangeFilter::Includes(range)),
    }
}

pub(super) fn parse_hash_tags(args: &mut CommandArgIterator) -> ValkeyResult<Vec<String>> {
    let Some(arg) = args.peek() else {
        return Err(ValkeyError::Str(error_consts::MISSING_HASHTAG));
    };
    if arg.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_HASHTAG));
    }
    let arg = arg.to_string_lossy();
    args.next();
    let tags: Vec<String> = arg.split(',').map(|s| s.to_string()).collect();
    if tags.iter().any(|tag| tag.is_empty()) {
        return Err(ValkeyError::Str(error_consts::MISSING_HASHTAG));
    }
    Ok(tags)
}

/// Rejects `LOCAL` together with `HASHTAG`: one skips the cluster fan-out, the other narrows it.
///
/// Checked once both options are parsed, so the order they appear in does not matter. `tags` is
/// non-empty exactly when `HASHTAG` was given, since [`parse_hash_tags`] refuses an empty list.
pub(super) fn check_local_and_hashtag(local: bool, tags: &[String]) -> ValkeyResult<()> {
    if local && !tags.is_empty() {
        return Err(ValkeyError::Str(error_consts::LOCAL_WITH_HASHTAG));
    }
    Ok(())
}

/// The options that end a selector list and may follow it: `HASHTAG` and `LOCAL`.
pub(super) const SCOPE_TOKENS: [CommandArgToken; 2] =
    [CommandArgToken::HashTag, CommandArgToken::Local];

/// Reads selectors up to a [`SCOPE_TOKENS`] option or the end of the arguments.
///
/// Without the stop, a trailing `LOCAL` would parse as the metric-name selector
/// `__name__="LOCAL"` and the command would fan out with a matcher that matches nothing.
fn parse_selectors_until_scope(args: &mut CommandArgIterator) -> ValkeyResult<Vec<SeriesSelector>> {
    let mut matchers = Vec::with_capacity(4);
    while args.peek().is_some() {
        if peek_token(args).is_some_and(|token| SCOPE_TOKENS.contains(&token)) {
            break;
        }
        matchers.push(parse_series_selector(args.next_str()?)?);
    }
    Ok(matchers)
}

/// Parses `[HASHTAG hash_tag,... | LOCAL]` after a selector list; nothing may follow it.
fn parse_trailing_scope(
    args: &mut CommandArgIterator,
    tags: &mut Vec<String>,
    local: &mut bool,
) -> ValkeyResult<()> {
    parse_optional_token_block(args, &SCOPE_TOKENS, SCOPE_TOKENS.len(), |token, args| {
        match token {
            CommandArgToken::HashTag => *tags = parse_hash_tags(args)?,
            CommandArgToken::Local => *local = true,
            _ => unreachable!("parse_optional_token_block yields only SCOPE_TOKENS"),
        }
        Ok(())
    })?;
    if args.peek().is_some() {
        return Err(ValkeyError::Str(error_consts::INVALID_ARGUMENT));
    }
    Ok(())
}

pub(super) fn parse_mrange_options(args: &mut CommandArgIterator) -> ValkeyResult<MRangeOptions> {
    // Tokens that end a variable-length argument list (FILTER, SELECTED_LABELS,
    // FILTER_BY_TS).
    const RANGE_OPTION_ARGS: &[CommandArgToken] = &[
        CommandArgToken::Align,
        CommandArgToken::Aggregation,
        CommandArgToken::Count,
        CommandArgToken::BucketTimestamp,
        CommandArgToken::ExcludeEmpty,
        CommandArgToken::Filter,
        CommandArgToken::FilterByTs,
        CommandArgToken::FilterByValue,
        CommandArgToken::Latest,
        CommandArgToken::GroupBy,
        CommandArgToken::Reduce,
        CommandArgToken::SelectedLabels,
        CommandArgToken::HashTag,
        CommandArgToken::Local,
        CommandArgToken::WithLabels,
    ];

    let date_range = parse_timestamp_range(args)?;

    let mut options = MRangeOptions {
        range: RangeOptions {
            date_range,
            ..Default::default()
        },
        ..Default::default()
    };

    let mut repeated = RepeatedOptions::new();

    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        match token {
            CommandArgToken::Align => {
                let value = parse_align_for_aggregation(args)?;
                // See parse_range_options: ALIGN fills the AGGREGATION slot too.
                if repeated.accept(CommandArgToken::Align)
                    & repeated.accept(CommandArgToken::Aggregation)
                {
                    options.range.aggregation = Some(value);
                }
            }
            CommandArgToken::Aggregation => {
                let value = parse_aggregation_options(args)?;
                if repeated.accept(token) {
                    options.range.aggregation = Some(value);
                }
            }
            CommandArgToken::Count => {
                let value = parse_count_arg(args)?;
                if repeated.accept(token) {
                    options.range.count = Some(value);
                }
            }
            CommandArgToken::Filter => {
                let value = parse_series_selector_list(args, RANGE_OPTION_ARGS)?;
                if repeated.accept(token) {
                    options.filters = value;
                }
            }
            CommandArgToken::FilterByValue => {
                let value = parse_value_filter(args)?;
                if repeated.accept(token) {
                    options.range.value_filter = Some(value);
                }
            }
            CommandArgToken::FilterByTs => {
                let value = parse_timestamp_filter(args, RANGE_OPTION_ARGS)?;
                if repeated.accept(token) {
                    options.range.timestamp_filter = Some(value);
                }
            }
            CommandArgToken::ExcludeEmpty => {
                // Accepted in any option position, including the trailing one the
                // documented syntax uses (`FILTER ... [GROUPBY ...] [EXCLUDEEMPTY]`).
                // The reference rejects `FILTER l=v EXCLUDEEMPTY` because its filter
                // list does not stop at the token; ours does, like every other option
                // token. Registered as DIV-0050 — in this dialect a bare word is a
                // metric-name selector, so not stopping would silently turn the
                // documented form into `__name__="EXCLUDEEMPTY"` and reply empty.
                options.exclude_empty = true;
            }
            CommandArgToken::GroupBy => {
                let value = parse_grouping_params(args)?;
                if repeated.accept(token) {
                    options.grouping = Some(value);
                }
            }
            CommandArgToken::Reduce => {
                // REDUCE is consumed inside GROUPBY parsing; reaching it here
                // means it appeared without a preceding GROUPBY. RTS rejects the
                // same input (it parses REDUCE as a stray filter token).
                return Err(ValkeyError::Str("TSDB: REDUCE without GROUPBY"));
            }
            CommandArgToken::Latest => {
                options.range.latest = true;
            }
            CommandArgToken::SelectedLabels => {
                let value = parse_label_list(args, RANGE_OPTION_ARGS)?;
                if value.is_empty() {
                    return Err(ValkeyError::Str(error_consts::EMPTY_SELECTED_LABELS));
                }
                if repeated.accept(token) {
                    options.selected_labels = value;
                }
            }
            CommandArgToken::HashTag => {
                let value = parse_hash_tags(args)?;
                if repeated.accept(token) {
                    options.tags = value;
                }
            }
            CommandArgToken::Local => {
                options.local = true;
            }
            CommandArgToken::WithLabels => {
                options.with_labels = true;
            }
            // Rejected, as TS.RANGE rejects them (DIV-0042). The reference skips arguments it
            // does not recognize, and so did this parser: a misspelled `AGREGATION avg 10`
            // quietly returned raw samples.
            _ => {
                return if token == CommandArgToken::Invalid {
                    Err(ValkeyError::Str(error_consts::INVALID_ARGUMENT))
                } else {
                    let msg = format!("TSDB: invalid argument '{token}'");
                    Err(ValkeyError::String(msg))
                };
            }
        }
    }

    if options.filters.is_empty() {
        return Err(ValkeyError::Str("TSDB: no FILTER given"));
    }

    check_local_and_hashtag(options.local, &options.tags)?;

    validate_align_against_bounds(
        &options.range.date_range,
        options.range.aggregation.as_ref(),
    )?;

    if !options.selected_labels.is_empty() && options.with_labels {
        return Err(ValkeyError::Str(
            error_consts::WITH_LABELS_AND_SELECTED_LABELS_SPECIFIED,
        ));
    }

    // GROUPBY collapses the matched series into per-group results, so there is no
    // per-series emptiness left for EXCLUDEEMPTY to act on; the reference rejects
    // the combination rather than picking a meaning for it.
    if options.exclude_empty && options.grouping.is_some() {
        return Err(ValkeyError::Str(error_consts::EXCLUDE_EMPTY_WITH_GROUPBY));
    }

    Ok(options)
}

fn parse_asof_join_options(args: &mut CommandArgIterator) -> ValkeyResult<JoinType> {
    use CommandArgToken::*;

    // ASOF already seen. No tolerance means no limit on the distance to a match; an explicit
    // `0` means exact timestamps only.
    let mut tolerance: Option<Duration> = None;
    let mut strategy = AsOfJoinStrategy::Backward;

    // ASOF [PREVIOUS | NEXT | NEAREST] [tolerance] [ALLOW_EXACT_MATCH [true|false]]
    if let Some(next) = advance_if_next_token_one_of(args, &[Previous, Next, Nearest]) {
        strategy = match next {
            Previous => AsOfJoinStrategy::Backward,
            Next => AsOfJoinStrategy::Forward,
            Nearest => AsOfJoinStrategy::Nearest,
            _ => unreachable!("BUG: invalid match arm for AsofJoinStrategy"),
        };
    }

    // Durations always start with an ASCII digit (`1000`, `40ms`); anything else is the next
    // token, or an error the caller reports.
    if let Some(next_arg) = args.peek()
        && let Ok(arg_str) = next_arg.try_as_str()
        && arg_str.starts_with(|ch: char| ch.is_ascii_digit())
    {
        let tolerance_ms = parse_nonnegative_duration_ms(arg_str)?;
        if tolerance_ms < 0 {
            return Err(ValkeyError::Str(error_consts::INVALID_ASOF_TOLERANCE));
        }
        tolerance = Some(Duration::from_millis(tolerance_ms as u64));
        let _ = args.next_arg()?;
    }

    let mut allow_exact_match = true;
    if advance_if_next_token_one_of(args, &[AllowExactMatch]).is_some() {
        match advance_if_next_token_one_of(args, &[True, False]) {
            Some(True) => allow_exact_match = true,
            Some(False) => allow_exact_match = false,
            _ => {}
        }
    }

    Ok(JoinType::AsOf(AsOfJoinOptions {
        strategy,
        tolerance,
        allow_exact_match,
    }))
}

pub(super) fn parse_join_args(
    args: &mut CommandArgIterator,
    options: &mut JoinOptions,
) -> ValkeyResult<()> {
    use CommandArgToken::*;
    let mut join_type_set = false;

    const VALID_TOKEN_ARGS: &[CommandArgToken] = &[
        Aggregation,
        Anti,
        AsOf,
        Count,
        FilterByValue,
        FilterByTs,
        Full,
        Inner,
        Left,
        Reduce,
        Right,
        Semi,
    ];

    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        let join_type = match token {
            Anti => Some(JoinType::Anti),
            Full => Some(JoinType::Full),
            Inner => Some(JoinType::Inner),
            Left => Some(JoinType::Left),
            Right => Some(JoinType::Right),
            Semi => Some(JoinType::Semi),
            AsOf => Some(parse_asof_join_options(args)?),
            _ => None,
        };
        if let Some(join_type) = join_type {
            if join_type_set {
                return Err(ValkeyError::Str("TSDB: join type already set"));
            }
            join_type_set = true;
            options.join_type = join_type;
            continue;
        }
        match token {
            Aggregation => {
                let aggregation = parse_aggregation_options(args)?;
                if aggregation.is_multi() {
                    return Err(ValkeyError::Str(
                        error_consts::MULTI_AGGREGATION_UNSUPPORTED,
                    ));
                }
                options.aggregation = Some(aggregation)
            }
            Count => {
                options.count = Some(parse_count_arg(args)?);
            }
            FilterByValue => {
                options.value_filter = Some(parse_value_filter(args)?);
            }
            FilterByTs => {
                options.timestamp_filter = Some(parse_timestamp_filter(args, VALID_TOKEN_ARGS)?);
            }
            Reduce => {
                let arg = args.next_str()?;
                options.reducer = Some(parse_join_operator(arg)?);
            }
            _ => return Err(ValkeyError::Str("TSDB: invalid JOIN command argument")),
        }
    }

    options.validate()
}

pub(crate) fn parse_metadata_command_args(
    args: &mut CommandArgIterator,
    require_matchers: bool,
) -> ValkeyResult<(MatchFilterOptions, Vec<String>, bool)> {
    const ARG_TOKENS: [CommandArgToken; 4] = [
        CommandArgToken::FilterByRange,
        CommandArgToken::Limit,
        CommandArgToken::HashTag,
        CommandArgToken::Local,
    ];

    let mut matchers = Vec::with_capacity(4);
    let mut limit: Option<usize> = None;
    let mut date_range: Option<MetaDateRangeFilter> = None;
    let mut tags = Vec::new();
    let mut local = false;

    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        match token {
            CommandArgToken::FilterByRange => {
                date_range = Some(parse_filter_by_range_options(args)?);
            }
            CommandArgToken::Filter => {
                let m = parse_series_selector_list(args, &ARG_TOKENS)?;
                matchers.extend(m);
            }
            CommandArgToken::Limit => {
                let next = args
                    .next_str()
                    .map_err(|_| ValkeyError::Str(error_consts::MISSING_LIMIT_VALUE))?;
                limit = parse_limit_value(next)?;
            }
            CommandArgToken::HashTag => {
                tags = parse_hash_tags(args)?;
            }
            CommandArgToken::Local => {
                local = true;
            }
            _ => {
                let msg = "TSDB: invalid argument";
                return Err(ValkeyError::Str(msg));
            }
        };
    }

    if require_matchers && matchers.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }

    check_local_and_hashtag(local, &tags)?;

    Ok((
        MatchFilterOptions {
            matchers,
            limit,
            date_range,
        },
        tags,
        local,
    ))
}

/// Parses `TS.QUERYINDEX [FILTER_BY_RANGE [NOT] <from> <to>] [HASHTAG hash_tag,... | LOCAL] selector [selector ...] [HASHTAG hash_tag,... | LOCAL]`.
///
/// Returns the match options plus the options that scope only the cluster fan-out: the hash
/// tags, and whether `LOCAL` was given.
///
/// Unlike the `FILTER`-keyed metadata commands, `TS.QUERYINDEX` takes bare selectors, so the
/// options are not separable from the selector list by a keyword. `FILTER_BY_RANGE` must
/// precede the first selector or it would be read as a selector expression. `HASHTAG` and
/// `LOCAL` may go before the selectors or after them, since they end the list.
pub(super) fn parse_query_index_command_args(
    args: &mut CommandArgIterator,
) -> ValkeyResult<(MatchFilterOptions, Vec<String>, bool)> {
    const LEADING_TOKENS: [CommandArgToken; 3] = [
        CommandArgToken::FilterByRange,
        CommandArgToken::HashTag,
        CommandArgToken::Local,
    ];

    let mut date_range: Option<MetaDateRangeFilter> = None;
    let mut tags = Vec::new();
    let mut local = false;

    parse_optional_token_block(
        args,
        &LEADING_TOKENS,
        LEADING_TOKENS.len(),
        |token, args| {
            match token {
                // FILTER_BY_RANGE [NOT] <from> <to>
                CommandArgToken::FilterByRange => {
                    date_range = Some(parse_filter_by_range_options(args)?)
                }
                CommandArgToken::HashTag => tags = parse_hash_tags(args)?,
                CommandArgToken::Local => local = true,
                _ => unreachable!("parse_optional_token_block yields only LEADING_TOKENS"),
            }
            Ok(())
        },
    )?;

    // Everything up to a trailing HASHTAG / LOCAL is a selector. A selector parse error keeps
    // the parser's detailed diagnostic (e.g. `parse error: unexpected token "["`), a deliberate
    // feature — see tests/test_queryindex_prometheus.py. It differs in wording from RTS's
    // "failed parsing labels"; the compat suite pins that per-engine.
    let matchers = parse_selectors_until_scope(args)?;

    if matchers.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }

    validate_selector_list(&matchers)?;
    parse_trailing_scope(args, &mut tags, &mut local)?;
    check_local_and_hashtag(local, &tags)?;

    Ok((
        MatchFilterOptions {
            date_range,
            matchers,
            limit: None,
        },
        tags,
        local,
    ))
}

/// Options parsed from the `TS.QUERYLABELS` argument list.
///
/// `label` is `None` for the `LABELS` subtype and `Some(name)` for `VALUES name`.
/// `matchers` is empty when no `FILTER` block was given, meaning "all indexed series".
#[derive(Debug, Clone, Default)]
pub struct QueryLabelsOptions {
    pub label: Option<String>,
    pub matchers: Vec<SeriesSelector>,
    pub tags: Vec<String>,
    /// `LOCAL`: answer from this node alone, skipping the cluster fan-out.
    pub local: bool,
}

/// Parses `TS.QUERYLABELS <LABELS | VALUES label> [HASHTAG hash_tag,... | LOCAL] [FILTER filterExpr [filterExpr ...] [HASHTAG hash_tag,... | LOCAL]]`.
///
/// Mirrors the RedisTimeSeries 8.10 surface: the `FILTER` keyword is explicit (unlike
/// `TS.QUERYINDEX`, whose selectors are bare), `LABELS`/`VALUES` are case-insensitive,
/// a `VALUES` without a label is an arity error, and an `FILTER` block must carry at
/// least one expression and one bounded matcher (`label=value` / `label=(...)`).
pub(super) fn parse_query_labels_command_args(
    args: &mut CommandArgIterator,
) -> ValkeyResult<QueryLabelsOptions> {
    // <LABELS | VALUES label>
    let Some(subtype) = args.next() else {
        return Err(ValkeyError::Str(error_consts::UNKNOWN_QUERY_LABELS_SUBTYPE));
    };
    let label = if subtype.eq_ignore_ascii_case(b"LABELS") {
        None
    } else if subtype.eq_ignore_ascii_case(b"VALUES") {
        let Some(label) = args.next() else {
            return Err(ValkeyError::WrongArity);
        };
        Some(label.to_string_lossy())
    } else {
        return Err(ValkeyError::Str(error_consts::UNKNOWN_QUERY_LABELS_SUBTYPE));
    };

    let mut tags = Vec::new();
    let mut local = false;

    // [HASHTAG hash_tag,... | LOCAL], in either order when both are given (which is refused
    // below, with the error that names the conflict rather than "expected FILTER").
    parse_optional_token_block(
        args,
        &[CommandArgToken::HashTag, CommandArgToken::Local],
        2,
        |token, args| {
            match token {
                CommandArgToken::HashTag => tags = parse_hash_tags(args)?,
                CommandArgToken::Local => local = true,
                _ => unreachable!("parse_optional_token_block yields only HASHTAG and LOCAL"),
            }
            Ok(())
        },
    )?;
    check_local_and_hashtag(local, &tags)?;

    // [FILTER filterExpr [filterExpr ...] [HASHTAG hash_tag,... | LOCAL]]
    let mut matchers = Vec::new();
    if let Some(token) = peek_token(args)
        && token == CommandArgToken::Filter
    {
        args.next(); // consume FILTER
        matchers = parse_selectors_until_scope(args)?;
        if matchers.is_empty() {
            return Err(ValkeyError::Str(error_consts::FILTER_WITH_NO_EXPRESSIONS));
        }
        validate_selector_list(&matchers)?;
        parse_trailing_scope(args, &mut tags, &mut local)?;
        check_local_and_hashtag(local, &tags)?;
    } else if args.peek().is_some() {
        // Anything other than FILTER after the subtype is rejected.
        return Err(ValkeyError::Str(error_consts::QUERY_LABELS_EXPECTED_FILTER));
    }

    Ok(QueryLabelsOptions {
        label,
        matchers,
        tags,
        local,
    })
}

pub const DEFAULT_STATS_RESULTS_LIMIT: usize = 10;
pub const MAX_STATS_RESULTS_LIMIT: usize = 1000;

#[derive(Debug, Clone, Default)]
pub struct LabelStatsOptions {
    pub label: Option<String>,
    pub limit: usize,
    pub filters: Vec<SeriesSelector>,
    /// Optional hash tags that scope only the cluster fan-out.
    pub tags: Vec<String>,
    /// `LOCAL`: answer from this node alone, skipping the cluster fan-out.
    pub local: bool,
}

/// Parses `TS.LABELSTATS [LABEL <label>] [LIMIT <n>] [HASHTAG hash_tag,... | LOCAL] [FILTER filterExpr [filterExpr ...]]`.
///
/// `FILTER` is variadic; `HASHTAG` and `LOCAL` are its only terminating options, so they may also
/// appear after the filter list. `LABEL` or `LIMIT` after `FILTER` would be read as selector
/// expressions.
pub(super) fn parse_stats_command_args(
    args: &mut CommandArgIterator,
) -> ValkeyResult<LabelStatsOptions> {
    let mut options = LabelStatsOptions {
        limit: DEFAULT_STATS_RESULTS_LIMIT,
        ..Default::default()
    };

    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        match token {
            CommandArgToken::Label => {
                options.label = Some(args.next_string()?);
            }
            CommandArgToken::Limit => {
                let next = args
                    .next_str()
                    .map_err(|_| ValkeyError::Str(error_consts::MISSING_LIMIT_VALUE))?;
                options.limit = parse_limit_value(next)?.unwrap_or(DEFAULT_STATS_RESULTS_LIMIT);
            }
            CommandArgToken::HashTag => {
                options.tags = parse_hash_tags(args)?;
            }
            CommandArgToken::Local => {
                options.local = true;
            }
            CommandArgToken::Filter => {
                options.filters = parse_series_selector_list(
                    args,
                    &[CommandArgToken::HashTag, CommandArgToken::Local],
                )?;
            }
            _ => {
                let msg = "TSDB: invalid argument";
                return Err(ValkeyError::Str(msg));
            }
        };
    }

    check_local_and_hashtag(options.local, &options.tags)?;

    Ok(options)
}

fn parse_limit_value(val: &str) -> ValkeyResult<Option<usize>> {
    let limit = val
        .parse::<i64>()
        .map_err(|_e| ValkeyError::Str(error_consts::INVALID_LIMIT_VALUE))?;
    if limit < 1 {
        return Err(ValkeyError::Str("TSDB: LIMIT must be greater than 0"));
    }
    if limit > MAX_STATS_RESULTS_LIMIT as i64 {
        let msg = format!("TSDB: limit cannot be greater than {MAX_STATS_RESULTS_LIMIT}");
        return Err(ValkeyError::String(msg));
    }
    Ok(Some(limit as usize))
}

/// The checks on a PromQL query's text that cost O(length): what the command handler applies
/// on the main thread. Everything costlier is in [`parse_promql_query`], which runs on the
/// query worker.
fn check_promql_query_text(query: &str, config: &PromqlConfig) -> ValkeyResult<()> {
    if query.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_QUERY));
    }
    if query.len() > config.max_query_len {
        let msg = "TSDB: query too long"; // todo: better error
        return Err(ValkeyError::Str(msg));
    }
    // Before the parser, which takes time quadratic in a long operator chain.
    check_operator_chains(query).map_err(ValkeyError::String)?;
    Ok(())
}

/// Parse a PromQL query whose text [`check_promql_query_text`] admitted.
///
/// Not for the main thread. Parsing grows faster than the text: measured with promql-parser
/// 0.11.0 (release, Apple M2), a chain of 4,000 unary minus signs took 54 ms and one of
/// 16,000 took 0.76 s, and the depth check that refuses both runs only after the parse. The
/// regex pre-check costs up to about 75 ms on its own.
///
/// A query text prepared before, and still cached, is not prepared again: see
/// [`query_cache`](crate::promql::engine::query_cache).
fn parse_promql_query(query: &str) -> ValkeyResult<Expr> {
    crate::promql::engine::query_cache::prepare_cached(query, prepare_promql_query)
}

/// Check and parse a PromQL query as `TS.QUERY` does, bypassing the query cache, for
/// `TS._DEBUG OPTIMIZE_PROMQL`. Runs on the caller's thread: the operator-chain and length
/// checks bound the parse, and the debug surface is off by default.
pub(crate) fn parse_promql_query_uncached(query: &str) -> ValkeyResult<Expr> {
    check_promql_query_text(query, &crate::promql::engine::promql_config())?;
    prepare_promql_query(query)
}

/// What [`parse_promql_query`] does for a query that is not cached.
fn prepare_promql_query(query: &str) -> ValkeyResult<Expr> {
    // Before parsing: the parser compiles every regex matcher without a size limit.
    validate_query_regexes(query).map_err(ValkeyError::String)?;
    // The parser's message says what it found and where; one line, as an error reply must be.
    let expr = crate::promql::parse_query(query).map_err(|err| {
        let detail = err.split_whitespace().collect::<Vec<_>>().join(" ");
        ValkeyError::String(format!("{}: {detail}", error_consts::INVALID_QUERY))
    })?;
    // Evaluation recurses over the tree on 2 MiB stacks; an overflow aborts the server.
    check_query_depth(&expr).map_err(ValkeyError::String)?;

    Ok(expr)
}

fn parse_duration_internal(arg: Option<ValkeyString>, token_name: &str) -> ValkeyResult<Duration> {
    let Some(arg_str) = arg else {
        let msg = format!("TSDB: missing {token_name} duration");
        return Err(ValkeyError::String(msg));
    };
    parse_duration_arg(&arg_str)
        .map_err(|_| ValkeyError::String(format!("TSDB: couldn't parse {token_name} duration")))
}

/// Apply a request timeout to both timeout representations. Selector fanout
/// consumes the relative duration, while evaluation and preloading consume the
/// absolute deadline; they must describe the same budget.
/// The three distinct concerns a parsed `TS.QUERY` / `TS.QUERYRANGE` invocation
/// carries: the statement to evaluate, the evaluation options, and the cluster
/// routing scope requested with `HASHTAG`.
///
/// The routing scope is deliberately kept out of [`crate::promql::QueryOptions`]:
/// it selects which peers the coordinator contacts and is never part of
/// evaluation.
pub(super) struct ParsedPromqlQuery {
    pub statement: PromqlStatement,
    pub options: crate::promql::QueryOptions,
    pub hash_tags: Vec<String>,
}

/// A `TS.QUERY` / `TS.QUERYRANGE` statement whose arguments are resolved but whose query text
/// is not yet parsed: the command handler builds it on the main thread, and the query worker
/// parses it ([`Self::parse`]). The text has passed [`check_promql_query_text`].
pub(super) struct PromqlStatement {
    query: String,
    start: SystemTime,
    end: SystemTime,
    interval: Duration,
    lookback_delta: Duration,
}

impl PromqlStatement {
    /// The evaluation time of an instant query; the start of a range query.
    pub fn start(&self) -> SystemTime {
        self.start
    }

    /// Parse the query text into the statement to evaluate. An error is the command's reply
    /// as it stands, with the same text it had when the handler parsed.
    pub fn parse(self) -> ValkeyResult<EvalStmt> {
        Ok(EvalStmt {
            expr: parse_promql_query(&self.query)?,
            start: self.start,
            end: self.end,
            interval: self.interval,
            lookback_delta: self.lookback_delta,
        })
    }
}

fn set_query_timeout(
    config: &PromqlConfig,
    options: &mut crate::promql::QueryOptions,
    requested_timeout: Duration,
) {
    let timeout = if config.max_query_duration.is_zero() {
        requested_timeout
    } else {
        requested_timeout.min(config.max_query_duration)
    };
    options.deadline = Some(current_time_millis().saturating_add(timeout.as_millis() as i64));
}

pub(super) fn parse_query_range_command_args(
    config: &PromqlConfig,
    args: &mut CommandArgIterator,
) -> ValkeyResult<ParsedPromqlQuery> {
    let query = args.next_string()?;
    let mut start_value: Option<TimestampValue> = None;
    let mut end_value: Option<TimestampValue> = None;
    let mut lookback_delta: Option<Duration> = None;
    let mut step: Option<Duration> = None;
    let mut hash_tags: Vec<String> = Vec::new();
    let mut options = crate::promql::QueryOptions::from_config(config, current_time_millis());

    check_promql_query_text(&query, config)?;

    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        match token {
            // Same unit rule as `TS.QUERY TIME`, so a bound copied from one names the same
            // instant in the other.
            CommandArgToken::Start => {
                let next = args.next_str()?;
                start_value = Some(parse_promql_time_arg(next, token.as_str())?);
            }
            CommandArgToken::End => {
                let next = args.next_str()?;
                end_value = Some(parse_promql_time_arg(next, token.as_str())?);
            }
            CommandArgToken::Step => {
                step = Some(parse_duration_internal(args.next(), token.as_str())?);
            }
            CommandArgToken::LookbackDelta => {
                let delta = parse_duration_internal(args.next(), token.as_str())?;
                lookback_delta = Some(delta);
            }
            CommandArgToken::Timeout => {
                let timeout = parse_duration_internal(args.next(), token.as_str())?;
                set_query_timeout(config, &mut options, timeout);
            }
            CommandArgToken::HashTag => {
                // Last occurrence wins, matching the extended-mode option
                // convention: repeating the clause replaces the routing scope
                // rather than widening it.
                hash_tags = parse_hash_tags(args)?;
            }
            _ => {
                let msg = format!("ERR invalid argument '{}'", arg);
                return Err(ValkeyError::String(msg));
            }
        }
    }

    let Some(step) = step else {
        return Err(ValkeyError::Str("TSDB: missing query STEP argument"));
    };

    // `ts-promql-set-lookback-to-step` ignores the option, so there is nothing to refuse.
    if let Some(requested) = lookback_delta
        && !config.set_lookback_to_step
    {
        check_requested_lookback(config, requested, step)?;
    }
    let lookback_delta = normalize_lookback(config, lookback_delta, step);

    let end_given = end_value.is_some();
    let (start, end) = match (start_value, end_value) {
        (Some(start_value), Some(end_value)) => {
            (start_value.as_timestamp(None), end_value.as_timestamp(None))
        }
        (None, None) => {
            let end = current_time_millis();
            let start = end.saturating_sub(duration_ms(lookback_delta));
            (start, end)
        }
        (Some(start_value), None) => {
            let start = start_value.as_timestamp(None);
            let end = current_time_millis();
            (start, end)
        }
        (None, Some(end_value)) => {
            let end = end_value.as_timestamp(None);
            let start = end.saturating_sub(duration_ms(lookback_delta));
            (start, end)
        }
    };

    // As Prometheus: an end before the start is an error, and an end equal to it is a
    // query with a single step. Without END the end is now, so name that instead.
    if end < start {
        return Err(ValkeyError::Str(if end_given {
            "TSDB: END must not be before START"
        } else {
            "TSDB: START must not be after the current time (the default END)"
        }));
    }

    let statement = PromqlStatement {
        query,
        start: timestamp_to_system_time(start),
        end: timestamp_to_system_time(end),
        interval: step,
        lookback_delta,
    };

    Ok(ParsedPromqlQuery {
        statement,
        options,
        hash_tags,
    })
}

/// The lookback a query evaluates with: `look_back` as requested, the configured default
/// for none or `0` (as in Prometheus), or — for a range query, `step` non-zero — the step
/// when it is longer than the default, or always under `ts-promql-set-lookback-to-step`.
/// An instant query passes a zero `step`.
fn normalize_lookback(
    config: &PromqlConfig,
    look_back: Option<Duration>,
    step: Duration,
) -> Duration {
    if config.set_lookback_to_step && !step.is_zero() {
        return step;
    }
    if let Some(lb) = look_back {
        if lb.is_zero() {
            return config.lookback_delta;
        }
        lb
    } else if step > config.lookback_delta {
        step
    } else {
        config.lookback_delta
    }
}

/// Refuse a `LOOKBACK_DELTA` longer than `ts-promql-max-lookback` (0: no limit).
///
/// The lookback is how far behind each step a selector reads, so it sets both how much history
/// a range read fetches before `START` and how many steps one sample is repeated across. With
/// no cap, `LOOKBACK_DELTA 10y` read every matched series' whole history.
///
/// Two lookbacks are always allowed, because neither costs more than the query would anyway:
/// the server's own default (`ts-promql-lookback-delta`), and, for a range query, one no longer
/// than `step`, which reads at most one step further back and never repeats a sample across
/// steps. Rejected rather than clamped: a shorter lookback changes which series are stale, so a
/// clamped query would answer a different question without saying so.
fn check_requested_lookback(
    config: &PromqlConfig,
    requested: Duration,
    step: Duration,
) -> ValkeyResult<()> {
    if config.max_lookback.is_zero() {
        return Ok(());
    }
    let allowed = config.max_lookback.max(config.lookback_delta).max(step);
    if requested <= allowed {
        return Ok(());
    }
    Err(ValkeyError::String(format!(
        "TSDB: LOOKBACK_DELTA {} exceeds the {} allowed by ts-promql-max-lookback",
        humanize_duration(&requested),
        humanize_duration(&allowed),
    )))
}

pub(super) fn parse_query_command_args(
    config: &PromqlConfig,
    args: &mut CommandArgIterator,
) -> ValkeyResult<ParsedPromqlQuery> {
    let query = args.next_string()?;

    let mut evaluation_ts: TimestampValue = TimestampValue::Now;
    let mut lookback_delta: Duration = config.lookback_delta;
    let mut hash_tags: Vec<String> = Vec::new();
    let mut options = crate::promql::QueryOptions::from_config(config, current_time_millis());

    check_promql_query_text(&query, config)?;

    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        match token {
            CommandArgToken::Time => {
                let next = args.next_str()?;
                // PromQL TIME follows the Prometheus HTTP API convention where plain
                // integers are Unix seconds (not milliseconds).  Use the dedicated
                // PromQL timestamp parser so that e.g. `TIME 2` means 2 s = 2000 ms.
                evaluation_ts = parse_promql_time_arg(next, token.as_str())?;
            }
            CommandArgToken::LookbackDelta => {
                let requested = parse_duration_internal(args.next(), token.as_str())?;
                check_requested_lookback(config, requested, Duration::ZERO)?;
                // `0` is the default, as for `TS.QUERYRANGE` and in Prometheus: taken as
                // written, it made every series stale and every result empty.
                lookback_delta = normalize_lookback(config, Some(requested), Duration::ZERO);
            }
            CommandArgToken::Timeout => {
                let timeout = parse_duration_internal(args.next(), token.as_str())?;
                set_query_timeout(config, &mut options, timeout);
            }
            CommandArgToken::HashTag => {
                // Last occurrence wins; see `parse_query_range_command_args`.
                hash_tags = parse_hash_tags(args)?;
            }
            _ => {
                let msg = format!("TSDB: invalid query argument '{}'", arg);
                return Err(ValkeyError::String(msg));
            }
        }
    }

    let query_time = timestamp_to_system_time(evaluation_ts.as_timestamp(None));

    let statement = PromqlStatement {
        query,
        start: query_time,
        end: query_time,
        interval: Duration::from_secs(0),
        lookback_delta,
    };

    Ok(ParsedPromqlQuery {
        statement,
        options,
        hash_tags,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use strum::IntoEnumIterator;

    #[test]
    fn reducers_exclude_order_and_time_dependent_aggregators() {
        use AggregationType::*;
        for rejected in [First, Last, Rate, IRate, Increase] {
            assert!(!is_valid_reducer(&rejected), "{rejected:?}");
        }
        for accepted in [Sum, Avg, Min, Max, Count, Range, StdP, CountIf, Share, All] {
            assert!(is_valid_reducer(&accepted), "{accepted:?}");
        }
    }

    fn statement(query: &str) -> PromqlStatement {
        PromqlStatement {
            query: query.to_string(),
            start: SystemTime::UNIX_EPOCH + Duration::from_secs(10),
            end: SystemTime::UNIX_EPOCH + Duration::from_secs(70),
            interval: Duration::from_secs(15),
            lookback_delta: Duration::from_secs(300),
        }
    }

    fn error_text(err: ValkeyError) -> String {
        err.to_string()
    }

    /// The handler's own checks are the cheap ones: an empty or over-long query is refused
    /// there, and anything else is admitted unparsed, however wrong or deep.
    #[test]
    fn the_handler_checks_only_what_costs_o_length() {
        let config = PromqlConfig {
            max_query_len: 1024,
            ..Default::default()
        };
        let empty = check_promql_query_text("", &config).unwrap_err();
        assert_eq!(error_text(empty), error_consts::MISSING_QUERY);
        let long = check_promql_query_text(&"u".repeat(1025), &config).unwrap_err();
        assert_eq!(error_text(long), "TSDB: query too long");
        assert!(check_promql_query_text(&"u".repeat(1024), &config).is_ok());

        // Parsed on the worker: the depth check there refuses what is nested too deeply.
        let deep = format!("{}up", "-".repeat(500));
        for admitted in ["invalid {[}", r#"up{a=~"[a-z]{3000}"}"#, deep.as_str()] {
            assert!(
                check_promql_query_text(admitted, &config).is_ok(),
                "{admitted}"
            );
        }
        // A longer chain is refused here, before the parser spends time quadratic in it.
        let chain = format!("{}up", "-".repeat(501));
        let err = check_promql_query_text(&chain, &config).unwrap_err();
        assert!(error_text(err).contains("operators at one nesting level"));
    }

    /// The worker's parse refuses what the handler used to. A parse error carries the
    /// parser's own message, on one line.
    #[test]
    fn the_worker_parse_keeps_the_handler_error_texts() {
        for query in [
            "invalid {[}",
            "sum(rate(x[5m])",
            "up +\n\n(",
            "rate(x[5m]) by (job)",
        ] {
            let text = error_text(statement(query).parse().unwrap_err());
            let detail = text
                .strip_prefix(&format!("{}: ", error_consts::INVALID_QUERY))
                .unwrap_or_else(|| panic!("{query}: {text}"));
            assert!(!detail.trim().is_empty(), "{query}: no detail");
            assert!(!text.contains(['\n', '\r']), "{query}: {text:?}");
        }

        let regex = statement(r#"up{server=~"[a-z]{3000}"}"#)
            .parse()
            .unwrap_err();
        assert!(
            error_text(regex).contains("regex for label 'server'"),
            "regex error names the label"
        );

        // Past `MAX_QUERY_DEPTH` (500): each `+u` nests one level.
        let chain = format!("u{}", "+u".repeat(600));
        let deep = statement(&chain).parse().unwrap_err();
        assert!(error_text(deep).contains("nested too deeply"));
    }

    fn lookback_config(max_lookback: Duration) -> PromqlConfig {
        PromqlConfig {
            lookback_delta: Duration::from_secs(5 * 60),
            max_lookback,
            ..Default::default()
        }
    }

    #[test]
    fn a_lookback_past_the_cap_is_refused_with_both_values() {
        let config = lookback_config(Duration::from_secs(3600));
        let hour = Duration::from_secs(3600);
        assert!(check_requested_lookback(&config, hour, Duration::ZERO).is_ok());
        let err =
            check_requested_lookback(&config, hour + Duration::from_millis(1), Duration::ZERO)
                .unwrap_err();
        assert_eq!(
            error_text(err),
            "TSDB: LOOKBACK_DELTA 1h1ms exceeds the 1h allowed by ts-promql-max-lookback"
        );
    }

    #[test]
    fn zero_lifts_the_lookback_cap() {
        let config = lookback_config(Duration::ZERO);
        let decade = Duration::from_secs(10 * 365 * 24 * 3600);
        assert!(check_requested_lookback(&config, decade, Duration::ZERO).is_ok());
    }

    /// The server's own default, and a range query's step, are allowed past the cap: neither
    /// reads more than the query would without the option.
    #[test]
    fn the_default_lookback_and_the_step_are_always_allowed() {
        let mut config = lookback_config(Duration::from_secs(60));
        config.lookback_delta = Duration::from_secs(600);
        let ten_minutes = Duration::from_secs(600);
        assert!(check_requested_lookback(&config, ten_minutes, Duration::ZERO).is_ok());
        assert!(
            check_requested_lookback(
                &config,
                ten_minutes + Duration::from_secs(1),
                Duration::ZERO
            )
            .is_err()
        );

        let day = Duration::from_secs(24 * 3600);
        assert!(check_requested_lookback(&config, day, day).is_ok());
        assert!(check_requested_lookback(&config, day + Duration::from_secs(1), day).is_err());
    }

    #[test]
    fn the_engine_default_matches_the_registered_default() {
        assert_eq!(
            PromqlConfig::default().max_lookback,
            Duration::from_millis(crate::config::PROMQL_MAX_LOOKBACK_DEFAULT_MS as u64)
        );
    }

    /// `LOOKBACK_DELTA 0` means the configured default for both commands, as in Prometheus.
    /// Taken as written, a zero lookback made every series stale: `TS.QUERY` answered empty.
    #[test]
    fn a_zero_lookback_is_the_default() {
        let config = lookback_config(Duration::from_secs(3600));
        let default = config.lookback_delta;
        // An instant query (no step), and a range query whose step is short.
        for step in [Duration::ZERO, Duration::from_secs(15)] {
            assert_eq!(
                normalize_lookback(&config, Some(Duration::ZERO), step),
                default
            );
            assert_eq!(normalize_lookback(&config, None, step), default);
            let two_minutes = Duration::from_secs(120);
            assert_eq!(
                normalize_lookback(&config, Some(two_minutes), step),
                two_minutes
            );
        }
    }

    fn promql_time_ms(arg: &str) -> Result<Timestamp, String> {
        parse_promql_time_arg(arg, "START")
            .map(|value| value.as_timestamp(Some(1_000_000)))
            .map_err(error_text)
    }

    /// `TIME`, `START` and `END` read a bare integer's unit from its magnitude, so seconds
    /// (the Prometheus HTTP API), milliseconds, microseconds and nanoseconds name one instant.
    #[test]
    fn a_promql_timestamp_unit_is_judged_by_magnitude() {
        const MS: Timestamp = 1_672_531_200_000; // 2023-01-01T00:00:00Z
        for arg in [
            "1672531200",
            "+1672531200",
            "1672531200000",
            "1672531200000000",
            "1672531200000000000",
            "1672531200.0",
            "2023-01-01T00:00:00Z",
        ] {
            assert_eq!(promql_time_ms(arg), Ok(MS), "{arg}");
        }
        // Below 2^32 an integer is seconds; at 2^32 it is milliseconds.
        assert_eq!(promql_time_ms("0"), Ok(0));
        assert_eq!(promql_time_ms("2"), Ok(2_000));
        assert_eq!(promql_time_ms("4294967295"), Ok(4_294_967_295_000));
        assert_eq!(promql_time_ms("4294967296"), Ok(4_294_967_296));
        assert_eq!(promql_time_ms("1.5"), Ok(1_500));
        // Offsets from now (1_000_000 here) still need a unit; a signed integer is absolute.
        assert_eq!(promql_time_ms("-1s"), Ok(999_000));
        assert_eq!(promql_time_ms("+1m"), Ok(1_060_000));
        assert_eq!(
            promql_time_ms("-5"),
            Err("TSDB: invalid START timestamp".into())
        );
    }

    #[test]
    fn the_worker_parse_keeps_the_resolved_arguments() {
        let stmt = statement("rate(up[5m])").parse().unwrap();
        let expected = statement("rate(up[5m])");
        assert_eq!(stmt.start, expected.start);
        assert_eq!(stmt.end, expected.end);
        assert_eq!(stmt.interval, expected.interval);
        assert_eq!(stmt.lookback_delta, expected.lookback_delta);
        assert_eq!(stmt.expr.to_string(), "rate(up[5m])");
        assert_eq!(expected.start(), expected.start);
    }

    #[test]
    fn explicit_timeout_replaces_the_default_deadline() {
        let config = PromqlConfig {
            max_query_duration: Duration::from_secs(1),
            ..Default::default()
        };
        let mut options = crate::promql::QueryOptions {
            deadline: Some(i64::MAX),
            ..Default::default()
        };
        let requested = Duration::from_millis(5);
        let before = current_time_millis();

        set_query_timeout(&config, &mut options, requested);

        let after = current_time_millis();
        let deadline = options.deadline.expect("TIMEOUT must set a deadline");
        assert!(deadline >= before.saturating_add(requested.as_millis() as i64));
        assert!(deadline <= after.saturating_add(requested.as_millis() as i64));
    }

    #[test]
    fn explicit_timeout_is_capped_by_the_configured_maximum() {
        let config = PromqlConfig {
            max_query_duration: Duration::from_millis(5),
            ..Default::default()
        };
        let mut options = crate::promql::QueryOptions::default();
        let before = current_time_millis();

        set_query_timeout(&config, &mut options, Duration::from_secs(1));

        let deadline = options.deadline.expect("TIMEOUT must set a deadline");
        assert!(deadline <= current_time_millis().saturating_add(5));
        assert!(deadline >= before.saturating_add(5));
    }

    /// DIV-0014. Built directly rather than through `RepeatedOptions::new()` so
    /// the two modes are exercised without touching the process-wide config,
    /// which the rest of the suite runs against in parallel.
    #[test]
    fn test_repeated_option_resolution() {
        let count = CommandArgToken::Count;
        let agg = CommandArgToken::Aggregation;

        // extended: every occurrence is stored, so the last one wins.
        let mut extended = RepeatedOptions {
            strict: false,
            seen: SmallVec::new(),
        };
        assert!(extended.accept(count));
        assert!(extended.accept(count));
        assert!(extended.accept(count));

        // strict: only the first occurrence is stored, per token.
        let mut strict = RepeatedOptions {
            strict: true,
            seen: SmallVec::new(),
        };
        assert!(strict.accept(count));
        assert!(!strict.accept(count));
        // A different option is unaffected by another's repeat.
        assert!(strict.accept(agg));
        assert!(!strict.accept(agg));
        assert!(!strict.accept(count));
    }

    /// ALIGN consumes the AGGREGATION that follows it, so it occupies both slots
    /// — a later bare AGGREGATION must not override it in strict mode. The `&`
    /// at the call site must not short-circuit, or the second slot goes
    /// unrecorded whenever the first already matched.
    #[test]
    fn test_align_occupies_the_aggregation_slot() {
        let align = CommandArgToken::Align;
        let agg = CommandArgToken::Aggregation;

        let mut strict = RepeatedOptions {
            strict: true,
            seen: SmallVec::new(),
        };
        assert!(strict.accept(align) & strict.accept(agg));
        assert!(
            !strict.accept(agg),
            "bare AGGREGATION after ALIGN is a repeat"
        );

        // Reverse order: a bare AGGREGATION first makes the later ALIGN a repeat.
        let mut reversed = RepeatedOptions {
            strict: true,
            seen: SmallVec::new(),
        };
        assert!(reversed.accept(agg));
        assert!(!(reversed.accept(align) & reversed.accept(agg)));
    }

    /// A host command that declines a token reports it exactly as TS.RANGE always has.
    #[test]
    fn test_invalid_range_argument_messages() {
        assert_eq!(
            invalid_range_argument(CommandArgToken::Invalid).to_string(),
            ValkeyError::Str(error_consts::INVALID_ARGUMENT).to_string()
        );
        let named = invalid_range_argument(CommandArgToken::Empty).to_string();
        assert!(named.starts_with("TSDB: invalid argument '"), "{named}");
    }

    #[test]
    fn test_aggregation_list_single_and_order() {
        let types =
            |list: &[AggregationListElement]| list.iter().map(|(ty, _)| *ty).collect::<Vec<_>>();

        let single = parse_aggregation_list("avg").unwrap();
        assert_eq!(types(&single), vec![AggregationType::Avg]);
        assert!(single.iter().all(|(_, cond)| cond.is_none()));

        let list = parse_aggregation_list("avg,min,max").unwrap();
        assert_eq!(
            types(&list),
            vec![
                AggregationType::Avg,
                AggregationType::Min,
                AggregationType::Max
            ]
        );

        // case-insensitive
        let list = parse_aggregation_list("AVG,Max").unwrap();
        assert_eq!(
            types(&list),
            vec![AggregationType::Avg, AggregationType::Max]
        );
    }

    #[test]
    fn test_aggregation_list_errors() {
        // empty elements: leading/trailing/double commas
        assert!(parse_aggregation_list("avg,,max").is_err());
        assert!(parse_aggregation_list("avg,max,").is_err());
        assert!(parse_aggregation_list(",avg").is_err());
        assert!(parse_aggregation_list("").is_err());
        // unknown type
        assert!(parse_aggregation_list("avg,bogus").is_err());
        // duplicates, including differing case
        let err = parse_aggregation_list("avg,AVG").unwrap_err();
        assert!(err.to_string().contains("duplicate aggregation 'avg'"));
        // over the cap: 17 distinct entries
        let too_many = "all,any,avg,count,countall,countif,countnan,first,increase,\
                        irate,last,max,min,none,range,rate,share";
        let err = parse_aggregation_list(too_many).unwrap_err();
        assert_eq!(err.to_string(), error_consts::TOO_MANY_AGGREGATIONS);
        // exactly 16 is allowed (condition-requiring types validated later)
        let sixteen = "all,any,avg,count,countall,countif,countnan,first,increase,\
                       irate,last,max,min,none,range,rate";
        assert_eq!(parse_aggregation_list(sixteen).unwrap().len(), 16);
    }

    #[test]
    fn test_inline_aggregation_condition() {
        // each element carries its own condition
        let list = parse_aggregation_list("countif>5,sumif<=2.5").unwrap();
        assert_eq!(list[0].0, AggregationType::CountIf);
        let cond = list[0].1.unwrap();
        assert_eq!(cond.operator, ComparisonOperator::GreaterThan);
        assert_eq!(cond.value, 5.0);
        assert_eq!(list[1].0, AggregationType::SumIf);
        let cond = list[1].1.unwrap();
        assert_eq!(cond.operator, ComparisonOperator::LessThanOrEqual);
        assert_eq!(cond.value, 2.5);

        // mixed: inline condition alongside a plain (uncontitional) element
        let list = parse_aggregation_list("countif>5,avg").unwrap();
        assert!(list[0].1.is_some());
        assert!(list[1].1.is_none());

        // every operator form parses, longest-match-first (>= vs >)
        for (text, expected) in [
            (">5", ComparisonOperator::GreaterThan),
            (">=5", ComparisonOperator::GreaterThanOrEqual),
            ("<5", ComparisonOperator::LessThan),
            ("<=5", ComparisonOperator::LessThanOrEqual),
            ("==5", ComparisonOperator::Equal),
            ("!=5", ComparisonOperator::NotEqual),
        ] {
            let list = parse_aggregation_list(&format!("countif{text}")).unwrap();
            assert_eq!(list[0].1.unwrap().operator, expected, "operator {text}");
        }

        // negative and fractional values
        let list = parse_aggregation_list("sumif<-3.5").unwrap();
        assert_eq!(list[0].1.unwrap().value, -3.5);
    }

    #[test]
    fn test_inline_aggregation_condition_errors() {
        assert!(parse_aggregation_list(">5").is_err()); // empty aggregator name
        assert!(parse_aggregation_list("countif5").is_err()); // no operator char -> unknown aggregator name
        assert!(parse_aggregation_list("countif>bogus").is_err()); // bad value
        assert!(parse_aggregation_list("bogus>5").is_err()); // unknown aggregator
        // duplicate detection ignores inline condition differences
        let err = parse_aggregation_list("countif>5,countif<10").unwrap_err();
        assert!(err.to_string().contains("duplicate aggregation 'countif'"));
    }

    #[test]
    fn test_condition_distribution() {
        // each filter-capable element carries its own inline condition
        let configs =
            build_aggregator_configs(parse_aggregation_list("countif>5,avg,sum>5").unwrap())
                .unwrap();
        assert_eq!(configs.len(), 3);
        assert!(configs[0].filter().is_some()); // countif
        assert!(configs[1].filter().is_none()); // avg
        assert!(configs[2].filter().is_some()); // sum

        // condition-requiring aggregator without an inline condition is an error
        let err =
            build_aggregator_configs(parse_aggregation_list("countif,avg").unwrap()).unwrap_err();
        assert!(err.to_string().contains("missing condition"));

        // plain list with no inline conditions is fine
        let configs =
            build_aggregator_configs(parse_aggregation_list("avg,max,count").unwrap()).unwrap();
        assert!(configs.iter().all(|c| c.filter().is_none()));
    }

    #[test]
    fn test_inline_condition_on_non_filterable_aggregator_is_an_error() {
        let elements = parse_aggregation_list("avg>5").unwrap();
        let err = build_aggregator_configs(elements).unwrap_err();
        assert!(err.to_string().contains("does not support a filter"));
    }

    #[test]
    fn test_parse_command_arg_token_case_insensitive() {
        let input = b"aGgReGaTiOn";
        let result = parse_command_arg_token(input);
        assert_eq!(result, Some(CommandArgToken::Aggregation));
    }

    #[test]
    fn test_parse_command_arg_token_exhaustive() {
        for token in CommandArgToken::iter() {
            if token == CommandArgToken::Invalid {
                continue;
            }
            let parsed = parse_command_arg_token(token.as_str().as_bytes());
            assert_eq!(parsed, Some(token));
            let lower = token.as_str().to_lowercase();
            let parsed_lowercase = parse_command_arg_token(lower.as_bytes());
            assert_eq!(parsed_lowercase, Some(token));
        }
    }

    #[test]
    fn test_parse_chunk_size_valid_chunk_sizes() {
        // Test valid minimum size
        assert_eq!(
            parse_chunk_size(&MIN_CHUNK_SIZE.to_string()).unwrap(),
            MIN_CHUNK_SIZE
        );

        // Test valid maximum size
        assert_eq!(
            parse_chunk_size(&MAX_CHUNK_SIZE.to_string()).unwrap(),
            MAX_CHUNK_SIZE
        );

        // Test some typical values (multiples of 8)
        assert_eq!(parse_chunk_size("1024").unwrap(), 1024);
        assert_eq!(parse_chunk_size("4096").unwrap(), 4096);
        assert_eq!(parse_chunk_size("8192").unwrap(), 8192);
    }

    #[test]
    fn test_parse_chunk_size_valid_chunk_sizes_with_units() {
        // Test with units
        assert_eq!(parse_chunk_size("1kb").unwrap(), 1000);
        assert_eq!(parse_chunk_size("2Ki").unwrap(), 2048);
        assert_eq!(parse_chunk_size("1mb").unwrap(), 1000 * 1000);
        assert_eq!(parse_chunk_size("0.5Mi").unwrap(), 524288); // 0.5 * 1024 * 1024
    }

    #[test]
    fn test_parse_chunk_size_invalid_non_integer_chunk_sizes() {
        // Test non-integer values
        assert!(parse_chunk_size("123.5").is_err());
        assert!(parse_chunk_size("1.7kb").is_err());
        assert!(parse_chunk_size("invalid").is_err());
    }

    #[test]
    fn test_parse_chunk_size_invalid_chunk_sizes_below_minimum() {
        // Test values below minimum
        let too_small = MIN_CHUNK_SIZE - 8;
        assert!(parse_chunk_size(&too_small.to_string()).is_err());
        assert!(parse_chunk_size("8").is_err()); // Very small value
    }

    #[test]
    fn test_parse_chunk_size_invalid_chunk_sizes_above_maximum() {
        // Test values above maximum
        let too_large = MAX_CHUNK_SIZE + 8;
        assert!(parse_chunk_size(&too_large.to_string()).is_err());
        assert!(parse_chunk_size("1tb").is_err()); // Very large value
    }

    #[test]
    fn test_parse_chunk_size_invalid_non_multiple_of_eight() {
        // Test values are not multiple of 8
        assert!(parse_chunk_size("1025").is_err());
        assert!(parse_chunk_size("4097").is_err());
        assert!(parse_chunk_size("1023").is_err());
    }

    #[test]
    fn test_parse_chunk_size_invalid_format() {
        // Test invalid formatting
        assert!(parse_chunk_size("abc").is_err());
        assert!(parse_chunk_size("").is_err());
        assert!(parse_chunk_size("-1024").is_err());
        assert!(parse_chunk_size("1024kb!").is_err());
        assert!(parse_chunk_size("1024 kb").is_err());
    }

    #[test]
    fn test_parse_chunk_size_edge_cases() {
        // Exactly at the boundaries of multiples of 8
        let valid_near_min = MIN_CHUNK_SIZE;
        let invalid_near_min = MIN_CHUNK_SIZE + 4;

        assert_eq!(
            parse_chunk_size(&valid_near_min.to_string()).unwrap(),
            valid_near_min
        );
        assert!(parse_chunk_size(&invalid_near_min.to_string()).is_err());

        // Test a value that's very close to max but valid
        let valid_near_max = MAX_CHUNK_SIZE - 8;
        assert_eq!(
            parse_chunk_size(&valid_near_max.to_string()).unwrap(),
            valid_near_max
        );
    }
}
