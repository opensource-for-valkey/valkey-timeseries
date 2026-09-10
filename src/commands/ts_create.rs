use crate::commands::command_parser::{
    CommandArgToken, parse_chunk_compression, parse_chunk_size, parse_command_arg_token,
    parse_decimal_digit_rounding, parse_duplicate_policy, parse_ignore_options, parse_metric_name,
    parse_retention, parse_significant_digit_rounding,
};
use crate::common::metrics::rdb::note_series_repairs;
use crate::common::rounding::{NO_ROUNDING_KEYWORD, RoundingStrategy};
use crate::error_consts;
use crate::labels::{Label, MAX_LABELS_PER_SERIES, check_label_name, check_label_nul};
use crate::series::chunks::ChunkEncoding;
use crate::series::index::persistence::is_loading_active;
use crate::series::serialization::LABEL_NUL_KEPT;
use crate::series::{DuplicatePolicy, TimeSeriesOptions, create_and_store_series};
use valkey_module::{Context, NextArg, VALKEY_OK, ValkeyError, ValkeyResult, ValkeyString};

acl_categories!(TS_CREATE, "ts.create", "write fast timeseries");
/// Create a new time series
///
/// TS.CREATE key
///   [METRIC metric]
///   [RETENTION retentionPeriod]
///   [ENCODING <gorilla|chimp|pco|alp|uncompressed|compressed>]
///   [CHUNK_SIZE chunkSize]
///   [DUPLICATE_POLICY duplicatePolicy]
///   [SIGNIFICANT_DIGITS significantDigits | DECIMAL_DIGITS decimalDigits]
///   [IGNORE ignoreMaxTimediff ignoreMaxValDiff]
///   [LABELS label1=value1 label2=value2 ...]
#[valkey_module_macros::command({
    name: "ts.create",
    flags: [Write, DenyOOM],
    summary: "Create a new time series.",
    complexity: "O(1)",
    since: "1.0.0",
    arity: -2,
    key_spec: [{
        flags: [ReadWrite, Insert],
        begin_search: Index({ index: 1 }),
        find_keys: Range({ last_key: 0, steps: 1, limit: 0 })
    }]
})]
pub fn ts_create_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    let (parsed_key, options) = parse_create_options(args)?;

    let _ = create_and_store_series(ctx, &parsed_key, options, true, false)?;

    VALKEY_OK
}

pub fn parse_create_options(
    args: Vec<ValkeyString>,
) -> ValkeyResult<(ValkeyString, TimeSeriesOptions)> {
    if args.len() < 2 {
        return Err(ValkeyError::WrongArity);
    }

    let mut args = args;
    let key = args.remove(1);

    let options = parse_series_options(args, 1, &[CommandArgToken::OnDuplicate])?;

    // if options.labels.is_empty() {
    //     return Err(ValkeyError::Str(
    //         error_consts::INVALID_OR_MISSING_METRIC_NAME,
    //     ));
    // }

    Ok((key, options))
}

pub fn parse_series_options(
    args: Vec<ValkeyString>,
    args_to_skip: usize,
    invalid_args: &[CommandArgToken],
) -> ValkeyResult<TimeSeriesOptions> {
    parse_series_options_onto(
        TimeSeriesOptions::from_config(),
        args,
        args_to_skip,
        invalid_args,
    )
}

/// Parse series options onto `base`.
///
/// Creating a series starts from the module configuration, so every unset option
/// lands on its configured default. Altering one starts from
/// [`TimeSeriesOptions::empty`] instead: `TS.ALTER` must leave a property it was
/// not given alone, which it can only tell apart if the parser leaves it `None`.
pub fn parse_series_options_onto(
    base: TimeSeriesOptions,
    args: Vec<ValkeyString>,
    args_to_skip: usize,
    invalid_args: &[CommandArgToken],
) -> ValkeyResult<TimeSeriesOptions> {
    let mut metric_set = false;

    let mut options = base;

    // Labels are variadic, so we handle them first to make parsing easier. LABELS ends
    // the option list (DIV-0043), so the list starts at the first LABELS *keyword* in
    // the option region — found by walking option boundaries, not by matching raw
    // arguments, so an operand spelled `labels` (`METRIC labels`, `LABELS type labels`,
    // a key named `labels` in `TS.ADD labels <ts> <v>`) is never taken for it.
    let pos = series_option_keywords(&args, args_to_skip)
        .find(|&(_, token)| token == CommandArgToken::Labels)
        .map(|(pos, _)| pos);

    // Extract and process labels if they exist
    let args = if let Some(pos) = pos {
        let mut args_inner = args;
        let label_section = args_inner.split_off(pos);
        // Skip the "LABELS" token itself and parse the remaining elements
        if label_section.len() > 1 {
            options.labels = Some(parse_labels(&label_section[1..])?);
        } else {
            options.labels = Some(Vec::new()); // we explicitly set it to empty if no labels are provided
        }
        metric_set = true;
        args_inner
    } else {
        args
    };

    // Process the remaining arguments (skipping the key)
    let mut args_iter = args.into_iter().skip(args_to_skip).peekable();

    // RedisTimeSeries resolves each option from its *first* occurrence and never
    // looks at a later one — `RETENTION 100 RETENTION bogus` is accepted and
    // keeps 100. Repeats of the shared options are therefore consumed (operands
    // included, unvalidated) and discarded rather than overwriting the value.
    let mut seen: Vec<CommandArgToken> = Vec::new();

    // Rounding already on `base` (the configured `ts-decimal-digits`/`ts-significant-digits`
    // default) is not "named": a rounding option here overrides it. See `RoundingChoice`.
    let mut rounding = RoundingChoice::default();

    while let Some(arg) = args_iter.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        if invalid_args.contains(&token) {
            return Err(ValkeyError::Str(error_consts::INVALID_ARGUMENT));
        }

        if let Some(operands) = first_occurrence_wins_operands(token) {
            if seen.contains(&token) {
                for _ in 0..operands {
                    if args_iter.next().is_none() {
                        break;
                    }
                }
                continue;
            }
            seen.push(token);
        }

        // Encoding has two spellings and they are not symmetric on RTS: an
        // explicit `ENCODING <v>` wins over a bare COMPRESSED/UNCOMPRESSED keyword
        // wherever the two appear relative to each other, while two bare keywords
        // resolve first-wins like every other option.
        if matches!(
            token,
            CommandArgToken::Compressed | CommandArgToken::Uncompressed
        ) {
            if seen.contains(&CommandArgToken::Encoding)
                || seen.contains(&CommandArgToken::Compressed)
            {
                continue;
            }
            seen.push(CommandArgToken::Compressed);
        }

        match token {
            CommandArgToken::ChunkSize => {
                let arg = args_iter
                    .next_str()
                    .map_err(|_| ValkeyError::Str(error_consts::CANNOT_PARSE_CHUNK_SIZE))?;
                options.chunk_size = Some(parse_chunk_size(arg)?)
            }
            CommandArgToken::Encoding => {
                options.chunk_encoding = parse_chunk_compression(&mut args_iter)?;
            }
            // RTS still accepts the pre-ENCODING spelling — a bare COMPRESSED or
            // UNCOMPRESSED keyword with no operand — on TS.CREATE, TS.ADD and the
            // counter commands.
            CommandArgToken::Compressed => {
                options.chunk_encoding = ChunkEncoding::default();
            }
            CommandArgToken::Uncompressed => {
                options.chunk_encoding = ChunkEncoding::Uncompressed;
            }
            CommandArgToken::DecimalDigits => {
                rounding.claim()?;
                // `none` is the operand that means "no rounding", as opposed to `0` digits.
                let strategy = if args_iter
                    .next_if(|arg| is_no_rounding_keyword(arg.as_slice()))
                    .is_some()
                {
                    None
                } else {
                    Some(parse_decimal_digit_rounding(&mut args_iter)?)
                };
                rounding.apply(&mut options, strategy);
            }
            CommandArgToken::DuplicatePolicy => {
                let Some(arg) = args_iter.next() else {
                    return Err(ValkeyError::Str(error_consts::MISSING_DUPLICATE_POLICY));
                };
                let policy: DuplicatePolicy = DuplicatePolicy::try_from(arg.as_slice())?;
                options.duplicate_policy = Some(policy);
            }
            CommandArgToken::OnDuplicate => {
                options.on_duplicate = Some(parse_duplicate_policy(&mut args_iter)?);
            }
            CommandArgToken::Metric => {
                if metric_set {
                    return Err(ValkeyError::Str(error_consts::METRIC_ALREADY_SET));
                }
                // Set here too, not only by LABELS: a second METRIC used to replace the first.
                metric_set = true;
                let metric = args_iter.next_string()?;
                let labels = parse_metric_name(&metric)?;
                // Quoted names and values decode escapes, so `\x00` arrives here as a NUL.
                for label in &labels {
                    check_label_nul_unless_own_load(label.name.as_bytes(), label.value.as_bytes())?;
                }
                options.labels = Some(labels);
            }
            CommandArgToken::Ignore => {
                let (ignore_max_timediff, ignore_max_val_diff) =
                    parse_ignore_options(&mut args_iter)?;
                options.ignore = Some((ignore_max_timediff as u64, ignore_max_val_diff));
            }
            CommandArgToken::Retention => options.retention(parse_retention(&mut args_iter)?),
            CommandArgToken::SignificantDigits => {
                rounding.claim()?;
                let strategy = parse_significant_digit_rounding(&mut args_iter)?;
                rounding.apply(&mut options, Some(strategy));
            }
            _ => {
                return Err(ValkeyError::Str(error_consts::INVALID_ARGUMENT));
            }
        };
    }

    Ok(options)
}

/// The rounding options of one command: `DECIMAL_DIGITS` and `SIGNIFICANT_DIGITS` exclude each
/// other, and `DECIMAL_DIGITS none` is a choice too (no rounding).
///
/// Exclusion is *within the command*. Rounding already on the baseline — the configured
/// `ts-decimal-digits`/`ts-significant-digits` default — does not count as named, so naming one
/// here overrides it. Otherwise a node with a configured default could not create a series with
/// any other rounding, nor without any, which is exactly what a replica applying the `TS.CREATE`
/// an auto-creating primary replicates has to do.
#[derive(Debug, Default)]
struct RoundingChoice {
    named: bool,
}

impl RoundingChoice {
    /// Records that a rounding option was named, or errors if one already was. Called before the
    /// option's operand is read, so a second rounding option is reported as such even when its
    /// operand is malformed.
    fn claim(&mut self) -> ValkeyResult<()> {
        if self.named {
            return Err(ValkeyError::Str(error_consts::ROUNDING_ALREADY_SET));
        }
        self.named = true;
        Ok(())
    }

    /// Sets the chosen rounding (`None`: no rounding at all) on `options`.
    fn apply(&self, options: &mut TimeSeriesOptions, strategy: Option<RoundingStrategy>) {
        options.rounding = strategy;
        options.no_rounding = strategy.is_none();
    }
}

/// Whether a `DECIMAL_DIGITS` operand is the `none` keyword (any case).
fn is_no_rounding_keyword(arg: &[u8]) -> bool {
    arg.eq_ignore_ascii_case(NO_ROUNDING_KEYWORD.as_bytes())
}

/// Operand count for the options RedisTimeSeries resolves first-occurrence-wins,
/// or `None` for options outside that shared surface — the Valkey-TimeSeries-only
/// ones keep their own already-set diagnostics. The bare COMPRESSED/UNCOMPRESSED
/// keywords are handled separately (see the call site).
fn first_occurrence_wins_operands(token: CommandArgToken) -> Option<usize> {
    matches!(
        token,
        CommandArgToken::Retention
            | CommandArgToken::Encoding
            | CommandArgToken::ChunkSize
            | CommandArgToken::DuplicatePolicy
            | CommandArgToken::OnDuplicate
            | CommandArgToken::Ignore
    )
    .then(|| series_option_operands(token))
}

/// The option keywords of a series-option list starting at `start`, with their
/// indexes, walked the way the option parser consumes them: each keyword is followed
/// by its operands, which are skipped rather than inspected. The walk stops after
/// LABELS, whose variadic operands end the list.
///
/// Unknown tokens are yielded as `CommandArgToken::default()` with no operands; the
/// option parser rejects them.
pub(crate) fn series_option_keywords(
    args: &[ValkeyString],
    start: usize,
) -> impl Iterator<Item = (usize, CommandArgToken)> + '_ {
    let mut index = start;
    std::iter::from_fn(move || {
        let arg = args.get(index)?;
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        let at = index;
        index = if token == CommandArgToken::Labels {
            args.len()
        } else {
            index + 1 + series_option_operands(token)
        };
        Some((at, token))
    })
}

/// Operand count of each series option (including TS.INCRBY/TS.DECRBY's TIMESTAMP).
fn series_option_operands(token: CommandArgToken) -> usize {
    match token {
        CommandArgToken::ChunkSize
        | CommandArgToken::DecimalDigits
        | CommandArgToken::DuplicatePolicy
        | CommandArgToken::Encoding
        | CommandArgToken::Metric
        | CommandArgToken::OnDuplicate
        | CommandArgToken::Retention
        | CommandArgToken::SignificantDigits
        | CommandArgToken::Timestamp => 1,
        CommandArgToken::Ignore => 2,
        _ => 0,
    }
}

/// Refuses a label holding a NUL (DIV-0068), except while the server replays its own AOF or a
/// full sync from its primary: an older build may have written `TS.ALTER ... LABELS a "b\0c"`,
/// and own data is kept and counted, as `normalize_series` does for an RDB. The label index
/// leaves such a label out (`IndexKey::has_interior_nul`).
fn check_label_nul_unless_own_load(name: &[u8], value: &[u8]) -> ValkeyResult<()> {
    match check_label_nul(name, value) {
        Err(_) if is_loading_active() => {
            note_series_repairs(b"", "own", &[], &[LABEL_NUL_KEPT]);
            Ok(())
        }
        result => result,
    }
}

/// Refuses a `LABELS` list of more than [`MAX_LABELS_PER_SERIES`] pairs before any of it is
/// parsed: every label is interned, indexed, and copied into each reply that lists the series'
/// labels, so an unbounded list is unbounded work and memory for one command. `METRIC` has the
/// same cap (`parse_metric_name`). The count is of pairs as given, duplicates included.
///
/// A replay of the server's own AOF or full sync is exempt, as for a NUL in a label: an older
/// build accepted any count, and a refused command there stops the server from starting.
fn check_label_count_unless_own_load(count: usize) -> ValkeyResult<()> {
    if count > MAX_LABELS_PER_SERIES && !is_loading_active() {
        return Err(ValkeyError::Str(error_consts::TOO_MANY_LABELS));
    }
    Ok(())
}

/// Parse labels from the command arguments. It's variadic, so it should be the last argument
/// in the command, otherwise we end in ambiguity
fn parse_labels(args: &[ValkeyString]) -> ValkeyResult<Vec<Label>> {
    if args.is_empty() {
        return Ok(Vec::new());
    }
    if !args.len().is_multiple_of(2) {
        return Err(ValkeyError::Str(error_consts::CANNOT_PARSE_LABELS));
    }
    check_label_count_unless_own_load(args.len() / 2)?;

    let mut labels = Vec::with_capacity(args.len() / 2);

    for arg in args.chunks(2) {
        let name = &arg[0];
        let value = &arg[1];

        if name.is_empty() || value.is_empty() {
            // An empty label name or value is a LABELS parse failure, not a
            // duplicate — and "Couldn't parse LABELS" is the RTS text for it.
            return Err(ValkeyError::Str(error_consts::CANNOT_PARSE_LABELS));
        }
        check_label_name(name.as_slice())?;
        check_label_nul_unless_own_load(name.as_slice(), value.as_slice())?;

        let label = Label::new(name.to_string_lossy(), value.to_string_lossy());
        labels.push(label);
    }

    Ok(labels)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rounding_already_set(result: ValkeyResult<()>) -> bool {
        matches!(
            result,
            Err(ValkeyError::Str(error_consts::ROUNDING_ALREADY_SET))
        )
    }

    /// Options as `TS.CREATE` starts them: the configured rounding default already in place.
    fn configured(rounding: Option<RoundingStrategy>) -> TimeSeriesOptions {
        TimeSeriesOptions {
            rounding,
            ..TimeSeriesOptions::empty()
        }
    }

    #[test]
    fn test_none_is_a_keyword_in_any_case_and_nothing_else() {
        for arg in ["none", "NONE", "None", "nOnE"] {
            assert!(is_no_rounding_keyword(arg.as_bytes()), "{arg}");
        }
        for arg in ["", "0", "1", "nonee", "no", "nul", "-1", " none"] {
            assert!(!is_no_rounding_keyword(arg.as_bytes()), "{arg:?}");
        }
    }

    #[test]
    fn test_none_alone_means_no_rounding() {
        let mut options = TimeSeriesOptions::empty();
        let mut choice = RoundingChoice::default();
        choice.claim().unwrap();
        choice.apply(&mut options, None);
        assert_eq!(options.rounding, None);
        assert!(options.no_rounding);
    }

    #[test]
    fn test_none_overrides_a_configured_default() {
        for default in [
            RoundingStrategy::DecimalDigits(2),
            RoundingStrategy::SignificantDigits(4),
        ] {
            let mut options = configured(Some(default));
            let mut choice = RoundingChoice::default();
            choice.claim().expect("the configured default is not named");
            choice.apply(&mut options, None);
            assert_eq!(options.rounding, None, "{default}");
            assert!(options.no_rounding, "{default}");
        }
    }

    #[test]
    fn test_digits_override_a_configured_default() {
        let mut options = configured(Some(RoundingStrategy::DecimalDigits(2)));
        let mut choice = RoundingChoice::default();
        choice.claim().unwrap();
        choice.apply(&mut options, Some(RoundingStrategy::SignificantDigits(3)));
        assert_eq!(
            options.rounding,
            Some(RoundingStrategy::SignificantDigits(3))
        );
        assert!(!options.no_rounding);
    }

    #[test]
    fn test_none_conflicts_with_significant_digits_in_either_order() {
        let mut options = TimeSeriesOptions::empty();

        // DECIMAL_DIGITS none SIGNIFICANT_DIGITS 3
        let mut choice = RoundingChoice::default();
        choice.claim().unwrap();
        choice.apply(&mut options, None);
        assert!(rounding_already_set(choice.claim()));

        // SIGNIFICANT_DIGITS 3 DECIMAL_DIGITS none
        let mut choice = RoundingChoice::default();
        choice.claim().unwrap();
        choice.apply(&mut options, Some(RoundingStrategy::SignificantDigits(3)));
        assert!(rounding_already_set(choice.claim()));
    }

    #[test]
    fn test_repeating_a_rounding_option_is_rejected() {
        let mut choice = RoundingChoice::default();
        choice.claim().unwrap();
        assert!(rounding_already_set(choice.claim()));
        assert!(rounding_already_set(choice.claim()));
    }
}
