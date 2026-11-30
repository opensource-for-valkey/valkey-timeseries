use crate::commands::command_parser::{
    CommandArgIterator, CommandArgToken, check_local_and_hashtag, parse_command_arg_token,
    parse_hash_tags, parse_optional_token_block, parse_series_selector_list,
    parse_timestamp_range_value,
};
use crate::commands::ts_mdel_fanout_command::MDelFanoutCommand;
use crate::error_consts;
use crate::fanout::{FanoutClientCommand, is_clustered};
use crate::labels::filters::SeriesSelector;
use crate::series::{TimestampRange, delete_series_by_selectors};
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

acl_categories!(TS_MDEL, "ts.mdel", "write timeseries");
/// TS.MDEL [fromTimestamp toTimestamp] [HASHTAG hash_tag,... | LOCAL] FILTER label=value [label=value ...]
///     [HASHTAG hash_tag,... | LOCAL]
///
/// Two modes:
/// 1. Range deletion: TS.MDEL fromTimestamp toTimestamp FILTER label=value
///    - Removes samples in [fromTimestamp, toTimestamp] for matching series
/// 2. Series deletion: TS.MDEL FILTER label=value
///    - Removes entire time series matching the filter
///
/// In cluster mode `HASHTAG` limits the deletion to the shards owning those tags, and `LOCAL` to
/// this node, which must be a primary. Either may also follow the `FILTER` list, which ends at
/// them: read as bare metric-name selectors instead, a trailing `LOCAL` would have widened a
/// deletion meant for one node to the whole cluster.
#[valkey_module_macros::command({
    name: "ts.mdel",
    flags: [Write, DenyOOM],
    summary: "Delete samples or entire time series matching a filter.",
    complexity: "O(N*M) where N is the number of matching series and M the number of samples removed per series.",
    since: "1.0.0",
    arity: -2,
    key_spec: []
})]
pub fn ts_mdel_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    let mut args = args.into_iter().skip(1).peekable();

    // Check if we have a timestamp range or just FILTER
    let MDelArgs {
        date_range,
        tags,
        local,
        filters,
    } = parse_mdel_args(&mut args)?;

    if is_clustered(ctx) && !local {
        let operation = MDelFanoutCommand::new(filters, date_range, tags);
        return operation.exec(ctx);
    }

    // `delete_series_by_selectors` propagates the resolved effects itself (`DEL` / `TS.DEL`), on
    // this path and on the clustered one above. Replicating verbatim here as well would apply the
    // deletion twice on the replica, and would re-resolve relative timestamp bounds against the
    // replica's clock.
    let total_deleted = delete_series_by_selectors(ctx, &filters, date_range)?;

    Ok(ValkeyValue::from(total_deleted))
}

struct MDelArgs {
    date_range: Option<TimestampRange>,
    tags: Vec<String>,
    local: bool,
    filters: Vec<SeriesSelector>,
}

/// Consumes `[HASHTAG hash_tag,... | LOCAL]` at the current position, in either order, and says
/// whether either was given.
///
/// Each option may be given once per command, counting both sides of `FILTER`. A second
/// `HASHTAG` is refused rather than replacing the first: a delete that kept only the last list
/// would quietly skip the shards the earlier one named.
fn parse_mdel_scope(
    args: &mut CommandArgIterator,
    tags: &mut Vec<String>,
    local: &mut bool,
) -> ValkeyResult<bool> {
    let mut given = false;
    parse_optional_token_block(
        args,
        &[CommandArgToken::HashTag, CommandArgToken::Local],
        2,
        |token, args| {
            match token {
                CommandArgToken::HashTag if !tags.is_empty() => {
                    return Err(ValkeyError::Str(error_consts::HASHTAG_REPEATED));
                }
                CommandArgToken::Local if *local => {
                    return Err(ValkeyError::Str(error_consts::LOCAL_REPEATED));
                }
                CommandArgToken::HashTag => *tags = parse_hash_tags(args)?,
                CommandArgToken::Local => *local = true,
                _ => unreachable!("parse_optional_token_block yields only HASHTAG and LOCAL"),
            }
            given = true;
            Ok(())
        },
    )?;
    check_local_and_hashtag(*local, tags)?;
    Ok(given)
}

/// Parses the `FILTER` list, which ends at `HASHTAG` / `LOCAL`, and the scope options after it.
/// Nothing may follow them.
fn parse_mdel_filters(
    args: &mut CommandArgIterator,
    tags: &mut Vec<String>,
    local: &mut bool,
) -> ValkeyResult<Vec<SeriesSelector>> {
    let filters =
        parse_series_selector_list(args, &[CommandArgToken::HashTag, CommandArgToken::Local])?;
    parse_mdel_scope(args, tags, local)?;
    if args.peek().is_some() {
        return Err(ValkeyError::Str(error_consts::INVALID_ARGUMENT));
    }
    Ok(filters)
}

fn next_is_filter(args: &mut CommandArgIterator) -> ValkeyResult<bool> {
    let next = args
        .peek()
        .ok_or(ValkeyError::Str(error_consts::MISSING_FILTER))?;
    Ok(parse_command_arg_token(next.as_slice()) == Some(CommandArgToken::Filter))
}

fn parse_mdel_args(args: &mut CommandArgIterator) -> ValkeyResult<MDelArgs> {
    let mut tags = Vec::new();
    let mut local = false;

    if args.peek().is_none() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }

    let scope_first = parse_mdel_scope(args, &mut tags, &mut local)?;

    if next_is_filter(args)? {
        // Series deletion mode: FILTER is first, or follows HASHTAG / LOCAL.
        args.next(); // consume FILTER token
        let filters = parse_mdel_filters(args, &mut tags, &mut local)?;
        return Ok(MDelArgs {
            date_range: None,
            tags,
            local,
            filters,
        });
    }

    // HASHTAG / LOCAL go after the timestamp range, never before it.
    if scope_first {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }

    // Range deletion mode: parse timestamps first
    let start_str = args
        .next()
        .ok_or(ValkeyError::Str(error_consts::INVALID_START_TIMESTAMP))?;
    let start = parse_timestamp_range_value(
        start_str
            .try_as_str()
            .map_err(|_| ValkeyError::Str(error_consts::INVALID_START_TIMESTAMP))?,
    )
    .map_err(|_| ValkeyError::Str(error_consts::INVALID_START_TIMESTAMP))?;

    let end_str = args
        .next()
        .ok_or(ValkeyError::Str(error_consts::INVALID_END_TIMESTAMP))?;
    let end = parse_timestamp_range_value(
        end_str
            .try_as_str()
            .map_err(|_| ValkeyError::Str(error_consts::INVALID_END_TIMESTAMP))?,
    )
    .map_err(|_| ValkeyError::Str(error_consts::INVALID_END_TIMESTAMP))?;

    let date_range = TimestampRange::new(start, end)?;

    // HASHTAG / LOCAL are also allowed between the timestamp range and FILTER.
    if args.peek().is_none() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }
    parse_mdel_scope(args, &mut tags, &mut local)?;

    // Now expect FILTER keyword
    if !next_is_filter(args)? {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }
    args.next(); // consume FILTER token

    let filters = parse_mdel_filters(args, &mut tags, &mut local)?;

    Ok(MDelArgs {
        date_range: Some(date_range),
        tags,
        local,
        filters,
    })
}
