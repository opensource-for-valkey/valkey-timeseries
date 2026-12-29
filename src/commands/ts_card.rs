use super::ts_card_fanout_command::CardFanoutCommand;
use crate::commands::analysis_runner::{
    SeriesReadPlacement, run_read_on_analysis_lane, schedule_series_read,
};
use crate::commands::command_parser::parse_metadata_command_args;
use crate::common::acl::KeyAccess;
use crate::common::threads::GilSource;
use crate::error_consts;
use crate::fanout::{FanoutClientCommand, is_clustered};
use crate::series::index::{
    INLINE_SERIES_READ_LIMIT, SeriesCursor, SeriesSelection, count_series_by_selectors_planned,
    try_count_from_index,
};
use crate::series::request_types::MatchFilterOptions;
use valkey_module::{
    AclPermissions, Context, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue,
};

acl_categories!(TS_CARD, "ts.card", "read timeseries");
///
/// TS.CARD [FILTER_BY_RANGE fromTimestamp toTimestamp] [HASHTAG hash_tag,... | LOCAL] [FILTER filter...]
///
/// returns the number of unique time series that match a certain label set.
#[valkey_module_macros::command({
    name: "ts.card",
    flags: [ReadOnly],
    summary: "Count the time series matching a filter.",
    complexity: "O(N) where N is the number of time series that match the filters.",
    since: "1.0.0",
    arity: -1,
    key_spec: []
})]
pub fn ts_card_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    let mut args = args.into_iter().skip(1).peekable();
    let (options, tags, local) = parse_metadata_command_args(&mut args, false)?;

    if options.date_range.is_some() && options.matchers.is_empty() {
        return Err(ValkeyError::Str(error_consts::CARD_NEEDS_MATCHER));
    }

    if is_clustered(ctx) && !local {
        if options.matchers.is_empty() {
            // A bare count is the sum of every shard's series count: exact, since each series
            // lives on one shard. Each shard checks the caller can read every key, as a
            // standalone bare count does; checking here as well refuses the caller before the
            // fan-out, with the standalone error rather than a wrapped shard error.
            if !KeyAccess::new(ctx, AclPermissions::ACCESS).is_unrestricted() {
                return Err(ValkeyError::Str(
                    error_consts::ALL_KEYS_READ_PERMISSION_ERROR,
                ));
            }
        }
        let operation = CardFanoutCommand::new(options, tags);
        return operation.exec(ctx);
    }

    // A caller who may read every key is answered from the index, inline. For anyone else each
    // match is checked, so the count is scheduled like a read.
    if options.date_range.is_none()
        && let Some(count) = try_count_from_index(ctx, &options.matchers)?
    {
        return Ok(ValkeyValue::from(count));
    }

    let selection = SeriesSelection::Matching(&options.matchers);
    match schedule_series_read(ctx, selection, options.date_range, INLINE_SERIES_READ_LIMIT)? {
        SeriesReadPlacement::Background(plan) => run_read_on_analysis_lane(
            ctx,
            "series count",
            move |src| read_count(src, plan, &options),
            |reply_ctx, count| {
                reply_ctx.reply_with_integer(count as i64);
            },
        ),
        SeriesReadPlacement::Inline(plan) => read_count(ctx, plan, &options).map(ValkeyValue::from),
    }
}

/// The batched count itself: over `plan` when the command planned it, otherwise planned here.
fn read_count<S: GilSource + ?Sized>(
    src: &S,
    plan: Option<SeriesCursor>,
    options: &MatchFilterOptions,
) -> ValkeyResult<usize> {
    count_series_by_selectors_planned(src, plan, &options.matchers, options.date_range)
}
