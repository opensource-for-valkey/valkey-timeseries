use crate::commands::analysis_runner::{
    can_read_on_analysis_lane, reserve_analysis_slot, run_reserved_read_on_analysis_lane,
};
use crate::commands::command_parser::{
    CommandArgToken, LabelStatsOptions, parse_command_arg_token,
};
use crate::commands::parse_stats_command_args;
use crate::commands::ts_labelstats_fanout_command::LabelStatsFanoutCommand;
use crate::commands::ts_labelstats_totals_fanout_command::LabelTotalsFanoutCommand;
use crate::common::acl::check_metadata_permissions;
use crate::common::context::get_current_db;
use crate::common::replies::ReplyContext;
use crate::fanout::{FanoutClientCommand, is_clustered};
use crate::series::index::{LabelScan, LabelTotals, PostingStat, PostingsStats, read_db_index};
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

/// `TS.LABELSTATS` without a `FILTER` block: the command name plus `LABEL <label>`,
/// `LIMIT <n>`, and `HASHTAG <hash_tag,...>`, and one more slot so that `TOTALS` beside `LABEL`
/// and `LIMIT` reports the conflict rather than the arity. `FILTER` is variadic, so only the
/// arguments preceding it are bounded.
const MAX_FIXED_ARGS: usize = 8;

acl_categories!(TS_LABELSTATS, "ts.labelstats", "read timeseries");
/// https://prometheus.io/docs/prometheus/latest/querying/api/#tsdb-stats
#[valkey_module_macros::command({
    name: "ts.labelstats",
    flags: [ReadOnly],
    summary: "Return cardinality statistics about labels and metric names.",
    complexity: "O(N) where N is the number of indexed label-value pairs.",
    since: "1.0.0",
    arity: -1,
    key_spec: []
})]
pub fn ts_labelstats_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    let fixed_args = args
        .iter()
        .position(|arg| parse_command_arg_token(arg) == Some(CommandArgToken::Filter))
        .unwrap_or(args.len());
    if fixed_args > MAX_FIXED_ARGS {
        return Err(ValkeyError::WrongArity);
    }

    let mut args = args.into_iter().skip(1).peekable();
    let options = parse_stats_command_args(&mut args)?;

    // Label statistics expose every label name and value in the keyspace, so they take
    // the same all-keys gate as TS.LABELNAMES / TS.LABELVALUES. Unfiltered TOTALS without that
    // access still report the series count, but nothing more: label and pair totals would let
    // a caller who can write one key probe for label values in keys it cannot read.
    let series_only = if options.totals && options.filters.is_empty() {
        check_metadata_permissions(ctx).is_err()
    } else {
        check_metadata_permissions(ctx)?;
        false
    };

    if options.totals && is_clustered(ctx) && !options.local {
        return LabelTotalsFanoutCommand::new(options, series_only).exec(ctx);
    }

    if options.totals && series_only {
        let series = read_db_index(get_current_db(ctx)).count() as u64;
        reply_with_label_totals(&ReplyContext::new(ctx.ctx), series, None, false);
        return Ok(ValkeyValue::NoReply);
    }

    if is_clustered(ctx) && !options.local {
        let operation = LabelStatsFanoutCommand::new(options);
        return operation.exec(ctx);
    }

    labelstats_local(ctx, options)
}

/// Work a local read may do on the main thread, in the units of [`local_stats_work`]. One unit
/// is about 28 ns, so this holds the server for about 0.2 ms; handing the read to the lane costs
/// its caller 20-50 us. Measured on an M2 with 100,000 series.
const INLINE_STATS_WORK: usize = 8192;

/// A label-value pair counted within a `FILTER`'s matches, against one counted whole. Between
/// two and three times the cost, plus the share of planning the filter.
const FILTERED_PAIR_WORK: usize = 4;

/// One entry of a ranked list: built, sorted and replied.
const REPLY_ENTRY_WORK: usize = 8;

/// An upper estimate of a local read's cost, from the number of `pairs` in the label index. A
/// scan visits every pair whatever the filter matches, so a narrow filter is no cheaper.
fn local_stats_work(options: &LabelStatsOptions, pairs: usize) -> usize {
    let pair_work = if options.filters.is_empty() {
        1
    } else {
        FILTERED_PAIR_WORK
    };
    // The lists that can reach `LIMIT`: label-value pairs, metric names and the focus label's
    // values. Label names are few.
    let lists: usize = match (options.totals, &options.label) {
        (true, _) => 0,
        (false, None) => 2,
        (false, Some(_)) => 3,
    };
    let entries = options.limit.min(pairs).saturating_mul(lists);
    pairs
        .saturating_mul(pair_work)
        .saturating_add(entries.saturating_mul(REPLY_ENTRY_WORK))
}

/// What a local read found, for whichever thread replies.
enum LocalStats {
    Totals(LabelTotals),
    Ranked(PostingsStats),
}

impl LocalStats {
    fn read(db: i32, options: &LabelStatsOptions, scan: LabelScan<'_>) -> ValkeyResult<Self> {
        let index = read_db_index(db);
        if options.totals {
            return index
                .label_totals_by_selectors(&options.filters, false, scan)
                .map(LocalStats::Totals);
        }
        // `seriesCountByFocusLabelValue` is reported only when a focus label was asked for:
        // without `LABEL` the index skips it. `LABEL ""` still counts as asking, and focuses on
        // the metric name.
        index
            .stats_by_selectors(
                &options.filters,
                options.label.as_deref(),
                options.limit,
                scan,
            )
            .map(LocalStats::Ranked)
    }

    fn reply(&self, ctx: &ReplyContext) {
        match self {
            LocalStats::Totals(totals) => {
                let distinct = (totals.label_names.len() as u64, totals.pair_count);
                reply_with_label_totals(ctx, totals.series_count, Some(distinct), false);
            }
            LocalStats::Ranked(stats) => reply_with_postings_stats(ctx, stats),
        }
    }
}

/// Answers from this node's index: on the main thread when the read is small, and otherwise on
/// the analysis lane, where it is not a point-in-time view. A read the lane has no room for is
/// answered on the main thread: moving it is only an optimization.
///
/// The caller has passed the all-keys gate. The read takes only index data, so it needs no
/// module lock, and no further check, on either thread.
fn labelstats_local(ctx: &Context, options: LabelStatsOptions) -> ValkeyResult {
    let db = get_current_db(ctx);
    let pairs = read_db_index(db).counts(db).terms;
    if local_stats_work(&options, pairs) > INLINE_STATS_WORK
        && can_read_on_analysis_lane(ctx)
        && let Ok(slot) = reserve_analysis_slot(ctx, "label statistics")
    {
        return run_reserved_read_on_analysis_lane(
            ctx,
            slot,
            move |src| {
                LocalStats::read(src.db(), &options, LabelScan::Background(&|| src.expired()))
            },
            |reply_ctx, stats| stats.reply(reply_ctx),
        );
    }

    LocalStats::read(db, &options, LabelScan::Inline)?.reply(&ReplyContext::new(ctx.ctx));
    Ok(ValkeyValue::NoReply)
}

/// The `TS.LABELSTATS TOTALS` reply: the series count, then the distinct label and pair totals
/// when the caller may see them (`distinct`), and whether the pair total is an estimate (a
/// cluster merge the shards' exact counts could not pin).
pub(super) fn reply_with_label_totals(
    ctx: &ReplyContext,
    series: u64,
    distinct: Option<(u64, u64)>,
    approximate: bool,
) {
    ctx.reply_with_map(if distinct.is_some() { 4 } else { 2 });
    ctx.reply_with_string("totalSeries");
    ctx.reply_with_integer(series as i64);
    if let Some((labels, pairs)) = distinct {
        ctx.reply_with_string("totalLabels");
        ctx.reply_with_integer(labels as i64);
        ctx.reply_with_string("totalLabelValuePairs");
        ctx.reply_with_integer(pairs as i64);
    }
    ctx.reply_with_string("approximate");
    ctx.reply_with_bool(approximate);
}

pub(super) fn reply_with_postings_stats(ctx: &ReplyContext, stats: &PostingsStats) {
    let map_len = 6 + if stats.series_count_by_focus_label_value.is_some() {
        1
    } else {
        0
    };
    ctx.reply_with_map(map_len);

    ctx.reply_with_string("totalSeries");
    ctx.reply_with_integer(stats.series_count as i64);

    ctx.reply_with_string("totalLabels");
    ctx.reply_with_integer(stats.label_count as i64);

    ctx.reply_with_string("totalLabelValuePairs");
    ctx.reply_with_integer(stats.total_label_value_pairs as i64);

    ctx.reply_with_string("seriesCountByMetricName");
    reply_with_stats_slice(ctx, &stats.series_count_by_metric_name);
    ctx.reply_with_string("labelValueCountByLabelName");
    reply_with_stats_slice(ctx, &stats.series_count_by_label_name);
    if let Some(series_count_by_focus_label_value) = &stats.series_count_by_focus_label_value {
        ctx.reply_with_string("seriesCountByFocusLabelValue");
        reply_with_stats_slice(ctx, series_count_by_focus_label_value);
    }
    ctx.reply_with_string("seriesCountByLabelValuePair");
    reply_with_stats_slice(ctx, &stats.series_count_by_label_value_pairs);
}

fn reply_with_stats_slice(ctx: &ReplyContext, items: &[PostingStat]) {
    ctx.reply_with_array(items.len());
    for item in items {
        reply_with_posting_stat(ctx, item);
    }
}

fn reply_with_posting_stat(ctx: &ReplyContext, stat: &PostingStat) {
    ctx.reply_with_map(1);
    ctx.reply_with_string(&stat.name);
    ctx.reply_with_integer(stat.count as i64);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::series_selector::parse_series_selector;

    fn inline_pairs(options: &LabelStatsOptions) -> usize {
        (0..=INLINE_STATS_WORK)
            .rev()
            .find(|&pairs| local_stats_work(options, pairs) <= INLINE_STATS_WORK)
            .unwrap()
    }

    /// The documented cutoffs (docs/commands/ts.labelstats.md), in label-value pairs.
    #[test]
    fn the_inline_budget_falls_with_a_filter_and_the_limit() {
        let options =
            |limit, label: Option<&str>, totals, filter: Option<&str>| LabelStatsOptions {
                limit,
                label: label.map(str::to_string),
                totals,
                filters: filter
                    .map(|f| parse_series_selector(f).unwrap())
                    .into_iter()
                    .collect(),
                ..Default::default()
            };
        assert_eq!(inline_pairs(&options(10, None, false, None)), 8032);
        assert_eq!(inline_pairs(&options(10, Some("host"), false, None)), 7952);
        assert_eq!(inline_pairs(&options(10, None, false, Some("a=b"))), 2008);
        assert_eq!(inline_pairs(&options(10, None, true, None)), 8192);
        assert_eq!(inline_pairs(&options(10, None, true, Some("a=b"))), 2048);
        assert_eq!(inline_pairs(&options(1000, None, false, None)), 481);
        assert_eq!(
            local_stats_work(&options(usize::MAX, None, false, Some("a=b")), usize::MAX),
            usize::MAX
        );
    }
}
