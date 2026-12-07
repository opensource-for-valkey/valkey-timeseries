use crate::commands::command_parser::{CommandArgToken, parse_command_arg_token};
use crate::commands::parse_stats_command_args;
use crate::commands::ts_labelstats_fanout_command::LabelStatsFanoutCommand;
use crate::commands::ts_labelstats_totals_fanout_command::LabelTotalsFanoutCommand;
use crate::common::acl::check_metadata_permissions;
use crate::common::replies::ReplyContext;
use crate::fanout::{FanoutClientCommand, is_clustered};
use crate::series::index::{PostingStat, PostingsStats, read_timeseries_index};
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

    if options.totals {
        let index = read_timeseries_index(ctx);
        let reply_ctx = ReplyContext::new(ctx.ctx);
        if series_only {
            reply_with_label_totals(&reply_ctx, index.count() as u64, None, false);
        } else {
            let totals = index.label_totals_by_selectors(&options.filters, false, &|| false)?;
            let distinct = (totals.label_names.len() as u64, totals.pair_count);
            reply_with_label_totals(&reply_ctx, totals.series_count, Some(distinct), false);
        }
        return Ok(ValkeyValue::NoReply);
    }

    if is_clustered(ctx) && !options.local {
        let operation = LabelStatsFanoutCommand::new(options);
        return operation.exec(ctx);
    }

    let index = read_timeseries_index(ctx);
    // `seriesCountByFocusLabelValue` is reported only when a focus label was asked for: without
    // `LABEL` the index skips it. `LABEL ""` still counts as asking, and focuses on the metric
    // name.
    let stats =
        index.stats_by_selectors(&options.filters, options.label.as_deref(), options.limit)?;
    let reply_ctx = ReplyContext::new(ctx.ctx);

    reply_with_postings_stats(&reply_ctx, &stats);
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
