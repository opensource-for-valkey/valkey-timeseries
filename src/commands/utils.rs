use crate::commands::fanout_codec::MGetValue;
use crate::common::Timestamp;
use crate::common::constants::{REDUCER_KEY, SOURCE_KEY};
use crate::common::replies::{
    ReplyContext, reply_label, reply_with_array, reply_with_bulk_string, reply_with_labels,
    reply_with_labels_map, reply_with_map, reply_with_multi_samples, reply_with_sample_ex,
    reply_with_samples, reply_with_slice,
};
use crate::fanout::{FanoutTarget, client_allows_replica_fanout, compute_query_fanout_mode};
use crate::series::chunks::ChunkOps;
use crate::series::request_types::{MRangeOptions, MRangeSeriesResult, SeriesResultData};
use valkey_module::{Context, ValkeyResult, ValkeyValue, raw};

/// Reply-shape details for TS.MRANGE / TS.MREVRANGE that live in the request
/// options rather than in the per-series results: the per-series aggregator
/// names and the GROUPBY label/REDUCE name. RESP3 replies report these in
/// dedicated metadata maps. Capture the shape BEFORE the options are consumed
/// (or mutated by the fanout push-down machinery).
pub(super) struct MRangeReplyShape {
    aggregators: Vec<&'static str>,
    grouping: Option<GroupingReplyShape>,
}

struct GroupingReplyShape {
    reducer: &'static str,
}

impl MRangeReplyShape {
    pub(super) fn from_options(options: &MRangeOptions) -> Self {
        let aggregators = options
            .range
            .aggregation
            .as_ref()
            .map(|agg| {
                agg.aggregations
                    .iter()
                    .map(|config| config.aggregation_name())
                    .collect()
            })
            .unwrap_or_default();
        let grouping = options.grouping.as_ref().map(|g| GroupingReplyShape {
            reducer: g.aggregation.aggregation_name(),
        });
        Self {
            aggregators,
            grouping,
        }
    }
}

/// `labels` are those of `series`, as the caller laid them out.
fn reply_with_mrange_series_result(
    ctx: &Context,
    series: &MRangeSeriesResult,
    labels: &[(&str, &str)],
) {
    reply_with_array(ctx, 3);

    // Raw bytes, not a `&str`: key names are binary-safe, so the client must get back exactly
    // the name it used.
    reply_with_slice(ctx, &series.key);

    reply_with_labels(ctx, labels);

    reply_with_mrange_series_samples(ctx, series);
}

fn reply_with_mrange_series_samples(ctx: &Context, series: &MRangeSeriesResult) {
    match &series.data {
        SeriesResultData::Chunk(chunk) => reply_with_samples(ctx, chunk.iter()),
        SeriesResultData::Rows(rows) => reply_with_multi_samples(ctx, rows.iter()),
    }
}

/// A synthetic label injected into grouped WITHLABELS replies (RESP2 surface);
/// RESP3 reports the same information in the reducers/sources metadata maps
/// and keeps only the group label in the label map.
fn is_synthetic_group_label(name: &str) -> bool {
    name == REDUCER_KEY || name == SOURCE_KEY
}

/// Runs on the main thread or, for a deferred or fan-out reply, on a lane through a thread-safe
/// context: the protocol is the one `ctx` carries.
pub(super) fn reply_with_mrange_series_results(
    ctx: &ReplyContext<'_>,
    series_results: &[MRangeSeriesResult],
    shape: &MRangeReplyShape,
) -> ValkeyResult {
    // One list for the whole reply: the labels are borrowed, so a series allocates nothing.
    let mut labels = Vec::new();
    if !ctx.is_resp3() {
        reply_with_array(ctx, series_results.len());
        for series in series_results {
            labels.clear();
            series.labels.push_pairs(&mut labels);
            reply_with_mrange_series_result(ctx, series, &labels);
        }
        return Ok(ValkeyValue::NoReply);
    }

    // RESP3: a map keyed by series key (or group key). Non-grouped entries are
    // [labels-map, {aggregators: [...]}, samples]; grouped entries are
    // [labels-map, {reducers: [...]}, {sources: [...]}, samples].
    reply_with_map(ctx, series_results.len());
    for series in series_results {
        reply_with_slice(ctx, &series.key);
        labels.clear();
        series.labels.push_pairs(&mut labels);
        if let Some(grouping) = &shape.grouping {
            reply_with_array(ctx, 4);
            labels.retain(|(name, _)| !is_synthetic_group_label(name));
            reply_with_labels_map(ctx, &labels);

            reply_with_map(ctx, 1);
            reply_with_bulk_string(ctx, "reducers");
            reply_with_array(ctx, 1);
            reply_with_bulk_string(ctx, grouping.reducer);

            reply_with_map(ctx, 1);
            reply_with_bulk_string(ctx, "sources");
            reply_with_array(ctx, series.sources.len());
            for source in &series.sources {
                reply_with_slice(ctx, source);
            }
        } else {
            reply_with_array(ctx, 3);
            reply_with_labels_map(ctx, &labels);

            reply_with_map(ctx, 1);
            reply_with_bulk_string(ctx, "aggregators");
            reply_with_array(ctx, shape.aggregators.len());
            for name in &shape.aggregators {
                reply_with_bulk_string(ctx, name);
            }
        }
        reply_with_mrange_series_samples(ctx, series);
    }
    Ok(ValkeyValue::NoReply)
}

/// What a `TS.MGET` reply shows of one series besides its labels: its key, and its last sample
/// as `(timestamp, value)`.
pub(super) type MGetFields<'a> = (&'a [u8], Option<(Timestamp, f64)>);

/// Writes a `TS.MGET` reply of one entry per row. `read` gives a row's fields and appends its
/// labels, as `(name, value)`, to the list it is passed, which arrives empty. The labels are
/// borrowed: a reply with many of them copies none.
///
/// The protocol comes from `ctx` rather than the server, so this is safe from a reply written
/// off the main thread.
pub(super) fn reply_with_mget_rows<'a, T>(
    ctx: &ReplyContext<'_>,
    rows: &'a [T],
    read: impl Fn(&'a T, &mut Vec<(&'a str, &'a str)>) -> MGetFields<'a>,
) -> ValkeyResult {
    let raw_ctx = ctx.raw();
    // RESP3: a map keyed by series key, each value [labels-map, sample].
    // RESP2: an array of [key, labels, sample].
    if ctx.is_resp3() {
        reply_with_map(raw_ctx, rows.len());
    } else {
        reply_with_array(raw_ctx, rows.len());
    }
    let mut labels = Vec::new();
    for row in rows {
        labels.clear();
        let (key, sample) = read(row, &mut labels);
        if ctx.is_resp3() {
            reply_with_slice(raw_ctx, key);
            reply_with_array(raw_ctx, 2);
            reply_with_label_pairs_map(raw_ctx, &labels);
        } else {
            reply_with_array(raw_ctx, 3);
            reply_with_slice(raw_ctx, key);
            reply_with_label_pairs(raw_ctx, &labels);
        }
        match sample {
            Some((timestamp, value)) => reply_with_sample_ex(raw_ctx, timestamp, value),
            None => {
                reply_with_array(raw_ctx, 0);
            }
        }
    }
    Ok(ValkeyValue::NoReply)
}

/// Writes the `TS.MGET` reply a fan-out gathered.
pub(super) fn reply_with_mget_values(ctx: &ReplyContext<'_>, values: &[MGetValue]) -> ValkeyResult {
    reply_with_mget_rows(ctx, values, |value, labels| {
        labels.extend(
            value
                .labels
                .iter()
                .map(|label| (label.name.as_str(), label.value.as_str())),
        );
        let sample = value
            .sample
            .as_ref()
            .map(|s| (s.timestamp, s.value.unwrap_or_default()));
        (value.key.as_slice(), sample)
    })
}

/// A present name with an empty value means "label not on this series" (SELECTED_LABELS), and
/// is replied as `[name, nil]`.
fn reply_with_label_pairs(ctx: *mut raw::RedisModuleCtx, labels: &[(&str, &str)]) {
    reply_with_array(ctx, labels.len());
    for (name, value) in labels {
        if name.is_empty() {
            raw::reply_with_null(ctx);
        } else {
            reply_label(ctx, name, value);
        }
    }
}

fn reply_with_label_pairs_map(ctx: *mut raw::RedisModuleCtx, labels: &[(&str, &str)]) {
    // Nameless entries carry no renderable information in map form.
    let named = labels.iter().filter(|(name, _)| !name.is_empty());
    reply_with_map(ctx, named.clone().count());
    for (name, value) in named {
        reply_with_bulk_string(ctx, name);
        if value.is_empty() {
            raw::reply_with_null(ctx);
        } else {
            reply_with_bulk_string(ctx, value);
        }
    }
}

pub(super) fn get_multi_command_targets(context: &Context, tags: &[String]) -> FanoutTarget {
    if tags.is_empty() {
        return compute_query_fanout_mode(context);
    }
    if client_allows_replica_fanout(context) {
        FanoutTarget::HashTags(tags.to_vec())
    } else {
        FanoutTarget::HashTagsPrimary(tags.to_vec())
    }
}
