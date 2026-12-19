use super::ts_mget_fanout_command::MGetFanoutCommand;
use crate::commands::analysis_runner::{
    SeriesReadPlacement, reserve_analysis_slot, run_reserved_read_on_analysis_lane,
    schedule_series_read,
};
use crate::commands::command_parser::{CommandArgToken, check_local_and_hashtag, parse_hash_tags};
use crate::commands::fanout_codec::MGetValue;
use crate::commands::fanout_codec::generated::Label as FanoutLabel;
use crate::commands::utils::reply_with_mget_rows;
use crate::commands::{parse_command_arg_token, parse_label_list, parse_series_selector_list};
use crate::common::Sample;
use crate::common::replies::ReplyContext;
use crate::common::threads::GilSource;
use crate::error_consts;
use crate::fanout::{FanoutClientCommand, is_clustered};
use crate::labels::MetricName;
use crate::series::get_latest_compaction_sample;
use crate::series::index::{
    DEFAULT_SERIES_BATCH_SIZE, SeriesCursor, SeriesSelection, for_each_planned_series, read_planned,
};
use crate::series::request_types::MGetRequest;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString};

acl_categories!(TS_MGET, "ts.mget", "read timeseries");
/// TS.MGET
///   [LATEST]
///   [WITHLABELS | SELECTED_LABELS label...]
///   [HASHTAG hash_tag,... | LOCAL]
///   [FILTER filterExpr...]
#[valkey_module_macros::command({
    name: "ts.mget",
    flags: [ReadOnly],
    summary: "Get the last sample of each time series matching a filter.",
    complexity: "O(N) where N is the number of time series that match the filters.",
    since: "1.0.0",
    arity: -2,
    key_spec: []
})]
pub fn ts_mget_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() < 2 {
        return Err(ValkeyError::WrongArity);
    }

    let options = parse_mget_options(args)?;

    if is_clustered(ctx) && !options.local {
        let operation = MGetFanoutCommand::new(options);
        return operation.exec(ctx);
    }

    mget_local(ctx, options)
}

/// Parses `TS.MGET [LATEST] [WITHLABELS | SELECTED_LABELS label...] [HASHTAG tags | LOCAL]
/// FILTER filterExpr...`, walking the options in order.
///
/// The variadic lists (SELECTED_LABELS, FILTER) end at the next option token, so options may
/// also follow the FILTER list (DIV-0056, matching TS.MRANGE's DIV-0050). This used to take
/// everything after the last FILTER as filter expressions; in this dialect a bare word is a
/// metric-name selector, so `FILTER z=1 WITHLABELS` parsed as `__name__="WITHLABELS"` and
/// replied with an empty array — a silently wrong answer where the reference errors.
pub fn parse_mget_options(args: Vec<ValkeyString>) -> ValkeyResult<MGetRequest> {
    const OPTION_TOKENS: &[CommandArgToken] = &[
        CommandArgToken::SelectedLabels,
        CommandArgToken::Filter,
        CommandArgToken::Latest,
        CommandArgToken::WithLabels,
        CommandArgToken::HashTag,
        CommandArgToken::Local,
    ];

    let mut options = MGetRequest::default();
    let mut filter_seen = false;

    let mut args = args.into_iter().skip(1).peekable(); // Skip the command name

    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice())
            .ok_or(ValkeyError::Str(error_consts::INVALID_ARGUMENT))?;

        match token {
            CommandArgToken::SelectedLabels => {
                options.selected_labels = parse_label_list(&mut args, OPTION_TOKENS)?;
                if options.selected_labels.is_empty() {
                    return Err(ValkeyError::Str(
                        "TSDB: SELECT_LABELS should have at least 1 parameter",
                    ));
                }
            }
            CommandArgToken::WithLabels => {
                options.with_labels = true;
            }
            CommandArgToken::Latest => {
                options.latest = true;
            }
            CommandArgToken::HashTag => {
                // An option token is not a tag value: `HASHTAG FILTER ...` is a missing value.
                if args.peek().is_some_and(|next| {
                    parse_command_arg_token(next.as_slice())
                        .is_some_and(|t| OPTION_TOKENS.contains(&t))
                }) {
                    return Err(ValkeyError::Str(error_consts::MISSING_HASHTAG));
                }
                options.tags = parse_hash_tags(&mut args)?;
            }
            CommandArgToken::Local => {
                options.local = true;
            }
            CommandArgToken::Filter => {
                // The reference rejects a second FILTER too.
                if filter_seen {
                    return Err(ValkeyError::Str("TSDB: FILTER specified more than once"));
                }
                filter_seen = true;
                // An empty list is an arity error, as the reference reports it (and as a bare
                // trailing `FILTER` always was here), not a selector-parse error.
                let list_is_empty = args.peek().is_none_or(|next| {
                    parse_command_arg_token(next.as_slice())
                        .is_some_and(|t| OPTION_TOKENS.contains(&t))
                });
                if list_is_empty {
                    return Err(ValkeyError::WrongArity);
                }
                options.filters = parse_series_selector_list(&mut args, OPTION_TOKENS)?;
            }
            _ => return Err(ValkeyError::Str(error_consts::INVALID_ARGUMENT)),
        }
    }

    if !filter_seen {
        return Err(ValkeyError::WrongArity);
    }

    check_local_and_hashtag(options.local, &options.tags)?;

    if options.filters.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }

    if !options.selected_labels.is_empty() && options.with_labels {
        return Err(ValkeyError::Str(
            error_consts::WITH_LABELS_AND_SELECTED_LABELS_SPECIFIED,
        ));
    }

    Ok(options)
}

/// Work a standalone TS.MGET may do on the main thread, in the units of
/// [`mget_series_work`]. It holds the server for about 0.2 ms at most without labels, and 0.1 ms
/// with WITHLABELS. Handing a read to the lane costs its caller 15-25 us, but with four clients
/// the lane already answers more requests from there on. Measured on an M2 over 65,536 series.
const INLINE_MGET_WORK: usize = 1024;

/// Labels a `WITHLABELS` read is taken to reply per series: the real number is not known
/// until the series are opened.
const WITHLABELS_ASSUMED_LABELS: usize = 10;

/// The cost of one series of the reply: opening it and replying its key and sample weigh
/// two units, and each label one. That overstates labels, which are replied without a copy, so a
/// read that replies many leaves the main thread sooner than its time alone would ask.
fn mget_series_work(options: &MGetRequest) -> usize {
    let labels = if options.with_labels {
        WITHLABELS_ASSUMED_LABELS
    } else {
        options.selected_labels.len()
    };
    2 + labels
}

/// The most series a standalone TS.MGET reads on the main thread. A background read covers
/// as many per lock hold, so neither holds the server for longer than the other may.
fn inline_series_limit(options: &MGetRequest) -> usize {
    INLINE_MGET_WORK / mget_series_work(options)
}

/// Answers TS.MGET from this node's series: on the main thread in one lock hold when the read
/// is small, and otherwise on the analysis lane, where it gives the lock back between batches
/// and so is not a point-in-time view. A read the lane has no room for is answered on the main
/// thread: moving it is only an optimization.
fn mget_local(ctx: &Context, options: MGetRequest) -> ValkeyResult {
    let limit = inline_series_limit(&options);
    let batch_size = NonZeroUsize::new(limit).unwrap_or(NonZeroUsize::MIN);

    let selection = SeriesSelection::Matching(&options.filters);
    let plan = match schedule_series_read(ctx, selection, None, limit)? {
        SeriesReadPlacement::Inline(plan) => plan,
        SeriesReadPlacement::Background(plan) => match reserve_analysis_slot(ctx, "mget") {
            Ok(slot) => {
                return run_reserved_read_on_analysis_lane(
                    ctx,
                    slot,
                    move |src| {
                        let rows = read_mget_rows(src, plan, &options, batch_size)?;
                        Ok((rows, options.selected_labels))
                    },
                    |reply_ctx, (rows, selected_labels)| {
                        let _ = reply_with_rows(reply_ctx, &rows, &selected_labels);
                    },
                );
            }
            Err(_busy) => plan,
        },
    };

    let rows = read_mget_rows(ctx, plan, &options, batch_size)?;
    reply_with_rows(&ReplyContext::new(ctx.ctx), &rows, &options.selected_labels)
}

/// One series of a TS.MGET reply, as read under the module lock.
pub struct MGetRow {
    key: Vec<u8>,
    /// Every label of the series, or none when the reply shows none. Shared with the series,
    /// not copied: a label set is immutable, so this outlives the lock, and the series.
    labels: MetricName,
    sample: Option<Sample>,
}

impl MGetRow {
    /// Appends the labels the reply shows, as `(name, value)`. `selected_labels` entries are
    /// positionally aligned with the request: a label missing from the series keeps its
    /// requested name with an empty value, so the reply can render [name, nil] like the
    /// reference.
    fn push_labels<'a>(&'a self, selected_labels: &'a [String], out: &mut Vec<(&'a str, &'a str)>) {
        if selected_labels.is_empty() {
            out.extend(self.labels.iter().map(|label| (label.name, label.value)));
        } else {
            out.extend(selected_labels.iter().map(|name| {
                let value = self.labels.get_value(name).unwrap_or_default();
                (name.as_str(), value)
            }));
        }
    }
}

/// Reads what TS.MGET replies, over `plan` when the caller planned already. A `src` that can
/// release the lock gives it back every `batch_size` series, and the read stops there once its
/// requester has given up; a caller on the main thread reads in one lock hold.
fn read_mget_rows<S: GilSource + ?Sized>(
    src: &S,
    plan: Option<SeriesCursor>,
    options: &MGetRequest,
    batch_size: NonZeroUsize,
) -> ValkeyResult<Vec<MGetRow>> {
    let replan = || SeriesCursor::plan(src.db(), SeriesSelection::Matching(&options.filters), None);
    let shows_labels = options.with_labels || !options.selected_labels.is_empty();

    read_planned(plan, replan, |cursor| {
        let mut rows = Vec::with_capacity(cursor.remaining());
        for_each_planned_series(src, cursor, batch_size, |ctx, series, key| {
            let sample = if options.latest {
                get_latest_compaction_sample(ctx, &series).or(series.last_sample)
            } else {
                series.last_sample
            };
            rows.push(MGetRow {
                key: key.as_slice().to_vec(),
                labels: if shows_labels {
                    series.labels.clone()
                } else {
                    MetricName::default()
                },
                sample,
            });
            Ok(ControlFlow::Continue(()))
        })?;
        Ok(rows)
    })
}

fn reply_with_rows(
    ctx: &ReplyContext<'_>,
    rows: &[MGetRow],
    selected_labels: &[String],
) -> ValkeyResult {
    reply_with_mget_rows(ctx, rows, |row, labels| {
        row.push_labels(selected_labels, labels);
        let sample = row.sample.map(|s| (s.timestamp, s.value));
        (row.key.as_slice(), sample)
    })
}

/// A shard's share of a clustered TS.MGET. The labels are copied for the wire here, after the
/// last lock hold.
pub fn read_mget_values<S: GilSource + ?Sized>(
    src: &S,
    options: &MGetRequest,
) -> ValkeyResult<Vec<MGetValue>> {
    let rows = read_mget_rows(src, None, options, DEFAULT_SERIES_BATCH_SIZE)?;
    let mut labels = Vec::new();
    let mut values = Vec::with_capacity(rows.len());
    for row in &rows {
        labels.clear();
        row.push_labels(&options.selected_labels, &mut labels);
        values.push(MGetValue {
            key: row.key.clone(),
            labels: labels
                .iter()
                .map(|(name, value)| FanoutLabel {
                    name: name.to_string(),
                    value: value.to_string(),
                })
                .collect(),
            sample: row.sample.map(Into::into),
        });
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::inline_series_limit;
    use crate::series::request_types::MGetRequest;

    fn limit(with_labels: bool, selected_labels: usize) -> usize {
        inline_series_limit(&MGetRequest {
            with_labels,
            selected_labels: vec!["label".to_string(); selected_labels],
            ..Default::default()
        })
    }

    #[test]
    fn the_inline_limit_falls_with_the_labels_replied() {
        assert_eq!(limit(false, 0), 512);
        assert_eq!(limit(false, 2), 256);
        assert_eq!(limit(false, 6), 128);
        assert_eq!(limit(true, 0), 85);
    }

    /// More labels than the whole budget: any match leaves the main thread.
    #[test]
    fn a_huge_label_list_leaves_no_inline_series() {
        assert_eq!(limit(false, 2000), 0);
    }
}
