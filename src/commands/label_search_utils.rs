use crate::commands::analysis_runner::{can_read_on_analysis_lane, run_read_on_analysis_lane};
use crate::commands::command_parser::{
    check_local_and_hashtag, parse_filter_by_range_options, parse_hash_tags, validate_selector_list,
};
use crate::commands::fanout_codec::LabelSearchType;
use crate::commands::ts_label_search_fanout_command::LabelSearchFanoutCommand;
use crate::commands::utils::get_multi_command_targets;
use crate::common::constants::METRIC_NAME_LABEL;
use crate::common::context::get_current_db;
use crate::common::replies::{
    reply_with_array, reply_with_bool, reply_with_bulk_string, reply_with_integer, reply_with_map,
};
use crate::common::threads::GilSource;
use crate::common::{SortDir, search_expr};
use crate::error_consts;
use crate::fanout::{FanoutClientCommand, FanoutTarget, is_clustered};
use crate::parser::series_selector::parse_series_selector;

use crate::commands::label_search_cursor::{CURSOR_OTHER_NODE, cursor_argument, decode_cursor};
use crate::common::search_expr::Expr;
use crate::common::strings::filter::{SearchAlgorithm, build_search_filter};
use crate::fanout::CURRENT_NODE_ID;
use crate::labels::filters::SeriesSelector;
use crate::series::index::ResumePoint;
use crate::series::index::{
    DefaultLabelQuerier, LabelQuerier, LabelQueryResult, SEARCH_RESULT_DEFAULT_LIMIT,
    SEARCH_RESULT_LIMIT_MAX, SearchHints, SearchResultOrdering, SelectHints, SeriesCursor, SortBy,
    check_label_query_permissions, label_search_exceeds_inline_budget, label_search_selection,
    normalize_limit, plan_if_cheap, read_db_index,
};
use crate::series::request_types::MatchFilterOptions;
use valkey_module::{Context, NextArg, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

#[derive(Debug, Clone)]
pub(crate) struct LabelNameSearchArgs {
    pub(crate) search_type: LabelSearchType,
    pub(crate) label: Option<String>,
    /// The search expression (`SEARCH`), or empty for none: `SEARCH ""` is no search, as an
    /// empty `search` is in Prometheus.
    pub(crate) search: String,
    /// `THRESHOLD` as a whole percentage in `[0, 100]`, as Prometheus takes it. The term
    /// filters normalize it to `[0.0, 1.0]`, the scale of the scores they return.
    pub(crate) threshold: u8,
    pub(crate) algorithm: SearchAlgorithm,
    pub(crate) ignore_case: bool,
    pub(crate) include_metadata: bool,
    pub(crate) sort_order: SearchResultOrdering,
    pub(crate) series_filter: MatchFilterOptions,
    /// Optional hash tags that scope only the cluster fan-out.
    pub(crate) tags: Vec<String>,
    /// `LOCAL`: answer from this node alone, skipping the cluster fan-out.
    pub(crate) local: bool,
    /// The `FILTER` selectors as the client wrote them, one per entry of
    /// `series_filter.matchers`, for a cursor to carry. Empty on a fan-out shard, which
    /// issues no cursor.
    pub(crate) filter_texts: Vec<String>,
    /// Set on a cursor page: the last result of the page before.
    pub(crate) resume_after: Option<ResumePoint>,
    /// The cluster node a `LOCAL` search reads, which alone may continue its cursor. `None`
    /// without `LOCAL`, and on a standalone server.
    pub(crate) local_node: Option<String>,
}

impl Default for LabelNameSearchArgs {
    fn default() -> Self {
        Self {
            search_type: LabelSearchType::Name,
            label: None,
            search: String::new(),
            threshold: 0,
            algorithm: SearchAlgorithm::Subsequence,
            ignore_case: false,
            include_metadata: false,
            sort_order: SearchResultOrdering::ValueAsc,
            series_filter: Default::default(),
            tags: Vec::new(),
            local: false,
            filter_texts: Vec::new(),
            resume_after: None,
            local_node: None,
        }
    }
}

impl LabelNameSearchArgs {
    pub fn build_search_hints(&self) -> ValkeyResult<SearchHints<'static>> {
        self.validate()?;

        let limit = self.get_limit();

        let filter = if self.search.is_empty() {
            None
        } else {
            let expr = parse_search(&self.search)?;
            Some(
                build_search_filter(&expr, self.threshold, self.algorithm, !self.ignore_case)
                    .map_err(search_expr_error)?,
            )
        };

        let hints = SearchHints {
            filter,
            limit,
            order_by: self.sort_order,
            include_meta: self.include_metadata,
            resume_after: self.resume_after.clone(),
        };
        // Checked here, not only when a cursor is decoded, so a fan-out request is bounded too.
        hints.check_resume_point().map_err(ValkeyError::Str)?;
        Ok(hints)
    }

    /// The result limit, normalized: unset or `0` (as a shard request may carry) is the
    /// default.
    pub fn get_limit(&self) -> usize {
        normalize_limit(self.series_filter.limit.unwrap_or(0))
    }

    pub fn validate(&self) -> ValkeyResult<()> {
        // Checked here, not only while parsing, so a fan-out request is bounded too.
        if self.threshold > MAX_THRESHOLD {
            return Err(ValkeyError::Str(THRESHOLD_RANGE));
        }
        Ok(())
    }

    /// Whether the request has a `SEARCH` expression.
    pub(crate) fn has_search(&self) -> bool {
        !self.search.is_empty()
    }

    /// How many terms each candidate may be scored against: the terms of the `SEARCH`
    /// expression.
    fn search_term_count(&self) -> usize {
        if self.search.is_empty() {
            0
        } else {
            search_expr::parse(&self.search).map_or(1, |expr| expr.term_count())
        }
    }
}

/// The largest `THRESHOLD`: it is a whole percentage.
pub(crate) const MAX_THRESHOLD: u8 = 100;

pub(crate) const THRESHOLD_RANGE: &str = "TSDB: THRESHOLD must be a whole number in [0..100]";

fn search_expr_error(err: search_expr::SearchExprError) -> ValkeyError {
    ValkeyError::String(format!("TSDB: {err}"))
}

/// `THRESHOLD`'s value: a whole percentage.
pub(super) fn parse_threshold(value: &str) -> ValkeyResult<u8> {
    value
        .parse::<u8>()
        .ok()
        .filter(|&threshold| threshold <= MAX_THRESHOLD)
        .ok_or(ValkeyError::Str(THRESHOLD_RANGE))
}

/// `ALGORITHM`'s value. `NoOp` is the default for a request without a search, not a
/// client choice: it is refused like any unknown name.
pub(super) fn parse_search_algorithm(value: &str) -> ValkeyResult<SearchAlgorithm> {
    let algorithm = SearchAlgorithm::try_from(value).map_err(ValkeyError::String)?;
    if algorithm == SearchAlgorithm::NoOp {
        return Err(ValkeyError::String(format!(
            "Unknown search algorithm: {value}"
        )));
    }
    Ok(algorithm)
}

/// `LIMIT`'s value: in `1..=SEARCH_RESULT_LIMIT_MAX`.
pub(super) fn check_search_limit(limit: u64) -> ValkeyResult<usize> {
    usize::try_from(limit)
        .ok()
        .filter(|limit| (1..=SEARCH_RESULT_LIMIT_MAX).contains(limit))
        .ok_or(ValkeyError::Str(error_consts::INVALID_LIMIT_VALUE))
}

/// One `FILTER` selector. A selector that does not parse reports the parser's error, as on
/// the other commands that take a `FILTER`; `MISSING_FILTER` is kept for a filter with no
/// positive matcher.
pub(super) fn parse_filter_selector(text: &str) -> ValkeyResult<SeriesSelector> {
    Ok(parse_series_selector(text)?)
}

/// Sets the `SEARCH` expression of `parsed`. An empty expression is no search, as in
/// Prometheus: the request searches as if `SEARCH` were absent.
pub(super) fn set_search(parsed: &mut LabelNameSearchArgs, value: String) -> ValkeyResult<()> {
    if value.is_empty() {
        return Ok(());
    }
    // Refused here rather than on each shard, before a cluster search fans out.
    parse_search(&value)?;
    parsed.search = value;
    Ok(())
}

/// Parses a `SEARCH` expression and checks that it compiles.
fn parse_search(input: &str) -> ValkeyResult<Expr> {
    let expr = search_expr::parse(input).map_err(search_expr_error)?;
    search_expr::validate(&expr).map_err(search_expr_error)?;
    Ok(expr)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LabelNameSearchToken {
    Search,
    Threshold,
    Algorithm,
    IgnoreCase,
    IncludeMetadata,
    SortBy,
    Limit,
    Filter,
    FilterByRange,
    HashTag,
    Local,
}

fn parse_label_name_search_token(value: &[u8]) -> Option<LabelNameSearchToken> {
    hashify::map_ignore_case!(
        value,
        LabelNameSearchToken,
        "search" => LabelNameSearchToken::Search,
        "threshold" => LabelNameSearchToken::Threshold,
        "algorithm" => LabelNameSearchToken::Algorithm,
        "ignore_case" => LabelNameSearchToken::IgnoreCase,
        "include_metadata" => LabelNameSearchToken::IncludeMetadata,
        "sortby" => LabelNameSearchToken::SortBy,
        "limit" => LabelNameSearchToken::Limit,
        "filter" => LabelNameSearchToken::Filter,
        "filter_by_range" => LabelNameSearchToken::FilterByRange,
        "hashtag" => LabelNameSearchToken::HashTag,
        "local" => LabelNameSearchToken::Local,
    )
    .copied()
}

fn resolve_label_search_ordering(
    sort_by: Option<SortBy>,
    sort_dir: SortDir,
) -> ValkeyResult<SearchResultOrdering> {
    match sort_by {
        None => Ok(match sort_dir {
            SortDir::Asc => SearchResultOrdering::ValueAsc,
            SortDir::Desc => SearchResultOrdering::ValueDesc,
        }),
        Some(SortBy::Value) => Ok(match sort_dir {
            SortDir::Asc => SearchResultOrdering::ValueAsc,
            SortDir::Desc => SearchResultOrdering::ValueDesc,
        }),
        Some(SortBy::Score) => match sort_dir {
            SortDir::Desc => Ok(SearchResultOrdering::ScoreDesc),
            SortDir::Asc => Err(ValkeyError::Str("TSDB: SORTBY score ASC is not supported")),
        },
        Some(SortBy::Cardinality) => Ok(match sort_dir {
            SortDir::Asc => SearchResultOrdering::CardinalityAsc,
            SortDir::Desc => SearchResultOrdering::CardinalityDesc,
        }),
    }
}

pub(super) fn is_search_token(value: &[u8]) -> bool {
    parse_label_name_search_token(value).is_some()
}

pub(super) fn parse_label_name_search_args(
    args: Vec<ValkeyString>,
    search_type: LabelSearchType,
) -> ValkeyResult<LabelNameSearchArgs> {
    let mut args = args.into_iter().skip(1).peekable();
    let mut parsed = LabelNameSearchArgs::default();
    let mut sorting_specified = false;
    let mut algo_specified = false;
    let mut search_given = false;

    if search_type == LabelSearchType::Value {
        // For label value search, we require the label name to be specified as the first argument
        if args.peek().is_none() {
            return Err(ValkeyError::Str(
                "TSDB: Label name is required for label value search",
            ));
        }
        parsed.label = Some(args.next_string()?);
    }

    parsed.search_type = search_type;

    while let Some(arg) = args.next() {
        let Some(token) = parse_label_name_search_token(arg.as_slice()) else {
            return Err(ValkeyError::String(format!(
                "TSDB: unrecognized argument '{}'",
                arg.to_string_lossy()
            )));
        };
        match token {
            LabelNameSearchToken::Search => {
                if search_given {
                    return Err(ValkeyError::Str("TSDB: SEARCH may be given only once"));
                }
                search_given = true;
                // SEARCH takes one argument, the expression, even when it spells a keyword:
                // `SEARCH algorithm` searches for "algorithm".
                let value = args
                    .next_arg()
                    .map_err(|_| ValkeyError::Str("TSDB: missing SEARCH value"))?
                    .to_string_lossy();
                set_search(&mut parsed, value)?;
            }
            LabelNameSearchToken::Threshold => {
                parsed.threshold = parse_threshold(args.next_str()?)?;
            }
            LabelNameSearchToken::Algorithm => {
                parsed.algorithm = parse_search_algorithm(args.next_str()?)?;
                algo_specified = true;
            }
            LabelNameSearchToken::IgnoreCase => {
                parsed.ignore_case = true;
            }
            LabelNameSearchToken::SortBy => {
                let value = args.next_str()?;
                let sort_by = SortBy::try_from(value).map_err(|_| {
                    ValkeyError::Str("TSDB: SORTBY must be value, score, or cardinality")
                })?;
                if let Some(dir) = args.peek()
                    && let Some(sort_dir) = SortDir::try_from(dir.as_slice()).ok()
                {
                    args.next();
                    parsed.sort_order = resolve_label_search_ordering(Some(sort_by), sort_dir)?;
                } else {
                    let order = if sort_by == SortBy::Score {
                        SearchResultOrdering::ScoreDesc
                    } else {
                        resolve_label_search_ordering(Some(sort_by), SortDir::Asc)?
                    };
                    parsed.sort_order = order;
                }
                sorting_specified = true;
            }
            LabelNameSearchToken::IncludeMetadata => {
                parsed.include_metadata = true;
            }
            LabelNameSearchToken::Limit => {
                let limit = args
                    .next_u64()
                    .map_err(|_| ValkeyError::Str(error_consts::INVALID_LIMIT_VALUE))?;
                parsed.series_filter.limit = Some(check_search_limit(limit)?);
            }
            LabelNameSearchToken::Filter => {
                let filter_count = parsed.series_filter.matchers.len();
                while let Some(next) = args.peek() {
                    if is_search_token(next.as_slice()) {
                        break;
                    }
                    let arg = args.next_str()?;
                    parsed
                        .series_filter
                        .matchers
                        .push(parse_filter_selector(arg)?);
                    parsed.filter_texts.push(arg.to_owned());
                }
                if filter_count == parsed.series_filter.matchers.len() {
                    return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
                }
                validate_selector_list(&parsed.series_filter.matchers)?;
            }
            LabelNameSearchToken::FilterByRange => {
                let filter = parse_filter_by_range_options(&mut args)?;
                parsed.series_filter.date_range = Some(filter);
            }
            LabelNameSearchToken::HashTag => {
                parsed.tags = parse_hash_tags(&mut args)?;
            }
            LabelNameSearchToken::Local => {
                parsed.local = true;
            }
        }
    }

    finish_label_search_args(&mut parsed, sorting_specified, algo_specified)?;
    Ok(parsed)
}

/// The rules a request is held to once each option is read, whether it came as arguments or
/// as a cursor ([`decode_cursor`](super::label_search_cursor::decode_cursor)): checks that span
/// options, and the defaults of options left out.
pub(super) fn finish_label_search_args(
    parsed: &mut LabelNameSearchArgs,
    sorting_specified: bool,
    algo_specified: bool,
) -> ValkeyResult<()> {
    check_local_and_hashtag(parsed.local, &parsed.tags)?;

    if !sorting_specified {
        // Without SORTBY, results are ordered by value, with or without a search, as in the
        // Prometheus search API. Ranking by relevance takes an explicit `SORTBY score`.
        parsed.sort_order = SearchResultOrdering::ValueAsc;
    }

    if !algo_specified {
        if parsed.has_search() {
            // A search without ALGORITHM matches by subsequence, as Prometheus's does.
            parsed.algorithm = SearchAlgorithm::Subsequence;
        } else {
            // Without a search the algorithm is unused, so it defaults to NoOp.
            parsed.algorithm = SearchAlgorithm::NoOp;
        }
    }

    // if we have a date range, we require a matcher to prevent expensive unbounded queries
    if parsed.series_filter.date_range.is_some() && parsed.series_filter.matchers.is_empty() {
        return Err(ValkeyError::Str(
            "TSDB: at least one FILTER is required when filtering by date range",
        ));
    }

    // when LIMIT is omitted, they should return the full result set. Keep the
    // bounded default only for metric-name discovery.
    if parsed.series_filter.limit.is_none()
        && matches!(parsed.search_type, LabelSearchType::MetricName)
    {
        parsed.series_filter.limit = Some(SEARCH_RESULT_DEFAULT_LIMIT);
    }

    Ok(())
}

pub(crate) fn label_search_targets(context: &Context, tags: &[String]) -> FanoutTarget {
    get_multi_command_targets(context, tags)
}

/// Run a label search against this node's index.
///
/// `src` supplies the module lock, which the search takes as it needs it: the [`Context`]
/// on the main thread, or the request's `FanoutContext` on a fan-out share, which gives the
/// lock back between batches of matched series. Must not be called while holding the lock
/// through a source that releases it.
pub(crate) fn process_label_search_request<S: GilSource + ?Sized>(
    src: &S,
    parsed: &LabelNameSearchArgs,
) -> ValkeyResult<LabelQueryResult> {
    let raw_hints = parsed.build_search_hints()?;
    process_label_search_with_hints(src, parsed, &raw_hints, None)
}

/// `plan`, when given, is `parsed.series_filter` planned already ([`plan_series_filter`]).
fn process_label_search_with_hints<S: GilSource + ?Sized>(
    src: &S,
    parsed: &LabelNameSearchArgs,
    raw_hints: &SearchHints,
    plan: Option<SeriesCursor>,
) -> ValkeyResult<LabelQueryResult> {
    let querier = DefaultLabelQuerier;
    let select_hints =
        if parsed.series_filter.matchers.is_empty() && parsed.series_filter.date_range.is_none() {
            None
        } else {
            Some(
                SelectHints::new(
                    parsed.series_filter.matchers.clone(),
                    parsed.series_filter.date_range,
                )
                .with_plan(plan),
            )
        };
    match parsed.search_type {
        LabelSearchType::Unspecified => Err(ValkeyError::Str(
            "TSDB: LabelSearchType::Unspecified on the wire — protocol error",
        )),
        LabelSearchType::Name => Ok(querier.get_label_names(src, select_hints, Some(raw_hints))?),
        LabelSearchType::Value => {
            let label = parsed.label.as_ref().ok_or({
                ValkeyError::Str("TSDB: label name must be provided for label value search")
            })?;
            Ok(querier.get_label_values(src, label.as_str(), select_hints, Some(raw_hints))?)
        }
        LabelSearchType::MetricName => {
            Ok(querier.get_metric_names(src, select_hints, Some(raw_hints))?)
        }
    }
}

/// Replies with a page: `results`, `has_more`, and, when the search can go on from this page,
/// `next_cursor` ([`LabelNameSearchArgs::next_cursor`]).
pub(super) fn reply_with_label_search_result(
    ctx: &Context,
    query_result: LabelQueryResult,
    include_meta: bool,
    next_cursor: Option<String>,
) -> ValkeyResult {
    reply_with_map(ctx, if next_cursor.is_some() { 3 } else { 2 });
    reply_with_bulk_string(ctx, "results");
    reply_with_array(ctx, query_result.results.len());
    if include_meta {
        for result in query_result.results.iter() {
            reply_with_array(ctx, 3);
            reply_with_bulk_string(ctx, &result.value);
            reply_with_bulk_string(ctx, &result.score.to_string());
            reply_with_integer(ctx, result.cardinality as i64);
        }
    } else {
        for result in query_result.results.iter() {
            reply_with_bulk_string(ctx, &result.value);
        }
    }
    reply_with_bulk_string(ctx, "has_more");
    reply_with_bool(ctx, query_result.has_more);
    if let Some(cursor) = next_cursor {
        reply_with_bulk_string(ctx, "next_cursor");
        reply_with_bulk_string(ctx, &cursor);
    }

    Ok(ValkeyValue::NoReply)
}

pub(super) fn run_label_search(
    ctx: &Context,
    args: Vec<ValkeyString>,
    cmd_type: LabelSearchType,
) -> ValkeyResult {
    // `CURSOR c` stands for every option of the search it continues, so it comes alone.
    let (mut parsed, from_cursor) = match cursor_argument(&args, cmd_type)? {
        Some(cursor) => (decode_cursor(cursor, cmd_type)?, true),
        None => (parse_label_name_search_args(args, cmd_type)?, false),
    };
    // A LOCAL search reads this node's series alone, so only this node may continue it.
    let clustered = is_clustered(ctx);
    let here = (parsed.local && clustered).then(|| CURRENT_NODE_ID.as_str().to_owned());
    if from_cursor && parsed.local_node != here {
        return Err(ValkeyError::Str(CURSOR_OTHER_NODE));
    }
    parsed.local_node = here;

    if clustered && !parsed.local {
        let operation = LabelSearchFanoutCommand::new(parsed)?;
        return operation.exec(ctx);
    }

    // Checked before anything is queued: a caller who may not query labels must not take a
    // place on the analysis lane only to be refused there, nor see a full lane's error in
    // place of the permission error. The worker checks again under its own identity.
    check_label_query_permissions(ctx)?;

    let hints = parsed.build_search_hints()?;
    let plan = plan_series_filter(ctx, &parsed)?;
    if should_run_in_background(ctx, &parsed, &hints, plan.as_ref())
        && can_read_on_analysis_lane(ctx)
    {
        let include_metadata = parsed.include_metadata;
        return run_read_on_analysis_lane(
            ctx,
            "label search",
            move |src| {
                let result = process_label_search_with_hints(src, &parsed, &hints, plan)?;
                let cursor = parsed.next_cursor(&result);
                Ok((result, cursor))
            },
            move |reply_ctx, (result, cursor)| {
                let _ = reply_with_label_search_result(reply_ctx, result, include_metadata, cursor);
            },
        );
    }

    let query_result = process_label_search_with_hints(ctx, &parsed, &hints, plan)?;
    let cursor = parsed.next_cursor(&query_result);
    reply_with_label_search_result(ctx, query_result, parsed.include_metadata, cursor)
}

/// Starting budgets, not a latency guarantee: strings, bitmaps and selector complexity
/// vary. See `docs/plans/label-search-precheck-benchmark.md` for the measurements.
///
/// A name scan or plain value scan costs about 10–20 ns an entry, so this budget holds the
/// main thread for roughly 75–150 µs at most. Below it, handing the search to the analysis
/// lane (about 20 µs) would cost the caller more than the scan itself.
const INLINE_LABEL_SEARCH_ENTRIES: usize = 8192;
/// The budget for a value scan with `SEARCH`, which scores every entry it reads.
const INLINE_LABEL_SEARCH_WITH_SEARCH_ENTRIES: usize = 256;
/// The least a value scan with `SEARCH` may read inline, however many terms its expression
/// has: evaluation stops at the first rejection or perfect match, so cost grows with the term
/// count far less than linearly.
const INLINE_LABEL_SEARCH_WITH_SEARCH_MIN_ENTRIES: usize =
    INLINE_LABEL_SEARCH_WITH_SEARCH_ENTRIES / 4;

/// How many label-index entries a search may read on the main thread.
///
/// Only a value scan pays more per entry for `SEARCH`: it scores every `name=value` entry.
/// A name scan scores each distinct name once and only sums cardinalities per entry, so its
/// per-entry cost does not depend on `SEARCH`.
fn inline_entries_budget(is_name_scan: bool, search_terms: usize) -> usize {
    if is_name_scan || search_terms == 0 {
        return INLINE_LABEL_SEARCH_ENTRIES;
    }
    (INLINE_LABEL_SEARCH_WITH_SEARCH_ENTRIES / search_terms)
        .max(INLINE_LABEL_SEARCH_WITH_SEARCH_MIN_ENTRIES)
}

/// A scoped search's series filter, planned on the main thread when that is cheap
/// ([`plan_if_cheap`]): the plan both sizes the search by its exact match count and is the
/// read's own plan, so it is made once whichever thread reads it. `None` for an unscoped
/// search, which reads the label index rather than series.
fn plan_series_filter(
    ctx: &Context,
    parsed: &LabelNameSearchArgs,
) -> ValkeyResult<Option<SeriesCursor>> {
    plan_match_filter(get_current_db(ctx), &parsed.series_filter)
}

/// [`plan_series_filter`] in database `db`. Plans the selection the read itself would
/// ([`label_search_selection`]), so a date range without selectors covers every series.
fn plan_match_filter(db: i32, filter: &MatchFilterOptions) -> ValkeyResult<Option<SeriesCursor>> {
    if filter.matchers.is_empty() && filter.date_range.is_none() {
        return Ok(None);
    }
    plan_if_cheap(
        db,
        label_search_selection(&filter.matchers),
        filter.date_range,
    )
}

fn should_run_in_background(
    ctx: &Context,
    parsed: &LabelNameSearchArgs,
    hints: &SearchHints,
    plan: Option<&SeriesCursor>,
) -> bool {
    let label_name = match parsed.search_type {
        LabelSearchType::Name => None,
        LabelSearchType::Value => parsed.label.as_deref(),
        LabelSearchType::MetricName => Some(METRIC_NAME_LABEL),
        LabelSearchType::Unspecified => return false,
    };
    // `hints.filter` is the one source of "has SEARCH": the probe's stop-after rule reads it
    // too, so the two cannot disagree.
    let search_terms = if hints.filter.is_some() {
        parsed.search_term_count().max(1)
    } else {
        0
    };
    let entries_budget = inline_entries_budget(label_name.is_none(), search_terms);
    let index = read_db_index(get_current_db(ctx));
    label_search_exceeds_inline_budget(
        &index,
        label_name,
        !parsed.series_filter.matchers.is_empty() || parsed.series_filter.date_range.is_some(),
        plan,
        hints,
        entries_budget,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_scans_keep_the_full_budget_with_search() {
        assert_eq!(inline_entries_budget(true, 0), INLINE_LABEL_SEARCH_ENTRIES);
        assert_eq!(inline_entries_budget(true, 1), INLINE_LABEL_SEARCH_ENTRIES);
        assert_eq!(inline_entries_budget(true, 8), INLINE_LABEL_SEARCH_ENTRIES);
    }

    /// The command-side plan of a date range without selectors covers every series, as the
    /// read's own plan does, rather than the nothing an empty `Matching` selects.
    #[test]
    fn a_date_range_alone_is_planned_over_every_series() {
        use crate::labels::{Label, MetricName};
        use crate::parser::series_selector::parse_series_selector;
        use crate::series::index::{clear_timeseries_index, get_db_index};
        use crate::series::request_types::MetaDateRangeFilter;
        use crate::series::{DateRange, TimeSeries};

        const DB: i32 = 7312;
        clear_timeseries_index(DB);
        let index = get_db_index(DB);
        for (id, job) in [(1, "api"), (2, "api"), (3, "worker")] {
            let mut series = TimeSeries::new();
            series.id = id;
            series.labels = MetricName::new(&[Label::new("job", job)]);
            index.index_timeseries(&series, format!("series:{id}").as_bytes());
        }
        let date_range = Some(MetaDateRangeFilter::Includes(DateRange {
            start: 0,
            end: 100,
        }));
        let planned = |matchers| {
            let filter = MatchFilterOptions {
                matchers,
                date_range,
                ..Default::default()
            };
            plan_match_filter(DB, &filter)
                .unwrap()
                .map(|plan| plan.remaining())
        };

        assert_eq!(planned(vec![]), Some(3));
        let api = parse_series_selector("job=api").unwrap();
        assert_eq!(planned(vec![api]), Some(2));
        assert!(
            plan_match_filter(DB, &MatchFilterOptions::default())
                .unwrap()
                .is_none()
        );
        clear_timeseries_index(DB);
    }

    fn search_args(search: &str) -> LabelNameSearchArgs {
        LabelNameSearchArgs {
            search: search.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn search_compiles_into_the_hints_filter() {
        let hints = search_args("cpu AND NOT idle")
            .build_search_hints()
            .unwrap();
        let filter = hints.filter.expect("a filter");
        assert!(filter.accept("node_cpu_seconds").0);
        assert!(!filter.accept("node_cpu_idle").0);
        assert!(!filter.accept("memory").0);
    }

    #[test]
    fn search_honours_ignore_case() {
        let mut args = search_args("CPU OR Memory");
        assert!(
            !args
                .build_search_hints()
                .unwrap()
                .filter
                .unwrap()
                .accept("node_cpu")
                .0
        );
        args.ignore_case = true;
        let filter = args.build_search_hints().unwrap().filter.unwrap();
        assert!(filter.accept("node_cpu").0);
        assert!(filter.accept("MEMORY_bytes").0);
    }

    #[test]
    fn search_terms_are_capped() {
        let terms = |n: usize| {
            let input = (0..n)
                .map(|i| format!("t{i}"))
                .collect::<Vec<_>>()
                .join(" OR ");
            search_args(&input)
        };
        let max = search_expr::MAX_EXPRESSION_TERMS;
        assert!(terms(max).build_search_hints().is_ok());
        assert!(terms(max + 1).build_search_hints().is_err());
    }

    #[test]
    fn threshold_is_a_whole_percentage() {
        let with_threshold = |threshold: u8| LabelNameSearchArgs {
            search: "metric".into(),
            threshold,
            ..Default::default()
        };
        assert!(with_threshold(MAX_THRESHOLD).build_search_hints().is_ok());
        // A fan-out request is checked as well: shards do not trust the coordinator's parse.
        assert!(
            with_threshold(MAX_THRESHOLD + 1)
                .build_search_hints()
                .is_err()
        );
    }

    #[test]
    fn invalid_search_is_refused() {
        for input in ["NOT cpu", "cpu AND", "(cpu", "cpu idle"] {
            assert!(
                search_args(input).build_search_hints().is_err(),
                "{input:?}"
            );
        }
    }

    #[test]
    fn empty_search_is_no_search() {
        let args = search_args("");
        assert!(!args.has_search());
        assert!(args.build_search_hints().unwrap().filter.is_none());
    }

    #[test]
    fn search_term_count_counts_expression_terms() {
        assert_eq!(search_args("a AND (b OR NOT c)").search_term_count(), 3);
        assert_eq!(search_args("a").search_term_count(), 1);
        assert_eq!(LabelNameSearchArgs::default().search_term_count(), 0);
    }

    #[test]
    fn value_scans_with_search_get_a_divided_budget_with_a_floor() {
        assert_eq!(inline_entries_budget(false, 0), INLINE_LABEL_SEARCH_ENTRIES);
        assert_eq!(inline_entries_budget(false, 1), 256);
        assert_eq!(inline_entries_budget(false, 2), 128);
        assert_eq!(inline_entries_budget(false, 4), 64);
        assert_eq!(inline_entries_budget(false, 100), 64);
    }
}
