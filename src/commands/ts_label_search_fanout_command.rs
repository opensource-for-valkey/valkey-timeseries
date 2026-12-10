use super::fanout_codec::generated::{
    LabelResultsSortOrder, LabelSearchRequest, LabelSearchResponse,
};
use crate::commands::fanout_codec::filters::{deserialize_matchers_list, serialize_matchers_list};
use crate::commands::fanout_codec::{
    LabelSearchAlgorithm, LabelSearchResult as FanoutLabelSearchResult, LabelSearchType,
};
use crate::commands::label_search_utils::{
    FUZZY_THRESHOLD_RANGE, LabelNameSearchArgs, MAX_FUZZY_THRESHOLD, label_search_targets,
    process_label_search_request, reply_with_label_search_result,
};
use crate::common::replies::ReplyContext;
use crate::common::strings::filter::SearchAlgorithm;
use crate::fanout::{
    FanoutClientCommand, FanoutCommandResult, FanoutContext, FanoutTarget, NodeInfo,
};
use crate::series::index::{
    LabelSearchResult as IndexLabelSearchResult, ResumePoint, SEARCH_RESULT_LIMIT_MAX, SearchHints,
    SearchResultOrdering, apply_search_hints,
};
use crate::series::request_types::MatchFilterOptions;
use ahash::AHashMap;
use valkey_module::{Context, Status, ValkeyError, ValkeyResult};

#[derive(Default)]
pub struct LabelSearchFanoutCommand {
    args: LabelNameSearchArgs,
    limit: usize,
    /// Each value's score (the first shard's) and its cardinality summed over shards.
    result_map: AHashMap<String, (f64, usize)>,
    has_more: bool,
}

impl LabelSearchFanoutCommand {
    pub fn new(args: LabelNameSearchArgs) -> ValkeyResult<Self> {
        let limit = args.get_limit();
        Ok(Self {
            args,
            limit,
            has_more: false,
            result_map: AHashMap::with_capacity(limit),
        })
    }
}

crate::fanout::fanout_operation!(LABEL_SEARCH_FANOUT, LabelSearchFanoutCommand);

impl FanoutClientCommand for LabelSearchFanoutCommand {
    type Request = LabelSearchRequest;
    type Response = LabelSearchResponse;

    fn name() -> &'static str {
        "cmd:label_search"
    }

    fn get_local_response(
        ctx: &FanoutContext,
        req: LabelSearchRequest,
    ) -> ValkeyResult<LabelSearchResponse> {
        let fuzzy_threshold = u8::try_from(req.fuzz_threshold)
            .ok()
            .filter(|&threshold| threshold <= MAX_FUZZY_THRESHOLD)
            .ok_or(ValkeyError::Str(FUZZY_THRESHOLD_RANGE))?;

        let search_type = LabelSearchType::try_from(req.request_type)
            .map_err(|_| ValkeyError::Str("TSDB: invalid label search request type"))?;

        let matchers = deserialize_matchers_list(Some(req.filters))?;

        let wire_algorithm: LabelSearchAlgorithm = req.algorithm.try_into().map_err(|_| {
            ValkeyError::Str(
                "TSDB: invalid ALGORITHM value; expected jarowinkler, subsequence, substring, substring_left, or noop",
            )
        })?;

        let algorithm = match wire_algorithm {
            LabelSearchAlgorithm::JaroWinkler => SearchAlgorithm::JaroWinkler,
            LabelSearchAlgorithm::Subsequence => SearchAlgorithm::Subsequence,
            LabelSearchAlgorithm::Substring => SearchAlgorithm::Substring,
            LabelSearchAlgorithm::SubstringLeft => SearchAlgorithm::SubstringLeft,
            LabelSearchAlgorithm::Noop => SearchAlgorithm::NoOp,
            // `try_from` above rejects only *unknown* discriminants; zero is a
            // defined variant, and proto3 omits a zero-valued field, so an
            // unset `algorithm` lands here.
            LabelSearchAlgorithm::Unspecified => {
                return Err(ValkeyError::Str(
                    "TSDB: invalid ALGORITHM value; expected jarowinkler, subsequence, substring, substring_left, or noop",
                ));
            }
        };

        let label = if req.label.is_empty() {
            None
        } else {
            Some(req.label)
        };

        let order: LabelResultsSortOrder = req
            .sort_order
            .try_into()
            .map_err(|_| ValkeyError::Str("TSDB: invalid sort order for label search results"))?;

        let sort_order = match order {
            LabelResultsSortOrder::ValueAsc => SearchResultOrdering::ValueAsc,
            LabelResultsSortOrder::ValueDesc => SearchResultOrdering::ValueDesc,
            LabelResultsSortOrder::ScoreDesc => SearchResultOrdering::ScoreDesc,
            LabelResultsSortOrder::CardinalityAsc => SearchResultOrdering::CardinalityAsc,
            LabelResultsSortOrder::CardinalityDesc => SearchResultOrdering::CardinalityDesc,
            LabelResultsSortOrder::Unspecified => {
                return Err(ValkeyError::Str(
                    "TSDB: invalid sort order for label search results",
                ));
            }
        };

        // A score is read only with a value to resume after; build_search_hints checks it
        // against the ordering.
        let resume_after = req.resume_after.map(|value| ResumePoint {
            value,
            score: req.resume_score.unwrap_or(0.0),
        });

        let parsed = LabelNameSearchArgs {
            search_type,
            label,
            search_terms: req.search_terms,
            search_expr: req.search_expr,
            fuzzy_threshold,
            algorithm,
            ignore_case: req.ignore_case,
            // include_score was removed as a user option; shards always return plain values.
            include_metadata: req.include_metadata,
            sort_order,
            series_filter: MatchFilterOptions {
                matchers,
                date_range: req.range.map(Into::into),
                limit: Some(req.limit as usize),
            },
            // Tags select target nodes at the coordinator and are not part of
            // the shard-local query.
            tags: Vec::new(),
            local: false,
            // A shard issues no cursor: the coordinator does, from the merged page.
            filter_texts: Vec::new(),
            resume_after,
            local_node: None,
        };

        // Not under one lock hold: the search takes the lock a batch of matched series at a
        // time, so a broad selector does not stall the main thread for the whole read.
        let results = process_label_search_request(ctx, &parsed)?;

        Ok(LabelSearchResponse {
            has_more: results.has_more,
            results: results
                .into_iter()
                .map(|r| FanoutLabelSearchResult {
                    value: r.value,
                    score: r.score,
                    cardinality: r.cardinality as u64,
                })
                .collect(),
        })
    }

    fn generate_request(&self) -> LabelSearchRequest {
        let filters = serialize_matchers_list(self.args.series_filter.matchers.as_ref())
            .expect("serialize matchers list");

        let label = self
            .args
            .label
            .as_ref()
            .map_or(String::new(), |x| x.clone());

        let sort_order = match self.args.sort_order {
            SearchResultOrdering::ValueAsc => LabelResultsSortOrder::ValueAsc,
            SearchResultOrdering::ValueDesc => LabelResultsSortOrder::ValueDesc,
            SearchResultOrdering::ScoreDesc => LabelResultsSortOrder::ScoreDesc,
            SearchResultOrdering::CardinalityAsc => LabelResultsSortOrder::CardinalityAsc,
            SearchResultOrdering::CardinalityDesc => LabelResultsSortOrder::CardinalityDesc,
        };

        let algorithm = match self.args.algorithm {
            SearchAlgorithm::JaroWinkler => LabelSearchAlgorithm::JaroWinkler,
            SearchAlgorithm::Subsequence => LabelSearchAlgorithm::Subsequence,
            SearchAlgorithm::Substring => LabelSearchAlgorithm::Substring,
            SearchAlgorithm::SubstringLeft => LabelSearchAlgorithm::SubstringLeft,
            SearchAlgorithm::NoOp => LabelSearchAlgorithm::Noop,
        }
        .into();

        LabelSearchRequest {
            request_type: self.args.search_type.into(),
            label,
            search_terms: self.args.search_terms.clone(),
            search_expr: self.args.search_expr.clone(),
            fuzz_threshold: u32::from(self.args.fuzzy_threshold),
            algorithm,
            ignore_case: self.args.ignore_case,
            range: self.args.series_filter.date_range.map(Into::into),
            filters,
            include_metadata: self.args.include_metadata,
            sort_order: sort_order.into(),
            // Send the maximum shard limit so each shard returns all local matches.
            // The coordinator applies the user's actual limit after merging shard results,
            // ensuring that values which appear across multiple shards are merged and
            // cardinality is summed correctly before truncation.
            limit: SEARCH_RESULT_LIMIT_MAX as u32,
            // Every shard resumes after the same point, so the merged page does too.
            resume_after: self.args.resume_after.as_ref().map(|r| r.value.clone()),
            resume_score: self
                .args
                .resume_after
                .as_ref()
                .filter(|_| self.args.sort_order == SearchResultOrdering::ScoreDesc)
                .map(|r| r.score),
        }
    }

    fn get_targets(&self, ctx: &Context) -> FanoutTarget {
        label_search_targets(ctx, &self.args.tags)
    }

    fn on_response(&mut self, resp: Self::Response, _target: &NodeInfo) -> FanoutCommandResult {
        for r in resp.results {
            let cardinality = r.cardinality as usize;
            match self.result_map.get_mut(&r.value) {
                Some((_, current)) => *current += cardinality,
                None => {
                    self.result_map.insert(r.value, (r.score, cardinality));
                }
            }
        }

        self.has_more |= resp.has_more;

        Ok(())
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        let map = std::mem::take(&mut self.result_map);
        let values = map
            .into_iter()
            .map(|(value, (score, cardinality))| IndexLabelSearchResult {
                value,
                score,
                cardinality,
            })
            .collect::<Vec<_>>();

        // The shards apply the resume point; applied again here, a shard that did not (one on
        // an older build, during a rolling upgrade) cannot turn the next cursor backwards.
        let hints = SearchHints {
            filter: None,
            limit: self.limit,
            order_by: self.args.sort_order,
            include_meta: self.args.include_metadata,
            resume_after: self.args.resume_after.clone(),
        };

        let mut query_result = apply_search_hints(values, &hints);
        // A shard may have reported has_more, or the coordinator merge itself may have
        // truncated additional entries — either condition means results were cut off.
        query_result.has_more |= self.has_more;

        let cursor = self.args.next_cursor(&query_result);
        match reply_with_label_search_result(ctx, query_result, hints.include_meta, cursor) {
            Ok(_) => Status::Ok,
            Err(_e) => Status::Err,
        }
    }
}
