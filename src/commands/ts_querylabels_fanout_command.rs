use super::fanout_codec::filters::parse_selectors;
use super::fanout_codec::{QueryLabelsRequest, QueryLabelsSubtype, StringListResponse};
use super::utils::get_multi_command_targets;
use crate::commands::command_parser::QueryLabelsOptions;
use crate::common::replies::{ReplyContext, reply_with_string_set};
use crate::fanout::{
    FanoutClientCommand, FanoutCommandResult, FanoutContext, FanoutTarget, NodeInfo,
};
use crate::labels::filters::SelectorList;
use crate::series::index::query_labels_distinct;
use std::collections::BTreeSet;
use valkey_module::{Context, Status, ValkeyError, ValkeyResult};

/// Cluster-wide `TS.QUERYLABELS`.
///
/// Each shard computes the distinct names/values over its local (ACL-filtered) series and
/// ships them as a plain string list; the coordinator deduplicates the shard results into
/// one set and replies with an array (RESP2) or set (RESP3). Duplicates across shards are
/// inevitable (the same label/value pair appears on every shard that holds a matching
/// series), so dedup happens here, not on the shards.
#[derive(Default)]
pub struct QueryLabelsFanoutCommand {
    options: QueryLabelsOptions,
    values: BTreeSet<String>,
}

impl QueryLabelsFanoutCommand {
    pub fn new(options: QueryLabelsOptions) -> Self {
        Self {
            options,
            values: BTreeSet::new(),
        }
    }
}

crate::fanout::fanout_operation!(QUERY_LABELS_FANOUT, QueryLabelsFanoutCommand);

impl FanoutClientCommand for QueryLabelsFanoutCommand {
    type Request = QueryLabelsRequest;
    type Response = StringListResponse;
    type Filter = SelectorList;

    fn name() -> &'static str {
        "cmd:query_labels"
    }

    fn filter(&self) -> SelectorList {
        self.options.matchers.clone()
    }

    fn parse_filter(req: &Self::Request) -> ValkeyResult<SelectorList> {
        parse_selectors(&req.filters)
    }

    fn get_local_response(
        ctx: &FanoutContext,
        req: QueryLabelsRequest,
        matchers: SelectorList,
    ) -> ValkeyResult<StringListResponse> {
        let subtype = QueryLabelsSubtype::try_from(req.subtype).map_err(|_| invalid_subtype())?;
        if subtype == QueryLabelsSubtype::Unspecified {
            return Err(invalid_subtype());
        }
        let label = if req.label.is_empty() {
            None
        } else {
            Some(req.label)
        };

        // No lock is taken here: the read takes it a batch at a time, giving it back between.
        let values = match subtype {
            QueryLabelsSubtype::Labels => query_labels_distinct(ctx, &matchers, None)?,
            QueryLabelsSubtype::Values => query_labels_distinct(ctx, &matchers, label.as_deref())?,
            QueryLabelsSubtype::Unspecified => return Err(invalid_subtype()),
        };

        Ok(StringListResponse {
            values: values.into_iter().collect(),
        })
    }

    fn get_targets(&self, ctx: &Context) -> FanoutTarget {
        get_multi_command_targets(ctx, &self.options.tags)
    }

    fn generate_request(&self) -> QueryLabelsRequest {
        let subtype = if self.options.label.is_none() {
            QueryLabelsSubtype::Labels
        } else {
            QueryLabelsSubtype::Values
        };
        QueryLabelsRequest {
            subtype: subtype.into(),
            label: self.options.label.clone().unwrap_or_default(),
            filters: self.options.matchers.texts().to_vec(),
        }
    }

    fn on_response(&mut self, resp: Self::Response, _target: &NodeInfo) -> FanoutCommandResult {
        for value in resp.values {
            self.values.insert(value);
        }
        Ok(())
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        reply_with_string_set(ctx, std::mem::take(&mut self.values))
    }
}

fn invalid_subtype() -> ValkeyError {
    ValkeyError::Str("TSDB: invalid query labels subtype on the wire — protocol error")
}
