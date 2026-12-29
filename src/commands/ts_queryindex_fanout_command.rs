use super::fanout_codec::filters::{RequiredFilter, WithFilter};
use super::fanout_codec::{KeyListResponse, MetaQueryRequest};
use super::utils::get_multi_command_targets;
use crate::common::replies::{ReplyContext, reply_with_slice};
use crate::fanout::{FanoutClientCommand, FanoutTarget, NodeInfo};
use crate::fanout::{FanoutCommandResult, FanoutContext};
use crate::series::index::series_keys_by_selectors;
use crate::series::request_types::MatchFilterOptions;
use std::collections::BTreeSet;
use valkey_module::{Context, Status, ValkeyResult};

#[derive(Clone, Debug, Default)]
pub struct QueryIndexFanoutCommand {
    options: MatchFilterOptions,
    /// Optional hash tags that scope only the coordinator's fan-out.
    tags: Vec<String>,
    keys: BTreeSet<Vec<u8>>,
}

impl QueryIndexFanoutCommand {
    pub fn new(options: MatchFilterOptions, tags: Vec<String>) -> Self {
        Self {
            options,
            tags,
            keys: BTreeSet::new(),
        }
    }
}

crate::fanout::fanout_operation!(QUERY_INDEX_FANOUT, QueryIndexFanoutCommand);

impl FanoutClientCommand for QueryIndexFanoutCommand {
    type Request = RequiredFilter<MetaQueryRequest>;
    type Response = KeyListResponse;

    fn name() -> &'static str {
        "cmd:index_query"
    }

    fn get_local_response(
        ctx: &FanoutContext,
        WithFilter {
            message: req,
            filter: matchers,
        }: Self::Request,
    ) -> ValkeyResult<KeyListResponse> {
        // The protobuf message owns each key separately.
        let keys = series_keys_by_selectors(ctx, &matchers, req.range.map(Into::into))?;
        Ok(KeyListResponse {
            keys: keys.into_vecs(),
        })
    }

    fn generate_request(&self) -> Self::Request {
        WithFilter {
            message: MetaQueryRequest {
                range: self.options.date_range.map(Into::into),
                filters: self.options.matchers.texts().to_vec(),
            },
            filter: self.options.matchers.clone(),
        }
    }

    fn get_targets(&self, ctx: &Context) -> FanoutTarget {
        get_multi_command_targets(ctx, &self.tags)
    }

    fn on_response(&mut self, resp: Self::Response, _target: &NodeInfo) -> FanoutCommandResult {
        self.keys.extend(resp.keys);
        Ok(())
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        ctx.reply_with_array(self.keys.len());
        for key in self.keys.iter() {
            reply_with_slice(ctx, key);
        }
        Status::Ok
    }
}
