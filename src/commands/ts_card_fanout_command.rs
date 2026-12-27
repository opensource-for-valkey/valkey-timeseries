use super::fanout_codec::generated::{CountResponse, MetaQueryRequest};
use crate::commands::fanout_codec::filters::parse_selectors;
use crate::commands::utils::get_multi_command_targets;
use crate::common::replies::ReplyContext;
use crate::fanout::{FanoutClientCommand, FanoutTarget, NodeInfo};
use crate::fanout::{FanoutCommandResult, FanoutContext};
use crate::labels::filters::SelectorList;
use crate::series::index::count_matched_series;
use crate::series::request_types::MatchFilterOptions;
use valkey_module::{Context, Status, ValkeyResult};

#[derive(Default)]
pub struct CardFanoutCommand {
    options: MatchFilterOptions,
    /// Optional hash tags that scope only the coordinator's fan-out.
    tags: Vec<String>,
    result: usize,
}

impl CardFanoutCommand {
    pub fn new(options: MatchFilterOptions, tags: Vec<String>) -> Self {
        Self {
            options,
            tags,
            result: 0,
        }
    }
}

crate::fanout::fanout_operation!(CARD_FANOUT, CardFanoutCommand);

impl FanoutClientCommand for CardFanoutCommand {
    type Request = MetaQueryRequest;
    type Response = CountResponse;
    type Filter = SelectorList;

    fn name() -> &'static str {
        "cmd:card"
    }

    fn filter(&self) -> SelectorList {
        self.options.matchers.clone()
    }

    fn parse_filter(req: &Self::Request) -> ValkeyResult<SelectorList> {
        parse_selectors(&req.filters)
    }

    fn get_local_response(
        ctx: &FanoutContext,
        req: MetaQueryRequest,
        matchers: SelectorList,
    ) -> ValkeyResult<CountResponse> {
        // Range-filtered counts take the lock a batch at a time; index-only counts retain
        // their bitmap-cardinality fast path.
        let count = count_matched_series(ctx, req.range.map(Into::into), &matchers)? as u64;
        Ok(CountResponse { count })
    }

    fn generate_request(&self) -> MetaQueryRequest {
        MetaQueryRequest {
            range: self.options.date_range.map(Into::into),
            filters: self.options.matchers.texts().to_vec(),
        }
    }

    fn get_targets(&self, ctx: &Context) -> FanoutTarget {
        get_multi_command_targets(ctx, &self.tags)
    }

    fn on_response(&mut self, resp: Self::Response, _target: &NodeInfo) -> FanoutCommandResult {
        self.result += resp.count as usize;
        Ok(())
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        ctx.reply_with_integer(self.result as i64)
    }
}
