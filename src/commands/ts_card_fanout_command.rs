use super::fanout_codec::generated::{CountResponse, MetaQueryRequest};
use crate::commands::fanout_codec::filters::{OptionalFilter, WithFilter};
use crate::commands::utils::get_multi_command_targets;
use crate::common::replies::ReplyContext;
use crate::fanout::{FanoutClientCommand, FanoutTarget, NodeInfo};
use crate::fanout::{FanoutCommandResult, FanoutContext};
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
    type Request = OptionalFilter<MetaQueryRequest>;
    type Response = CountResponse;

    fn name() -> &'static str {
        "cmd:card"
    }

    fn get_local_response(
        ctx: &FanoutContext,
        WithFilter {
            message: req,
            filter: matchers,
        }: Self::Request,
    ) -> ValkeyResult<CountResponse> {
        // Counts that check each match, those with a range or for a caller who may not read
        // every key, take the lock a batch at a time. The rest are a bitmap cardinality.
        let count = count_matched_series(ctx, req.range.map(Into::into), &matchers)? as u64;
        Ok(CountResponse { count })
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
        self.result += resp.count as usize;
        Ok(())
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        ctx.reply_with_integer(self.result as i64)
    }
}
