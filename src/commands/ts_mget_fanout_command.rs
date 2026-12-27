use super::fanout_codec::generated::{MGetValue, MultiGetRequest, MultiGetResponse};
use crate::commands::fanout_codec::filters::parse_required_selectors;
use crate::commands::read_mget_values;
use crate::commands::utils::{get_multi_command_targets, reply_with_mget_values};
use crate::common::logging::log_error;
use crate::common::replies::ReplyContext;
use crate::fanout::{FanoutClientCommand, FanoutTarget, NodeInfo};
use crate::fanout::{FanoutCommandResult, FanoutContext};
use crate::labels::filters::SelectorList;
use crate::series::request_types::MGetRequest;
use valkey_module::{Context, Status, ValkeyResult};

#[derive(Debug, Default)]
pub struct MGetFanoutCommand {
    options: MGetRequest,
    series: Vec<MGetValue>,
}

impl MGetFanoutCommand {
    pub fn new(options: MGetRequest) -> Self {
        Self {
            options,
            series: Vec::new(),
        }
    }
}

crate::fanout::fanout_operation!(MGET_FANOUT, MGetFanoutCommand);

impl FanoutClientCommand for MGetFanoutCommand {
    type Request = MultiGetRequest;
    type Response = MultiGetResponse;
    type Filter = SelectorList;

    fn name() -> &'static str {
        "cmd:mget"
    }

    fn get_targets(&self, ctx: &Context) -> FanoutTarget {
        get_multi_command_targets(ctx, &self.options.tags)
    }

    fn filter(&self) -> SelectorList {
        self.options.filters.clone()
    }

    fn parse_filter(req: &Self::Request) -> ValkeyResult<SelectorList> {
        parse_required_selectors(&req.filters)
    }

    fn get_local_response(
        ctx: &FanoutContext,
        req: MultiGetRequest,
        filters: SelectorList,
    ) -> ValkeyResult<MultiGetResponse> {
        let mreq = MGetRequest {
            with_labels: req.with_labels,
            filters,
            selected_labels: req.selected_labels,
            latest: req.latest,
            tags: vec![],
            local: false,
        };

        Ok(MultiGetResponse {
            values: read_mget_values(ctx, &mreq)?,
        })
    }

    fn generate_request(&self) -> MultiGetRequest {
        MultiGetRequest {
            with_labels: self.options.with_labels,
            filters: self.options.filters.texts().to_vec(),
            selected_labels: self.options.selected_labels.clone(),
            latest: self.options.latest,
        }
    }

    fn on_response(&mut self, resp: Self::Response, _target: &NodeInfo) -> FanoutCommandResult {
        self.series.extend(resp.values);
        Ok(())
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        match reply_with_mget_values(ctx, &self.series) {
            Ok(_) => Status::Ok,
            Err(e) => {
                log_error(format!("Error processing MGET response: {}", e));
                Status::Err
            }
        }
    }
}
