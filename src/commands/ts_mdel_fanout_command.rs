use crate::commands::fanout_codec::filters::parse_required_selectors;
use crate::commands::fanout_codec::{CountResponse, DateRange, MDelRequest};
use crate::common::context::is_replica;
use crate::common::replies::ReplyContext;
use crate::error_consts;
use crate::fanout::FanoutTarget;
use crate::fanout::{FanoutClientCommand, NodeInfo};
use crate::fanout::{FanoutCommandResult, FanoutContext};
use crate::labels::filters::SelectorList;
use crate::series::{TimestampRange, delete_series_by_selectors};
use valkey_module::{Context, Status, ValkeyError, ValkeyResult, ValkeyValue};

#[derive(Default)]
pub struct MDelFanoutCommand {
    selectors: SelectorList,
    date_range: Option<DateRange>,
    tags: Vec<String>,
    total_deleted: usize,
}

impl MDelFanoutCommand {
    pub fn new(
        selectors: SelectorList,
        date_range: Option<TimestampRange>,
        tags: Vec<String>,
    ) -> Self {
        let date_range = date_range.map(|dr| {
            let (start, end) = dr.get_timestamps(None);
            DateRange { start, end }
        });
        MDelFanoutCommand {
            selectors,
            date_range,
            tags,
            total_deleted: 0,
        }
    }
}

crate::fanout::fanout_operation!(MDEL_FANOUT, MDelFanoutCommand);

impl FanoutClientCommand for MDelFanoutCommand {
    type Request = MDelRequest;
    type Response = CountResponse;
    type Filter = SelectorList;

    fn name() -> &'static str {
        "cmd:mdel"
    }

    /// Unlike every other fanout command in this module, `TS.MDEL` is a write. The trait default
    /// (`FanoutTarget::Random`) picks uniformly among each shard's primary *and* its replicas,
    /// which would delete keys directly on a replica — a write the replica's primary never made,
    /// and one the next full resync silently reverts. A write has exactly one correct target per
    /// shard.
    fn get_targets(&self, _ctx: &Context) -> FanoutTarget {
        if self.tags.is_empty() {
            FanoutTarget::Primary
        } else {
            FanoutTarget::HashTagsPrimary(self.tags.clone())
        }
    }

    /// A write: a shard that received it deletes, however late (see
    /// `FanoutCommand::cancellable`).
    fn cancellable() -> bool {
        false
    }

    fn filter(&self) -> SelectorList {
        self.selectors.clone()
    }

    fn parse_filter(req: &Self::Request) -> ValkeyResult<SelectorList> {
        parse_required_selectors(&req.filters)
    }

    fn get_local_response(
        ctx: &FanoutContext,
        req: Self::Request,
        filters: SelectorList,
    ) -> ValkeyResult<Self::Response> {
        let range = req
            .range
            .map(|range| TimestampRange::from_timestamps(range.start, range.end))
            .transpose()?;

        let ctx = ctx.lock()?;

        // Defence in depth behind `get_targets`: the coordinator picked us from *its* cluster map,
        // and a failover between selection and delivery can leave that map naming a node that has
        // since been demoted. Fail this shard's slice loudly rather than diverge the replica.
        // Checked under the same lock as the delete so the role can't flip in between.
        if is_replica(&ctx) {
            return Err(ValkeyError::Str(error_consts::FANOUT_WRITE_ON_REPLICA));
        }

        // `delete_series_by_selectors` propagates its own effects (`DEL` / `TS.DEL`) to this
        // node's replicas. The command itself cannot be propagated from here: this runs in a
        // fanout RPC handler whose context has no client argv for `ReplicateVerbatim` to copy,
        // and a replica replaying `TS.MDEL` would fan the command out a second time.
        let deleted_count = delete_series_by_selectors(&ctx, &filters, range)?;
        Ok(CountResponse {
            count: deleted_count as u64,
        })
    }

    fn generate_request(&self) -> Self::Request {
        MDelRequest {
            range: self.date_range,
            filters: self.selectors.texts().to_vec(),
        }
    }

    fn on_response(&mut self, resp: Self::Response, _target: &NodeInfo) -> FanoutCommandResult {
        self.total_deleted += resp.count as usize;
        Ok(())
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        ctx.reply(Ok(ValkeyValue::Integer(self.total_deleted as i64)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fanout::answer_peer;

    #[test]
    fn a_shard_never_deletes_without_a_filter() {
        for filters in [
            vec![],
            vec![""],
            vec!["{"],
            vec!["{}"],
            vec!["l!=a"],
            vec!["a=b", "{"],
        ] {
            let req = MDelRequest {
                range: None,
                filters: filters.iter().map(ToString::to_string).collect(),
            };
            let refused = parse_required_selectors(&req.filters).unwrap_err();
            let ctx = FanoutContext::new(None, 0);
            let reply = answer_peer::<MDelFanoutCommand>(&ctx, req).err();
            assert_eq!(reply.unwrap().to_string(), refused.to_string());
        }
    }
}
