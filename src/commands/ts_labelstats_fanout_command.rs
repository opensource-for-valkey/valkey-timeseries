use super::fanout_codec::filters::parse_selectors;
use super::fanout_codec::generated::{LabelValueCounts, StatsRequest, StatsResponse, ValueCount};
use crate::commands::DEFAULT_STATS_RESULTS_LIMIT;
use crate::commands::command_parser::LabelStatsOptions;
use crate::commands::ts_labelstats::reply_with_postings_stats;
use crate::commands::utils::get_multi_command_targets;
use crate::common::acl::check_metadata_permissions;
use crate::common::replies::ReplyContext;
use crate::fanout::serialization::{Deserialized, Serialized};
use crate::fanout::{
    FanoutClientCommand, FanoutCommandResult, FanoutContext, FanoutTarget, NodeInfo,
};
use crate::labels::filters::SelectorList;
use crate::series::index::{LabelCensus, LabelScan, PostingsStats, StatsBuilder, read_db_index};
use ahash::AHashMap;
use prost::Message;
use std::default::Default;
use valkey_module::{Context, Status, ValkeyError, ValkeyResult};

/// The shards' label censuses summed: series counts by label name, then value. Every section of
/// the reply derives from these once all shards have answered.
#[derive(Default)]
struct StatsResults {
    series_count: u64,
    labels: AHashMap<String, AHashMap<String, u64>>,
}

impl StatsResults {
    fn add(&mut self, census: StatsResponse) {
        self.series_count = self.series_count.saturating_add(census.series_count);
        for label in census.labels {
            let values = self.labels.entry(label.name).or_default();
            for ValueCount { value, count } in label.values {
                let total = values.entry(value).or_default();
                *total = total.saturating_add(count);
            }
        }
    }
}

/// One node's census.
pub enum LabelStatsShare {
    /// As counted here: the coordinator's own share, or a shard's before it is sent.
    Counted {
        census: StatsResponse,
        /// Its encoded size, taken by the worker that counted it: finding it walks every pair,
        /// and the coordinator may ask on the main thread.
        wire_size: usize,
    },
    /// A peer's, as received. It holds every label-value pair of its shard and arrives on the
    /// main thread, so it is decoded with the merge, which a large reply moves off it.
    Wire(Vec<u8>),
}

impl LabelStatsShare {
    fn counted(census: StatsResponse) -> Self {
        let wire_size = census.encoded_len();
        LabelStatsShare::Counted { census, wire_size }
    }

    /// Its size on the wire, in constant time.
    fn wire_size(&self) -> usize {
        match self {
            LabelStatsShare::Counted { wire_size, .. } => *wire_size,
            LabelStatsShare::Wire(bytes) => bytes.len(),
        }
    }

    fn into_census(self) -> ValkeyResult<StatsResponse> {
        match self {
            LabelStatsShare::Counted { census, .. } => Ok(census),
            LabelStatsShare::Wire(bytes) => StatsResponse::deserialize(&bytes),
        }
    }
}

impl Serialized for LabelStatsShare {
    fn serialize(&self, dest: &mut Vec<u8>) {
        match self {
            LabelStatsShare::Counted { census, .. } => census.serialize(dest),
            LabelStatsShare::Wire(bytes) => dest.extend_from_slice(bytes),
        }
    }
}

impl Deserialized for LabelStatsShare {
    fn deserialize(buf: &[u8]) -> ValkeyResult<Self> {
        Ok(LabelStatsShare::Wire(buf.to_vec()))
    }
}

/// Shares totalling less than this are decoded, merged and replied on the main thread. They cost
/// about 3 ns a byte, so this holds it for about 25 us, roughly what handing them to the reply
/// lane costs.
const MERGE_INLINE_BYTES: usize = 8 << 10;

pub struct LabelStatsFanoutCommand {
    options: LabelStatsOptions,
    /// The shards' answers, merged by [`FanoutClientCommand::reply`].
    shares: Vec<LabelStatsShare>,
}

impl LabelStatsFanoutCommand {
    pub fn new(options: LabelStatsOptions) -> Self {
        let mut options = options;
        if options.limit == 0 {
            options.limit = DEFAULT_STATS_RESULTS_LIMIT;
        }

        Self {
            options,
            shares: Vec::new(),
        }
    }

    /// Merges the shards' answers and ranks the sums.
    fn merged_stats(&mut self) -> ValkeyResult<PostingsStats> {
        let mut state = StatsResults::default();
        for share in std::mem::take(&mut self.shares) {
            state.add(share.into_census()?);
        }
        Ok(rank_stats(
            state,
            self.options.label.as_deref(),
            self.options.limit,
        ))
    }
}

impl Default for LabelStatsFanoutCommand {
    fn default() -> Self {
        Self::new(LabelStatsOptions {
            limit: DEFAULT_STATS_RESULTS_LIMIT,
            ..Default::default()
        })
    }
}

crate::fanout::fanout_operation!(LABEL_STATS_FANOUT, LabelStatsFanoutCommand);

impl FanoutClientCommand for LabelStatsFanoutCommand {
    type Request = StatsRequest;
    type Response = LabelStatsShare;
    type Filter = SelectorList;

    fn name() -> &'static str {
        "cmd:label_stats"
    }

    fn filter(&self) -> SelectorList {
        self.options.filters.clone()
    }

    fn parse_filter(req: &Self::Request) -> ValkeyResult<SelectorList> {
        parse_selectors(&req.filters)
    }

    fn get_local_response(
        ctx: &FanoutContext,
        _: StatsRequest,
        matchers: SelectorList,
    ) -> ValkeyResult<LabelStatsShare> {
        {
            // A request whose requester gave up while this share waited for the lock stops here.
            let ctx = ctx.lock_unexpired()?;
            // The coordinator checked its own node; each shard enforces its own ACL rules.
            check_metadata_permissions(&ctx)?;
        }
        // Only index data below: planning and batched counts need no GIL.
        //
        // The whole census is returned, untruncated: a shard's local top-K cannot establish the
        // global one (a value second everywhere can win overall), so the coordinator ranks after
        // summing. That makes the reply linear in the shard's distinct label-value pairs; a
        // high-cardinality label (a per-series `host` or `uid`) costs about one value per series.
        let census = read_db_index(ctx.db())
            .label_census_by_selectors(&matchers, LabelScan::Background(&|| ctx.expired()))?;
        Ok(LabelStatsShare::counted(census.into()))
    }

    fn generate_request(&self) -> StatsRequest {
        StatsRequest {
            filters: self.options.filters.texts().to_vec(),
        }
    }

    fn get_targets(&self, ctx: &Context) -> FanoutTarget {
        get_multi_command_targets(ctx, &self.options.tags)
    }

    fn on_response(&mut self, resp: Self::Response, _target: &NodeInfo) -> FanoutCommandResult {
        self.shares.push(resp);
        Ok(())
    }

    // `reply` only merges the shards' answers and writes the result, so it may run on the reply
    // lane.
    fn should_reply_off_main_thread(&self) -> bool {
        let size: usize = self.shares.iter().map(LabelStatsShare::wire_size).sum();
        size >= MERGE_INLINE_BYTES
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        match self.merged_stats() {
            Ok(stats) => {
                reply_with_postings_stats(ctx, &stats);
                Status::Ok
            }
            Err(err) => ctx.reply(Err(ValkeyError::String(format!(
                "TSDB: invalid label statistics from shard: {err}"
            )))),
        }
    }
}

/// Ranks the summed censuses as a standalone read ranks its own index, so the two report the
/// same statistics for the same series.
fn rank_stats(state: StatsResults, focus_label: Option<&str>, limit: usize) -> PostingsStats {
    let mut stats = StatsBuilder::new(focus_label, limit);
    let mut pair = String::new();
    for (name, values) in &state.labels {
        for (value, &count) in values {
            pair.clear();
            pair.push_str(name);
            pair.push('=');
            pair.push_str(value);
            stats.add(name, value, &pair, count);
        }
    }
    stats.finish(state.series_count)
}

impl From<LabelCensus> for StatsResponse {
    fn from(census: LabelCensus) -> Self {
        StatsResponse {
            series_count: census.series_count,
            labels: census
                .labels
                .into_iter()
                .map(|label| LabelValueCounts {
                    name: label.name,
                    values: label
                        .values
                        .into_iter()
                        .map(|(value, count)| ValueCount { value, count })
                        .collect(),
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fanout::{NodeHealth, NodeRole, SocketAddress};
    use crate::series::index::PostingStat;
    use std::net::{IpAddr, Ipv4Addr};

    fn target() -> NodeInfo {
        NodeInfo {
            id: Default::default(),
            shard_id: Default::default(),
            socket_address: SocketAddress {
                port: 0,
                primary_endpoint: IpAddr::V4(Ipv4Addr::LOCALHOST),
            },
            role: NodeRole::Primary,
            location: Default::default(),
            health: NodeHealth::Healthy,
        }
    }

    /// A shard's reply: `series_count` series, carrying `labels` as `(name, [(value, count)])`.
    fn census(series_count: u64, labels: &[(&str, &[(&str, u64)])]) -> StatsResponse {
        StatsResponse {
            series_count,
            labels: labels
                .iter()
                .map(|&(name, values)| LabelValueCounts {
                    name: name.to_string(),
                    values: values
                        .iter()
                        .map(|&(value, count)| ValueCount {
                            value: value.to_string(),
                            count,
                        })
                        .collect(),
                })
                .collect(),
        }
    }

    fn merge(label: Option<&str>, limit: usize, shards: &[StatsResponse]) -> PostingsStats {
        let mut command = LabelStatsFanoutCommand::new(LabelStatsOptions {
            limit,
            label: label.map(str::to_string),
            ..Default::default()
        });
        // The first share as the coordinator's own, the rest as peers send them.
        for (i, shard) in shards.iter().enumerate() {
            let share = LabelStatsShare::counted(shard.clone());
            let share = if i == 0 { share } else { received(&share) };
            command.on_response(share, &target()).unwrap();
        }
        command.merged_stats().unwrap()
    }

    /// `share` as the coordinator holds it after a trip over the wire.
    fn received(share: &LabelStatsShare) -> LabelStatsShare {
        let mut bytes = Vec::new();
        share.serialize(&mut bytes);
        LabelStatsShare::deserialize(&bytes).unwrap()
    }

    fn ranked(stats: &[PostingStat]) -> Vec<(&str, u64)> {
        stats.iter().map(|s| (s.name.as_str(), s.count)).collect()
    }

    /// The winner is second on every shard, and ties at the cutoff resolve by name whatever the
    /// order responses arrive in.
    #[test]
    fn limit_applies_after_summing_shards() {
        let shards = [
            census(6, &[("host", &[("a", 3), ("common", 2), ("x", 1)])]),
            census(6, &[("host", &[("b", 3), ("common", 2), ("y", 1)])]),
        ];
        for reversed in [false, true] {
            let mut order = shards.to_vec();
            if reversed {
                order.reverse();
            }
            let stats = merge(Some("host"), 3, &order);
            assert_eq!(
                ranked(stats.series_count_by_focus_label_value.as_deref().unwrap()),
                [("common", 4), ("a", 3), ("b", 3)]
            );
            assert_eq!(
                ranked(&stats.series_count_by_label_value_pairs),
                [("host=common", 4), ("host=a", 3), ("host=b", 3)]
            );
        }
    }

    /// Every section derives from the summed pairs: a term on several shards counts once in the
    /// distinct totals, and a label name's count is the sum of its values'.
    #[test]
    fn every_section_derives_from_the_summed_pairs() {
        let shards = [
            census(
                3,
                &[
                    ("__name__", &[("cpu", 2), ("mem", 1)]),
                    ("host", &[("a", 2), ("shared", 1)]),
                ],
            ),
            census(
                2,
                &[
                    ("__name__", &[("cpu", 2)]),
                    ("host", &[("shared", 2)]),
                    ("zone", &[("z1", 1)]),
                ],
            ),
        ];
        let stats = merge(None, 10, &shards);
        assert_eq!(stats.series_count, 5);
        assert_eq!(stats.label_count, 3);
        assert_eq!(stats.total_label_value_pairs, 5);
        assert_eq!(
            ranked(&stats.series_count_by_metric_name),
            [("cpu", 4), ("mem", 1)]
        );
        assert_eq!(
            ranked(&stats.series_count_by_label_name),
            [("__name__", 5), ("host", 5), ("zone", 1)]
        );
        assert_eq!(
            ranked(&stats.series_count_by_label_value_pairs),
            [
                ("__name__=cpu", 4),
                ("host=shared", 3),
                ("host=a", 2),
                ("__name__=mem", 1),
                ("zone=z1", 1),
            ]
        );
        assert!(stats.series_count_by_focus_label_value.is_none());

        let metric_focus = merge(Some(""), 10, &shards);
        assert_eq!(
            metric_focus.series_count_by_focus_label_value.as_deref(),
            Some(metric_focus.series_count_by_metric_name.as_slice())
        );
        let absent = merge(Some("missing"), 10, &shards);
        assert_eq!(absent.series_count_by_focus_label_value, Some(vec![]));
    }

    /// A shard's census goes on the wire whole, in index order.
    #[test]
    fn a_census_converts_to_a_response_whole() {
        let local = LabelCensus {
            series_count: 2,
            labels: vec![crate::series::index::LabelValues {
                name: "host".to_string(),
                values: vec![("a".to_string(), 1), ("b".to_string(), 1)],
            }],
        };
        assert_eq!(
            StatsResponse::from(local),
            census(2, &[("host", &[("a", 1), ("b", 1)])])
        );
    }

    #[test]
    fn a_share_that_does_not_decode_fails_the_merge() {
        let mut command = LabelStatsFanoutCommand::default();
        let good = LabelStatsShare::counted(census(1, &[("host", &[("a", 1)])]));
        command.on_response(good, &target()).unwrap();
        // A length-delimited field that runs past the end.
        command
            .on_response(LabelStatsShare::Wire(vec![0x12, 0x7f, 0x01]), &target())
            .unwrap();
        assert!(command.merged_stats().is_err());
    }

    /// The merge leaves the main thread by the size of every share together, whether they were
    /// counted here or received.
    #[test]
    fn large_shares_are_merged_off_the_main_thread() {
        let share = |pairs: usize| {
            let names: Vec<String> = (0..pairs).map(|i| format!("host-{i:020}")).collect();
            let values: Vec<(&str, u64)> = names.iter().map(|name| (name.as_str(), 1)).collect();
            LabelStatsShare::counted(census(pairs as u64, &[("host", &values)]))
        };
        let off_main = |shares: Vec<LabelStatsShare>| {
            let mut command = LabelStatsFanoutCommand::default();
            for share in shares {
                command.on_response(share, &target()).unwrap();
            }
            command.should_reply_off_main_thread()
        };
        assert!(!off_main(vec![]));
        assert!(!off_main(vec![share(100), received(&share(100))]));
        assert!(off_main(vec![share(300)]));
        assert!(off_main(vec![received(&share(300))]));
        assert!(off_main(vec![share(150), received(&share(150))]));

        // A few pairs with long values are as much to merge as many short ones.
        let long = "x".repeat(MERGE_INLINE_BYTES);
        let long = LabelStatsShare::counted(census(1, &[("host", &[(&long, 1)])]));
        assert!(off_main(vec![received(&long)]));
        assert!(off_main(vec![long]));
    }
}
