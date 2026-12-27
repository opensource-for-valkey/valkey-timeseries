use super::fanout_codec::filters::parse_selectors;
use super::fanout_codec::generated::{LabelTotalsRequest, LabelTotalsResponse};
use crate::commands::command_parser::LabelStatsOptions;
use crate::commands::ts_labelstats::reply_with_label_totals;
use crate::commands::utils::get_multi_command_targets;
use crate::common::acl::check_metadata_permissions;
use crate::common::replies::ReplyContext;
use crate::fanout::{
    FanoutClientCommand, FanoutCommandResult, FanoutContext, FanoutTarget, NodeInfo,
};
use crate::labels::filters::SelectorList;
use crate::series::index::{LabelScan, LabelTotals, PAIR_SKETCH_LG_K, read_db_index};
use ahash::AHashSet;
use datasketches::cpc::{CpcSketch, CpcUnion, CpcWrapper};
use valkey_module::{Context, Status, ValkeyResult};

/// `TS.LABELSTATS TOTALS` across a cluster. Each shard sends its exact counts, its label names
/// and a CPC sketch of its label-value pairs; the coordinator unions the names and the sketches.
/// A pair on several shards counts once in the union, so the pair total is an estimate, bounded
/// by the shards' exact counts: at least the largest, at most their sum.
pub struct LabelTotalsFanoutCommand {
    options: LabelStatsOptions,
    /// The caller may not read every key: report the series count alone.
    series_only: bool,
    series_count: u64,
    label_names: AHashSet<String>,
    pairs: CpcUnion,
    /// The largest and the summed shard pair counts: the bounds of the distinct pair total.
    max_pairs: u64,
    sum_pairs: u64,
}

impl LabelTotalsFanoutCommand {
    pub fn new(options: LabelStatsOptions, series_only: bool) -> Self {
        Self {
            options,
            series_only,
            series_count: 0,
            label_names: AHashSet::new(),
            pairs: CpcUnion::new(PAIR_SKETCH_LG_K)
                .expect("PAIR_SKETCH_LG_K is within the CPC range"),
            max_pairs: 0,
            sum_pairs: 0,
        }
    }

    /// Series, label names, label-value pairs, and whether the pair total is an estimate.
    fn merged_totals(&self) -> (u64, u64, u64, bool) {
        let (lower, upper) = (self.max_pairs, self.sum_pairs);
        let estimate = self.pairs.to_sketch().estimate().round() as u64;
        (
            self.series_count,
            self.label_names.len() as u64,
            estimate.clamp(lower, upper),
            lower < upper,
        )
    }
}

impl Default for LabelTotalsFanoutCommand {
    fn default() -> Self {
        Self::new(
            LabelStatsOptions {
                totals: true,
                ..Default::default()
            },
            false,
        )
    }
}

/// The most coupons a sketch at [`PAIR_SKETCH_LG_K`] can hold: one bit per row and column of
/// its K × 64 matrix.
const MAX_PAIR_SKETCH_COUPONS: u32 = 64 << PAIR_SKETCH_LG_K;

/// Decodes a shard's pair sketch, refusing one this node did not build the same way. The
/// header is checked before decoding: the decoder sizes its buffers from the header's counts,
/// so a forged `lg_k` or coupon count would otherwise allocate up to gigabytes.
fn decode_pair_sketch(bytes: &[u8]) -> Result<CpcSketch, String> {
    let header = CpcWrapper::new(bytes).map_err(|e| e.to_string())?;
    if header.lg_k() != PAIR_SKETCH_LG_K {
        return Err(format!(
            "lg_k {} where {PAIR_SKETCH_LG_K} was expected",
            header.lg_k()
        ));
    }
    // Serialized CPC header (Apache DataSketches format): flags at byte 5; with a table or a
    // window, the coupon count at byte 8, and with both, the table's entry count at byte 12.
    let flags = bytes[5];
    let (has_table, has_window) = (flags & (1 << 3) != 0, flags & (1 << 4) != 0);
    let read_u32 = |at: usize| {
        bytes
            .get(at..at + 4)
            .map(|b| u32::from_le_bytes(b.try_into().unwrap()))
    };
    if has_table || has_window {
        let coupons = read_u32(8).ok_or("truncated header")?;
        if coupons > MAX_PAIR_SKETCH_COUPONS {
            return Err(format!("{coupons} coupons"));
        }
        if has_table && has_window {
            let entries = read_u32(12).ok_or("truncated header")?;
            if entries > coupons {
                return Err(format!("{entries} table entries for {coupons} coupons"));
            }
        }
    }
    CpcSketch::deserialize(bytes).map_err(|e| e.to_string())
}

crate::fanout::fanout_operation!(LABEL_TOTALS_FANOUT, LabelTotalsFanoutCommand);

impl FanoutClientCommand for LabelTotalsFanoutCommand {
    type Request = LabelTotalsRequest;
    type Response = LabelTotalsResponse;
    type Filter = SelectorList;

    fn name() -> &'static str {
        "cmd:label_totals"
    }

    fn filter(&self) -> SelectorList {
        self.options.filters.clone()
    }

    fn parse_filter(req: &Self::Request) -> ValkeyResult<SelectorList> {
        parse_selectors(&req.filters)
    }

    fn get_local_response(
        ctx: &FanoutContext,
        req: LabelTotalsRequest,
        matchers: SelectorList,
    ) -> ValkeyResult<LabelTotalsResponse> {
        let series_only = req.series_only && matchers.is_empty();
        {
            // Locking selects the request's database and checks the caller may use it (its
            // `db=` rules) on this node, so it runs for every request. A request whose
            // requester gave up while this share waited for the lock stops here.
            let ctx = ctx.lock_unexpired()?;
            // The coordinator checked its own node; each shard enforces its own ACL rules.
            if !series_only {
                check_metadata_permissions(&ctx)?;
            }
        }
        let index = read_db_index(ctx.db());
        if series_only {
            return Ok(LabelTotalsResponse {
                series_count: index.count() as u64,
                ..Default::default()
            });
        }
        let totals = index.label_totals_by_selectors(
            &matchers,
            true,
            LabelScan::Background(&|| ctx.expired()),
        )?;
        Ok(totals.into())
    }

    fn generate_request(&self) -> LabelTotalsRequest {
        LabelTotalsRequest {
            filters: self.options.filters.texts().to_vec(),
            series_only: self.series_only,
        }
    }

    fn get_targets(&self, ctx: &Context) -> FanoutTarget {
        get_multi_command_targets(ctx, &self.options.tags)
    }

    fn on_response(&mut self, resp: Self::Response, _target: &NodeInfo) -> FanoutCommandResult {
        self.series_count = self.series_count.saturating_add(resp.series_count);
        if self.series_only {
            return Ok(());
        }
        let sketch = decode_pair_sketch(&resp.pairs_sketch)
            .map_err(|e| format!("TSDB: invalid label totals sketch from shard: {e}"))?;
        self.pairs
            .update(&sketch)
            .map_err(|e| format!("TSDB: invalid label totals sketch from shard: {e}"))?;
        self.label_names.extend(resp.label_names);
        self.max_pairs = self.max_pairs.max(resp.pair_count);
        self.sum_pairs = self.sum_pairs.saturating_add(resp.pair_count);
        Ok(())
    }

    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        if self.series_only {
            reply_with_label_totals(ctx, self.series_count, None, false);
            return Status::Ok;
        }
        let (series, labels, pairs, approximate) = self.merged_totals();
        reply_with_label_totals(ctx, series, Some((labels, pairs)), approximate);
        Status::Ok
    }
}

impl From<LabelTotals> for LabelTotalsResponse {
    fn from(totals: LabelTotals) -> Self {
        LabelTotalsResponse {
            series_count: totals.series_count,
            label_names: totals.label_names,
            pair_count: totals.pair_count,
            pairs_sketch: totals.pairs.map(|s| s.serialize()).unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fanout::{NodeHealth, NodeRole, SocketAddress};
    use crate::series::index::{new_pair_sketch, sketch_pair};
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

    /// A shard's reply carrying `pairs`, each a `name=value` key.
    fn shard(series_count: u64, names: &[&str], pairs: &[String]) -> LabelTotalsResponse {
        let mut sketch = new_pair_sketch();
        for pair in pairs {
            sketch_pair(&mut sketch, pair);
        }
        LabelTotalsResponse {
            series_count,
            label_names: names.iter().map(|n| n.to_string()).collect(),
            pair_count: pairs.len() as u64,
            pairs_sketch: sketch.serialize(),
        }
    }

    fn keys(pairs: &[&str]) -> Vec<String> {
        pairs.iter().map(|p| p.to_string()).collect()
    }

    fn hosts(range: std::ops::Range<u32>) -> Vec<String> {
        range.map(|i| format!("host=h{i}")).collect()
    }

    fn merge(shards: &[LabelTotalsResponse]) -> (u64, u64, u64, bool) {
        let mut command = LabelTotalsFanoutCommand::default();
        for shard in shards {
            command.on_response(shard.clone(), &target()).unwrap();
        }
        command.merged_totals()
    }

    fn refusal(response: LabelTotalsResponse) -> String {
        let mut command = LabelTotalsFanoutCommand::default();
        command
            .on_response(response, &target())
            .expect_err("the sketch should be refused")
            .to_string()
    }

    #[test]
    fn shared_pairs_count_once() {
        let a = shard(
            3,
            &["env", "host"],
            &keys(&["env=prod", "host=a", "host=b"]),
        );
        let b = shard(2, &["env", "host"], &keys(&["env=prod", "host=c"]));
        assert_eq!(merge(&[a, b]), (5, 2, 4, true));
    }

    #[test]
    fn one_nonempty_shard_is_exact() {
        let a = shard(
            3,
            &["env", "host"],
            &keys(&["env=prod", "host=a", "host=b"]),
        );
        let empty = shard(0, &[], &[]);
        assert_eq!(merge(&[a, empty]), (3, 2, 3, false));
    }

    #[test]
    fn every_shard_empty_is_zero_and_exact() {
        let empty = shard(0, &[], &[]);
        assert_eq!(merge(&[empty.clone(), empty]), (0, 0, 0, false));
    }

    #[test]
    fn estimate_is_clamped_to_shard_counts() {
        // Each shard holds 5,000 pairs of its own and 4,990 the other also holds: the union is
        // 5,010, and an estimate below the larger shard's exact 9,990 must not be reported.
        let a = shard(9_990, &["host"], &hosts(0..9_990));
        let b = shard(9_990, &["host"], &hosts(20..10_010));
        let (_, _, pairs, approximate) = merge(&[a, b]);
        assert!((9_990..=19_980).contains(&pairs), "pairs {pairs}");
        assert!(approximate);

        let a = shard(5_000, &["host"], &hosts(0..5_000));
        let b = shard(5_000, &["host"], &hosts(5_000..10_000));
        let (_, _, pairs, _) = merge(&[a, b]);
        assert!(
            (pairs as f64 - 10_000.0).abs() / 10_000.0 < 0.03,
            "pairs {pairs}"
        );
    }

    #[test]
    fn a_sketch_with_another_lg_k_is_refused() {
        let mut sketch = CpcSketch::new(PAIR_SKETCH_LG_K + 1).unwrap();
        sketch.update("host=a");
        let mut response = shard(1, &["host"], &keys(&["host=a"]));
        response.pairs_sketch = sketch.serialize();
        assert!(refusal(response).contains("lg_k 12"));
    }

    #[test]
    fn a_forged_coupon_count_is_refused_before_decoding() {
        let mut response = shard(3, &["host"], &keys(&["host=a", "host=b", "host=c"]));
        // A sparse sketch: table only, coupon count at byte 8.
        response.pairs_sketch[8..12].copy_from_slice(&200_000u32.to_le_bytes());
        assert!(refusal(response).contains("200000 coupons"));
    }

    #[test]
    fn truncated_sketch_bytes_are_refused() {
        let mut response = shard(500, &["host"], &hosts(0..500));
        let half = response.pairs_sketch.len() / 2;
        response.pairs_sketch.truncate(half);
        refusal(response);
    }

    #[test]
    fn a_shard_sketch_stays_small() {
        let response: LabelTotalsResponse = LabelTotals {
            series_count: 0,
            label_names: vec![],
            pair_count: 0,
            pairs: Some({
                let mut sketch = new_pair_sketch();
                for i in 0..200_000 {
                    sketch_pair(&mut sketch, &format!("uid={i}"));
                }
                sketch
            }),
        }
        .into();
        assert!(
            response.pairs_sketch.len() <= 1_536,
            "{} bytes",
            response.pairs_sketch.len()
        );
    }
}
