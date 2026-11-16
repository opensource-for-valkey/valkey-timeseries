mod blocked_client;
mod cluster_map;
mod cluster_rpc;
mod fanout_client_command;
mod fanout_command;
mod fanout_context;
mod fanout_error;
mod fanout_message;
mod registry;
pub mod serialization;
mod utils;
mod workers;

use crate::common::logging::{log_debug, log_notice, log_warning};
use crate::common::metrics::clustermap as metrics;
use crate::common::sync::lock;
use crate::common::time::current_time_millis;
use crate::config::CLUSTER_MAP_EXPIRATION_MS;
use ahash::HashSet;
use arc_swap::{ArcSwap, Guard};
use metered::Counter;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use valkey_module::Context;

use super::fanout::cluster_rpc::register_cluster_message_handlers;
pub use cluster_rpc::get_cluster_command_timeout;
pub(crate) use cluster_rpc::{
    inflight_request_count, inflight_requests, peer_request_count, peer_requests,
};
pub use fanout_client_command::*;
pub use fanout_command::*;
pub use fanout_context::FanoutContext;
pub use fanout_error::*;
pub use utils::*;
pub(crate) use workers::{reply_lane_stats, request_lane_stats};

pub(crate) use cluster_map::CURRENT_NODE_ID;
pub(crate) use cluster_map::NUM_SLOTS;
pub use cluster_map::{ClusterMap, ClusterNodesSource, FanoutTarget, NodeInfo};
#[cfg(test)]
pub(crate) use cluster_map::{NodeRole, SocketAddress};
pub use registry::register_fanout_operation;
pub(crate) use workers::hold_request_lane;

pub(crate) fn init_fanout(ctx: &Context) {
    if !is_clustered(ctx) {
        return;
    }
    register_cluster_message_handlers(ctx);
}

static CLUSTER_MAP: LazyLock<ArcSwap<ClusterMap>> =
    LazyLock::new(|| ArcSwap::from_pointee(ClusterMap::default()));

/// Set when a peer rejects one of our requests with a cluster-map mismatch.
/// The next target-selection or map access treats the local map as needing a
/// refresh, so the following fanout is built from up-to-date topology.
static CLUSTER_MAP_STALE: AtomicBool = AtomicBool::new(false);

/// Upper bound on the adaptive refresh interval. Replica membership and node
/// health changes alter neither the slot fingerprint (so no peer ever rejects
/// with a mismatch) nor, on remote nodes, any local event. The only thing that
/// notices them is the lazy refresh a fanout triggers once the map expires, so
/// the backoff must stay bounded.
const CLUSTER_MAP_BACKOFF_CAP_MS: u64 = 5_000;

/// Current adaptive refresh interval in ms. Starts at (and resets to) the
/// configured expiration, and doubles up to [`CLUSTER_MAP_BACKOFF_CAP_MS`]
/// each time a refresh confirms the topology is unchanged, so a stable
/// cluster converges to one `CLUSTER NODES` call per cap interval while
/// topology churn is re-checked at the configured floor.
static CLUSTER_MAP_REFRESH_INTERVAL_MS: AtomicU64 = AtomicU64::new(0);

/// When a refresh last built the cluster map or confirmed it unchanged, in ms since the epoch;
/// 0 before the first. Reported as `clustermap_age_seconds`: the map's expiry can't stand in for
/// it, because the expiry's TTL is adaptive.
static CLUSTER_MAP_VERIFIED_AT_MS: AtomicI64 = AtomicI64::new(0);

/// The current adaptive refresh interval, in ms (0 until the first refresh).
pub(crate) fn cluster_map_refresh_interval_ms() -> u64 {
    CLUSTER_MAP_REFRESH_INTERVAL_MS.load(Ordering::Relaxed)
}

/// How long since a refresh last built the cluster map or confirmed it unchanged; `None` before
/// the first.
pub(crate) fn cluster_map_age() -> Option<Duration> {
    let verified_at = CLUSTER_MAP_VERIFIED_AT_MS.load(Ordering::Relaxed);
    (verified_at > 0).then(|| {
        Duration::from_millis(current_time_millis().saturating_sub(verified_at).max(0) as u64)
    })
}

fn mark_cluster_map_verified() {
    CLUSTER_MAP_VERIFIED_AT_MS.store(current_time_millis(), Ordering::Relaxed);
}

/// Double the adaptive refresh interval and return the new value, clamped to
/// [configured floor, cap]. Called when a refresh confirmed the topology
/// unchanged. A floor configured above the cap wins: the operator asked for a
/// longer expiration than the backoff would ever produce.
fn grow_refresh_interval() -> u64 {
    let floor = CLUSTER_MAP_EXPIRATION_MS.load(Ordering::Relaxed);
    let cap = CLUSTER_MAP_BACKOFF_CAP_MS.max(floor);
    let current = CLUSTER_MAP_REFRESH_INTERVAL_MS.load(Ordering::Relaxed);
    let next = current.saturating_mul(2).clamp(floor, cap);
    CLUSTER_MAP_REFRESH_INTERVAL_MS.store(next, Ordering::Relaxed);
    next
}

/// Reset the adaptive refresh interval to the configured floor. Called when
/// the topology changed or a rebuild failed, so the next quiet period starts
/// backing off from scratch.
fn reset_refresh_interval() {
    let floor = CLUSTER_MAP_EXPIRATION_MS.load(Ordering::Relaxed);
    CLUSTER_MAP_REFRESH_INTERVAL_MS.store(floor, Ordering::Relaxed);
}

pub fn get_cluster_map() -> Guard<Arc<ClusterMap>> {
    CLUSTER_MAP.load()
}

/// Mark the local cluster map as stale so it is rebuilt on next use.
pub fn mark_cluster_map_stale() {
    metrics::STALE_MARKS.incr();
    CLUSTER_MAP_STALE.store(true, Ordering::Release);
}

/// Changes to which slots this node serves reads for, counted: see
/// [`slot_ownership_generation`].
static SLOT_OWNERSHIP_GENERATION: AtomicU64 = AtomicU64::new(0);

/// Record that the slots this node serves reads for just changed — an atomic slot migration
/// completed or aborted here — and mark the cluster map stale with it.
///
/// Called on the main thread, inside the same GIL hold as the change itself (the source's
/// deletion of the exported keys, the destination's publication of the imported series), so a
/// read that saw any part of the change sees the new generation afterwards.
pub fn slot_ownership_changed() {
    SLOT_OWNERSHIP_GENERATION.fetch_add(1, Ordering::AcqRel);
    mark_cluster_map_stale();
}

/// How many times this node's slot ownership has changed. A fan-out read takes it before it
/// starts and compares it once it has read everything ([`ownership_changed_since`]): the
/// fingerprint check catches a change that came before a request arrived, but a read that
/// releases the lock between batches can straddle one, and would then answer for a slot it
/// only partly read — or, on the destination, for none of a slot the source no longer holds.
pub(crate) fn slot_ownership_generation() -> u64 {
    SLOT_OWNERSHIP_GENERATION.load(Ordering::Acquire)
}

/// Whether slot ownership changed since `generation` was taken: the read is then refused as
/// a topology change (`ErrorKind::ClusterMapMismatch`), which the requester retries, rather
/// than answered with a partial view.
pub(crate) fn ownership_changed_since(generation: u64) -> bool {
    slot_ownership_generation() != generation
}

fn take_cluster_map_stale() -> bool {
    CLUSTER_MAP_STALE.swap(false, Ordering::AcqRel)
}

/// Get the set of target nodes for a fanout, together with the cluster-map
/// fingerprint of the *same* snapshot the targets were chosen from. If the
/// local cluster map is stale, rebuild it first. The returned fingerprint is
/// used to detect topology changes on remote nodes, which may reject requests
/// with a mismatch error. The caller should mark the local map as stale when
/// that happens, so the next fanout is built from up-to-date topology.
pub fn get_fanout_targets(ctx: &Context, mode: FanoutTarget) -> (Arc<HashSet<NodeInfo>>, u64) {
    let current_map = CLUSTER_MAP.load();
    // Check if we need to refresh. A stale flag is set when a peer rejected one
    // of our requests due to a topology mismatch.
    let stale = take_cluster_map_stale();
    if !needs_refresh(&current_map, stale) {
        return (
            current_map.get_targets(mode),
            current_map.cluster_slots_fingerprint(),
        );
    }
    drop(current_map);
    // Take targets and fingerprint from the snapshot the refresh produced, not a reload.
    let map = refresh_after_trigger(ctx, stale);
    (map.get_targets(mode), map.cluster_slots_fingerprint())
}

/// Whether the published map must be rebuilt before use: it expired, or a peer
/// rejected one of our requests with a fingerprint mismatch (`stale`).
///
/// An inconsistent map is deliberately *not* a trigger. It is rebuilt when it
/// expires, like any other, and its expiry never backs off; rebuilding it on
/// every use made each fanout pay a `CLUSTER NODES` call and parse for as long
/// as the view stayed inconsistent (a node in handshake, a transient slot gap).
fn needs_refresh(map: &ClusterMap, stale: bool) -> bool {
    stale || map.is_expired()
}

/// Refresh because [`needs_refresh`] said so, and return the map to use. A
/// stale mark this caller consumed is put back when the refresh fails, so the
/// invalidation is not lost with it.
fn refresh_after_trigger(ctx: &impl ClusterNodesSource, stale: bool) -> Arc<ClusterMap> {
    refresh_cluster_map(ctx).into_map().unwrap_or_else(|| {
        if stale {
            CLUSTER_MAP_STALE.store(true, Ordering::Release);
        }
        CLUSTER_MAP.load_full()
    })
}

/// What [`refresh_cluster_map`] did with the map it built, carrying the exact snapshot the
/// refresh published or kept, so callers never pair the outcome with a later, possibly
/// concurrently swapped, map.
#[derive(Debug, Clone)]
pub enum ClusterMapRefresh {
    /// The topology changed (or a map was inconsistent): this new map was published.
    Changed(Arc<ClusterMap>),
    /// The topology was unchanged: this published map was kept, its expiry extended.
    Unchanged(Arc<ClusterMap>),
    /// A concurrent refresh had already published or confirmed a map from a newer
    /// `CLUSTER NODES` observation; that map was kept and is carried here. This refresh
    /// changed nothing, not even the refresh interval.
    Superseded(Arc<ClusterMap>),
    /// `CLUSTER NODES` gave no usable reply: the previous map stays in place.
    Failed,
}

impl ClusterMapRefresh {
    /// The snapshot this refresh published or kept; `None` when it failed.
    pub fn into_map(self) -> Option<Arc<ClusterMap>> {
        match self {
            Self::Changed(map) | Self::Unchanged(map) | Self::Superseded(map) => Some(map),
            Self::Failed => None,
        }
    }
}

// Refresh the cluster map by creating a new one from the current cluster state.
// When the rebuild shows the topology is unchanged, the published map is kept
// and its expiration extended instead of swapping in an identical copy: this
// preserves the lazily-computed target caches and the allocations shared by
// in-flight readers. If building the new map fails, the previous map is kept
// in place and a warning is logged so subsequent calls will retry the refresh.
//
// Refreshes may run concurrently (the main thread and the peer-request
// workers), and a slow one can finish after a faster, newer one. What a
// refresh does with its map is therefore decided against the observation the
// published map stands for (see `publish_observation`): a refresh that
// observed earlier changes nothing, not even the refresh interval.
//
// `ctx` is a `Context` on the main thread or a `DetachedContext` on a worker;
// the latter holds the GIL only for the `CLUSTER NODES` call (see
// `ClusterNodesSource`).
pub fn refresh_cluster_map(ctx: &impl ClusterNodesSource) -> ClusterMapRefresh {
    log_debug("Refreshing cluster map...");
    metrics::REFRESHES.incr();
    let Some(new_map) = ClusterMap::create(ctx) else {
        metrics::REFRESH_FAILURES.incr();
        reset_refresh_interval();
        log_warning("Failed to build cluster map; keeping the previous map and retrying later");
        return ClusterMapRefresh::Failed;
    };

    match publish_observation(new_map) {
        Publication::Confirmed(map) => {
            mark_cluster_map_verified();
            // Only a consistent view earns a longer interval; an inconsistent one
            // is re-checked at the configured floor.
            let ttl = if map.is_consistent {
                grow_refresh_interval()
            } else {
                reset_refresh_interval();
                CLUSTER_MAP_EXPIRATION_MS.load(Ordering::Relaxed)
            };
            map.extend_expiration(ttl);
            metrics::REFRESH_UNCHANGED.incr();
            log_debug("Cluster map unchanged; extended expiration");
            ClusterMapRefresh::Unchanged(map)
        }
        Publication::Published(map) => {
            mark_cluster_map_verified();
            reset_refresh_interval();
            metrics::REFRESH_CHANGED.incr();
            log_notice("Cluster map refreshed: topology changed");
            ClusterMapRefresh::Changed(map)
        }
        Publication::Stale(newer) => ClusterMapRefresh::Superseded(newer),
    }
}

/// Serializes every write to [`CLUSTER_MAP`].
///
/// Confirming an unchanged topology raises the published map's observation
/// sequence in place rather than swapping the map (which would drop its target
/// caches), so the sequence check and the write must be one step. An atomic
/// swap compares only the pointer: a refresh that read the sequence before a
/// confirmation raised it could still publish its older view over it.
///
/// Readers never take this. It is held for one sequence check, at most one
/// topology comparison and a store; never take the GIL under it, since the
/// main thread may wait on it while holding the GIL.
static CLUSTER_MAP_PUBLISH: Mutex<()> = Mutex::new(());

/// What [`publish_observation`] did with a newly built map.
enum Publication {
    /// The topology differed: the new map was published.
    Published(Arc<ClusterMap>),
    /// The published map has the same topology. It was kept and now stands for
    /// the new observation; extending its expiry is left to the caller.
    Confirmed(Arc<ClusterMap>),
    /// The published map stands for a later observation, so the new map was
    /// dropped. Carries the published map.
    Stale(Arc<ClusterMap>),
}

/// Publish, confirm or drop `new_map` against the published map, by
/// observation order first and topology second.
fn publish_observation(new_map: ClusterMap) -> Publication {
    let _publishing = lock(&CLUSTER_MAP_PUBLISH);
    let current = CLUSTER_MAP.load_full();
    if current.observed_seq() >= new_map.observed_seq() {
        return Publication::Stale(current);
    }
    if new_map.is_consistent == current.is_consistent && new_map.same_topology(&current) {
        current.confirm_observation(new_map.observed_seq());
        return Publication::Confirmed(current);
    }
    let published = Arc::new(new_map);
    CLUSTER_MAP.store(Arc::clone(&published));
    Publication::Published(published)
}

/// The map to use now, and whether this call rebuilt it (so it reflects a
/// `CLUSTER NODES` observation taken just now).
pub fn current_or_refreshed_cluster_map(ctx: &impl ClusterNodesSource) -> (Arc<ClusterMap>, bool) {
    let current_map = get_cluster_map();
    let stale = take_cluster_map_stale();
    if !needs_refresh(&current_map, stale) {
        return (current_map.clone(), false);
    }
    drop(current_map);
    (refresh_after_trigger(ctx, stale), true)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONE_SHARD: &str = "1111111111111111111111111111111111111111 127.0.0.1:7001@17001 myself,master - 0 0 1 connected 0-16383\n";
    const SLOT_GAP: &str = "1111111111111111111111111111111111111111 127.0.0.1:7001@17001 myself,master - 0 0 1 connected 0-100\n";

    fn observed(text: &str, observed_seq: u64) -> ClusterMap {
        let me = cluster_map::NodeId::from_bytes(&text.as_bytes()[..40]);
        ClusterMap::from_cluster_nodes(text, &me).with_observed_seq(observed_seq)
    }

    fn map(text: &str, observed_seq: u64) -> Arc<ClusterMap> {
        Arc::new(observed(text, observed_seq))
    }

    fn kept(publication: Publication, expected: &Arc<ClusterMap>) -> bool {
        matches!(publication, Publication::Stale(map) if Arc::ptr_eq(&map, expected))
    }

    /// A refresh that observed the topology earlier must not replace a map
    /// standing for a later observation, whatever order they finish in, and a
    /// later observation that only confirms the published topology counts.
    /// The only test that touches the published map.
    #[test]
    fn test_publication_follows_observation_order() {
        // Near the top of the range, so anything published before is older.
        let base = u64::MAX - 10;
        let Publication::Published(one_shard) = publish_observation(observed(ONE_SHARD, base))
        else {
            panic!("a newer, different topology must be published");
        };
        assert!(kept(
            publish_observation(observed(SLOT_GAP, base - 1)),
            &one_shard
        ));

        // A slow refresh observes a slot gap; a faster, later one then finds
        // the published topology unchanged and keeps that map.
        let slow = observed(SLOT_GAP, base + 1);
        let Publication::Confirmed(confirmed) = publish_observation(observed(ONE_SHARD, base + 2))
        else {
            panic!("the same topology must be confirmed");
        };
        assert!(Arc::ptr_eq(&confirmed, &one_shard));
        assert_eq!(one_shard.observed_seq(), base + 2);

        // The slow refresh finishes last: its older view must not replace the
        // map the later observation confirmed.
        assert!(kept(publish_observation(slow), &one_shard));
        assert!(Arc::ptr_eq(&CLUSTER_MAP.load_full(), &one_shard));

        let Publication::Published(gap) = publish_observation(observed(SLOT_GAP, base + 3)) else {
            panic!("a newer, different topology must be published");
        };
        assert!(Arc::ptr_eq(&CLUSTER_MAP.load_full(), &gap));
    }

    #[test]
    fn test_inconsistent_map_is_not_rebuilt_before_it_expires() {
        let inconsistent = map(SLOT_GAP, 1);
        assert!(!inconsistent.is_consistent);
        assert!(!needs_refresh(&inconsistent, false));
        assert!(needs_refresh(&inconsistent, true));
        inconsistent.extend_expiration(0);
        assert!(needs_refresh(&inconsistent, false));
    }

    /// The whole grow/reset lifecycle in one test: the interval is a
    /// process-wide static, so splitting this across tests would race under
    /// the parallel test runner.
    #[test]
    fn test_adaptive_refresh_interval_backoff() {
        let floor = CLUSTER_MAP_EXPIRATION_MS.load(Ordering::Relaxed);
        assert!(floor > 0 && floor * 2 < CLUSTER_MAP_BACKOFF_CAP_MS);

        // Cold start: the static begins at 0, so the first grow lands on the floor.
        CLUSTER_MAP_REFRESH_INTERVAL_MS.store(0, Ordering::Relaxed);
        assert_eq!(grow_refresh_interval(), floor);

        // Doubles per unchanged refresh, then saturates at the cap.
        assert_eq!(grow_refresh_interval(), floor * 2);
        assert_eq!(grow_refresh_interval(), floor * 4);
        let mut prev = floor * 4;
        loop {
            let next = grow_refresh_interval();
            assert!(next <= CLUSTER_MAP_BACKOFF_CAP_MS);
            if next == prev {
                break;
            }
            assert!(next > prev);
            prev = next;
        }
        assert_eq!(prev, CLUSTER_MAP_BACKOFF_CAP_MS);

        // A topology change or build failure resets to the floor.
        reset_refresh_interval();
        assert_eq!(
            CLUSTER_MAP_REFRESH_INTERVAL_MS.load(Ordering::Relaxed),
            floor
        );
        assert_eq!(grow_refresh_interval(), floor * 2);
    }
}
