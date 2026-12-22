use super::fanout_error::{ErrorKind, FANOUT_BLOCKING_DENIED, FanoutError};
use super::fanout_message::{
    FanoutMessage, FanoutMessageHeader, has_unsupported_features, serialize_request_message,
};
use super::probe_schedule::{
    ProbeConfig, ProbeState, TickPlan, first_wake, plan_tick, probing_for, rearm_after_present,
};
use super::utils::{is_clustered, is_multi_or_lua};
use crate::common::acl::caller_user_name;
use crate::common::context::{get_current_db, set_current_db};
use crate::common::hash::BuildNoHashHasher;
use crate::common::logging::{log_debug, log_error, log_warning};
use crate::common::metrics::clustermap as clustermap_metrics;
use crate::common::metrics::fanout::{self as metrics, WireCounters};
use crate::common::pool::get_pooled_buffer;
use crate::common::sync::lock;
use crate::common::threads::LockGil;
use crate::config::{FANOUT_COMMAND_TIMEOUT, fanout_probe_settings};
use crate::error_consts;
use crate::fanout::cluster_map::{CURRENT_NODE_ID, NodeHealth, NodeId, NodeRole, SocketAddress};
use crate::fanout::fanout_command::FanoutResponseCallback;
use crate::fanout::fanout_context::FanoutContext;
use crate::fanout::registry::{RegisteredOperation, get_fanout_request_handler};
use crate::fanout::serialization::Serializable;
use crate::fanout::workers::PEER_REQUEST_EXECUTOR;
use crate::fanout::{
    FanoutResult, NodeInfo, current_or_refreshed_cluster_map, get_cluster_map,
    mark_cluster_map_stale, refresh_cluster_map,
};
use ahash::HashSet;
use core::time::Duration;
use metered::Counter;
use papaya::HashMap;
use std::collections::HashMap as StdHashMap;
use std::hash::{BuildHasher, RandomState};
use std::net::{IpAddr, Ipv4Addr};
use std::os::raw::{c_char, c_int, c_uchar};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Instant;
use valkey_module::{
    Context, DetachedContext, MODULE_CONTEXT, RedisModuleCtx, Status, VALKEYMODULE_OK, ValkeyError,
    ValkeyModule_RegisterClusterMessageReceiver, ValkeyModule_SendClusterMessage,
    ValkeyModuleClusterMessageReceiver, ValkeyModuleCtx, ValkeyResult,
};

const FANOUT_REQUEST_MESSAGE: u8 = 0x01;
const FANOUT_RESPONSE_MESSAGE: u8 = 0x02;
const FANOUT_ERROR_MESSAGE: u8 = 0x03;
/// The requester has stopped waiting for a request's answer. A node without a receiver for this
/// type drops the message, and its share then ends at its time budget instead.
const FANOUT_CANCEL_MESSAGE: u8 = 0x04;
/// The requester asks whether a peer still tracks one of its requests. A node without a receiver
/// for this type drops the message, and the requester's probe then expires and reports silence.
const FANOUT_PROBE_MESSAGE: u8 = 0x05;
/// A peer's answer to a probe: a payload of exactly one byte, `1` if it still tracks the request
/// and `0` if it does not.
const FANOUT_PROBE_REPLY_MESSAGE: u8 = 0x06;

/// Default buffer size for serializing fanout request messages (header + small protobuf payload).
const FANOUT_RPC_BUFFER_SIZE: usize = 512;
/// Default buffer size for serializing fanout response messages (header + response payload).
const FANOUT_RPC_RESPONSE_BUFFER_SIZE: usize = 1024;

/// A request's `timer_id` when no timer of its own is armed: while its timer's callback runs (the
/// server is consuming that timer, which must never be stopped), and once its timer is stopped.
/// The server never hands out 0 as a timer id.
const NO_TIMER: u64 = 0;

struct InFlightRequest {
    id: u64,
    /// The fanout operation's name, for `TS._DEBUG INFLIGHT`.
    command: &'static str,
    /// The database the request was issued in, which the peers select to serve it.
    db: i32,
    started: Instant,
    /// When the command that issued the request gives up. The request's timer is armed for
    /// the time left to it, so a timer that is re-armed counts toward the same deadline.
    deadline: Instant,
    /// The probe settings snapshotted when the request was created, or `None` when it is never
    /// probed (a write, an interval of 0, or too little time left for a probe to act).
    probing: Option<ProbeConfig>,
    /// How many remote targets the request was sent to.
    remote_targets: usize,
    targets: Arc<HashSet<NodeInfo>>,
    response_handler: FanoutResponseCallback,
    outstanding: AtomicU64,
    /// The request's armed timer, or [`NO_TIMER`]. Read and written only under the GIL: the
    /// atomic is for the shared reference the map hands out, not for ordering.
    timer_id: AtomicU64,
    /// The instant the armed timer was armed for, recorded with `timer_id` (see [`arm`]).
    wake_at: Mutex<Instant>,
    /// Probe state per remote target, filled as targets are probed. A target with no entry has
    /// never been probed: its first probe is due at `started + interval`.
    probes: Mutex<StdHashMap<NodeId, ProbeState>>,
    /// The request has been claimed by the one path that ends it (its timer, an abort, or the
    /// fan-out completing early); every other path leaves it alone.
    timed_out: AtomicBool,
    /// The fanout completed before every remote target answered (a share's error
    /// aborted it); the rest are no longer wanted.
    fanout_done: AtomicBool,
    /// Remote targets that have answered (a response, an error, or a send failure). A target
    /// answers once: anything more from it, or anything from a node that is not a remote
    /// target, is dropped rather than counted.
    responded: Mutex<HashSet<NodeId>>,
    /// Remote targets the request was never sent to: a send failure ended the fan-out before
    /// the send loop reached them. They get no cancel. Empty unless a send failed.
    unsent: Mutex<HashSet<NodeId>>,
}

impl InFlightRequest {
    fn rpc_done(&self) -> Result<u64, u64> {
        // Decrement outstanding only when it's greater than 0 to avoid underflow.
        self.outstanding
            .try_update(Ordering::AcqRel, Ordering::Acquire, |curr| {
                if curr > 0 { Some(curr - 1) } else { None }
            })
    }

    /// Stops the request's armed timer, if it has one, and returns its id if the stop failed.
    /// Reports nothing: a caller that arms a new timer reports the failure after arming it (see
    /// [`Self::cancel_timer`] for one that does not).
    ///
    /// Inside the timer's own callback `timer_id` is [`NO_TIMER`], so this never stops the
    /// firing timer, which the server is consuming: stopping it there double-frees its data
    /// (see [`on_request_timeout`]).
    fn stop_current_timer(&self, host: &impl RpcHost) -> Option<u64> {
        let id = self.timer_id.swap(NO_TIMER, Ordering::Relaxed);
        if id == NO_TIMER || host.stop_timer(id) {
            return None;
        }
        Some(id)
    }

    /// Stops the request's armed timer for good, on a path that ends the request. A failed stop
    /// means a timer the request believed armed was not: under the GIL that cannot happen, so it
    /// is reported at once.
    fn cancel_timer(&self, host: &impl RpcHost) {
        if let Some(id) = self.stop_current_timer(host) {
            host.report_stop_failure(id);
        }
    }

    fn get_target_node_opt(&self, sender_id: *const c_char) -> Option<&NodeInfo> {
        let sender = node_id_of(sender_id);
        self.targets.get(&sender)
    }

    /// Delivers one remote target's answer to the fan-out. Returns whether it was accepted, i.e.
    /// whether it counts toward completing the request.
    ///
    /// Only the first answer from each remote target counts. A message from a node that is not
    /// a remote target, or a second one from a target that already answered, used to be
    /// delivered too — the former as a `Custom` error — and so counted as a shard's reply in both
    /// this request's and the fan-out's bookkeeping, completing the fan-out while real shards
    /// were still outstanding.
    fn handle_response(&self, resp: FanoutResult<&[u8]>, sender_id: *const c_char) -> bool {
        let sender = node_id_of(sender_id);
        let Some(target_node) = self
            .get_target_node_opt(sender_id)
            .filter(|node| !node.is_local())
        else {
            metrics::FANOUT_IGNORED_UNKNOWN_SENDER.incr();
            log_debug(format!(
                "cluster rpc: ignoring response for request {} from unknown sender {sender}",
                self.id
            ));
            return false;
        };
        if !lock(&self.responded).insert(sender) {
            metrics::FANOUT_IGNORED_DUPLICATE.incr();
            log_debug(format!(
                "cluster rpc: ignoring duplicate response for request {} from {sender}",
                self.id
            ));
            return false;
        }

        // The handler runs the command's own `deserialize` and `on_response`. A
        // panic there must not unwind into the server: it fails this share instead.
        let handled = panic::catch_unwind(AssertUnwindSafe(|| {
            (self.response_handler)(resp, target_node)
        }));
        let still_waiting = handled.unwrap_or_else(|_| {
            log_error(format!(
                "cluster rpc: processing the answer to {} request {} from {sender} panicked",
                self.command, self.id
            ));
            let err = FanoutError::custom("failed to process the node's answer");
            (self.response_handler)(Err(err), target_node)
        });
        if !still_waiting {
            self.fanout_done.store(true, Ordering::Relaxed);
        }
        true
    }

    /// Deliver the fanout deadline to the response handler.
    ///
    /// Bypasses the sender lookup in [`Self::handle_response`]: the timeout has no
    /// sender, and attributing it to the local node turned it into an
    /// "unknown sender" `Custom` error whenever the local node was not itself a
    /// target (random/replica routing, a READONLY replica coordinator, a HASHTAG
    /// owned by another shard) — which counted as one shard error instead of
    /// ending the fanout, so the client got a generic error or waited out the
    /// blocked-client timeout. A timeout ends the whole fanout regardless of the
    /// node it is reported against.
    fn deliver_timeout(&self) {
        let err = FanoutError::timeout_waiting_for(&self.silent_targets());
        self.deliver_error(err, &placeholder_node());
    }

    /// Hands `err`, reported against `target`, straight to the response handler, on a path that
    /// ends the request. Bypasses [`Self::handle_response`]: the error is not `target`'s answer,
    /// so it never enters `responded` nor counts toward `outstanding`. A panic in the handler is
    /// logged and contained, so the caller always goes on to clean the request up.
    fn deliver_error(&self, err: FanoutError, target: &NodeInfo) {
        let handled = panic::catch_unwind(AssertUnwindSafe(|| {
            (self.response_handler)(Err(err), target)
        }));
        if handled.is_err() {
            log_error(format!(
                "cluster rpc: ending {} request {} panicked in its response handler",
                self.command, self.id
            ));
        }
    }

    /// The remote targets that were sent the request and have not answered: the ones a cancel
    /// is for.
    fn cancel_targets(&self) -> Vec<NodeId> {
        let answered = lock(&self.responded);
        let unsent = lock(&self.unsent);
        self.targets
            .iter()
            .filter(|node| {
                !node.is_local() && !answered.contains(&node.id) && !unsent.contains(&node.id)
            })
            .map(|node| node.id)
            .collect()
    }

    /// The targets a tick probes or finds silent: remote, not answered and sent the request.
    /// This walks every target, so only the timer's tick calls it, never a probe reply.
    fn eligible_targets(&self) -> Vec<NodeId> {
        #[cfg(test)]
        ELIGIBLE_SCANS.with(|scans| scans.set(scans.get() + 1));
        self.cancel_targets()
    }

    /// The target with id `id`, which the caller took from this request's own targets. The
    /// stand-in is unreachable, and only keeps a broken caller from leaving the request behind.
    fn target_node(&self, id: &NodeId) -> NodeInfo {
        self.targets.get(id).copied().unwrap_or_else(|| {
            log_error(format!(
                "cluster rpc: request {}: node {id} is not one of its targets; reporting a placeholder node",
                self.id
            ));
            placeholder_node()
        })
    }

    /// The addresses of the remote targets that have not answered, sorted.
    fn silent_targets(&self) -> Vec<String> {
        let answered = lock(&self.responded);
        let mut silent: Vec<String> = self
            .targets
            .iter()
            .filter(|node| !node.is_local() && !answered.contains(&node.id))
            .map(|node| node.socket_address.to_string())
            .collect();
        silent.sort_unstable();
        silent
    }
}

/// The node id behind a sender pointer. Every such pointer in this module is
/// either a cluster-message receiver's `sender_id` argument, which the server
/// guarantees is null or a 40-byte hex id for the duration of the callback, or
/// [`NodeId::raw_ptr`] of an id we hold.
fn node_id_of(sender_id: *const c_char) -> NodeId {
    // SAFETY: see above.
    unsafe { NodeId::from_raw(sender_id) }
}

/// Stand-in target for a callback that has no real sender (an unknown sender, or
/// the fanout deadline).
fn placeholder_node() -> NodeInfo {
    NodeInfo {
        id: Default::default(),
        shard_id: Default::default(),
        socket_address: SocketAddress {
            port: 0,
            primary_endpoint: IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)),
        },
        role: NodeRole::Primary,
        location: Default::default(),
        health: NodeHealth::Healthy,
    }
}

/// The server calls a request's lifecycle makes: its timer and its messages. Production code
/// goes through [`ContextHost`]; tests substitute a fake that records the calls in order.
pub(super) trait RpcHost {
    /// Stops timer `id`. `false`: there is no such timer.
    fn stop_timer(&self, id: u64) -> bool;
    /// Arms a timer that runs [`on_request_timeout`] for `request_id` after `period`, and
    /// returns its id.
    fn arm_timer(&self, period: Duration, request_id: u64) -> u64;
    /// Sends `payload` to `to` in a message of `msg_type` for `request_id`. `false`: the bus
    /// refused it. An empty `to` is refused: a message to no node would go to every node.
    fn send(&self, msg_type: u8, request_id: u64, to: &NodeId, payload: &[u8]) -> bool;
    /// Records that timer `id` could not be stopped though the request believed it armed.
    fn report_stop_failure(&self, id: u64);
}

/// The server, through the context of the callback or command at hand.
struct ContextHost<'a>(&'a Context);

impl RpcHost for ContextHost<'_> {
    /// `stop_timer::<u64>` reclaims the callback data with `u64`'s layout. That is exact because
    /// [`Self::arm_timer`] creates every request timer with a fn item (a ZST) as the callback,
    /// so the wrapper's `CallbackData` is one `u64`; a closure with captures would make this
    /// free with the wrong layout.
    fn stop_timer(&self, id: u64) -> bool {
        self.0.stop_timer::<u64>(id).is_ok()
    }

    fn arm_timer(&self, period: Duration, request_id: u64) -> u64 {
        self.0.create_timer(period, on_request_timeout, request_id)
    }

    fn send(&self, msg_type: u8, request_id: u64, to: &NodeId, payload: &[u8]) -> bool {
        // A send to no node would go to every node on the bus.
        if to.is_empty() {
            return false;
        }
        send_message_internal(self.0, msg_type, request_id, 0, to.raw_ptr(), "", payload)
            == Status::Ok
    }

    fn report_stop_failure(&self, id: u64) {
        metrics::FANOUT_TIMER_STOP_FAILURES.incr();
        log_warning(format!(
            "cluster rpc: request timer {id} could not be stopped though it was believed armed"
        ));
    }
}

type InFlightRequestMap = HashMap<u64, InFlightRequest, BuildNoHashHasher<u64>>;

static INFLIGHT_REQUESTS: LazyLock<InFlightRequestMap> = LazyLock::new(InFlightRequestMap::default);

/// How many fanout RPCs have remote shares outstanding (`fanout_inflight`). A sum of the map's
/// striped counters, with no guard and without creating the map (zero before the first RPC):
/// `INFO` reads it into a crash report, possibly on a thread that faulted while creating it.
pub(crate) fn inflight_request_count() -> usize {
    LazyLock::get(&INFLIGHT_REQUESTS).map_or(0, |requests| requests.len())
}

/// One in-flight fanout RPC, as `TS._DEBUG INFLIGHT` reports it.
pub(crate) struct InflightSummary {
    pub id: u64,
    pub command: &'static str,
    pub db: i32,
    pub age: Duration,
    pub remote_targets: usize,
    pub outstanding: u64,
}

/// The fanout RPCs with remote shares outstanding, oldest first. A fanout whose only target is
/// this node has no RPC and does not appear; nor does one whose timer has fired, since it is
/// removed then.
pub(crate) fn inflight_requests() -> Vec<InflightSummary> {
    let mut requests: Vec<_> = INFLIGHT_REQUESTS
        .pin()
        .values()
        .map(|request| InflightSummary {
            id: request.id,
            command: request.command,
            db: request.db,
            age: request.started.elapsed(),
            remote_targets: request.remote_targets,
            outstanding: request.outstanding.load(Ordering::Acquire),
        })
        .collect();
    requests.sort_by_key(|request| std::cmp::Reverse(request.age));
    requests
}

/// Per-node request id counter, seeded once on first use (see [`initial_request_id`]).
static REQUEST_ID: LazyLock<AtomicU64> = LazyLock::new(|| AtomicU64::new(initial_request_id()));

/// The first request id this process hands out.
///
/// Ids only need to be unique per node, but a node that restarts must not reuse
/// the ids of requests its previous incarnation still had in flight, or a
/// late response from a peer could be matched to the wrong request. Seeding
/// from a randomly keyed hash of the node id makes each incarnation start at a
/// different, unpredictable point in the id space.
fn initial_request_id() -> u64 {
    RandomState::new().hash_one(CURRENT_NODE_ID.as_bytes())
}

/// Generate a unique request ID
///
/// This id only needs to be unique per node, so a simple atomic counter is enough.
///
/// The node that initiates a request is always the one waiting for responses, so there's no ambiguity
/// about which node "owns" a particular request ID.
///
/// There's no need for global uniqueness because:
///
/// - Each node only looks up requests in its own INFLIGHT_REQUESTS map
/// - Request IDs never need to be coordinated across nodes
/// - Two different nodes can safely use the same ID simultaneously for different requests
///
fn generate_id() -> u64 {
    next_id(&REQUEST_ID)
}

/// The counter's next value other than 0, which a seed or a wrap can land on. An error reply
/// in db 0 carries nothing else in its header, and an empty header does not decode, so the
/// requester would never see the error.
fn next_id(counter: &AtomicU64) -> u64 {
    loop {
        let id = counter.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

/// The timeout timer's callback. Runs on the main thread inside
/// `moduleTimerHandler`, for a timer that is in the middle of firing.
///
/// It must not stop that timer. The module-API wrapper has already reclaimed
/// and freed the timer's callback data before calling in here, and on the
/// server side the timer is still registered while its callback runs — so
/// `stop_timer` would succeed, hand back the same freed pointer, and free it
/// again (`free_tiny_botch` → abort, taking the coordinator and its quorum
/// with it; observed on the first fanout timeout of a large cluster range
/// read). The server removes and frees the firing timer itself once this
/// returns.
///
/// It must stay a plain fn item: [`ContextHost::stop_timer`] frees a request
/// timer's callback data assuming that layout.
fn on_request_timeout(ctx: &Context, id: u64) {
    guard_callback("fanout request timer", || {
        request_timer_fired(&ContextHost(ctx), id)
    });
}

/// Request `id`'s timer has fired. The firing timer is forgotten before anything else, so
/// nothing this callback goes on to do can stop it (see [`on_request_timeout`]): every path from
/// here that ends the request stops the request's timer, and finds [`NO_TIMER`].
///
/// Then, in order: the command deadline wins; an unprobed request (whose timer can only fire
/// early by accident) is re-armed for its deadline; otherwise the tick's plan is carried out:
/// a silent target aborts the read, or the probes due are sent and the timer is re-armed for
/// the earliest of the deadline, the next probe due and the earliest probe expiry.
fn request_timer_fired(host: &impl RpcHost, id: u64) {
    let map = INFLIGHT_REQUESTS.pin();
    let Some(request) = map.get(&id) else {
        // Ended already, by an answer or an abort: a timer left behind is a no-op.
        return;
    };
    request.timer_id.store(NO_TIMER, Ordering::Relaxed);

    let now = Instant::now();
    if now >= request.deadline {
        request_timed_out(host, request);
        return;
    }
    let Some(cfg) = request.probing else {
        arm(host, request, request.deadline);
        return;
    };

    let eligible = request.eligible_targets();
    let plan = plan_tick(
        now,
        request.deadline,
        request.started,
        &cfg,
        &eligible,
        &lock(&request.probes),
    );
    match plan {
        TickPlan::Timeout => request_timed_out(host, request),
        TickPlan::Silent(silent) => {
            let node = request.target_node(&silent);
            let err = FanoutError::node_silent(&node, cfg.timeout);
            if abort_rpc(host, request, err, &node) {
                metrics::FANOUT_PROBE_FAILURES_SILENT.incr();
            }
        }
        TickPlan::Continue { probe, wake_at } => {
            for target in probe {
                if !host.send(FANOUT_PROBE_MESSAGE, request.id, &target, &[]) {
                    // The server has no link to the node: fail the read now rather than wait
                    // for a probe that never left. Not the target's answer (invariant 1), so
                    // it stays a cancel target.
                    metrics::FANOUT_PROBE_SEND_FAILURES.incr();
                    let node = request.target_node(&target);
                    let err = FanoutError::node_unreachable(&node, NodeHealth::Disconnected);
                    abort_rpc(host, request, err, &node);
                    return;
                }
                lock(&request.probes).insert(target, ProbeState::Outstanding { sent_at: now });
                metrics::FANOUT_PROBES_SENT.incr();
            }
            arm(host, request, wake_at);
        }
    }
}

/// Arms the request's timer for `wake_at` and records the new timer and `wake_at` together.
/// The caller has stopped the previous timer, or is that timer's own callback.
fn arm(host: &impl RpcHost, request: &InFlightRequest, wake_at: Instant) {
    let timer_id = host.arm_timer(remaining_until(wake_at, Instant::now()), request.id);
    request.timer_id.store(timer_id, Ordering::Relaxed);
    *lock(&request.wake_at) = wake_at;
}

/// Moves the request's timer to `wake_at`, outside the timer's own callback. A stop that fails
/// is a broken invariant, but the new timer is armed and recorded anyway, and only then is the
/// failure reported: whatever the report does, the request is never left without a timer.
fn rearm(host: &impl RpcHost, request: &InFlightRequest, wake_at: Instant) {
    let failed = request.stop_current_timer(host);
    arm(host, request, wake_at);
    if let Some(id) = failed {
        host.report_stop_failure(id);
    }
}

/// What a well-formed probe reply from one of the request's remote targets means.
#[derive(Debug, PartialEq)]
enum ProbeReplyOutcome {
    /// It answers no outstanding probe (the target has answered, or has none in flight).
    Stale,
    /// The command deadline has passed: the ordinary timeout, whatever the reply says.
    TimedOut,
    /// The target still has the request; re-arm the timer for `rearm`, if any.
    Kept { rearm: Option<Instant> },
    /// The target no longer tracks the request and its answer never arrived.
    Lost,
}

/// Decides what a probe reply from `sender`, a remote target of `request`, means at `now`, and
/// updates its probe state for a "present" reply. Makes no server call and counts nothing, and
/// never walks the targets: a round of replies stays linear in the number of targets.
///
/// A "present" reply that arrives before the command deadline keeps the target alive, even if
/// its probe has expired and the timer has not yet acted on that: the peer is answering. The
/// delay may be this node's (a reply waiting behind its own busy main thread is read before
/// the timer fires) or the peer's; this node cannot tell which, and does not need to.
fn decide_probe_reply(
    request: &InFlightRequest,
    sender: &NodeId,
    present: bool,
    now: Instant,
) -> ProbeReplyOutcome {
    let Some(cfg) = request.probing else {
        return ProbeReplyOutcome::Stale;
    };
    if lock(&request.responded).contains(sender) {
        return ProbeReplyOutcome::Stale;
    }
    let mut probes = lock(&request.probes);
    let Some(state) = probes.get_mut(sender) else {
        return ProbeReplyOutcome::Stale;
    };
    if !matches!(state, ProbeState::Outstanding { .. }) {
        return ProbeReplyOutcome::Stale;
    }
    if now >= request.deadline {
        return ProbeReplyOutcome::TimedOut;
    }
    if !present {
        return ProbeReplyOutcome::Lost;
    }
    *state = ProbeState::Idle {
        next_at: now + cfg.interval,
    };
    let rearm = rearm_after_present(now, cfg.interval, *lock(&request.wake_at));
    ProbeReplyOutcome::Kept { rearm }
}

/// A probe reply from `sender` for request `request_id`, received at `now`. The only place the
/// reply counters move.
///
/// A reply demanding envelope features this node lacks is not interpreted at all: it cannot
/// keep a target alive nor end the read, and the probe it answers, if any, simply expires.
fn probe_reply_received(
    host: &impl RpcHost,
    sender: NodeId,
    request_id: u64,
    required_features: u64,
    payload: &[u8],
    now: Instant,
) {
    if has_unsupported_features(required_features) {
        metrics::FANOUT_REJECTED_UNSUPPORTED_FEATURES.incr();
        log_debug(format!(
            "Ignoring probe reply {request_id} from node {sender}: unsupported required_features {required_features:#06x}"
        ));
        return;
    }
    let Some(present) = parse_probe_reply(payload) else {
        metrics::FANOUT_PROBE_REPLIES_MALFORMED.incr();
        log_debug(format!(
            "Ignoring malformed probe reply {request_id} from node {sender}"
        ));
        return;
    };
    metrics::FANOUT_PROBE_REPLIES_RECEIVED.incr();

    let map = INFLIGHT_REQUESTS.pin();
    // Resolved against the request's own targets, as answers are: only a remote target can
    // answer its probe, and the failure is reported against the node the request was sent to.
    let Some((request, node)) = map.get(&request_id).and_then(|request| {
        let node = request
            .targets
            .get(&sender)
            .filter(|node| !node.is_local())?;
        Some((request, *node))
    }) else {
        metrics::FANOUT_PROBE_REPLIES_STALE.incr();
        return;
    };

    match decide_probe_reply(request, &sender, present, now) {
        ProbeReplyOutcome::Stale => metrics::FANOUT_PROBE_REPLIES_STALE.incr(),
        ProbeReplyOutcome::Kept {
            rearm: Some(wake_at),
        } => rearm(host, request, wake_at),
        ProbeReplyOutcome::Kept { rearm: None } => {}
        ProbeReplyOutcome::Lost => {
            if abort_rpc(host, request, FanoutError::answer_lost(&node), &node) {
                metrics::FANOUT_PROBE_FAILURES_UNKNOWN.incr();
            }
        }
        // Not the timer's callback: the timeout's tail stops the armed timer for real.
        ProbeReplyOutcome::TimedOut => request_timed_out(host, request),
    }
}

/// The command's deadline has passed with remote shares outstanding: fail the fan-out with the
/// timeout and end the request.
fn request_timed_out(host: &impl RpcHost, request: &InFlightRequest) {
    // Timeout can race with responses; only one path should complete the request.
    if request.timed_out.swap(true, Ordering::AcqRel) {
        return;
    }
    metrics::FANOUT_RPC_TIMEOUTS.incr();
    request.deliver_timeout();
    end_rpc(host, request);
}

/// Ends the RPC on a failure that is not any target's answer (a probe that went unanswered, was
/// answered "unknown" or could not be sent): `err` is delivered against `target` and the
/// request is ended as a timeout ends it. `responded` and `outstanding` are left as they are.
/// Returns whether this call claimed the request; a request already claimed is left alone.
fn abort_rpc(
    host: &impl RpcHost,
    request: &InFlightRequest,
    err: FanoutError,
    target: &NodeInfo,
) -> bool {
    if request.timed_out.swap(true, Ordering::AcqRel) {
        return false;
    }
    request.deliver_error(err, target);
    end_rpc(host, request);
    true
}

/// The tail of every path that ends a request on a failure, after the failure is delivered: the
/// cluster map is looked at again, the shares still running are cancelled, the timer is stopped
/// and the request forgotten, so late answers are dropped unread.
fn end_rpc(host: &impl RpcHost, request: &InFlightRequest) {
    // A shard that went quiet may be one the cluster has since flagged as
    // failed: look again before the next fan-out picks it.
    mark_cluster_map_stale();
    send_cancels(host, request);
    request.cancel_timer(host);
    INFLIGHT_REQUESTS.pin().remove(&request.id);
}

/// Tells the targets yet to answer that nobody is waiting any more. A peer's time budget counts
/// from when it reads the request, so a peer whose main thread stalled would otherwise give it a
/// full budget after the requester has gone. This reaches it behind the request, on the same
/// link. A lost message only leaves that budget in place, so a failed send is not an error, only
/// counted.
///
/// A write always runs to the end on the shards that received it, so it gets no cancel.
fn send_cancels(host: &impl RpcHost, request: &InFlightRequest) {
    if !get_fanout_request_handler(request.command).is_some_and(|op| op.cancellable) {
        return;
    }
    for node in request.cancel_targets() {
        if host.send(FANOUT_CANCEL_MESSAGE, request.id, &node, &[]) {
            metrics::FANOUT_CANCELS_SENT.incr();
        } else {
            metrics::FANOUT_CANCEL_SEND_FAILURES.incr();
        }
    }
}

/// A request could not be sent to `node`: the server has no link to it. That fails the
/// fan-out at once ([`ErrorKind::NodeUnreachable`] aborts it) rather than leaving it to wait out
/// its timeout, and the cluster map, which may still call the node healthy, is looked at again
/// before the next fan-out.
fn dispatch_send_failure(host: &impl RpcHost, request_id: u64, node: &NodeInfo) {
    metrics::FANOUT_SEND_FAILURES.incr();
    mark_cluster_map_stale();
    with_inflight_request(host, request_id, |request| {
        let err = FanoutError::node_unreachable(node, NodeHealth::Disconnected);
        request.handle_response(Err(err), node.id.raw_ptr())
    });
}

fn finish_inflight_request(host: &impl RpcHost, request: &InFlightRequest) {
    let last = matches!(request.rpc_done(), Ok(1));
    if last {
        // Every shard answered before the deadline: the timer is still pending.
        request.cancel_timer(host);
        INFLIGHT_REQUESTS.pin().remove(&request.id);
        return;
    }
    // The fanout completed early (a share's error aborted it).
    if request.fanout_done.load(Ordering::Relaxed) {
        abandon_remaining_shares(host, request);
    }
}

/// The fanout completed before every remote target answered: tell the shares still running to
/// stop, stop waiting for them, and forget the request so their late answers are dropped
/// unread. `timed_out` claims the request against a timer firing at the same moment, and makes
/// a second call a no-op.
///
/// Runs under the GIL, from a message callback, a local share or a client's disconnect
/// callback. Stopping the timer here never stops a firing one: a request whose timer has fired
/// is either claimed already (`timed_out`, so this returns at once) or, mid-tick, has `timer_id`
/// at [`NO_TIMER`], which [`InFlightRequest::stop_current_timer`] skips.
fn abandon_remaining_shares(host: &impl RpcHost, request: &InFlightRequest) {
    if request.timed_out.swap(true, Ordering::AcqRel) {
        return;
    }
    metrics::FANOUT_EARLY_COMPLETIONS.incr();
    send_cancels(host, request);
    request.cancel_timer(host);
    INFLIGHT_REQUESTS.pin().remove(&request.id);
}

/// The fanout behind request `id` was completed by its local share (that share's error aborted
/// it) or by its client disconnecting, so the remote shares are no longer wanted. Remote answers only reach the request through
/// [`InFlightRequest::handle_response`], so without this a stalled peer kept its share running
/// until another answer or the timer arrived. A request that is already gone (every remote target
/// answered, or the timer fired) is left alone.
pub(super) fn abandon_inflight_request(ctx: &Context, id: u64) {
    abandon_inflight_request_with_host(&ContextHost(ctx), id);
}

fn abandon_inflight_request_with_host(host: &impl RpcHost, id: u64) {
    if let Some(request) = INFLIGHT_REQUESTS.pin().get(&id) {
        request.fanout_done.store(true, Ordering::Relaxed);
        abandon_remaining_shares(host, request);
    }
}

fn validate_cluster_exec(ctx: &Context) -> ValkeyResult<()> {
    if !is_clustered(ctx) {
        return Err(ValkeyError::Str("Cluster mode is not enabled"));
    }
    if is_multi_or_lua(ctx) {
        return Err(ValkeyError::Str(FANOUT_BLOCKING_DENIED));
    }
    Ok(())
}

pub fn get_cluster_command_timeout() -> Duration {
    let timeout = FANOUT_COMMAND_TIMEOUT.load(Ordering::Relaxed);
    Duration::from_millis(timeout)
}

/// The time left from `now` to `deadline`, rounded up to whole milliseconds and at least one:
/// a timer cannot fire between two milliseconds, and a zero-length one would fire before any
/// peer could answer. This is the one definition of a request timer's period.
pub(super) fn remaining_until(deadline: Instant, now: Instant) -> Duration {
    let left = deadline.saturating_duration_since(now);
    let millis = left
        .as_secs()
        .saturating_mul(1000)
        .saturating_add(u64::from(left.subsec_nanos().div_ceil(1_000_000)));
    Duration::from_millis(millis.max(1))
}

/// Send `req` to the remote `targets` and return the request's id, which
/// [`abandon_inflight_request`] takes once the fanout no longer needs them. `deadline` is when
/// the command that issued the request gives up.
pub fn invoke_rpc<Request: Serializable>(
    ctx: &Context,
    name: &'static str,
    req: &Request,
    targets: Arc<HashSet<NodeInfo>>,
    cluster_fingerprint: u64,
    response_handler: FanoutResponseCallback,
    deadline: Instant,
) -> ValkeyResult<u64> {
    let mut buf = get_pooled_buffer(FANOUT_RPC_BUFFER_SIZE);
    req.serialize(&mut buf);

    send_cluster_request(
        ctx,
        &buf,
        targets,
        name,
        cluster_fingerprint,
        response_handler,
        Some(deadline),
    )
}

/// A new request's probe configuration, from the `(interval, timeout)` settings read once when
/// it is created: later config changes never reach a request in flight.
fn probing_snapshot(
    (interval, timeout): (Duration, Duration),
    cancellable: bool,
    remaining: Duration,
) -> Option<ProbeConfig> {
    probing_for(cancellable, interval, timeout, remaining)
}

/// `deadline` is when the command that issued the request gives up; `None` is the cluster
/// command timeout from now, for a request that has no command behind it.
pub(super) fn send_cluster_request(
    ctx: &Context,
    request_buf: &[u8],
    targets: Arc<HashSet<NodeInfo>>,
    handler: &'static str,
    cluster_fingerprint: u64,
    response_handler: FanoutResponseCallback,
    deadline: Option<Instant>,
) -> ValkeyResult<u64> {
    validate_cluster_exec(ctx)?;

    let id = generate_id();
    let db = get_current_db(ctx);
    let user = caller_user_name(ctx)?;

    let deadline = deadline.unwrap_or_else(|| Instant::now() + get_cluster_command_timeout());

    // What is left to the deadline travels as the request's time budget: a peer drops a
    // request still queued past it instead of running it for a requester that has given up.
    let time_budget = remaining_until(deadline, Instant::now());
    let mut buf = get_pooled_buffer(FANOUT_RPC_BUFFER_SIZE);
    serialize_request_message(
        &mut buf,
        id,
        db,
        handler,
        user,
        cluster_fingerprint,
        Some(time_budget),
        request_buf,
    );

    let node_count = targets.iter().filter(|node| !node.is_local()).count();
    if node_count == 0 {
        return Err(ValkeyError::Str(error_consts::NO_CLUSTER_NODES_AVAILABLE));
    }

    // A write is never probed: like a cancel, a probe failure would abandon it part-way.
    let cancellable = get_fanout_request_handler(handler).is_some_and(|op| op.cancellable);

    // The one clock reading after serialization: the request starts, its probe settings are
    // decided against what is left to the deadline, and its first timer is armed, all from this
    // same instant. A first probe's expiry is then strictly before the deadline.
    let host = ContextHost(ctx);
    let now = Instant::now();
    let remaining = deadline.saturating_duration_since(now);
    let probe_settings = fanout_probe_settings();
    let probing = probing_snapshot(probe_settings, cancellable, remaining);
    if cancellable && probing.is_none() && !probe_settings.0.is_zero() {
        // Probing was asked for (a non-zero interval) but cannot fire before the deadline.
        log_debug(format!(
            "fanout request {id}: probing off: interval {} ms + probe timeout {} ms >= remaining {} ms",
            probe_settings.0.as_millis(),
            probe_settings.1.as_millis(),
            remaining.as_millis()
        ));
    }
    let wake_at = first_wake(now, deadline, probing.as_ref());
    let timer_id = host.arm_timer(remaining_until(wake_at, now), id);

    let request = InFlightRequest {
        id,
        command: handler,
        db,
        started: now,
        deadline,
        probing,
        remote_targets: node_count,
        response_handler,
        timer_id: AtomicU64::new(timer_id),
        wake_at: Mutex::new(wake_at),
        probes: Mutex::new(StdHashMap::new()),
        outstanding: AtomicU64::new(node_count as u64),
        timed_out: AtomicBool::new(false),
        fanout_done: AtomicBool::new(false),
        targets: targets.clone(),
        responded: Mutex::new(HashSet::default()),
        unsent: Mutex::new(HashSet::default()),
    };

    {
        let map = INFLIGHT_REQUESTS.pin();
        map.insert(id, request);
    }

    let mut remotes = targets.iter().filter(|node| !node.is_local());
    while let Some(node) = remotes.next() {
        let target_id = node.id.raw_ptr();
        let status = send_cluster_message(ctx, target_id, FANOUT_REQUEST_MESSAGE, buf.as_slice());
        if status == Status::Err {
            let msg = format!(
                "Failed to send fanout request id {} (handler '{}', db {}) to node {} (target_id: {:p})",
                id,
                handler,
                db,
                node.address(),
                target_id
            );
            log_warning(msg);
            // Recorded before the failure is delivered: it ends the fan-out, and the cancels
            // that go out then are only for the targets that have the request.
            if let Some(request) = INFLIGHT_REQUESTS.pin().get(&id) {
                lock(&request.unsent).extend(remotes.clone().map(|node| node.id));
            }
            dispatch_send_failure(&host, id, node);
            // The failure ended the fan-out (see `dispatch_send_failure`): the
            // shares not yet sent are no longer wanted.
            if !INFLIGHT_REQUESTS.pin().contains_key(&id) {
                break;
            }
        }
    }
    Ok(id)
}

fn send_message_internal(
    ctx: &Context,
    msg_type: u8,
    request_id: u64,
    db: i32,
    sender_id: *const c_char,
    handler: &str,
    buf: &[u8],
) -> Status {
    let mut dest = get_pooled_buffer(FANOUT_RPC_RESPONSE_BUFFER_SIZE);
    // Responses and errors don't carry a meaningful cluster-map fingerprint or
    // ACL user; the requester matches them by request id and reacts to the error kind.
    serialize_request_message(&mut dest, request_id, db, handler, None, 0, None, buf);
    send_cluster_message(ctx, sender_id, msg_type, dest.as_slice())
}

fn send_response_message(
    ctx: &Context,
    request_id: u64,
    db: i32,
    sender_id: *const c_char,
    handler: &str,
    buf: &[u8],
) -> Status {
    send_message_internal(
        ctx,
        FANOUT_RESPONSE_MESSAGE,
        request_id,
        db,
        sender_id,
        handler,
        buf,
    )
}

fn send_error_response(
    ctx: &Context,
    request_id: u64,
    db: i32,
    target_node: *const c_char,
    error: FanoutError,
) -> Status {
    let mut buf = get_pooled_buffer(FANOUT_RPC_BUFFER_SIZE);
    error.serialize(&mut buf);
    send_message_internal(
        ctx,
        FANOUT_ERROR_MESSAGE,
        request_id,
        db,
        target_node,
        "",
        &buf,
    )
}

fn parse_fanout_message<'a>(
    sender_id: *const c_char,
    payload: *const c_uchar,
    len: u32,
) -> Option<FanoutMessage<'a>> {
    // SAFETY: `payload` is expected to be a non-null, valid pointer to `len` bytes of
    // initialized memory provided by Valkey's C API for the duration of this callback,
    // so creating a shared slice from it with `from_raw_parts` is sound.
    let buffer = unsafe { std::slice::from_raw_parts(payload, len as usize) };
    match FanoutMessage::new(buffer) {
        Ok(msg) => Some(msg),
        Err(err) => {
            let node = node_id_of(sender_id);
            log_warning(format!(
                "Failed to parse fanout message from node {node}: {err}"
            ));
            None
        }
    }
}

/// Allocates the specified database if it is not already the current one.
fn alloc_db_if_needed(ctx: &Context, db: i32) {
    if db != get_current_db(ctx) {
        set_current_db(ctx, db);
    }
}

/// Checks the requester's cluster-map fingerprint against our own view of the
/// cluster topology.
///
/// A fingerprint of `0` means the sender had no map when it built the request,
/// so the check is skipped. Otherwise, we compare against a fresh local map: if
/// they disagree and that map was not just rebuilt, it may merely be stale, so
/// we force a single refresh and re-compare before declaring a mismatch. Building the map issues
/// `CLUSTER NODES` (not `CLUSTER SLOTS`), whose reply does not depend on a
/// client, so this is safe on the worker thread that runs it; the GIL is taken
/// only for that call, and the reply is parsed with it released.
///
/// Returns `true` when the topologies agree (request accepted).
fn cluster_fingerprint_matches(ctx: &DetachedContext, expected: u64) -> bool {
    if expected == 0 {
        return true;
    }

    let (local, refreshed) = current_or_refreshed_cluster_map(ctx);
    if local.cluster_slots_fingerprint() == expected {
        return true;
    }
    if refreshed {
        // Already built from a `CLUSTER NODES` reply taken just now.
        return false;
    }

    // Our map might just be stale; force one refresh and re-check.
    clustermap_metrics::FORCED_REFRESHES.incr();
    refresh_cluster_map(ctx)
        .into_map()
        .unwrap_or_else(|| get_cluster_map().clone())
        .cluster_slots_fingerprint()
        == expected
}

/// Test hook, set by `TS._DEBUG FANOUT_SHARE_DELAY <ms>` (debug mode only): every peer share this
/// node serves sleeps that long on its worker before running, off the GIL. `0` turns it off, and
/// so does turning debug mode off (see [`current_share_delay`]).
pub(crate) static FANOUT_SHARE_DELAY_MS: AtomicU64 = AtomicU64::new(0);

/// The longest share delay `TS._DEBUG FANOUT_SHARE_DELAY` accepts, the probe timeout's own
/// ceiling: a sleeping share holds one of the few fan-out workers.
pub(crate) const MAX_FANOUT_SHARE_DELAY_MS: u64 = crate::config::FANOUT_PROBE_TIMEOUT_MAX as u64;

/// How often a delayed share wakes to check whether to stop sleeping.
const SHARE_DELAY_SLICE: Duration = Duration::from_millis(10);

/// The pause [`FANOUT_SHARE_DELAY_MS`] asks for, if any.
fn share_delay(ms: u64) -> Option<Duration> {
    (ms > 0).then(|| Duration::from_millis(ms))
}

/// The share delay in force now: none while debug mode is off, whatever the hook was set to,
/// so turning debug mode off ends the delay as well as access to the command that sets it.
fn current_share_delay() -> Option<Duration> {
    if !crate::config::is_debug_mode_enabled() {
        return None;
    }
    share_delay(FANOUT_SHARE_DELAY_MS.load(Ordering::Relaxed))
}

/// Sleeps a delayed share from `started` until the delay `current` reports has passed, in
/// slices of at most [`SHARE_DELAY_SLICE`]. Ends early once `give_up` holds (the share was
/// cancelled or ran out of time) or the delay is lowered or turned off, so a sleeping worker
/// is freed without waiting out the delay it started with.
fn sleep_share_delay(
    started: Instant,
    current: impl Fn() -> Option<Duration>,
    give_up: impl Fn() -> bool,
) {
    while let Some(delay) = current() {
        let elapsed = started.elapsed();
        if elapsed >= delay || give_up() {
            return;
        }
        std::thread::sleep((delay - elapsed).min(SHARE_DELAY_SLICE));
    }
}

/// When a peer's request stops being worth running: `budget` after it `received` it, for an
/// operation that may be abandoned (`FanoutCommand::cancellable`). `None` never expires — no
/// budget, a write, or a budget past what `Instant` can represent.
fn request_deadline(
    operation: RegisteredOperation,
    budget: Option<Duration>,
    received: Instant,
) -> Option<Instant> {
    if !operation.cancellable {
        return None;
    }
    received.checked_add(budget?)
}

/// Processes a valid request by executing the command and sending back the response.
///
/// Runs on a worker thread. The GIL is taken twice here — to validate the
/// request's database and to send the reply — and otherwise only by the
/// cluster-map check (for `CLUSTER NODES`) and the handler itself, for as long
/// as its keyspace/index work needs (see `FanoutCommand::get_local_response`).
/// Request decoding and response encoding to happen with the GIL released.
///
/// `received` is when the request arrived, before it waited in the lane's queue: its
/// time budget counts from then.
fn process_request_message(
    header: FanoutMessageHeader,
    operation: RegisteredOperation,
    request_buf: &[u8],
    sender_id: NodeId,
    received: Instant,
    registration: Option<PeerRequest>,
) {
    let request_id = header.request_id;

    // The handler re-selects `db` and resolves `user` on every GIL acquisition
    // (`FanoutContext::lock`); the context tells it which ones, and when to give up.
    let fanout_ctx = FanoutContext::new(header.user, header.db);
    if let Some(deadline) = request_deadline(operation, header.time_budget, received) {
        fanout_ctx.set_deadline(deadline);
    }
    if let Some(registration) = &registration {
        registration.entry.running.store(true, Ordering::Relaxed);
        if operation.cancellable {
            fanout_ctx.set_cancel_flag(registration.entry.cancelled.clone());
        }
    }
    // Test hook (`TS._DEBUG FANOUT_SHARE_DELAY`): a slow share. A worker thread, before the
    // first GIL take, so the node keeps answering probes and commands meanwhile.
    sleep_share_delay(Instant::now(), current_share_delay, || fanout_ctx.expired());
    if fanout_ctx.expired() {
        // Cancelled, or past a deadline which, counted from arrival, is never earlier than the
        // requester's. Either way the requester has already given up: any answer, an error
        // included, would only be logged there as a reply to an unknown request.
        metrics::FANOUT_DROPPED_EXPIRED.incr();
        return;
    }

    // Reject the request if the cluster topology changed between the requester
    // generating it and us receiving it. This runs on the worker thread (not the
    // cluster-message callback), so the potential `CLUSTER NODES` refresh stays
    // off the main thread, and outside the lock below so the refresh holds the
    // GIL only for the call itself. The aggregate result would otherwise be
    // built from inconsistent per-node views.
    if !cluster_fingerprint_matches(&MODULE_CONTEXT, header.cluster_fingerprint) {
        metrics::FANOUT_REJECTED_CLUSTER_MAP_MISMATCH.incr();
        let ctx = MODULE_CONTEXT.lock_gil();
        log_debug(format!(
            "cluster rpc: rejecting request {request_id} from node {sender_id}: cluster-map fingerprint mismatch"
        ));
        send_error_response(
            &ctx,
            request_id,
            header.db,
            sender_id.raw_ptr(),
            FanoutError::cluster_map_mismatch(),
        );
        return;
    }

    let mut dest = get_pooled_buffer(FANOUT_RPC_RESPONSE_BUFFER_SIZE);

    match (operation.run)(&fanout_ctx, request_buf, &mut dest) {
        Ok(()) => {
            // Cancelled, or finished after the deadline: either way nobody is
            // waiting, so don't take the GIL to send what would be ignored.
            if fanout_ctx.expired() {
                metrics::FANOUT_ANSWERS_DISCARDED.incr();
                return;
            }
            metrics::FANOUT_SERVED_OK.incr();
            let ctx = MODULE_CONTEXT.lock_gil();
            if send_response_message(
                &ctx,
                request_id,
                header.db,
                sender_id.raw_ptr(),
                &header.handler,
                &dest,
            ) == Status::Err
            {
                metrics::FANOUT_REPLY_SEND_FAILURES.incr();
                log_warning(format!(
                    "Failed to send response message to node {sender_id}"
                ));
            }
        }
        // A handler times out only by abandoning its read at the deadline, which the requester
        // has already passed, so as above there is no one to answer. Its own timer ends the
        // fan-out: a reply could not beat that to the client, since the main thread runs both
        // and unblocks clients only between commands.
        Err(e) if e.kind == ErrorKind::Timeout => {
            metrics::FANOUT_ABANDONED_EXPIRED.incr();
        }
        Err(e) => {
            metrics::FANOUT_SERVED_ERRORS.incr();
            let msg = format!(
                "cluster rpc: {} request {request_id} from node {sender_id} failed: {e}",
                header.handler
            );
            if e.kind.is_client_visible() {
                log_debug(msg);
            } else {
                log_warning(msg);
            }
            let ctx = MODULE_CONTEXT.lock_gil();
            send_error_response(&ctx, request_id, header.db, sender_id.raw_ptr(), e);
        }
    }
}

/// Sends a message to a specific cluster node.
///
/// # Arguments
///
/// * `target_node_id` - The 40-byte hex ID of the target node.
/// * `msg_type` - The type of the message to send.
/// * `message_body` - The raw byte payload of the message.
///
/// # Returns
///
/// `Status::Ok` on success, `Status::Err` with a message on failure.
pub fn send_cluster_message(
    ctx: &Context,
    target_node_id: *const c_char,
    msg_type: u8,
    message_body: &[u8],
) -> Status {
    // The bus carries a u32 length; refuse what it cannot describe rather than
    // send a truncated length.
    let Ok(len) = u32::try_from(message_body.len()) else {
        log_warning(format!(
            "cluster rpc: refusing to send a {} byte message, over the cluster bus limit",
            message_body.len()
        ));
        return Status::Err;
    };
    let sent = unsafe {
        ValkeyModule_SendClusterMessage.expect("ValkeyModule_SendClusterMessage is not available")(
            ctx.ctx as *mut ValkeyModuleCtx,
            target_node_id,
            msg_type,
            message_body.as_ptr().cast::<c_char>(),
            len,
        ) == VALKEYMODULE_OK as c_int
    };
    if !sent {
        return Status::Err;
    }
    if let Some(wire) = wire_counters(msg_type) {
        wire.record(message_body.len());
    }
    Status::Ok
}

/// Where a sent message of `msg_type` is counted (`TS._DEBUG METRICS fanout`).
fn wire_counters(msg_type: u8) -> Option<&'static WireCounters> {
    match msg_type {
        FANOUT_REQUEST_MESSAGE => Some(&metrics::FANOUT_REQUESTS_SENT),
        FANOUT_RESPONSE_MESSAGE => Some(&metrics::FANOUT_RESPONSES_SENT),
        FANOUT_ERROR_MESSAGE => Some(&metrics::FANOUT_ERROR_RESPONSES_SENT),
        _ => None,
    }
}

/// Handles incoming requests from requester nodes in the cluster.
extern "C" fn on_request_received(
    ctx: *mut ValkeyModuleCtx,
    sender_id: *const c_char,
    _type: u8,
    payload: *const c_uchar,
    len: u32,
) {
    guard_callback("fanout request intake", || {
        request_received(ctx, sender_id, payload, len)
    });
}

fn request_received(
    ctx: *mut ValkeyModuleCtx,
    sender_id: *const c_char,
    payload: *const c_uchar,
    len: u32,
) {
    let ctx = Context::new(ctx as *mut RedisModuleCtx);
    let Some(FanoutMessage {
        header,
        buf: request_buf,
    }) = parse_fanout_message(sender_id, payload, len)
    else {
        metrics::FANOUT_REJECTED_PARSE.incr();
        return;
    };

    // Feature gate: a newer peer may demand envelope features via the header;
    // reject explicitly (addressable, fast) rather than mis-process the
    // request.
    if has_unsupported_features(header.required_features) {
        metrics::FANOUT_REJECTED_UNSUPPORTED_FEATURES.incr();
        let e = FanoutError::unsupported_features();
        send_error_response(&ctx, header.request_id, header.db, sender_id, e);
        let msg = format!(
            "Rejecting fanout request {} from node {}: unsupported required_features {:#06x}",
            header.request_id,
            node_id_of(sender_id),
            header.required_features
        );
        log_warning(msg);
        return;
    }

    let received = Instant::now();

    let Some(operation) = get_fanout_request_handler(&header.handler) else {
        metrics::FANOUT_REJECTED_NO_HANDLER.incr();
        let e = FanoutError::invalid_message();
        send_error_response(&ctx, header.request_id, header.db, sender_id, e);
        let msg = format!(
            "No handler registered for fanout operation '{}'",
            header.handler
        );
        log_warning(msg);
        return;
    };

    let sender = node_id_of(sender_id);

    let mut buf = get_pooled_buffer(len as usize);
    buf.extend_from_slice(request_buf);

    alloc_db_if_needed(&ctx, header.db);

    let (request_id, db) = (header.request_id, header.db);

    // A blocking thread: the handler takes the GIL (R1 in `common::threads`).
    let registration = PeerRequest::register(sender, request_id, db, &operation, received);
    let queued = PEER_REQUEST_EXECUTOR.try_spawn(move || {
        process_request_message(
            header,
            operation,
            &buf,
            sender,
            received,
            Some(registration),
        );
    });
    if queued.is_err() {
        metrics::FANOUT_REJECTED_BUSY.incr();
        // Answer now rather than leave the requester waiting out its timeout.
        send_error_response(&ctx, request_id, db, sender_id, FanoutError::busy());
        log_debug(format!(
            "Rejecting fanout request {request_id} from node {sender}: workers busy"
        ));
    }
}

/// Every peer request this node is serving, queued or running, by requester and request id.
/// Request ids are only unique per requester. Writes are tracked too, for observability
/// (`TS._DEBUG PEER_REQUESTS`, `fanout_serving`), but only a cancellable entry can be cancelled.
static PEER_REQUESTS: LazyLock<HashMap<(NodeId, u64), Arc<PeerRequestEntry>>> =
    LazyLock::new(HashMap::new);

/// What [`PEER_REQUESTS`] knows about one request.
struct PeerRequestEntry {
    command: &'static str,
    /// The database the requester issued the request in, which its handler selects.
    db: i32,
    received: Instant,
    /// [`RegisteredOperation::cancellable`]. A write is not: abandoning it part-way would leave
    /// it half applied, so a cancel never marks it and its handler never sees the flag.
    cancellable: bool,
    /// Set once a worker has picked the request up; until then it waits in the lane's queue.
    running: AtomicBool,
    cancelled: Arc<AtomicBool>,
}

/// How many peer requests this node is serving, queued or running, writes included. A sum of
/// the map's striped counters, with no guard and without creating the map (zero before the
/// first request): `INFO` reads it into a crash report, possibly on a thread that faulted while
/// creating it.
pub(crate) fn peer_request_count() -> usize {
    LazyLock::get(&PEER_REQUESTS).map_or(0, |requests| requests.len())
}

/// One peer request being served, as `TS._DEBUG PEER_REQUESTS VERBOSE` reports it.
pub(crate) struct PeerRequestSummary {
    pub sender: NodeId,
    pub id: u64,
    pub command: &'static str,
    pub db: i32,
    pub age: Duration,
    pub running: bool,
    pub cancellable: bool,
    pub cancelled: bool,
}

/// The peer requests this node is serving, oldest first.
pub(crate) fn peer_requests() -> Vec<PeerRequestSummary> {
    let mut requests: Vec<_> = PEER_REQUESTS
        .pin()
        .iter()
        .map(|(&(sender, id), entry)| PeerRequestSummary {
            sender,
            id,
            command: entry.command,
            db: entry.db,
            age: entry.received.elapsed(),
            running: entry.running.load(Ordering::Relaxed),
            cancellable: entry.cancellable,
            cancelled: entry.cancelled.load(Ordering::Relaxed),
        })
        .collect();
    requests.sort_by_key(|request| std::cmp::Reverse(request.age));
    requests
}

/// A peer request's entry in [`PEER_REQUESTS`], for as long as the request is queued or running.
/// Dropping it removes the entry, so a request that never ran (the queue was full) leaves none.
struct PeerRequest {
    key: (NodeId, u64),
    entry: Arc<PeerRequestEntry>,
}

impl PeerRequest {
    fn register(
        sender: NodeId,
        request_id: u64,
        db: i32,
        operation: &RegisteredOperation,
        received: Instant,
    ) -> Self {
        let key = (sender, request_id);
        let entry = Arc::new(PeerRequestEntry {
            command: operation.name,
            db,
            received,
            cancellable: operation.cancellable,
            running: AtomicBool::new(false),
            cancelled: Arc::new(AtomicBool::new(false)),
        });
        PEER_REQUESTS.pin().insert(key, entry.clone());
        Self { key, entry }
    }
}

impl Drop for PeerRequest {
    fn drop(&mut self) {
        PEER_REQUESTS.pin().remove(&self.key);
    }
}

/// Marks a request as no longer wanted. A request that has finished has no entry, which is fine:
/// its answer has gone already. A write is left alone: a requester never cancels one, and a
/// cancel that names one anyway must not stop it part-way.
fn cancel_peer_request(sender: NodeId, request_id: u64) {
    if let Some(entry) = PEER_REQUESTS.pin().get(&(sender, request_id))
        && entry.cancellable
    {
        entry.cancelled.store(true, Ordering::Relaxed);
    }
}

extern "C" fn on_cancel_received(
    _ctx: *mut ValkeyModuleCtx,
    sender_id: *const c_char,
    _type: u8,
    payload: *const c_uchar,
    len: u32,
) {
    guard_callback("fanout cancel intake", || {
        let Some(message) = parse_fanout_message(sender_id, payload, len) else {
            return;
        };
        metrics::FANOUT_CANCELS_RECEIVED.incr();
        cancel_peer_request(node_id_of(sender_id), message.header.request_id);
    });
}

/// Whether this node is still serving `request_id` for `sender`, queued or running. Writes count:
/// the probe asks only whether the share is alive, not whether it could be cancelled.
fn peer_has_request(sender: NodeId, request_id: u64) -> bool {
    PEER_REQUESTS.pin().contains_key(&(sender, request_id))
}

/// The one-byte payload of a probe reply: `Some(true)` for `[1]` (the peer still tracks the
/// request), `Some(false)` for `[0]` (it does not), anything else `None`.
fn parse_probe_reply(buf: &[u8]) -> Option<bool> {
    match buf {
        [1] => Some(true),
        [0] => Some(false),
        _ => None,
    }
}

/// The byte answering a probe for `sender`'s request `request_id`, or `None` for no reply.
///
/// A probe demanding envelope features this node lacks is not interpreted: a one-byte reply has
/// no error form, and answering would mean acting on a message whose semantics are unknown. The
/// requester's probe then expires and reports silence.
fn probe_answer(sender: NodeId, request_id: u64, required_features: u64) -> Option<u8> {
    if has_unsupported_features(required_features) {
        metrics::FANOUT_REJECTED_UNSUPPORTED_FEATURES.incr();
        log_debug(format!(
            "Ignoring fanout probe {request_id} from node {sender}: unsupported required_features {required_features:#06x}"
        ));
        return None;
    }
    Some(u8::from(peer_has_request(sender, request_id)))
}

/// Answers a requester's probe from [`PEER_REQUESTS`]. It runs on the main thread: a map lookup
/// and one bus send, nothing that blocks.
extern "C" fn on_probe_received(
    ctx: *mut ValkeyModuleCtx,
    sender_id: *const c_char,
    _type: u8,
    payload: *const c_uchar,
    len: u32,
) {
    guard_callback("fanout probe intake", || {
        let Some(message) = parse_fanout_message(sender_id, payload, len) else {
            return;
        };
        let sender = node_id_of(sender_id);
        // A send to no node would go to every node on the bus.
        if sender.is_empty() {
            return;
        }
        let request_id = message.header.request_id;
        let Some(present) = probe_answer(sender, request_id, message.header.required_features)
        else {
            return;
        };
        let ctx = Context::new(ctx as *mut RedisModuleCtx);
        let sent = send_message_internal(
            &ctx,
            FANOUT_PROBE_REPLY_MESSAGE,
            request_id,
            0,
            sender_id,
            "",
            &[present],
        );
        // A failed send is not an error here: the requester's probe expires and reports it.
        if sent == Status::Ok {
            metrics::FANOUT_PROBES_ANSWERED.incr();
        } else {
            log_debug(format!(
                "Failed to send probe reply {request_id} to node {sender}"
            ));
        }
    });
}

/// A peer's answer to one of this node's probes. Runs on the main thread, like the timer.
extern "C" fn on_probe_reply_received(
    ctx: *mut ValkeyModuleCtx,
    sender_id: *const c_char,
    _type: u8,
    payload: *const c_uchar,
    len: u32,
) {
    guard_callback("fanout probe reply intake", || {
        let Some(message) = parse_fanout_message(sender_id, payload, len) else {
            metrics::FANOUT_PROBE_REPLIES_MALFORMED.incr();
            return;
        };
        let ctx = Context::new(ctx as *mut RedisModuleCtx);
        probe_reply_received(
            &ContextHost(&ctx),
            node_id_of(sender_id),
            message.header.request_id,
            message.header.required_features,
            message.buf,
            Instant::now(),
        );
    });
}

/// Runs `f` against an in-flight request. `f` reports whether it delivered an answer that
/// counts (see [`InFlightRequest::handle_response`]); only then is the request's outstanding
/// count decremented.
fn with_inflight_request<F>(host: &impl RpcHost, request_id: u64, f: F)
where
    F: FnOnce(&InFlightRequest) -> bool,
{
    let map = INFLIGHT_REQUESTS.pin();
    let Some(request) = map.get(&request_id) else {
        // Expected after a timeout: answers still arrive for a request that is gone.
        metrics::FANOUT_IGNORED_UNKNOWN_REQUEST.incr();
        log_debug(format!(
            "Failed to find inflight request for id {request_id}. Possible timeout.",
        ));
        return;
    };

    if f(request) {
        finish_inflight_request(host, request);
    }
}

/// Handles responses from other nodes in the cluster. The receiver is the original sender of
/// the request.
extern "C" fn on_response_received(
    ctx: *mut ValkeyModuleCtx,
    sender_id: *const c_char,
    _type: u8,
    payload: *const c_uchar,
    len: u32,
) {
    guard_callback("fanout response intake", || {
        let ctx = Context::new(ctx as *mut RedisModuleCtx);
        response_received(&ContextHost(&ctx), sender_id, payload, len)
    });
}

fn response_received(
    host: &impl RpcHost,
    sender_id: *const c_char,
    payload: *const c_uchar,
    len: u32,
) {
    let Some(message) = parse_fanout_message(sender_id, payload, len) else {
        return;
    };

    with_inflight_request(host, message.header.request_id, |request| {
        // Feature gate: a newer peer's response may demand envelope features
        // (e.g., a payload encoding) we cannot decode; fail this node's slice
        // of the request instead of misinterpreting the payload.
        if has_unsupported_features(message.header.required_features) {
            let err = FanoutError::unsupported_features();
            return request.handle_response(Err(err), sender_id);
        }
        request.handle_response(Ok(message.buf), sender_id)
    });
}

extern "C" fn on_error_received(
    ctx: *mut ValkeyModuleCtx,
    sender_id: *const c_char,
    _type: u8,
    payload: *const c_uchar,
    len: u32,
) {
    guard_callback("fanout error intake", || {
        let ctx = Context::new(ctx as *mut RedisModuleCtx);
        error_received(&ContextHost(&ctx), sender_id, payload, len)
    });
}

fn error_received(
    host: &impl RpcHost,
    sender_id: *const c_char,
    payload: *const c_uchar,
    len: u32,
) {
    let Some(message) = parse_fanout_message(sender_id, payload, len) else {
        return;
    };

    with_inflight_request(host, message.header.request_id, |request| {
        // Feature gate: mirror the response path — an error payload we cannot
        // decode per the demanded features still fails this node's slice.
        if has_unsupported_features(message.header.required_features) {
            let err = FanoutError::unsupported_features();
            return request.handle_response(Err(err), sender_id);
        }

        match FanoutError::deserialize(message.buf) {
            Ok(error) => {
                // A peer rejected us because its view of the cluster topology
                // differs from ours. Invalidate our local map so the next fanout
                // rebuilds it before targeting nodes.
                if error.kind == ErrorKind::ClusterMapMismatch {
                    mark_cluster_map_stale();
                }
                request.handle_response(Err(error), sender_id)
            }
            Err(_) => {
                metrics::FANOUT_ERROR_DECODE_FAILURES.incr();
                log_warning(format!(
                    "Failed to deserialize error response from node {}",
                    node_id_of(sender_id)
                ));
                let err = FanoutError::invalid_message();
                request.handle_response(Err(err), sender_id)
            }
        }
    });
}

/// Runs the body of a callback the server calls from C (a cluster-message
/// receiver or the request timer). Unwinding out of it would abort the server,
/// so a panic is logged and the callback returns instead.
fn guard_callback(what: &str, body: impl FnOnce()) {
    if panic::catch_unwind(AssertUnwindSafe(body)).is_err() {
        log_error(format!("cluster rpc: {what} panicked"));
    }
}

/// Registers a callback function to handle incoming cluster messages.
/// This should typically be called during module initialization (e.g., ValkeyModule_OnLoad).
///
/// ## Arguments
///
/// * `receiver_func` - The function pointer matching the expected signature
///   `ValkeyModuleClusterMessageReceiverFunc`.
///
/// ## Safety
///
/// The provided `receiver_func` must be valid for the lifetime of the module
/// and correctly handle the arguments passed by Valkey.
fn register_message_receiver(
    ctx: &Context,
    type_: u8,
    receiver_func: ValkeyModuleClusterMessageReceiver,
) {
    unsafe {
        ValkeyModule_RegisterClusterMessageReceiver
            .expect("ValkeyModule_RegisterClusterMessageReceiver is not available")(
            ctx.ctx as *mut ValkeyModuleCtx,
            type_,
            receiver_func,
        );
    }
}

/// Registers the cluster message handlers for request, response, and error messages.
/// This function should be called during module initialization
pub fn register_cluster_message_handlers(ctx: &Context) {
    // Register the cluster message handlers
    register_message_receiver(ctx, FANOUT_REQUEST_MESSAGE, Some(on_request_received));
    register_message_receiver(ctx, FANOUT_RESPONSE_MESSAGE, Some(on_response_received));
    register_message_receiver(ctx, FANOUT_ERROR_MESSAGE, Some(on_error_received));
    register_message_receiver(ctx, FANOUT_CANCEL_MESSAGE, Some(on_cancel_received));
    register_message_receiver(ctx, FANOUT_PROBE_MESSAGE, Some(on_probe_received));
    register_message_receiver(
        ctx,
        FANOUT_PROBE_REPLY_MESSAGE,
        Some(on_probe_reply_received),
    );
}

/// Held by every test that drives a probe or request-lifecycle function or asserts a fan-out
/// counter: cargo runs tests concurrently and the counters are process-global.
#[cfg(test)]
static FANOUT_LIFECYCLE_TEST_LOCK: Mutex<()> = Mutex::new(());

#[cfg(test)]
thread_local! {
    /// How many times this thread walked a request's targets for a tick (see
    /// [`InFlightRequest::eligible_targets`]).
    static ELIGIBLE_SCANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn eligible_scans() -> u64 {
    ELIGIBLE_SCANS.with(std::cell::Cell::get)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error_consts;

    fn never_called(_: &FanoutContext, _: &[u8], _: &mut Vec<u8>) -> FanoutResult {
        panic!("an expired request must not reach its handler");
    }

    fn operation(cancellable: bool) -> RegisteredOperation {
        RegisteredOperation {
            name: "test",
            run: never_called,
            cancellable,
        }
    }

    /// The timer's period is the time left to the command's deadline, rounded up to whole
    /// milliseconds (a timer cannot fire between two of them) and never below one.
    #[test]
    fn remaining_until_rounds_up_and_floors_at_one_ms() {
        let now = Instant::now();
        assert_eq!(
            remaining_until(now + Duration::from_micros(500), now),
            Duration::from_millis(1)
        );
        assert_eq!(
            remaining_until(now + Duration::from_micros(1_500), now),
            Duration::from_millis(2)
        );
        assert_eq!(remaining_until(now, now), Duration::from_millis(1));
        assert_eq!(
            remaining_until(now + Duration::from_millis(250), now),
            Duration::from_millis(250)
        );
        // A deadline already past is the floor, not an underflow.
        assert_eq!(
            remaining_until(now, now + Duration::from_secs(1)),
            Duration::from_millis(1)
        );
    }

    fn header(time_budget: Option<Duration>) -> FanoutMessageHeader {
        FanoutMessageHeader {
            request_id: 1,
            db: 0,
            handler: "mrange".to_string(),
            user: None,
            cluster_fingerprint: 0,
            required_features: 0,
            time_budget,
        }
    }

    /// The deadline counts from arrival, only for an operation that may be abandoned, and
    /// a budget no `Instant` can hold means none rather than a panic on the worker.
    #[test]
    fn request_deadline_counts_from_arrival_for_cancellable_operations() {
        let received = Instant::now();
        let budget = Duration::from_millis(250);

        assert_eq!(
            request_deadline(operation(true), Some(budget), received),
            Some(received + budget)
        );
        assert_eq!(request_deadline(operation(true), None, received), None);
        assert_eq!(
            request_deadline(operation(false), Some(budget), received),
            None,
            "a write never expires"
        );
        assert_eq!(
            request_deadline(operation(true), Some(Duration::MAX), received),
            None
        );
    }

    /// A cancellable request that waited out its budget in the queue is dropped before any
    /// GIL is taken or reply sent: its handler never runs.
    #[test]
    fn an_expired_request_is_dropped_unrun() {
        let before = metrics::FANOUT_DROPPED_EXPIRED.load(Ordering::Relaxed);

        let received = Instant::now() - Duration::from_millis(50);
        process_request_message(
            header(Some(Duration::from_millis(10))),
            operation(true),
            &[],
            NodeId::default(),
            received,
            None,
        );

        assert!(metrics::FANOUT_DROPPED_EXPIRED.load(Ordering::Relaxed) > before);
    }

    /// 0 is skipped whether the counter was seeded with it or wrapped onto it.
    #[test]
    fn request_ids_skip_zero() {
        let seeded_with_zero = AtomicU64::new(0);
        assert_eq!(next_id(&seeded_with_zero), 1);
        assert_eq!(next_id(&seeded_with_zero), 2);

        let about_to_wrap = AtomicU64::new(u64::MAX);
        assert_eq!(next_id(&about_to_wrap), u64::MAX);
        assert_eq!(next_id(&about_to_wrap), 1);
    }

    /// An error reply to the first id of a zero-seeded counter, in db 0, has no other field
    /// set, so its id is all that keeps the header from being empty, which the decoder rejects.
    #[test]
    fn an_error_reply_to_a_generated_id_decodes() {
        let id = next_id(&AtomicU64::new(0));
        let mut buf = Vec::new();
        serialize_request_message(&mut buf, id, 0, "", None, 0, None, &[]);

        let message = FanoutMessage::new(&buf).unwrap();
        assert_eq!(message.header.request_id, id);
    }

    /// `from_raw` reads a full node id, however short a string it is handed.
    fn node_id(hex_digit: u8) -> NodeId {
        node_id_of([hex_digit; 41].as_ptr().cast())
    }

    #[test]
    fn a_panicking_answer_handler_fails_its_share() {
        let sender = node_id(b'1');
        let target = NodeInfo {
            id: sender,
            shard_id: sender,
            location: crate::fanout::cluster_map::NodeLocation::Remote,
            ..placeholder_node()
        };
        let errors = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&errors);
        let request = InFlightRequest {
            id: 1,
            command: "test",
            db: 0,
            started: Instant::now(),
            deadline: Instant::now(),
            remote_targets: 1,
            targets: Arc::new(HashSet::from_iter([target])),
            response_handler: Box::new(move |res, _| match res {
                Ok(_) => panic!("command code panicked"),
                Err(e) => {
                    lock(&seen).push(e.to_string());
                    true
                }
            }),
            outstanding: AtomicU64::new(1),
            timer_id: AtomicU64::new(NO_TIMER),
            wake_at: Mutex::new(Instant::now()),
            probing: None,
            probes: Mutex::new(StdHashMap::new()),
            timed_out: AtomicBool::new(false),
            fanout_done: AtomicBool::new(false),
            responded: Mutex::new(HashSet::default()),
            unsent: Mutex::new(HashSet::default()),
        };

        // Counted as the node's answer, delivered as an error.
        assert!(request.handle_response(Ok(&[]), sender.raw_ptr()));
        assert_eq!(lock(&errors).len(), 1);
        // A second answer from the same node is still a duplicate.
        assert!(!request.handle_response(Ok(&[]), sender.raw_ptr()));
    }

    /// A send failure ends the fan-out before the send loop reaches the targets after it: those
    /// never had the request, so they get no cancel, and neither does a target that answered.
    #[test]
    fn cancels_go_only_to_targets_sent_the_request() {
        let remote = |digit| NodeInfo {
            id: node_id(digit),
            shard_id: node_id(digit),
            location: crate::fanout::cluster_map::NodeLocation::Remote,
            ..placeholder_node()
        };
        let local = NodeInfo {
            id: node_id(b'0'),
            shard_id: node_id(b'0'),
            ..placeholder_node()
        };
        let (waiting, answered, unsent) = (remote(b'1'), remote(b'2'), remote(b'3'));
        let request = InFlightRequest {
            id: 1,
            command: "test",
            db: 0,
            started: Instant::now(),
            deadline: Instant::now(),
            remote_targets: 3,
            targets: Arc::new(HashSet::from_iter([local, waiting, answered, unsent])),
            response_handler: Box::new(|_, _| true),
            outstanding: AtomicU64::new(3),
            timer_id: AtomicU64::new(NO_TIMER),
            wake_at: Mutex::new(Instant::now()),
            probing: None,
            probes: Mutex::new(StdHashMap::new()),
            timed_out: AtomicBool::new(false),
            fanout_done: AtomicBool::new(false),
            responded: Mutex::new(HashSet::from_iter([answered.id])),
            unsent: Mutex::new(HashSet::from_iter([unsent.id])),
        };

        assert_eq!(request.cancel_targets(), vec![waiting.id]);
    }

    #[test]
    fn a_panicking_callback_body_returns() {
        guard_callback("test callback", || panic!("boom"));
    }

    /// A cancel marks the request it names, from the requester that sent it, and nothing else:
    /// request ids are only unique per requester.
    #[test]
    fn a_cancel_marks_only_the_request_it_names() {
        let sender = node_id(b'a');
        let other = node_id(b'b');
        let request = register_read(sender, 7);
        let same_id_elsewhere = register_read(other, 7);
        let another_id = register_read(sender, 8);

        cancel_peer_request(sender, 7);

        assert!(request.entry.cancelled.load(Ordering::Relaxed));
        assert!(!same_id_elsewhere.entry.cancelled.load(Ordering::Relaxed));
        assert!(!another_id.entry.cancelled.load(Ordering::Relaxed));
    }

    fn register_read(sender: NodeId, request_id: u64) -> PeerRequest {
        PeerRequest::register(sender, request_id, 0, &operation(true), Instant::now())
    }

    fn listed(sender: NodeId, request_id: u64) -> Option<PeerRequestSummary> {
        peer_requests()
            .into_iter()
            .find(|request| request.sender == sender && request.id == request_id)
    }

    /// A write is tracked like a read, but a cancel that names it leaves it alone.
    #[test]
    fn a_write_is_tracked_but_never_cancelled() {
        let sender = node_id(b'f');
        let request = PeerRequest::register(sender, 13, 3, &operation(false), Instant::now());

        let summary = listed(sender, 13).expect("a write is tracked");
        assert_eq!(summary.command, "test");
        assert_eq!(summary.db, 3, "the requester's database");
        assert!(!summary.cancellable && !summary.running && !summary.cancelled);
        assert!(peer_request_count() >= 1);

        cancel_peer_request(sender, 13);
        assert!(!request.entry.cancelled.load(Ordering::Relaxed));
        assert!(!listed(sender, 13).unwrap().cancelled);

        drop(request);
        assert!(listed(sender, 13).is_none());
    }

    static WRITE_RAN: AtomicBool = AtomicBool::new(false);

    fn reports_running_then_gives_up(
        ctx: &FanoutContext,
        _: &[u8],
        _: &mut Vec<u8>,
    ) -> FanoutResult {
        let summary = listed(node_id(b'2'), 15).expect("tracked while it runs");
        assert!(summary.running);
        assert!(
            !ctx.expired(),
            "a write's handler must not see its cancel flag"
        );
        WRITE_RAN.store(true, Ordering::Relaxed);
        Err(ValkeyError::Str(error_consts::FANOUT_REQUESTER_GAVE_UP).into())
    }

    /// A request is queued until a worker picks it up, running from then on, and gone once
    /// it has been served. A write runs even if its cancel flag is somehow set: its handler
    /// never sees the flag.
    #[test]
    fn a_request_runs_and_is_forgotten_and_a_write_ignores_its_flag() {
        let sender = node_id(b'2');
        let write = RegisteredOperation {
            name: "test",
            run: reports_running_then_gives_up,
            cancellable: false,
        };
        let registration = PeerRequest::register(sender, 15, 0, &write, Instant::now());
        assert!(!listed(sender, 15).unwrap().running);
        registration.entry.cancelled.store(true, Ordering::Relaxed);

        process_request_message(
            header(None),
            write,
            &[],
            sender,
            Instant::now(),
            Some(registration),
        );

        assert!(WRITE_RAN.load(Ordering::Relaxed));
        assert!(listed(sender, 15).is_none());
    }

    /// A cancel can arrive after the answer has gone, and a finished request leaves no entry.
    #[test]
    fn a_finished_request_is_forgotten() {
        let sender = node_id(b'c');
        let request = register_read(sender, 9);
        assert!(PEER_REQUESTS.pin().contains_key(&(sender, 9)));

        drop(request);

        assert!(!PEER_REQUESTS.pin().contains_key(&(sender, 9)));
        cancel_peer_request(sender, 9);
    }

    /// A probe finds the request while this node is serving it, queued or running, and not after.
    #[test]
    fn a_probe_finds_a_registered_request_until_it_is_dropped() {
        let sender = node_id(b'7');
        let reg = register_read(sender, 21);
        assert!(peer_has_request(sender, 21));
        drop(reg);
        assert!(!peer_has_request(sender, 21));
    }

    #[test]
    fn probe_reply_payload_is_exactly_one_byte() {
        assert_eq!(parse_probe_reply(&[1]), Some(true));
        assert_eq!(parse_probe_reply(&[0]), Some(false));
        for bad in [&[][..], &[2], &[1, 0]] {
            assert_eq!(parse_probe_reply(bad), None);
        }
    }

    /// A probe demanding features this node lacks is not interpreted, so it gets no reply
    /// at all, even though the request it names is present.
    #[test]
    fn probe_with_unsupported_features_gets_no_answer() {
        let _g = FANOUT_LIFECYCLE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let sender = node_id(b'9');
        let _reg = register_read(sender, 22);
        let before = metrics::FANOUT_REJECTED_UNSUPPORTED_FEATURES.load(Ordering::Relaxed);
        assert_eq!(probe_answer(sender, 22, 1 << 63), None);
        assert_eq!(
            metrics::FANOUT_REJECTED_UNSUPPORTED_FEATURES.load(Ordering::Relaxed),
            before + 1
        );
        assert_eq!(probe_answer(sender, 22, 0), Some(1));
    }

    /// A request cancelled while it waited in the queue is dropped unrun, with its budget intact.
    #[test]
    fn a_cancelled_request_is_dropped_unrun() {
        let before = metrics::FANOUT_DROPPED_EXPIRED.load(Ordering::Relaxed);
        let sender = node_id(b'd');
        let registration = register_read(sender, 11);
        cancel_peer_request(sender, 11);

        process_request_message(
            header(Some(Duration::from_secs(60))),
            operation(true),
            &[],
            sender,
            Instant::now(),
            Some(registration),
        );

        assert!(metrics::FANOUT_DROPPED_EXPIRED.load(Ordering::Relaxed) > before);
        assert!(!PEER_REQUESTS.pin().contains_key(&(sender, 11)));
    }

    fn cancelled_while_running(_: &FanoutContext, _: &[u8], _: &mut Vec<u8>) -> FanoutResult {
        cancel_peer_request(node_id(b'e'), 1);
        Ok(())
    }

    /// A read that finishes after its cancel has an answer nobody wants: it is not sent, which
    /// would need the GIL here, and not counted as served.
    #[test]
    fn an_answer_finished_after_a_cancel_is_discarded() {
        let discarded = metrics::FANOUT_ANSWERS_DISCARDED.load(Ordering::Relaxed);
        let served = metrics::FANOUT_SERVED_OK.load(Ordering::Relaxed);
        let sender = node_id(b'e');

        process_request_message(
            header(Some(Duration::from_secs(60))),
            RegisteredOperation {
                name: "test",
                run: cancelled_while_running,
                cancellable: true,
            },
            &[],
            sender,
            Instant::now(),
            Some(register_read(sender, 1)),
        );

        assert_eq!(
            metrics::FANOUT_ANSWERS_DISCARDED.load(Ordering::Relaxed),
            discarded + 1
        );
        assert_eq!(metrics::FANOUT_SERVED_OK.load(Ordering::Relaxed), served);
    }

    fn gives_up_mid_read(_: &FanoutContext, _: &[u8], _: &mut Vec<u8>) -> FanoutResult {
        Err(ValkeyError::Str(error_consts::FANOUT_REQUESTER_GAVE_UP).into())
    }

    /// A read abandoned at its deadline is not a handler failure, and like a request dropped
    /// from the queue it gets no reply: nothing here takes the GIL to send one.
    #[test]
    fn a_read_abandoned_at_its_deadline_is_counted_and_not_answered() {
        let abandoned = metrics::FANOUT_ABANDONED_EXPIRED.load(Ordering::Relaxed);
        let failed = metrics::FANOUT_SERVED_ERRORS.load(Ordering::Relaxed);

        process_request_message(
            header(Some(Duration::from_secs(60))),
            RegisteredOperation {
                name: "test",
                run: gives_up_mid_read,
                cancellable: true,
            },
            &[],
            NodeId::default(),
            Instant::now(),
            None,
        );

        assert!(metrics::FANOUT_ABANDONED_EXPIRED.load(Ordering::Relaxed) > abandoned);
        assert_eq!(
            metrics::FANOUT_SERVED_ERRORS.load(Ordering::Relaxed),
            failed
        );
    }

    // --- request lifecycle, through a fake host -------------------------------------------

    /// One server call the request lifecycle made, in the order it made them.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum HostCall {
        StopTimer(u64),
        ArmTimer(Duration, u64),
        Send {
            msg_type: u8,
            request_id: u64,
            to: NodeId,
        },
        ReportStopFailure(u64),
    }

    /// Records every server call instead of making it. Sends succeed and stops find their timer
    /// unless told otherwise.
    #[derive(Default)]
    struct FakeHost {
        calls: std::cell::RefCell<Vec<HostCall>>,
        refuse_sends: bool,
        /// Refuses liveness probes only; every other message is accepted.
        refuse_probes: bool,
        missing_timers: HashSet<u64>,
        next_timer: AtomicU64,
    }

    impl FakeHost {
        fn calls(&self) -> Vec<HostCall> {
            self.calls.borrow().clone()
        }

        /// The nodes sent a cancel, sorted.
        fn cancelled(&self) -> Vec<NodeId> {
            let mut nodes: Vec<NodeId> = self
                .calls()
                .into_iter()
                .filter_map(|call| match call {
                    HostCall::Send {
                        msg_type: FANOUT_CANCEL_MESSAGE,
                        to,
                        ..
                    } => Some(to),
                    _ => None,
                })
                .collect();
            nodes.sort_unstable_by_key(|node| node.to_string());
            nodes
        }

        fn stops(&self) -> Vec<u64> {
            self.calls()
                .into_iter()
                .filter_map(|call| match call {
                    HostCall::StopTimer(id) => Some(id),
                    _ => None,
                })
                .collect()
        }
    }

    impl RpcHost for FakeHost {
        fn stop_timer(&self, id: u64) -> bool {
            self.calls.borrow_mut().push(HostCall::StopTimer(id));
            !self.missing_timers.contains(&id)
        }

        fn arm_timer(&self, period: Duration, request_id: u64) -> u64 {
            self.calls
                .borrow_mut()
                .push(HostCall::ArmTimer(period, request_id));
            1000 + self.next_timer.fetch_add(1, Ordering::Relaxed)
        }

        fn send(&self, msg_type: u8, request_id: u64, to: &NodeId, _payload: &[u8]) -> bool {
            self.calls.borrow_mut().push(HostCall::Send {
                msg_type,
                request_id,
                to: *to,
            });
            !(self.refuse_sends || (self.refuse_probes && msg_type == FANOUT_PROBE_MESSAGE))
        }

        fn report_stop_failure(&self, id: u64) {
            self.calls
                .borrow_mut()
                .push(HostCall::ReportStopFailure(id));
        }
    }

    fn lifecycle_lock() -> std::sync::MutexGuard<'static, ()> {
        FANOUT_LIFECYCLE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn remote(digit: u8) -> NodeInfo {
        NodeInfo {
            id: node_id(digit),
            shard_id: node_id(digit),
            location: crate::fanout::cluster_map::NodeLocation::Remote,
            ..placeholder_node()
        }
    }

    /// A request for the registered operation `command` (`"cmd:card"` is cancellable,
    /// `"cmd:mdel"` a write), past its deadline, with no timer and a handler that accepts
    /// anything. Its id is set by [`register`].
    fn test_request(
        command: &'static str,
        targets: &[NodeInfo],
        responded: &[NodeId],
    ) -> InFlightRequest {
        let remote_targets = targets.iter().filter(|node| !node.is_local()).count();
        let now = Instant::now();
        InFlightRequest {
            id: 0,
            command,
            db: 0,
            started: now - Duration::from_secs(1),
            deadline: now,
            remote_targets,
            targets: Arc::new(targets.iter().copied().collect()),
            response_handler: Box::new(|_, _| true),
            outstanding: AtomicU64::new((remote_targets - responded.len()) as u64),
            timer_id: AtomicU64::new(NO_TIMER),
            wake_at: Mutex::new(Instant::now()),
            probing: None,
            probes: Mutex::new(StdHashMap::new()),
            timed_out: AtomicBool::new(false),
            fanout_done: AtomicBool::new(false),
            responded: Mutex::new(responded.iter().copied().collect()),
            unsent: Mutex::new(HashSet::default()),
        }
    }

    /// Puts `request` in flight as `id`, which must be unique across the test binary: tests run
    /// concurrently against the one global map.
    fn register(id: u64, mut request: InFlightRequest) -> u64 {
        request.id = id;
        INFLIGHT_REQUESTS.pin().insert(id, request);
        id
    }

    fn in_flight(id: u64) -> bool {
        INFLIGHT_REQUESTS.pin().contains_key(&id)
    }

    fn silent(target: &NodeInfo) -> FanoutError {
        FanoutError::node_silent(target, Duration::from_millis(1000))
    }

    /// The firing timer is consumed by the server: its callback never stops it, whatever the
    /// path it takes, and the rest of the timeout runs as before.
    #[test]
    fn timeout_never_stops_its_own_firing_timer() {
        let _g = lifecycle_lock();
        let (a, b, answered) = (remote(b'1'), remote(b'2'), remote(b'3'));
        let request = test_request("cmd:card", &[a, b, answered], &[answered.id]);
        request.timer_id.store(7, Ordering::Relaxed);
        let id = register(0x7000_0001, request);
        let host = FakeHost::default();

        request_timer_fired(&host, id);

        assert!(host.stops().is_empty(), "calls: {:?}", host.calls());
        assert!(!in_flight(id));
        assert_eq!(host.cancelled(), vec![a.id, b.id]);
    }

    /// An abort cancels the silent target's share too, stops the armed timer and forgets the
    /// request, without counting the failure as that target's answer.
    #[test]
    fn abort_sends_a_cancel_to_the_silent_target_and_removes_the_request() {
        let _g = lifecycle_lock();
        let target = remote(b'4');
        let request = test_request("cmd:card", &[target], &[]);
        request.timer_id.store(9, Ordering::Relaxed);
        let id = register(0x7000_0002, request);
        let host = FakeHost::default();

        let map = INFLIGHT_REQUESTS.pin();
        let request = map.get(&id).unwrap();
        assert!(abort_rpc(&host, request, silent(&target), &target));

        assert_eq!(
            host.calls(),
            vec![
                HostCall::Send {
                    msg_type: FANOUT_CANCEL_MESSAGE,
                    request_id: id,
                    to: target.id,
                },
                HostCall::StopTimer(9),
            ]
        );
        assert!(lock(&request.responded).is_empty());
        assert_eq!(request.outstanding.load(Ordering::Relaxed), 1);
        assert!(!map.contains_key(&id));
    }

    /// The handler is told which node failed, not the local stand-in the timeout uses.
    #[test]
    fn abort_delivers_the_real_node() {
        let _g = lifecycle_lock();
        let target = remote(b'5');
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let mut request = test_request("cmd:card", &[target], &[]);
        request.response_handler = Box::new(move |res, node| {
            lock(&record).push((res.err().map(|e| e.kind), *node));
            false
        });
        let id = register(0x7000_0003, request);
        let host = FakeHost::default();

        let map = INFLIGHT_REQUESTS.pin();
        abort_rpc(&host, map.get(&id).unwrap(), silent(&target), &target);

        let seen = lock(&seen);
        assert_eq!(seen.len(), 1);
        let (kind, node) = seen[0];
        assert_eq!(kind, Some(ErrorKind::NodeUnreachable));
        assert_eq!(node, target);
        assert_eq!(
            node.location,
            crate::fanout::cluster_map::NodeLocation::Remote
        );
        assert_ne!(node, placeholder_node());
    }

    /// A handler that panics while the abort is delivered must not leave the request claimed
    /// but still registered, its shares running and its timer armed.
    #[test]
    fn a_panicking_handler_during_abort_still_runs_the_whole_tail() {
        let _g = lifecycle_lock();
        let target = remote(b'6');
        let mut request = test_request("cmd:card", &[target], &[]);
        request.response_handler = Box::new(|_, _| panic!("command code panicked"));
        request.timer_id.store(11, Ordering::Relaxed);
        let id = register(0x7000_0004, request);
        let host = FakeHost::default();

        let map = INFLIGHT_REQUESTS.pin();
        let request = map.get(&id).unwrap();
        assert!(abort_rpc(&host, request, silent(&target), &target));

        assert_eq!(host.cancelled(), vec![target.id]);
        assert_eq!(host.stops(), vec![11]);
        assert!(!map.contains_key(&id));
        assert!(request.timed_out.load(Ordering::Relaxed));
    }

    /// Only the first abort of a request does anything.
    #[test]
    fn abort_is_claimed_once() {
        let _g = lifecycle_lock();
        let target = remote(b'8');
        let delivered = Arc::new(AtomicU64::new(0));
        let count = Arc::clone(&delivered);
        let mut request = test_request("cmd:card", &[target], &[]);
        request.response_handler = Box::new(move |_, _| {
            count.fetch_add(1, Ordering::Relaxed);
            false
        });
        request.timer_id.store(12, Ordering::Relaxed);
        let id = register(0x7000_0005, request);
        let host = FakeHost::default();

        let map = INFLIGHT_REQUESTS.pin();
        let request = map.get(&id).unwrap();
        assert!(abort_rpc(&host, request, silent(&target), &target));
        let after_first = host.calls();

        assert!(!abort_rpc(&host, request, silent(&target), &target));

        assert_eq!(delivered.load(Ordering::Relaxed), 1);
        assert_eq!(host.calls(), after_first);
    }

    /// A cancel the bus refuses is counted apart from the ones it accepts.
    #[test]
    fn a_refused_cancel_is_counted() {
        let _g = lifecycle_lock();
        let target = remote(b'a');
        let id = register(0x7000_0006, test_request("cmd:card", &[target], &[]));
        let host = FakeHost {
            refuse_sends: true,
            ..FakeHost::default()
        };
        let failures = metrics::FANOUT_CANCEL_SEND_FAILURES.load(Ordering::Relaxed);
        let sent = metrics::FANOUT_CANCELS_SENT.load(Ordering::Relaxed);

        let map = INFLIGHT_REQUESTS.pin();
        abort_rpc(&host, map.get(&id).unwrap(), silent(&target), &target);

        assert_eq!(
            host.cancelled(),
            vec![target.id],
            "the cancel was attempted"
        );
        assert_eq!(
            metrics::FANOUT_CANCEL_SEND_FAILURES.load(Ordering::Relaxed),
            failures + 1
        );
        assert_eq!(metrics::FANOUT_CANCELS_SENT.load(Ordering::Relaxed), sent);
    }

    /// No timer, nothing to stop: inside the timer's own callback this is what keeps cleanup
    /// from stopping the firing timer.
    #[test]
    fn cancel_timer_skips_no_timer() {
        let _g = lifecycle_lock();
        let target = remote(b'b');
        let id = register(0x7000_0007, test_request("cmd:card", &[target], &[]));
        let host = FakeHost::default();

        let map = INFLIGHT_REQUESTS.pin();
        let request = map.get(&id).unwrap();
        request.cancel_timer(&host);
        assert!(host.calls().is_empty());

        abort_rpc(&host, request, silent(&target), &target);
        assert!(host.stops().is_empty(), "calls: {:?}", host.calls());
        assert!(!map.contains_key(&id));
    }

    /// A write runs to the end on the shards that have it: its timeout sends no cancel.
    #[test]
    fn a_write_gets_no_cancel() {
        let _g = lifecycle_lock();
        let id = register(
            0x7000_0008,
            test_request("cmd:mdel", &[remote(b'c'), remote(b'd')], &[]),
        );
        let host = FakeHost::default();

        request_timer_fired(&host, id);

        assert!(host.cancelled().is_empty(), "calls: {:?}", host.calls());
        assert!(!in_flight(id));
    }

    /// A cleanup stop that finds no timer still forgets the request, and is reported once,
    /// after the stop.
    #[test]
    fn a_failed_stop_on_cleanup_is_reported() {
        let _g = lifecycle_lock();
        let target = remote(b'e');
        let request = test_request("cmd:card", &[target], &[]);
        request.timer_id.store(7, Ordering::Relaxed);
        let id = register(0x7000_0009, request);
        let host = FakeHost {
            missing_timers: HashSet::from_iter([7]),
            ..FakeHost::default()
        };

        let map = INFLIGHT_REQUESTS.pin();
        abort_rpc(&host, map.get(&id).unwrap(), silent(&target), &target);

        assert!(!map.contains_key(&id));
        let calls = host.calls();
        let reports: Vec<usize> = (0..calls.len())
            .filter(|&i| calls[i] == HostCall::ReportStopFailure(7))
            .collect();
        assert_eq!(reports.len(), 1, "calls: {calls:?}");
        let stop = calls
            .iter()
            .position(|call| *call == HostCall::StopTimer(7));
        assert!(
            stop.is_some_and(|stop| stop < reports[0]),
            "calls: {calls:?}"
        );
    }

    /// Stopping alone reports nothing: a caller that arms a new timer reports after the arm.
    #[test]
    fn stopping_the_current_timer_leaves_the_report_to_the_caller() {
        let _g = lifecycle_lock();
        let request = test_request("cmd:card", &[remote(b'f')], &[]);
        request.timer_id.store(7, Ordering::Relaxed);
        let host = FakeHost {
            missing_timers: HashSet::from_iter([7]),
            ..FakeHost::default()
        };

        assert_eq!(request.stop_current_timer(&host), Some(7));
        assert_eq!(host.calls(), vec![HostCall::StopTimer(7)]);
    }

    // --- liveness probes: ticks, replies and re-arming ----------------------------------------

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn probe_cfg(interval_ms: u64, timeout_ms: u64) -> ProbeConfig {
        ProbeConfig {
            interval: ms(interval_ms),
            timeout: ms(timeout_ms),
        }
    }

    fn local(digit: u8) -> NodeInfo {
        NodeInfo {
            id: node_id(digit),
            shard_id: node_id(digit),
            ..placeholder_node()
        }
    }

    fn count(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }

    /// A cancellable read probed every 250 ms with a 1000 ms probe timeout, started a second
    /// ago, its deadline ten seconds away and its timer armed for that deadline.
    fn probed_request(targets: &[NodeInfo], responded: &[NodeId]) -> InFlightRequest {
        let mut request = test_request("cmd:card", targets, responded);
        request.deadline = Instant::now() + Duration::from_secs(10);
        request.probing = Some(probe_cfg(250, 1000));
        request.wake_at = Mutex::new(request.deadline);
        request
    }

    fn set_probe(request: &InFlightRequest, node: NodeId, state: ProbeState) {
        lock(&request.probes).insert(node, state);
    }

    fn probe_of(id: u64, node: NodeId) -> Option<ProbeState> {
        let map = INFLIGHT_REQUESTS.pin();
        map.get(&id)
            .and_then(|request| lock(&request.probes).get(&node).copied())
    }

    fn wake_at_of(id: u64) -> Instant {
        let map = INFLIGHT_REQUESTS.pin();
        let request = map.get(&id).expect("request is registered");
        *lock(&request.wake_at)
    }

    fn reply(host: &FakeHost, sender: NodeId, id: u64, payload: &[u8]) {
        probe_reply_received(host, sender, id, 0, payload, Instant::now());
    }

    type Deliveries = Arc<Mutex<Vec<(Option<(ErrorKind, String)>, NodeInfo)>>>;

    /// Records everything the response handler is handed.
    fn record_deliveries(request: &mut InFlightRequest) -> Deliveries {
        let seen: Deliveries = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        request.response_handler = Box::new(move |res, node| {
            let err = res.err().map(|e| (e.kind, e.to_string()));
            lock(&record).push((err, *node));
            true
        });
        seen
    }

    fn probes_sent_to(host: &FakeHost) -> Vec<NodeId> {
        host.calls()
            .into_iter()
            .filter_map(|call| match call {
                HostCall::Send {
                    msg_type: FANOUT_PROBE_MESSAGE,
                    to,
                    ..
                } => Some(to),
                _ => None,
            })
            .collect()
    }

    fn arms(host: &FakeHost) -> Vec<Duration> {
        host.calls()
            .into_iter()
            .filter_map(|call| match call {
                HostCall::ArmTimer(period, _) => Some(period),
                _ => None,
            })
            .collect()
    }

    /// Every stale reply is counted as received and as stale, and makes no server call.
    fn assert_stale(host: &FakeHost, sender: NodeId, id: u64, payload: &[u8]) {
        let received = count(&metrics::FANOUT_PROBE_REPLIES_RECEIVED);
        let stale = count(&metrics::FANOUT_PROBE_REPLIES_STALE);
        reply(host, sender, id, payload);
        assert_eq!(count(&metrics::FANOUT_PROBE_REPLIES_RECEIVED), received + 1);
        assert_eq!(count(&metrics::FANOUT_PROBE_REPLIES_STALE), stale + 1);
        assert!(host.calls().is_empty(), "calls: {:?}", host.calls());
    }

    #[test]
    fn reply_without_outstanding_probe_is_stale() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let id = register(0x7000_0100, probed_request(&[a], &[]));
        let host = FakeHost::default();

        assert_stale(&host, a.id, id, &[1]);
        assert_eq!(
            probe_of(id, a.id),
            None,
            "a stale reply sets no probe state"
        );
        assert!(in_flight(id));
    }

    #[test]
    fn reply_from_a_responded_target_is_stale() {
        let _g = lifecycle_lock();
        let (a, b) = (remote(b'1'), remote(b'2'));
        let request = probed_request(&[a, b], &[a.id]);
        let sent_at = Instant::now();
        set_probe(&request, a.id, ProbeState::Outstanding { sent_at });
        let id = register(0x7000_0101, request);
        let host = FakeHost::default();

        assert_stale(&host, a.id, id, &[0]);
        assert_eq!(
            probe_of(id, a.id),
            Some(ProbeState::Outstanding { sent_at })
        );
        assert!(
            in_flight(id),
            "an answered target's \"unknown\" is not an answer lost"
        );
    }

    #[test]
    fn reply_for_a_gone_request_is_stale() {
        let _g = lifecycle_lock();
        let host = FakeHost::default();
        assert_stale(&host, node_id(b'1'), 0x7000_0102, &[1]);
    }

    /// Only the request's own remote targets can answer its probes: a reply from any other node,
    /// or from the local target, changes nothing, even where that node has a probe outstanding.
    #[test]
    fn reply_from_a_node_outside_the_targets_is_stale() {
        let _g = lifecycle_lock();
        let (a, me) = (remote(b'1'), local(b'0'));
        let request = probed_request(&[a, me], &[]);
        let sent_at = Instant::now();
        set_probe(&request, a.id, ProbeState::Outstanding { sent_at });
        set_probe(&request, me.id, ProbeState::Outstanding { sent_at });
        let wake_at = *lock(&request.wake_at);
        let id = register(0x7000_0103, request);
        let host = FakeHost::default();

        assert_stale(&host, node_id(b'9'), id, &[1]);
        assert_stale(&host, me.id, id, &[1]);

        let map = INFLIGHT_REQUESTS.pin();
        let request = map.get(&id).unwrap();
        assert_eq!(
            *lock(&request.probes),
            std::collections::HashMap::from([
                (a.id, ProbeState::Outstanding { sent_at }),
                (me.id, ProbeState::Outstanding { sent_at }),
            ])
        );
        assert_eq!(*lock(&request.wake_at), wake_at);
    }

    #[test]
    fn silent_tick_counts_once() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let mut request = probed_request(&[a], &[]);
        let seen = record_deliveries(&mut request);
        let sent_at = Instant::now() - ms(1500);
        set_probe(&request, a.id, ProbeState::Outstanding { sent_at });
        let id = register(0x7000_0104, request);
        let host = FakeHost::default();
        let silent_before = count(&metrics::FANOUT_PROBE_FAILURES_SILENT);

        request_timer_fired(&host, id);
        assert_eq!(
            count(&metrics::FANOUT_PROBE_FAILURES_SILENT),
            silent_before + 1
        );
        assert!(!in_flight(id));
        let seen_now = lock(&seen).clone();
        assert_eq!(seen_now.len(), 1);
        let (err, node) = &seen_now[0];
        assert_eq!(
            err.as_ref().map(|(_, text)| text.clone()),
            Some(FanoutError::node_silent(&a, ms(1000)).to_string())
        );
        assert_eq!(*node, a);

        request_timer_fired(&host, id);
        assert_eq!(
            count(&metrics::FANOUT_PROBE_FAILURES_SILENT),
            silent_before + 1
        );
        assert_eq!(lock(&seen).len(), 1);
    }

    #[test]
    fn unknown_reply_counts_once() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let request = probed_request(&[a], &[]);
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: Instant::now(),
            },
        );
        let id = register(0x7000_0105, request);
        let host = FakeHost::default();
        let unknown = count(&metrics::FANOUT_PROBE_FAILURES_UNKNOWN);
        let stale = count(&metrics::FANOUT_PROBE_REPLIES_STALE);

        reply(&host, a.id, id, &[0]);
        assert_eq!(count(&metrics::FANOUT_PROBE_FAILURES_UNKNOWN), unknown + 1);
        assert_eq!(count(&metrics::FANOUT_PROBE_REPLIES_STALE), stale);
        assert!(!in_flight(id));

        reply(&host, a.id, id, &[0]);
        assert_eq!(count(&metrics::FANOUT_PROBE_FAILURES_UNKNOWN), unknown + 1);
        assert_eq!(count(&metrics::FANOUT_PROBE_REPLIES_STALE), stale + 1);
    }

    #[test]
    fn malformed_reply_is_counted_and_ignored() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let request = probed_request(&[a], &[]);
        let sent_at = Instant::now();
        set_probe(&request, a.id, ProbeState::Outstanding { sent_at });
        let id = register(0x7000_0106, request);
        let host = FakeHost::default();

        for payload in [&[2][..], &[], &[1, 1]] {
            let malformed = count(&metrics::FANOUT_PROBE_REPLIES_MALFORMED);
            let received = count(&metrics::FANOUT_PROBE_REPLIES_RECEIVED);
            reply(&host, a.id, id, payload);
            assert_eq!(
                count(&metrics::FANOUT_PROBE_REPLIES_MALFORMED),
                malformed + 1,
                "payload {payload:?}"
            );
            assert_eq!(count(&metrics::FANOUT_PROBE_REPLIES_RECEIVED), received);
        }
        assert!(host.calls().is_empty(), "calls: {:?}", host.calls());
        assert_eq!(
            probe_of(id, a.id),
            Some(ProbeState::Outstanding { sent_at })
        );
    }

    /// A reply demanding envelope features this node lacks is never interpreted: it can neither
    /// keep a target alive nor end the read.
    #[test]
    fn unsupported_reply_is_ignored() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let mut request = probed_request(&[a], &[]);
        let seen = record_deliveries(&mut request);
        let sent_at = Instant::now();
        set_probe(&request, a.id, ProbeState::Outstanding { sent_at });
        let id = register(0x7000_0107, request);
        let host = FakeHost::default();

        for payload in [[1], [0]] {
            let rejected = count(&metrics::FANOUT_REJECTED_UNSUPPORTED_FEATURES);
            let received = count(&metrics::FANOUT_PROBE_REPLIES_RECEIVED);
            let malformed = count(&metrics::FANOUT_PROBE_REPLIES_MALFORMED);
            let stale = count(&metrics::FANOUT_PROBE_REPLIES_STALE);
            probe_reply_received(&host, a.id, id, 1 << 63, &payload, Instant::now());
            assert_eq!(
                count(&metrics::FANOUT_REJECTED_UNSUPPORTED_FEATURES),
                rejected + 1
            );
            assert_eq!(count(&metrics::FANOUT_PROBE_REPLIES_RECEIVED), received);
            assert_eq!(count(&metrics::FANOUT_PROBE_REPLIES_MALFORMED), malformed);
            assert_eq!(count(&metrics::FANOUT_PROBE_REPLIES_STALE), stale);
            assert_eq!(
                probe_of(id, a.id),
                Some(ProbeState::Outstanding { sent_at })
            );
            assert!(host.calls().is_empty(), "calls: {:?}", host.calls());
            assert!(in_flight(id));
            assert!(lock(&seen).is_empty(), "nothing delivered, no answer lost");
        }
    }

    #[test]
    fn answer_lost_delivers_the_resolved_target() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let mut request = probed_request(&[a, local(b'0')], &[]);
        let seen = record_deliveries(&mut request);
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: Instant::now(),
            },
        );
        let id = register(0x7000_0108, request);
        let host = FakeHost::default();

        reply(&host, a.id, id, &[0]);

        let seen = lock(&seen);
        assert_eq!(seen.len(), 1);
        let (err, node) = &seen[0];
        assert_eq!(
            err.as_ref().map(|(kind, text)| (*kind, text.clone())),
            Some((
                ErrorKind::AnswerLost,
                FanoutError::answer_lost(&a).to_string()
            ))
        );
        assert_eq!(*node, a);
        assert_eq!(
            node.location,
            crate::fanout::cluster_map::NodeLocation::Remote
        );
        assert_ne!(*node, placeholder_node());
    }

    /// A well-formed reply that reaches a probed target's request at or after its command
    /// deadline runs the ordinary timeout's tail, not the answer-lost one: the armed timer is
    /// stopped through the host and not re-armed, the request is forgotten, the timeout is
    /// counted and delivered once.
    #[test]
    fn reply_after_deadline_runs_the_timeout_tail() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let mut request = probed_request(&[a], &[]);
        let seen = record_deliveries(&mut request);
        request.deadline = Instant::now();
        request.timer_id.store(7, Ordering::Relaxed);
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: Instant::now() - ms(500),
            },
        );
        let deadline = request.deadline;
        let id = register(0x7000_0200, request);
        let host = FakeHost::default();
        let timeouts = count(&metrics::FANOUT_RPC_TIMEOUTS);
        let unknown = count(&metrics::FANOUT_PROBE_FAILURES_UNKNOWN);

        probe_reply_received(&host, a.id, id, 0, &[1], deadline);

        assert_eq!(host.stops(), vec![7], "calls: {:?}", host.calls());
        assert!(arms(&host).is_empty(), "calls: {:?}", host.calls());
        assert!(!in_flight(id));
        assert_eq!(count(&metrics::FANOUT_RPC_TIMEOUTS), timeouts + 1);
        assert_eq!(count(&metrics::FANOUT_PROBE_FAILURES_UNKNOWN), unknown);
        let seen = lock(&seen);
        assert_eq!(seen.len(), 1, "delivered once: {seen:?}");
        assert_eq!(
            seen[0].0.as_ref().map(|(kind, _)| *kind),
            Some(ErrorKind::Timeout)
        );
    }

    /// A request built for the decision tests: started at `t0`, its deadline at `t0 + 5 s`, its
    /// timer armed for `wake_at`, probed with `cfg`; never registered.
    fn decided_request(
        t0: Instant,
        targets: &[NodeInfo],
        cfg: ProbeConfig,
        wake_at: Instant,
    ) -> InFlightRequest {
        let mut request = test_request("cmd:card", targets, &[]);
        request.started = t0;
        request.deadline = t0 + ms(5000);
        request.probing = Some(cfg);
        request.wake_at = Mutex::new(wake_at);
        request
    }

    #[test]
    fn reply_after_deadline_is_a_timeout() {
        let t0 = Instant::now();
        let a = remote(b'1');
        let request = decided_request(t0, &[a], probe_cfg(250, 1000), t0 + ms(5000));
        for now in [request.deadline, request.deadline + ms(1)] {
            for present in [true, false] {
                set_probe(
                    &request,
                    a.id,
                    ProbeState::Outstanding {
                        sent_at: t0 + ms(4500),
                    },
                );
                assert_eq!(
                    decide_probe_reply(&request, &a.id, present, now),
                    ProbeReplyOutcome::TimedOut,
                    "present {present}"
                );
            }
        }
    }

    /// A reply processed after its probe expired, but before the timer acted on the expiry,
    /// still keeps the target alive.
    #[test]
    fn late_present_reply_after_expiry_is_accepted() {
        let t0 = Instant::now();
        let a = remote(b'1');
        let request = decided_request(t0, &[a], probe_cfg(250, 1000), t0 + ms(1250));
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: t0 + ms(250),
            },
        );

        let outcome = decide_probe_reply(&request, &a.id, true, t0 + ms(1300));

        assert!(
            matches!(outcome, ProbeReplyOutcome::Kept { .. }),
            "{outcome:?}"
        );
        assert_eq!(
            lock(&request.probes).get(&a.id),
            Some(&ProbeState::Idle {
                next_at: t0 + ms(1550)
            })
        );
    }

    #[test]
    fn unknown_reply_is_answer_lost() {
        let t0 = Instant::now();
        let a = remote(b'1');
        let request = decided_request(t0, &[a], probe_cfg(250, 1000), t0 + ms(1250));
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: t0 + ms(250),
            },
        );

        assert_eq!(
            decide_probe_reply(&request, &a.id, false, t0 + ms(400)),
            ProbeReplyOutcome::Lost
        );
    }

    #[test]
    fn present_reply_rearms_only_when_earlier() {
        let t0 = Instant::now();
        let a = remote(b'1');
        let now = t0 + ms(300);

        let request = decided_request(t0, &[a], probe_cfg(250, 1000), t0 + ms(2000));
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: t0 + ms(250),
            },
        );
        assert_eq!(
            decide_probe_reply(&request, &a.id, true, now),
            ProbeReplyOutcome::Kept {
                rearm: Some(now + ms(250))
            }
        );

        let request = decided_request(t0, &[a], probe_cfg(250, 1000), t0 + ms(400));
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: t0 + ms(250),
            },
        );
        assert_eq!(
            decide_probe_reply(&request, &a.id, true, now),
            ProbeReplyOutcome::Kept { rearm: None }
        );
    }

    /// A node id of 40 hex digits spelling `n`.
    fn numbered_node(n: usize) -> NodeInfo {
        let mut buf = format!("{n:040x}").into_bytes();
        buf.push(0);
        let id = node_id_of(buf.as_ptr().cast());
        NodeInfo {
            id,
            shard_id: id,
            location: crate::fanout::cluster_map::NodeLocation::Remote,
            ..placeholder_node()
        }
    }

    /// A "present" reply is O(1): it never walks the request's targets (that would make a
    /// round of replies O(N²)).
    #[test]
    fn present_reply_does_not_scan_targets() {
        let t0 = Instant::now();
        let targets: Vec<NodeInfo> = (1..=1000).map(numbered_node).collect();
        let request = decided_request(t0, &targets, probe_cfg(250, 1000), t0 + ms(1250));
        let sender = targets[500].id;
        set_probe(
            &request,
            sender,
            ProbeState::Outstanding {
                sent_at: t0 + ms(250),
            },
        );

        // The seam counts: one scan finds every target eligible.
        let before = eligible_scans();
        assert_eq!(request.eligible_targets().len(), 1000);
        assert_eq!(eligible_scans(), before + 1);

        let before = eligible_scans();
        let outcome = decide_probe_reply(&request, &sender, true, t0 + ms(300));
        assert!(
            matches!(outcome, ProbeReplyOutcome::Kept { .. }),
            "{outcome:?}"
        );
        assert_eq!(eligible_scans(), before);
    }

    /// A re-arm leaves exactly one timer to stop: the disconnect stops the new one, not the old
    /// one a second time.
    #[test]
    fn disconnect_after_rearm_stops_current_timer() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let request = probed_request(&[a], &[]);
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: Instant::now(),
            },
        );
        let id = register(0x7000_0109, request);
        let host = FakeHost::default();

        let x = {
            let map = INFLIGHT_REQUESTS.pin();
            let request = map.get(&id).unwrap();
            arm(&host, request, Instant::now() + Duration::from_secs(5));
            request.timer_id.load(Ordering::Relaxed)
        };
        reply(&host, a.id, id, &[1]);
        let y = INFLIGHT_REQUESTS
            .pin()
            .get(&id)
            .unwrap()
            .timer_id
            .load(Ordering::Relaxed);
        assert_ne!(x, y);

        abandon_inflight_request_with_host(&host, id);

        assert_eq!(host.stops(), vec![x, y]);
        assert!(!in_flight(id));
    }

    #[test]
    fn unknown_reply_stops_timer_removes_request_and_ignores_the_late_answer() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let mut request = probed_request(&[a], &[]);
        let seen = record_deliveries(&mut request);
        request.timer_id.store(7, Ordering::Relaxed);
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: Instant::now(),
            },
        );
        let id = register(0x7000_010a, request);
        let host = FakeHost::default();

        reply(&host, a.id, id, &[0]);

        assert_eq!(host.stops(), vec![7]);
        assert!(!in_flight(id));
        assert_eq!(lock(&seen).len(), 1);
        assert_eq!(
            lock(&seen)[0].0.as_ref().map(|(kind, _)| *kind),
            Some(ErrorKind::AnswerLost)
        );

        let ignored = count(&metrics::FANOUT_IGNORED_UNKNOWN_REQUEST);
        with_inflight_request(&host, id, |_| panic!("the request is gone"));
        assert_eq!(count(&metrics::FANOUT_IGNORED_UNKNOWN_REQUEST), ignored + 1);
        assert_eq!(lock(&seen).len(), 1);
    }

    /// An answer and a probe expiry racing for the same target complete the fan-out once,
    /// whichever the main thread runs first.
    #[test]
    fn answer_and_expiry_in_either_order_complete_once() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let answer_for = |id: u64| {
            let mut buf = Vec::new();
            serialize_request_message(&mut buf, id, 0, "", None, 0, None, &[]);
            buf
        };
        let expired_request = || {
            let mut request = probed_request(&[a], &[]);
            let seen = record_deliveries(&mut request);
            let sent_at = Instant::now() - ms(1500);
            set_probe(&request, a.id, ProbeState::Outstanding { sent_at });
            (request, seen)
        };

        // (a) The answer first, then the tick past the probe's expiry.
        let (request, seen) = expired_request();
        let id = register(0x7000_010b, request);
        let host = FakeHost::default();
        let msg = answer_for(id);
        response_received(&host, a.id.raw_ptr(), msg.as_ptr(), msg.len() as u32);
        assert!(!in_flight(id));
        request_timer_fired(&host, id);
        assert_eq!(lock(&seen).len(), 1);
        assert!(lock(&seen)[0].0.is_none(), "the answer, not a failure");

        // (b) The tick first (silent), then the answer.
        let (request, seen) = expired_request();
        let id = register(0x7000_010c, request);
        let host = FakeHost::default();
        request_timer_fired(&host, id);
        assert!(!in_flight(id));
        let msg = answer_for(id);
        response_received(&host, a.id.raw_ptr(), msg.as_ptr(), msg.len() as u32);
        assert_eq!(lock(&seen).len(), 1);
        assert_eq!(
            lock(&seen)[0].0.as_ref().map(|(kind, _)| *kind),
            Some(ErrorKind::NodeUnreachable)
        );
    }

    /// A probe the bus refuses ends the read at once with the no-link error, without counting as
    /// the target's answer, so the target still gets a cancel.
    #[test]
    fn refused_probe_send_aborts_at_once_and_keeps_the_target_cancellable() {
        let _g = lifecycle_lock();
        let (a, b) = (remote(b'1'), remote(b'2'));
        let mut request = probed_request(&[a, b], &[]);
        let seen = record_deliveries(&mut request);
        let id = register(0x7000_010d, request);
        let host = FakeHost {
            refuse_probes: true,
            ..FakeHost::default()
        };
        let failures = count(&metrics::FANOUT_PROBE_SEND_FAILURES);
        let sent = count(&metrics::FANOUT_PROBES_SENT);

        let map = INFLIGHT_REQUESTS.pin();
        let request = map.get(&id).unwrap();
        request_timer_fired(&host, id);

        let probed = probes_sent_to(&host);
        assert_eq!(probed.len(), 1, "no further probe: {:?}", host.calls());
        let refused = if probed[0] == a.id { a } else { b };
        assert_eq!(count(&metrics::FANOUT_PROBE_SEND_FAILURES), failures + 1);
        assert_eq!(count(&metrics::FANOUT_PROBES_SENT), sent);
        assert!(!in_flight(id));
        assert!(arms(&host).is_empty(), "calls: {:?}", host.calls());
        assert!(lock(&request.responded).is_empty());
        assert!(host.cancelled().contains(&refused.id));
        let seen = lock(&seen);
        assert_eq!(seen.len(), 1);
        assert_eq!(
            seen[0].0.as_ref().map(|(_, text)| text.clone()),
            Some(FanoutError::node_unreachable(&refused, NodeHealth::Disconnected).to_string())
        );
        assert_eq!(seen[0].1, refused);
    }

    /// An unprobed request's timer that fires early is simply re-armed for the deadline.
    #[test]
    fn disabled_probing_rearms_for_the_deadline() {
        let _g = lifecycle_lock();
        let mut request = probed_request(&[remote(b'1')], &[]);
        request.probing = None;
        request.deadline = Instant::now() + ms(5000);
        let deadline = request.deadline;
        let id = register(0x7000_010e, request);
        let host = FakeHost::default();

        request_timer_fired(&host, id);

        assert!(probes_sent_to(&host).is_empty());
        let periods = arms(&host);
        assert_eq!(periods.len(), 1, "calls: {:?}", host.calls());
        assert!(
            periods[0] <= ms(5000) && periods[0] > ms(4000),
            "{periods:?}"
        );
        assert_eq!(host.calls().len(), 1, "calls: {:?}", host.calls());
        let map = INFLIGHT_REQUESTS.pin();
        let request = map.get(&id).expect("the request is kept");
        assert_eq!(request.timer_id.load(Ordering::Relaxed), 1000);
        assert_eq!(*lock(&request.wake_at), deadline);
        INFLIGHT_REQUESTS.pin().remove(&id);
    }

    /// The share-delay hook is off at 0, so a share runs without sleeping.
    #[test]
    fn share_delay_zero_does_not_sleep() {
        assert_eq!(share_delay(0), None);
        assert_eq!(share_delay(1200), Some(ms(1200)));
    }

    /// A delayed share stops sleeping as soon as it is no longer wanted.
    #[test]
    fn share_delay_sleep_ends_when_the_share_gives_up() {
        let started = Instant::now();
        let checks = std::cell::Cell::new(0);
        sleep_share_delay(
            started,
            || Some(ms(30_000)),
            || {
                checks.set(checks.get() + 1);
                checks.get() > 3
            },
        );
        assert_eq!(checks.get(), 4);
        assert!(started.elapsed() < ms(5_000), "{:?}", started.elapsed());
    }

    /// Turning the hook off wakes a share already sleeping.
    #[test]
    fn share_delay_sleep_ends_when_the_delay_is_turned_off() {
        let started = Instant::now();
        let reads = std::cell::Cell::new(0);
        sleep_share_delay(
            started,
            || {
                reads.set(reads.get() + 1);
                (reads.get() <= 3).then_some(ms(30_000))
            },
            || false,
        );
        assert_eq!(reads.get(), 4);
        assert!(started.elapsed() < ms(5_000), "{:?}", started.elapsed());
    }

    /// The delay counts from `started`, so once that long has passed there is no sleep.
    #[test]
    fn share_delay_sleep_counts_from_started() {
        let started = Instant::now() - ms(500);
        let before = Instant::now();
        sleep_share_delay(started, || Some(ms(200)), || false);
        assert!(before.elapsed() < ms(100), "{:?}", before.elapsed());
    }

    /// The tick uses the request's own snapshot of the probe settings, never the live config.
    #[test]
    fn snapshot_ignores_later_config_changes() {
        let _g = lifecycle_lock();
        let snapshot = probing_snapshot((ms(250), ms(1000)), true, Duration::from_secs(5));
        assert_eq!(snapshot, Some(probe_cfg(250, 1000)));
        assert_eq!(
            probing_snapshot((ms(250), ms(1000)), false, Duration::from_secs(5)),
            None
        );

        let a = remote(b'1');
        // Started 300 ms ago: the snapshot's 250 ms interval has passed, so `a` is probed and
        // the next wake is that probe's expiry.
        let mut request = probed_request(&[a], &[]);
        request.started = Instant::now() - ms(300);
        request.probing = snapshot;
        let id = register(0x7000_010f, request);
        let host = FakeHost::default();
        request_timer_fired(&host, id);
        assert_eq!(probes_sent_to(&host), vec![a.id]);
        let Some(ProbeState::Outstanding { sent_at }) = probe_of(id, a.id) else {
            panic!("no outstanding probe: {:?}", probe_of(id, a.id));
        };
        assert_eq!(arms(&host).len(), 1, "calls: {:?}", host.calls());
        // Compared on the stored instant, not the armed period, so a slow test thread
        // cannot fail it.
        assert_eq!(wake_at_of(id), sent_at + ms(1000));
        INFLIGHT_REQUESTS.pin().remove(&id);

        // A snapshot with a 2 s interval leaves the same target alone at 300 ms, whatever the
        // live setting is.
        let mut request = probed_request(&[a], &[]);
        let started = Instant::now() - ms(300);
        request.started = started;
        request.probing = probing_snapshot((ms(2000), ms(1000)), true, Duration::from_secs(5));
        let id = register(0x7000_0110, request);
        let host = FakeHost::default();
        request_timer_fired(&host, id);
        assert!(
            probes_sent_to(&host).is_empty(),
            "calls: {:?}",
            host.calls()
        );
        assert_eq!(arms(&host).len(), 1, "calls: {:?}", host.calls());
        assert_eq!(wake_at_of(id), started + ms(2000));
        INFLIGHT_REQUESTS.pin().remove(&id);
    }

    /// A stop that fails is reported only after the new timer is armed and recorded, so the
    /// request is never left without one.
    #[test]
    fn failed_stop_still_arms() {
        let _g = lifecycle_lock();
        let a = remote(b'1');
        let request = probed_request(&[a], &[]);
        request.timer_id.store(7, Ordering::Relaxed);
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: Instant::now(),
            },
        );
        let id = register(0x7000_0111, request);
        let host = FakeHost {
            missing_timers: HashSet::from_iter([7]),
            ..FakeHost::default()
        };

        let now = Instant::now();
        probe_reply_received(&host, a.id, id, 0, &[1], now);

        let calls = host.calls();
        assert_eq!(calls.len(), 3, "calls: {calls:?}");
        assert_eq!(calls[0], HostCall::StopTimer(7));
        assert!(
            matches!(calls[1], HostCall::ArmTimer(_, rid) if rid == id),
            "calls: {calls:?}"
        );
        assert_eq!(calls[2], HostCall::ReportStopFailure(7));
        let map = INFLIGHT_REQUESTS.pin();
        let request = map.get(&id).unwrap();
        assert_eq!(request.timer_id.load(Ordering::Relaxed), 1000);
        assert_eq!(*lock(&request.wake_at), now + ms(250));
        INFLIGHT_REQUESTS.pin().remove(&id);
    }

    /// A "present" reply that removes the earliest expiry leaves the armed timer early: it
    /// fires once, finds nothing due, and only re-arms.
    #[test]
    fn interval_longer_than_timeout_fires_early_timer_once() {
        let t0 = Instant::now();
        let a = remote(b'1');
        let cfg = probe_cfg(1000, 300);
        // Probed at 1000, so the timer is armed for that probe's expiry at 1300.
        let old_wake = t0 + ms(1300);
        let request = decided_request(t0, &[a], cfg, old_wake);
        set_probe(
            &request,
            a.id,
            ProbeState::Outstanding {
                sent_at: t0 + ms(1000),
            },
        );

        assert_eq!(
            decide_probe_reply(&request, &a.id, true, t0 + ms(1100)),
            ProbeReplyOutcome::Kept { rearm: None }
        );

        let plan = plan_tick(
            old_wake,
            request.deadline,
            request.started,
            &cfg,
            &request.eligible_targets(),
            &lock(&request.probes),
        );
        assert_eq!(
            plan,
            TickPlan::Continue {
                probe: vec![],
                wake_at: t0 + ms(2100)
            }
        );
    }
}
