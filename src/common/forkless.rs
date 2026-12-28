//! Whether the background save (a `BGSAVE`, an automatic `save` point, or the RDB a full sync
//! streams to a replica) currently running is *forkless*.
//!
//! A forkless save (Valkey 9.2+, `forkless-policy prefer-forkless`, every loaded module declaring
//! `VALKEYMODULE_OPTIONS_HANDLE_FORKLESS`) snapshots the keyspace inside the server process: the
//! module's `aux_save` runs on the main thread and its `rdb_save` callbacks run on a background
//! iterator thread, concurrently with commands. A fork-based save runs both in a child process
//! that has a private copy of memory. Code that serializes shared state needs to know which one
//! it is in.
//!
//! The server offers no module API or context flag for this (`ACTIVE_CHILD` and `IS_CHILD` only
//! cover forks), so it is tracked from the persistence server event. In the server source:
//!
//! - `startSaving` fires `PERSISTENCE_RDB_START` when `getpid() != server.pid` (a fork child) or
//!   when the flags include `RDBFLAGS_FORKLESS_SAVE`. In the server's own process only a forkless
//!   save (`forklessSaveCommonStart`) fires `RdbStart`; a synchronous `SAVE` fires `SyncRdbStart`.
//! - A fork save fires its start and end events in the child, so the server's own process never
//!   sees them. A forkless save fires both in the server's own process, on the main thread, and
//!   always closes with `Ended` or `Failed`, including when it is cancelled.
//! - `RdbStart` fires before the RDB header (and so before `aux_save`) is written, and before the
//!   iterator thread that calls `rdb_save` is started, so both see the state.
//! - `MODULE LOAD` is refused while a forkless save runs, so this module cannot miss a start.
//!
//! The state records the pid of the process running the forkless save rather than a flag. An
//! AOF rewrite or slot-migration child can fork while a forkless save runs and inherits a copy
//! of the state; the pid check stops that child from reporting the parent's save as its own.

use crate::common::context::as_module_internal_call;
use crate::common::metrics::rdb::{
    FORKLESS_CREATE_REFUSALS, FORKLESS_EXPEDITES, FORKLESS_REPLICATED_UNGUARDED, FORKLESS_RETRIES,
};
use crate::fanout::{calculate_hash_slot, is_clustered};
use ahash::AHashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use valkey_module::server_events::PersistenceSubevent;
use valkey_module::{
    CallOptionsBuilder, CallResult, Context, ContextFlags, ValkeyError, ValkeyResult, ValkeyString,
};

/// The reply to a write refused because a forkless save hasn't captured every series it would
/// write. `TRYAGAIN`, so clients that already retry it (cluster clients do) retry this too.
pub const SAVE_IN_PROGRESS: &str =
    "TRYAGAIN TSDB: a forkless save has not yet captured the series this command writes; retry";

/// The reply to a write that would create a series while a forkless full sync runs (see
/// [`refuse_auto_create_during_forkless_full_sync`]). `TRYAGAIN`, like [`SAVE_IN_PROGRESS`].
pub const FULL_SYNC_IN_PROGRESS: &str = "TRYAGAIN TSDB: a write can't create a series while a \
     forkless full sync is in progress; create it with TS.CREATE, or retry once the sync ends";

/// The internal command whose declared keys are every argument and whose body does nothing
/// (`commands::ts_expedite`). Calling it makes the server's `call()` treat those keys as a
/// write's keys.
const EXPEDITE_COMMAND: &str = "TS._EXPEDITE";

/// Process-wide tracker, fed by [`on_persistence_event`].
static TRACKER: ForklessSaveTracker = ForklessSaveTracker::new();

/// Whether a forkless save (to disk or to replica sockets) is in progress in this process.
///
/// Callable from any thread, including the server's background iterator thread running
/// `rdb_save`; takes no lock and doesn't need the GIL. Returns `false` in a fork child, during a
/// fork-based or synchronous save, and on servers without forkless support.
///
/// From the persistence start event to its end event, so it also covers the last moments of a
/// save that has been asked to cancel and has not yet stopped.
pub fn is_forkless_save_in_progress() -> bool {
    TRACKER.in_progress(std::process::id)
}

/// The number of the forkless save in progress in this process, or 0 when none is. No two saves
/// have the same one. Callable where [`is_forkless_save_in_progress`] is.
pub(crate) fn current_forkless_save() -> u32 {
    if is_forkless_save_in_progress() {
        TRACKER.saves.load(Ordering::Acquire)
    } else {
        0
    }
}

/// Before a command writes series it does not declare, has the running forkless save capture
/// them first. `keys` are the command's declared keys plus every series it may write besides
/// them (compaction destinations, TS.MDEL matches): a superset is fine. Main thread, inside the
/// command. Does nothing unless a forkless save is in progress.
///
/// A forkless save coordinates writes only with the keys a command declares. A module write to
/// any other key either finds it held by the save thread (the open fails) or, on a disk save,
/// marks a key the save hasn't reached as modified, and the save then leaves it out. Calling
/// [`EXPEDITE_COMMAND`] through `ValkeyModule_Call` runs the server's own check on all of
/// `keys`: it queues any that aren't saved yet and returns `-INUSE` until they are. Including
/// the declared keys keeps the replication decision of a full sync right: the nested call
/// recomputes it over every key the command touches.
///
/// - Nothing to wait for: `Ok`, and the command writes as usual.
/// - Keys queued: [`SAVE_IN_PROGRESS`] before anything is written. The keys stay queued, so a
///   retry usually succeeds at once. The command can't wait here: a write re-run outside the
///   server's `call()` (from a timer or a blocked-client callback) skips the full sync's
///   per-command replication decision, so its writes could miss the replica.
/// - MULTI, scripts and other modules' `RM_Call`: [`SAVE_IN_PROGRESS`] without calling. The
///   nested call would reset the replication decision the transaction already made.
/// - Keys of several hash slots while a forkless full sync streams to a replica:
///   [`SAVE_IN_PROGRESS`] until it ends. The sync forwards what a command propagates only if the
///   command's keys were already sent, and the server settles that anew in every nested call.
///   [`expedite`] needs one call per slot, so the last slot would decide for all: the replica
///   would miss writes to series it has, or get writes to series it doesn't have yet. Matches of
///   `TS.MDEL` can be that far apart, and so can the ends of a rule: one restored from a
///   standalone server works between slots of one node. A disk save propagates nothing.
///   Refuses needlessly in the cases [`refuse_auto_create_during_forkless_full_sync`] lists.
/// - Replicated from the primary (a replica running its own forkless save): applied as is, and
///   counted in `rdb_forkless_replicated_unguarded_total`. A replica can neither refuse nor
///   wait, and expediting would make things worse: a queued key is held by the save, so the
///   write that follows would be refused. Unexpedited, a series the save hasn't reached takes
///   the write and only the snapshot can miss it, but one the save holds at that moment still
///   refuses it, and this replica loses the write for good: a compaction bucket, or a relink
///   after a rename and with it the rule. Hence `forkless-policy` `require-fork` on replicas
///   (`docs/topics/forkless-saves.md`).
pub fn expedite_undeclared_writes(ctx: &Context, keys: &[ValkeyString]) -> ValkeyResult<()> {
    expedite_undeclared(ctx, keys, false)
}

/// [`expedite_undeclared_writes`] for a command that only deletes `keys`. Those may be of several
/// slots during a full sync too: the server also decides each propagated `DEL` by its own key.
pub fn expedite_undeclared_deletes(ctx: &Context, keys: &[ValkeyString]) -> ValkeyResult<()> {
    expedite_undeclared(ctx, keys, true)
}

fn expedite_undeclared(ctx: &Context, keys: &[ValkeyString], deletes: bool) -> ValkeyResult<()> {
    if keys.is_empty() || !is_forkless_save_in_progress() {
        return Ok(());
    }
    let flags = ctx.get_flags();
    if flags.contains(ContextFlags::REPLICATED) {
        FORKLESS_REPLICATED_UNGUARDED.fetch_add(1, Ordering::Relaxed);
        return Ok(());
    }
    if flags.intersects(ContextFlags::MULTI | ContextFlags::LUA | ContextFlags::DENY_BLOCKING)
        || (!deletes && span_slots(ctx, keys) && a_replica_waits_for_a_full_sync(ctx))
        || expedite(ctx, keys)?
    {
        return Err(refuse_during_forkless_save());
    }
    Ok(())
}

/// Whether `keys` are of more than one hash slot, in cluster mode.
fn span_slots(ctx: &Context, keys: &[ValkeyString]) -> bool {
    if !is_clustered(ctx) {
        return false;
    }
    let mut slots = keys.iter().map(|key| calculate_hash_slot(key.as_slice()));
    let first = slots.next();
    slots.any(|slot| Some(slot) != first)
}

/// Refuses a write that would create a series (`TS.ADD`, `TS.INCRBY`/`TS.DECRBY`, `TS.ADDBULK`
/// on a missing key) while a forkless full sync streams to a replica. Main thread, inside the
/// command, before anything is created or replicated.
///
/// Creating a series propagates at least two commands: the resolved `TS.CREATE`, then the
/// write, and a `TS.CREATERULE` and `TS.CREATE` for each destination a compaction policy adds.
/// During a diskless forkless full sync the server re-checks the command's keys that were
/// missing before it ran on *every* propagation, and adding a created key a second time trips
/// `serverAssert(wasAdded)` in `bgiteration.c` and aborts the primary
/// (<https://github.com/valkey-io/valkey/issues/6001>). An explicit `TS.CREATE` propagates once
/// and is unaffected, and so are a forkless disk save and writes to existing series.
///
/// The server doesn't say whether a forkless save streams to a replica. A replica stays in
/// `wait_bgsave` for as long as a full sync it takes runs, so this refuses while a forkless save
/// runs and any replica waits for one. That also refuses during a disk-based forkless full sync,
/// which is safe, and while a replica waits for a plain `BGSAVE` to end: both needlessly, and
/// only until the save ends.
///
/// Writes from the primary aren't refused: a replica never creates a series from them (the
/// resolved `TS.CREATE` runs first). Counted in `rdb_forkless_create_refusals_total`.
pub fn refuse_auto_create_during_forkless_full_sync(ctx: &Context) -> ValkeyResult<()> {
    if !is_forkless_save_in_progress()
        || ctx.get_flags().contains(ContextFlags::REPLICATED)
        || !a_replica_waits_for_a_full_sync(ctx)
    {
        return Ok(());
    }
    FORKLESS_CREATE_REFUSALS.fetch_add(1, Ordering::Relaxed);
    Err(ValkeyError::Str(FULL_SYNC_IN_PROGRESS))
}

/// Whether `INFO replication` lists a replica in `wait_bgsave` (`slaveN:ip=…,state=wait_bgsave,…`).
fn a_replica_waits_for_a_full_sync(ctx: &Context) -> bool {
    let info = ctx.server_info("replication");
    let replicas = info.field_signed("connected_slaves").unwrap_or(0);
    (0..replicas).any(|i| {
        info.field_c(&format!("slave{i}"))
            .is_some_and(replica_waits_for_a_full_sync)
    })
}

/// Whether a replica's `INFO replication` line (`ip=…,port=…,state=…,…`) says it waits for a
/// full sync.
fn replica_waits_for_a_full_sync(line: &str) -> bool {
    line.split(',').any(|field| field == "state=wait_bgsave")
}

/// [`SAVE_IN_PROGRESS`], counted in `rdb_forkless_retries_total`: the reply to every write
/// refused because a forkless save hasn't captured what it would write.
pub(crate) fn refuse_during_forkless_save() -> ValkeyError {
    FORKLESS_RETRIES.fetch_add(1, Ordering::Relaxed);
    ValkeyError::Str(SAVE_IN_PROGRESS)
}

/// Counts a write the module applied during a forkless save without coordinating it, because
/// it came from the primary (see [`expedite_undeclared_writes`]).
pub(crate) fn note_unguarded_replicated_write() {
    FORKLESS_REPLICATED_UNGUARDED.fetch_add(1, Ordering::Relaxed);
}

/// Calls [`EXPEDITE_COMMAND`] over `keys`, one call per hash slot in cluster mode
/// (`ValkeyModule_Call` refuses keys of several slots in one call). Returns whether any key
/// must wait for the save.
pub(crate) fn expedite(ctx: &Context, keys: &[ValkeyString]) -> ValkeyResult<bool> {
    let mut groups: Vec<Vec<&ValkeyString>> = Vec::new();
    if is_clustered(ctx) {
        // In the order of each slot's first key.
        let mut positions: AHashMap<u16, usize> = AHashMap::new();
        for key in keys {
            let slot = calculate_hash_slot(key.as_slice());
            let position = *positions.entry(slot).or_insert_with(|| {
                groups.push(Vec::new());
                groups.len() - 1
            });
            groups[position].push(key);
        }
    } else {
        groups.push(keys.iter().collect());
    }

    let options = CallOptionsBuilder::new().errors_as_replies().build();
    let mut must_wait = false;
    for group in &groups {
        FORKLESS_EXPEDITES.fetch_add(1, Ordering::Relaxed);
        let reply: CallResult =
            as_module_internal_call(|| ctx.call_ext(EXPEDITE_COMMAND, &options, group.as_slice()));
        match reply {
            Ok(_) => {}
            Err(err) if is_in_use_reply(err.as_bytes()) => must_wait = true,
            Err(err) => {
                return Err(ValkeyError::String(format!(
                    "TSDB: could not check the series this command writes against the forkless \
                     save: {err}"
                )));
            }
        }
    }
    Ok(must_wait)
}

/// `ValkeyModule_Call`'s reply when a key must wait for the save (`-INUSE Key is being
/// processed`).
pub(crate) fn is_in_use_reply(reply: &[u8]) -> bool {
    let reply = reply.strip_prefix(b"-").unwrap_or(reply);
    reply.starts_with(b"INUSE")
}

/// Feeds a persistence server event to the tracker. Called from the module's persistence event
/// handler, which the server runs on its main thread (or in a fork child's only thread).
pub fn on_persistence_event(ctx: &Context, subevent: PersistenceSubevent) {
    let flags = ctx.get_flags();
    let in_fork_child = flags.contains(ContextFlags::IS_CHILD);
    TRACKER.observe(subevent, in_fork_child, std::process::id());
    if subevent == PersistenceSubevent::RdbStart
        && !in_fork_child
        && flags.contains(ContextFlags::SLAVE)
    {
        ctx.log_warning(
            "TSDB: a forkless save started on a replica. Writes from the primary that reach \
             series their command doesn't name (compaction destinations, renamed series' \
             partners) are applied without coordinating with it \
             (rdb_forkless_replicated_unguarded_total): this replica's snapshot can miss those \
             series, and one the save holds at that moment misses the write, so this \
             replica's compaction output and rules can come to differ from its primary's. \
             Set forkless-policy to require-fork on replicas.",
        );
    }
}

/// A forkless save in this process while the guard lives, for tests of code that reads
/// [`is_forkless_save_in_progress`]. The process-wide tracker is shared with every other test,
/// so the save ends on drop, also when the test fails midway.
#[cfg(test)]
pub(crate) struct ForklessSaveForTest(());

#[cfg(test)]
impl ForklessSaveForTest {
    pub(crate) fn start() -> Self {
        TRACKER.observe(PersistenceSubevent::RdbStart, false, std::process::id());
        Self(())
    }
}

#[cfg(test)]
impl Drop for ForklessSaveForTest {
    fn drop(&mut self) {
        TRACKER.observe(PersistenceSubevent::Ended, false, std::process::id());
    }
}

struct ForklessSaveTracker {
    /// Pid of the process running a forkless save, or 0 when none is.
    save_pid: AtomicU32,
    /// How many forkless saves have started, the one in progress included.
    saves: AtomicU32,
    /// A synchronous save (`SyncRdbStart`/`SyncAofStart`) is open in this process. Its
    /// `Ended`/`Failed` closes it, not a forkless save. Shutdown cancels a forkless save (which
    /// stops asynchronously) and then saves synchronously, so the two can overlap.
    sync_save_open: AtomicBool,
}

impl ForklessSaveTracker {
    const fn new() -> Self {
        Self {
            save_pid: AtomicU32::new(0),
            saves: AtomicU32::new(0),
            sync_save_open: AtomicBool::new(false),
        }
    }

    /// `current_pid` is asked only while a save is recorded: outside one this is a single load.
    /// `getpid` is a system call on Linux (glibc no longer caches it), and every write command
    /// asks this once.
    fn in_progress(&self, current_pid: impl FnOnce() -> u32) -> bool {
        let pid = self.save_pid.load(Ordering::Acquire);
        pid != 0 && pid == current_pid()
    }

    /// Events arrive one at a time from the server's main thread, so `sync_save_open` needs no
    /// ordering of its own. A synchronous save runs to completion inside one main-thread call,
    /// so the next `Ended`/`Failed` after its start is its own.
    fn observe(&self, subevent: PersistenceSubevent, in_fork_child: bool, current_pid: u32) {
        if in_fork_child {
            // A fork child's events describe its own fork save.
            return;
        }
        match subevent {
            PersistenceSubevent::RdbStart => {
                self.saves.fetch_add(1, Ordering::Release);
                self.save_pid.store(current_pid, Ordering::Release);
            }
            PersistenceSubevent::SyncRdbStart | PersistenceSubevent::SyncAofStart => {
                self.sync_save_open.store(true, Ordering::Relaxed);
            }
            // Only a fork child fires `AofStart`; seen here, there is nothing to track.
            PersistenceSubevent::AofStart => {}
            PersistenceSubevent::Ended | PersistenceSubevent::Failed => {
                if self.sync_save_open.swap(false, Ordering::Relaxed) {
                    return;
                }
                self.save_pid.store(0, Ordering::Release);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use PersistenceSubevent::*;

    const PID: u32 = 4242;
    const CHILD_PID: u32 = 4343;

    #[test]
    fn no_save_recorded_does_not_ask_for_the_pid() {
        let tracker = ForklessSaveTracker::new();
        assert!(!tracker.in_progress(|| panic!("the pid was asked with no save recorded")));
    }

    #[test]
    fn a_replica_waiting_for_a_full_sync_is_recognized_by_its_state() {
        let line = |state: &str| {
            format!("ip=127.0.0.1,port=7322,state={state},offset=0,lag=0,type=replica")
        };
        assert!(replica_waits_for_a_full_sync(&line("wait_bgsave")));
        for state in ["online", "send_bulk", "wait_bgsave_end", "bg_rdb_load"] {
            assert!(!replica_waits_for_a_full_sync(&line(state)), "{state}");
        }
        assert!(!replica_waits_for_a_full_sync(""));
    }

    #[test]
    fn the_in_use_reply_is_recognized_with_or_without_its_dash() {
        assert!(is_in_use_reply(b"-INUSE Key is being processed"));
        assert!(is_in_use_reply(b"INUSE Key is being processed"));
        assert!(!is_in_use_reply(b"ERR unknown command"));
        assert!(!is_in_use_reply(b""));
    }

    #[test]
    fn forkless_save_is_tracked_from_start_to_end() {
        for end in [Ended, Failed] {
            let tracker = ForklessSaveTracker::new();
            assert!(!tracker.in_progress(|| PID));
            tracker.observe(RdbStart, false, PID);
            assert!(tracker.in_progress(|| PID));
            tracker.observe(end, false, PID);
            assert!(!tracker.in_progress(|| PID));
        }
    }

    #[test]
    fn fork_child_events_are_ignored() {
        let tracker = ForklessSaveTracker::new();
        tracker.observe(RdbStart, true, CHILD_PID);
        assert!(!tracker.in_progress(|| CHILD_PID));
        assert!(!tracker.in_progress(|| PID));
    }

    #[test]
    fn a_child_forked_during_a_forkless_save_does_not_inherit_it() {
        let tracker = ForklessSaveTracker::new();
        tracker.observe(RdbStart, false, PID);
        // The child's copy of the state names the parent's pid.
        assert!(!tracker.in_progress(|| CHILD_PID));
        assert!(tracker.in_progress(|| PID));
    }

    #[test]
    fn synchronous_saves_are_not_forkless() {
        for start in [SyncRdbStart, SyncAofStart] {
            let tracker = ForklessSaveTracker::new();
            tracker.observe(start, false, PID);
            assert!(!tracker.in_progress(|| PID));
            tracker.observe(Ended, false, PID);
            assert!(!tracker.in_progress(|| PID));
        }
    }

    #[test]
    fn a_sync_save_overlapping_a_cancelled_forkless_save_keeps_it_open() {
        // Shutdown: cancel the forkless save, save synchronously, then the cancelled save ends.
        let tracker = ForklessSaveTracker::new();
        tracker.observe(RdbStart, false, PID);
        tracker.observe(SyncRdbStart, false, PID);
        tracker.observe(Ended, false, PID);
        assert!(tracker.in_progress(|| PID));
        tracker.observe(Failed, false, PID);
        assert!(!tracker.in_progress(|| PID));
    }
}
