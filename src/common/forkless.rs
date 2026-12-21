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
//!
//! [`server_bgsave_type`] reads the server's own view (`INFO persistence`
//! `rdb_current_bgsave_type`) for main-thread callers that want it; it is not needed for
//! [`is_forkless_save_in_progress`].

use crate::common::context::as_module_internal_call;
use crate::common::metrics::rdb::{
    FORKLESS_EXPEDITES, FORKLESS_REPLICATED_UNGUARDED, FORKLESS_RETRIES,
};
use crate::fanout::{calculate_hash_slot, is_clustered};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use valkey_module::server_events::PersistenceSubevent;
use valkey_module::{
    CallOptionsBuilder, CallResult, Context, ContextFlags, ValkeyError, ValkeyResult, ValkeyString,
};

/// The reply to a write refused because a forkless save hasn't captured every series it would
/// write. `TRYAGAIN`, so clients that already retry it (cluster clients do) retry this too.
pub const SAVE_IN_PROGRESS: &str =
    "TRYAGAIN TSDB: a forkless save has not yet captured the series this command writes; retry";

/// The internal command whose declared keys are every argument and whose body does nothing
/// (`commands::ts_expedite`). Calling it makes the server's `call()` treat those keys as a
/// write's keys.
const EXPEDITE_COMMAND: &str = "TS._EXPEDITE";

/// The kind of background save the server reports, from `rdb_current_bgsave_type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BgsaveType {
    None,
    Fork,
    Forkless,
}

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
/// - Replicated from the primary (a replica running its own forkless save): applied as is, and
///   counted in `rdb_forkless_replicated_unguarded_total`. A replica can neither refuse nor
///   wait, and expediting would make things worse: a queued key is held by the save, so the
///   write that follows would be refused. Unexpedited, a series the save hasn't reached takes
///   the write and only the snapshot can miss it, but one the save holds at that moment still
///   refuses it, and this replica loses the write for good: a compaction bucket, or a relink
///   after a rename and with it the rule. Hence `forkless-policy` `require-fork` on replicas
///   (`docs/topics/forkless-saves.md`).
pub fn expedite_undeclared_writes(ctx: &Context, keys: &[ValkeyString]) -> ValkeyResult<()> {
    if keys.is_empty() || !is_forkless_save_in_progress() {
        return Ok(());
    }
    let flags = ctx.get_flags();
    if flags.contains(ContextFlags::REPLICATED) {
        FORKLESS_REPLICATED_UNGUARDED.fetch_add(1, Ordering::Relaxed);
        return Ok(());
    }
    if flags.intersects(ContextFlags::MULTI | ContextFlags::LUA | ContextFlags::DENY_BLOCKING) {
        FORKLESS_RETRIES.fetch_add(1, Ordering::Relaxed);
        return Err(ValkeyError::Str(SAVE_IN_PROGRESS));
    }
    if expedite(ctx, keys)? {
        FORKLESS_RETRIES.fetch_add(1, Ordering::Relaxed);
        return Err(ValkeyError::Str(SAVE_IN_PROGRESS));
    }
    Ok(())
}

/// Counts a write the module applied during a forkless save without coordinating it, because
/// it came from the primary (see [`expedite_undeclared_writes`]).
pub(crate) fn note_unguarded_replicated_write() {
    FORKLESS_REPLICATED_UNGUARDED.fetch_add(1, Ordering::Relaxed);
}

/// Calls [`EXPEDITE_COMMAND`] over `keys`, one call per hash slot in cluster mode
/// (`ValkeyModule_Call` refuses keys of several slots in one call). Returns whether any key
/// must wait for the save.
fn expedite(ctx: &Context, keys: &[ValkeyString]) -> ValkeyResult<bool> {
    let mut groups: Vec<(u16, Vec<&ValkeyString>)> = Vec::new();
    if is_clustered(ctx) {
        for key in keys {
            let slot = calculate_hash_slot(key.as_slice());
            match groups.iter_mut().find(|(s, _)| *s == slot) {
                Some((_, group)) => group.push(key),
                None => groups.push((slot, vec![key])),
            }
        }
    } else {
        groups.push((0, keys.iter().collect()));
    }

    let options = CallOptionsBuilder::new().errors_as_replies().build();
    let mut must_wait = false;
    for (_, group) in &groups {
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

/// Feeds an event from this process's main thread to the global tracker, for tests of code that
/// reads [`is_forkless_save_in_progress`].
#[cfg(test)]
pub(crate) fn observe_for_test(subevent: PersistenceSubevent) {
    TRACKER.observe(subevent, false, std::process::id());
}

/// The server's own report of the running background save type. Main thread only (it builds an
/// `INFO persistence` section). `None` on servers that don't report the field (before 9.2).
///
/// A fork child reports `BgsaveType::None` here even while it saves: the field is set in the
/// parent after the fork.
pub fn server_bgsave_type(ctx: &Context) -> Option<BgsaveType> {
    let info = ctx.server_info("persistence");
    match info.field_c("rdb_current_bgsave_type")?.trim() {
        "none" => Some(BgsaveType::None),
        "fork" => Some(BgsaveType::Fork),
        "forkless" => Some(BgsaveType::Forkless),
        _ => None,
    }
}

struct ForklessSaveTracker {
    /// Pid of the process running a forkless save, or 0 when none is.
    save_pid: AtomicU32,
    /// A synchronous save (`SyncRdbStart`/`SyncAofStart`) is open in this process. Its
    /// `Ended`/`Failed` closes it, not a forkless save. Shutdown cancels a forkless save (which
    /// stops asynchronously) and then saves synchronously, so the two can overlap.
    sync_save_open: AtomicBool,
}

impl ForklessSaveTracker {
    const fn new() -> Self {
        Self {
            save_pid: AtomicU32::new(0),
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
            PersistenceSubevent::RdbStart => self.save_pid.store(current_pid, Ordering::Release),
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
