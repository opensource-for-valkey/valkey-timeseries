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

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use valkey_module::server_events::PersistenceSubevent;
use valkey_module::{Context, ContextFlags};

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
    TRACKER.in_progress(std::process::id())
}

/// Feeds a persistence server event to the tracker. Called from the module's persistence event
/// handler, which the server runs on its main thread (or in a fork child's only thread).
pub fn on_persistence_event(ctx: &Context, subevent: PersistenceSubevent) {
    let in_fork_child = ctx.get_flags().contains(ContextFlags::IS_CHILD);
    TRACKER.observe(subevent, in_fork_child, std::process::id());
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

    fn in_progress(&self, current_pid: u32) -> bool {
        let pid = self.save_pid.load(Ordering::Acquire);
        pid != 0 && pid == current_pid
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
    fn forkless_save_is_tracked_from_start_to_end() {
        for end in [Ended, Failed] {
            let tracker = ForklessSaveTracker::new();
            assert!(!tracker.in_progress(PID));
            tracker.observe(RdbStart, false, PID);
            assert!(tracker.in_progress(PID));
            tracker.observe(end, false, PID);
            assert!(!tracker.in_progress(PID));
        }
    }

    #[test]
    fn fork_child_events_are_ignored() {
        let tracker = ForklessSaveTracker::new();
        tracker.observe(RdbStart, true, CHILD_PID);
        assert!(!tracker.in_progress(CHILD_PID));
        assert!(!tracker.in_progress(PID));
    }

    #[test]
    fn a_child_forked_during_a_forkless_save_does_not_inherit_it() {
        let tracker = ForklessSaveTracker::new();
        tracker.observe(RdbStart, false, PID);
        // The child's copy of the state names the parent's pid.
        assert!(!tracker.in_progress(CHILD_PID));
        assert!(tracker.in_progress(PID));
    }

    #[test]
    fn synchronous_saves_are_not_forkless() {
        for start in [SyncRdbStart, SyncAofStart] {
            let tracker = ForklessSaveTracker::new();
            tracker.observe(start, false, PID);
            assert!(!tracker.in_progress(PID));
            tracker.observe(Ended, false, PID);
            assert!(!tracker.in_progress(PID));
        }
    }

    #[test]
    fn a_sync_save_overlapping_a_cancelled_forkless_save_keeps_it_open() {
        // Shutdown: cancel the forkless save, save synchronously, then the cancelled save ends.
        let tracker = ForklessSaveTracker::new();
        tracker.observe(RdbStart, false, PID);
        tracker.observe(SyncRdbStart, false, PID);
        tracker.observe(Ended, false, PID);
        assert!(tracker.in_progress(PID));
        tracker.observe(Failed, false, PID);
        assert!(!tracker.in_progress(PID));
    }
}
