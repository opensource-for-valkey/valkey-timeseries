//! `task`: maintenance task lifecycle and progress. Fixed task identities keep cardinality bounded.
//! A run starts in the task body, not when its thread is requested. Duration includes lock waits;
//! a caught panic or an explicit shutdown abort never counts as a completion.

use super::duration_histogram;
use metered::entry::{counter, gauge, metric};
use metered::{BucketHistogram, Registry};
use std::cell::Cell;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub struct TaskMetrics {
    pub name: &'static str,
    /// The thread [`spawn_task`](crate::common::threads::spawn_task) starts the task on.
    pub thread_name: &'static str,
    started: AtomicU64,
    completed: AtomicU64,
    pub skipped_inflight: AtomicU64,
    pub spawn_failures: AtomicU64,
    /// Batch attempts put off because a forkless save was in progress (see
    /// [`TaskRun::defer_for_forkless_save`]).
    forkless_deferrals: AtomicU64,
    running: AtomicU64,
    last_completed: AtomicU64,
    duration: LazyLock<BucketHistogram>,
}

impl TaskMetrics {
    pub const fn new(name: &'static str, thread_name: &'static str) -> Self {
        Self {
            name,
            thread_name,
            started: AtomicU64::new(0),
            completed: AtomicU64::new(0),
            skipped_inflight: AtomicU64::new(0),
            spawn_failures: AtomicU64::new(0),
            forkless_deferrals: AtomicU64::new(0),
            running: AtomicU64::new(0),
            last_completed: AtomicU64::new(0),
            duration: duration_histogram(),
        }
    }

    pub fn start(&self) -> TaskRun<'_> {
        self.started.fetch_add(1, Ordering::Relaxed);
        self.running.fetch_add(1, Ordering::Relaxed);
        TaskRun {
            metrics: self,
            start: Instant::now(),
            aborted: Cell::new(false),
        }
    }
}

/// Balances lifecycle accounting on normal return and unwinding. Completion means the body
/// returned without a panic or shutdown abort; recoverable per-item errors have separate counters.
pub struct TaskRun<'a> {
    metrics: &'a TaskMetrics,
    start: Instant,
    aborted: Cell<bool>,
}

impl TaskRun<'_> {
    /// Use at existing cancellation points, including inside batch loops, so a partial run
    /// cannot advance completion freshness. This does not add cancellation points to a task.
    pub fn check_shutdown(&self) -> bool {
        if crate::is_shutting_down() {
            self.aborted.set(true);
            true
        } else {
            false
        }
    }

    /// Whether a batch that opens keys for writing must wait because a forkless save is running.
    /// Call it while holding the GIL, after taking it for the batch. A forkless save starts and
    /// ends on the main thread, which holds the GIL while it does, so the answer can't change
    /// before the batch gives the GIL back.
    ///
    /// The save thread captures keys while commands run, and a module write to a key the save
    /// hasn't reached yet leaves that key out of the snapshot: closing a writable key marks it
    /// modified even if nothing changed. Background tasks declare no keys, so the server can't
    /// save them first. Waiting out the save is the only safe choice. Counted in
    /// `<task>_forkless_deferrals_total`.
    pub fn defer_for_forkless_save(&self) -> bool {
        if crate::common::forkless::is_forkless_save_in_progress() {
            self.metrics
                .forkless_deferrals
                .fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }
}

fn now_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

impl Drop for TaskRun<'_> {
    fn drop(&mut self) {
        let metrics = self.metrics;
        metrics.duration.observe_duration(self.start.elapsed());
        // A run that panicked or stopped at a shutdown check is not a completion.
        if !std::thread::panicking() && !self.aborted.get() {
            metrics.completed.fetch_add(1, Ordering::Relaxed);
            // Concurrent ASM drains can finish in either order.
            metrics
                .last_completed
                .fetch_max(now_seconds(), Ordering::Relaxed);
        }
        metrics.running.fetch_sub(1, Ordering::Relaxed);
    }
}

pub static RETENTION_TRIM: TaskMetrics = TaskMetrics::new("retention_trim", "ts-retention-trim");
pub static TOMBSTONE_SWEEP: TaskMetrics = TaskMetrics::new("tombstone_sweep", "ts-tombstone-sweep");
pub static OPTIMIZE_INDEX: TaskMetrics = TaskMetrics::new("optimize_index", "ts-optimize-index");
pub static MEASURE_INDEX_MEMORY: TaskMetrics =
    TaskMetrics::new("measure_index_memory", "ts-index-memory");

static TASKS: &[&TaskMetrics] = &[
    &RETENTION_TRIM,
    &TOMBSTONE_SWEEP,
    &OPTIMIZE_INDEX,
    &MEASURE_INDEX_MEMORY,
];

pub static RETENTION_TRIM_SERIES_PROCESSED: AtomicU64 = AtomicU64::new(0);
pub static RETENTION_TRIM_SAMPLES_DELETED: AtomicU64 = AtomicU64::new(0);
pub static RETENTION_TRIM_ERRORS: AtomicU64 = AtomicU64::new(0);
pub static TOMBSTONES_RETIRED: AtomicU64 = AtomicU64::new(0);
pub static TOMBSTONE_PASSES_COMPLETED: AtomicU64 = AtomicU64::new(0);
pub static OPTIMIZE_INDEX_PASSES_COMPLETED: AtomicU64 = AtomicU64::new(0);
pub static OPTIMIZE_INDEX_LAST_PASS_COMPLETED: AtomicU64 = AtomicU64::new(0);
/// Empty-db cleanup is not a [`TaskMetrics`] task: it is a short inline pass on the main thread,
/// so it reports only how many passes ran and what they removed. A running gauge would be no use:
/// every reader (`INFO`, `TS._DEBUG METRICS`) runs on the main thread too, never during a pass.
pub static TRIM_UNUSED_DBS_REMOVED: AtomicU64 = AtomicU64::new(0);
pub static TRIM_UNUSED_DBS_PASSES: AtomicU64 = AtomicU64::new(0);

/// Records a complete traversal of one database, rather than one bounded task invocation.
pub fn complete_pass(count: &AtomicU64, last_completed: &AtomicU64) {
    count.fetch_add(1, Ordering::Relaxed);
    last_completed.fetch_max(now_seconds(), Ordering::Relaxed);
}

/// A task metric's name under its section's prefix: `<task>_<metric>`, or just `<metric>` for a
/// task with an empty name, which is the whole of its section (`index_reconciliation`).
fn task_metric_name(task: &TaskMetrics, metric: &str) -> String {
    if task.name.is_empty() {
        metric.to_owned()
    } else {
        format!("{}_{metric}", task.name)
    }
}

/// Registers one task's lifecycle metrics (see [`task_metric_name`]). Shared with sections that
/// own tasks of their own (`asm`, `index_reconciliation`).
pub(super) fn register_task(registry: &mut Registry<'static>, task: &'static TaskMetrics) {
    for (name, source, help) in [
        ("started", &task.started, "Runs that entered the task body"),
        (
            "completed",
            &task.completed,
            "Runs that returned normally without a shutdown abort",
        ),
        (
            "skipped_inflight",
            &task.skipped_inflight,
            "Attempts skipped because a previous run holds the single-flight guard",
        ),
        (
            "spawn_failures",
            &task.spawn_failures,
            "Task threads that could not be started; no run was counted",
        ),
        (
            "forkless_deferrals",
            &task.forkless_deferrals,
            "Batch attempts put off because a forkless save was in progress; a task that waits counts each retry",
        ),
    ] {
        registry.register(
            counter(task_metric_name(task, name))
                .source(source)
                .help(help),
        );
    }
    registry
        .register(
            gauge(task_metric_name(task, "running"))
                .source(&task.running)
                .help("Task bodies currently executing, including time waiting for locks"),
        )
        .register(
            gauge(task_metric_name(task, "last_completed_timestamp_seconds"))
                .source(&task.last_completed)
                .unit("seconds")
                .help(
                    "Unix timestamp of the last normal completion, or zero before any completion",
                ),
        )
        .register(
            metric(task_metric_name(task, "duration_seconds"))
                .source(LazyLock::force(&task.duration))
                .unit("seconds")
                .help("Task execution time including lock waits, panics and shutdown aborts"),
        );
}

pub(super) fn register(registry: &mut Registry<'static>) {
    for &task in TASKS {
        register_task(registry, task);
    }
    for (name, source, help) in [
        (
            "retention_trim_series_processed",
            &RETENTION_TRIM_SERIES_PROCESSED,
            "Series attempted by background retention trimming",
        ),
        (
            "retention_trim_samples_deleted",
            &RETENTION_TRIM_SAMPLES_DELETED,
            "Samples physically deleted by background retention trimming",
        ),
        (
            "retention_trim_errors",
            &RETENTION_TRIM_ERRORS,
            "Series trim errors or failures to select a database",
        ),
        (
            "tombstones_retired",
            &TOMBSTONES_RETIRED,
            "Tombstoned ids retired after a complete postings pass, across all cleanup paths",
        ),
        (
            "tombstone_passes_completed",
            &TOMBSTONE_PASSES_COMPLETED,
            "Postings passes that retired a stale-id snapshot for one database, across all cleanup paths",
        ),
        (
            "optimize_index_passes_completed",
            &OPTIMIZE_INDEX_PASSES_COMPLETED,
            "Periodic optimizer traversals completed for one existing database",
        ),
        (
            "trim_unused_dbs_passes",
            &TRIM_UNUSED_DBS_PASSES,
            "Empty database index cleanup passes run by cron (inline on the main thread)",
        ),
        (
            "trim_unused_dbs_removed",
            &TRIM_UNUSED_DBS_REMOVED,
            "Empty database indexes removed by cron",
        ),
    ] {
        registry.register(counter(name).source(source).help(help));
    }
    registry.register(
        gauge("optimize_index_last_pass_completed_timestamp_seconds")
            .source(&OPTIMIZE_INDEX_LAST_PASS_COMPLETED)
            .unit("seconds")
            .help("Unix timestamp of the last completed database pass, or zero before any pass"),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::threads::{SingleFlight, spawn_task_single};
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn a_forkless_save_defers_batches_and_counts_them() {
        use crate::common::forkless::observe_for_test;
        use valkey_module::server_events::PersistenceSubevent::{Ended, RdbStart};

        static TASK: TaskMetrics = TaskMetrics::new("forkless_test", "ts-forkless-test");
        let run = TASK.start();
        assert!(!run.defer_for_forkless_save());
        observe_for_test(RdbStart);
        assert!(run.defer_for_forkless_save());
        assert!(run.defer_for_forkless_save());
        observe_for_test(Ended);
        assert!(!run.defer_for_forkless_save());
        assert_eq!(TASK.forkless_deferrals.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn spawned_task_threads_are_named_after_the_task() {
        for task in [&RETENTION_TRIM, &TOMBSTONE_SWEEP, &OPTIMIZE_INDEX] {
            assert_eq!(
                task.thread_name,
                format!("ts-{}", task.name.replace('_', "-"))
            );
        }
    }

    fn wait_until(mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !condition() {
            assert!(Instant::now() < deadline, "task did not finish");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn single_flight_skips_are_counted_and_a_panic_does_not_lose_the_flight() {
        static TASK: TaskMetrics = TaskMetrics::new("test_single", "test-task-metrics");
        static FLIGHT: SingleFlight = SingleFlight::new();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        spawn_task_single(&TASK, &FLIGHT, move |_| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        spawn_task_single(&TASK, &FLIGHT, |_| panic!("skipped job ran"));
        assert_eq!(TASK.started.load(Ordering::Relaxed), 1);
        assert_eq!(TASK.running.load(Ordering::Relaxed), 1);
        assert_eq!(TASK.skipped_inflight.load(Ordering::Relaxed), 1);
        release_tx.send(()).unwrap();
        wait_until(|| TASK.completed.load(Ordering::Relaxed) == 1);

        spawn_task_single(&TASK, &FLIGHT, |_| panic!("caught task panic"));
        wait_until(|| TASK.duration.snapshot().count == 2);
        wait_until(|| TASK.running.load(Ordering::Relaxed) == 0);
        assert_eq!(TASK.started.load(Ordering::Relaxed), 2);
        assert_eq!(TASK.completed.load(Ordering::Relaxed), 1);
        assert_eq!(TASK.duration.snapshot().count, 2);
        assert!(FLIGHT.try_start().is_some());
    }

    #[test]
    fn an_abort_does_not_publish_a_completion_timestamp() {
        let task = TaskMetrics::new("test_abort", "test");
        let run = task.start();
        run.aborted.set(true);
        drop(run);
        assert_eq!(task.completed.load(Ordering::Relaxed), 0);
        assert_eq!(task.last_completed.load(Ordering::Relaxed), 0);
        assert_eq!(task.running.load(Ordering::Relaxed), 0);
        assert_eq!(task.duration.snapshot().count, 1);
    }

    #[test]
    fn concurrent_runs_and_unwinding_balance_lifecycle() {
        let task = TaskMetrics::new("test", "test");
        let first = task.start();
        let second = task.start();
        assert_eq!(task.running.load(Ordering::Relaxed), 2);
        drop(first);
        assert_eq!(task.running.load(Ordering::Relaxed), 1);
        assert!(task.last_completed.load(Ordering::Relaxed) > 0);
        let last = task.last_completed.load(Ordering::Relaxed);
        // Mark an abort locally so this test never changes the process-wide shutdown flag.
        second.aborted.set(true);
        drop(second);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _run = task.start();
            panic!("task failure");
        }));
        assert!(result.is_err());
        assert_eq!(task.running.load(Ordering::Relaxed), 0);
        assert_eq!(task.started.load(Ordering::Relaxed), 3);
        assert_eq!(task.completed.load(Ordering::Relaxed), 1);
        assert_eq!(task.duration.snapshot().count, 3);
        assert_eq!(task.last_completed.load(Ordering::Relaxed), last);
    }
}
