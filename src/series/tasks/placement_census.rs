//! The census id placement asks for once its index is too large to walk on the create path.
//! See `series::index::postings::placement`.

use crate::common::logging::log_debug;
use crate::common::metrics::task as metrics;
use crate::common::threads::{SingleFlight, spawn_task_single};
use crate::is_shutting_down;
use crate::series::index::TIMESERIES_INDEX;
use std::time::{Duration, Instant};

/// Longest one census step holds a db's postings write lock. A main-thread index write waits on
/// this lock with the GIL held, so it matches the optimizer's full pass.
const CENSUS_HOLD_BUDGET: Duration = Duration::from_micros(250);

/// Held while a census run is queued or running: one walks every requesting db in turn.
static CENSUS_RUN: SingleFlight = SingleFlight::new();

/// Polled by the cron: starts a run for the dbs whose placement waits for a census.
pub fn run_requested_placement_censuses() {
    let requested: Vec<i32> = TIMESERIES_INDEX
        .pin()
        .iter()
        .filter(|(_, index)| index.placement_census_requested())
        .map(|(db, _)| *db)
        .collect();
    if requested.is_empty() {
        return;
    }
    // On its own thread rather than the shared pool: it takes the postings write lock, and a
    // pool job may block only on its own pool (R1).
    spawn_task_single(&metrics::PLACEMENT_CENSUS, &CENSUS_RUN, move |run| {
        for db in requested {
            if run.check_shutdown() {
                return;
            }
            let map = TIMESERIES_INDEX.pin();
            let Some(index) = map.get(&db) else {
                continue;
            };
            let started = Instant::now();
            if index.run_requested_census(CENSUS_HOLD_BUDGET, is_shutting_down) {
                log_debug(format!(
                    "Took the id placement census of db {db} in {} ms",
                    started.elapsed().as_millis()
                ));
            }
        }
    });
}
