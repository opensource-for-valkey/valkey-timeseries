//! Measures every database's label index for `INFO ts_index`, off the main thread.
//!
//! A measurement walks each database's term dictionary, O(terms). `INFO` runs on the main thread
//! with the GIL held, so it reports the last measurement instead of walking
//! (`series::index::measured_index_memory`); this task keeps that measurement current.

use crate::common::metrics::task as metrics;
use crate::common::threads::{SingleFlight, spawn_task_single};
use crate::series::index::index_memory_usage;

/// Held while a measurement is queued or running: a second would walk the same index again.
static MEASURE_RUN: SingleFlight = SingleFlight::new();

pub fn measure_index_memory() {
    // On its own thread rather than the shared pool: the walk takes each database's postings
    // read lock a slice at a time for as long as the index is large, and a pool job may block
    // only on its own pool (R1).
    spawn_task_single(&metrics::MEASURE_INDEX_MEMORY, &MEASURE_RUN, |_| {
        index_memory_usage();
    });
}
