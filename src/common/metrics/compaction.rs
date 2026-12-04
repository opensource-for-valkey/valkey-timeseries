//! `compaction`: rule applications that failed, open buckets rebuilt, and policy destinations
//! skipped.
//!
//! The counters live with the compaction code (`series::compaction`), which counts them; this
//! section only registers them, so `TS._DEBUG METRICS` and `INFO ts_compaction` read the same
//! atomics.

use crate::series::{COMPACTION_FAILURES, COMPACTION_POLICY_SKIPS, COMPACTION_STATE_REBUILDS};
use metered::Registry;
use metered::entry::counter;

pub(super) fn register(registry: &mut Registry<'static>) {
    registry.register(counter("failures").source(&COMPACTION_FAILURES).help(
        "Compaction rule applications that returned an error; the destination may be missing a \
         bucket its source should have produced",
    ));
    registry.register(
        counter("state_rebuilds")
            .source(&COMPACTION_STATE_REBUILDS)
            .help("Open buckets of dirty compaction rules rebuilt from their source"),
    );
    registry.register(
        counter("policy_skipped")
            .source(&COMPACTION_POLICY_SKIPS)
            .help(
                "ts-compaction-policy destinations not created because, in cluster mode, they \
                 would hash to another slot than their source",
            ),
    );
}
