//! `compaction`: rule applications that failed or were skipped, open-bucket rebuilds begun, and
//! policy destinations skipped.
//!
//! The counters live with the compaction code (`series::compaction`), which counts them; this
//! section only registers them, so `TS._DEBUG METRICS` and `INFO ts_compaction` read the same
//! atomics.

use crate::series::{COMPACTION_FAILURES, COMPACTION_POLICY_SKIPS, COMPACTION_STATE_REBUILDS};
use metered::Registry;
use metered::entry::counter;

pub(super) fn register(registry: &mut Registry<'static>) {
    registry.register(counter("failures").source(&COMPACTION_FAILURES).help(
        "Compaction rule applications that returned an error, and rules skipped because their \
         destination was in use; the destination may be missing a bucket its source should have \
         produced",
    ));
    registry.register(
        counter("state_rebuilds")
            .source(&COMPACTION_STATE_REBUILDS)
            .help(
                "Writes that found a compaction rule dirty and began rebuilding its open bucket \
                 from the source; counted whether or not the rebuild then succeeds",
            ),
    );
    registry.register(
        counter("policy_skipped")
            .source(&COMPACTION_POLICY_SKIPS)
            .help(
                "ts-compaction-policy destinations not created because, in cluster mode, they \
                 would hash to another slot than their source, because the source already held \
                 the most compaction rules a series may, or because they would hold more labels \
                 than a series may",
            ),
    );
}
