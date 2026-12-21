//! Compaction during a forkless save (Valkey 9.2+): a write's compaction pass writes destination
//! series its command doesn't declare, so the save must capture them before the write starts.
//! See [`crate::common::forkless::expedite_undeclared_writes`].

use super::pending_rename_target;
use crate::common::context::{create_key_string, get_current_db};
use crate::common::forkless::{expedite_undeclared_writes, is_forkless_save_in_progress};
use crate::series::{TimeSeries, try_get_timeseries};
use ahash::AHashSet;
use valkey_module::{Context, ValkeyResult, ValkeyString};

/// Before a command writes `sources`, has a running forkless save capture every series the
/// writes may cascade into: each rule's destination, that destination's own destinations, and
/// so on. Call it once the sources are open and before any of them is written.
///
/// `declared` must be every key the command declares, not only the sources with rules: the
/// server decides from the keys it is given whether a full sync forwards the command, and that
/// decision replaces the one it made from the command's own keys.
///
/// The set is a superset of what a pass writes (a rule that closes no bucket writes nothing),
/// which is fine. Returns at once unless a forkless save is running, or when no source has a rule.
pub fn prepare_compaction_writes<'a>(
    ctx: &Context,
    declared: impl IntoIterator<Item = &'a ValkeyString>,
    sources: impl IntoIterator<Item = &'a TimeSeries>,
) -> ValkeyResult<()> {
    if !is_forkless_save_in_progress() {
        return Ok(());
    }
    let declared: Vec<&ValkeyString> = declared.into_iter().collect();
    let destinations = compaction_destinations(ctx, &declared, sources);
    if destinations.is_empty() {
        return Ok(());
    }
    let mut keys: Vec<ValkeyString> = declared
        .iter()
        .map(|key| ctx.create_string(key.as_slice()))
        .collect();
    keys.extend(destinations);
    expedite_undeclared_writes(ctx, &keys)
}

/// Every series a compaction pass from `sources` may write, other than `known` (keys the
/// caller already accounts for): each rule's destination, that destination's own destinations,
/// and so on. A superset of what a pass writes (a rule that closes no bucket writes nothing).
pub(crate) fn compaction_destinations<'a>(
    ctx: &Context,
    known: &[&ValkeyString],
    sources: impl IntoIterator<Item = &'a TimeSeries>,
) -> Vec<ValkeyString> {
    let mut seen: AHashSet<Box<[u8]>> = known.iter().map(|k| k.as_slice().into()).collect();
    let mut pending: Vec<ValkeyString> = Vec::new();
    for series in sources {
        queue_destinations(ctx, series, &mut seen, &mut pending);
    }
    let mut destinations = Vec::with_capacity(pending.len());
    while let Some(dest_key) = pending.pop() {
        // Read-only: closing a key opened for writing marks it modified, which is exactly what
        // must not happen to a key the save hasn't captured.
        if let Ok(Some(dest)) = try_get_timeseries(ctx, &dest_key, None) {
            queue_destinations(ctx, &dest, &mut seen, &mut pending);
        }
        destinations.push(dest_key);
    }
    destinations
}

/// Queues the destinations of `series`' rules not seen yet. `seen` also guards against a
/// corrupted topology that loops (rule creation rejects cycles).
fn queue_destinations(
    ctx: &Context,
    series: &TimeSeries,
    seen: &mut AHashSet<Box<[u8]>>,
    pending: &mut Vec<ValkeyString>,
) {
    let db = get_current_db(ctx);
    for rule in &series.rules {
        if seen.insert(rule.dest.key().into()) {
            pending.push(rule.dest.to_key_string(ctx));
        }
        // A destination renamed while its relink waits for the save is written under its new
        // name (see `links::pending_rename_target`).
        if let Some(new_key) = pending_rename_target(|| db, &series.key, rule.dest.key())
            && seen.insert(new_key.clone())
        {
            pending.push(create_key_string(ctx, &new_key));
        }
    }
}
