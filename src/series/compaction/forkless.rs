//! Compaction during a forkless save (Valkey 9.2+): a write's compaction pass writes destination
//! series its command doesn't declare, so the save must capture them before the write starts.
//! See [`crate::common::forkless::expedite_undeclared_writes`].

use super::links::{current_dest, has_pending_relinks, may_be_dest, settle_written_series};
use crate::common::context::create_key_string;
use crate::common::forkless::{expedite_undeclared_writes, is_forkless_save_in_progress};
use crate::series::{TimeSeries, try_get_timeseries};
use ahash::AHashSet;
use valkey_module::{Context, ValkeyResult, ValkeyString};

/// Whether [`prepare_compaction_writes`] has anything to do: two loads, for a caller that would
/// have to collect its arguments first. A relink can outlive the save by a retry or more.
pub fn compaction_writes_need_preparing() -> bool {
    is_forkless_save_in_progress() || has_pending_relinks()
}

/// Before a command writes `sources`, has a running forkless save capture every series the
/// writes may cascade into: each rule's destination, that destination's own destinations, and
/// so on. Call it once the sources are open and before any of them is written.
///
/// `declared` must be every key the command declares, not only the sources with rules: the
/// server decides from the keys it is given whether a full sync forwards the command, and that
/// decision replaces the one it made from the command's own keys.
///
/// The set is a superset of what a pass writes (a rule that closes no bucket writes nothing),
/// which is fine. Relinks of those series that still wait after a rename then run, so that the
/// write finds every link up to date, here and on a replica in a full sync. Returns at once
/// unless a forkless save is running or a relink waits.
///
/// Besides `sources`, the caller must hold no series the writes may reach.
pub fn prepare_compaction_writes<'a>(
    ctx: &Context,
    declared: impl IntoIterator<Item = &'a ValkeyString>,
    sources: impl IntoIterator<Item = &'a mut TimeSeries>,
) -> ValkeyResult<()> {
    if !compaction_writes_need_preparing() {
        return Ok(());
    }
    let declared: Vec<&ValkeyString> = declared.into_iter().collect();
    let mut sources: Vec<&mut TimeSeries> = sources.into_iter().collect();
    let destinations = compaction_destinations(ctx, &declared, sources.iter().map(|s| &**s));
    if !destinations.is_empty() {
        let keys: Vec<ValkeyString> = declared
            .iter()
            .copied()
            .chain(&destinations)
            .map(|key| ctx.create_string(key.as_slice()))
            .collect();
        expedite_undeclared_writes(ctx, &keys)?;
    }
    settle_written_series(ctx, &mut sources, declared.into_iter().chain(&destinations));
    Ok(())
}

/// Every series a compaction pass from `sources` may write, other than `known` (keys the
/// caller already accounts for): each rule's destination, that destination's own destinations,
/// and so on. A superset of what a pass writes (a rule that closes no bucket writes nothing).
/// A stale rule's destination is no part of it: a pass only drops the rule. A restored copy of a
/// source holds such rules, and the save can't even be asked about one that names a key another
/// shard has.
///
/// A known series that is no source is left out, but not what it feeds: a pass that reaches it
/// writes through it. `TS.MADD src … dst …` with only `dst`'s item rejected still writes the
/// destinations of `dst`. The sources are never opened here, since the caller may hold them.
pub(crate) fn compaction_destinations<'a>(
    ctx: &Context,
    known: &[&ValkeyString],
    sources: impl IntoIterator<Item = &'a TimeSeries>,
) -> Vec<ValkeyString> {
    let sources: Vec<&TimeSeries> = sources.into_iter().collect();
    // Every source before any rule is followed: one may feed another.
    let mut seen: AHashSet<Box<[u8]>> = sources.iter().map(|s| s.key.as_ref().into()).collect();
    let mut pending: Vec<ValkeyString> = Vec::new();
    for series in sources {
        queue_destinations(ctx, series, &mut seen, &mut pending);
    }
    if pending.is_empty() {
        return pending;
    }
    let known: AHashSet<&[u8]> = known.iter().map(|key| key.as_slice()).collect();
    let mut destinations = Vec::with_capacity(pending.len());
    while let Some(dest_key) = pending.pop() {
        // Read-only: closing a key opened for writing marks it modified, which is exactly what
        // must not happen to a key the save hasn't captured.
        if let Ok(Some(dest)) = try_get_timeseries(ctx, &dest_key, None) {
            queue_destinations(ctx, &dest, &mut seen, &mut pending);
        }
        if !known.contains(dest_key.as_slice()) {
            destinations.push(dest_key);
        }
    }
    destinations
}

/// Queues the destinations of `series`' live rules not seen yet. `seen` also guards against a
/// corrupted topology that loops (rule creation rejects cycles). One found stale isn't marked
/// seen: another series' rule for it may be the live one.
fn queue_destinations(
    ctx: &Context,
    series: &TimeSeries,
    seen: &mut AHashSet<Box<[u8]>>,
    pending: &mut Vec<ValkeyString>,
) {
    for rule in &series.rules {
        // A destination renamed while its relink waits for the save is written under its new
        // name (see `links::current_name`).
        let Some(dest) = current_dest(ctx, series, rule) else {
            continue;
        };
        if seen.contains(dest.as_ref()) {
            continue;
        }
        let dest_key = create_key_string(ctx, &dest);
        if may_be_dest(ctx, &series.key, &dest_key) {
            seen.insert(dest.as_ref().into());
            pending.push(dest_key);
        }
    }
}
