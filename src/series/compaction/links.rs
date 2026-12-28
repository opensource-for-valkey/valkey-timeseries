use super::{CompactionRule, rebuild_open_bucket_as_of};
use crate::aggregators::AggregationHandler;
use crate::common::Sample;
use crate::common::context::{
    as_module_internal_call, create_key_string, get_current_db, key_for_display, set_current_db,
};
use crate::common::forkless::{
    current_forkless_save, expedite, is_forkless_save_in_progress, is_in_use_reply,
    note_unguarded_replicated_write,
};
use crate::common::logging::log_warning;
use crate::common::sync::{read_lock, write_lock};
use crate::error_consts;
use crate::is_main_thread;
use crate::series::index::persistence::is_loading_active;
use crate::series::series_data_type::{TIMESERIES_TYPE_ENCODING_VERSION, save_to_string};
use crate::series::{
    SeriesLink, TimeSeries, is_key_in_use, try_get_timeseries, try_get_timeseries_mut,
};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use valkey_module::{
    CallOptionsBuilder, CallResult, Context, ContextFlags, Status, ValkeyError, ValkeyResult,
    ValkeyString,
};

/// The key of the series that feeds `series`, while that source still has a rule for it.
///
/// `src_series` alone does not make `series` a compaction destination: the source may since
/// have been deleted or overwritten, or `series` may be a `RESTORE`d copy of a destination,
/// whose link still names the original's source. Like compaction itself, anything that asks
/// whether a series has a source must check the back-link.
pub(crate) fn live_source_key(ctx: &Context, series: &TimeSeries) -> Option<ValkeyString> {
    let source_key = source_key_of(ctx, series)?;
    let feeds_series = matches!(
        try_get_timeseries(ctx, &source_key, None),
        Ok(Some(source)) if source
            .rules
            .iter()
            .any(|rule| rule_feeds(ctx, &source, rule, &series.key))
    );
    feeds_series.then_some(source_key)
}

/// Whether `rule`, held by `source`, may still have a destination:
/// false only when its key is known to be gone, to hold another kind of value, or to name another
/// source, the test the cascade applies before writing. Anything that cannot be told counts as
/// live: a destination in use, and a rule whose destination is the source itself, which the
/// caller has open. A destination renamed during a forkless save, whose relink is still pending,
/// is found under its new name, as the cascade finds it.
///
/// A rule outlives its destination until a write next tries to open it, which an append inside
/// the open bucket does not do. Anything that acts on a stored rule without opening its
/// destination must ask.
pub(super) fn rule_may_be_live(ctx: &Context, source: &TimeSeries, rule: &CompactionRule) -> bool {
    let Some(dest_key) = current_dest(ctx, source, rule) else {
        return false;
    };
    dest_key.as_ref() == source.key.as_ref()
        || may_be_dest(ctx, &source.key, &create_key_string(ctx, &dest_key))
}

/// Whether the series under `dest_key` may be a destination of the one under `source_key`: it
/// names it as its source, or is in use, which leaves that open. Read-only.
pub(super) fn may_be_dest(ctx: &Context, source_key: &[u8], dest_key: &ValkeyString) -> bool {
    match try_get_timeseries(ctx, dest_key, None) {
        Ok(Some(dest)) => links_back(ctx, &dest, source_key),
        Ok(None) => false,
        Err(err) => is_key_in_use(&err),
    }
}

/// The key that `rule`, held by `source`, writes: its destination's name, or, for a destination
/// renamed during a forkless save whose relink is still pending, the new name the cascade finds
/// it under. `None` when neither names `source` as its source.
pub(crate) fn live_rule_dest(
    ctx: &Context,
    source: &TimeSeries,
    rule: &CompactionRule,
) -> Option<ValkeyString> {
    let dest_key = current_dest(ctx, source, rule)?;
    let dest_key = create_key_string(ctx, &dest_key);
    let names_source = matches!(
        try_get_timeseries(ctx, &dest_key, None),
        Ok(Some(dest)) if links_back(ctx, &dest, &source.key)
    );
    names_source.then_some(dest_key)
}

/// Whether `dest`'s source link names `source_key`: by name, or by the name the source had
/// before a rename whose relink is still pending. The test the cascade applies before writing.
pub(super) fn links_back(ctx: &Context, dest: &TimeSeries, source_key: &[u8]) -> bool {
    dest.src_series
        .as_ref()
        .and_then(|src| current_name(|| get_current_db(ctx), &dest.key, src.key(), End::Source))
        .is_some_and(|src| src.as_ref() == source_key)
}

/// The key `series`' source link names: its new name if the source was renamed and the relink
/// of `series` is still pending (see `defer_relinks`).
fn source_key_of(ctx: &Context, series: &TimeSeries) -> Option<ValkeyString> {
    let src = series.src_series.as_ref()?.key();
    let src = current_name(|| get_current_db(ctx), &series.key, src, End::Source)?;
    Some(create_key_string(ctx, &src))
}

/// The key that `rule`, one of `source`'s, writes to (see [`current_name`]).
pub(super) fn current_dest<'a>(
    ctx: &Context,
    source: &TimeSeries,
    rule: &'a CompactionRule,
) -> Option<Cow<'a, [u8]>> {
    current_name(
        || get_current_db(ctx),
        &source.key,
        rule.dest.key(),
        End::Dest(&source.rules),
    )
}

/// Whether `rule`, held by `parent`, feeds the series under `key`: by name, or by the name it had
/// before a rename whose relink is still pending.
fn rule_feeds(ctx: &Context, parent: &TimeSeries, rule: &CompactionRule, key: &[u8]) -> bool {
    current_dest(ctx, parent, rule).is_some_and(|dest| dest.as_ref() == key)
}

/// The still-open bucket of the rule that feeds `series`, a compaction destination (`LATEST`).
pub(crate) fn get_latest_compaction_sample(ctx: &Context, series: &TimeSeries) -> Option<Sample> {
    let parent_key = source_key_of(ctx, series)?;
    let Ok(Some(parent)) = try_get_timeseries(ctx, &parent_key, None) else {
        // No source series or it doesn't exist
        return None;
    };

    let rule = parent
        .rules
        .iter()
        .find(|rule| rule_feeds(ctx, &parent, rule, &series.key))?;
    let (start, mut agg) = if rule.dirty {
        // Failed applications and load repairs leave the saved aggregator untrustworthy.
        // Rebuild a copy so LATEST is correct before the next write, without mutating state
        // from a read command or clearing the dirty flag the write path still needs.
        let mut rebuilt = rule.clone();
        rebuild_open_bucket_as_of(
            &parent,
            &mut rebuilt,
            parent.last_sample.map(|s| s.timestamp),
        );
        let start = rebuilt.bucket_start?;
        // An open bucket has no destination entry, and every read places it after the stored
        // samples. One that starts at or before the destination's last sample means a failed
        // removal left buckets it should have retracted: report the stored data, as reads
        // without LATEST do, rather than a bucket on top of or behind it.
        if series
            .last_sample
            .is_some_and(|last| start <= last.timestamp)
        {
            return None;
        }
        (start, rebuilt.aggregator)
    } else {
        (rule.bucket_start?, rule.aggregator.clone())
    };
    let value = AggregationHandler::finalize(&mut agg);

    let sample = Sample::new(start, value);
    Some(sample)
}

/// Points the compaction partners of a series renamed from `old_key` to its current key at that
/// key: its source's rule for it, and each of its destinations' source link.
///
/// A `RENAME` onto one of the series' own partners overwrote (deleted) that partner, leaving a
/// link that names the series itself. Such a link is dropped: a self-rule is never applied
/// (compaction skips it as a cycle, so it is never pruned as stale), `TS.DELETERULE` refuses a
/// self-rule, and a self source link would make the series look like a compaction destination
/// forever, so `TS.CREATERULE` could never target it.
///
/// The source may also still hold a stale rule for the current key, whose series was deleted or
/// overwritten by this `RENAME`. It is dropped: re-pointing the live rule beside it would leave two
/// rules for one destination, both matching its back-link, and the stale one could write to it.
pub(crate) fn relink_renamed_series(ctx: &Context, series: &mut TimeSeries, old_key: &[u8]) {
    let db = get_current_db(ctx);
    // First, so a link a pending relink points at the series itself is dropped below.
    adopt_pending_relinks((db, old_key), db, series);
    let new_key: &[u8] = &series.key;
    series.rules.retain(|rule| !rule.dest.points_to(new_key));
    if series
        .src_series
        .as_ref()
        .is_some_and(|src| src.points_to(new_key))
    {
        series.src_series = None;
    }

    // No link names the renamed series any more, so none of the partners is the series the
    // caller holds.
    let partners: Vec<&SeriesLink> = series
        .src_series
        .iter()
        .chain(series.rules.iter().map(|rule| &rule.dest))
        .collect();
    if partners.is_empty() {
        return;
    }
    // Relinks can outlive the save by one retry, and this one must follow them.
    let saving = is_forkless_save_in_progress();
    if saving || has_pending_relinks() {
        if defer_relinks(ctx, db, &partners, old_key, new_key) {
            return;
        }
        // A read-only replica: the server runs no post-notification jobs there.
        if saving {
            note_unguarded_replicated_write();
        }
    }
    for partner in partners {
        match try_get_timeseries_mut(ctx, &partner.to_key_string(ctx), None) {
            Ok(Some(mut partner)) => {
                settle_pending_relinks(ctx, &mut partner);
                relink_partner(&mut partner, old_key, new_key);
            }
            // Only a replica's own forkless save holds a partner here, and the primary's write
            // can't wait for it: the link stays stale and compaction drops the rule.
            Err(err) if is_key_in_use(&err) => log_warning(format!(
                "TSDB: could not relink '{}' after a rename: this replica's forkless save holds \
                 it, so its compaction rule with '{}' is lost on this replica",
                key_for_display(partner.key()),
                key_for_display(new_key),
            )),
            Ok(None) | Err(_) => {}
        }
    }
}

/// Points `partner`'s links to `old_key` at `new_key`: its rule for the renamed series, if it is
/// the source, or its source link, if it is a destination. A source's rule for whatever `new_key`
/// held before the rename is dropped first, so it is not left with two rules for one key.
/// Nothing changes when the keys are the same, whose rule that drop would otherwise take.
fn relink_partner(partner: &mut TimeSeries, old_key: &[u8], new_key: &[u8]) {
    relink(
        &mut partner.rules,
        &mut partner.src_series,
        old_key,
        new_key,
    );
}

/// [`relink_partner`] over the partner's links alone.
fn relink(
    rules: &mut Vec<CompactionRule>,
    src_series: &mut Option<SeriesLink>,
    old_key: &[u8],
    new_key: &[u8],
) {
    if old_key == new_key {
        return;
    }
    if rules.iter().any(|rule| rule.dest.points_to(old_key)) {
        rules.retain(|rule| !rule.dest.points_to(new_key));
    }
    for rule in rules.iter_mut() {
        if rule.dest.points_to(old_key) {
            rule.dest = SeriesLink::from_key(new_key);
        }
    }
    if let Some(src) = src_series.as_mut()
        && src.points_to(old_key)
    {
        *src = SeriesLink::from_key(new_key);
    }
}

// ---------------------------------------------------------------------------
// Relinking during a forkless save
// ---------------------------------------------------------------------------
//
// RENAME declares only its own two keys, and the relink writes the partners. Written from the
// rename event, a partner a forkless disk save hasn't reached is marked modified and left out of
// the snapshot, and one the save holds can't be opened at all. So while a save runs, the event
// records each partner's relink in `PENDING_RELINKS` and queues a post-notification job, which
// relinks each through `TS._RELINK` (its declared key is the partner), once the save has captured
// the partner. One that must wait stays recorded, retried from a timer until the save lets it
// through. Until then everything that follows a link resolves its name through [`current_name`],
// so the stale link isn't mistaken for a broken one.
//
// A relink is recorded by the event, not by the job, because the job runs only once the whole
// execution unit has: a `MULTI` or a script can rename the partner, or the renamed series again,
// before it does.
//
// The relinks of one partner are a log: they run in the order of the renames, each on the links
// the ones before it left, exactly as they would have run from the events. They are not folded
// together. After `RENAME a b; RENAME b c`, `a -> c` alone forgets that the source's rule for
// whatever `b` held is gone, and `b -> c` then moves that rule over the live one. So a partner's
// whole log runs at once ([`settle_pending_relinks`]), and before anything else rewrites or
// writes through its links: a rename of the partner ([`adopt_pending_relinks`]), `TS.CREATERULE`
// and `TS.DELETERULE`, and a write that compacts through it ([`settle_written_series`]).
//
// Replication. Online replicas, the AOF and a full sync from disk replay every RENAME and relink
// from its event, so they need nothing more. A diskless full sync is sent a command only if it
// had been sent one of the keys the command declares, so it can have a partner and never see the
// RENAME of the other end. `TS._RELINK` is for it, but reaches them all. Therefore:
//
// - It carries the partner's links as the log left them, not the renames. Those can't be run
//   twice: once `RENAME b a` has followed `RENAME a c`, a second `a -> c` moves the other rule.
// - The save is first asked about the partner together with the renamed series
//   ([`relink_through_call`]). It sends a key a write needs ahead of the commands already queued.
//   Asked about the partner alone, it could send it, relinked, ahead of a RENAME it had queued,
//   whose event on the replica would then relink it again.

// A relink is for one series, but recorded under a key and a db. So it goes where its partner
// goes: `RENAME` and `MOVE` adopt it ([`adopt_pending_relinks`]), `SWAPDB` changes its db
// ([`swap_pending_relink_dbs`]). And it ends with its partner: another series that comes to the
// key, created or restored, or another dataset, brings its own links
// ([`forget_pending_relinks`], [`forget_pending_relinks_of_db`]). A `COPY` brings none, so a
// relink left for the key finds nothing to change.
//
// The log is in memory only, so a series is written out with the links it leaves
// ([`links_to_save`]).

/// A relink a forkless save made wait: once the partner's earlier relinks have run, `partner`, in
/// `db`, names `old` instead of `new`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingRelink {
    db: i32,
    partner: Box<[u8]>,
    old: Box<[u8]>,
    new: Box<[u8]>,
    /// The forkless save that was running at the rename (`current_forkless_save`): its snapshot
    /// is from before it.
    save: u32,
}

/// Written on the main thread only. A forkless save's thread reads it (see [`links_to_save`]),
/// and so may a fork child, which inherits that thread's lock with nobody to release it: a read
/// lock doesn't block the child's own read, where a mutex would hang it.
static PENDING_RELINKS: RwLock<Vec<PendingRelink>> = RwLock::new(Vec::new());
/// `PENDING_RELINKS.len()`, so the compaction path's lookups cost a load when nothing waits.
static PENDING_COUNT: AtomicUsize = AtomicUsize::new(0);
/// A retry timer is armed.
static RETRY_ARMED: AtomicBool = AtomicBool::new(false);
/// A post-notification job that runs the pending relinks is queued: one per execution unit
/// does them all.
static JOB_QUEUED: AtomicBool = AtomicBool::new(false);

const RELINK_COMMAND: &str = "TS._RELINK";
/// The first retry's delay, and the delay again after a round that relinked something.
const RELINK_RETRY: Duration = Duration::from_millis(5);
/// The longest delay between retries.
const RELINK_RETRY_MAX: Duration = Duration::from_millis(160);
/// The delay after a round the server refused: the save doesn't decide when that ends.
const RELINK_RETRY_FAILED: Duration = Duration::from_secs(1);
/// A relink failed since relinks last had nothing left to do.
static RELINK_FAILING: AtomicBool = AtomicBool::new(false);
/// The delay before the next retry, in milliseconds (see [`next_retry_delay`]).
static RETRY_DELAY_MS: AtomicU64 = AtomicU64::new(RELINK_RETRY.as_millis() as u64);

/// Which end of a rule a link names.
#[derive(Debug, Clone, Copy)]
pub(super) enum End<'r> {
    /// A destination's link to its source.
    Source,
    /// A source's rule, naming its destination. With all the rules that source holds: whether a
    /// relink drops one depends on the others.
    Dest(&'r [CompactionRule]),
}

/// What `link`, held by the series under `holder`, names now: `link` itself, or, while relinks of
/// `holder` wait for a forkless save, the name they will leave in its place. `None` when they
/// will drop it: a rule whose destination a rename overwrote.
///
/// Asked by the series holding the link, not by name alone. A name freed by a rename can be
/// taken again, and renamed again, while the first relink still waits; another series' link to
/// the new holder of the name is no stale link.
///
/// `db` is asked only while a relink is pending, which needs a forkless save: outside one this
/// is a single load, and the caller's selected db is never looked up.
pub(super) fn current_name<'a>(
    db: impl FnOnce() -> i32,
    holder: &[u8],
    link: &'a [u8],
    end: End<'_>,
) -> Option<Cow<'a, [u8]>> {
    if !has_pending_relinks() {
        return Some(Cow::Borrowed(link));
    }
    let db = db();
    follow_relinks(&read_lock(&PENDING_RELINKS), db, holder, link, end)
}

/// [`current_name`] over `pending`: what [`relink`] makes of `link`, one relink of `holder` after
/// another. `None` for a rule that one drops: another rule of `holder` is then given its name.
fn follow_relinks<'a>(
    pending: &[PendingRelink],
    db: i32,
    holder: &[u8],
    link: &'a [u8],
    end: End<'_>,
) -> Option<Cow<'a, [u8]>> {
    let mut renamed: Option<&[u8]> = None;
    // The names `holder`'s rules have by now. Rules naming one key share their fate, so the one
    // asked about needs no telling apart from another with its name.
    let mut others: Vec<&[u8]> = Vec::new();
    let mut followed = false;
    for relink in pending {
        if relink.db != db || relink.partner.as_ref() != holder || relink.old == relink.new {
            continue;
        }
        let (old, new) = (relink.old.as_ref(), relink.new.as_ref());
        if let End::Dest(rules) = end
            && !std::mem::replace(&mut followed, true)
        {
            others.extend(rules.iter().map(|rule| rule.dest.key()));
        }
        let current = renamed.unwrap_or(link);
        if old == current {
            renamed = Some(new);
        } else if new == current && others.contains(&old) {
            return None;
        }
        if others.contains(&old) {
            others.retain(|name| *name != new);
        }
        for name in &mut others {
            if *name == old {
                *name = new;
            }
        }
    }
    Some(match renamed {
        Some(new) => Cow::Owned(new.to_vec()),
        None => Cow::Borrowed(link),
    })
}

/// Brings the pending relinks up to date with a `RENAME` or `MOVE` that took `series` from
/// `from`, a db and a key, to `db` and its current key. For a rename, before its own relinks are
/// recorded.
pub(crate) fn adopt_pending_relinks(from: (i32, &[u8]), db: i32, series: &mut TimeSeries) {
    if !has_pending_relinks() {
        return;
    }
    let mut pending = write_lock(&PENDING_RELINKS);
    adopt_relinks(&mut pending, from, db, series);
    PENDING_COUNT.store(pending.len(), Ordering::Release);
}

/// [`adopt_pending_relinks`] over `pending`:
///
/// - a relink for `series` itself is applied to it now: the command declared its key, so the save
///   has captured it. What stays, under the new key, changes nothing and has the job send the
///   links: a syncing replica may not have been sent the rename behind the relink.
/// - one for a series the new key held before is dropped: that series is gone.
///
/// In that order: for a `MOVE` in a `MULTI`, Valkey 9.1+ gives `from`'s db as the new one too.
fn adopt_relinks(
    pending: &mut Vec<PendingRelink>,
    (from_db, old_key): (i32, &[u8]),
    db: i32,
    series: &mut TimeSeries,
) {
    let new_key: Box<[u8]> = series.key.as_ref().into();
    pending.retain_mut(|relink| {
        if relink.db == from_db && relink.partner.as_ref() == old_key {
            relink_partner(series, &relink.old, &relink.new);
            relink.db = db;
            relink.partner = new_key.clone();
            relink.old = relink.new.clone();
            return true;
        }
        relink.db != db || relink.partner != new_key
    });
}

/// Drops the relinks of `key` in `db` that still wait: a new series is about to take the key, or
/// just has, and they were for the one before it.
pub(crate) fn forget_pending_relinks(db: i32, key: &[u8]) {
    take_pending_relinks(db, key);
}

/// Drops every relink that waits in `db`, or in any with `None`: its dataset was flushed.
pub(crate) fn forget_pending_relinks_of_db(db: Option<i32>) {
    if !has_pending_relinks() {
        return;
    }
    let mut pending = write_lock(&PENDING_RELINKS);
    pending.retain(|relink| db.is_some_and(|db| relink.db != db));
    PENDING_COUNT.store(pending.len(), Ordering::Release);
}

/// Has the pending relinks follow their partners through `SWAPDB first second`.
pub(crate) fn swap_pending_relink_dbs(first: i32, second: i32) {
    if has_pending_relinks() {
        swap_relink_dbs(&mut write_lock(&PENDING_RELINKS), first, second);
    }
}

/// [`swap_pending_relink_dbs`] over `pending`.
fn swap_relink_dbs(pending: &mut [PendingRelink], first: i32, second: i32) {
    for relink in pending {
        if relink.db == first {
            relink.db = second;
        } else if relink.db == second {
            relink.db = first;
        }
    }
}

/// Whether any relink waits. A single load, so a write can ask outside a save.
pub(crate) fn has_pending_relinks() -> bool {
    PENDING_COUNT.load(Ordering::Acquire) != 0
}

/// Runs the relinks of `series` that still wait, before the caller changes its links itself: run
/// afterwards, one could move or drop a new rule for a key that took a name it mentions. The
/// caller must hold `series` as a key the save has captured, as it has any its command declares.
/// The links they leave are replicated, ahead of the command.
pub(crate) fn settle_pending_relinks(ctx: &Context, series: &mut TimeSeries) {
    let settled = take_pending_relinks(get_current_db(ctx), &series.key);
    if settled.is_empty() {
        return;
    }
    for relink in &settled {
        relink_partner(series, &relink.old, &relink.new);
    }
    let Some(links) = save_to_string(&links_only(series)) else {
        log_warning(format!(
            "TSDB: could not replicate the compaction links of '{}' after a rename",
            key_for_display(&series.key)
        ));
        return;
    };
    let version = TIMESERIES_TYPE_ENCODING_VERSION.to_string();
    let args: [&[u8]; 3] = [&series.key, links.as_slice(), version.as_bytes()];
    ctx.replicate(RELINK_COMMAND, args.as_slice());
}

/// Settles the relinks of every series a write is about to write through: `sources`, which the
/// caller holds, and the series under `others`, which it must not. A replica in a full sync
/// applies the write to the links it was sent, and would drop a rule whose destination it can't
/// find under the old name. The save must have captured them all.
pub(crate) fn settle_written_series<'a>(
    ctx: &Context,
    sources: &mut [&mut TimeSeries],
    others: impl IntoIterator<Item = &'a ValkeyString>,
) {
    if !has_pending_relinks() {
        return;
    }
    let db = get_current_db(ctx);
    let mut waiting: HashSet<Box<[u8]>> = waiting_partners(&read_lock(&PENDING_RELINKS))
        .into_iter()
        .filter(|waiting| waiting.db == db)
        .map(|waiting| waiting.partner)
        .collect();
    for series in sources {
        if waiting.remove(series.key.as_ref()) {
            settle_pending_relinks(ctx, series);
        }
    }
    for key in others {
        if waiting.remove(key.as_slice())
            && let Ok(Some(mut series)) = try_get_timeseries_mut(ctx, key, None)
        {
            settle_pending_relinks(ctx, &mut series);
        }
    }
}

/// A series with the links of `series` and nothing else: what [`RELINK_COMMAND`] replicates.
/// The rules go whole, open buckets included, since a replica may have lost one.
fn links_only(series: &TimeSeries) -> TimeSeries {
    TimeSeries {
        rules: series.rules.clone(),
        src_series: series.src_series.clone(),
        ..TimeSeries::new()
    }
}

/// The links `series`, in `db`, is to be written to an RDB or a `DUMP` with in place of its own:
/// what its waiting relinks will leave. `None` when none wait, so its own do. (An AOF rewrite
/// needs none of this: the relinks follow it into the AOF as [`RELINK_COMMAND`]s.)
///
/// The renamed series is written under its new name, and the relinks don't outlive the process,
/// so its old name in a partner's link would never be put right. The exception is the forkless
/// save the relinks wait for: its snapshot has the renamed series under the old name. That save
/// runs on a thread of its own, which nothing else that writes a series does.
pub(crate) fn links_to_save(
    db: impl FnOnce() -> i32,
    series: &TimeSeries,
) -> Option<(Vec<CompactionRule>, Option<SeriesLink>)> {
    let linked = !series.rules.is_empty() || series.src_series.is_some();
    if !linked || !has_pending_relinks() {
        return None;
    }
    let snapshot = if is_main_thread() {
        0
    } else {
        current_forkless_save()
    };
    links_after_relinks(&read_lock(&PENDING_RELINKS), db(), series, snapshot)
}

/// [`links_to_save`] over `pending`, without the relinks of the save `snapshot` unless it is 0.
fn links_after_relinks(
    pending: &[PendingRelink],
    db: i32,
    series: &TimeSeries,
    snapshot: u32,
) -> Option<(Vec<CompactionRule>, Option<SeriesLink>)> {
    let mut links = None;
    for pending in pending {
        if pending.db != db
            || pending.partner.as_ref() != series.key.as_ref()
            || (snapshot != 0 && pending.save == snapshot)
        {
            continue;
        }
        let (rules, src_series) =
            links.get_or_insert_with(|| (series.rules.clone(), series.src_series.clone()));
        relink(rules, src_series, &pending.old, &pending.new);
    }
    links
}

/// Gives `series` the links in `links`, made by [`links_only`].
fn replace_links(series: &mut TimeSeries, links: TimeSeries) {
    series.rules = links.rules;
    series.src_series = links.src_series;
}

/// Applies the links a primary replicated for `series` (see [`settle_pending_relinks`]). They
/// take in every rename up to then, so relinks that still wait here have nothing left to do.
pub(crate) fn load_replicated_links(ctx: &Context, series: &mut TimeSeries, links: TimeSeries) {
    take_pending_relinks(get_current_db(ctx), &series.key);
    replace_links(series, links);
}

/// [`take_relinks_of`] from the process-wide relinks.
fn take_pending_relinks(db: i32, partner: &[u8]) -> Vec<PendingRelink> {
    if !has_pending_relinks() {
        return Vec::new();
    }
    let mut pending = write_lock(&PENDING_RELINKS);
    let taken = take_relinks_of(&mut pending, db, partner);
    PENDING_COUNT.store(pending.len(), Ordering::Release);
    taken
}

/// Removes the relinks of `partner` in `db` from `pending`, and returns them in order.
fn take_relinks_of(
    pending: &mut Vec<PendingRelink>,
    db: i32,
    partner: &[u8],
) -> Vec<PendingRelink> {
    pending
        .extract_if(.., |relink| {
            relink.db == db && relink.partner.as_ref() == partner
        })
        .collect()
}

/// Records the relink of each of `partners` and has a post-notification job run them. Returns
/// `false`, recording nothing, where the server runs no such jobs (a read-only replica, or while
/// loading), and the caller relinks inline.
fn defer_relinks(
    ctx: &Context,
    db: i32,
    partners: &[&SeriesLink],
    old_key: &[u8],
    new_key: &[u8],
) -> bool {
    // Asked first: the crate leaks the callback of a job the server refuses.
    if ctx
        .get_flags()
        .intersects(ContextFlags::READONLY | ContextFlags::LOADING)
    {
        return false;
    }
    let save = current_forkless_save();
    let recorded = {
        let mut pending = write_lock(&PENDING_RELINKS);
        let recorded = pending.len();
        pending.extend(partners.iter().map(|partner| PendingRelink {
            db,
            partner: partner.key().into(),
            old: old_key.into(),
            new: new_key.into(),
            save,
        }));
        PENDING_COUNT.store(pending.len(), Ordering::Release);
        recorded
    };
    if JOB_QUEUED.swap(true, Ordering::AcqRel) {
        return true;
    }
    let status = ctx.add_post_notification_job(|ctx| {
        JOB_QUEUED.store(false, Ordering::Release);
        run_pending_relinks(ctx);
    });
    if status == Status::Ok {
        return true;
    }
    JOB_QUEUED.store(false, Ordering::Release);
    // Nothing ran in between: only this call's relinks follow `recorded`.
    let mut pending = write_lock(&PENDING_RELINKS);
    pending.truncate(recorded);
    PENDING_COUNT.store(pending.len(), Ordering::Release);
    false
}

/// A series whose relinks wait, and the names they give the series it is linked to.
#[derive(Debug, PartialEq, Eq)]
struct WaitingPartner {
    db: i32,
    partner: Box<[u8]>,
    names: Vec<Box<[u8]>>,
}

/// The partners `pending` holds relinks of, each once, in the order of their first relinks.
fn waiting_partners(pending: &[PendingRelink]) -> Vec<WaitingPartner> {
    let mut partners: Vec<WaitingPartner> = Vec::new();
    let mut positions: HashMap<(i32, &[u8]), usize> = HashMap::new();
    for relink in pending {
        let position = *positions
            .entry((relink.db, relink.partner.as_ref()))
            .or_insert_with(|| {
                partners.push(WaitingPartner {
                    db: relink.db,
                    partner: relink.partner.clone(),
                    names: Vec::new(),
                });
                partners.len() - 1
            });
        partners[position].names.push(relink.new.clone());
    }
    partners
}

/// What became of one attempt to run a partner's relinks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Attempt {
    /// They ran, or the partner is gone: nothing is left to do.
    Done,
    /// The save still holds the partner.
    Held,
    /// The server refused the call, as it does while the cluster is down.
    Failed,
}

/// Runs the relinks of one partner through [`RELINK_COMMAND`].
///
/// The save is asked about the renamed series as well, though the command writes only the
/// partner: a diskless sync that sent their RENAME must then send the partner as it was, wait
/// until it has, and send this after both.
fn relink_through_call(ctx: &Context, waiting: &WaitingPartner) -> Attempt {
    let failed = |err: &dyn std::fmt::Display| {
        // A node also refuses a call for a key it no longer serves, and always will.
        let partner = create_key_string(ctx, &waiting.partner);
        if matches!(
            try_get_timeseries(ctx, &partner, None),
            Ok(None) | Err(ValkeyError::WrongType)
        ) {
            return Attempt::Done;
        }
        // Once per outage: every partner is refused, again on every retry.
        if !RELINK_FAILING.swap(true, Ordering::Relaxed) {
            log_warning(format!(
                "TSDB: could not relink '{}' after a rename, will retry: {err}",
                key_for_display(&waiting.partner)
            ));
        }
        Attempt::Failed
    };
    if is_forkless_save_in_progress() {
        let keys: Vec<ValkeyString> = std::iter::once(&waiting.partner)
            .chain(&waiting.names)
            .map(|key| create_key_string(ctx, key))
            .collect();
        match expedite(ctx, &keys) {
            Ok(false) => {}
            Ok(true) => return Attempt::Held,
            Err(err) => return failed(&err),
        }
    }
    let options = CallOptionsBuilder::new()
        .replicate()
        .errors_as_replies()
        .build();
    let args: [&[u8]; 1] = [&waiting.partner];
    let reply: CallResult =
        as_module_internal_call(|| ctx.call_ext(RELINK_COMMAND, &options, &args));
    match reply {
        Ok(_) => Attempt::Done,
        Err(err) if is_in_use_reply(err.as_bytes()) => Attempt::Held,
        Err(err) => failed(&err),
    }
}

fn arm_retry(ctx: &Context) {
    if !RETRY_ARMED.swap(true, Ordering::AcqRel) {
        let delay = Duration::from_millis(RETRY_DELAY_MS.load(Ordering::Relaxed));
        ctx.create_timer(delay, retry_pending_relinks, ());
    }
}

/// The delay before the retry after one that waited `delay`. A round calls [`RELINK_COMMAND`]
/// once per waiting partner, so while the save lets none through, rounds come less often, up
/// to [`RELINK_RETRY_MAX`]; one that relinked something starts again from [`RELINK_RETRY`]. One
/// that `failed` comes after [`RELINK_RETRY_FAILED`].
fn next_retry_delay(delay: Duration, progressed: bool, failed: bool) -> Duration {
    if progressed {
        RELINK_RETRY
    } else if failed {
        RELINK_RETRY_FAILED
    } else {
        (delay * 2).min(RELINK_RETRY_MAX)
    }
}

/// Timer callback: runs the pending relinks as a top-level call, so each goes through the
/// server's checks like a client command.
fn retry_pending_relinks(ctx: &Context, (): ()) {
    RETRY_ARMED.store(false, Ordering::Release);
    run_pending_relinks(ctx);
}

/// Tries every partner whose relinks wait, and arms the retry timer while any still does.
fn run_pending_relinks(ctx: &Context) {
    let saved_db = get_current_db(ctx);
    let waiting = waiting_partners(&read_lock(&PENDING_RELINKS));
    let (mut progressed, mut failed) = (false, false);
    for partner in &waiting {
        set_current_db(ctx, partner.db);
        match relink_through_call(ctx, partner) {
            Attempt::Done => {
                progressed = true;
                // The command took them, unless the partner is gone.
                take_pending_relinks(partner.db, &partner.partner);
            }
            Attempt::Held => {}
            Attempt::Failed => failed = true,
        }
    }
    set_current_db(ctx, saved_db);
    let more = has_pending_relinks();
    let delay = if more {
        let delay = Duration::from_millis(RETRY_DELAY_MS.load(Ordering::Relaxed));
        next_retry_delay(delay, progressed, failed)
    } else {
        RELINK_FAILING.store(false, Ordering::Relaxed);
        // Nothing left waits: the next save's first retry comes at the shortest delay.
        RELINK_RETRY
    };
    RETRY_DELAY_MS.store(delay.as_millis() as u64, Ordering::Relaxed);
    if more {
        arm_retry(ctx);
    }
}

/// The longest chain of compaction rules `TS.CREATERULE` builds: the number of rules from a
/// series with no source down to its furthest destination. Every write, delete and replicated
/// command walks the chain below the series it touches, so its length bounds that work.
pub const MAX_COMPACTION_CHAIN_LENGTH: usize = 8;

/// Checks that a new `source -> dest` rule keeps the rules a forest of small trees: it must not
/// close a cycle, the chain through it must hold at most [`MAX_COMPACTION_CHAIN_LENGTH`] rules,
/// `source` at most [`MAX_COMPACTION_RULES_PER_SOURCE`], and the tree it joins at most
/// [`MAX_COMPACTION_TREE_RULES`].
pub fn check_new_rule_links(
    ctx: &Context,
    source_key: &ValkeyString,
    dest_key: &ValkeyString,
) -> ValkeyResult<()> {
    // Read-only guards: callers acquire mutable guards only after this check, so a path that
    // reaches the source cannot alias an existing mutable borrow.
    let node = |key: &[u8]| rule_node(ctx, key);

    // Adding source -> dest creates a cycle exactly when dest can already reach the source.
    let below = walk_downstream(dest_key.as_slice(), source_key.as_slice(), node)?;
    if below.reaches_target {
        return Err(ValkeyError::Str(
            error_consts::COMPACTION_CIRCULAR_DEPENDENCY,
        ));
    }

    // Each series has at most one live source, so the chain through the new rule is the one
    // above `source`, the rule itself, and the longest branch below `dest`.
    let above = chain_above(source_key.as_slice(), node)?;
    let length = above.rules + 1 + below.longest;
    if length > MAX_COMPACTION_CHAIN_LENGTH {
        return Err(ValkeyError::String(format!(
            "TSDB: compaction rule would make a chain of {length} rules; at most \
             {MAX_COMPACTION_CHAIN_LENGTH} are allowed"
        )));
    }

    // A replay of the server's own AOF is exempt: an older build accepted any number of rules,
    // and a refused command there stops the server from starting.
    if is_loading_active() {
        return Ok(());
    }
    let rules = live_rules_besides(source_key.as_slice(), dest_key.as_slice(), node)?;
    if rules >= MAX_COMPACTION_RULES_PER_SOURCE {
        return Err(ValkeyError::String(format!(
            "TSDB: the source key already has {rules} compaction rules; at most \
             {MAX_COMPACTION_RULES_PER_SOURCE} are allowed"
        )));
    }

    // `dest` has no live source (the caller refused one), so it tops a tree of its own, and the
    // new rule joins that tree to the one `source` is in.
    let tree = rules_below(&above.top, node)? + 1 + below.rules;
    if tree > MAX_COMPACTION_TREE_RULES {
        return Err(ValkeyError::String(format!(
            "TSDB: compaction rule would make a tree of {tree} rules; at most \
             {MAX_COMPACTION_TREE_RULES} are allowed"
        )));
    }
    Ok(())
}

/// The most live compaction rules one series may hold. A write that closes a bucket applies
/// every rule of its series in turn, while holding the GIL, so this bounds the work one sample
/// can cause at each level of a chain.
pub const MAX_COMPACTION_RULES_PER_SOURCE: usize = 8;

/// The most live compaction rules in one tree: every rule fed, directly or through other rules,
/// by the same series at the top. A sample written there can close a bucket in every one of them
/// (with buckets as short as the sample interval, every sample does), so this bounds the work
/// one write can cause. The per-source and chain caps alone allow 8^8 rules.
pub const MAX_COMPACTION_TREE_RULES: usize = 64;

/// How many live rules `source` has for keys other than `dest`.
///
/// Stale rules do not count: none reaches a destination, and a write to `source` drops them once
/// it needs to open theirs (see `get_compaction_series`). Neither does a rule for `dest`, which
/// `TS.CREATERULE` replaces. A rule counts while its destination still names `source` as its
/// source, the test the compaction cascade itself applies.
fn live_rules_besides(
    source: &[u8],
    dest: &[u8],
    node: impl Fn(&[u8]) -> ValkeyResult<Option<RuleNode>>,
) -> ValkeyResult<usize> {
    let Some(series) = node(source)? else {
        return Ok(0);
    };
    let mut seen: HashSet<&[u8]> = HashSet::new();
    let mut live = 0;
    for key in series.dests.iter().map(Vec::as_slice) {
        if key == dest || !seen.insert(key) {
            continue;
        }
        if node(key)?.is_some_and(|d| d.source.as_deref() == Some(source)) {
            live += 1;
        }
    }
    Ok(live)
}

/// One series as the rule-graph walks see it.
#[derive(Clone, Debug, Default)]
struct RuleNode {
    /// The source its back-link names, if any: under its new name while a relink after a rename
    /// is pending.
    source: Option<Vec<u8>>,
    /// The keys its rules may write: each rule's destination and, while a relink after a rename
    /// is pending, the destination's new name, which the cascade tries next. A name that doesn't
    /// link back is no edge to the walks, so naming both is safe.
    dests: Vec<Vec<u8>>,
}

/// A key that holds no series is no node, whether missing or overwritten with another type: a
/// link to it is stale, and the walks skip it rather than fail the new rule with `WRONGTYPE`.
fn rule_node(ctx: &Context, key: &[u8]) -> ValkeyResult<Option<RuleNode>> {
    let key = create_key_string(ctx, key);
    let series = match try_get_timeseries(ctx, &key, None) {
        Err(ValkeyError::WrongType) => return Ok(None),
        other => other?,
    };
    Ok(series.map(|series| {
        node_of(&series, |link, end| {
            current_name(|| get_current_db(ctx), &series.key, link, end)
        })
    }))
}

/// `series` as the walks see it. `current` gives what a link of `series` names now
/// ([`current_name`]).
fn node_of(
    series: &TimeSeries,
    current: impl for<'a> Fn(&'a [u8], End<'_>) -> Option<Cow<'a, [u8]>>,
) -> RuleNode {
    RuleNode {
        source: series
            .src_series
            .as_ref()
            .and_then(|link| current(link.key(), End::Source))
            .map(Cow::into_owned),
        dests: series
            .rules
            .iter()
            .filter_map(|rule| current(rule.dest.key(), End::Dest(&series.rules)))
            .map(Cow::into_owned)
            .collect(),
    }
}

/// What [`walk_downstream`] found below its start.
#[derive(Debug, PartialEq)]
struct Downstream {
    /// The target is reachable through live rules (the walk stops there).
    reaches_target: bool,
    /// The most rules between the start and any series below it.
    longest: usize,
    /// How many live rules lie below the start, at any depth. Partial when the target was found.
    rules: usize,
}

/// Walks the live rules below `start`, looking for `target`.
///
/// Iterative, with an explicit stack: a chain is created at most
/// [`MAX_COMPACTION_CHAIN_LENGTH`] rules long, but one restored or loaded from data written
/// before the cap is not, and a recursive walk spends a stack frame per rule — enough of them
/// overflows the stack, which aborts the server.
///
/// A rule is an edge only while its destination's back-link names the rule's owner. A stale rule
/// (the destination was deleted and re-created, overwritten...) is not, and is checked before the
/// target: the target itself may be the re-created key.
fn walk_downstream(
    start: &[u8],
    target: &[u8],
    node: impl Fn(&[u8]) -> ValkeyResult<Option<RuleNode>>,
) -> ValkeyResult<Downstream> {
    walk_below(start, Some(target), node)
}

/// How many live rules lie below `start`, at any depth: the size of its tree when nothing feeds
/// it. Walks like [`walk_downstream`], with no target.
fn rules_below(
    start: &[u8],
    node: impl Fn(&[u8]) -> ValkeyResult<Option<RuleNode>>,
) -> ValkeyResult<usize> {
    Ok(walk_below(start, None, node)?.rules)
}

fn walk_below(
    start: &[u8],
    target: Option<&[u8]>,
    node: impl Fn(&[u8]) -> ValkeyResult<Option<RuleNode>>,
) -> ValkeyResult<Downstream> {
    let mut visited: HashSet<Vec<u8>> = HashSet::new();
    let mut longest = 0;
    // (series, the source whose rule led to it, rules between `start` and it)
    let mut stack: Vec<(Vec<u8>, Option<Vec<u8>>, usize)> = vec![(start.to_vec(), None, 0)];
    while let Some((key, from, depth)) = stack.pop() {
        let Some(series) = node(&key)? else {
            continue;
        };
        if let Some(from) = &from
            && series.source.as_deref() != Some(from.as_slice())
        {
            continue;
        }
        if target == Some(key.as_slice()) {
            return Ok(Downstream {
                reaches_target: true,
                longest,
                rules: visited.len().saturating_sub(1),
            });
        }
        if !visited.insert(key.clone()) {
            continue;
        }
        longest = longest.max(depth);
        for dest in series.dests {
            stack.push((dest, Some(key.clone()), depth + 1));
        }
    }
    // Every series visited but the start was reached through one live rule.
    Ok(Downstream {
        reaches_target: false,
        longest,
        rules: visited.len().saturating_sub(1),
    })
}

/// Whether one of a batch's rules (`dests`, the destination keys of every member's rules)
/// leads to a member of the batch, directly or through series outside it.
///
/// A batch command (`TS.MADD`, `TS.MDEL`) holds a writable guard on every member while it works.
/// If a member is downstream of another, the cascade from the upstream one would open it a second
/// time, and the per-series phases would apply the two in an order the command does not define.
/// Such a batch takes the sequential path instead.
///
/// Members are tested before they are opened and are never opened: their rules come from the
/// guards already held, and opening one would alias its guard. Only series outside the batch
/// are looked up. A failed lookup counts as reaching a member, since the sequential path is
/// correct for any batch. Iterative, like [`walk_downstream`].
///
/// `dests` and `node`'s answers name every key a rule may write: while a relink after a rename
/// is pending, a rule naming the renamed key writes it under its new name, as the cascade does
/// ([`current_name`]). Following the old name alone let a batch holding the
/// renamed destination take the parallel path, where the source's cascade opened it a second
/// time.
fn rules_reach_a_member<'k>(
    dests: impl IntoIterator<Item = &'k [u8]>,
    is_member: impl Fn(&[u8]) -> bool,
    node: impl Fn(&[u8]) -> ValkeyResult<Option<RuleNode>>,
) -> bool {
    let mut stack: Vec<Vec<u8>> = dests.into_iter().map(<[u8]>::to_vec).collect();
    let mut visited: HashSet<Vec<u8>> = HashSet::new();
    while let Some(key) = stack.pop() {
        if is_member(&key) {
            return true;
        }
        if !visited.insert(key.clone()) {
            continue;
        }
        match node(&key) {
            Ok(Some(series)) => stack.extend(series.dests),
            Ok(None) => {}
            Err(_) => return true,
        }
    }
    false
}

/// [`rules_reach_a_member`] for a batch whose members are `batch` (their rules read from the
/// guards the caller holds) and whose keys `is_member` recognizes.
pub(crate) fn batch_feeds_itself<'a>(
    ctx: &Context,
    batch: impl IntoIterator<Item = &'a TimeSeries>,
    is_member: impl Fn(&[u8]) -> bool,
) -> bool {
    let mut dests: Vec<Cow<[u8]>> = Vec::new();
    for series in batch {
        dests.extend((series.rules.iter()).filter_map(|rule| current_dest(ctx, series, rule)));
    }
    !dests.is_empty()
        && rules_reach_a_member(dests.iter().map(AsRef::as_ref), is_member, |key| {
            rule_node(ctx, key)
        })
}

/// What [`chain_above`] found above its start.
#[derive(Debug, PartialEq)]
struct Upstream {
    /// How many rules feed the start from above.
    rules: usize,
    /// The series at the top of the chain: the start itself when nothing feeds it.
    top: Vec<u8>,
}

/// How many rules feed `start` from above: the length of its chain of live sources.
#[cfg(test)]
fn rules_above(
    start: &[u8],
    node: impl Fn(&[u8]) -> ValkeyResult<Option<RuleNode>>,
) -> ValkeyResult<usize> {
    Ok(chain_above(start, node)?.rules)
}

/// The chain of live sources above `start`. A source is live while it still has a rule for the
/// series below it (see [`live_source_key`]).
fn chain_above(
    start: &[u8],
    node: impl Fn(&[u8]) -> ValkeyResult<Option<RuleNode>>,
) -> ValkeyResult<Upstream> {
    let mut visited: HashSet<Vec<u8>> = HashSet::new();
    let mut current = start.to_vec();
    let Some(mut series) = node(&current)? else {
        return Ok(Upstream {
            rules: 0,
            top: current,
        });
    };
    let mut count = 0;
    while let Some(source) = series.source.take() {
        let Some(parent) = node(&source)? else {
            break;
        };
        if !parent.dests.contains(&current) {
            break;
        }
        // Rule creation refuses cycles; this only keeps corrupt links from looping.
        if !visited.insert(std::mem::replace(&mut current, source)) {
            break;
        }
        count += 1;
        series = parent;
    }
    Ok(Upstream {
        rules: count,
        top: current,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregators::{AggregationType, Aggregator};
    use crate::series::compaction::CompactionRule;

    fn rule_to(dest: &str) -> CompactionRule {
        CompactionRule {
            dest: SeriesLink::from_key(dest.as_bytes()),
            aggregator: Aggregator::try_from(AggregationType::Sum).unwrap(),
            bucket_duration: 10,
            align_timestamp: 0,
            bucket_start: None,
            has_samples: false,
            dirty: false,
        }
    }

    #[test]
    fn a_partner_is_relinked_on_whichever_side_names_the_old_key() {
        let mut source = TimeSeries::new();
        source.rules = vec![rule_to("old"), rule_to("other")];
        relink_partner(&mut source, b"old", b"new");
        let dests: Vec<&[u8]> = source.rules.iter().map(|r| r.dest.key()).collect();
        assert_eq!(dests, [b"new".as_slice(), b"other".as_slice()]);

        let mut dest = TimeSeries::new();
        dest.src_series = Some(SeriesLink::from_key(b"old"));
        relink_partner(&mut dest, b"old", b"new");
        assert!(dest.src_series.as_ref().unwrap().points_to(b"new"));
    }

    /// The rule for the key a rename drops before relinking is, here, the rule to keep.
    #[test]
    fn relinking_a_key_to_itself_changes_nothing() {
        let mut source = TimeSeries::new();
        source.rules = vec![rule_to("a"), rule_to("other")];
        relink_partner(&mut source, b"a", b"a");
        let dests: Vec<&[u8]> = source.rules.iter().map(|r| r.dest.key()).collect();
        assert_eq!(dests, [b"a".as_slice(), b"other".as_slice()]);

        let mut dest = TimeSeries::new();
        dest.src_series = Some(SeriesLink::from_key(b"a"));
        relink_partner(&mut dest, b"a", b"a");
        assert!(dest.src_series.as_ref().unwrap().points_to(b"a"));
    }

    #[test]
    fn a_link_is_followed_through_the_pending_relinks_of_its_holder() {
        let _clear = ClearPendingRelinks;
        let push = |relink: PendingRelink| {
            let mut pending = write_lock(&PENDING_RELINKS);
            pending.push(relink);
            PENDING_COUNT.store(pending.len(), Ordering::Release);
        };
        let target = |db: i32, holder: &str, link: &str| -> Option<String> {
            let rules = [rule_to(link)];
            current_name(|| db, holder.as_bytes(), link.as_bytes(), End::Dest(&rules))
                .map(|name| String::from_utf8(name.into_owned()).unwrap())
        };

        // `RENAME a b` while `p`'s link to `a` waits.
        push(pending(3, "p", "a", "b"));
        assert_eq!(target(3, "p", "a").as_deref(), Some("b"));
        assert_eq!(target(4, "p", "a").as_deref(), Some("a"));
        // Only `p`'s link is stale: another series' link to `a` names whatever is there now.
        assert_eq!(target(3, "q", "a").as_deref(), Some("a"));

        // `RENAME b c` before the relink ran.
        push(pending(3, "p", "b", "c"));
        assert_eq!(target(3, "p", "a").as_deref(), Some("c"));

        // A new series takes the name `a` and is renamed `d` while `q`'s link to it waits too.
        // Each partner finds its own series: by name alone, `q` found `c`, whose source isn't
        // `q`, and dropped its rule as stale.
        push(pending(3, "q", "a", "d"));
        assert_eq!(target(3, "p", "a").as_deref(), Some("c"));
        assert_eq!(target(3, "q", "a").as_deref(), Some("d"));

        drop(_clear);
        assert_eq!(target(3, "p", "a").as_deref(), Some("a"));
    }

    /// Following a link and running the relinks must agree, whatever the renames: what is read
    /// and written while they wait is what they leave. `p` has rules for `a` and `b`, told apart
    /// by their bucket.
    #[test]
    fn a_followed_rule_names_what_the_relinks_leave_it_naming() {
        // (renames, in order; what the rules for `a` and `b` end up naming)
        type Case = (
            &'static [(&'static str, &'static str)],
            [Option<&'static str>; 2],
        );
        let cases: [Case; 9] = [
            // A name `p` has no rule for: its rule for the other key stays.
            (&[("copy", "a")], [Some("a"), Some("b")]),
            (&[("a", "b"), ("copy", "a")], [Some("b"), None]),
            (&[("a", "b"), ("a", "b")], [Some("b"), None]),
            (&[("a", "b")], [Some("b"), None]),
            (&[("a", "b"), ("b", "a")], [Some("a"), None]),
            (&[("a", "b"), ("b", "c")], [Some("c"), None]),
            (&[("a", "c"), ("b", "a")], [Some("c"), Some("a")]),
            (
                &[("a", "t"), ("b", "a"), ("t", "b")],
                [Some("b"), Some("a")],
            ),
            (&[("a", "t"), ("t", "a")], [Some("a"), Some("b")]),
        ];
        for (renames, expected) in cases {
            let log: Vec<PendingRelink> = renames
                .iter()
                .map(|(old, new)| pending(0, "p", old, new))
                .collect();
            let mut source = series_at("p");
            source.rules = vec![rule_to("a"), rule_to("b")];
            source.rules[1].bucket_duration = 50;

            let followed = [b"a", b"b"]
                .map(|link| follow_relinks(&log, 0, b"p", link, End::Dest(&source.rules)));
            assert_eq!(
                followed.each_ref().map(Option::as_deref),
                expected.map(|name| name.map(str::as_bytes)),
                "{renames:?}"
            );

            for relink in &log {
                relink_partner(&mut source, &relink.old, &relink.new);
            }
            let left = [10, 50].map(|bucket| {
                let mut rules = source.rules.iter().filter(|r| r.bucket_duration == bucket);
                let name = rules.next().map(|r| r.dest.key());
                assert!(rules.next().is_none());
                name
            });
            assert_eq!(
                left,
                expected.map(|name| name.map(str::as_bytes)),
                "{renames:?}"
            );
        }
    }

    /// The same for every log of up to four renames between four names, of which `p` has rules
    /// for two and its source link for one.
    #[test]
    fn following_the_relinks_agrees_with_running_them() {
        const NAMES: [&str; 4] = ["a", "b", "c", "d"];
        let renames: Vec<(&str, &str)> = NAMES
            .iter()
            .flat_map(|old| NAMES.iter().map(move |new| (*old, *new)))
            .collect();
        let mut logs: Vec<Vec<PendingRelink>> = vec![Vec::new()];
        let mut start = 0;
        for _ in 0..4 {
            let end = logs.len();
            for i in start..end {
                for (old, new) in &renames {
                    let mut log = logs[i].clone();
                    log.push(pending(0, "p", old, new));
                    logs.push(log);
                }
            }
            start = end;
        }
        for log in &logs {
            let mut p = series_at("p");
            p.rules = vec![rule_to("a"), rule_to("b")];
            p.rules[1].bucket_duration = 50;
            p.src_series = Some(SeriesLink::from_key(b"a"));
            let name = |link: Option<Cow<[u8]>>| link.map(Cow::into_owned);
            let rules = End::Dest(&p.rules);
            let followed = [b"a", b"b"].map(|link| name(follow_relinks(log, 0, b"p", link, rules)));
            let source = name(follow_relinks(log, 0, b"p", b"a", End::Source));
            for relink in log {
                relink_partner(&mut p, &relink.old, &relink.new);
            }
            let left = [10, 50].map(|bucket| {
                let rule = p.rules.iter().find(|r| r.bucket_duration == bucket);
                rule.map(|r| r.dest.key().to_vec())
            });
            assert_eq!(followed, left, "{log:?}");
            assert_eq!(source.as_deref(), p.src_series.as_ref().map(|s| s.key()));
        }
    }

    /// A round runs all of a partner's relinks in one call, so none can run ahead of an earlier
    /// one the save held back. The save decides over every series they name.
    #[test]
    fn a_round_takes_each_partner_once_with_every_name_its_relinks_give() {
        let relinks = [
            pending(0, "p", "a", "b"),
            pending(0, "q", "a", "b"),
            pending(1, "p", "a", "b"),
            pending(0, "p", "b", "c"),
        ];
        let waiting = |db, partner: &str, names: &[&str]| WaitingPartner {
            db,
            partner: partner.as_bytes().into(),
            names: names.iter().map(|name| name.as_bytes().into()).collect(),
        };
        assert_eq!(
            waiting_partners(&relinks),
            [
                waiting(0, "p", &["b", "c"]),
                waiting(0, "q", &["b"]),
                waiting(1, "p", &["b"]),
            ]
        );
    }

    /// Replaying the links a primary sends is right wherever the receiver's own relinks have
    /// got to, and run twice. Sending the renames instead moved `p`'s other rule, once a later
    /// rename had taken the name `a` again.
    #[test]
    fn replacing_the_links_of_a_series_leaves_the_senders() {
        let mut primary = series_at("p");
        primary.rules = vec![rule_to("a"), rule_to("b")];
        primary.src_series = Some(SeriesLink::from_key(b"up"));
        let mut replica = primary.clone();
        for (old, new) in [(b"a", b"c"), (b"b", b"a")] {
            relink_partner(&mut primary, old, new);
        }
        // Before any relink, then with a rule missing, as after dropping one it took for stale.
        for _ in 0..3 {
            replace_links(&mut replica, links_only(&primary));
            assert_eq!(replica.rules, primary.rules);
            assert!(replica.src_series.as_ref().unwrap().points_to(b"up"));
            assert_eq!(replica.key, primary.key);
            replica.rules.pop();
        }
    }

    #[test]
    fn settling_a_series_takes_only_its_own_relinks_in_order() {
        let mut relinks = vec![
            pending(0, "p", "a", "b"),
            pending(0, "q", "a", "b"),
            pending(1, "p", "a", "b"),
            pending(0, "p", "b", "c"),
        ];
        let taken = take_relinks_of(&mut relinks, 0, b"p");
        assert_eq!(
            taken,
            [pending(0, "p", "a", "b"), pending(0, "p", "b", "c")]
        );
        assert_eq!(
            relinks,
            [pending(0, "q", "a", "b"), pending(1, "p", "a", "b")]
        );
    }

    #[test]
    fn the_relink_retry_backs_off_until_a_relink_goes_through() {
        let mut delay = RELINK_RETRY;
        let mut delays = Vec::new();
        for _ in 0..7 {
            delay = next_retry_delay(delay, false, false);
            delays.push(delay.as_millis());
        }
        assert_eq!(delays, [10, 20, 40, 80, 160, 160, 160]);
        assert_eq!(next_retry_delay(delay, true, false), RELINK_RETRY);
        assert_eq!(next_retry_delay(delay, false, true), RELINK_RETRY_FAILED);
        // Once the server accepts the calls again, back to the save's pace.
        assert_eq!(
            next_retry_delay(RELINK_RETRY_FAILED, false, false),
            RELINK_RETRY_MAX
        );
    }

    /// Empties the process-wide pending relinks when dropped, so a test that fails midway leaves
    /// none behind for the tests running beside it.
    struct ClearPendingRelinks;

    impl Drop for ClearPendingRelinks {
        fn drop(&mut self) {
            let mut pending = write_lock(&PENDING_RELINKS);
            pending.clear();
            PENDING_COUNT.store(0, Ordering::Release);
        }
    }

    fn series_at(key: &str) -> TimeSeries {
        let mut series = TimeSeries::new();
        series.key = key.as_bytes().into();
        series
    }

    fn pending(db: i32, partner: &str, old: &str, new: &str) -> PendingRelink {
        PendingRelink {
            db,
            partner: partner.as_bytes().into(),
            old: old.as_bytes().into(),
            new: new.as_bytes().into(),
            save: 0,
        }
    }

    /// `MULTI; RENAME src nsrc; RENAME dst ndst; EXEC`, or the second rename after the first
    /// relink found `dst` held by the save: the relink of `dst` waits when `dst` is renamed.
    /// It is applied to the renamed series, and the second rename's relink names the source's
    /// new key, so the job relinks `nsrc` and not the `src` that no longer exists.
    #[test]
    fn renaming_both_ends_relinks_each_end_under_its_new_name() {
        // RENAME src nsrc: the destination's relink waits.
        let mut relinks = vec![pending(0, "dst", "src", "nsrc")];

        // RENAME dst ndst: the series it moves still names `src`.
        let mut dest = series_at("ndst");
        dest.src_series = Some(SeriesLink::from_key(b"src"));
        adopt_relinks(&mut relinks, (0, b"dst"), 0, &mut dest);
        assert!(dest.src_series.as_ref().unwrap().points_to(b"nsrc"));
        // A syncing replica may lack the first relink, so `ndst`'s links are still to be sent.
        assert_eq!(relinks, [pending(0, "ndst", "nsrc", "nsrc")]);

        // In the other order: RENAME dst ndst first, then RENAME src nsrc.
        let mut relinks = vec![pending(0, "src", "dst", "ndst")];
        let mut source = series_at("nsrc");
        source.rules = vec![rule_to("dst")];
        adopt_relinks(&mut relinks, (0, b"src"), 0, &mut source);
        let dests: Vec<&[u8]> = source.rules.iter().map(|r| r.dest.key()).collect();
        assert_eq!(dests, [b"ndst".as_slice()]);
        assert_eq!(relinks, [pending(0, "nsrc", "ndst", "ndst")]);
        // What is left to send changes no link.
        assert_eq!(
            follow_relinks(&relinks, 0, b"nsrc", b"ndst", End::Dest(&source.rules)).as_deref(),
            Some(b"ndst".as_slice())
        );
    }

    #[test]
    fn a_rename_updates_only_the_relinks_it_affects() {
        let mut relinks = vec![
            // Points `p` at `b`, which is renamed again: that rename records its own relink.
            pending(0, "p", "a", "b"),
            // The series `c` held before the rename overwrote it.
            pending(0, "c", "x", "y"),
            // Another db.
            pending(1, "b", "a", "b"),
            pending(1, "c", "x", "y"),
            // Unrelated.
            pending(0, "q", "x", "y"),
        ];
        adopt_relinks(&mut relinks, (0, b"b"), 0, &mut series_at("c"));
        assert_eq!(
            relinks,
            [
                pending(0, "p", "a", "b"),
                pending(1, "b", "a", "b"),
                pending(1, "c", "x", "y"),
                pending(0, "q", "x", "y"),
            ]
        );
    }

    #[test]
    fn a_move_takes_the_relinks_of_its_series_to_the_other_db() {
        let mut relinks = vec![
            pending(0, "s", "a", "b"),
            // Another series of the same name, gone from db 1 since.
            pending(1, "s", "x", "y"),
            pending(0, "q", "a", "b"),
            pending(1, "q", "a", "b"),
        ];
        let mut series = series_at("s");
        series.rules = vec![rule_to("a")];
        adopt_relinks(&mut relinks, (0, b"s"), 1, &mut series);
        assert!(series.rules[0].dest.points_to(b"b"));
        assert_eq!(
            relinks,
            [
                pending(1, "s", "b", "b"),
                pending(0, "q", "a", "b"),
                pending(1, "q", "a", "b"),
            ]
        );
    }

    #[test]
    fn a_series_is_saved_with_the_links_its_relinks_leave() {
        let in_save = |save, relink| PendingRelink { save, ..relink };
        let relinks = [
            in_save(1, pending(0, "s", "a", "b")),
            in_save(2, pending(0, "s", "b", "c")),
            in_save(2, pending(0, "s", "p", "q")),
            in_save(1, pending(1, "s", "a", "x")),
            in_save(1, pending(0, "other", "a", "x")),
        ];
        let mut series = series_at("s");
        // The first rename overwrites `b`.
        series.rules = vec![rule_to("a"), rule_to("b")];
        series.src_series = Some(SeriesLink::from_key(b"p"));
        let saved = |series: &TimeSeries, snapshot| {
            links_after_relinks(&relinks, 0, series, snapshot).map(|(rules, src)| {
                let dests: Vec<Vec<u8>> = rules.iter().map(|r| r.dest.key().to_vec()).collect();
                (dests, src.map(|src| src.key().to_vec()))
            })
        };
        let links = |dest: &str, src: &str| Some((vec![dest.into()], Some(src.into())));
        // Outside the save, every relink; in it, only those of an earlier one.
        assert_eq!(saved(&series, 0), links("c", "q"));
        assert_eq!(saved(&series, 2), links("b", "p"));
        assert_eq!(saved(&series_at("unlinked"), 0), None);
        // The series itself is left as it was.
        assert_eq!(series.rules.len(), 2);
    }

    #[test]
    fn swapping_databases_swaps_the_relinks_of_both() {
        let mut relinks = vec![
            pending(0, "s", "a", "b"),
            pending(1, "s", "a", "c"),
            pending(2, "s", "a", "d"),
        ];
        swap_relink_dbs(&mut relinks, 0, 1);
        assert_eq!(
            relinks,
            [
                pending(1, "s", "a", "b"),
                pending(0, "s", "a", "c"),
                pending(2, "s", "a", "d"),
            ]
        );
    }

    /// A rule graph from `source -> dest` edges, every key with a live back-link to its source.
    fn graph(edges: &[(String, String)]) -> HashMap<Vec<u8>, RuleNode> {
        let mut nodes: HashMap<Vec<u8>, RuleNode> = HashMap::new();
        for (source, dest) in edges {
            let (source, dest) = (source.as_bytes().to_vec(), dest.as_bytes().to_vec());
            nodes
                .entry(source.clone())
                .or_default()
                .dests
                .push(dest.clone());
            nodes.entry(dest).or_default().source = Some(source);
        }
        nodes
    }

    fn lookup(
        nodes: &HashMap<Vec<u8>, RuleNode>,
    ) -> impl Fn(&[u8]) -> ValkeyResult<Option<RuleNode>> + '_ {
        |key| Ok(nodes.get(key).cloned())
    }

    fn edges(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(s, d)| (s.to_string(), d.to_string()))
            .collect()
    }

    /// A batch is entangled when a rule of one member leads to another member, directly or
    /// through series outside the batch. Members are never opened: their rules come from the
    /// guards the batch already holds, and opening one would alias that guard.
    #[test]
    fn a_batch_is_entangled_when_its_rules_reach_another_member() {
        let nodes = graph(&edges(&[("a", "b"), ("b", "c"), ("x", "y")]));
        let opened = std::cell::RefCell::new(Vec::new());
        let node = |key: &[u8]| {
            opened.borrow_mut().push(key.to_vec());
            lookup(&nodes)(key)
        };
        let members =
            |set: &'static [&'static str]| move |k: &[u8]| set.iter().any(|m| m.as_bytes() == k);

        // a's rule writes b, a member.
        assert!(rules_reach_a_member(
            [&b"b"[..]],
            members(&["a", "b"]),
            node
        ));
        // Checked before the later cases, which open b legitimately.
        assert!(
            opened.borrow().iter().all(|k| k != b"b"),
            "a member was opened: {:?}",
            opened.borrow()
        );
        // a reaches c through b, which is not in the batch.
        assert!(rules_reach_a_member(
            [&b"b"[..]],
            members(&["a", "c"]),
            node
        ));
        // Unrelated members, or a chain that stays outside the batch.
        assert!(!rules_reach_a_member(
            [&b"b"[..]],
            members(&["a", "x"]),
            node
        ));
        assert!(!rules_reach_a_member(
            [&b"y"[..]],
            members(&["x", "a"]),
            node
        ));
        assert!(!rules_reach_a_member(
            std::iter::empty::<&[u8]>(),
            members(&["a"]),
            node
        ));
        assert!(
            opened.borrow().iter().all(|k| k != b"a" && k != b"x"),
            "a member was opened: {:?}",
            opened.borrow()
        );
        // A lookup failure counts as entangled: the safe answer is the sequential path.
        let failing = |_: &[u8]| Err(ValkeyError::Str("boom"));
        assert!(rules_reach_a_member([&b"b"[..]], members(&["a"]), failing));
    }

    /// A rule still naming a destination renamed during a forkless save, its relink pending,
    /// writes that destination under its new name. The batch check has to reach a member by that
    /// name, at any depth, still without opening it, and only for the series whose relink waits.
    #[test]
    fn a_batch_is_entangled_through_a_pending_rename() {
        // `src -> dst`, `src -> mid -> x`. `dst` was renamed `dst2` and `x` renamed `y`, and the
        // relinks of `src` and `mid` wait. `other` links to a new `dst`, which is no rename.
        let mut src = series_at("src");
        src.rules = vec![rule_to("dst"), rule_to("mid")];
        let mut dst2 = series_at("dst2");
        dst2.src_series = Some(SeriesLink::from_key(b"src"));
        let mut mid = series_at("mid");
        mid.src_series = Some(SeriesLink::from_key(b"src"));
        mid.rules = vec![rule_to("x")];
        let mut y = series_at("y");
        y.src_series = Some(SeriesLink::from_key(b"mid"));
        let mut other = series_at("other");
        other.rules = vec![rule_to("dst")];

        let relinks = [
            pending(0, "src", "dst", "dst2"),
            pending(0, "mid", "x", "y"),
        ];
        // Whether `start`'s rules reach one of `members`, with or without the pending relinks;
        // a member must never be opened. Built as `batch_feeds_itself` and `rule_node` do.
        let reaches = |start: &TimeSeries, members: &[&str], follow_renames: bool| {
            let log = if follow_renames { &relinks[..] } else { &[] };
            let node_of = |series: &TimeSeries| {
                node_of(series, |link, end| {
                    follow_relinks(log, 0, &series.key, link, end)
                })
            };
            let nodes: HashMap<Vec<u8>, RuleNode> = [&src, &dst2, &mid, &y, &other]
                .into_iter()
                .map(|series| (series.key.to_vec(), node_of(series)))
                .collect();
            let opened = std::cell::RefCell::new(Vec::new());
            let node = |key: &[u8]| {
                opened.borrow_mut().push(key.to_vec());
                lookup(&nodes)(key)
            };
            let is_member = |k: &[u8]| members.iter().any(|m| m.as_bytes() == k);
            let dests = node_of(start).dests;
            let found = rules_reach_a_member(dests.iter().map(Vec::as_slice), is_member, node);
            let opened = opened.into_inner();
            assert!(
                !opened.iter().any(|k| is_member(k)),
                "a member of {members:?} was opened: {opened:?}"
            );
            found
        };

        // By the old names alone, neither member is reached: the parallel path, whose cascade
        // from `src` then opens a member a second time.
        assert!(!reaches(&src, &["src", "dst2"], false));
        assert!(reaches(&src, &["src", "dst2"], true));
        assert!(reaches(&src, &["src", "y"], true));
        // Nothing else is drawn in.
        assert!(!reaches(&src, &["src", "other"], true));
        // `other`'s link to `dst` is not the one waiting: it doesn't lead to `dst2`.
        assert!(!reaches(&other, &["other", "dst2"], true));
    }

    /// While a relink after a rename is pending, the rule checks see each link under the name the
    /// cascade follows. By the old names alone, a rule closing a cycle through a renamed
    /// destination was accepted, and a renamed source fed no chain.
    #[test]
    fn the_rule_checks_follow_a_pending_rename() {
        let relinks = [
            pending(0, "top", "src", "nsrc"),
            pending(0, "ndst", "src", "nsrc"),
            pending(0, "nsrc", "dst", "ndst"),
        ];
        let nodes_with = |follow_renames: bool| {
            let log = if follow_renames { &relinks[..] } else { &[] };
            // `top -> src -> dst`; `src` was renamed `nsrc` and `dst` renamed `ndst`, and the
            // relinks naming them still wait: every link still names the old keys.
            let mut top = series_at("top");
            top.rules = vec![rule_to("src")];
            let mut nsrc = series_at("nsrc");
            nsrc.src_series = Some(SeriesLink::from_key(b"top"));
            nsrc.rules = vec![rule_to("dst")];
            let mut ndst = series_at("ndst");
            ndst.src_series = Some(SeriesLink::from_key(b"src"));
            [top, nsrc, ndst]
                .iter()
                .map(|series| {
                    let node = node_of(series, |link, end| {
                        follow_relinks(log, 0, &series.key, link, end)
                    });
                    (series.key.to_vec(), node)
                })
                .collect::<HashMap<_, _>>()
        };

        let old = nodes_with(false);
        assert!(
            !walk_downstream(b"nsrc", b"ndst", lookup(&old))
                .unwrap()
                .reaches_target
        );
        assert_eq!(chain_above(b"ndst", lookup(&old)).unwrap().rules, 0);

        let nodes = nodes_with(true);
        // `TS.CREATERULE ndst top` would close top -> nsrc -> ndst -> top.
        assert!(
            walk_downstream(b"top", b"ndst", lookup(&nodes))
                .unwrap()
                .reaches_target
        );
        assert_eq!(
            chain_above(b"ndst", lookup(&nodes)).unwrap(),
            Upstream {
                rules: 2,
                top: b"top".to_vec()
            }
        );
        assert_eq!(
            walk_downstream(b"top", b"x", lookup(&nodes)).unwrap().rules,
            2
        );
        assert_eq!(
            live_rules_besides(b"nsrc", b"x", lookup(&nodes)).unwrap(),
            1
        );
    }

    /// Far deeper than any thread's stack would allow one frame per rule (a test thread's is
    /// 2 MiB): the walks must not recurse.
    #[test]
    fn a_very_long_chain_walks_without_recursing() {
        const LINKS: usize = 200_000;
        let chain: Vec<(String, String)> = (0..LINKS)
            .map(|i| (format!("k{i}"), format!("k{}", i + 1)))
            .collect();
        let nodes = graph(&chain);
        let below = walk_downstream(b"k0", b"elsewhere", lookup(&nodes)).unwrap();
        assert_eq!(
            below,
            Downstream {
                reaches_target: false,
                longest: LINKS,
                rules: LINKS
            }
        );
        let tail = format!("k{LINKS}");
        assert_eq!(rules_above(tail.as_bytes(), lookup(&nodes)).unwrap(), LINKS);
        let reaches = walk_downstream(b"k0", tail.as_bytes(), lookup(&nodes)).unwrap();
        assert!(reaches.reaches_target);
    }

    #[test]
    fn a_rule_back_up_the_chain_reaches_its_source() {
        let nodes = graph(&edges(&[("a", "b"), ("b", "c")]));
        // c -> a would close a -> b -> c -> a.
        assert!(
            walk_downstream(b"a", b"c", lookup(&nodes))
                .unwrap()
                .reaches_target
        );
        assert!(
            !walk_downstream(b"c", b"a", lookup(&nodes))
                .unwrap()
                .reaches_target
        );
    }

    #[test]
    fn the_longest_branch_counts_below_a_fan_out() {
        let nodes = graph(&edges(&[("a", "b"), ("a", "c"), ("c", "d"), ("d", "e")]));
        let below = walk_downstream(b"a", b"x", lookup(&nodes)).unwrap();
        assert_eq!(below.longest, 3);
        assert_eq!(rules_above(b"e", lookup(&nodes)).unwrap(), 3);
        assert_eq!(rules_above(b"b", lookup(&nodes)).unwrap(), 1);
        assert_eq!(rules_above(b"a", lookup(&nodes)).unwrap(), 0);
    }

    #[test]
    fn a_stale_rule_is_not_an_edge_in_either_direction() {
        let mut nodes = graph(&edges(&[("a", "b"), ("b", "c")]));
        // b was re-created: it no longer names a as its source, though a still has a rule for it.
        nodes.get_mut(b"b".as_slice()).unwrap().source = Some(b"other".to_vec());
        let below = walk_downstream(b"a", b"c", lookup(&nodes)).unwrap();
        assert_eq!(
            below,
            Downstream {
                reaches_target: false,
                longest: 0,
                rules: 0
            }
        );
        // c's source b is live, but b's own source link is not.
        assert_eq!(rules_above(b"c", lookup(&nodes)).unwrap(), 1);
        // A back-link whose source dropped the rule is stale too.
        nodes.get_mut(b"a".as_slice()).unwrap().dests.clear();
        nodes.get_mut(b"b".as_slice()).unwrap().source = Some(b"a".to_vec());
        assert_eq!(rules_above(b"c", lookup(&nodes)).unwrap(), 1);
    }

    #[test]
    fn only_live_rules_for_other_destinations_count_toward_the_per_source_cap() {
        let mut nodes = graph(&edges(&[
            ("src", "a"),
            ("src", "b"),
            ("src", "c"),
            ("src", "d"),
            ("a", "a2"),
        ]));
        assert_eq!(
            live_rules_besides(b"src", b"new", lookup(&nodes)).unwrap(),
            4
        );
        // The rule being replaced is not counted.
        assert_eq!(live_rules_besides(b"src", b"a", lookup(&nodes)).unwrap(), 3);
        // Re-created with another source: stale.
        nodes.get_mut(b"b".as_slice()).unwrap().source = Some(b"other".to_vec());
        // Deleted: stale.
        nodes.remove(b"c".as_slice());
        // A duplicate rule for the same destination counts once.
        nodes
            .get_mut(b"src".as_slice())
            .unwrap()
            .dests
            .push(b"d".to_vec());
        assert_eq!(
            live_rules_besides(b"src", b"new", lookup(&nodes)).unwrap(),
            2
        );
        // Rules below a destination are its own, not the source's.
        assert_eq!(live_rules_besides(b"a", b"new", lookup(&nodes)).unwrap(), 1);
        assert_eq!(
            live_rules_besides(b"gone", b"new", lookup(&nodes)).unwrap(),
            0
        );
    }

    #[test]
    fn a_tree_counts_every_live_rule_below_its_top() {
        let mut nodes = graph(&edges(&[
            ("top", "a"),
            ("top", "b"),
            ("a", "a1"),
            ("a", "a2"),
            ("a2", "a2x"),
            ("b", "b1"),
            ("lone", "lone1"),
        ]));
        for key in ["a2x", "b1", "a", "top"] {
            let above = chain_above(key.as_bytes(), lookup(&nodes)).unwrap();
            assert_eq!(above.top, b"top", "{key}");
        }
        assert_eq!(chain_above(b"a2x", lookup(&nodes)).unwrap().rules, 3);
        assert_eq!(rules_below(b"top", lookup(&nodes)).unwrap(), 6);
        assert_eq!(rules_below(b"a", lookup(&nodes)).unwrap(), 3);
        assert_eq!(rules_below(b"a2x", lookup(&nodes)).unwrap(), 0);
        assert_eq!(rules_below(b"missing", lookup(&nodes)).unwrap(), 0);
        // Another tree is not counted, and a series nothing feeds tops its own.
        assert_eq!(chain_above(b"lone1", lookup(&nodes)).unwrap().top, b"lone");
        assert_eq!(
            chain_above(b"missing", lookup(&nodes)).unwrap().top,
            b"missing"
        );

        // A stale rule cuts the tree there: `a` was re-created with another source, so neither
        // its rule nor anything below it counts toward `top`, and `a` tops a tree of its own.
        nodes.get_mut(b"a".as_slice()).unwrap().source = Some(b"other".to_vec());
        assert_eq!(rules_below(b"top", lookup(&nodes)).unwrap(), 2);
        assert_eq!(chain_above(b"a2x", lookup(&nodes)).unwrap().top, b"a");
    }

    #[test]
    fn corrupt_links_that_loop_do_not_hang() {
        let mut nodes = graph(&edges(&[("a", "b"), ("b", "a")]));
        nodes.get_mut(b"a".as_slice()).unwrap().source = Some(b"b".to_vec());
        assert!(rules_above(b"a", lookup(&nodes)).unwrap() <= 2);
        let below = walk_downstream(b"a", b"x", lookup(&nodes)).unwrap();
        assert!(!below.reaches_target);
    }
}
