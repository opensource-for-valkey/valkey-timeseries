use super::{CompactionRule, rebuild_open_bucket_as_of};
use crate::aggregators::AggregationHandler;
use crate::common::Sample;
use crate::common::context::{
    as_module_internal_call, create_key_string, get_current_db, key_for_display, set_current_db,
};
use crate::common::forkless::{
    is_forkless_save_in_progress, is_in_use_reply, note_unguarded_replicated_write,
};
use crate::common::logging::log_warning;
use crate::common::sync::lock;
use crate::error_consts;
use crate::series::index::persistence::is_loading_active;
use crate::series::{
    SeriesLink, TimeSeries, is_key_in_use, try_get_timeseries, try_get_timeseries_mut,
};
use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use valkey_module::{
    CallOptionsBuilder, CallResult, Context, Status, ValkeyError, ValkeyResult, ValkeyString,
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
            .any(|rule| rule_feeds(ctx, &source.key, rule.dest.key(), &series.key))
    );
    feeds_series.then_some(source_key)
}

/// Whether `rule`, held by the series stored under `source_key`, may still have a destination:
/// false only when its key is known to be gone, to hold another kind of value, or to name another
/// source, the test the cascade applies before writing. Anything that cannot be told counts as
/// live: a destination in use, and a rule whose destination is the source itself, which the
/// caller has open. A destination renamed during a forkless save, whose relink is still pending,
/// is found under its new name, as the cascade finds it.
///
/// A rule outlives its destination until a write next tries to open it, which an append inside
/// the open bucket does not do. Anything that acts on a stored rule without opening its
/// destination must ask.
pub(super) fn rule_may_be_live(ctx: &Context, source_key: &[u8], rule: &CompactionRule) -> bool {
    if rule.dest.points_to(source_key) {
        return true;
    }
    let db = || get_current_db(ctx);
    let names_source = |dest_key: &ValkeyString| match try_get_timeseries(ctx, dest_key, None) {
        Ok(Some(dest)) => links_back(ctx, &dest, source_key),
        Ok(None) => false,
        Err(err) => is_key_in_use(&err),
    };
    names_source(&rule.dest.to_key_string(ctx))
        || pending_rename_target(db, source_key, rule.dest.key()).is_some_and(|new_key| {
            new_key.as_ref() == source_key || names_source(&create_key_string(ctx, &new_key))
        })
}

/// The key the rule writes, held by the series under `source_key`: its destination's name, or,
/// for a destination renamed during a forkless save whose relink is still pending, the new name
/// the cascade finds it under. `None` when neither names `source_key` as its source.
pub(crate) fn live_rule_dest(
    ctx: &Context,
    source_key: &[u8],
    rule: &CompactionRule,
) -> Option<ValkeyString> {
    let names_source = |dest_key: &ValkeyString| {
        matches!(
            try_get_timeseries(ctx, dest_key, None),
            Ok(Some(dest)) if links_back(ctx, &dest, source_key)
        )
    };
    let direct = rule.dest.to_key_string(ctx);
    if names_source(&direct) {
        return Some(direct);
    }
    let new_key = pending_rename_target(|| get_current_db(ctx), source_key, rule.dest.key())?;
    let renamed = create_key_string(ctx, &new_key);
    names_source(&renamed).then_some(renamed)
}

/// Whether `dest`'s source link names `source_key`: by name, or by the name the source had
/// before a rename whose relink is still pending. The test the cascade applies before writing.
pub(super) fn links_back(ctx: &Context, dest: &TimeSeries, source_key: &[u8]) -> bool {
    dest.src_series.as_ref().is_some_and(|src| {
        src.points_to(source_key)
            || is_pending_rename(|| get_current_db(ctx), &dest.key, src.key(), source_key)
    })
}

/// The key `series`' source link names: its new name if the source was renamed and the relink
/// of `series` is still pending (see `defer_relinks`).
fn source_key_of(ctx: &Context, series: &TimeSeries) -> Option<ValkeyString> {
    let src = series.src_series.as_ref()?;
    Some(
        match pending_rename_target(|| get_current_db(ctx), &series.key, src.key()) {
            Some(new_key) => create_key_string(ctx, &new_key),
            None => src.to_key_string(ctx),
        },
    )
}

/// Whether a rule of the series under `parent_key`, naming `rule_dest`, feeds the series under
/// `key`: by name, or by the name it had before a rename whose relink is still pending.
fn rule_feeds(ctx: &Context, parent_key: &[u8], rule_dest: &[u8], key: &[u8]) -> bool {
    rule_dest == key || is_pending_rename(|| get_current_db(ctx), parent_key, rule_dest, key)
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
        .find(|rule| rule_feeds(ctx, &parent.key, rule.dest.key(), &series.key))?;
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
    adopt_pending_relinks(db, series, old_key);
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
    if is_forkless_save_in_progress() {
        if defer_relinks(ctx, db, &partners, old_key, new_key) {
            return;
        }
        // A read-only replica: the server runs no post-notification jobs there.
        note_unguarded_replicated_write();
    }
    for partner in partners {
        match try_get_timeseries_mut(ctx, &partner.to_key_string(ctx), None) {
            Ok(Some(mut partner)) => {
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
/// Returns whether anything changed.
pub(crate) fn relink_partner(partner: &mut TimeSeries, old_key: &[u8], new_key: &[u8]) -> bool {
    let mut changed = false;
    if partner
        .rules
        .iter()
        .any(|rule| rule.dest.points_to(old_key))
    {
        partner.rules.retain(|rule| !rule.dest.points_to(new_key));
    }
    for rule in partner.rules.iter_mut() {
        if rule.dest.points_to(old_key) {
            rule.dest = SeriesLink::from_key(new_key);
            changed = true;
        }
    }
    if let Some(src) = partner.src_series.as_mut()
        && src.points_to(old_key)
    {
        *src = SeriesLink::from_key(new_key);
        changed = true;
    }
    changed
}

// ---------------------------------------------------------------------------
// Relinking during a forkless save
// ---------------------------------------------------------------------------
//
// RENAME declares only its own two keys, and the relink writes the partners. Written from the
// rename event, a partner a forkless disk save hasn't reached is marked modified and left out of
// the snapshot, and one the save holds can't be opened at all. So while a save runs, the event
// records each partner's relink in `PENDING_RELINKS` and queues a post-notification job, which
// relinks each through `TS._RELINK` (its declared key is the partner): the server saves the
// partner first or replies `-INUSE`, and on a full sync forwards the relink if the replica
// already has the partner. A partner that must wait stays recorded, retried from a timer until
// the save lets it through. Until then compaction resolves the old name through
// [`pending_rename_target`] and [`is_pending_rename`], so the stale link isn't mistaken for a
// broken one.
//
// A relink is recorded by the event, not by the job, because the job runs only once the whole
// execution unit has: a `MULTI` or a script can rename the partner, or the renamed series again,
// before it does. Each rename brings the recorded relinks up to date first
// ([`adopt_pending_relinks`]).

/// A relink a forkless save made wait: `partner`, in `db`, still names `old` instead of `new`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingRelink {
    db: i32,
    partner: Box<[u8]>,
    old: Box<[u8]>,
    new: Box<[u8]>,
}

static PENDING_RELINKS: Mutex<Vec<PendingRelink>> = Mutex::new(Vec::new());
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
/// The delay before the next retry, in milliseconds (see [`next_retry_delay`]).
static RETRY_DELAY_MS: AtomicU64 = AtomicU64::new(RELINK_RETRY.as_millis() as u64);

/// The key that the series under `partner` should find under `old`, its link to which waits to
/// be relinked after a rename: the renamed series' new name.
///
/// Asked by the series holding the link, not by name alone. A name freed by a rename can be
/// taken again, and renamed again, while the first relink still waits; another series' link to
/// the new holder of the name is no stale link.
///
/// `db` is asked only while a relink is pending, which needs a forkless save: outside one this
/// is a single load, and the caller's selected db is never looked up.
pub(crate) fn pending_rename_target(
    db: impl FnOnce() -> i32,
    partner: &[u8],
    old: &[u8],
) -> Option<Box<[u8]>> {
    if PENDING_COUNT.load(Ordering::Acquire) == 0 {
        return None;
    }
    let db = db();
    let pending = lock(&PENDING_RELINKS);
    pending
        .iter()
        .find(|p| p.db == db && p.partner.as_ref() == partner && p.old.as_ref() == old)
        .map(|p| p.new.clone())
}

/// Whether the link of the series under `partner` to `old` waits to be relinked to `new`.
/// `db` is asked only while a relink is pending (see [`pending_rename_target`]).
pub(crate) fn is_pending_rename(
    db: impl FnOnce() -> i32,
    partner: &[u8],
    old: &[u8],
    new: &[u8],
) -> bool {
    pending_rename_target(db, partner, old).is_some_and(|target| target.as_ref() == new)
}

/// Brings the pending relinks up to date with `RENAME old_key <series.key>` in `db`, before the
/// rename's own relinks are recorded.
fn adopt_pending_relinks(db: i32, series: &mut TimeSeries, old_key: &[u8]) {
    if PENDING_COUNT.load(Ordering::Acquire) == 0 {
        return;
    }
    let mut pending = lock(&PENDING_RELINKS);
    adopt_relinks(&mut pending, db, series, old_key);
    PENDING_COUNT.store(pending.len(), Ordering::Release);
}

/// [`adopt_pending_relinks`] over `pending`. For each relink in `db`:
///
/// - one for the series the new key held before is dropped: the rename overwrote it.
/// - one for the renamed series itself is applied to `series` now, and dropped. The rename
///   declared its key, so the save has captured it; left to the job, it would name the old key,
///   which no longer exists.
/// - one that is to point its partner at `old_key` points it at the new key instead.
fn adopt_relinks(
    pending: &mut Vec<PendingRelink>,
    db: i32,
    series: &mut TimeSeries,
    old_key: &[u8],
) {
    let new_key: Box<[u8]> = series.key.as_ref().into();
    pending.retain_mut(|relink| {
        if relink.db != db {
            return true;
        }
        if relink.partner == new_key {
            return false;
        }
        if relink.partner.as_ref() == old_key {
            relink_partner(series, &relink.old, &relink.new);
            return false;
        }
        if relink.new.as_ref() == old_key {
            relink.new = new_key.clone();
        }
        true
    });
}

/// Records the relink of each of `partners` and has a post-notification job run them. Returns
/// `false`, recording nothing, when the server refuses the job (a read-only replica), and the
/// caller relinks inline.
fn defer_relinks(
    ctx: &Context,
    db: i32,
    partners: &[&SeriesLink],
    old_key: &[u8],
    new_key: &[u8],
) -> bool {
    let recorded = {
        let mut pending = lock(&PENDING_RELINKS);
        let recorded = pending.len();
        pending.extend(partners.iter().map(|partner| PendingRelink {
            db,
            partner: partner.key().into(),
            old: old_key.into(),
            new: new_key.into(),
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
    let mut pending = lock(&PENDING_RELINKS);
    pending.truncate(recorded);
    PENDING_COUNT.store(pending.len(), Ordering::Release);
    false
}

/// Relinks one partner through [`RELINK_COMMAND`]. Returns `false` if the save still holds it.
fn relink_through_call(ctx: &Context, relink: &PendingRelink) -> bool {
    let options = CallOptionsBuilder::new()
        .replicate()
        .errors_as_replies()
        .build();
    let saved_db = get_current_db(ctx);
    set_current_db(ctx, relink.db);
    let args: [&[u8]; 3] = [&relink.partner, &relink.old, &relink.new];
    let reply: CallResult =
        as_module_internal_call(|| ctx.call_ext(RELINK_COMMAND, &options, &args));
    set_current_db(ctx, saved_db);
    match reply {
        Ok(_) => true,
        Err(err) if is_in_use_reply(err.as_bytes()) => false,
        Err(err) => {
            log_warning(format!(
                "TSDB: could not relink '{}' after a rename: {err}",
                String::from_utf8_lossy(&relink.partner)
            ));
            true
        }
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
/// to [`RELINK_RETRY_MAX`]; one that relinked something starts again from [`RELINK_RETRY`].
fn next_retry_delay(delay: Duration, progressed: bool) -> Duration {
    if progressed {
        RELINK_RETRY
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

/// Tries every pending relink, and arms the retry timer while any still waits.
fn run_pending_relinks(ctx: &Context) {
    let relinks = std::mem::take(&mut *lock(&PENDING_RELINKS));
    let tried = relinks.len();
    let waiting: Vec<PendingRelink> = relinks
        .into_iter()
        .filter(|relink| !relink_through_call(ctx, relink))
        .collect();
    let delay = Duration::from_millis(RETRY_DELAY_MS.load(Ordering::Relaxed));
    let delay = next_retry_delay(delay, waiting.len() < tried);
    let mut pending = lock(&PENDING_RELINKS);
    // Relinks recorded while this ran were appended behind the ones that still wait.
    let added = std::mem::replace(&mut *pending, waiting);
    pending.extend(added);
    PENDING_COUNT.store(pending.len(), Ordering::Release);
    let more = !pending.is_empty();
    drop(pending);
    // Nothing left waits: the next save's first retry comes at the shortest delay.
    let delay = if more { delay } else { RELINK_RETRY };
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
        node_of(&series, |old| {
            pending_rename_target(|| get_current_db(ctx), &series.key, old)
        })
    }))
}

/// `series` as the walks see it. `renamed` gives the new name of a key `series` links to that
/// was renamed during a forkless save, while the relink is pending ([`pending_rename_target`]).
fn node_of(series: &TimeSeries, renamed: impl Fn(&[u8]) -> Option<Box<[u8]>>) -> RuleNode {
    RuleNode {
        source: series
            .src_series
            .as_ref()
            .map(|link| renamed(link.key()).map_or_else(|| link.key().to_vec(), Vec::from)),
        dests: series
            .rules
            .iter()
            .flat_map(|rule| {
                let dest = rule.dest.key();
                std::iter::once(dest.to_vec()).chain(renamed(dest).map(Vec::from))
            })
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
/// is pending, a rule naming the renamed key writes it under its new name, the cascade's
/// fallback ([`pending_rename_target`]). Following the old name alone let a batch holding the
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
    let mut dests: Vec<&[u8]> = Vec::new();
    // New names of renamed destinations whose relinks are pending: only during a forkless save.
    let mut renamed: Vec<Box<[u8]>> = Vec::new();
    for series in batch {
        for rule in &series.rules {
            let dest = rule.dest.key();
            dests.push(dest);
            renamed.extend(pending_rename_target(
                || get_current_db(ctx),
                &series.key,
                dest,
            ));
        }
    }
    !dests.is_empty()
        && rules_reach_a_member(
            dests.into_iter().chain(renamed.iter().map(AsRef::as_ref)),
            is_member,
            |key| rule_node(ctx, key),
        )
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
    use std::collections::HashMap;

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
        assert!(relink_partner(&mut source, b"old", b"new"));
        let dests: Vec<&[u8]> = source.rules.iter().map(|r| r.dest.key()).collect();
        assert_eq!(dests, [b"new".as_slice(), b"other".as_slice()]);

        let mut dest = TimeSeries::new();
        dest.src_series = Some(SeriesLink::from_key(b"old"));
        assert!(relink_partner(&mut dest, b"old", b"new"));
        assert!(dest.src_series.as_ref().unwrap().points_to(b"new"));
        // Already relinked (a replica that relinked from its own rename event): nothing to do.
        assert!(!relink_partner(&mut dest, b"old", b"new"));
    }

    #[test]
    fn a_pending_relink_resolves_the_old_name_and_follows_later_renames() {
        let _clear = ClearPendingRelinks;
        let relink = |partner: &[u8], old: &[u8], new: &[u8]| PendingRelink {
            db: 3,
            partner: partner.into(),
            old: old.into(),
            new: new.into(),
        };
        let push = |relink: PendingRelink| {
            let mut pending = lock(&PENDING_RELINKS);
            pending.push(relink);
            PENDING_COUNT.store(pending.len(), Ordering::Release);
        };
        let target = |partner: &[u8], old: &[u8]| pending_rename_target(|| 3, partner, old);

        // `RENAME a b` while `p`'s link to `a` waits.
        push(relink(b"p", b"a", b"b"));
        assert_eq!(target(b"p", b"a").as_deref(), Some(b"b".as_slice()));
        assert_eq!(pending_rename_target(|| 4, b"p", b"a"), None);
        assert!(is_pending_rename(|| 3, b"p", b"a", b"b"));
        assert!(!is_pending_rename(|| 3, b"p", b"b", b"a"));
        // Only `p`'s link is stale: another series' link to `a` names whatever is there now.
        assert_eq!(target(b"q", b"a"), None);

        // `RENAME b c` before the relink ran: the partner must end up naming `c`.
        adopt_pending_relinks(3, &mut series_at("c"), b"b");
        assert_eq!(target(b"p", b"a").as_deref(), Some(b"c".as_slice()));
        assert!(is_pending_rename(|| 3, b"p", b"a", b"c"));
        assert!(!is_pending_rename(|| 3, b"p", b"a", b"b"));

        // A new series takes the name `a` and is renamed `d` while `q`'s link to it waits too.
        // Each partner finds its own series: by name alone, `q` found `c`, whose source isn't
        // `q`, and dropped its rule as stale.
        adopt_pending_relinks(3, &mut series_at("d"), b"a");
        push(relink(b"q", b"a", b"d"));
        assert_eq!(target(b"p", b"a").as_deref(), Some(b"c".as_slice()));
        assert_eq!(target(b"q", b"a").as_deref(), Some(b"d".as_slice()));
        assert!(!is_pending_rename(|| 3, b"q", b"a", b"c"));

        drop(_clear);
        assert_eq!(target(b"p", b"a"), None);
    }

    #[test]
    fn the_relink_retry_backs_off_until_a_relink_goes_through() {
        let mut delay = RELINK_RETRY;
        let mut delays = Vec::new();
        for _ in 0..7 {
            delay = next_retry_delay(delay, false);
            delays.push(delay.as_millis());
        }
        assert_eq!(delays, [10, 20, 40, 80, 160, 160, 160]);
        assert_eq!(next_retry_delay(delay, true), RELINK_RETRY);
    }

    /// Empties the process-wide pending relinks when dropped, so a test that fails midway leaves
    /// none behind for the tests running beside it.
    struct ClearPendingRelinks;

    impl Drop for ClearPendingRelinks {
        fn drop(&mut self) {
            let mut pending = lock(&PENDING_RELINKS);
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
        adopt_relinks(&mut relinks, 0, &mut dest, b"dst");
        assert!(dest.src_series.as_ref().unwrap().points_to(b"nsrc"));
        assert!(relinks.is_empty(), "{relinks:?}");

        // In the other order: RENAME dst ndst first, then RENAME src nsrc.
        let mut relinks = vec![pending(0, "src", "dst", "ndst")];
        let mut source = series_at("nsrc");
        source.rules = vec![rule_to("dst")];
        adopt_relinks(&mut relinks, 0, &mut source, b"src");
        let dests: Vec<&[u8]> = source.rules.iter().map(|r| r.dest.key()).collect();
        assert_eq!(dests, [b"ndst".as_slice()]);
        assert!(relinks.is_empty(), "{relinks:?}");
    }

    #[test]
    fn a_rename_updates_only_the_relinks_it_affects() {
        let mut relinks = vec![
            // Points `p` at `b`, which is renamed again: it must name `c`.
            pending(0, "p", "a", "b"),
            // The series `c` held before the rename overwrote it.
            pending(0, "c", "x", "y"),
            // Another db.
            pending(1, "b", "a", "b"),
            pending(1, "c", "x", "y"),
            // Unrelated.
            pending(0, "q", "x", "y"),
        ];
        adopt_relinks(&mut relinks, 0, &mut series_at("c"), b"b");
        assert_eq!(
            relinks,
            [
                pending(0, "p", "a", "c"),
                pending(1, "b", "a", "b"),
                pending(1, "c", "x", "y"),
                pending(0, "q", "x", "y"),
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

        let pending: [(&[u8], &[u8], &[u8]); 2] = [(b"src", b"dst", b"dst2"), (b"mid", b"x", b"y")];
        // Whether `start`'s rules reach one of `members`, with or without the pending relinks;
        // a member must never be opened. Built as `batch_feeds_itself` and `rule_node` do.
        let reaches = |start: &TimeSeries, members: &[&str], follow_renames: bool| {
            let renamed = |partner: &[u8], old: &[u8]| -> Option<Box<[u8]>> {
                pending
                    .iter()
                    .find(|(p, o, _)| follow_renames && *p == partner && *o == old)
                    .map(|(_, _, new)| (*new).into())
            };
            let nodes: HashMap<Vec<u8>, RuleNode> = [&src, &dst2, &mid, &y, &other]
                .into_iter()
                .map(|series| {
                    let node = node_of(series, |old| renamed(&series.key, old));
                    (series.key.to_vec(), node)
                })
                .collect();
            let opened = std::cell::RefCell::new(Vec::new());
            let node = |key: &[u8]| {
                opened.borrow_mut().push(key.to_vec());
                lookup(&nodes)(key)
            };
            let is_member = |k: &[u8]| members.iter().any(|m| m.as_bytes() == k);
            let dests = node_of(start, |old| renamed(&start.key, old)).dests;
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
        let renamed = |key: &[u8]| -> Option<Box<[u8]>> {
            match key {
                b"dst" => Some(b"ndst".as_slice().into()),
                b"src" => Some(b"nsrc".as_slice().into()),
                _ => None,
            }
        };
        let nodes_with = |follow_renames: bool| {
            let follow = |key: &[u8]| renamed(key).filter(|_| follow_renames);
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
                .map(|series| (series.key.to_vec(), node_of(series, follow)))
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
