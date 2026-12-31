//! RDB aux-field persistence for the postings index.
//!
//! Design: The whole index snapshot for all dbs is written as a single length-prefixed string via
//! the module type's `aux_save2` callback with `AUX_BEFORE_RDB`, so `aux_load` runs before any key loads
//! and consumes exactly one string from the RDB stream. Any parse failure after that read is soft:
//! the payload is discarded and the index is rebuilt by the existing per-key `loaded` notification
//! path (`index_series_by_key`).
//!
//! Fork safety: `aux_save` runs in the BGSAVE fork child, where a background task holding the
//! postings write lock at fork time would deadlock the child. All db locks are acquired with
//! `try_read`; if any is contended we write nothing at all (`aux_save2` omits the aux field
//! entirely) and the loader falls back to the rebuild path.

use super::ids::{RESUMABLE_IDS_END, observe_loaded_id};
use super::postings::serialization;
use super::postings::{KeyType, Postings};
use super::{TIMESERIES_INDEX, ensure_series_indexed_by_key, get_db_index};
use crate::common::context::{create_key_string, get_current_db, set_current_db};
use crate::common::encoding::{try_read_u8, try_read_uvarint, write_u8, write_uvarint};
use crate::common::hash::{BuildNoHashHasher, StableHasher};
use crate::common::logging::{log_debug, log_notice, log_warning};
use crate::common::metrics::index_reconciliation::RECONCILE;
use crate::common::metrics::rdb::{LOAD_FAILURE, LOAD_SUCCESS, save_counters};
use crate::common::metrics::task::TaskRun;
use crate::common::sync::read_lock;
use crate::common::threads::LockGil;
use crate::config::is_index_persist_enabled;
use crate::series::series_data_type::VK_TIME_SERIES_TYPE;
use crate::series::{SeriesRef, TimeSeries};
use std::os::raw::c_int;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use valkey_module::key::ValkeyKey;
use valkey_module::{Context, KeysCursor, MODULE_CONTEXT, RedisModuleIO, ValkeyString, raw};

/// Identifies the aux payload; guards against reading garbage from a foreign/corrupt field.
const INDEX_AUX_MAGIC: &[u8; 4] = b"TSIX";

/// Version of the *envelope* only — the magic, the section count, and the db number prefixing
/// each section. The index body inside each section carries its own
/// [`serialization::BODY_VERSION`], so a layout change there does not invalidate this framing and
/// a framing change here does not invalidate bodies. Independent of
/// `TIMESERIES_TYPE_ENCODING_VERSION`. Any mismatch discards the payload and falls back to the
/// per-key rebuild.
const INDEX_AUX_VERSION: u8 = 1;

/// Id of the series deserialized last inside a load window; `0` once
/// [`observe_loaded_key`] has taken it. The `loaded` event that follows names the key only.
static LAST_DESERIALIZED_ID: AtomicU64 = AtomicU64::new(0);

/// Databases whose index was preloaded from the aux payload during the current load.
/// Consumed by the post-load reconciliation pass (`LoadingSubevent::Ended`) or discarded
/// on load failure. A lock-free set: `should_skip_load_indexing` probes it once per loaded
/// key, so reads must not contend with each other or with the (rare) inserts from `aux_load`.
static PRELOADED_DBS: LazyLock<papaya::HashSet<i32, BuildNoHashHasher<i32>>> =
    LazyLock::new(papaya::HashSet::default);

/// True between a loading `*Started` subevent and the matching `Ended`/`Failed`. Gates the
/// loaded-series counter and the `loaded`-event short-circuit so neither engages for runtime
/// `RESTORE`/`TS._RESTORE` traffic.
static LOADING_ACTIVE: AtomicBool = AtomicBool::new(false);

/// Per-db summary of the series that came through `rdb_load` during the current load window.
/// Compared against the same summary computed over the preloaded index, both to gate the
/// reconciliation sweep and to detect drift after it (see [`reconcile_preloaded_indexes`]).
/// Lock-free: `note_series_loaded` is called once per series deserialized from the RDB stream.
static LOADED_SERIES_STATS: LazyLock<papaya::HashMap<i32, LoadStats, BuildNoHashHasher<i32>>> =
    LazyLock::new(papaya::HashMap::default);

/// What the loader observed for one db, in a form comparable against `id_to_key` without
/// touching the keyspace.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct LoadStats {
    /// Number of series deserialized for this db.
    count: u64,
    /// Order-independent sum of per-entry `(id, key_name)` hashes. Detects the drift that
    /// `count` alone cannot: an id whose key loaded under a *different name* leaves both
    /// counts equal but changes the digest.
    digest: u64,
    /// Set when any series' key name could not be read, which makes `digest` meaningless.
    /// Forces the sweep rather than trusting a partial digest.
    incomplete: bool,
}

impl LoadStats {
    fn observe(&self, entry_hash: Option<u64>) -> Self {
        Self {
            count: self.count + 1,
            // Wrapping add rather than XOR: ids are unique within a db, but if a stream ever
            // did repeat one, XOR would silently cancel the pair out of the digest.
            digest: self.digest.wrapping_add(entry_hash.unwrap_or(0)),
            incomplete: self.incomplete || entry_hash.is_none(),
        }
    }
}

/// Per-entry digest contribution. Both sides of the comparison must agree; the digest never
/// leaves the process (it is not persisted), so only intra-run consistency is required.
///
/// Not collision-resistant against a chosen-input adversary, and deliberately so: the threat
/// model here is corruption and bugs, not forgery. Engineering a collision would require
/// controlling key names *and* corrupting the RDB, and would buy only a skipped sweep — an
/// index entry that stays stale until the query path's self-heal reaches it.
fn entry_hash(id: SeriesRef, key_name: &[u8]) -> u64 {
    use std::hash::Hasher;
    let mut hasher = StableHasher::new();
    hasher.write_u64(id);
    hasher.write(key_name);
    hasher.finish()
}

const RECONCILE_BATCH_SIZE: usize = 256;

type PayloadResult<T> = Result<T, String>;

// ---------------------------------------------------------------------------
// Serialization
// ---------------------------------------------------------------------------
//
// The index body format lives in `postings::serialization`. This module owns only the container
// around it: magic, envelope version, section count, and the db number that prefixes each
// section. The body versions itself, so neither side's format is pinned to the other's.

/// Appends one per-db section to `buf`: the db number, then the encoded index body.
fn serialize_postings_section(
    buf: &mut Vec<u8>,
    db: i32,
    postings: &Postings,
) -> PayloadResult<()> {
    write_uvarint(buf, db as u64);
    serialization::serialize(buf, postings)
}

/// Reads one per-db section, mirroring [`serialize_postings_section`]. `key_budget` is the
/// payload-wide one (see [`serialization::KeyBudget`]); `prev_db` is the previous section's db.
///
/// `build_aux_payload` writes dbs sorted and once each, so a db that does not follow `prev_db` is
/// rejected before its body is decoded: a repeated one would otherwise be allocated in full only
/// for a later section to replace it on install.
fn deserialize_postings_section(
    buf: &mut &[u8],
    prev_db: Option<i32>,
    key_budget: &mut serialization::KeyBudget,
) -> PayloadResult<(i32, Postings)> {
    let db = try_read_uvarint(buf).map_err(|e| e.to_string())?;
    let db = i32::try_from(db).map_err(|_| format!("invalid db number {db}"))?;
    if let Some(prev) = prev_db
        && db <= prev
    {
        return Err(format!(
            "db sections out of order: db {db} follows db {prev}"
        ));
    }
    let postings = serialization::deserialize(buf, key_budget)?;
    Ok((db, postings))
}

/// Serializes every non-empty db index into a single payload buffer, or `None` if there is no
/// series to persist. Fails if any db's postings lock is contended (possible fork-time writer:
/// skip persisting entirely rather than risk deadlock or write a torn snapshot).
///
/// Every lock is taken, and the empty dbs dropped, before anything is written, so the section
/// count is known up front and each section is serialized straight into the one buffer. In the
/// BGSAVE child all of it is fresh allocation; staging the sections and copying them behind the
/// header held the payload two to three times over.
fn build_aux_payload() -> PayloadResult<Option<Vec<u8>>> {
    let map = TIMESERIES_INDEX.pin();
    let mut dbs: Vec<i32> = map.keys().copied().collect();
    dbs.sort_unstable();

    let mut locked = Vec::with_capacity(dbs.len());
    for db in dbs {
        let Some(index) = map.get(&db) else {
            continue;
        };
        let Ok(postings) = index.inner.try_read() else {
            return Err(format!(
                "postings lock for db {db} contended at aux save time"
            ));
        };
        // Nothing worth persisting: with no live series, the payload would only carry
        // stale leftovers that are dropped at save time anyway.
        if postings.id_to_key.is_empty() {
            continue;
        }
        locked.push((db, postings));
    }

    if locked.is_empty() {
        return Ok(None);
    }

    let mut buf = Vec::new();
    buf.extend_from_slice(INDEX_AUX_MAGIC);
    write_u8(&mut buf, INDEX_AUX_VERSION);
    write_uvarint(&mut buf, locked.len() as u64);
    for (db, postings) in &locked {
        serialize_postings_section(&mut buf, *db, postings)?;
    }
    Ok(Some(buf))
}

fn parse_aux_payload(mut buf: &[u8]) -> PayloadResult<Vec<(i32, Postings)>> {
    // Taken from the whole payload before any of it is read, and shared by every section: each
    // is decoded before any is installed, so per-section budgets would compound.
    let mut key_budget = serialization::KeyBudget::for_payload(buf.len());
    let buf = &mut buf;

    let magic = try_read_byte_slice_exact(buf, INDEX_AUX_MAGIC.len())?;
    if magic != INDEX_AUX_MAGIC {
        return Err("bad magic".to_string());
    }
    let version = try_read_u8(buf).map_err(|e| e.to_string())?;
    if version != INDEX_AUX_VERSION {
        return Err(format!(
            "unsupported index payload version {version} (expected {INDEX_AUX_VERSION})"
        ));
    }

    let section_count = serialization::read_count(buf, "section count")?;
    let mut sections: Vec<(i32, Postings)> = Vec::with_capacity(section_count.min(16));
    for _ in 0..section_count {
        let prev_db = sections.last().map(|(db, _)| *db);
        sections.push(deserialize_postings_section(buf, prev_db, &mut key_budget)?);
    }
    if !buf.is_empty() {
        return Err(format!("{} trailing bytes after payload", buf.len()));
    }
    Ok(sections)
}

fn try_read_byte_slice_exact<'a>(buf: &mut &'a [u8], len: usize) -> PayloadResult<&'a [u8]> {
    if buf.len() < len {
        return Err(format!(
            "not enough bytes: {} available, {len} requested",
            buf.len()
        ));
    }
    let (head, tail) = buf.split_at(len);
    *buf = tail;
    Ok(head)
}

// ---------------------------------------------------------------------------
// RDB aux save / load
// ---------------------------------------------------------------------------

/// `aux_save2` body. Runs in the BGSAVE fork child; must not block on locks.
/// Writing nothing at all makes `aux_save2` omit the aux field from the RDB.
///
/// Counts into the shared save counters, which the server process can read after the child
/// exits. Neither counts a save with nothing to write (persistence off, or no series).
pub(crate) fn save_index_to_rdb(rdb: *mut RedisModuleIO) {
    if !is_index_persist_enabled() {
        return;
    }
    let payload = match build_aux_payload() {
        Ok(Some(payload)) => payload,
        Ok(None) => return,
        Err(e) => {
            log_warning(format!("Skipping index persistence: {e}"));
            save_counters().failure.fetch_add(1, Ordering::Relaxed);
            return;
        }
    };
    log_debug(format!(
        "Persisting postings index aux payload ({} bytes)",
        payload.len()
    ));
    raw::save_slice(rdb, &payload);
    // The server fails the whole save on a write error; this only says the payload was part
    // of it.
    let outcome = if raw::is_io_error(rdb) {
        &save_counters().failure
    } else {
        &save_counters().success
    };
    outcome.fetch_add(1, Ordering::Relaxed);
}

/// `aux_load` body. Must consume exactly the string written by `save_index_to_rdb`; only a
/// failure to read it at all is a hard error (the RDB stream would be desynced). Every error
/// after that point discards the payload and falls back to the per-key rebuild.
pub(crate) fn load_index_from_rdb(rdb: *mut RedisModuleIO) -> c_int {
    let Ok(buffer) = raw::load_string_buffer(rdb) else {
        log_warning("Failed to read postings index aux payload from RDB");
        LOAD_FAILURE.fetch_add(1, Ordering::Relaxed);
        return raw::Status::Err as c_int;
    };

    if !is_index_persist_enabled() {
        log_notice(
            "ts-index-persist is disabled; discarding persisted postings index and rebuilding",
        );
        return raw::Status::Ok as c_int;
    }

    match parse_aux_payload(buffer.as_ref()) {
        Ok(sections) => {
            let preloaded = PRELOADED_DBS.pin();
            for (db, postings) in sections {
                let series_count = postings.id_to_key.len();
                // An id can be in the index and no longer in the keyspace, so the series alone
                // do not say which ids are taken (see `observe_loaded_key`).
                if let Some(highest) = highest_resumable_id(&postings) {
                    observe_loaded_id(highest);
                }
                let index = get_db_index(db);
                *index.write_inner() = postings;
                preloaded.insert(db);
                log_notice(format!(
                    "Preloaded postings index for db {db} ({series_count} series)"
                ));
            }
            LOAD_SUCCESS.fetch_add(1, Ordering::Relaxed);
        }
        Err(e) => {
            log_warning(format!(
                "Discarding persisted postings index ({e}); falling back to per-key rebuild"
            ));
            LOAD_FAILURE.fetch_add(1, Ordering::Relaxed);
        }
    }
    raw::Status::Ok as c_int
}

// ---------------------------------------------------------------------------
// Load lifecycle & fast path
// ---------------------------------------------------------------------------

/// Loading `RdbStarted`/`AofStarted`/`ReplStarted`: open the load window and reset per-load state.
pub(crate) fn on_loading_started() {
    LOADING_ACTIVE.store(true, Ordering::SeqCst);
    LOADED_SERIES_STATS.pin().clear();
    LAST_DESERIALIZED_ID.store(0, Ordering::Relaxed);
    // Defensive: any leftover preload state from an earlier load cycle is stale by now.
    PRELOADED_DBS.pin().clear();
}

/// Loading `Ended`: close the load window and kick off reconciliation of preloaded dbs.
///
/// `keys_expired` is the server's count of keys the load discarded as already expired
/// (`rdb_last_load_keys_expired`); any at all forces the sweep (see
/// [`reconcile_preloaded_indexes`]).
pub(crate) fn on_loading_ended(keys_expired: u64) {
    LOADING_ACTIVE.store(false, Ordering::SeqCst);
    reconcile_preloaded_indexes(keys_expired > 0);
}

/// Loading `Failed`: close the load window and drop preloaded state (see
/// [`discard_preloaded_indexes`]).
pub(crate) fn on_loading_failed() {
    LOADING_ACTIVE.store(false, Ordering::SeqCst);
    LOADED_SERIES_STATS.pin().clear();
    discard_preloaded_indexes();
}

#[inline]
pub(crate) fn is_loading_active() -> bool {
    LOADING_ACTIVE.load(Ordering::Relaxed)
}

/// True when the `loaded` keyspace notification for a key in `db` can be skipped outright:
/// we are inside a load window and this db's index came from the aux payload. `rdb_load` has
/// already assigned `_db` and counted the series; post-load verification covers any drift.
/// This is the fast path that avoids the per-key `RedisModuleString` allocation and keyspace
/// lookup entirely (for every key type — `loaded` fires for non-timeseries keys too).
pub(crate) fn should_skip_load_indexing(db: i32) -> bool {
    is_loading_active() && PRELOADED_DBS.pin().contains(&db)
}

/// Verifies the module APIs this file depends on are present, at load time rather than at
/// first use. `GetDbIdFromIO` is available on every server version the module supports (see
/// `TIMESERIES_MIN_SUPPORTED_VERSION`), and the load-reconciliation logic treats its output as
/// authoritative: `LOADED_SERIES_STATS` gates whether the post-load sweep runs at all, so a
/// silently absent symbol would mean permanently under-counted loads and a keyspace scan after
/// every RDB load. Refusing to load beats degrading quietly.
pub(crate) fn check_required_module_apis() -> Result<(), &'static str> {
    if unsafe { raw::RedisModule_GetDbIdFromIO }.is_none() {
        return Err("RedisModule_GetDbIdFromIO");
    }
    if unsafe { raw::RedisModule_GetKeyNameFromIO }.is_none() {
        return Err("RedisModule_GetKeyNameFromIO");
    }
    // The type's `unlink2` callback reads the db and key from its key context.
    if unsafe { raw::RedisModule_GetDbIdFromOptCtx }.is_none() {
        return Err("RedisModule_GetDbIdFromOptCtx");
    }
    if unsafe { raw::RedisModule_GetKeyNameFromOptCtx }.is_none() {
        return Err("RedisModule_GetKeyNameFromOptCtx");
    }
    Ok(())
}

/// The key name the engine is loading the current value under, if the IO context has one.
///
/// Borrowed for the duration of the load callback only: the engine owns the string.
fn io_key_name<'a>(rdb: *mut RedisModuleIO) -> Option<&'a [u8]> {
    // Presence is a load-time invariant (`check_required_module_apis`).
    let get_key_name = unsafe { raw::RedisModule_GetKeyNameFromIO }
        .expect("RedisModule_GetKeyNameFromIO unavailable");
    let key = unsafe { get_key_name(rdb) };
    if key.is_null() {
        return None;
    }
    let mut len: usize = 0;
    let ptr = raw::string_ptr_len(key, &mut len);
    if ptr.is_null() {
        return None;
    }
    Some(unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) })
}

/// Called from `rdb_load_series` for every series deserialized from an RDB stream: assigns
/// `series.key` and `series._db` from the IO context (previously done by the `loaded`
/// notification handler, which required opening the key), and counts the series toward the
/// current load window's per-db total. Payloads with no key or db context (`TS._RESTORE`
/// strings) are skipped; their callers assign them themselves.
pub(crate) fn observe_series_rdb_load(rdb: *mut RedisModuleIO, series: &mut TimeSeries) {
    let key = io_key_name(rdb);
    // Presence is a load-time invariant (`check_required_module_apis`).
    let get_db_id =
        unsafe { raw::RedisModule_GetDbIdFromIO }.expect("RedisModule_GetDbIdFromIO unavailable");
    if let Some(key) = key {
        let db = unsafe { get_db_id(rdb) };
        series.key = preloaded_key(db, series.id, key).unwrap_or_else(|| key.into());
    }
    // A negative db means the payload came from `RM_LoadDataTypeFromStringEncver`, which gives
    // the IO context no key or db: a `TS._RESTORE` string, whose caller assigns `_db` itself.
    // A plain `RESTORE` is not one of these: the server loads it through `rdbLoadObject` with the
    // client's db and the key, as it loads an RDB file. So the db cannot tell a client payload
    // from the server's own data; `serialization::LoadTrust` uses the load window for that.
    let db = unsafe { get_db_id(rdb) };
    if db < 0 {
        return;
    }
    series._db = Some(db);
    if LOADING_ACTIVE.load(Ordering::Relaxed) {
        // A missing name degrades that db's digest to `incomplete` and forces the sweep rather
        // than producing a wrong match.
        note_series_loaded(db, key.map(|key| entry_hash(series.id, key)));
        LAST_DESERIALIZED_ID.store(series.id, Ordering::Relaxed);
    }
}

/// Tells the id generator which id the key that was just loaded carries. For the `loaded` event
/// of a key the preloaded index should cover: if it does not, the key is indexed only by the
/// repair scan, and until then no new series may be given its id.
///
/// Not done as the series is deserialized, because a `RESTORE` in an AOF's command tail comes
/// through there too. That one raises no `loaded` event, and its id is another node's perhaps.
pub(super) fn observe_loaded_key() {
    observe_loaded_id(LAST_DESERIALIZED_ID.swap(0, Ordering::Relaxed));
}

/// The highest id of `postings` that new ids may follow.
fn highest_resumable_id(postings: &Postings) -> Option<SeriesRef> {
    let mut ids = postings.id_to_key.range(..RESUMABLE_IDS_END);
    ids.next_back().map(|(&id, _)| id)
}

/// The allocation the preloaded index already holds for this series' key name, if it has one.
///
/// The aux payload loads before the keys, so by the time a series is deserialized its directory
/// entry exists and owns a copy of the name. Taking that handle leaves one allocation where
/// copying the name again would leave two. Only an entry for the same db and id holding the
/// same bytes qualifies: anything else is a collision or drift, which the post-load
/// reconciliation resolves with the series keeping its own name.
fn preloaded_key(db: i32, id: SeriesRef, key: &[u8]) -> Option<KeyType> {
    if db < 0 || !should_skip_load_indexing(db) {
        return None;
    }
    let index = get_db_index(db);
    let postings = read_lock(&index.inner);
    postings
        .get_key_by_id(id)
        .filter(|owner| owner.as_ref() == key)
        .cloned()
}

fn note_series_loaded(db: i32, entry_hash: Option<u64>) {
    let stats = LOADED_SERIES_STATS.pin();
    stats.update_or_insert(
        db,
        |current| current.observe(entry_hash),
        LoadStats::default().observe(entry_hash),
    );
}

/// Drains `LOADED_SERIES_STATS`: snapshot the per-db stats, then clear. Not atomic with
/// respect to a concurrent `note_series_loaded`, but there is none — this is only called from
/// the loading-event handler, after the load window (and thus all `rdb_load` traffic) has ended.
fn take_loaded_stats() -> Vec<(i32, LoadStats)> {
    let guard = LOADED_SERIES_STATS.pin();
    let stats: Vec<(i32, LoadStats)> = guard.iter().map(|(db, st)| (*db, *st)).collect();
    guard.clear();
    stats
}

/// Drains `PRELOADED_DBS`: snapshot the members, then clear. Not atomic with respect to a
/// concurrent `aux_load` insert, but that race cannot happen in practice — this is only called
/// from the loading-event handler, after `aux_load` for the current load window has finished.
fn take_preloaded_dbs() -> Vec<i32> {
    let guard = PRELOADED_DBS.pin();
    let dbs: Vec<i32> = guard.iter().copied().collect();
    guard.clear();
    dbs
}

// ---------------------------------------------------------------------------
// Post-load reconciliation
// ---------------------------------------------------------------------------

/// Runs after a successful load (`LoadingSubevent::Ended`). A preloaded index can contain
/// "dangling" ids whose key never made it into the keyspace (e.g. its TTL had already elapsed
/// when the RDB was loaded); nothing in the query path stale-marks those, because
/// a dangling id's `id_to_key` entry is intact — that entry is exactly what was serialized —
/// so `get_key_by_id` still answers `Some`. The index-only commands (`TS.CARD` and
/// `TS.QUERYINDEX` without a date filter, the label commands) never open a key and so never
/// self-heal: they would over-count and emit phantom key names indefinitely. Hence the sweep.
///
/// The sweep is gated on a digest comparison rather than run unconditionally. A cardinality
/// check alone would not be sound: it cannot see *identity* drift, where the payload and the
/// keyspace disagree about a key's *name* (RDB body corruption, a fork landing mid-write),
/// leaving an id dangling with both counts equal — the case
/// `test_dangling_id_triggers_reconciliation_and_repair_scan` constructs. So the loader also
/// accumulates a per-db digest over each series' `(id, key_name)` as it deserializes them
/// ([`LoadStats`]), and the same digest is recomputed here over `id_to_key`. Agreement means
/// the index describes exactly the set of series that loaded, under exactly the names they
/// loaded under, so there is nothing for the sweep to find.
///
/// The digest costs one hash per series on each side and touches no keys, versus one keyspace
/// probe per series (each under the GIL) for the sweep it replaces on a clean load.
///
/// Runtime traffic between load end and the digest can skew either side (a `DEL` unindexes a
/// key, a `TS.CREATE` adds an id the loader never saw). That costs a spurious sweep, which is
/// safe and bounded — never a spurious skip, since any such change alters the digest.
///
/// The one drift the digest cannot see is a key the server discards *after* deserializing it:
/// a primary loading an RDB calls `rdb_load` (which counts the series into [`LoadStats`]) and
/// only then drops the key if its TTL has passed. Such a series is in the loaded digest and in
/// the preloaded index but not in the keyspace, so the two digests agree on a dangling id.
/// `force_sweep` — set whenever the server reports expired keys for the load — skips the
/// digest shortcut. The server's count covers every key type, so this can sweep when no
/// series expired; that is the safe direction. A forced sweep whose digest matched still skips
/// the repair scan: a matching digest means every loaded series is indexed under its id, so
/// once the sweep has stale-marked the expired ones there is nothing left for the scan to find.
fn reconcile_preloaded_indexes(force_sweep: bool) {
    let dbs: Vec<i32> = take_preloaded_dbs();
    if dbs.is_empty() {
        return;
    }
    let stats = take_loaded_stats();

    // Off the main thread: the sweep opens every indexed key once. On its own thread
    // rather than the pool because it takes the module lock (see `spawn_background`), and
    // checks `is_shutting_down()` between batches — an aborted sweep is safe, since ids it
    // never reached are either valid or will be stale-marked by the query path's self-heal.
    crate::common::threads::spawn_task(&RECONCILE, move |run| {
        for db in dbs {
            if run.check_shutdown() {
                return;
            }
            // Absent from the map means zero series arrived for this db, not "unknown":
            // `observe_series_rdb_load` is called for every series in the stream, and neither
            // its db nor its key-name lookup can be missing (both checked at load time by
            // `check_required_module_apis`).
            let loaded = stats
                .iter()
                .find(|(d, _)| *d == db)
                .map(|(_, st)| *st)
                .unwrap_or_default();

            let indexed = read_indexed_stats(db);
            let digest_matched = !loaded.incomplete && indexed == loaded;
            if digest_matched && !force_sweep {
                // Notice rather than debug: this is the once-per-db outcome that says the
                // sweep was skipped, and it is the only externally visible evidence that the
                // digest fast path is working.
                log_notice(format!(
                    "Postings index for db {db}: {} indexed series match the loaded set by digest; skipping reconciliation sweep",
                    indexed.count
                ));
                continue;
            }

            if digest_matched {
                log_notice(format!(
                    "Postings index for db {db}: {} indexed series match the loaded set by digest, but keys expired during load; reconciling without a repair scan",
                    indexed.count
                ));
            } else {
                log_notice(format!(
                    "Postings index for db {db}: index ({} series) does not match the loaded set ({} series{}); reconciling",
                    indexed.count,
                    loaded.count,
                    if loaded.incomplete {
                        ", digest unavailable"
                    } else {
                        ""
                    }
                ));
            }
            reconcile_db(db, run);
            if run.check_shutdown() {
                return;
            }
            if !digest_matched {
                verify_and_repair_db(db, loaded.count, run);
            }
        }
    });
}

/// The index side of the [`LoadStats`] comparison, computed over `id_to_key`. Hashing only —
/// holds the read lock without touching the keyspace or the GIL. Never `incomplete`: every
/// entry here has both an id and a name by construction.
fn read_indexed_stats(db: i32) -> LoadStats {
    let index = get_db_index(db);
    let postings = read_lock(&index.inner);
    let mut stats = LoadStats::default();
    for (id, key) in postings.id_to_key.iter() {
        stats = stats.observe(Some(entry_hash(*id, key.as_ref())));
    }
    stats
}

fn read_indexed_count(db: i32) -> u64 {
    let index = get_db_index(db);
    let postings = read_lock(&index.inner);
    // The directory, not `count()`: a series hidden by an import in progress loaded like any other.
    postings.id_to_key.len() as u64
}

/// Post-sweep repair for a preloaded db whose digest disagreed with the loaded set. `reconcile_db`
/// has just stale-marked every id that maps to no live key, so the index holds no phantom; what
/// it may still lack is a loaded key the preload missed. Scan the db's keyspace and index
/// anything not indexed under its id (`ensure_series_indexed_by_key`, the per-key path the
/// fast path skipped).
///
/// The scan always runs here. Comparing counts first is not sound: commands that land after the
/// preload (an AOF's command tail, or a client before this task runs) change the index without
/// touching the loaded count, so a `TS.CREATE` can balance a missed key and hide it for good.
/// Only a digest mismatch reaches this function (a sweep forced by expired keys skips it when
/// the digest matched), so a clean load never scans; the cost is one keyspace scan (taking the
/// GIL per bucket) after a load that was not clean.
fn verify_and_repair_db(db: i32, loaded_count: u64, run: &TaskRun<'_>) {
    let indexed_count = read_indexed_count(db);

    log_notice(format!(
        "Postings index verification for db {db}: {indexed_count} indexed vs {loaded_count} loaded; scanning keyspace to repair"
    ));

    let scan_callback = |ctx: &Context, key_name: ValkeyString, _key: Option<&ValkeyKey>| {
        ensure_series_indexed_by_key(ctx, key_name.as_slice());
    };

    let cursor = KeysCursor::new();
    let mut more = true;
    while more {
        if run.check_shutdown() {
            log_notice(format!(
                "Postings index repair scan for db {db} aborted by shutdown"
            ));
            return;
        }
        // Lock per scan bucket so the main thread is not starved for the whole scan.
        let ctx = MODULE_CONTEXT.lock_gil();
        let save_db = get_current_db(&ctx);
        set_current_db(&ctx, db);
        more = cursor.scan(&ctx, &scan_callback);
        set_current_db(&ctx, save_db);
    }

    let repaired_count = read_indexed_count(db);
    log_notice(format!(
        "Postings index repair scan for db {db} finished: {indexed_count} -> {repaired_count} indexed series"
    ));
}

fn reconcile_db(db: i32, run: &TaskRun<'_>) {
    let mut cursor: SeriesRef = 0;
    let mut checked = 0usize;
    let mut dangling = 0usize;

    loop {
        if run.check_shutdown() {
            log_notice(format!(
                "Postings index reconciliation for db {db} aborted by shutdown after {checked} ids"
            ));
            return;
        }
        // Snapshot a window of (id, key) pairs under the read lock, then drop it before
        // touching the keyspace or taking the write lock.
        let window = {
            let index = get_db_index(db);
            let postings = read_lock(&index.inner);
            reconcile_window(&postings, cursor)
        };
        let Some(&(last_id, _)) = window.last() else {
            break;
        };
        cursor = last_id + 1;

        let mut missing: Vec<SeriesRef> = Vec::new();
        {
            let ctx = MODULE_CONTEXT.lock_gil();
            let save_db = get_current_db(&ctx);
            set_current_db(&ctx, db);
            for (id, key) in &window {
                let valkey_key = create_key_string(&ctx, key.as_ref());
                let key_handle = ctx.open_key(&valkey_key);
                match key_handle.get_value::<TimeSeries>(&VK_TIME_SERIES_TYPE) {
                    Ok(Some(series)) if series.id == *id => {}
                    _ => missing.push(*id),
                }
            }
            set_current_db(&ctx, save_db);
        }

        checked += window.len();
        if !missing.is_empty() {
            dangling += missing.len();
            let index = get_db_index(db);
            let mut postings = index.write_inner();
            postings.mark_ids_as_stale(&missing);
        }
    }

    if dangling > 0 {
        log_notice(format!(
            "Postings index reconciliation for db {db}: {checked} ids checked, {dangling} dangling ids marked stale"
        ));
    } else {
        log_debug(format!(
            "Postings index reconciliation for db {db}: {checked} ids checked, none dangling"
        ));
    }
}

/// The next `RECONCILE_BATCH_SIZE` `(id, key name)` pairs from `cursor` on, for the sweep to
/// probe once the postings lock is dropped.
///
/// The names are copied, not shared. A handle held here would be a second owner of an entry no
/// series owns -- a dangling id, the very thing the sweep looks for -- and the memory accounting
/// reads a second owner as "the series reports this name" (the invariant on [`KeyType`]).
fn reconcile_window(postings: &Postings, cursor: SeriesRef) -> Vec<(SeriesRef, Box<[u8]>)> {
    postings
        .id_to_key
        .range(cursor..)
        .take(RECONCILE_BATCH_SIZE)
        .map(|(id, key)| (*id, key.as_ref().into()))
        .collect()
}

/// Runs when a load fails (`LoadingSubevent::Failed`). The keyspace state after a failed load is
/// engine-dependent (startup aborts; a replica may restore its pre-sync dataset), so a preloaded
/// index cannot be trusted — drop it and let the natural indexing paths rebuild.
fn discard_preloaded_indexes() {
    let dbs: Vec<i32> = take_preloaded_dbs();
    for db in dbs {
        let index = get_db_index(db);
        index.write_inner().clear();
        log_warning(format!(
            "Load failed; discarded preloaded postings index for db {db}"
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::series::index::IndexKey;
    use crate::series::index::postings::{PostingList, PostingsBitmap};
    use proptest::prelude::*;

    fn sample_postings() -> Postings {
        let mut postings = Postings::default();
        let mut bmp_a = PostingsBitmap::new();
        bmp_a.add_many(&[1, 2, 3]);
        let mut bmp_b = PostingsBitmap::new();
        bmp_b.add_many(&[2, 3]);
        postings
            .label_index
            .try_insert(
                IndexKey::for_label_value("region", "us-east-1"),
                PostingList::from_bitmap(bmp_a),
            )
            .unwrap();
        postings
            .label_index
            .try_insert(
                IndexKey::for_label_value("service", "api"),
                PostingList::from_bitmap(bmp_b),
            )
            .unwrap();
        for (id, key) in [(1u64, "ts:one"), (2, "ts:two"), (3, "ts:three")] {
            postings
                .id_to_key
                .insert(id, key.as_bytes().to_vec().into());
            postings.all_postings.add(id);
        }
        postings
    }

    /// An id in the epoch no load resumes does not hide the ones below it.
    #[test]
    fn the_highest_resumable_id_is_below_the_reserved_epoch() {
        let mut postings = Postings::default();
        assert_eq!(highest_resumable_id(&postings), None);
        for id in [7, RESUMABLE_IDS_END - 5, RESUMABLE_IDS_END, u64::MAX] {
            postings.id_to_key.insert(id, b"k".as_slice().into());
        }
        assert_eq!(highest_resumable_id(&postings), Some(RESUMABLE_IDS_END - 5));
    }

    /// The body stores each list in the form it has; loading picks the smaller one again.
    #[test]
    fn a_loaded_list_has_the_form_that_suits_its_length() {
        let sparse = |n: u64| -> Vec<u64> { (1..=n).map(|i| i * 70_000).collect() };
        let mut postings = Postings::default();
        for (value, ids) in [("short", sparse(20)), ("long", sparse(200))] {
            for &id in &ids {
                postings.add_posting_for_label_value(id, "pod", value);
                postings.all_postings.add(id);
                (postings.id_to_key).insert(id, format!("ts:{id}").into_bytes().into());
            }
        }

        let mut body = Vec::new();
        serialization::serialize(&mut body, &postings).unwrap();
        let loaded = serialization::deserialize_standalone(&mut body.as_slice()).unwrap();
        assert_postings_eq(&loaded, &postings);
        let is_array = |value: &str| {
            let key = IndexKey::for_label_value("pod", value);
            loaded.label_index.get(&key).unwrap().is_array()
        };
        assert!(is_array("short"));
        assert!(!is_array("long"));
    }

    fn assert_postings_eq(a: &Postings, b: &Postings) {
        assert_eq!(a.id_to_key, b.id_to_key);
        assert_eq!(a.all_postings, b.all_postings);
        assert_eq!(a.stale_ids, b.stale_ids);
        assert_eq!(a.label_index.len(), b.label_index.len());
        for ((ka, va), (kb, vb)) in a.label_index.iter().zip(b.label_index.iter()) {
            assert_eq!(ka, kb);
            assert_eq!(va, vb);
        }
    }

    fn build_payload(sections: &[(i32, &Postings)]) -> Vec<u8> {
        let mut body = Vec::new();
        for (db, postings) in sections {
            serialize_postings_section(&mut body, *db, postings).unwrap();
        }
        let mut buf = Vec::new();
        buf.extend_from_slice(INDEX_AUX_MAGIC);
        write_u8(&mut buf, INDEX_AUX_VERSION);
        write_uvarint(&mut buf, sections.len() as u64);
        buf.extend_from_slice(&body);
        buf
    }

    #[test]
    fn payload_roundtrip_single_db() {
        let postings = sample_postings();
        let payload = build_payload(&[(0, &postings)]);
        let sections = parse_aux_payload(&payload).unwrap();
        assert_eq!(sections.len(), 1);
        assert_eq!(sections[0].0, 0);
        assert_postings_eq(&sections[0].1, &postings);
    }

    /// Stale ids are subtracted at save time: the loaded index must look like the state a
    /// completed GC drain would produce — clean bitmaps, no stale set, empty entries dropped.
    #[test]
    fn save_subtracts_stale_ids() {
        let mut postings = sample_postings();
        // A label whose bitmap holds only the id about to go stale: its entry must vanish.
        let mut only_two = PostingsBitmap::new();
        only_two.add(2);
        postings
            .label_index
            .try_insert(
                IndexKey::for_label_value("host", "h2"),
                PostingList::from_bitmap(only_two),
            )
            .unwrap();
        // Removes id 2 from id_to_key/all_postings, leaves it in the label bitmaps.
        postings.mark_ids_as_stale(&[2]);
        assert!(postings.stale_ids.contains(2));

        let payload = build_payload(&[(0, &postings)]);
        let sections = parse_aux_payload(&payload).unwrap();
        let loaded = &sections[0].1;

        assert!(loaded.stale_ids.is_empty(), "stale set is not persisted");
        assert!(loaded.get_key_by_id(2).is_none());
        assert!(!loaded.all_postings.contains(2));
        for (key, bitmap) in loaded.label_index.iter() {
            assert!(!bitmap.contains(2), "stale id survived in {key}");
            assert!(!bitmap.is_empty());
        }
        assert!(
            loaded
                .label_index
                .get(&IndexKey::for_label_value("host", "h2"))
                .is_none(),
            "entry that became empty must be dropped"
        );
        // The live ids are untouched.
        assert_eq!(loaded.count(), 2);
        assert!(loaded.all_postings.contains(1) && loaded.all_postings.contains(3));
    }

    fn count_occurrences(haystack: &[u8], needle: &[u8]) -> usize {
        haystack
            .windows(needle.len())
            .filter(|w| *w == needle)
            .count()
    }

    /// The point of the grouped encoding: a label name shared by many values is written once,
    /// not once per value.
    #[test]
    fn label_name_is_written_once_per_group() {
        let mut postings = Postings::default();
        for i in 1..=200u64 {
            let mut bitmap = PostingsBitmap::new();
            bitmap.add(i);
            postings
                .label_index
                .try_insert(
                    IndexKey::for_label_value("region", &format!("us-east-{i}")),
                    PostingList::from_bitmap(bitmap),
                )
                .unwrap();
            // Every posted id must be a member with a directory entry: the decoder rejects
            // bodies whose label bitmaps, `all_postings` and directory disagree.
            postings.all_postings.add(i);
            postings
                .id_to_key
                .insert(i, format!("ts:{i}").into_bytes().into());
        }

        let payload = build_payload(&[(0, &postings)]);
        assert_eq!(
            count_occurrences(&payload, b"region="),
            1,
            "the shared label name must appear exactly once in the payload"
        );
        assert_postings_eq(&parse_aux_payload(&payload).unwrap()[0].1, &postings);
    }

    /// `prefix ++ suffix` must reproduce every key byte for byte, including shapes that
    /// `IndexKey::for_label_value` never produces: a value containing `=`, and a key with no
    /// `=` at all. Also covers the grouping edge cases — a name that extends another name, and
    /// a group whose single entry has an empty suffix.
    #[test]
    fn roundtrip_preserves_unusual_key_shapes() {
        let keys = ["bare", "a=1", "a=2", "ab=1", "eq=x=y", "eq=x=y=z"];
        let mut postings = Postings::default();
        for (i, key) in keys.iter().enumerate() {
            let mut bitmap = PostingsBitmap::new();
            bitmap.add(i as u64 + 1);
            postings
                .label_index
                .try_insert(IndexKey::from(*key), PostingList::from_bitmap(bitmap))
                .unwrap();
            postings.all_postings.add(i as u64 + 1);
            postings
                .id_to_key
                .insert(i as u64 + 1, format!("ts:{i}").into_bytes().into());
        }

        let payload = build_payload(&[(0, &postings)]);
        let sections = parse_aux_payload(&payload).unwrap();
        assert_postings_eq(&sections[0].1, &postings);

        let loaded: Vec<String> = sections[0]
            .1
            .label_index
            .iter()
            .map(|(k, _)| k.to_string())
            .collect();
        let mut expected: Vec<String> = keys.iter().map(|k| k.to_string()).collect();
        expected.sort();
        assert_eq!(loaded, expected);

        // The two `eq=` keys were grouped despite the `=` inside their values, and the
        // `=`-less key formed its own group rather than being merged into a neighbour.
        assert_eq!(count_occurrences(&payload, b"eq="), 1);
        assert_eq!(count_occurrences(&payload, b"bare"), 1);
    }

    #[test]
    fn payload_roundtrip_multiple_dbs() {
        let postings_a = sample_postings();
        let postings_b = Postings::default();
        let payload = build_payload(&[(0, &postings_a), (5, &postings_b)]);
        let sections = parse_aux_payload(&payload).unwrap();
        assert_eq!(sections.len(), 2);
        assert_eq!(sections[0].0, 0);
        assert_eq!(sections[1].0, 5);
        assert_postings_eq(&sections[0].1, &postings_a);
        assert_postings_eq(&sections[1].1, &postings_b);
    }

    #[test]
    fn payload_roundtrip_empty_postings() {
        let postings = Postings::default();
        let payload = build_payload(&[(2, &postings)]);
        let sections = parse_aux_payload(&payload).unwrap();
        assert_eq!(sections.len(), 1);
        assert_eq!(sections[0].0, 2);
        assert_postings_eq(&sections[0].1, &postings);
    }

    #[test]
    fn rejects_bad_magic() {
        let postings = sample_postings();
        let mut payload = build_payload(&[(0, &postings)]);
        payload[0] ^= 0xFF;
        assert!(parse_aux_payload(&payload).is_err());
    }

    #[test]
    fn rejects_unknown_version() {
        let postings = sample_postings();
        let mut payload = build_payload(&[(0, &postings)]);
        payload[INDEX_AUX_MAGIC.len()] = INDEX_AUX_VERSION + 1;
        assert!(parse_aux_payload(&payload).is_err());
    }

    #[test]
    fn rejects_truncated_payload() {
        let postings = sample_postings();
        let payload = build_payload(&[(0, &postings)]);
        for len in 0..payload.len() {
            assert!(
                parse_aux_payload(&payload[..len]).is_err(),
                "truncation at {len} bytes should fail"
            );
        }
    }

    #[test]
    fn rejects_trailing_garbage() {
        let postings = sample_postings();
        let mut payload = build_payload(&[(0, &postings)]);
        payload.push(0xAB);
        assert!(parse_aux_payload(&payload).is_err());
    }

    /// A section that expands well past the ratio on its own bytes: a 4 KiB label name over 200
    /// single-id values, every entry rebuilding the name.
    fn amplifying_postings() -> Postings {
        let name = "n".repeat(4096);
        let mut postings = Postings::default();
        for id in 1..=200u64 {
            let mut bitmap = PostingsBitmap::new();
            bitmap.add(id);
            postings
                .label_index
                .try_insert(
                    IndexKey::for_label_value(&name, &id.to_string()),
                    PostingList::from_bitmap(bitmap),
                )
                .unwrap();
            postings.all_postings.add(id);
            postings
                .id_to_key
                .insert(id, id.to_string().into_bytes().into());
        }
        postings
    }

    /// Cheap bytes that expand into nothing: one series under a 64 KiB key name.
    fn padding_postings() -> Postings {
        let mut postings = Postings::default();
        postings.all_postings.add(1);
        postings.id_to_key.insert(1, vec![b'k'; 64 * 1024].into());
        postings
    }

    fn label_key_bytes(sections: &[(i32, Postings)]) -> usize {
        sections
            .iter()
            .flat_map(|(_, p)| p.label_index.iter().map(|(k, _)| k.len()))
            .sum()
    }

    /// The expansion budget is one per payload. Sized per section from the bytes remaining at its
    /// start, every amplifying section could spend against the same trailing padding, and the
    /// total grew with the section count: eight of these decoded to ~40x the payload.
    #[test]
    fn expansion_budget_does_not_compound_across_sections() {
        let amplifying = amplifying_postings();
        let padding = padding_postings();

        let alone = build_payload(&[(0, &amplifying)]);
        let err = parse_aux_payload(&alone)
            .err()
            .expect("must be rejected alone");
        assert!(err.contains("expand past"), "unexpected rejection: {err}");

        // One section against the padding stays inside the ratio for the payload as a whole.
        let padded = build_payload(&[(0, &amplifying), (1, &padding)]);
        let sections = parse_aux_payload(&padded).expect("within the payload-wide budget");
        assert!(label_key_bytes(&sections) <= padded.len() * 16);

        let mut many: Vec<(i32, &Postings)> = (0..8).map(|db| (db, &amplifying)).collect();
        many.push((8, &padding));
        let payload = build_payload(&many);
        let err = parse_aux_payload(&payload)
            .err()
            .expect("sections must not each get the padding's budget");
        assert!(err.contains("expand past"), "unexpected rejection: {err}");
    }

    /// The writer emits each db once, in ascending order. A repeated db is decoded only for a
    /// later section to replace it on install, so it is rejected before its body is read.
    #[test]
    fn rejects_repeated_or_unordered_db_sections() {
        let postings = sample_postings();
        for dbs in [[0, 0], [3, 1]] {
            let payload = build_payload(&[(dbs[0], &postings), (dbs[1], &postings)]);
            let err = parse_aux_payload(&payload)
                .err()
                .unwrap_or_else(|| panic!("dbs {dbs:?} must be rejected"));
            assert!(err.contains("out of order"), "unexpected rejection: {err}");
        }
    }

    /// The repair-scan scenario: the reconciliation sweep marks an id stale, then the keyspace
    /// scan re-indexes the same id under its real key. Re-indexing must revoke the stale marking,
    /// or the next GC drain would strip the id from the label bitmaps while it stays in
    /// `id_to_key` — and the outcome would depend on GC timing.
    #[test]
    fn the_sweep_window_copies_names_and_leaves_no_second_owner() {
        // Id 1 is dangling (no series holds its name); id 2's name is shared with a series.
        let mut postings = Postings::default();
        postings.id_to_key.insert(1, b"ts:dangling"[..].into());
        let live: KeyType = b"ts:live"[..].into();
        postings.id_to_key.insert(2, live.clone());

        let window = reconcile_window(&postings, 0);
        assert_eq!(
            window,
            vec![(1, b"ts:dangling"[..].into()), (2, b"ts:live"[..].into()),]
        );
        // While the sweep holds the window: the dangling entry still has one owner, so the
        // index goes on reporting its name; the live one has exactly its series.
        let strong = |id| std::sync::Arc::strong_count(postings.id_to_key.get(&id).unwrap());
        assert_eq!(strong(1), 1);
        assert_eq!(strong(2), 2);
        assert_eq!(
            reconcile_window(&postings, 2).len(),
            1,
            "resumes from the cursor"
        );
        drop(window);
    }

    #[test]
    fn reindex_revokes_stale_marking() {
        let mut postings = Postings::default();
        let mut ts = TimeSeries::new();
        ts.id = 424242;
        ts.labels = r#"metric{region="us-east-4"}"#.parse().unwrap();

        postings.index_timeseries(&ts, b"ts:4");
        postings.mark_ids_as_stale(&[ts.id]);
        assert!(postings.stale_ids.contains(ts.id));

        postings.index_timeseries(&ts, b"tz:4");
        assert!(
            !postings.stale_ids.contains(ts.id),
            "re-indexing must revoke the stale marking"
        );

        // A GC drain must now be a no-op for this id.
        let mut cursor = None;
        while let Some(next) = postings.remove_stale_ids(cursor.take(), 16) {
            cursor = Some(next);
        }
        let key = IndexKey::for_label_value("region", "us-east-4");
        let bitmap = postings
            .label_index
            .get(&key)
            .expect("label bitmap must survive the GC drain");
        assert!(bitmap.contains(ts.id));
        assert_eq!(
            postings.get_key_by_id(ts.id).map(|k| k.as_ref().to_vec()),
            Some(b"tz:4".to_vec())
        );
        assert_eq!(postings.count(), 1);
    }

    /// Single test for the whole load-window lifecycle: the statics involved are process-global,
    /// so exercising them from one test avoids intra-suite races under parallel test threads.
    #[test]
    fn load_window_lifecycle() {
        // Db numbers chosen to not collide with other tests sharing TIMESERIES_INDEX.
        const DB_A: i32 = 91;
        const DB_B: i32 = 92;

        on_loading_started();
        assert!(
            !should_skip_load_indexing(DB_A),
            "no skip before this db's index is preloaded"
        );

        // Simulate aux preload of DB_A and some rdb_load traffic.
        PRELOADED_DBS.pin().insert(DB_A);
        note_series_loaded(DB_A, Some(entry_hash(1, b"ts:one")));
        note_series_loaded(DB_A, Some(entry_hash(2, b"ts:two")));
        note_series_loaded(DB_B, Some(entry_hash(3, b"ts:three")));

        assert!(should_skip_load_indexing(DB_A));
        assert!(
            !should_skip_load_indexing(DB_B),
            "dbs without a preloaded index keep the per-key path"
        );

        // A series loading into a preloaded db takes the directory's allocation for its key
        // name, but only from the entry for its own db and id holding the same bytes.
        get_db_index(DB_A)
            .write_inner()
            .id_to_key
            .insert(1, b"ts:one"[..].into());
        let adopted = preloaded_key(DB_A, 1, b"ts:one").expect("same db, id and name");
        assert!(std::sync::Arc::ptr_eq(
            &adopted,
            get_db_index(DB_A).get_postings().get_key_by_id(1).unwrap()
        ));
        assert!(
            preloaded_key(DB_A, 1, b"ts:renamed").is_none(),
            "another name"
        );
        assert!(preloaded_key(DB_A, 2, b"ts:one").is_none(), "another id");
        assert!(
            preloaded_key(DB_B, 1, b"ts:one").is_none(),
            "a db not preloaded"
        );
        assert!(preloaded_key(-1, 1, b"ts:one").is_none(), "no db");
        drop(adopted);
        get_db_index(DB_A).write_inner().id_to_key.clear();

        let mut stats = take_loaded_stats();
        stats.sort_unstable_by_key(|(db, _)| *db);
        let counts: Vec<(i32, u64)> = stats.iter().map(|(db, st)| (*db, st.count)).collect();
        assert_eq!(counts, vec![(DB_A, 2), (DB_B, 1)]);
        // Digest accumulation is order-independent and matches the index-side computation.
        assert_eq!(
            stats[0].1.digest,
            entry_hash(2, b"ts:two").wrapping_add(entry_hash(1, b"ts:one"))
        );
        assert!(stats.iter().all(|(_, st)| !st.incomplete));
        assert!(take_loaded_stats().is_empty(), "stats are consumed on take");

        // Failure path: window closes, preloaded state is dropped.
        on_loading_failed();
        assert!(
            !should_skip_load_indexing(DB_A),
            "no skip outside a load window"
        );
        assert!(PRELOADED_DBS.pin().is_empty());
        get_db_index(DB_A)
            .write_inner()
            .id_to_key
            .insert(1, b"ts:one"[..].into());
        assert!(
            preloaded_key(DB_A, 1, b"ts:one").is_none(),
            "nothing is adopted outside a load window"
        );
        get_db_index(DB_A).write_inner().id_to_key.clear();

        // A new load window starts clean.
        note_series_loaded(DB_A, Some(entry_hash(1, b"ts:one")));
        on_loading_started();
        assert!(take_loaded_stats().is_empty());
        LOADING_ACTIVE.store(false, Ordering::SeqCst);
    }

    /// The property the digest exists for: a key that loads under a different name than the
    /// index believes leaves the counts equal, so only the digest can catch it. This is the
    /// unit-level analogue of `test_dangling_id_triggers_reconciliation_and_repair_scan`.
    #[test]
    fn digest_detects_rename_that_count_alone_misses() {
        let indexed = [(1u64, &b"ts:one"[..]), (2, b"ts:two"), (3, b"ts:three")];
        // Same ids, same cardinality, one key loaded under a different name.
        let loaded = [(1u64, &b"ts:one"[..]), (2, b"ts:two"), (3, b"tz:three")];

        let summarize = |entries: &[(u64, &[u8])]| {
            entries.iter().fold(LoadStats::default(), |st, (id, key)| {
                st.observe(Some(entry_hash(*id, key)))
            })
        };

        let a = summarize(&indexed);
        let b = summarize(&loaded);
        assert_eq!(a.count, b.count, "cardinality is blind to the rename");
        assert_ne!(a.digest, b.digest, "digest must catch the rename");
        assert_ne!(a, b);
    }

    /// Digest accumulation must not depend on the order entries are observed in: the loader
    /// walks the RDB stream, the index side walks `id_to_key` in id order.
    #[test]
    fn digest_is_order_independent() {
        let forward = [(1u64, &b"ts:one"[..]), (2, b"ts:two"), (3, b"ts:three")];
        let mut reversed = forward;
        reversed.reverse();

        let summarize = |entries: &[(u64, &[u8])]| {
            entries.iter().fold(LoadStats::default(), |st, (id, key)| {
                st.observe(Some(entry_hash(*id, key)))
            })
        };
        assert_eq!(summarize(&forward), summarize(&reversed));
    }

    /// An unreadable key name must poison the digest rather than silently contributing zero,
    /// so the gate falls back to the sweep instead of comparing an incomplete digest.
    #[test]
    fn missing_key_name_marks_stats_incomplete() {
        let stats = LoadStats::default()
            .observe(Some(entry_hash(1, b"ts:one")))
            .observe(None);
        assert_eq!(stats.count, 2, "the series still counts");
        assert!(stats.incomplete);
    }

    #[test]
    fn id_delta_encoding_handles_epoch_style_ids() {
        // Ids with large shared high bits (epoch) and dense low bits.
        let epoch = 0x0000_ABCD_u64 << 40;
        let mut postings = Postings::default();
        for i in 1..=100u64 {
            let id = epoch | i;
            postings
                .id_to_key
                .insert(id, format!("key:{i}").into_bytes().into());
            postings.all_postings.add(id);
        }
        let payload = build_payload(&[(0, &postings)]);
        let sections = parse_aux_payload(&payload).unwrap();
        assert_postings_eq(&sections[0].1, &postings);
    }

    /// One series to index: the id's distance from the one before it, the key name, and the
    /// numbers of two label values.
    type SeriesSpec = (u64, String, u8, u8);
    /// A db's epoch (the high bits of its ids) and its series.
    type DbSpec = (u64, Vec<SeriesSpec>);

    /// Indexes of one to three dbs, in the ascending order the writer uses. Few label values over
    /// up to 300 ids, so that lists fall on both sides of the array/bitmap cutoff.
    /// Most dbs are tiny: in a long payload nearly every damaged byte is part of a key name, and
    /// the counts, forms and deltas go untested.
    fn arb_dbs() -> impl Strategy<Value = std::collections::BTreeMap<i32, DbSpec>> {
        let series = (1..4u64, "[a-z:=\u{e9}]{0,8}", 0..3u8, 0..40u8);
        let few = prop::collection::vec(series.clone(), 0..5);
        let many = prop::collection::vec(series, 0..300);
        let db = (0..1u64 << 24, prop_oneof![7 => few, 1 => many]);
        prop::collection::btree_map(0..1000i32, db, 1..4)
    }

    fn build_sections(dbs: &std::collections::BTreeMap<i32, DbSpec>) -> Vec<(i32, Postings)> {
        let build = |(epoch, series): &DbSpec| {
            let mut postings = Postings::default();
            let mut id = epoch << 40;
            for (gap, key, zone, pod) in series {
                id += gap;
                postings.add_posting_for_label_value(id, "job", "all");
                postings.add_posting_for_label_value(id, "zone", &format!("z={zone}"));
                postings.add_posting_for_label_value(id, "pod", &pod.to_string());
                postings.all_postings.add(id);
                postings.id_to_key.insert(id, key.as_bytes().into());
            }
            postings
        };
        dbs.iter().map(|(db, spec)| (*db, build(spec))).collect()
    }

    fn encode_sections(sections: &[(i32, Postings)]) -> Vec<u8> {
        let sections: Vec<_> = sections.iter().map(|(db, p)| (*db, p)).collect();
        build_payload(&sections)
    }

    fn assert_sections_eq(a: &[(i32, Postings)], b: &[(i32, Postings)]) {
        assert_eq!(a.len(), b.len());
        for ((db_a, a), (db_b, b)) in a.iter().zip(b) {
            assert_eq!(db_a, db_b);
            assert_postings_eq(a, b);
        }
    }

    /// One edit to a payload. Positions are relative, so an edit applies at any length.
    #[derive(Clone, Debug)]
    enum Damage {
        Set(prop::sample::Index, u8),
        FlipBit(prop::sample::Index, u8),
        Insert(prop::sample::Index, Vec<u8>),
        Remove(prop::sample::Index, usize),
        /// Copies a run of the payload over another place in it: well-formed pieces, misplaced.
        Splice(prop::sample::Index, prop::sample::Index, usize),
        Truncate(prop::sample::Index),
    }

    impl Damage {
        fn apply(&self, buf: &mut Vec<u8>) {
            if buf.is_empty() {
                return;
            }
            let len = buf.len();
            match self {
                Damage::Set(at, byte) => buf[at.index(len)] = *byte,
                Damage::FlipBit(at, bit) => buf[at.index(len)] ^= 1 << bit,
                Damage::Insert(at, bytes) => {
                    let at = at.index(len);
                    buf.splice(at..at, bytes.iter().copied());
                }
                Damage::Remove(at, n) => {
                    let at = at.index(len);
                    buf.drain(at..(at + n).min(len));
                }
                Damage::Splice(from, to, n) => {
                    let (from, to) = (from.index(len), to.index(len));
                    let n = (*n).min(len - from.max(to));
                    buf.copy_within(from..from + n, to);
                }
                Damage::Truncate(at) => buf.truncate(at.index(len)),
            }
        }
    }

    fn arb_damage() -> impl Strategy<Value = Damage> {
        let at = any::<prop::sample::Index>;
        // Half the bytes are the edges of a varint: zero, one, and the continuation bit.
        let byte = prop_oneof![
            any::<u8>(),
            prop::sample::select(vec![0, 1, 0x7f, 0x80, 0xff])
        ];
        prop_oneof![
            4 => (at(), byte.clone()).prop_map(|(at, byte)| Damage::Set(at, byte)),
            4 => (at(), 0..8u8).prop_map(|(at, bit)| Damage::FlipBit(at, bit)),
            2 => (at(), prop::collection::vec(byte, 1..12))
                .prop_map(|(at, bytes)| Damage::Insert(at, bytes)),
            2 => (at(), 1..12usize).prop_map(|(at, n)| Damage::Remove(at, n)),
            2 => (at(), at(), 1..64usize).prop_map(|(a, b, n)| Damage::Splice(a, b, n)),
            1 => at().prop_map(Damage::Truncate),
        ]
    }

    /// What the rest of the index relies on in a payload the decoder accepted.
    fn check_accepted(sections: &[(i32, Postings)], encoded_len: usize) {
        assert!(sections.windows(2).all(|pair| pair[0].0 < pair[1].0));
        assert!(label_key_bytes(sections) <= encoded_len * 32);
        for (_, postings) in sections {
            // The directory and `all_postings` name the same ids, and never the unassigned 0.
            let mut members = PostingsBitmap::new();
            members.extend(postings.id_to_key.keys().copied());
            assert!(postings.all_postings == members);
            assert!(!members.contains(0));
            assert!(postings.stale_ids.is_empty());
            for (key, list) in postings.label_index.iter() {
                assert!(!list.is_empty(), "{key} is empty");
                assert!(list.is_subset(&members), "{key} holds a phantom id");
                assert!(!key.has_interior_nul());
            }
        }
        // A list whose stored order or counts were wrong would not survive being written again.
        let again = parse_aux_payload(&encode_sections(sections)).expect("re-encoded payload");
        assert_sections_eq(&again, sections);
    }

    /// Every byte of a small payload set to every value. Random damage seldom lands on the one
    /// byte that matters, such as an id delta becoming zero.
    #[test]
    fn every_single_byte_change_is_refused_or_sound() {
        let payload = build_payload(&[(0, &sample_postings())]);
        for at in 0..payload.len() {
            for byte in 0..=u8::MAX {
                let mut damaged = payload.clone();
                damaged[at] = byte;
                if let Ok(sections) = parse_aux_payload(&damaged) {
                    check_accepted(&sections, damaged.len());
                }
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2048))]

        #[test]
        fn any_index_round_trips(dbs in arb_dbs()) {
            let sections = build_sections(&dbs);
            let loaded = parse_aux_payload(&encode_sections(&sections)).unwrap();
            assert_sections_eq(&loaded, &sections);
        }

        /// Arbitrary bytes are refused or decode to a sound index; they never panic. They are
        /// tried whole, and behind each header that would otherwise refuse nearly all of them.
        #[test]
        fn arbitrary_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
            let mut envelope = INDEX_AUX_MAGIC.to_vec();
            envelope.extend([INDEX_AUX_VERSION, 1]);
            // Up to the end of `all_postings`, which holds ids 1 to 3.
            let mut body = envelope.clone();
            body.extend([0, serialization::BODY_VERSION]);
            serialization::write_bitmap(&mut body, &sample_postings().all_postings.to_bitmap())
                .unwrap();

            for header in [&[][..], &envelope, &body] {
                let payload = [header, &bytes].concat();
                if let Ok(sections) = parse_aux_payload(&payload) {
                    check_accepted(&sections, payload.len());
                }
            }
        }

        /// The same for a saved index with a few bytes changed, which gets much deeper into the
        /// decoder than noise does.
        #[test]
        fn a_damaged_payload_is_refused_or_sound(
            dbs in arb_dbs(),
            damage in prop::collection::vec(arb_damage(), 1..4),
        ) {
            let mut payload = encode_sections(&build_sections(&dbs));
            damage.iter().for_each(|d| d.apply(&mut payload));
            if let Ok(sections) = parse_aux_payload(&payload) {
                check_accepted(&sections, payload.len());
            }
        }
    }
}
