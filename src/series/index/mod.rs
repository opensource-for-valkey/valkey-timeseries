use std::ops::Deref;
mod batched_querier;
mod index_key;
mod key_list;
mod memory;
mod posting_stats;
mod postings;
mod querier;
mod roaring_alloc;
mod timeseries_index;

use crate::common::context::{create_key_string, get_current_db};
use papaya::{Guard, HashMap, LocalGuard};
use std::sync::LazyLock;
use valkey_module::{AclPermissions, Context, ValkeyResult, ValkeyString};

use crate::common::hash::BuildNoHashHasher;
use crate::common::threads::{BoundedExecutor, Capacity};
use crate::series::index::postings::Postings;
use crate::common::logging::log_warning;
use crate::series::request_types::MatchFilterOptions;
use crate::series::{SeriesGuardMut, SeriesRef, TimeSeries, try_get_timeseries_mut};
pub use batched_querier::*;
pub use index_key::IndexKey;
pub use key_list::KeyList;
pub use memory::{
    IndexCounts, IndexMemory, MeasuredIndexMemory, db_index_memory_usage, index_counts_by_db,
    index_memory_by_db, index_memory_usage, measured_index_memory,
};
pub use posting_stats::*;
pub use postings::{Postings, PostingsBitmap};
pub use querier::*;
pub(crate) use roaring_alloc::{init_croaring_allocator, roaring_heap_bytes};
pub use timeseries_index::*;

pub(crate) mod asm;
mod ids;
mod key_buffer;
mod label_querier;
pub(crate) mod persistence;
#[cfg(test)]
mod postings_query_tests;
pub(crate) mod server_events;
#[cfg(test)]
mod timeseries_index_tests;

pub use ids::next_timeseries_id;
pub use label_querier::*;

/// Map from db to TimeseriesIndex
pub type TimeSeriesIndexMap = HashMap<i32, TimeSeriesIndex, BuildNoHashHasher<i32>>;

/// A database's index, looked up again on every dereference.
///
/// A guard from [`get_db_index`] creates the index if the database has none. One from
/// [`read_db_index`] does not: it dereferences to the [shared empty index](EMPTY_INDEX) instead,
/// so a read of a database that holds no series leaves no index behind.
pub struct TimeSeriesIndexGuard<'a> {
    guard: LocalGuard<'a>,
    pub db: i32,
    create: bool,
}

impl<'a> TimeSeriesIndexGuard<'a> {
    fn new(guard: LocalGuard<'a>, db: i32, create: bool) -> Self {
        Self { guard, db, create }
    }
}

impl Deref for TimeSeriesIndexGuard<'_> {
    type Target = TimeSeriesIndex;

    fn deref(&self) -> &Self::Target {
        if self.create {
            get_timeseries_index_for_db(self.db, &self.guard)
        } else {
            TIMESERIES_INDEX
                .get(&self.db, &self.guard)
                .unwrap_or_else(|| &*EMPTY_INDEX)
        }
    }
}

pub(crate) static TIMESERIES_INDEX: LazyLock<TimeSeriesIndexMap> =
    LazyLock::new(TimeSeriesIndexMap::default);

/// What a read of a database without an index sees: an index holding nothing, shared by every
/// such database so a read allocates nothing and its generation stays put.
///
/// It is never written: a series indexed here would show up in every database without an index.
/// Writers take their index from [`get_db_index`], which creates the database's own. A read that
/// repairs the index as it goes (marking ids stale) only ever finds ids in a real index; if the
/// database's index is dropped mid-read, the repair has nothing left to repair, and is skipped
/// (see [`TimeSeriesIndex::is_shared_empty`]).
pub(crate) static EMPTY_INDEX: LazyLock<TimeSeriesIndex> = LazyLock::new(TimeSeriesIndex::new);

/// `db`'s index, created if it has none. For paths that add, change or remove series.
pub fn get_db_index(db: i32) -> TimeSeriesIndexGuard<'static> {
    let guard = TIMESERIES_INDEX.guard();
    TimeSeriesIndexGuard::new(guard, db, true)
}

/// `db`'s index for reading: the [shared empty index](EMPTY_INDEX) if it has none, which a read
/// therefore never creates.
pub fn read_db_index(db: i32) -> TimeSeriesIndexGuard<'static> {
    let guard = TIMESERIES_INDEX.guard();
    TimeSeriesIndexGuard::new(guard, db, false)
}

/// The selected database's index, created if it has none. See [`get_db_index`].
pub fn get_timeseries_index(ctx: &'_ Context) -> TimeSeriesIndexGuard<'_> {
    let db = get_current_db(ctx);
    get_db_index(db)
}

/// The selected database's index for reading. See [`read_db_index`].
pub fn read_timeseries_index(ctx: &'_ Context) -> TimeSeriesIndexGuard<'_> {
    let db = get_current_db(ctx);
    read_db_index(db)
}

#[inline]
fn get_timeseries_index_for_db(db: i32, guard: &impl Guard) -> &TimeSeriesIndex {
    TIMESERIES_INDEX.get_or_insert_with(db, TimeSeriesIndex::new, guard)
}

pub fn with_db_index<F, R>(db: i32, f: F) -> R
where
    F: FnOnce(&TimeSeriesIndex) -> R,
{
    let guard = read_db_index(db);
    let res = f(&guard);
    drop(guard);
    res
}

pub fn with_timeseries_index<F, R>(ctx: &Context, f: F) -> R
where
    F: FnOnce(&TimeSeriesIndex) -> R,
{
    let db = get_current_db(ctx);
    with_db_index(db, f)
}

pub fn with_timeseries_postings<F, R>(ctx: &Context, f: F) -> R
where
    F: FnOnce(&Postings) -> R,
{
    let db = get_current_db(ctx);
    let index = read_db_index(db);
    let mut state = ();
    index.with_postings(&mut state, |postings, _| f(postings))
}

pub fn with_matched_series<F, STATE>(
    ctx: &Context,
    acc: &mut STATE,
    filter: &MatchFilterOptions,
    mut f: F,
) -> ValkeyResult<()>
where
    F: FnMut(&mut STATE, &TimeSeries, ValkeyString),
{
    let matched_series = series_by_selectors(ctx, &filter.matchers, filter.date_range)?;
    for (guard, key) in matched_series.into_iter() {
        let series = guard.as_ref();
        f(acc, series, key);
    }
    Ok(())
}

/// Resolves a series id through the index and opens its key for writing. `Ok(None)` when
/// the id is unknown (or its key has since disappeared); the ACL and type checks are those
/// of [`try_get_timeseries_mut`].
pub fn get_series_by_id(
    ctx: &'_ Context,
    id: SeriesRef,
    permissions: Option<AclPermissions>,
) -> ValkeyResult<Option<SeriesGuardMut<'_>>> {
    let map = TIMESERIES_INDEX.pin();
    let db = get_current_db(ctx);
    let Some(index) = map.get(&db) else {
        return Ok(None);
    };
    let mut state = 0;
    // Resolve the key under the postings guard, then open it *after* the guard is gone.
    // Opening a key runs the server's lazy-expiry check, which reaps an expired series through
    // this module's `unlink` callback -- and that takes the postings write lock on this same
    // thread. See `series::index::querier::resolve_series_keys`.
    let real_key = index.with_postings(&mut state, |posting, _| {
        posting
            .get_key_by_id(id)
            .map(|key| create_key_string(ctx, key.as_ref()))
    });
    let Some(real_key) = real_key else {
        return Ok(None);
    };
    try_get_timeseries_mut(ctx, &real_key, permissions)
}

pub fn get_series_key_by_id(ctx: &Context, id: SeriesRef) -> Option<ValkeyString> {
    let db = get_current_db(ctx);
    let index_guard = read_db_index(db);
    let mut state = 0;
    index_guard.with_postings(&mut state, |posting, _| {
        let key = posting.get_key_by_id(id)?;
        Some(create_key_string(ctx, key.as_ref()))
    })
}

/// Index a timeseries by its key under a fresh id. Looks up the series from the key, assigns
/// the current database, and indexes it with [`index_loaded_series`].
pub fn index_series_by_key(ctx: &Context, key: &[u8]) {
    with_series_for_indexing(ctx, key, index_loaded_series);
}

/// Like [`index_series_by_key`], but idempotent: a series already indexed under `key` is left
/// alone, and an unindexed one keeps its id (see [`index_series_keep_id`]). For keys an RDB load
/// brings in (the `loaded` event) and the post-load repair scan, which visits every key of a db
/// whose index is mostly correct already.
pub(in crate::series::index) fn ensure_series_indexed_by_key(ctx: &Context, key: &[u8]) {
    with_series_for_indexing(ctx, key, index_series_keep_id);
}

fn with_series_for_indexing(
    ctx: &Context,
    key: &[u8],
    index_fn: fn(&mut Postings, &mut TimeSeries, &[u8]),
) {
    let db = get_current_db(ctx);
    let valkey_key = create_key_string(ctx, key);
    // Open the key before taking the index lock: opening runs lazy expiry, which can reach
    // the `unlink` callback and its write lock on this same thread.
    let Ok(Some(mut series)) = try_get_timeseries_mut(ctx, &valkey_key, None) else {
        return;
    };
    series._db = Some(db);
    let index = get_db_index(db);
    let mut postings = index.get_postings_mut();
    index_fn(&mut postings, &mut series, key);
}

/// Index a series that entered the keyspace (via `RESTORE`, `MIGRATE`, `TS._RESTORE`, a slot
/// import, `MOVE`, `COPY`) under a freshly generated id.
///
/// The id is regenerated unconditionally: the roaring bitmaps in this module stay dense only
/// while ids share their high (epoch) bits, which a serialized id from another node or process
/// does not. If `key` is already indexed under the series' current id, that entry -- its
/// `id_to_key` mapping, `all_postings` bit and label postings -- is removed first, so the old id
/// cannot keep resolving to `key`. An id owned by a *different* key is left alone: that is
/// another series (`RESTORE b <DUMP a>` with `a` live carries `a`'s id).
///
/// Compaction links are kept either way: they name keys, not ids, and every use checks the
/// back-link (see [`crate::series::link`]). A series restored under its own key -- including a
/// per-key `MIGRATE`, whose partners arrive separately -- keeps working rules; a copy restored
/// under another key has links that no partner names back, so they are inert and never reported.
pub(in crate::series::index) fn index_loaded_series(
    postings: &mut Postings,
    series: &mut TimeSeries,
    key: &[u8],
) {
    // The series is stored under `key` now, whatever it was loaded under.
    if series.key.as_ref() != key {
        series.key = key.into();
    }
    // Retire the old id while `series` still carries it (and the labels it was indexed with).
    postings.remove_timeseries_for_key(series, key);
    series.id = loop {
        let id = next_timeseries_id();
        if !postings.has_id(id) {
            break id;
        }
    };
    postings.index_timeseries(series, key);
}

/// Index a series under the id it already carries, unless `key` is already indexed under that
/// id (then this is a no-op). An id owned by a different key is a collision, not a duplicate:
/// the series falls back to [`index_loaded_series`] and gets a fresh id rather than being left
/// unindexed or merged into the other series' postings. So does id `0` ("unassigned"), which no
/// generator mints but a corrupt RDB can carry.
pub(in crate::series::index) fn index_series_keep_id(
    postings: &mut Postings,
    series: &mut TimeSeries,
    key: &[u8],
) {
    if series.id == 0 {
        return index_loaded_series(postings, series, key);
    }
    match postings.get_key_by_id(series.id) {
        Some(owner) if owner.as_ref() == key => {
            if series.key.as_ref() != key {
                series.key = key.into();
            }
        }
        Some(_) => index_loaded_series(postings, series, key),
        None => {
            if series.key.as_ref() != key {
                series.key = key.into();
            }
            postings.index_timeseries(series, key);
        }
    }
}

/// Drops the index for a single database. Takes the db explicitly: the only caller is the
/// FLUSHDB handler, whose event context should not have its selected db mutated just to
/// communicate which database was flushed.
pub fn clear_timeseries_index(db: i32) {
    let map = TIMESERIES_INDEX.pin();
    if let Some(index) = map.get(&db) {
        drop_flushed_postings(vec![index.take_postings()]);
    }
    map.remove(&db);
}

/// Drops every database's index. Used for the `dbnum == -1` flush -- `FLUSHALL`, and the
/// implicit flush a replica performs on a full resync.
pub fn clear_all_timeseries_indexes() {
    let map = TIMESERIES_INDEX.pin();
    drop_flushed_postings(map.values().map(TimeSeriesIndex::take_postings).collect());
    map.clear();
}

/// Entries (series, hidden ones included, and terms) above which a flushed index is freed off
/// the main thread: freeing every posting list and key of a large index would stall the
/// server, `FLUSHALL ASYNC` included.
const FLUSH_DROP_INLINE_MAX_ENTRIES: usize = 8192;

/// Frees flushed indexes one at a time, so repeated flushes never start a thread each. Nothing
/// is refused (no queue limit): a queued index holds no more memory than it did before its
/// flush, and refusing it would free it on the main thread instead.
static FLUSH_DROP_EXECUTOR: BoundedExecutor =
    BoundedExecutor::new("ts-index-drop", one_worker, Capacity::Fixed(0));

fn one_worker() -> usize {
    1
}

fn frees_off_the_main_thread(flushed: &[Postings]) -> bool {
    let entries: usize = flushed.iter().map(Postings::retained_entries).sum();
    entries > FLUSH_DROP_INLINE_MAX_ENTRIES
}

/// Frees the contents taken out of flushed indexes (see [`TimeSeriesIndex::take_postings`]).
fn drop_flushed_postings(flushed: Vec<Postings>) {
    if frees_off_the_main_thread(&flushed) {
        // Refused only if the worker cannot start; the job, and `flushed`, are dropped here then.
        let _ = FLUSH_DROP_EXECUTOR.try_spawn(move || drop(flushed));
    }
}

pub fn swap_timeseries_index_dbs(from_db: i32, to_db: i32) {
    let guard = TIMESERIES_INDEX.guard();

    let first = get_timeseries_index_for_db(from_db, &guard);
    let second = get_timeseries_index_for_db(to_db, &guard);
    first.swap(second)
}

pub fn mark_series_for_removal(ctx: &Context, id: SeriesRef) {
    // mark the id for removal, signal to src_series to remove it
    let index = get_timeseries_index(ctx);
    index.mark_id_as_stale(id);
}

const BITMAP_SERIALIZATION_VERSION: u8 = 1;
pub fn serialize_bitmap(bitmap: &PostingsBitmap) -> Vec<u8> {
    let serialization_size = bitmap.get_serialized_size_in_bytes::<Portable>();
    let mut buffer = Vec::with_capacity(1 + serialization_size);
    buffer.push(BITMAP_SERIALIZATION_VERSION);
    let _ = bitmap.serialize_into_vec::<Portable>(&mut buffer);
    buffer
}

/// The bitmap [`serialize_bitmap`] wrote. An empty buffer is an empty bitmap: a protobuf field
/// left unset decodes to one. Anything else unreadable is an error, because treating it as empty
/// would silently undercount whatever the bitmap holds.
pub fn deserialize_bitmap(bitmap: &[u8]) -> ValkeyResult<PostingsBitmap> {
    let Some((&version, serialized)) = bitmap.split_first() else {
        return Ok(PostingsBitmap::default());
    };
    if version != BITMAP_SERIALIZATION_VERSION {
        return Err(ValkeyError::String(format!(
            "TSDB: unsupported postings bitmap serialization version: {version}"
        )));
    }
    PostingsBitmap::try_deserialize::<Portable>(serialized)
        .ok_or(ValkeyError::Str(error_consts::INVALID_POSTINGS_BITMAP))
}

#[cfg(test)]
mod bitmap_serialization_tests {
    use super::*;

    #[test]
    fn a_bitmap_round_trips() {
        let bitmap = PostingsBitmap::of(&[1, 2, 1 << 40]);
        assert_eq!(
            deserialize_bitmap(&serialize_bitmap(&bitmap)).unwrap(),
            bitmap
        );
    }

    #[test]
    fn an_empty_buffer_is_an_empty_bitmap() {
        assert_eq!(deserialize_bitmap(&[]).unwrap(), PostingsBitmap::default());
    }

    #[test]
    fn an_unreadable_bitmap_is_an_error() {
        let mut other_version = serialize_bitmap(&PostingsBitmap::of(&[1]));
        other_version[0] = BITMAP_SERIALIZATION_VERSION + 1;
        assert!(deserialize_bitmap(&other_version).is_err());

        let truncated = serialize_bitmap(&PostingsBitmap::of(&[1, 2, 3]));
        assert!(deserialize_bitmap(&truncated[..truncated.len() - 1]).is_err());
        assert!(deserialize_bitmap(&[BITMAP_SERIALIZATION_VERSION, 0xFF, 0xFF]).is_err());
    }
    PostingsBitmap::try_deserialize::<Portable>(&bitmap[1..]).unwrap_or_else(|| {
        log_warning("Invalid serialized postings bitmap");
        PostingsBitmap::default()
    })
}
