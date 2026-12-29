//! Heap accounting for the label index.
//!
//! The index is module-global state, not a value hanging off any key, so it is invisible to
//! `MEMORY USAGE` and to `TS.INFO memoryUsage` — both of which only ever see one series. On a
//! high-cardinality keyspace the term dictionary and its posting bitmaps are frequently the
//! larger half of the module's footprint, so capacity planning from the per-key numbers alone
//! understates the module by an unbounded factor. [`index_memory_usage`] is what the module's
//! `INFO` section reports.
//!
//! Byte buffers report their lengths, and so do the posting lists short enough to be arrays
//! (`PostingList`). The roaring bitmaps report their container payload, and
//! [`bitmap_heap_size`] adds the structure around it from CRoaring's layout: per container it
//! costs more than the payload on a sparse posting list. The two structures that cannot be
//! asked — the adaptive radix tree holding the term dictionary and the `BTreeMap` holding the
//! forward map — contribute their entries' bytes without their internal node overhead, which
//! reads low, while a bitmap estimate can read high or low (see `roaring64_structure_bytes`):
//! the totals are estimates, not bounds. `INFO` and its docs say so.
//!
//! A walk is O(terms), so `INFO`, which runs on the main thread, does not walk: it reports the
//! last measurement ([`measured_index_memory`]). Every walk of a database records one; the
//! `measure_index_memory` task walks every database off the main thread on a schedule, and
//! `TS._DEBUG INDEXMEMORY` walks on demand.

use super::index_key::IndexKey;
use super::postings::{KeyType, Postings, PostingsBitmap, key_allocation_bytes};
use super::{TIMESERIES_INDEX, TimeSeriesIndex};
use crate::common::sync::lock;
use crate::series::SeriesRef;
use std::collections::BTreeMap;
use std::mem::size_of;
use std::ops::Bound;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// A breakdown of the label index's heap footprint, in bytes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct IndexMemory {
    /// Databases holding an index.
    pub db_count: usize,
    /// Terms in the dictionary: one per `label=value` pair.
    pub term_count: usize,
    /// Series in the forward map.
    pub series_count: usize,
    /// The term dictionary's keys.
    pub terms_bytes: usize,
    /// The per-term posting lists: the ids of a short one, and of a bitmap its container
    /// payload plus the structure around it.
    pub postings_bytes: usize,
    /// The `SeriesRef -> key` forward map.
    pub id_to_key_bytes: usize,
    /// `all_postings` and the stale-id tombstone set.
    pub bookkeeping_bytes: usize,
}

impl IndexMemory {
    pub fn total_bytes(&self) -> usize {
        self.terms_bytes + self.postings_bytes + self.id_to_key_bytes + self.bookkeeping_bytes
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.db_count += other.db_count;
        self.term_count += other.term_count;
        self.series_count += other.series_count;
        self.terms_bytes += other.terms_bytes;
        self.postings_bytes += other.postings_bytes;
        self.id_to_key_bytes += other.id_to_key_bytes;
        self.bookkeeping_bytes += other.bookkeeping_bytes;
    }
}

/// Bytes `bitmap` occupies: its containers' payload plus the structure CRoaring keeps around
/// them (see `roaring64_structure_bytes`).
///
/// `statistics()` walks the containers rather than the values, so this is proportional to
/// `cardinality / 65536`, not to the cardinality itself.
pub(super) fn bitmap_heap_size(bitmap: &PostingsBitmap) -> usize {
    let stats = bitmap.statistics();
    let payload = stats.n_bytes_array_containers
        + stats.n_bytes_run_containers
        + stats.n_bytes_bitset_containers;
    payload as usize + roaring64_structure_bytes(stats.n_containers as usize)
}

/// What [`bitmap_heap_size`] would say of a run-optimized bitmap of `ids` (ascending, no
/// repeats), without building it.
pub(super) fn bitmap_heap_size_of_ids(ids: &[SeriesRef]) -> usize {
    let (mut containers, mut payload) = (0, 0);
    for chunk in ids.chunk_by(|a, b| a >> 16 == b >> 16) {
        let runs = chunk.chunk_by(|a, b| a + 1 == *b).count();
        containers += 1;
        // An array of 16-bit values, or a run count and (start, length) pairs.
        payload += (2 * chunk.len()).min(2 + 4 * runs);
    }
    payload + roaring64_structure_bytes(containers)
}

// CRoaring's 64-bit bitmap (croaring-sys 5.5) keeps the high 48 bits of each value in an
// adaptive radix tree whose leaves name a container. Every allocation goes through croaring's
// allocator hook (`roaring_alloc.rs`), which prefixes it with its size.
const ROARING_ALLOC_HEADER: usize = 8;
/// `roaring64_bitmap_t`, allocated even when empty.
const ROARING_BITMAP_BYTES: usize = 224 + ROARING_ALLOC_HEADER;
/// The container struct, plus the header of its separately allocated payload.
const ROARING_CONTAINER_BYTES: usize = 16 + 2 * ROARING_ALLOC_HEADER;
/// One ART leaf per container, in a pool (as are its `containers[]` slot and typecode).
const ROARING_LEAF_BYTES: usize = 16;
/// ART inner nodes: (most children, bytes). A pool is allocated for each type the tree has
/// grown through, and an outgrown node's pool is kept.
const ROARING_NODES: [(usize, usize); 4] = [(4, 48), (16, 152), (48, 656), (256, 2056)];

/// Capacity CRoaring grows a pool to for `n` entries: 2, doubling below 1024, then by a quarter.
fn roaring_pool_capacity(n: usize) -> usize {
    let mut capacity = 2;
    while capacity < n {
        capacity = if capacity < 1024 {
            capacity * 2
        } else {
            capacity * 5 / 4
        };
    }
    capacity
}

/// Heap bytes of a 64-bit roaring bitmap's structure, excluding container payload, for one
/// holding `containers` containers.
///
/// Counted from CRoaring's growth rules. Against an allocator that counts bytes it is exact
/// for array containers in trees of up to 256 containers whose ids share their high bytes (one
/// inner level); a bitset container's aligned payload costs 24 bytes more. Not counted: the
/// allocator's size classes (about a fifth more on a sparse index), slots freed by removals and
/// not yet reused, array capacity beyond the cardinality (`shrink_to_fit` in the optimizer trims
/// it), and the extra levels that ids of several epochs add.
///
/// Pools are counted at the capacity growth leaves them. The optimizer's `shrink_to_fit` trims
/// them to size, so a list it has just visited reads high (by up to ~40 % on the sparse shapes
/// measured). A list removals have emptied reads low until the optimizer reaches it, by as much
/// as the removals freed in the estimate but not yet in the heap: no bound holds there.
/// `statistics()` cannot tell these states apart. `INFO ts_index_roaring_bytes` is CRoaring's
/// exact heap, process-wide.
///
/// The structure is what separates a dense posting list from a scattered one of the same
/// cardinality: 40 series spread over 14 containers cost ~1.6 KiB, packed into one ~0.4 KiB.
fn roaring64_structure_bytes(containers: usize) -> usize {
    if containers == 0 {
        return ROARING_BITMAP_BYTES;
    }
    let pool = |entries: usize, bytes: usize| entries * bytes + ROARING_ALLOC_HEADER;
    let slots = roaring_pool_capacity(containers);
    let mut total = ROARING_BITMAP_BYTES
        + pool(slots, 8)
        + pool(slots, 1)
        + pool(slots, ROARING_LEAF_BYTES)
        + containers * ROARING_CONTAINER_BYTES;
    if containers > 1 {
        // One inner node holds the leaves, past 256 containers one node256 per 256 (the node
        // above those is not counted). Growing through the smaller types left their pools.
        for &(children, bytes) in &ROARING_NODES {
            let nodes = if children == 256 {
                containers.div_ceil(256)
            } else {
                1
            };
            total += pool(roaring_pool_capacity(nodes), bytes);
            if containers <= children {
                break;
            }
        }
    }
    total
}

/// The longest one slice of a walk holds the postings read lock. The walk releases the lock
/// between slices, so an index writer queued behind it waits at most about this long rather
/// than for a walk of the whole term dictionary.
const WALK_SLICE: Duration = Duration::from_micros(250);

/// Entries visited between clock reads. Also the fewest a phase visits per slice, so every
/// slice makes progress however slow the clock says it was.
const CLOCK_CHECK_INTERVAL: usize = 64;

/// Where a sliced walk resumes once the lock is taken again. Each cursor names the last entry
/// already counted, so the walk resumes strictly after it: the entry may have been removed
/// while the lock was released, and the ordered range still lands on its successor.
#[derive(Debug, Clone, PartialEq, Eq)]
enum WalkCursor {
    Terms(Option<IndexKey>),
    Series(Option<SeriesRef>),
    Bookkeeping,
    Done,
}

impl Default for WalkCursor {
    fn default() -> Self {
        WalkCursor::Terms(None)
    }
}

fn after<K>(cursor: Option<K>) -> (Bound<K>, Bound<K>) {
    (
        cursor.map_or(Bound::Unbounded, Bound::Excluded),
        Bound::Unbounded,
    )
}

/// Entries [`key_sharing_counts`] reads per hold of the postings read lock. At about 17 ns an
/// entry that is some 140 µs, inside the bound the memory walk keeps ([`WALK_SLICE`]).
const KEY_SHARING_BATCH: usize = 8192;

/// How many of `db`'s directory entries there are, and how many share their key allocation
/// with another owner (the series). `TS._DEBUG KEYSHARING` reports it.
///
/// Walks the directory in batches, releasing the postings lock between them, so an index
/// writer off the GIL waits for one batch at most (see [`TimeSeriesIndex::memory_usage`]). Like
/// that walk it is not a snapshot: entries added or removed meanwhile are counted only if
/// they fall after the cursor.
pub fn key_sharing_counts(db: i32) -> (usize, usize) {
    let index = super::read_db_index(db);
    let (mut indexed, mut shared) = (0, 0);
    let mut last = None;
    loop {
        let postings = index.get_postings();
        let mut batch = 0;
        for (&id, key) in postings
            .id_to_key
            .range(after(last))
            .take(KEY_SHARING_BATCH)
        {
            shared += usize::from(std::sync::Arc::strong_count(key) > 1);
            last = Some(id);
            batch += 1;
        }
        indexed += batch;
        if batch < KEY_SHARING_BATCH {
            return (indexed, shared);
        }
    }
}

/// Whether `series` and its directory entry in `db` hold the very same key allocation.
pub fn series_shares_key(db: i32, series: &crate::series::TimeSeries) -> bool {
    let index = super::read_db_index(db);
    let postings = index.get_postings();
    postings
        .get_key_by_id(series.id)
        .is_some_and(|owner| std::sync::Arc::ptr_eq(owner, &series.key))
}

/// Heap bytes of a key name's allocation that only the directory holds. One the series shares
/// is the series' to report (`TimeSeries::memory_usage`, i.e. `MEMORY USAGE`): counting it here
/// too would report one allocation twice.
///
/// A second owner is always the series: nothing else may hold a directory entry's handle (the
/// invariant on [`KeyType`]).
fn unshared_key_bytes(key: &KeyType) -> usize {
    if std::sync::Arc::strong_count(key) > 1 {
        0
    } else {
        key_allocation_bytes(key)
    }
}

impl Postings {
    /// Adds what it can of this index body's footprint to `memory` before `deadline`, starting
    /// at `cursor`, and returns where to resume. Callers hold the postings read lock for the
    /// call and release it between calls.
    fn memory_usage_slice(
        &self,
        mut cursor: WalkCursor,
        memory: &mut IndexMemory,
        deadline: Instant,
    ) -> WalkCursor {
        let out_of_time = |visited: usize| {
            visited.is_multiple_of(CLOCK_CHECK_INTERVAL) && Instant::now() >= deadline
        };

        loop {
            cursor = match cursor {
                WalkCursor::Terms(last) => {
                    let mut visited = 0;
                    for (key, list) in self.label_index.range::<IndexKey, _>(after(last)) {
                        memory.term_count += 1;
                        // `+ 1`: `IndexKey::len` excludes the NUL sentinel the radix tree needs.
                        memory.terms_bytes += size_of::<IndexKey>() + key.len() + 1;
                        memory.postings_bytes += list.heap_size();
                        visited += 1;
                        if out_of_time(visited) {
                            return WalkCursor::Terms(Some(key.clone()));
                        }
                    }
                    WalkCursor::Series(None)
                }
                WalkCursor::Series(last) => {
                    let mut visited = 0;
                    for (&id, key) in self.id_to_key.range(after(last)) {
                        memory.series_count += 1;
                        memory.id_to_key_bytes +=
                            size_of::<SeriesRef>() + size_of::<KeyType>() + unshared_key_bytes(key);
                        visited += 1;
                        if out_of_time(visited) {
                            return WalkCursor::Series(Some(id));
                        }
                    }
                    WalkCursor::Bookkeeping
                }
                // Proportional to the id range / 65536, not to the series count: one step.
                WalkCursor::Bookkeeping => {
                    memory.bookkeeping_bytes = bitmap_heap_size(&self.all_postings)
                        + self.stale_ids.heap_size()
                        + self.hidden_ids.heap_size();
                    WalkCursor::Done
                }
                WalkCursor::Done => return WalkCursor::Done,
            };
        }
    }
}

impl TimeSeriesIndex {
    /// This database's index footprint.
    ///
    /// The walk takes the postings read lock in slices of at most [`WALK_SLICE`], releasing it
    /// in between so index writers wait at most one slice for it. Most writers run on the main
    /// thread holding the GIL; the tombstone drain (`tasks::stale_ids`) and the posting-list
    /// optimizer (`tasks::optimize_indices`) take the write lock on their own threads without
    /// it. No yield is needed between slices: `std`'s current `RwLock` implementations (futex and
    /// queue) refuse a new read lock while a writer is queued, so re-taking it straight away
    /// parks behind the writer. `std` documents its policy as unspecified, so this rests on the
    /// implementation, not a guarantee.
    ///
    /// Called with the GIL held (`INFO`), slicing still matters only for those off-GIL writers:
    /// a main-thread writer cannot be queued on the lock while the walk holds the GIL.
    ///
    /// Off the GIL, the figures are not a snapshot: series indexed or removed while the lock is
    /// released are counted if they fall after the cursor and missed if they fall before it,
    /// so the total is within the churn of the walk's duration. That is the right trade for
    /// capacity figures, whose consumers care about the magnitude.
    pub fn memory_usage(&self) -> IndexMemory {
        let mut memory = IndexMemory {
            db_count: 1,
            ..Default::default()
        };
        let mut cursor = WalkCursor::default();
        while cursor != WalkCursor::Done {
            let deadline = Instant::now() + WALK_SLICE;
            cursor = self.with_postings(&mut memory, |postings, memory| {
                postings.memory_usage_slice(cursor, memory, deadline)
            });
        }
        memory
    }
}

/// The last walk of each database's index, for `INFO`.
struct MeasuredMemory {
    /// By database: the index's generation when the walk began, and what the walk found. A
    /// flush replaces the index and a `SWAPDB` changes its generation, so a measurement whose
    /// generation is no longer the index's describes other contents and is not reported.
    by_db: BTreeMap<i32, (u64, IndexMemory)>,
    /// Unix seconds when the last walk of every database finished; 0 before the first.
    measured_at: u64,
}

static MEASURED: Mutex<MeasuredMemory> = Mutex::new(MeasuredMemory {
    by_db: BTreeMap::new(),
    measured_at: 0,
});

/// Walks `index` (database `db`'s) and records the result for `INFO`.
fn measure(db: i32, index: &TimeSeriesIndex) -> IndexMemory {
    let generation = index.generation();
    let memory = index.memory_usage();
    record(db, generation, memory);
    memory
}

/// Records a walk of `db`'s index begun at `generation`, unless the database has moved on to
/// other contents since (a flush or `SWAPDB` during the walk): a walk of those may already have
/// recorded, and this late one would replace it with figures `INFO` no longer reports. Checked
/// under the lock, so it cannot land between another walk's check and its insert.
fn record(db: i32, generation: u64, memory: IndexMemory) {
    let mut measured = lock(&MEASURED);
    if still_measures(db, generation) {
        measured.by_db.insert(db, (generation, memory));
    }
}

fn now_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// The footprint of `db`'s index; all zeroes, `db_count` included, if it has none. Looks the
/// index up rather than going through `get_db_index`, which would create an empty one.
pub fn db_index_memory_usage(db: i32) -> IndexMemory {
    TIMESERIES_INDEX
        .pin()
        .get(&db)
        .map(|index| measure(db, index))
        .unwrap_or_default()
}

/// The footprint of each database's index, by database number, in no particular order. Records
/// each database's measurement for `INFO`, and forgets those of databases that no longer hold
/// an index.
pub fn index_memory_by_db() -> Vec<(i32, IndexMemory)> {
    let map = TIMESERIES_INDEX.pin();
    let by_db = map
        .iter()
        .map(|(&db, index)| (db, measure(db, index)))
        .collect();
    let mut measured = lock(&MEASURED);
    measured.by_db.retain(|db, _| map.contains_key(db));
    measured.measured_at = now_seconds();
    by_db
}

/// The last measurement of each database's index, as [`measured_index_memory`] reads it.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MeasuredIndexMemory {
    /// By database number, the databases whose measurement still describes their index.
    pub by_db: BTreeMap<i32, IndexMemory>,
    /// Unix seconds when the last walk of every database finished; 0 before the first.
    pub measured_at: u64,
}

impl MeasuredIndexMemory {
    /// Every database's figures, summed.
    pub fn total(&self) -> IndexMemory {
        let mut total = IndexMemory::default();
        for &memory in self.by_db.values() {
            total.merge(memory);
        }
        total
    }
}

/// The last measured footprint of each database's index, and when the last walk of every
/// database finished. Walks nothing: O(databases).
///
/// A database is listed only while it holds the index its measurement walked: one flushed or
/// swapped since is left out until it is measured again, and one that gained an index since
/// its last measurement waits for its first.
pub fn measured_index_memory() -> MeasuredIndexMemory {
    let measured = lock(&MEASURED);
    let by_db = measured
        .by_db
        .iter()
        .filter(|&(&db, &(generation, _))| still_measures(db, generation))
        .map(|(&db, &(_, memory))| (db, memory))
        .collect();
    MeasuredIndexMemory {
        by_db,
        measured_at: measured.measured_at,
    }
}

/// Whether `db` still holds the index a measurement taken at `generation` walked.
fn still_measures(db: i32, generation: u64) -> bool {
    TIMESERIES_INDEX
        .pin()
        .get(&db)
        .is_some_and(|index| index.generation() == generation)
}

/// One database's index sizes, read in O(1) under one lock ([`TimeSeriesIndex::counts`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexCounts {
    pub db: i32,
    /// Series a read may see ([`TimeSeriesIndex::count`]): hidden ones, a slot import's still in
    /// flight, are left out.
    pub series: usize,
    /// Terms in the dictionary, including pairs whose only series are stale and not yet swept.
    pub terms: usize,
    /// Every series in the index, hidden ones included.
    pub indexed: usize,
}

/// [`IndexCounts`] for every database holding an index, by database number. Takes each
/// database's postings read lock once, briefly; walks nothing.
pub fn index_counts_by_db() -> Vec<IndexCounts> {
    let mut counts: Vec<_> = TIMESERIES_INDEX
        .pin()
        .iter()
        .map(|(&db, index)| index.counts(db))
        .collect();
    counts.sort_unstable_by_key(|counts| counts.db);
    counts
}

/// The footprint of every database's index, summed. Records each database's measurement for
/// `INFO`, and forgets those of databases that no longer hold an index.
pub fn index_memory_usage() -> IndexMemory {
    let mut total = IndexMemory::default();
    for (_, memory) in index_memory_by_db() {
        total.merge(memory);
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::labels::{Label, MetricName};
    use crate::series::TimeSeries;
    use crate::series::index::KEY_HEADER_BYTES;

    /// `containers` array containers of `per_container` values each, in consecutive 64 Ki blocks
    /// of one epoch (the shape a single process's ids take).
    fn spread_bitmap(containers: u64, per_container: u64) -> PostingsBitmap {
        const EPOCH: u64 = 0xA5_B4C3 << 40;
        let mut bitmap = PostingsBitmap::new();
        for block in 0..containers {
            for i in 0..per_container {
                bitmap.add(EPOCH + block * 65536 + i * 7);
            }
        }
        bitmap
    }

    #[test]
    fn bitmap_heap_size_matches_counted_allocations() {
        // Bytes a counting global allocator saw CRoaring allocate (croaring 2.9 / croaring-sys
        // 5.5, exact-capacity arrays as after `shrink_to_fit`), by containers and values each.
        // The steps at 5 and 17 containers are the ART growing into node16 and node48.
        let measured = [
            (0, 0, 232),
            (1, 1, 340),
            (1, 40, 418),
            (2, 1, 478),
            (4, 3, 612),
            (5, 1, 1042),
            (8, 9, 1272),
            (16, 40, 2864),
            (17, 1, 3370),
            (64, 3, 10144),
        ];
        for (containers, per_container, bytes) in measured {
            let bitmap = spread_bitmap(containers, per_container);
            assert_eq!(
                bitmap_heap_size(&bitmap),
                bytes,
                "{containers} containers of {per_container}"
            );
        }
    }

    #[test]
    fn a_scattered_posting_list_costs_more_than_a_packed_one() {
        // The same 40 ids, packed into one container or spread over 14: the payload is equal,
        // so only the structure tells them apart.
        let packed = spread_bitmap(1, 40);
        let mut scattered = PostingsBitmap::new();
        for i in 0..40u64 {
            scattered.add((0xA5_B4C3 << 40) + (i % 14) * 65536 + i);
        }
        assert_eq!(packed.cardinality(), scattered.cardinality());
        assert_eq!(scattered.statistics().n_containers, 14);
        assert!(
            bitmap_heap_size(&scattered) > 3 * bitmap_heap_size(&packed),
            "{} vs {}",
            bitmap_heap_size(&scattered),
            bitmap_heap_size(&packed)
        );
    }

    /// An index body of `n` series, each with a shared and a unique label: `n + 1` terms.
    fn postings(n: u64) -> Postings {
        let mut postings = Postings::default();
        for id in 1..=n {
            let mut series = TimeSeries::new();
            series.id = id;
            let unique = format!("s{id}");
            series.labels =
                MetricName::new(&[Label::new("env", "prod"), Label::new("uniq", &unique)]);
            postings.index_timeseries(&series, format!("key:{id}").as_bytes());
        }
        postings
    }

    /// Walks `postings` to completion, returning the footprint and how many slices it took.
    fn walk(postings: &Postings, slice: Duration) -> (IndexMemory, usize) {
        let mut memory = IndexMemory::default();
        let mut cursor = WalkCursor::default();
        let mut slices = 0;
        while cursor != WalkCursor::Done {
            cursor = postings.memory_usage_slice(cursor, &mut memory, Instant::now() + slice);
            slices += 1;
        }
        (memory, slices)
    }

    #[test]
    fn key_sharing_counts_cover_every_batch() {
        // Its own db: the index map is process-global. Two full batches and a partial one;
        // every third entry is one only the directory owns.
        use crate::series::index::{clear_timeseries_index, get_db_index};
        const DB: i32 = 93;
        let total = 2 * KEY_SHARING_BATCH + 5;
        let mut series: Vec<TimeSeries> = Vec::with_capacity(total);
        {
            let index = get_db_index(DB);
            let mut postings = index.get_postings_mut();
            for i in 0..total {
                let mut ts = TimeSeries::new();
                ts.id = i as u64 + 1;
                if i % 3 != 0 {
                    ts.key = format!("key:{i}").into_bytes().into();
                }
                postings.index_timeseries(&ts, format!("key:{i}").as_bytes());
                series.push(ts);
            }
        }
        let unshared = total.div_ceil(3);
        assert_eq!(key_sharing_counts(DB), (total, total - unshared));

        // An exact multiple of the batch ends on an empty one.
        {
            let index = get_db_index(DB);
            let mut postings = index.get_postings_mut();
            for ts in series.drain(2 * KEY_SHARING_BATCH..) {
                postings.remove_timeseries(&ts);
            }
        }
        assert_eq!(key_sharing_counts(DB).0, 2 * KEY_SHARING_BATCH);
        assert_eq!(key_sharing_counts(94), (0, 0), "a db with no index");
        clear_timeseries_index(DB);
    }

    #[test]
    fn a_shared_key_name_is_counted_by_the_series_alone() {
        let mut series = TimeSeries::new();
        series.id = 1;
        series.labels = MetricName::new(&[Label::new("env", "prod")]);

        // The directory holds its own copy of the name: it is the directory's to count.
        let mut unshared = Postings::default();
        unshared.index_timeseries(&series, b"a-series-key");
        let (own_copy, _) = walk(&unshared, Duration::from_secs(3600));

        // The series holds the name and the directory shares it: the series reports it.
        series.key = b"a-series-key"[..].into();
        let mut shared = Postings::default();
        shared.index_timeseries(&series, b"a-series-key");
        let (shared_copy, _) = walk(&shared, Duration::from_secs(3600));

        // The whole allocation: the name and the reference counts that lead it.
        let allocation = KEY_HEADER_BYTES + b"a-series-key".len();
        assert_eq!(
            own_copy.id_to_key_bytes,
            size_of::<SeriesRef>() + size_of::<KeyType>() + allocation
        );
        assert_eq!(
            shared_copy.id_to_key_bytes,
            size_of::<SeriesRef>() + size_of::<KeyType>()
        );
        // And the series reports exactly what the index stopped reporting.
        let unnamed = TimeSeries {
            key: KeyType::default(),
            ..series.clone()
        };
        assert_eq!(series.memory_usage() - unnamed.memory_usage(), allocation);
    }

    #[test]
    fn sliced_walk_matches_a_single_pass() {
        let postings = postings(500);
        let (whole, one) = walk(&postings, Duration::from_secs(3600));
        // A deadline that has already passed stops every phase at its first clock check.
        let (sliced, many) = walk(&postings, Duration::ZERO);

        assert_eq!(one, 1);
        assert!(many > 10, "took {many} slices");
        assert_eq!(sliced, whole);
        assert_eq!(whole.series_count, 500);
        assert_eq!(whole.term_count, 501);
        assert!(whole.postings_bytes > 0 && whole.bookkeeping_bytes > 0);
    }

    #[test]
    fn resumes_strictly_after_the_cursor_present_or_not() {
        let postings = postings(200);
        // Ids 1..=200 are present. A cursor counts strictly after itself whether its entry is
        // still there (50) or has since been removed (1000, and the absent term below).
        for (last, expected) in [(50, 150), (1000, 0)] {
            let mut memory = IndexMemory::default();
            let cursor = postings.memory_usage_slice(
                WalkCursor::Series(Some(last)),
                &mut memory,
                Instant::now() + Duration::from_secs(3600),
            );
            assert_eq!(cursor, WalkCursor::Done);
            assert_eq!(memory.series_count, expected, "after {last}");
        }

        let mut memory = IndexMemory::default();
        // A term no series has, sorting between `env=prod` and the `uniq` terms.
        let absent = IndexKey::for_label_value("lost", "x");
        postings.memory_usage_slice(
            WalkCursor::Terms(Some(absent)),
            &mut memory,
            Instant::now() + Duration::from_secs(3600),
        );
        assert_eq!(memory.term_count, 200, "the 200 `uniq` values");
    }

    #[test]
    // The task tests clear the whole index map.
    #[serial_test::serial]
    fn a_measurement_counts_only_while_its_index_stands() {
        use crate::series::index::{clear_timeseries_index, get_db_index};
        // Database numbers no other test touches: the index map is process-global.
        const DB: i32 = 0x1d_e5;
        const OTHER: i32 = 0x1d_e6;
        let measured = |db| lock(&MEASURED).by_db.get(&db).copied();

        for db in [DB, OTHER] {
            let mut series = TimeSeries::new();
            series.id = 1;
            series.labels = MetricName::new(&[Label::new("env", "prod")]);
            get_db_index(db).index_timeseries(&series, b"k");
        }
        let walked = db_index_memory_usage(DB);
        let (generation, memory) = measured(DB).expect("recorded");
        assert_eq!(memory, walked);
        assert!(still_measures(DB, generation));
        assert_eq!(measured_index_memory().by_db.get(&DB), Some(&walked));

        // A swap moves other contents in under a new generation.
        get_db_index(DB).swap(&get_db_index(OTHER));
        assert!(!still_measures(DB, generation));
        assert!(!measured_index_memory().by_db.contains_key(&DB));

        // So does a flush, which drops the index altogether.
        let (generation, _) = {
            db_index_memory_usage(DB);
            measured(DB).unwrap()
        };
        clear_timeseries_index(DB);
        assert!(!still_measures(DB, generation));

        // A database written to again after a flush holds a new index, which goes unlisted
        // (`INFO` reads `bytes=0`) until it is measured.
        let mut series = TimeSeries::new();
        series.id = 2;
        series.labels = MetricName::new(&[Label::new("env", "prod")]);
        get_db_index(DB).index_timeseries(&series, b"k2");
        assert!(!measured_index_memory().by_db.contains_key(&DB));
        let walked = db_index_memory_usage(DB);
        assert_eq!(measured_index_memory().by_db.get(&DB), Some(&walked));

        clear_timeseries_index(DB);
        clear_timeseries_index(OTHER);
    }

    #[test]
    #[serial_test::serial]
    fn a_walk_that_outlives_its_index_does_not_replace_a_newer_measurement() {
        use crate::series::index::{clear_timeseries_index, get_db_index};
        const DB: i32 = 0x1d_e7;
        const OTHER: i32 = 0x1d_e8;
        let index_one = |db| {
            let mut series = TimeSeries::new();
            series.id = 1;
            series.labels = MetricName::new(&[Label::new("env", "prod")]);
            get_db_index(db).index_timeseries(&series, b"k");
        };
        index_one(DB);
        index_one(OTHER);

        // A background walk begins on the index as it stands.
        let late = get_db_index(DB).generation();
        // A SWAPDB lands mid-walk, and an on-demand walk of the new contents records first.
        get_db_index(DB).swap(&get_db_index(OTHER));
        let newer = db_index_memory_usage(DB);
        assert!(newer.series_count > 0);
        // The late walk finishes: it must not replace the newer measurement.
        record(DB, late, IndexMemory::default());
        let (generation, memory) = lock(&MEASURED).by_db.get(&DB).copied().unwrap();
        assert_eq!(memory, newer);
        assert!(still_measures(DB, generation));

        clear_timeseries_index(DB);
        clear_timeseries_index(OTHER);
    }

    #[test]
    fn db_without_an_index_reports_zero_and_creates_none() {
        // A database number no other test touches: the index map is process-global.
        const DB: i32 = 0x1d_e3;
        assert_eq!(db_index_memory_usage(DB), IndexMemory::default());
        assert!(TIMESERIES_INDEX.pin().get(&DB).is_none());
    }
}
