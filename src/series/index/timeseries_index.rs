use std::borrow::Cow;
#[cfg(test)]
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::memory::IndexCounts;
use super::posting_stats::{
    LabelCensus, LabelTotals, LabelValues, PostingsStats, StatsBuilder, new_pair_sketch,
    sketch_pair,
};
use super::postings::{Postings, PostingsBitmap};
use crate::common::acl::KeyAccess;
use crate::common::context::create_key_string;
use crate::common::sync::{read_lock, write_lock};
use crate::error_consts;
use crate::labels::SeriesLabel;
#[cfg(test)]
use crate::labels::filters::LabelFilter;
use crate::labels::filters::SeriesSelector;
use crate::series::index::{EMPTY_INDEX, IndexKey};
use crate::series::{SeriesRef, TimeSeries};
use std::ops::{Bound, Deref, DerefMut};
use std::sync::LazyLock;
use std::time::{Duration, Instant};
use valkey_module::{AclPermissions, Context, ValkeyError, ValkeyResult, ValkeyString};

/// A read-only guard for accessing Postings data.
/// This provides a safe, ergonomic way to read from Postings without allowing modification.
pub struct PostingsReadGuard<'a> {
    guard: RwLockReadGuard<'a, Postings>,
}

impl<'a> PostingsReadGuard<'a> {
    fn new(guard: RwLockReadGuard<'a, Postings>) -> Self {
        Self { guard }
    }
}

impl<'a> Deref for PostingsReadGuard<'a> {
    type Target = Postings;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

pub struct PostingsWriteGuard<'a> {
    guard: std::sync::RwLockWriteGuard<'a, Postings>,
}

impl<'a> PostingsWriteGuard<'a> {
    fn new(guard: std::sync::RwLockWriteGuard<'a, Postings>) -> Self {
        Self { guard }
    }
}

impl<'a> Deref for PostingsWriteGuard<'a> {
    type Target = Postings;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl<'a> DerefMut for PostingsWriteGuard<'a> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

/// Source of [`TimeSeriesIndex::generation`] values: global, so an index created to replace a
/// flushed one never repeats the generation of the index it replaces.
static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);

fn next_generation() -> u64 {
    NEXT_GENERATION.fetch_add(1, Ordering::Relaxed)
}

/// Label-index keys a statistics scan visits per postings-lock hold.
const STATS_BATCH_SIZE: usize = 512;

/// How many times [`TimeSeriesIndex::read_without_swap`] runs a read that `SWAPDB` keeps
/// exchanging the database under before it gives up. One swap during a read is rare; three
/// in a row is not a workload worth more attempts.
pub(super) const SWAP_RETRY_ATTEMPTS: usize = 3;

/// Longest a background scan waits between two batches for queued writers to take the postings
/// lock: far longer than a thread takes to wake, yet a steady stream of writers cannot stop the
/// scan.
const WRITER_WAIT_LIMIT: Duration = Duration::from_millis(1);

/// Who runs a label scan, which decides what it does between two postings-lock holds.
#[derive(Clone, Copy)]
pub enum LabelScan<'a> {
    /// A caller holding the module lock throughout. The main thread cannot be waiting for the
    /// postings lock meanwhile, and nobody can give up on the scan.
    Inline,
    /// A worker without the module lock. Between batches the scan stops once this says the
    /// requester has given up, and otherwise lets queued writers in.
    Background(&'a dyn Fn() -> bool),
}

pub struct TimeSeriesIndex {
    /// Lock it for writing through [`Self::write_inner`], which counts the writers waiting.
    pub(crate) inner: RwLock<Postings>,
    /// Writers waiting for `inner`. A hint for [`Self::let_writers_in`], so `Relaxed` throughout.
    writers_waiting: AtomicUsize,
    /// Changes whenever this index's contents are exchanged for another database's (`SWAPDB`).
    /// See [`Self::generation`].
    generation: AtomicU64,
}

impl Default for TimeSeriesIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for TimeSeriesIndex {
    fn clone(&self) -> Self {
        let inner = read_lock(&self.inner);
        let new_inner = inner.clone();
        Self::from_postings(new_inner)
    }
}
impl TimeSeriesIndex {
    /// The postings lock, for writing.
    pub(super) fn write_inner(&self) -> RwLockWriteGuard<'_, Postings> {
        self.writers_waiting.fetch_add(1, Ordering::Relaxed);
        let guard = write_lock(&self.inner);
        self.writers_waiting.fetch_sub(1, Ordering::Relaxed);
        guard
    }

    /// Waits, for at most `limit`, until no writer is queued for the postings lock. For a scan
    /// between two read holds, without the lock.
    ///
    /// Giving the lock back is not enough: `RwLock` is unfair, so a scan that asks again at once
    /// gets it before the writer it woke has run, and that writer (usually the main thread,
    /// creating a series) waits for the whole scan rather than one batch.
    fn let_writers_in(&self, limit: Duration) {
        if self.writers_waiting.load(Ordering::Relaxed) == 0 {
            return;
        }
        let started = Instant::now();
        while self.writers_waiting.load(Ordering::Relaxed) > 0 && started.elapsed() < limit {
            std::thread::yield_now();
        }
    }

    pub fn new() -> Self {
        Self::from_postings(Postings::default())
    }

    pub(crate) fn from_postings(postings: Postings) -> Self {
        TimeSeriesIndex {
            inner: RwLock::new(postings),
            writers_waiting: AtomicUsize::new(0),
            generation: AtomicU64::new(next_generation()),
        }
    }

    /// Identifies which database's contents this index holds. A scan that gives the postings
    /// lock back between holds compares it before and after: if it changed, a `SWAPDB` moved
    /// another database's postings in mid-scan, and the scan must be run again rather than
    /// return a mix of the two. A flushed database's index is emptied (see [`Self::take_postings`])
    /// and replaced by a new one, which has a generation of its own.
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// Empties the index and returns what it held, for retiring it (`FLUSHDB`, `FLUSHALL`).
    ///
    /// The index map frees a removed entry only once a whole batch of retired entries can be
    /// reclaimed, which a flush or two never fills: the removed index would keep every posting
    /// list of the flushed database. Taking the contents first leaves the map only an empty
    /// shell to hold. A scan still reading the shell sees the generation change, as after a
    /// swap.
    pub(super) fn take_postings(&self) -> Postings {
        if self.refuses_writes() {
            return Postings::default();
        }
        let mut inner = self.write_inner();
        let postings = std::mem::take(&mut *inner);
        self.generation.store(next_generation(), Ordering::SeqCst);
        postings
    }

    // swap the inner value with some other value
    // this is specifically to handle the `swapdb` event callback
    pub fn swap(&self, other: &Self) {
        // Swapping an index with itself is a no-op; proceeding would deadlock on the
        // second write_lock (SWAPDB of a db with itself is rejected by the server, but
        // don't rely on that here).
        if std::ptr::eq(self, other) || self.refuses_writes() || other.refuses_writes() {
            return;
        }
        // Acquire the two write locks in address order so concurrent swaps of the same
        // pair (in opposite argument order) cannot deadlock. `Postings::swap` is
        // symmetric, so lock order doesn't affect the result.
        let (first, second) = if std::ptr::from_ref(self).addr() < std::ptr::from_ref(other).addr()
        {
            (self, other)
        } else {
            (other, self)
        };
        let mut first_inner = first.write_inner();
        let mut second_inner = second.write_inner();
        first_inner.swap(&mut second_inner);
        // Under the write locks, so a scan's next hold cannot see the swapped postings with
        // the old generation.
        first.generation.store(next_generation(), Ordering::SeqCst);
        second.generation.store(next_generation(), Ordering::SeqCst);
    }

    /// Whether this is the [shared empty index](EMPTY_INDEX) reads of a database without an
    /// index see. Checked without creating it.
    pub(crate) fn is_shared_empty(&self) -> bool {
        LazyLock::get(&EMPTY_INDEX).is_some_and(|empty| std::ptr::eq(self, empty))
    }

    /// Refuses a change to the series this index holds if it is the shared empty index: every
    /// database without an index would see it. Only a writer that took its index from a read
    /// guard gets here, which is a bug, so a debug build panics.
    fn refuses_writes(&self) -> bool {
        let refused = self.is_shared_empty();
        debug_assert!(!refused, "a write reached the shared empty index");
        refused
    }

    pub fn index_timeseries(&self, ts: &TimeSeries, key: &[u8]) {
        debug_assert!(ts.id != 0);
        if self.refuses_writes() {
            return;
        }
        let mut inner = self.write_inner();
        inner.index_timeseries(ts, key);
    }

    /// Move `series` from `old_key` to `new_key` (RENAME). The `unlink` callback has usually
    /// retired `old_key` already, in which case only the insert is left to do.
    pub fn reindex_timeseries(&self, series: &TimeSeries, old_key: &[u8], new_key: &[u8]) {
        if self.refuses_writes() {
            return;
        }
        let mut inner = self.write_inner();
        inner.remove_timeseries_for_key(series, old_key);
        inner.index_timeseries(series, new_key);
    }

    pub fn remove_timeseries(&self, series: &TimeSeries) {
        if self.refuses_writes() {
            return;
        }
        let mut inner = self.write_inner();
        inner.remove_timeseries(series);
    }

    /// See [`Postings::remove_timeseries_for_key`].
    pub fn remove_timeseries_for_key(&self, series: &TimeSeries, key: &[u8]) -> bool {
        if self.refuses_writes() {
            return false;
        }
        let mut inner = self.write_inner();
        inner.remove_timeseries_for_key(series, key)
    }

    #[cfg(test)]
    pub fn has_id(&self, id: SeriesRef) -> bool {
        let inner = read_lock(&self.inner);
        inner.has_id(id)
    }

    pub fn get_postings(&'_ self) -> PostingsReadGuard<'_> {
        let guard = read_lock(&self.inner);
        PostingsReadGuard::new(guard)
    }

    /// Panics on the shared empty index, in every build: a guard can't be refused, and a write
    /// through it would show up in every database without an index.
    pub fn get_postings_mut(&'_ self) -> PostingsWriteGuard<'_> {
        assert!(
            !self.is_shared_empty(),
            "a write reached the shared empty index"
        );
        let guard = self.write_inner();
        PostingsWriteGuard::new(guard)
    }

    /// Every visible series carrying all of `labels` (it may carry others too). A series whose
    /// label set *is* `labels` is among them; telling it apart needs the candidates' full label
    /// sets, which the index does not keep.
    pub fn postings_by_labels<I>(&self, labels: I) -> PostingsBitmap
    where
        I: IntoIterator,
        I::Item: SeriesLabel,
    {
        let inner = read_lock(&self.inner);
        inner.postings_by_labels(labels)
    }

    /// The series matching `selector`. Production reads go through `label_querier` and the
    /// selector planner directly; this and the two lookups below serve tests.
    #[cfg(test)]
    pub fn postings_for_selector(&self, selector: &SeriesSelector) -> ValkeyResult<PostingsBitmap> {
        let inner = read_lock(&self.inner);
        Ok(inner.postings_for_selector(selector)?.into_owned())
    }

    #[cfg(test)]
    pub fn get_label_names(&self) -> BTreeSet<String> {
        let inner = read_lock(&self.inner);
        inner.get_label_names()
    }

    #[cfg(test)]
    pub fn get_label_values(&self, label_name: &str) -> Vec<String> {
        let inner = read_lock(&self.inner);
        inner.get_label_values(label_name)
    }

    /// Returns the series keys that match the given selectors.
    /// If `acl_permissions` is provided, it checks if the current user has the required permissions
    /// to access all the keys.
    ///
    /// ## Note
    /// If the user does not have permission to access all keys, an error is returned.
    /// Non-user clients (e.g., AOF client) bypass permission checks.
    ///
    /// Ids the postings still reference but that no longer map to a key are queued for the
    /// stale-id sweep (see `Postings::mark_ids_as_stale` in `postings/stale.rs`) and
    /// omitted from the result. That repair covers every matching id even when the call then
    /// fails the ACL check, so a caller without access still leaves the index healthier than it
    /// found it.
    pub fn keys_for_selectors(
        &self,
        ctx: &Context,
        filters: &[SeriesSelector],
        acl_permissions: Option<AclPermissions>,
    ) -> ValkeyResult<Vec<ValkeyString>> {
        let mut keys: Vec<ValkeyString> = Vec::new();
        let mut dangling_ids: Vec<SeriesRef> = Vec::new();
        let mut acl_denied = false;

        // The requested permission decides which "all keys" error a denied caller sees.
        let wants_write = acl_permissions.as_ref().is_some_and(|perms| {
            perms.intersects(
                AclPermissions::INSERT | AclPermissions::UPDATE | AclPermissions::DELETE,
            )
        });
        let access = match acl_permissions {
            Some(perms) => KeyAccess::new(ctx, perms),
            None => KeyAccess::unrestricted(),
        };

        // The read guard is confined to this block. Recording the dangling ids collected below
        // needs the *write* lock, and `RwLock` is not reentrant: asking for it while this thread
        // still held the read guard deadlocked the server -- and did so on the self-healing path,
        // which only runs once the index is already inconsistent.
        {
            let postings = read_lock(&self.inner);

            let ids = postings.postings_for_selectors(filters)?;
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            keys.reserve(ids.cardinality() as usize);

            for series_ref in ids.iter() {
                let Some(key) = postings.get_key_by_id(series_ref) else {
                    // The postings reference a series whose id -> key mapping is gone. Queue
                    // it for repair below; it cannot be returned to the caller either way.
                    dangling_ids.push(series_ref);
                    continue;
                };
                if acl_denied {
                    // The call fails either way; keep looking only for ids to repair.
                    continue;
                }
                let real_key = create_key_string(ctx, key.as_ref());
                if !access.allows(&real_key) {
                    acl_denied = true;
                    continue;
                }
                keys.push(real_key);
            }
        }

        if !dangling_ids.is_empty() {
            ctx.log_warning(&format!(
                "Index consistency: {} series ids have no key and were queued for removal.",
                dangling_ids.len()
            ));
            self.write_inner().mark_ids_as_stale(&dangling_ids);
        }

        if acl_denied {
            return Err(ValkeyError::Str(if wants_write {
                error_consts::ALL_KEYS_WRITE_PERMISSION_ERROR
            } else {
                error_consts::ALL_KEYS_READ_PERMISSION_ERROR
            }));
        }

        Ok(keys)
    }

    /// How many visible series match every one of `selectors`; `0` when there are none.
    pub fn get_cardinality_by_selectors(
        &self,
        selectors: &[SeriesSelector],
    ) -> ValkeyResult<usize> {
        let inner = read_lock(&self.inner);
        Ok(inner.postings_for_selectors(selectors)?.cardinality() as usize)
    }

    /// The series matching every one of `selectors` (AND-ed together), or `None` when `selectors`
    /// is empty and nothing is being restricted.
    ///
    /// For statistics, `None` means "the whole index", while
    /// `Some(empty)` means "a filter was applied and nothing matched".
    fn matching_postings(
        &self,
        selectors: &[SeriesSelector],
    ) -> ValkeyResult<Option<PostingsBitmap>> {
        if selectors.is_empty() {
            return Ok(None);
        }
        let inner = read_lock(&self.inner);
        Ok(Some(inner.postings_for_selectors(selectors)?.into_owned()))
    }

    /// Every label-value pair the series matching `selectors` carry, with how many of them carry
    /// each, from one scan with bounded postings-lock holds and no module lock required. A
    /// fan-out shard's statistics: the coordinator sums these and ranks the totals, which a
    /// shard's own top-N could not establish. Names and values come in index order.
    ///
    /// A [`LabelScan::Background`] scan whose requester gives up stops with
    /// [`FANOUT_REQUESTER_GAVE_UP`](error_consts::FANOUT_REQUESTER_GAVE_UP).
    pub fn label_census_by_selectors(
        &self,
        selectors: &[SeriesSelector],
        scan: LabelScan<'_>,
    ) -> ValkeyResult<LabelCensus> {
        self.read_without_swap(|| {
            let matching = self.matching_postings(selectors)?;
            self.collect_census(matching.as_ref(), scan)
        })
    }

    /// The distinct totals of the series matching `selectors`: series, label names and
    /// label-value pairs, with a sketch of the pairs when `with_sketch`. A `TS.LABELSTATS TOTALS`
    /// read: one scan like [`Self::label_census_by_selectors`], but nothing per value is kept,
    /// and it stops the same way once its requester gives up.
    pub fn label_totals_by_selectors(
        &self,
        selectors: &[SeriesSelector],
        with_sketch: bool,
        scan: LabelScan<'_>,
    ) -> ValkeyResult<LabelTotals> {
        // A retry after SWAPDB starts a fresh sketch: `collect_totals` builds it per attempt.
        self.read_without_swap(|| {
            let matching = self.matching_postings(selectors)?;
            self.collect_totals(matching.as_ref(), with_sketch, scan)
        })
    }

    /// Run `read`, a read that gives the postings lock back between holds, again if `SWAPDB`
    /// exchanged this index's contents while it ran (see [`Self::generation`]). Such a read
    /// resumes in the other database's postings, so it would return one database's entries up
    /// to that point and the other's after it.
    ///
    /// Every label scan and statistics read that releases the postings lock goes through
    /// here, so all of them answer the same way. `read` must do all of its work again, planning
    /// included: a bitmap planned against the old database cannot restrict the new one. After
    /// [`SWAP_RETRY_ATTEMPTS`] swapped attempts the read fails with
    /// [`error_consts::DATABASE_SWAPPED_DURING_READ`] rather than return mixed data; a fan-out
    /// reports that as retryable.
    pub(crate) fn read_without_swap<T>(
        &self,
        mut read: impl FnMut() -> ValkeyResult<T>,
    ) -> ValkeyResult<T> {
        for _ in 0..SWAP_RETRY_ATTEMPTS {
            let generation = self.generation();
            let result = read()?;
            if self.generation() == generation {
                return Ok(result);
            }
        }
        Err(ValkeyError::Str(error_consts::DATABASE_SWAPPED_DURING_READ))
    }

    /// Cardinality statistics over the whole index.
    ///
    /// `label` names the label whose values are broken out in `series_count_by_focus_label_value`
    /// (the metric name when `Some("")`; the list is `None` when `label` is), and `limit` bounds
    /// the length of each top-N list.
    pub fn stats(&self, label: Option<&str>, limit: usize) -> ValkeyResult<PostingsStats> {
        self.read_without_swap(|| self.collect_stats(None, label, limit, LabelScan::Inline))
    }

    /// [`TimeSeriesIndex::stats`], restricted to the series matching `filters` (AND-ed together).
    ///
    /// Every count reported is relative to the matching series alone — `series_count`,
    /// `label_count` and `total_label_value_pairs` included — so a label carried only by
    /// non-matching series does not appear at all. An empty `filters` slice matches everything and
    /// is equivalent to [`TimeSeriesIndex::stats`].
    #[cfg(test)]
    pub fn stats_filtered(
        &self,
        filters: &[LabelFilter],
        label: Option<&str>,
        limit: usize,
    ) -> ValkeyResult<PostingsStats> {
        if filters.is_empty() {
            return self.stats(label, limit);
        }
        self.read_without_swap(|| {
            let matching = {
                let inner = read_lock(&self.inner);
                inner.postings_for_label_filters(filters)?.into_owned()
            };
            self.collect_stats(Some(&matching), label, limit, LabelScan::Inline)
        })
    }

    /// [`TimeSeriesIndex::stats`], restricted to the series matching `selectors` (AND-ed
    /// together); an empty `selectors` slice matches everything. It stops like
    /// [`Self::label_census_by_selectors`] once its requester gives up.
    pub fn stats_by_selectors(
        &self,
        selectors: &[SeriesSelector],
        label: Option<&str>,
        limit: usize,
        scan: LabelScan<'_>,
    ) -> ValkeyResult<PostingsStats> {
        self.read_without_swap(|| {
            let matching = self.matching_postings(selectors)?;
            self.collect_stats(matching.as_ref(), label, limit, scan)
        })
    }

    /// [`TimeSeriesIndex::stats`] over a pre-resolved set of series, without the swap check, so
    /// tests can change the index between resolving the set and scanning.
    #[cfg(test)]
    fn stats_restricted(
        &self,
        matching: Option<&PostingsBitmap>,
        label: Option<&str>,
        limit: usize,
    ) -> PostingsStats {
        self.collect_stats(matching, label, limit, LabelScan::Inline)
            .expect("a scan that never expires cannot fail")
    }

    /// The shared body of the `stats` family. When `matching` is given, each posting list is
    /// counted through its intersection with that set.
    fn collect_stats(
        &self,
        matching: Option<&PostingsBitmap>,
        focus_label: Option<&str>,
        limit: usize,
        scan: LabelScan<'_>,
    ) -> ValkeyResult<PostingsStats> {
        let mut stats = StatsBuilder::new(focus_label, limit);
        if matching.is_some_and(PostingsBitmap::is_empty) {
            // A filter matched nothing, so there are no series, no labels and no label-value pairs
            // to report. Still report the (empty) focus-label list when one was asked for.
            return Ok(stats.finish(0));
        }
        let series_count = self.series_count_within(matching);
        // Label names may not contain `=`, so a name's keys sit together in the byte-ordered
        // label index, as the builder needs, and each `IndexKey` holds `name=value` already.
        self.scan_label_pairs(matching, scan, |name, value, key, count| {
            stats.add(name, value, key.as_str(), count);
        })?;
        Ok(stats.finish(series_count))
    }

    /// [`TimeSeriesIndex::label_census_by_selectors`] over a resolved set of series.
    fn collect_census(
        &self,
        matching: Option<&PostingsBitmap>,
        scan: LabelScan<'_>,
    ) -> ValkeyResult<LabelCensus> {
        if matching.is_some_and(PostingsBitmap::is_empty) {
            return Ok(LabelCensus::default());
        }
        let series_count = self.series_count_within(matching);
        let mut labels: Vec<LabelValues> = Vec::new();
        self.scan_label_pairs(matching, scan, |name, value, _, count| {
            let entry = (value.to_owned(), count);
            match labels.last_mut() {
                Some(label) if label.name == name => label.values.push(entry),
                _ => labels.push(LabelValues {
                    name: name.to_owned(),
                    values: vec![entry],
                }),
            }
        })?;
        Ok(LabelCensus {
            series_count,
            labels,
        })
    }

    /// [`TimeSeriesIndex::label_totals_by_selectors`] over a resolved set of series.
    fn collect_totals(
        &self,
        matching: Option<&PostingsBitmap>,
        with_sketch: bool,
        scan: LabelScan<'_>,
    ) -> ValkeyResult<LabelTotals> {
        let mut totals = LabelTotals {
            pairs: with_sketch.then(new_pair_sketch),
            ..Default::default()
        };
        if matching.is_some_and(PostingsBitmap::is_empty) {
            return Ok(totals);
        }
        totals.series_count = self.series_count_within(matching);
        self.scan_label_pairs(matching, scan, |name, _, key, _| {
            // Names arrive grouped (see `collect_stats`), so a new name is a new run.
            if totals.label_names.last().is_none_or(|last| last != name) {
                totals.label_names.push(name.to_owned());
            }
            totals.pair_count += 1;
            if let Some(sketch) = totals.pairs.as_mut() {
                sketch_pair(sketch, key.as_str());
            }
        })?;
        Ok(totals)
    }

    /// How many visible series `matching` holds, or the index when it is `None`. `matching` may
    /// have been resolved under an earlier hold: `all_postings` holds what is visible now, so
    /// this also drops a series deleted since.
    fn series_count_within(&self, matching: Option<&PostingsBitmap>) -> u64 {
        let inner = read_lock(&self.inner);
        match matching {
            Some(matching) => inner.all_postings.and_cardinality(matching),
            None => inner.count() as u64,
        }
    }

    /// Calls `visit(name, value, key, count)` for each label-index key, in key order, with the
    /// number of visible series (within `matching`, when given) it holds; keys holding none are
    /// skipped. Gives the postings lock back every [`STATS_BATCH_SIZE`] keys; what happens
    /// between two batches depends on `scan`. A finished scan is never refused.
    fn scan_label_pairs(
        &self,
        matching: Option<&PostingsBitmap>,
        scan: LabelScan<'_>,
        mut visit: impl FnMut(&str, &str, &IndexKey, u64),
    ) -> ValkeyResult<()> {
        let mut iterator = BatchIterator::new(self, STATS_BATCH_SIZE, matching);
        while !iterator.is_complete() {
            iterator.next_batch(|key, count| {
                if let Some((name, value)) = key.split() {
                    visit(name, value, key, count);
                }
            });
            if let LabelScan::Background(gave_up) = scan
                && !iterator.is_complete()
            {
                if gave_up() {
                    return Err(ValkeyError::Str(error_consts::FANOUT_REQUESTER_GAVE_UP));
                }
                self.let_writers_in(WRITER_WAIT_LIMIT);
            }
        }
        Ok(())
    }

    pub fn count(&self) -> usize {
        let inner = read_lock(&self.inner);
        inner.count()
    }

    /// `db`'s counts, read under one lock so they describe the same moment: the series a read
    /// may see ([`count`](Self::count)), every series in the index with hidden ones (a slot
    /// import's still in flight) included, and the terms in the label index, one per
    /// `label=value` pair including pairs whose only ids are stale and not yet swept. The last
    /// two are the counts `memory_usage` walks to, read in O(1).
    pub fn counts(&self, db: i32) -> IndexCounts {
        let inner = read_lock(&self.inner);
        IndexCounts {
            db,
            series: inner.count(),
            terms: inner.label_index.len(),
            indexed: inner.indexed_count(),
        }
    }

    /// Distinct `name=value` keys in the label index, including keys whose only ids are stale
    /// and not yet swept.
    #[cfg(test)]
    pub fn pair_count(&self) -> usize {
        let inner = read_lock(&self.inner);
        inner.label_index.len()
    }

    /// Whether this index holds no series at all. Not `count() == 0`: an import in progress may
    /// have hidden every series here, and dropping the index would lose them for good.
    pub fn is_empty(&self) -> bool {
        read_lock(&self.inner).holds_no_series()
    }

    pub fn with_postings<F, R, STATE>(&self, state: &mut STATE, f: F) -> R
    where
        F: FnOnce(&Postings, &mut STATE) -> R,
    {
        let inner = read_lock(&self.inner);
        f(&inner, state)
    }

    pub fn with_postings_mut<F, R, STATE>(&self, state: &mut STATE, f: F) -> R
    where
        F: FnOnce(&mut Postings, &mut STATE) -> R,
    {
        // See `get_postings_mut`.
        assert!(
            !self.is_shared_empty(),
            "a write reached the shared empty index"
        );
        let mut inner = self.write_inner();
        f(&mut inner, state)
    }

    /// Stale marking is a repair, and the shared empty index has nothing to repair: a read
    /// whose database lost its index mid-read (a flush, the unused-index trim) ends up here.
    pub fn mark_id_as_stale(&self, id: SeriesRef) {
        if self.is_shared_empty() {
            return;
        }
        let mut inner = self.write_inner();
        inner.mark_id_as_stale(id);
    }

    /// Marks `ids` stale and returns how many of them were indexed until now.
    pub fn mark_ids_as_stale(&self, ids: &[SeriesRef]) -> usize {
        if ids.is_empty() || self.is_shared_empty() {
            return 0;
        }
        let mut inner = self.write_inner();
        inner.mark_ids_as_stale(ids)
    }

    pub fn optimize_incremental(
        &self,
        start_prefix: Option<IndexKey>,
        count: usize,
    ) -> Option<IndexKey> {
        let mut inner = self.write_inner();
        inner.optimize_postings(start_prefix, count)
    }

    /// Optimizes every posting list in one pass, taking the write lock for at most `hold_budget`
    /// or `max_lists` lists at a time (at least one), whichever comes first, so queries and writes
    /// interleave. Returns `false` if `should_stop` ended the pass early.
    pub fn optimize_all(
        &self,
        max_lists: usize,
        hold_budget: Duration,
        should_stop: impl Fn() -> bool,
    ) -> bool {
        // A hold that may optimize no list would return the same cursor forever.
        let max_lists = max_lists.max(1);
        let mut cursor = None;
        loop {
            if should_stop() {
                return false;
            }
            cursor =
                self.write_inner()
                    .optimize_postings_within(cursor, max_lists, Some(hold_budget));
            if cursor.is_none() {
                return true;
            }
            std::thread::yield_now();
        }
    }
}

/// Walks the label index in batches, one postings-lock hold per batch, reporting each key with
/// the number of visible series it holds.
struct BatchIterator<'a> {
    index: &'a TimeSeriesIndex,
    /// When set, posting lists are counted through their intersection with this set rather than
    /// in full. See [`BatchIterator::new`].
    matching: Option<&'a PostingsBitmap>,
    cursor: Option<IndexKey>,
    batch_size: usize,
    is_finished: bool,
}

impl<'a> BatchIterator<'a> {
    /// With `matching`, each posting list is counted within that set only. It was resolved under
    /// an earlier lock hold, and an id may have been tombstoned, hidden or removed since, or
    /// published or revived after that. Each hold counts the ids of `matching` that are visible
    /// as of then, leaving `matching` itself as it was: not a point-in-time view, but one whose
    /// later holds are not narrowed by what an earlier hold could not see.
    fn new(
        index: &'a TimeSeriesIndex,
        batch_size: usize,
        matching: Option<&'a PostingsBitmap>,
    ) -> Self {
        Self {
            index,
            matching,
            cursor: None,
            batch_size: batch_size.max(1),
            is_finished: false,
        }
    }

    fn next_batch(&mut self, mut processor: impl FnMut(&IndexKey, u64)) {
        if self.is_finished {
            return;
        }

        let inner = read_lock(&self.index.inner);
        // A removed series has left the label bitmaps too, so the set needs narrowing only to
        // drop tombstoned and hidden ids, and only for this hold: either kind can become visible
        // again before the next one.
        let matching = self.matching.map(|matching| {
            if inner.masks_any_ids() {
                Cow::Owned(matching.and(&inner.all_postings))
            } else {
                Cow::Borrowed(matching)
            }
        });

        // Resume from the cursor key using an ordered range rather than a prefix scan (a full key
        // used as a prefix only matches itself and its extensions). The cursor key itself is
        // skipped below to guarantee forward progress.
        let range: (Bound<&IndexKey>, Bound<&IndexKey>) = match self.cursor.as_ref() {
            Some(k) => (Bound::Included(k), Bound::Unbounded),
            None => (Bound::Unbounded, Bound::Unbounded),
        };

        let mut processed = 0usize;
        let mut last: Option<&IndexKey> = None;
        for (key, bitmap) in inner.label_index.range::<IndexKey, _>(range) {
            if self.cursor.as_ref() == Some(key) {
                continue;
            }
            let count = match matching.as_deref() {
                Some(matching) => bitmap.and_cardinality(matching),
                None => inner.visible_cardinality(bitmap),
            };
            if count > 0 {
                processor(key, count);
            }
            processed += 1;
            last = Some(key);
            if processed == self.batch_size {
                break;
            }
        }

        // A batch that stops short of `batch_size` has reached the end of the index.
        if processed < self.batch_size {
            self.is_finished = true;
            self.cursor = None;
        } else {
            self.cursor = last.cloned();
        }
    }

    fn is_complete(&self) -> bool {
        self.is_finished
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::series::index::PostingStat;
    use ahash::AHashMap;

    /// Series 1 and 2 share both labels, and each has a key.
    fn two_series_two_labels() -> TimeSeriesIndex {
        let index = TimeSeriesIndex::new();
        {
            let mut postings = index.get_postings_mut();
            for id in [1, 2] {
                postings.add_posting_for_label_value(id, "a", "x");
                postings.add_posting_for_label_value(id, "b", "x");
                postings
                    .id_to_key
                    .insert(id, format!("key{id}").into_bytes().into_boxed_slice());
            }
        }
        index
    }

    fn first_series_slots() -> range_set_blaze::RangeSetBlaze<u16> {
        range_set_blaze::RangeSetBlaze::from_iter([crate::fanout::calculate_hash_slot(b"key1")])
    }

    fn hide_first_series(index: &TimeSeriesIndex) {
        assert_eq!(
            index
                .get_postings_mut()
                .hide_indexed_keys_in_slots(&first_series_slots()),
            1
        );
    }

    fn publish_first_series(index: &TimeSeriesIndex) {
        assert_eq!(
            index
                .get_postings_mut()
                .publish_hidden_in_slots(&first_series_slots()),
            1
        );
    }

    fn pair_count(stats: &PostingsStats, pair: &str) -> u64 {
        stats
            .series_count_by_label_value_pairs
            .iter()
            .find(|stat| stat.name == pair)
            .map_or(0, |stat| stat.count)
    }

    fn matching_all(index: &TimeSeriesIndex) -> PostingsBitmap {
        let postings = index.get_postings();
        postings.all_postings.clone()
    }

    #[test]
    fn filtered_stats_leave_out_a_series_hidden_after_the_filter_resolved() {
        let index = two_series_two_labels();
        let matching = matching_all(&index);
        hide_first_series(&index);

        let stats = index.stats_restricted(Some(&matching), Some("a"), 10);
        assert_eq!(stats.series_count, 1);
        assert_eq!(pair_count(&stats, "a=x"), 1);
    }

    #[test]
    fn filtered_stats_leave_out_a_series_marked_stale_after_the_filter_resolved() {
        let index = two_series_two_labels();
        let matching = matching_all(&index);
        index.mark_id_as_stale(1);

        let stats = index.stats_restricted(Some(&matching), Some("a"), 10);
        assert_eq!(stats.series_count, 1);
        assert_eq!(pair_count(&stats, "a=x"), 1);
    }

    #[test]
    fn filtered_stats_do_not_count_a_series_removed_after_the_filter_resolved() {
        let index = two_series_two_labels();
        let matching = matching_all(&index);
        let mut removed = TimeSeries::new();
        removed.id = 1;
        removed.labels = crate::labels::MetricName::new(&[
            crate::labels::Label::new("a", "x"),
            crate::labels::Label::new("b", "x"),
        ]);
        index.remove_timeseries(&removed);

        let stats = index.stats_restricted(Some(&matching), Some("a"), 10);
        assert_eq!(stats.series_count, 1);
    }

    #[test]
    fn a_restricted_scan_applies_visibility_at_each_lock_hold() {
        let index = two_series_two_labels();
        let matching = matching_all(&index);
        let mut iterator = BatchIterator::new(&index, 1, Some(&matching));

        let mut counts = Vec::new();
        iterator.next_batch(|_, count| counts.push(count));
        hide_first_series(&index);
        iterator.next_batch(|_, count| counts.push(count));
        assert_eq!(counts, [2, 1], "the second hold sees the series hidden");
    }

    /// Visibility is applied per hold, not accumulated: a series an earlier hold saw hidden counts
    /// again once its import publishes it.
    #[test]
    fn a_restricted_scan_counts_a_series_published_after_an_earlier_hold_hid_it() {
        let index = two_series_two_labels();
        let matching = matching_all(&index);
        let mut iterator = BatchIterator::new(&index, 1, Some(&matching));

        let mut counts = Vec::new();
        hide_first_series(&index);
        iterator.next_batch(|_, count| counts.push(count));
        publish_first_series(&index);
        iterator.next_batch(|_, count| counts.push(count));
        assert_eq!(counts, [1, 2], "the second hold sees the series published");
    }

    /// Likewise for a stale mark that re-indexing the series revokes.
    #[test]
    fn a_restricted_scan_counts_a_series_revived_after_an_earlier_hold_saw_it_stale() {
        let index = two_series_two_labels();
        let matching = matching_all(&index);
        let mut iterator = BatchIterator::new(&index, 1, Some(&matching));

        let mut counts = Vec::new();
        index.mark_id_as_stale(1);
        iterator.next_batch(|_, count| counts.push(count));
        let mut revived = TimeSeries::new();
        revived.id = 1;
        revived.labels = crate::labels::MetricName::new(&[
            crate::labels::Label::new("a", "x"),
            crate::labels::Label::new("b", "x"),
        ]);
        index.get_postings_mut().index_timeseries(&revived, b"key1");
        iterator.next_batch(|_, count| counts.push(count));
        assert_eq!(
            counts,
            [1, 2],
            "the second hold sees the series alive again"
        );
    }

    fn index_with_posting(id: SeriesRef, label: &str, value: &str) -> TimeSeriesIndex {
        let index = TimeSeriesIndex::new();
        {
            let mut postings = index.get_postings_mut();
            postings.add_posting_for_label_value(id, label, value);
            postings
                .id_to_key
                .insert(id, format!("key{id}").into_bytes().into_boxed_slice());
        }
        index
    }

    /// The census a shard ships and the stats a standalone read ranks see the same series and
    /// terms: both apply the filter and leave out tombstoned ids.
    #[test]
    fn census_and_stats_share_the_filter_and_stale_id_mask() {
        let index = index_with_posting(1, "host", "a");
        {
            let mut postings = index.get_postings_mut();
            postings.add_posting_for_label_value(1, "scope", "yes");
            postings.add_posting_for_label_value(2, "host", "b");
            postings
                .id_to_key
                .insert(2, b"key2".to_vec().into_boxed_slice());
            postings.add_posting_for_label_value(2, "scope", "no");
            postings.add_posting_for_label_value(2, "hidden", "private");
            postings.add_posting_for_label_value(3, "host", "stale");
            postings.mark_id_as_stale(3);
        }
        for (selector, expected) in [
            (None, (2, 3, 5)),
            (Some("scope=yes"), (1, 2, 2)),
            (Some("scope=missing"), (0, 0, 0)),
        ] {
            let selectors: Vec<_> = selector
                .map(|s| SeriesSelector::parse(s).unwrap())
                .into_iter()
                .collect();
            let stats = index
                .stats_by_selectors(&selectors, Some("host"), 10, LabelScan::Inline)
                .unwrap();
            assert_eq!(
                (
                    stats.series_count,
                    stats.label_count,
                    stats.total_label_value_pairs
                ),
                expected
            );
            let census = index
                .label_census_by_selectors(&selectors, LabelScan::Inline)
                .unwrap();
            let pairs: usize = census.labels.iter().map(|label| label.values.len()).sum();
            assert_eq!((census.series_count, census.labels.len(), pairs), expected);
        }

        let census = index
            .label_census_by_selectors(
                &[SeriesSelector::parse("scope=yes").unwrap()],
                LabelScan::Inline,
            )
            .unwrap();
        let census: Vec<_> = census
            .labels
            .iter()
            .map(|label| (label.name.as_str(), label.values.clone()))
            .collect();
        assert_eq!(
            census,
            [
                ("host", vec![("a".to_string(), 1)]),
                ("scope", vec![("yes".to_string(), 1)]),
            ]
        );
    }

    #[test]
    fn a_statistics_read_restarts_after_swapdb() {
        let index = index_with_posting(1, "host", "a");
        let other = index_with_posting(2, "host", "b");
        let mut attempts = 0;
        let stats = index
            .read_without_swap(|| {
                let stats = index.stats(Some("host"), 10)?;
                attempts += 1;
                if attempts == 1 {
                    index.swap(&other);
                }
                Ok(stats)
            })
            .unwrap();
        assert_eq!(attempts, 2);
        assert_eq!(
            stats.series_count_by_focus_label_value.unwrap()[0].name,
            "b"
        );
    }

    #[test]
    fn repeated_swapdb_fails_a_statistics_read_instead_of_returning_mixed_data() {
        let index = index_with_posting(1, "host", "a");
        let other = index_with_posting(2, "host", "b");
        let mut attempts = 0;
        let result = index.read_without_swap(|| {
            attempts += 1;
            index.swap(&other);
            Ok(())
        });
        assert_eq!(attempts, 3);
        // The fan-out classifies this text as a retryable failure, so it must not drift.
        let Err(ValkeyError::Str(message)) = result else {
            panic!("expected the swapped-database error, got {result:?}");
        };
        assert_eq!(message, error_consts::DATABASE_SWAPPED_DURING_READ);
    }

    fn names_and_counts(stats: &[PostingStat]) -> Vec<(String, u64)> {
        stats
            .iter()
            .map(|stat| (stat.name.clone(), stat.count))
            .collect()
    }

    /// Label names chosen so their `name=` key prefixes sort differently from the names
    /// themselves (`a.b=` < `a=` < `ab=` as bytes, `a` < `a.b` < `ab` as strings), and one
    /// name with more values than a scan batch holds, so its run spans several holds.
    fn label_name_fixture() -> (TimeSeriesIndex, AHashMap<String, u64>) {
        let index = TimeSeriesIndex::new();
        let mut expected: AHashMap<String, u64> = AHashMap::new();
        {
            let mut postings = index.get_postings_mut();
            for id in 1..=1200u64 {
                let mut labels = vec![
                    ("__name__".to_string(), format!("m{}", id % 7)),
                    ("wide".to_string(), format!("v{id}")),
                ];
                if id % 2 == 0 {
                    labels.push(("a".to_string(), format!("{}", id % 5)));
                }
                if id % 3 == 0 {
                    labels.push(("a.b".to_string(), format!("{}", id % 4)));
                }
                if id % 5 == 0 {
                    labels.push(("ab".to_string(), "x".to_string()));
                }
                for (name, value) in labels {
                    postings.add_posting_for_label_value(id, &name, &value);
                    *expected.entry(name).or_default() += 1;
                }
                postings
                    .id_to_key
                    .insert(id, format!("key{id}").into_bytes().into_boxed_slice());
            }
        }
        (index, expected)
    }

    #[test]
    fn label_name_counts_sum_each_run_across_batches() {
        let (index, expected) = label_name_fixture();
        let stats = index.stats(None, usize::MAX).unwrap();

        let mut model: Vec<(String, u64)> = expected.into_iter().collect();
        model.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        assert_eq!(names_and_counts(&stats.series_count_by_label_name), model);
        assert_eq!(stats.label_count, model.len());
        assert_eq!(stats.series_count, 1200);

        // A smaller limit keeps a prefix of the full ranking.
        let top = index.stats(None, 3).unwrap();
        assert_eq!(
            names_and_counts(&top.series_count_by_label_name),
            model[..3]
        );
    }

    /// Once the fan-out requester has given up, a census or totals scan stops after the batch
    /// in hand instead of reading the rest of the index.
    #[test]
    fn label_scans_stop_between_batches_once_expired() {
        let (index, _) = label_name_fixture();
        let asked = std::cell::Cell::new(0);
        let expired = || {
            asked.set(asked.get() + 1);
            true
        };
        let gave_up = |err: ValkeyError| matches!(err, ValkeyError::Str(msg) if msg == error_consts::FANOUT_REQUESTER_GAVE_UP);

        let err = index
            .label_census_by_selectors(&[], LabelScan::Background(&expired))
            .err();
        assert!(err.is_some_and(gave_up), "census was not abandoned");
        assert_eq!(asked.get(), 1, "census read past its first batch");

        asked.set(0);
        let err = index
            .label_totals_by_selectors(&[], true, LabelScan::Background(&expired))
            .err();
        assert!(err.is_some_and(gave_up), "totals were not abandoned");
        assert_eq!(asked.get(), 1, "totals read past their first batch");

        asked.set(0);
        let err = index
            .stats_by_selectors(&[], None, 10, LabelScan::Background(&expired))
            .err();
        assert!(err.is_some_and(gave_up), "stats were not abandoned");
        assert_eq!(asked.get(), 1, "stats read past their first batch");
    }

    /// Queues a writer behind a read hold, as a scan batch would, and returns once it waits.
    fn queue_writer<'s>(
        scope: &'s std::thread::Scope<'s, '_>,
        index: &'s TimeSeriesIndex,
    ) -> std::thread::ScopedJoinHandle<'s, ()> {
        let writer = scope.spawn(|| {
            index
                .get_postings_mut()
                .add_posting_for_label_value(99, "late", "x");
        });
        while index.writers_waiting.load(Ordering::Relaxed) == 0 {
            std::thread::yield_now();
        }
        writer
    }

    #[test]
    fn a_background_scan_lets_a_queued_writer_in_before_its_next_batch() {
        let index = two_series_two_labels();
        std::thread::scope(|scope| {
            let hold = index.get_postings();
            queue_writer(scope, &index);
            drop(hold);
            index.let_writers_in(Duration::from_secs(30));
            // The writer had the lock before this read could ask for it again.
            assert_eq!(index.pair_count(), 3);
        });
        assert_eq!(index.writers_waiting.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_scan_stops_waiting_for_a_writer_that_cannot_get_in() {
        let index = two_series_two_labels();
        std::thread::scope(|scope| {
            let hold = index.get_postings();
            queue_writer(scope, &index);
            // `hold` keeps the writer out: only the limit ends the wait.
            index.let_writers_in(Duration::from_millis(1));
            assert_eq!(index.writers_waiting.load(Ordering::Relaxed), 1);
            drop(hold);
        });
        assert_eq!(index.pair_count(), 3);
    }

    /// `SWAPDB` locks two indexes, and a scan of either must let it in.
    #[test]
    fn a_swap_counts_as_a_queued_writer_of_the_index_it_waits_for() {
        let (a, b) = (two_series_two_labels(), TimeSeriesIndex::new());
        for scanned in [&a, &b] {
            std::thread::scope(|scope| {
                let hold = scanned.get_postings();
                scope.spawn(|| a.swap(&b));
                let started = Instant::now();
                while scanned.writers_waiting.load(Ordering::Relaxed) == 0
                    && started.elapsed() < Duration::from_secs(10)
                {
                    std::thread::yield_now();
                }
                let waiting = scanned.writers_waiting.load(Ordering::Relaxed);
                drop(hold);
                assert_eq!(waiting, 1);
            });
            assert_eq!(scanned.writers_waiting.load(Ordering::Relaxed), 0);
        }
    }

    /// A name whose values span several scan batches is still one census entry.
    #[test]
    fn census_lists_each_name_once_across_batches() {
        let (index, expected) = label_name_fixture();
        let census = index
            .label_census_by_selectors(&[], LabelScan::Inline)
            .unwrap();
        assert_eq!(census.series_count, 1200);

        let mut names = AHashMap::new();
        for label in &census.labels {
            let series: u64 = label.values.iter().map(|(_, count)| count).sum();
            assert!(
                names.insert(label.name.clone(), series).is_none(),
                "{} listed twice",
                label.name
            );
        }
        assert_eq!(names, expected);
        assert_eq!(
            census
                .labels
                .iter()
                .find(|l| l.name == "wide")
                .unwrap()
                .values
                .len(),
            1200
        );
    }

    #[test]
    fn focus_list_follows_the_label_argument() {
        let (index, _) = label_name_fixture();

        let without = index.stats(None, 5).unwrap();
        assert!(without.series_count_by_focus_label_value.is_none());

        let metric = index.stats(Some(""), 5).unwrap();
        assert_eq!(
            metric.series_count_by_focus_label_value.as_deref(),
            Some(metric.series_count_by_metric_name.as_slice())
        );
        assert_eq!(metric.series_count_by_metric_name.len(), 5);

        let ab = index.stats(Some("a.b"), 10).unwrap();
        assert_eq!(
            names_and_counts(&ab.series_count_by_focus_label_value.unwrap()),
            [
                ("0".to_string(), 100),
                ("1".to_string(), 100),
                ("2".to_string(), 100),
                ("3".to_string(), 100)
            ]
        );

        let missing = index.stats(Some("missing"), 10).unwrap();
        assert_eq!(missing.series_count_by_focus_label_value, Some(Vec::new()));

        let none_matched = index
            .stats_by_selectors(
                &[SeriesSelector::parse("ab=nope").unwrap()],
                None,
                10,
                LabelScan::Inline,
            )
            .unwrap();
        assert!(none_matched.series_count_by_focus_label_value.is_none());
        assert_eq!(none_matched.series_count, 0);
    }

    #[test]
    fn a_batch_iterator_finishes_on_a_short_batch() {
        let index = two_series_two_labels();
        let mut iterator = BatchIterator::new(&index, 3, None);
        let mut keys = Vec::new();
        iterator.next_batch(|key, _| keys.push(key.as_str().to_owned()));
        assert!(iterator.is_complete(), "two keys fit in one batch of three");
        assert_eq!(keys, ["a=x", "b=x"]);

        let mut iterator = BatchIterator::new(&index, 0, None);
        let mut batches = 0;
        while !iterator.is_complete() {
            iterator.next_batch(|_, _| {});
            batches += 1;
            assert!(batches <= 3, "a zero batch size still makes progress");
        }
    }

    #[test]
    fn optimize_all_with_a_zero_list_budget_still_finishes() {
        let index = two_series_two_labels();
        let holds = std::cell::Cell::new(0);
        let finished = index.optimize_all(0, Duration::from_secs(1), || {
            holds.set(holds.get() + 1);
            assert!(holds.get() <= 10, "the pass made no progress");
            false
        });
        assert!(finished);
    }

    #[test]
    fn test_swap_with_self_is_noop() {
        // SWAPDB with from_db == to_db resolves to the same index twice; without the
        // identity guard this deadlocks on the second write lock.
        let index = index_with_posting(1, "host", "a");
        index.swap(&index);
        assert!(
            index
                .get_postings()
                .postings_for_label_value("host", "a")
                .contains(1)
        );
    }

    #[test]
    fn test_swap_exchanges_contents_in_both_argument_orders() {
        let a = index_with_posting(1, "host", "a");
        let b = index_with_posting(2, "host", "b");

        // Exercises both lock-acquisition orders (a<b and b<a by address).
        a.swap(&b);
        assert!(
            a.get_postings()
                .postings_for_label_value("host", "b")
                .contains(2)
        );
        assert!(
            b.get_postings()
                .postings_for_label_value("host", "a")
                .contains(1)
        );

        b.swap(&a);
        assert!(
            a.get_postings()
                .postings_for_label_value("host", "a")
                .contains(1)
        );
        assert!(
            b.get_postings()
                .postings_for_label_value("host", "b")
                .contains(2)
        );
    }
}
