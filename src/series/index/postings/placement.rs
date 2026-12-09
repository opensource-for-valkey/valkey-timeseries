//! Placement of new series ids next to the series they share a group label with.
//!
//! A roaring container covers one chunk of 2^16 ids, and a posting list pays for every chunk it
//! touches. Ids handed out in arrival order keep a pod's list in one chunk only while the pod's
//! series arrive together. A slot import (or a `RESTORE` copy) delivers them in hash order, and
//! the list then touches up to one chunk per series.
//!
//! Placement keeps a list packed whatever the arrival order. One label per db is the **group
//! label**; each of its values owns an **extent**, a run of ids reserved for the group, and a
//! new series takes the next id of its group's extent. A full extent is followed by one twice
//! its size. Series without the group label share an extent of their own.
//!
//! The group label is chosen by a **census** of the label index ([`Census`]), due once the index
//! has doubled since the last one. Until the first census there is no group label and ids come
//! one at a time, as they did before.
//!
//! A census walks every term, so it is kept off the create path once the index is large: a
//! create that finds one due runs it inline only while the label index holds at most
//! [`INLINE_CENSUS_MAX_TERMS`] terms. Past that it only flags the db, and a background task
//! walks the index in short write-lock holds ([`Postings::census_step`]), while creates go on
//! placing ids by the last census. A census also drops the extents of groups that no longer
//! have a series; the walk stamps the live ones as it passes them, and a sweep of the extent
//! map, in short holds too ([`Postings::sweep_extents`]), drops the rest.
//!
//! Placement state is saved with the index ([`Placement::encode`], the last field of the body
//! in [`super::serialization`]), so a group goes on filling its extent after a restart or a
//! full sync. Dropping it cost every group that grew afterwards a first extent of its own per
//! restart: a container, and the extent's ids, for as little as one series. A load that
//! builds the index key by key has no body to read it from, and rebuilds it from the index
//! instead when the load ends ([`Postings::rebuild_placement`]).

use super::serialization::{DecodeResult, check_declared_count, read_count};
use super::{IndexKey, Postings};
use crate::common::constants::METRIC_NAME_LABEL;
use crate::common::encoding::{
    try_read_byte_slice, try_read_u8, try_read_uvarint, write_byte_slice, write_u8, write_uvarint,
};
use crate::labels::MetricName;
use crate::series::SeriesRef;
use crate::series::index::key_buffer::KeyBuffer;
use indexmap::IndexMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant;

/// A label qualifies as group label when its values hold this many series on average...
const MIN_MEAN_GROUP: u64 = 8;
/// ...and no more than this: a larger group fills whole chunks wherever its ids are.
const MAX_MEAN_GROUP: u64 = 16 * 1024;
/// Smallest first extent of a group.
pub(in crate::series::index) const MIN_EXTENT: u32 = 8;
/// Largest extent: one roaring chunk.
pub(in crate::series::index) const MAX_EXTENT: u32 = 1 << 16;
/// Ids reserved at a time for series without the group label.
const SHARED_EXTENT: u32 = 1024;
/// Mints before a db's first census. Below this a census sees too little to choose from.
pub(in crate::series::index) const CENSUS_MIN_MINTS: u64 = 1024;
/// Largest label index a create walks for a due census itself, about 0.3 ms at ~140 ns a term.
/// Past it the census runs in the background ([`Postings::census_step`]). Small enough that
/// the first censuses of a filling db, which decide its group label early, still run at once.
pub(in crate::series::index) const INLINE_CENSUS_MAX_TERMS: usize = 2048;
/// How many terms a census step, or extents a sweep step, reads between checks of its deadline.
const CENSUS_DEADLINE_CHECK_EVERY: usize = 32;
/// Bucket `b` counts terms of up to `2^b` series; larger terms share the last.
const SIZE_BUCKETS: usize = 17;

/// What a census decided for one db.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::series::index) struct LocalityChoice {
    pub label: Box<str>,
    /// A group's first extent: the median group size, rounded up to a power of two.
    pub first_extent: u32,
}

#[derive(Default)]
struct LabelTally {
    values: u64,
    series: u64,
    sizes: [u64; SIZE_BUCKETS],
}

impl LabelTally {
    fn add(&mut self, cardinality: u64) {
        self.values += 1;
        self.series += cardinality;
        let bucket = cardinality.next_power_of_two().trailing_zeros() as usize;
        self.sizes[bucket.min(SIZE_BUCKETS - 1)] += 1;
    }

    /// The median term size, rounded up to a power of two.
    fn median_size(&self) -> u32 {
        let mut seen = 0;
        for (bucket, &count) in self.sizes.iter().enumerate() {
            seen += count;
            if seen * 2 > self.values {
                return 1 << bucket;
            }
        }
        MAX_EXTENT
    }

    fn qualifies(&self, total_series: u64) -> bool {
        let mean = self.series / self.values.max(1);
        (MIN_MEAN_GROUP..=MAX_MEAN_GROUP).contains(&mean) && self.series * 2 > total_series
    }
}

/// One pass over a db's label index, fed one term at a time in key order.
pub(in crate::series::index) struct Census {
    total_series: u64,
    forced: Option<Box<str>>,
    current: Option<(Box<str>, LabelTally)>,
    best: Option<(Box<str>, LabelTally)>,
}

impl Census {
    /// `forced` is `ts-index-locality-label` when set: the census then only measures it.
    pub(in crate::series::index) fn new(total_series: u64, forced: Option<&str>) -> Self {
        Census {
            total_series,
            forced: forced.map(Into::into),
            current: None,
            best: None,
        }
    }

    /// `label` is the name half of a term's key, `cardinality` its posting list's.
    pub(in crate::series::index) fn observe(&mut self, label: &str, cardinality: u64) {
        if cardinality == 0 {
            return;
        }
        if self
            .current
            .as_ref()
            .is_none_or(|(name, _)| name.as_ref() != label)
        {
            self.close_label();
            self.current = Some((label.into(), LabelTally::default()));
        }
        if let Some((_, tally)) = self.current.as_mut() {
            tally.add(cardinality);
        }
    }

    /// The label whose terms just ended: keep it if it beats the best so far.
    fn close_label(&mut self) {
        let Some((name, tally)) = self.current.take() else {
            return;
        };
        let wins = match self.forced.as_deref() {
            Some(forced) => name.as_ref() == forced,
            // The metric name cuts across every group and determines no other label, so
            // packing by it packs nothing else.
            None => {
                name.as_ref() != METRIC_NAME_LABEL
                    && tally.qualifies(self.total_series)
                    && self
                        .best
                        .as_ref()
                        .is_none_or(|(_, best)| tally.values > best.values)
            }
        };
        if wins {
            self.best = Some((name, tally));
        }
    }

    /// The series count the census was taken against.
    fn total_series(&self) -> u64 {
        self.total_series
    }

    pub(in crate::series::index) fn finish(mut self) -> Option<LocalityChoice> {
        self.close_label();
        let (label, tally) = self.best?;
        Some(LocalityChoice {
            label,
            first_extent: tally.median_size().clamp(MIN_EXTENT, MAX_EXTENT),
        })
    }
}

/// Cheapest encoded group extent: a one-byte zero-length group value and three one-byte varints.
const MIN_EXTENT_BYTES: usize = 4;

/// A run of ids reserved for one group: `next..end` are still free.
#[derive(Clone, Copy, Debug, Default)]
struct Extent {
    next: SeriesRef,
    end: SeriesRef,
    size: u32,
    /// The census epoch that last saw the group alive: the walk stamps it, and so does every
    /// mint. A census keeps only the extents stamped with its own epoch. Not persisted.
    seen: u32,
}

/// Bookkeeping aside: `seen` says nothing about which ids an extent holds.
impl PartialEq for Extent {
    fn eq(&self, other: &Self) -> bool {
        (self.next, self.end, self.size) == (other.next, other.end, other.size)
    }
}

impl Eq for Extent {}

impl Extent {
    const fn new(next: SeriesRef, end: SeriesRef, size: u32) -> Self {
        Extent {
            next,
            end,
            size,
            seen: 0,
        }
    }

    /// Start as a delta from `prev` (the extent written before this one), free ids left, size.
    fn encode(&self, buf: &mut Vec<u8>, prev: SeriesRef) {
        write_uvarint(buf, self.next - prev);
        write_uvarint(buf, self.end - self.next);
        write_uvarint(buf, self.size as u64);
    }

    /// Mirrors [`Extent::encode`]. An extent holds no more free ids than its size, and none is
    /// larger than a chunk: a payload cannot make an extent claim more ids than a real one.
    fn decode(buf: &mut &[u8], prev: SeriesRef) -> DecodeResult<Self> {
        let mut read = || try_read_uvarint(buf).map_err(|e| e.to_string());
        let (delta, free, size) = (read()?, read()?, read()?);
        if size > MAX_EXTENT as u64 || free > size {
            return Err(format!(
                "placement extent of size {size} with {free} free ids"
            ));
        }
        let next = prev
            .checked_add(delta)
            .ok_or_else(|| "placement extent start overflow".to_string())?;
        let end = next
            .checked_add(free)
            .ok_or_else(|| "placement extent end overflow".to_string())?;
        // Id 0 means "unassigned" and is never issued, so an extent that has reserved ids
        // starts above it. Only the shared extent before its first mint is all zero.
        if size > 0 && next == 0 {
            return Err(format!("placement extent of size {size} starts at id 0"));
        }
        Ok(Extent::new(next, end, size as u32))
    }

    /// The last id this extent has reserved, if it has reserved any.
    fn last_reserved(&self) -> Option<SeriesRef> {
        (self.size > 0).then(|| self.end - 1)
    }

    /// The next free id, from a new run of `size` ids when this one is used up.
    fn take(&mut self, size: u32, reserve: &mut dyn FnMut(u32) -> SeriesRef) -> SeriesRef {
        if self.next == self.end {
            self.next = reserve(size);
            self.end = self.next + size as SeriesRef;
            self.size = size;
        }
        let id = self.next;
        self.next += 1;
        id
    }
}

/// How ids are minted for one call.
pub(in crate::series::index) struct PlacementConfig<'a> {
    /// `ts-index-id-placement`. Off: every id is the next one, as before placement.
    pub enabled: bool,
    /// `ts-index-locality-label`, when set.
    pub forced_label: Option<&'a str>,
}

fn write_optional_str(buf: &mut Vec<u8>, value: Option<&str>) {
    write_u8(buf, value.is_some() as u8);
    if let Some(value) = value {
        write_byte_slice(buf, value.as_bytes());
    }
}

fn read_str(buf: &mut &[u8], what: &str) -> DecodeResult<Box<str>> {
    let bytes = try_read_byte_slice(buf).map_err(|e| e.to_string())?;
    // Label names and values are `str`s in the index, so the writer never emits anything else.
    std::str::from_utf8(bytes)
        .map(Into::into)
        .map_err(|_| format!("{what} is not valid UTF-8"))
}

fn read_optional_str(buf: &mut &[u8], what: &str) -> DecodeResult<Option<Box<str>>> {
    match try_read_u8(buf).map_err(|e| e.to_string())? {
        0 => Ok(None),
        1 => read_str(buf, what).map(Some),
        flag => Err(format!("{what}: invalid presence flag {flag}")),
    }
}

/// Source of census epochs: global, so an epoch never repeats in a process, even across the
/// placement resets of a flush or a load-end rebuild. `0` means "never stamped".
static NEXT_CENSUS_EPOCH: AtomicU32 = AtomicU32::new(1);

/// Group value to extent. Positional, so a sweep can resume where it stopped
/// ([`Postings::sweep_extents`]).
type ExtentMap = IndexMap<Box<str>, Extent, ahash::RandomState>;

/// Bytes the keys of `extents` hold on the heap.
fn key_bytes(extents: &ExtentMap) -> usize {
    extents.keys().map(|group| group.len()).sum()
}

/// A db's placement state. Lives in [`Postings`], under its lock.
#[derive(Clone, Debug, Default)]
pub(in crate::series::index) struct Placement {
    choice: Option<LocalityChoice>,
    /// The label `extents` is keyed by the values of.
    extents_label: Option<Box<str>>,
    extents: ExtentMap,
    /// [`key_bytes`] of `extents`, kept as they change so memory reports need not walk them.
    extent_key_bytes: usize,
    shared: Extent,
    mints_since_census: u64,
    series_at_census: u64,
    /// The epoch of the census begun last: see [`Extent::seen`]. Not persisted.
    census_epoch: u32,
    /// A census is due and the index is too large to walk on the create path: the background
    /// task runs it ([`Postings::census_step`]). Not persisted.
    census_requested: bool,
}

/// The state that decides ids; census bookkeeping aside.
impl PartialEq for Placement {
    fn eq(&self, other: &Self) -> bool {
        self.choice == other.choice
            && self.extents_label == other.extents_label
            && self.extents == other.extents
            && self.shared == other.shared
            && self.mints_since_census == other.mints_since_census
            && self.series_at_census == other.series_at_census
    }
}

impl Eq for Placement {}

impl Placement {
    /// The id for a new series with `labels`. `reserve(n)` returns the first of `n` fresh ids.
    fn next_id(
        &mut self,
        labels: &MetricName,
        forced: Option<&str>,
        reserve: &mut dyn FnMut(u32) -> SeriesRef,
    ) -> SeriesRef {
        // A forced label the census has not measured yet starts from the smallest extent.
        let (label, first_extent) = match (forced, self.choice.as_ref()) {
            (Some(forced), Some(choice)) if choice.label.as_ref() == forced => {
                (forced, choice.first_extent)
            }
            (Some(forced), _) => (forced, MIN_EXTENT),
            (None, Some(choice)) => (choice.label.as_ref(), choice.first_extent),
            (None, None) => return reserve(1),
        };
        if self.extents_label.as_deref() != Some(label) {
            // Extents are keyed by the old label's values, which mean nothing under this one.
            self.extents.clear();
            self.extent_key_bytes = 0;
            self.extents_label = Some(label.into());
        }
        let Some(group) = labels.get_value(label) else {
            return self.shared.take(SHARED_EXTENT, reserve);
        };
        // One lookup for a group that has an extent, the common case.
        if let Some(extent) = self.extents.get_mut(group) {
            extent.seen = self.census_epoch;
            let size = match extent.size {
                0 => first_extent,
                size => size.saturating_mul(2).min(MAX_EXTENT),
            };
            return extent.take(size, reserve);
        }
        let mut extent = Extent {
            seen: self.census_epoch,
            ..Extent::default()
        };
        let id = extent.take(first_extent, reserve);
        self.extent_key_bytes += group.len();
        self.extents.insert(group.into(), extent);
        id
    }

    /// Mints after a census before the next one is due.
    fn census_interval(&self) -> u64 {
        CENSUS_MIN_MINTS.max(self.series_at_census)
    }

    fn census_due(&self) -> bool {
        self.mints_since_census >= self.census_interval()
    }

    /// Appends the placement state to `buf`: the last field of an index body (see
    /// [`super::serialization`]).
    ///
    /// Layout: the census's choice (label, first extent), the label the extents are keyed
    /// by, the shared extent, the two census counters, then the group extents in id order,
    /// each as its group value and an [`Extent`] whose start is a delta from the one before.
    pub(in crate::series::index) fn encode(&self, buf: &mut Vec<u8>) {
        write_optional_str(
            buf,
            self.choice.as_ref().map(|choice| choice.label.as_ref()),
        );
        if let Some(choice) = &self.choice {
            write_uvarint(buf, choice.first_extent as u64);
        }
        write_optional_str(buf, self.extents_label.as_deref());
        self.shared.encode(buf, 0);
        write_uvarint(buf, self.mints_since_census);
        write_uvarint(buf, self.series_at_census);

        // In id order, so a start is a few bytes from the last one, not a whole 64-bit id.
        // The group breaks a tie, so the same state always encodes to the same bytes.
        let mut extents: Vec<(&str, &Extent)> = self
            .extents
            .iter()
            .map(|(group, extent)| (group.as_ref(), extent))
            .collect();
        extents.sort_unstable_by_key(|&(group, extent)| (extent.next, group));
        write_uvarint(buf, extents.len() as u64);
        let mut prev = 0;
        for (group, extent) in extents {
            write_byte_slice(buf, group.as_bytes());
            extent.encode(buf, prev);
            prev = extent.next;
        }
    }

    /// Reads what [`Placement::encode`] wrote, advancing `buf` past it. Assumes hostile
    /// input, as the rest of the body's decoder does.
    ///
    /// The free ids of an extent are not checked against the ids the index holds: minting
    /// skips an id that is in use ([`Postings::place_id`]), which a corrupt extent and a
    /// series loaded under an id inside a real one both need.
    pub(in crate::series::index) fn decode(buf: &mut &[u8]) -> DecodeResult<Self> {
        let choice = match read_optional_str(buf, "placement group label")? {
            Some(label) => {
                let first_extent = try_read_uvarint(buf).map_err(|e| e.to_string())?;
                if !(MIN_EXTENT as u64..=MAX_EXTENT as u64).contains(&first_extent) {
                    return Err(format!("placement first extent of {first_extent} ids"));
                }
                Some(LocalityChoice {
                    label,
                    first_extent: first_extent as u32,
                })
            }
            None => None,
        };
        let extents_label = read_optional_str(buf, "placement extents label")?;
        let shared = Extent::decode(buf, 0)?;
        let mints_since_census = try_read_uvarint(buf).map_err(|e| e.to_string())?;
        let series_at_census = try_read_uvarint(buf).map_err(|e| e.to_string())?;

        let count = read_count(buf, "placement extents")?;
        check_declared_count("placement extents", count, buf, MIN_EXTENT_BYTES)?;
        if count > 0 && extents_label.is_none() {
            return Err("placement extents without the label they are keyed by".to_string());
        }
        // Clamped: the count comes from the payload.
        let mut extents = ExtentMap::with_capacity_and_hasher(count.min(1024), Default::default());
        let mut prev = 0;
        for _ in 0..count {
            let group = read_str(buf, "placement group value")?;
            let extent = Extent::decode(buf, prev)?;
            // The map never holds an extent that has reserved nothing.
            if extent.size == 0 {
                return Err(format!("placement extent of group {group} has no size"));
            }
            prev = extent.next;
            if extents.insert(group, extent).is_some() {
                return Err("duplicate placement extent".to_string());
            }
        }

        let mut placement = Placement {
            choice,
            extents_label,
            extent_key_bytes: key_bytes(&extents),
            extents,
            shared,
            mints_since_census,
            series_at_census,
            // Extents start unstamped: the next census stamps the live ones as it walks.
            ..Placement::default()
        };
        // Past "due" the count means nothing more, and it is incremented at every mint.
        placement.mints_since_census = mints_since_census.min(placement.census_interval());
        Ok(placement)
    }

    /// Bytes this state holds on the heap, for the index memory report. The extent map's slots
    /// are estimated from its capacity: an entry (hash, key, extent) plus an index-table slot.
    pub(in crate::series::index) fn heap_size(&self) -> usize {
        const SLOT: usize =
            size_of::<u64>() + size_of::<Box<str>>() + size_of::<Extent>() + size_of::<usize>() + 1;
        let labels = [
            self.choice.as_ref().map(|choice| &choice.label),
            self.extents_label.as_ref(),
        ];
        self.extents.capacity() * SLOT
            + self.extent_key_bytes
            + labels
                .into_iter()
                .flatten()
                .map(|label| label.len())
                .sum::<usize>()
    }

    /// The highest id an extent has reserved, minted or not.
    fn highest_reserved(&self) -> Option<SeriesRef> {
        self.extents
            .values()
            .chain(std::iter::once(&self.shared))
            .filter_map(Extent::last_reserved)
            .max()
    }

    #[cfg(test)]
    pub(in crate::series::index) fn choice(&self) -> Option<&LocalityChoice> {
        self.choice.as_ref()
    }

    #[cfg(test)]
    pub(in crate::series::index) fn extent_count(&self) -> usize {
        self.extents.len()
    }
}

/// What [`Postings::rebuild_placement`] made of an index.
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::series::index) struct RebuiltPlacement {
    /// The label the rebuilt extents are keyed by. `None`: no label qualified, and new series
    /// take ids in arrival order until a later census finds one.
    pub label: Option<Box<str>>,
    /// Groups given an extent.
    pub groups: usize,
    /// Of those, the groups whose extent has ids left to hand out.
    pub groups_with_room: usize,
    /// Ids those extents can hand out.
    pub free_ids: u64,
}

impl Postings {
    /// Rebuilds the placement state from the index alone, for an index a load built key by
    /// key. Such a load keeps every series' id but has no saved placement to read, and without
    /// one each group that grows after the load would open a new extent.
    ///
    /// A census over the whole index picks the group label (or `forced` names it). Each of
    /// its values gets an extent that starts right after the group's highest id and runs over
    /// the ids nobody uses, up to the next id in use, a stale id, or the group's size rounded
    /// up to a power of two, whichever comes first. The size is the one the extent records,
    /// so the group's next extent doubles from it. Two groups cannot claim the same id: each
    /// run is the unused stretch right after its own group's highest id, and no two groups
    /// share a highest id. Which group a stretch goes to only matters for locality; every id
    /// in it is unused.
    ///
    /// The group whose highest id is the highest in use gets no run: the ids above it belong
    /// to the id generator, which may already have issued them in this process.
    ///
    /// **Call it only when a load ends, before anything else runs**: the runs are the ids
    /// unused *then*. Later, a series deleted after the load would leave its id in a run, while
    /// a paused batched read could still hold it. Shared extent state is not rebuilt: series
    /// without the group label open a new shared extent.
    pub(in crate::series::index) fn rebuild_placement(
        &mut self,
        forced: Option<&str>,
    ) -> RebuiltPlacement {
        self.placement = Placement::default();
        self.take_census(forced);
        let label: Box<str> = match (forced, self.placement.choice.as_ref()) {
            (Some(forced), _) => forced.into(),
            (None, Some(choice)) => choice.label.clone(),
            (None, None) => return RebuiltPlacement::default(),
        };

        let mut extents = ExtentMap::default();
        let mut rebuilt = RebuiltPlacement::default();
        let prefix = KeyBuffer::for_prefix(&label);
        for (key, bitmap) in self.label_index.prefix(prefix.as_bytes()) {
            let (Some((_, group)), Some(highest)) = (key.split(), bitmap.maximum()) else {
                continue;
            };
            if group.is_empty() {
                continue;
            }
            let size = bitmap
                .cardinality()
                .next_power_of_two()
                .clamp(MIN_EXTENT as u64, MAX_EXTENT as u64) as u32;
            let next = highest.saturating_add(1);
            let end = self.free_run_end(next, size);
            if end > next {
                rebuilt.groups_with_room += 1;
                rebuilt.free_ids += end - next;
            }
            extents.insert(
                group.into(),
                Extent {
                    seen: self.placement.census_epoch,
                    ..Extent::new(next, end, size)
                },
            );
        }

        rebuilt.groups = extents.len();
        rebuilt.label = Some(label.clone());
        self.placement.extent_key_bytes = key_bytes(&extents);
        self.placement.extents = extents;
        self.placement.extents_label = Some(label);
        rebuilt
    }

    /// The end of the run of unused ids that starts at `start`, at most `size` long: see
    /// [`Postings::rebuild_placement`].
    fn free_run_end(&self, start: SeriesRef, size: u32) -> SeriesRef {
        let next_in_use = self
            .id_to_key
            .range((Bound::Included(start), Bound::Unbounded))
            .next()
            .map(|(id, _)| *id);
        let Some(next_in_use) = next_in_use else {
            return start;
        };
        let end = next_in_use.min(start.saturating_add(size as SeriesRef));
        // A stale id is out of the directory but still has label bits, which a series given
        // the id would inherit.
        if self.stale_ids.is_empty() {
            return end;
        }
        (start..end)
            .find(|id| self.stale_ids.contains(*id))
            .unwrap_or(end)
    }

    /// The ids a load passes to the id generator so that it resumes above this index
    /// (`ids::observe_loaded_id`): the highest id in use, and the highest an extent has
    /// reserved. The second keeps the generator from handing a new extent the ids a kept one
    /// has yet to mint.
    pub(in crate::series::index) fn highest_ids(&self) -> impl Iterator<Item = SeriesRef> {
        let in_use = self.id_to_key.keys().next_back().copied();
        in_use.into_iter().chain(self.placement.highest_reserved())
    }

    /// The id for a new series with `labels`, not in use by any series of this db.
    pub(in crate::series::index) fn place_id(
        &mut self,
        labels: &MetricName,
        config: &PlacementConfig,
        reserve: &mut dyn FnMut(u32) -> SeriesRef,
    ) -> SeriesRef {
        if config.enabled {
            self.placement.mints_since_census += 1;
            if self.placement.census_due() {
                if self.label_index.len() <= INLINE_CENSUS_MAX_TERMS {
                    self.take_census(config.forced_label);
                } else {
                    // Too large to walk here: the background task takes it, and until it
                    // finishes ids go by the last census.
                    self.placement.census_requested = true;
                }
            }
        }
        loop {
            let id = if config.enabled {
                self.placement.next_id(labels, config.forced_label, reserve)
            } else {
                reserve(1)
            };
            // An id of this process's epoch that a loaded series already carries.
            if !self.has_id(id) {
                return id;
            }
        }
    }

    /// Chooses the group label from the label index as it stands, and drops the extents of
    /// groups that no longer have a series. The whole walk and sweep in one go: see
    /// [`Postings::census_step`] for the one a large index gets.
    fn take_census(&mut self, forced: Option<&str>) {
        let mut run = self.begin_census(forced);
        let walked = self.census_step(&mut run, None);
        debug_assert!(walked, "a step without a deadline walks to the end");
        if let Some(mut sweep) = self.finish_census(run) {
            let swept = self.sweep_extents(&mut sweep, None);
            debug_assert!(swept, "a sweep without a deadline sweeps to the end");
        }
    }

    /// Whether a census waits for the background task.
    pub(in crate::series::index) fn census_requested(&self) -> bool {
        self.placement.census_requested
    }

    /// Starts a census against the index as it stands. Walk it with [`Postings::census_step`],
    /// install it with [`Postings::finish_census`], then sweep with [`Postings::sweep_extents`].
    pub(in crate::series::index) fn begin_census(&mut self, forced: Option<&str>) -> CensusRun {
        let epoch = NEXT_CENSUS_EPOCH.fetch_add(1, Ordering::Relaxed);
        self.placement.census_epoch = epoch;
        CensusRun {
            census: Census::new(self.id_to_key.len() as u64, forced),
            cursor: None,
            epoch,
        }
    }

    /// Feeds `run` the terms from where it stopped until `deadline` (`None`: to the end),
    /// stamping the extent of each group it finds alive. Returns whether the walk is done.
    ///
    /// The index may change between steps; the census counts what each step sees, which is
    /// close enough for choosing a label. At least one term is read, so a walk always advances.
    pub(in crate::series::index) fn census_step(
        &mut self,
        run: &mut CensusRun,
        deadline: Option<Instant>,
    ) -> bool {
        let range = match run.cursor.take() {
            Some(key) => (Bound::Included(key), Bound::Unbounded),
            None => (Bound::Unbounded, Bound::Unbounded),
        };
        let placement = &mut self.placement;
        let stamp_label = placement.extents_label.as_deref();
        for (read, (key, bitmap)) in self.label_index.range::<IndexKey, _>(range).enumerate() {
            if read > 0
                && read % CENSUS_DEADLINE_CHECK_EVERY == 0
                && deadline.is_some_and(|deadline| Instant::now() >= deadline)
            {
                run.cursor = Some(key.clone());
                return false;
            }
            let Some((label, value)) = key.split() else {
                continue;
            };
            let cardinality = bitmap.cardinality();
            run.census.observe(label, cardinality);
            if cardinality > 0
                && stamp_label == Some(label)
                && let Some(extent) = placement.extents.get_mut(value)
            {
                extent.seen = run.epoch;
            }
        }
        true
    }

    /// Installs the choice of label of a census `run` has finished walking, and returns the
    /// sweep that drops the extents of groups it did not find alive. A run that a later
    /// census, a rebuild or a flush has overtaken is dropped: `None`.
    pub(in crate::series::index) fn finish_census(
        &mut self,
        run: CensusRun,
    ) -> Option<ExtentSweep> {
        let placement = &mut self.placement;
        if placement.census_epoch != run.epoch {
            return None;
        }
        placement.series_at_census = run.census.total_series();
        placement.choice = run.census.finish();
        placement.mints_since_census = 0;
        placement.census_requested = false;
        Some(ExtentSweep {
            position: placement.extents.len(),
            epoch: run.epoch,
        })
    }

    /// Drops, until `deadline` (`None`: to the end), the extents the census of `sweep` neither
    /// found alive nor saw mint since it began. Returns whether the sweep is done.
    ///
    /// The map is swept from the back, so the `swap_remove` that drops an extent moves into
    /// its slot one already swept, or one added since the sweep began, which is stamped. A
    /// sweep a later census or a rebuild has overtaken stops: its stamps are no longer the
    /// current ones. A sweep left unfinished leaves dead extents, which cost memory only.
    pub(in crate::series::index) fn sweep_extents(
        &mut self,
        sweep: &mut ExtentSweep,
        deadline: Option<Instant>,
    ) -> bool {
        let placement = &mut self.placement;
        if placement.census_epoch != sweep.epoch {
            return true;
        }
        // A change of group label clears the map between steps.
        sweep.position = sweep.position.min(placement.extents.len());
        let mut read = 0;
        while sweep.position > 0 {
            if read > 0
                && read % CENSUS_DEADLINE_CHECK_EVERY == 0
                && deadline.is_some_and(|deadline| Instant::now() >= deadline)
            {
                return false;
            }
            read += 1;
            sweep.position -= 1;
            if placement.extents[sweep.position].seen != sweep.epoch
                && let Some((group, _)) = placement.extents.swap_remove_index(sweep.position)
            {
                placement.extent_key_bytes -= group.len();
            }
        }
        true
    }
}

/// The sweep that ends a census: see [`Postings::sweep_extents`].
pub(in crate::series::index) struct ExtentSweep {
    /// Extents at and past this position are swept.
    position: usize,
    epoch: u32,
}

/// A census walked in steps: see [`Postings::census_step`].
pub(in crate::series::index) struct CensusRun {
    census: Census,
    /// The key the next step starts at; `None` before the first.
    cursor: Option<IndexKey>,
    epoch: u32,
}

#[cfg(test)]
mod tests {
    use super::super::test_support::make_series;
    use super::*;
    use crate::series::index::memory::bitmap_heap_size;
    use ahash::AHashMap;

    const AUTO: PlacementConfig<'static> = PlacementConfig {
        enabled: true,
        forced_label: None,
    };
    const OFF: PlacementConfig<'static> = PlacementConfig {
        enabled: false,
        forced_label: None,
    };

    /// A bump counter in one epoch, as `ids::reserve_ids` is.
    fn counter() -> impl FnMut(u32) -> SeriesRef {
        let mut next: SeriesRef = 7 << 40;
        move |count| {
            let first = next + 1;
            next += count as SeriesRef;
            first
        }
    }

    fn census_of(
        total: u64,
        forced: Option<&str>,
        terms: &[(&str, &[u64])],
    ) -> Option<LocalityChoice> {
        let mut sorted = terms.to_vec();
        sorted.sort_by_key(|(label, _)| *label);
        let mut census = Census::new(total, forced);
        for (label, sizes) in sorted {
            for &size in sizes {
                census.observe(label, size);
            }
        }
        census.finish()
    }

    fn choice(label: &str, first_extent: u32) -> Option<LocalityChoice> {
        Some(LocalityChoice {
            label: label.into(),
            first_extent,
        })
    }

    // ---- census

    #[test]
    fn census_picks_the_grouping_label_with_the_most_values() {
        let picked = census_of(
            1_000_000,
            None,
            &[
                ("env", &[333_333; 3]),
                ("namespace", &[10_000; 100]),
                ("pod", &[100; 10_000]),
                ("service", &[1000; 1000]),
                ("uid", &[1; 1_000_000]),
            ],
        );
        // `uid` has the most values but groups nothing; `env` is too coarse to place.
        assert_eq!(picked, choice("pod", 128));
    }

    #[test]
    fn census_never_picks_the_metric_name() {
        // Names outnumber pods, but a name cuts across every pod and determines no other label.
        let picked = census_of(
            1_000_000,
            None,
            &[(METRIC_NAME_LABEL, &[500; 2000]), ("pod", &[2000; 500])],
        );
        assert_eq!(picked, choice("pod", 2048));
    }

    #[test]
    fn census_seeds_the_extent_from_the_median_group_not_the_mean() {
        // 900 groups of 10 and 100 of 5000: the mean is 509, the median 10.
        let mut sizes = vec![10u64; 900];
        sizes.extend([5000u64; 100]);
        let total = sizes.iter().sum();
        let picked = census_of(total, None, &[("pod", &sizes)]);
        assert_eq!(picked, choice("pod", 16));
    }

    #[test]
    fn census_rejects_a_label_on_no_more_than_half_the_series() {
        assert_eq!(census_of(40_000, None, &[("pod", &[100; 200])]), None);
        assert_eq!(
            census_of(39_000, None, &[("pod", &[100; 200])]),
            choice("pod", 128)
        );
    }

    #[test]
    fn census_only_measures_a_forced_label() {
        let terms: &[(&str, &[u64])] = &[("env", &[333_333; 3]), ("pod", &[100; 10_000])];
        // `env` would never qualify on its own.
        assert_eq!(
            census_of(1_000_000, Some("env"), terms),
            choice("env", MAX_EXTENT)
        );
        assert_eq!(census_of(1_000_000, Some("absent"), terms), None);
    }

    #[test]
    fn census_of_an_empty_index_picks_nothing() {
        assert_eq!(census_of(0, None, &[]), None);
    }

    // ---- extents

    fn labels(pairs: &[(&str, &str)]) -> MetricName {
        make_series(1, pairs).labels
    }

    fn placement_by(label: &str, first_extent: u32) -> Placement {
        Placement {
            choice: choice(label, first_extent),
            ..Placement::default()
        }
    }

    #[test]
    fn without_a_group_label_ids_are_consecutive() {
        let mut placement = Placement::default();
        let mut reserve = counter();
        let ids: Vec<SeriesRef> = ["a", "b", "a", "b"]
            .iter()
            .map(|pod| placement.next_id(&labels(&[("pod", pod)]), None, &mut reserve))
            .collect();
        assert_eq!(
            ids,
            [(7 << 40) + 1, (7 << 40) + 2, (7 << 40) + 3, (7 << 40) + 4]
        );
    }

    #[test]
    fn a_groups_members_share_an_extent_whatever_the_arrival_order() {
        let mut placement = placement_by("pod", 8);
        let mut reserve = counter();
        let mut ids: AHashMap<&str, Vec<SeriesRef>> = AHashMap::new();
        for pod in ["a", "b", "c", "a", "c", "b", "b", "a", "c", "a"] {
            let id = placement.next_id(&labels(&[("pod", pod)]), None, &mut reserve);
            ids.entry(pod).or_default().push(id);
        }
        let base = 7 << 40;
        assert_eq!(ids["a"], [base + 1, base + 2, base + 3, base + 4]);
        assert_eq!(ids["b"], [base + 9, base + 10, base + 11]);
        assert_eq!(ids["c"], [base + 17, base + 18, base + 19]);
    }

    #[test]
    fn a_full_extent_is_followed_by_one_twice_its_size() {
        let mut placement = placement_by("pod", 8);
        let mut reserve = counter();
        let mut mint = |placement: &mut Placement, pod: &str| {
            placement.next_id(&labels(&[("pod", pod)]), None, &mut reserve)
        };
        let base = 7 << 40;
        let first: Vec<SeriesRef> = (0..8).map(|_| mint(&mut placement, "a")).collect();
        assert_eq!(first, (base + 1..=base + 8).collect::<Vec<_>>());
        // Another group takes the ids after a's first extent.
        assert_eq!(mint(&mut placement, "b"), base + 9);
        // a's second extent holds 16, after b's 8.
        let second: Vec<SeriesRef> = (0..16).map(|_| mint(&mut placement, "a")).collect();
        assert_eq!(second, (base + 17..=base + 32).collect::<Vec<_>>());
        assert_eq!(mint(&mut placement, "a"), base + 33, "the third extent");
    }

    #[test]
    fn an_extent_never_exceeds_one_chunk() {
        let mut placement = placement_by("pod", MAX_EXTENT);
        let mut reserved = Vec::new();
        let mut next: SeriesRef = 7 << 40;
        let mut reserve = |count: u32| {
            reserved.push(count);
            let first = next + 1;
            next += count as SeriesRef;
            first
        };
        for _ in 0..=MAX_EXTENT {
            placement.next_id(&labels(&[("pod", "a")]), None, &mut reserve);
        }
        assert_eq!(reserved, [MAX_EXTENT, MAX_EXTENT]);
    }

    #[test]
    fn a_series_without_the_group_label_takes_from_the_shared_extent() {
        let mut placement = placement_by("pod", 8);
        let mut reserve = counter();
        let base = 7 << 40;
        let a = placement.next_id(&labels(&[("pod", "a")]), None, &mut reserve);
        let loose1 = placement.next_id(&labels(&[("job", "x")]), None, &mut reserve);
        let loose2 = placement.next_id(&labels(&[("job", "y")]), None, &mut reserve);
        let a2 = placement.next_id(&labels(&[("pod", "a")]), None, &mut reserve);
        assert_eq!((a, a2), (base + 1, base + 2));
        assert_eq!((loose1, loose2), (base + 9, base + 10));
        assert_eq!(placement.extent_count(), 1, "no extent of its own");
    }

    #[test]
    fn a_forced_label_places_before_any_census() {
        let mut placement = Placement::default();
        let mut reserve = counter();
        let base = 7 << 40;
        let ids: Vec<SeriesRef> = ["a", "b", "a"]
            .iter()
            .map(|pod| placement.next_id(&labels(&[("pod", pod)]), Some("pod"), &mut reserve))
            .collect();
        assert_eq!(ids, [base + 1, base + 1 + MIN_EXTENT as u64, base + 2]);
    }

    #[test]
    fn changing_the_group_label_drops_the_old_extents() {
        let mut placement = placement_by("pod", 8);
        let mut reserve = counter();
        let both = labels(&[("pod", "a"), ("zone", "z")]);
        placement.next_id(&both, None, &mut reserve);
        assert_eq!(placement.extent_count(), 1);
        // The same value under another label is another group.
        let other = labels(&[("pod", "p"), ("zone", "a")]);
        let id = placement.next_id(&other, Some("zone"), &mut reserve);
        assert_eq!(id, (7 << 40) + 9, "a new extent, not pod=a's");
        assert_eq!(placement.extent_count(), 1);
    }

    // ---- through the index

    /// Mints an id for `pairs` and indexes a series under it, as an import does.
    fn import(
        postings: &mut Postings,
        config: &PlacementConfig,
        reserve: &mut dyn FnMut(u32) -> SeriesRef,
        pairs: &[(&str, &str)],
    ) -> SeriesRef {
        let mut series = make_series(1, pairs);
        series.id = postings.place_id(&series.labels, config, reserve);
        let key = format!("key:{}", series.id);
        postings.index_timeseries(&series, key.as_bytes());
        series.id
    }

    /// `pods` pods of `per_pod` series each, in the order `order` gives their indexes.
    fn import_fleet(
        postings: &mut Postings,
        config: &PlacementConfig,
        reserve: &mut dyn FnMut(u32) -> SeriesRef,
        first_pod: usize,
        per_pod: usize,
        order: impl Iterator<Item = usize>,
    ) {
        for i in order {
            let pod = format!("pod-{}", first_pod + i / per_pod);
            let metric = format!("metric_{}", i % per_pod);
            let namespace = format!("ns-{}", (first_pod + i / per_pod) / 50);
            import(
                postings,
                config,
                reserve,
                &[
                    (METRIC_NAME_LABEL, &metric),
                    ("pod", &pod),
                    ("namespace", &namespace),
                    ("env", "prod"),
                ],
            );
        }
    }

    /// Every index in `0..n` once, far from its neighbours: a stand-in for hash order.
    fn scattered(n: usize) -> impl Iterator<Item = usize> {
        const STEP: usize = 7919;
        assert!(!n.is_multiple_of(STEP));
        (0..n).map(move |i| (i * STEP) % n)
    }

    fn label_heap(postings: &Postings) -> usize {
        postings
            .label_index
            .iter()
            .map(|(_, bitmap)| bitmap_heap_size(bitmap))
            .sum()
    }

    #[test]
    fn the_first_census_runs_after_enough_mints() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        // 16 series per pod, pods interleaved.
        let n = CENSUS_MIN_MINTS as usize;
        import_fleet(
            &mut postings,
            &AUTO,
            &mut reserve,
            0,
            16,
            (0..n - 1).map(|i| (i * 17) % n),
        );
        assert_eq!(postings.placement.choice(), None, "one mint short");
        import_fleet(&mut postings, &AUTO, &mut reserve, 1000, 16, 0..1);
        assert_eq!(postings.placement.choice(), choice("pod", 16).as_ref());
    }

    #[test]
    fn a_census_runs_again_once_the_index_has_doubled() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        let n = CENSUS_MIN_MINTS as usize;
        // Pods of 16 at the first census...
        import_fleet(&mut postings, &AUTO, &mut reserve, 0, 16, 0..n);
        assert_eq!(postings.placement.choice(), choice("pod", 16).as_ref());
        // ...then pods of 64. No census until the index has doubled...
        import_fleet(&mut postings, &AUTO, &mut reserve, 5000, 64, 0..n - 1);
        assert_eq!(postings.placement.choice(), choice("pod", 16).as_ref());
        // ...and by the census at 8192 series, pods of 64 outnumber the 64 pods of 16.
        import_fleet(&mut postings, &AUTO, &mut reserve, 9000, 64, 0..64 * 120);
        assert_eq!(postings.placement.choice(), choice("pod", 64).as_ref());
    }

    #[test]
    fn a_census_drops_the_extents_of_groups_that_are_gone() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        let forced = PlacementConfig {
            enabled: true,
            forced_label: Some("pod"),
        };
        let doomed = import(&mut postings, &forced, &mut reserve, &[("pod", "doomed")]);
        import(&mut postings, &forced, &mut reserve, &[("pod", "kept")]);
        assert_eq!(postings.placement.extent_count(), 2);
        let series = make_series(doomed, &[("pod", "doomed")]);
        assert!(postings.remove_timeseries(&series));

        import_fleet(
            &mut postings,
            &forced,
            &mut reserve,
            0,
            16,
            0..CENSUS_MIN_MINTS as usize,
        );
        let live_pods = CENSUS_MIN_MINTS as usize / 16 + 1;
        assert_eq!(
            postings.placement.extent_count(),
            live_pods,
            "kept and the fleet's"
        );
    }

    #[test]
    fn with_placement_off_ids_are_consecutive_and_no_census_runs() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        let n = 2 * CENSUS_MIN_MINTS as usize;
        import_fleet(&mut postings, &OFF, &mut reserve, 0, 16, scattered(n));
        assert_eq!(postings.placement.choice(), None);
        let ids: Vec<SeriesRef> = postings.id_to_key.keys().copied().collect();
        assert_eq!(
            ids,
            ((7 << 40) + 1..=(7 << 40) + n as u64).collect::<Vec<_>>()
        );
    }

    #[test]
    fn place_id_skips_an_id_already_in_use() {
        let mut postings = Postings::default();
        let taken = make_series((7 << 40) + 1, &[("pod", "a")]);
        postings.index_timeseries(&taken, b"taken");
        let mut reserve = counter();
        let id = postings.place_id(&labels(&[("pod", "b")]), &OFF, &mut reserve);
        assert_eq!(id, (7 << 40) + 2);
    }

    // ---- across a load

    use super::super::serialization::{deserialize_standalone, serialize};
    use crate::series::index::ids::IdGenerator;

    /// What a save and a load make of `postings`.
    fn reloaded(postings: &Postings) -> Postings {
        let mut body = Vec::new();
        serialize(&mut body, postings).unwrap();
        let mut rest = body.as_slice();
        let loaded = deserialize_standalone(&mut rest).unwrap();
        assert!(rest.is_empty(), "the body is read to its end");
        loaded
    }

    fn encoded(placement: &Placement) -> Vec<u8> {
        let mut buf = Vec::new();
        placement.encode(&mut buf);
        buf
    }

    fn decode_err(mut buf: &[u8]) -> String {
        Placement::decode(&mut buf).expect_err("must be rejected")
    }

    /// A placement with a choice, three group extents (one of them full) and a shared one.
    fn busy_placement() -> Placement {
        let mut placement = placement_by("pod", 8);
        let mut reserve = counter();
        for pod in ["a", "b", "c", "a", "b"] {
            placement.next_id(&labels(&[("pod", pod)]), None, &mut reserve);
        }
        for _ in 0..7 {
            placement.next_id(&labels(&[("pod", "c")]), None, &mut reserve);
        }
        placement.next_id(&labels(&[("job", "loose")]), None, &mut reserve);
        placement.mints_since_census = 13;
        placement.series_at_census = 4096;
        placement
    }

    #[test]
    fn placement_state_round_trips() {
        let placement = busy_placement();
        assert_eq!(placement.extent_count(), 3);
        let bytes = encoded(&placement);
        let mut rest = bytes.as_slice();
        assert_eq!(Placement::decode(&mut rest).unwrap(), placement);
        assert!(rest.is_empty());

        let empty = encoded(&Placement::default());
        assert_eq!(
            Placement::decode(&mut empty.as_slice()).unwrap(),
            Placement::default()
        );
    }

    #[test]
    fn the_same_state_always_encodes_to_the_same_bytes() {
        // Built twice, so the two extent maps hash their groups in different orders.
        assert_eq!(encoded(&busy_placement()), encoded(&busy_placement()));
    }

    #[test]
    fn extent_starts_are_written_as_small_deltas() {
        let placement = busy_placement();
        // Three group values of one byte, their length bytes, and three one-byte fields each:
        // a start costs one byte after the first, not the nine of an id in a high epoch.
        let per_extent = 1 + 1 + 3;
        let first_start = 8; // (7 << 40) + 1 as a varint
        assert!(encoded(&placement).len() < 32 + 3 * per_extent + first_start);
    }

    #[test]
    fn a_group_goes_on_filling_its_extent_after_a_load() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        // Pods of 16 until the first census, then a pod that is half full at the save.
        import_fleet(
            &mut postings,
            &AUTO,
            &mut reserve,
            0,
            16,
            0..CENSUS_MIN_MINTS as usize,
        );
        assert_eq!(postings.placement.choice(), choice("pod", 16).as_ref());
        let half: Vec<SeriesRef> = (0..8)
            .map(|m| {
                let metric = format!("metric_{m}");
                import(
                    &mut postings,
                    &AUTO,
                    &mut reserve,
                    &[(METRIC_NAME_LABEL, &metric), ("pod", "late")],
                )
            })
            .collect();

        let mut loaded = reloaded(&postings);
        assert_eq!(loaded.placement, postings.placement);
        // The other 8 arrive after the restart, with other pods' series in between.
        let rest: Vec<SeriesRef> = (8..16)
            .map(|m| {
                import(&mut loaded, &AUTO, &mut reserve, &[("pod", "other")]);
                let metric = format!("metric_{m}");
                import(
                    &mut loaded,
                    &AUTO,
                    &mut reserve,
                    &[(METRIC_NAME_LABEL, &metric), ("pod", "late")],
                )
            })
            .collect();
        let all: Vec<SeriesRef> = half.iter().chain(&rest).copied().collect();
        assert_eq!(
            all,
            (half[0]..half[0] + 16).collect::<Vec<_>>(),
            "one extent of 16, filled across the load"
        );
    }

    #[test]
    fn the_generator_resumes_above_every_kept_extent() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        let forced = PlacementConfig {
            enabled: true,
            forced_label: Some("pod"),
        };
        // One series each: every extent of 8 keeps 7 ids it has yet to mint.
        let a = import(&mut postings, &forced, &mut reserve, &[("pod", "a")]);
        let b = import(&mut postings, &forced, &mut reserve, &[("pod", "b")]);
        assert_eq!(b, a + MIN_EXTENT as u64);
        assert_eq!(
            postings.highest_ids().collect::<Vec<_>>(),
            [b, b + MIN_EXTENT as u64 - 1],
            "the highest id in use, and the last one reserved"
        );

        // A restart: the loaded index seeds a generator that nothing else has.
        let mut loaded = reloaded(&postings);
        let generator = IdGenerator::new();
        loaded.highest_ids().for_each(|id| generator.observe(id));
        let mut reserve = |count: u32| generator.reserve(count);

        let c = import(&mut loaded, &forced, &mut reserve, &[("pod", "c")]);
        assert_eq!(
            c,
            b + MIN_EXTENT as u64,
            "right after b's extent, not inside it"
        );
        // And a and b still own the ids they had reserved.
        assert_eq!(
            import(&mut loaded, &forced, &mut reserve, &[("pod", "b")]),
            b + 1
        );
        assert_eq!(
            import(&mut loaded, &forced, &mut reserve, &[("pod", "a")]),
            a + 1
        );
    }

    #[test]
    fn an_index_without_extents_seeds_from_its_highest_id() {
        let mut postings = Postings::default();
        assert_eq!(
            postings.highest_ids().count(),
            0,
            "an empty index seeds nothing"
        );
        let mut reserve = counter();
        let ids: Vec<SeriesRef> = (0..3)
            .map(|_| import(&mut postings, &OFF, &mut reserve, &[("pod", "a")]))
            .collect();
        assert_eq!(postings.highest_ids().collect::<Vec<_>>(), [ids[2]]);
    }

    #[test]
    fn a_kept_extent_skips_an_id_a_loaded_series_took() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        let forced = PlacementConfig {
            enabled: true,
            forced_label: Some("pod"),
        };
        let a = import(&mut postings, &forced, &mut reserve, &[("pod", "a")]);
        let mut loaded = reloaded(&postings);
        // A series the load brought under an id inside a's extent.
        let squatter = make_series(a + 1, &[("pod", "z")]);
        loaded.index_timeseries(&squatter, b"squatter");
        assert_eq!(
            import(&mut loaded, &forced, &mut reserve, &[("pod", "a")]),
            a + 2
        );
    }

    #[test]
    fn decode_caps_the_mint_count_at_the_next_census() {
        let mut placement = busy_placement();
        placement.mints_since_census = u64::MAX;
        let decoded = Placement::decode(&mut encoded(&placement).as_slice()).unwrap();
        assert_eq!(decoded.mints_since_census, 4096, "due, and no further");
        assert!(decoded.census_due());
    }

    /// A placement section written field by field, for the shapes `encode` never produces.
    struct RawPlacement {
        choice: Option<(Vec<u8>, u64)>,
        extents_label: Option<Vec<u8>>,
        shared: (u64, u64, u64),
        declared_extents: u64,
        /// Group value, then start delta, free ids, size.
        extents: Vec<(Vec<u8>, u64, u64, u64)>,
    }

    impl RawPlacement {
        fn valid() -> Self {
            RawPlacement {
                choice: Some((b"pod".to_vec(), 16)),
                extents_label: Some(b"pod".to_vec()),
                shared: (0, 0, 0),
                declared_extents: 1,
                extents: vec![(b"a".to_vec(), 100, 4, 16)],
            }
        }

        fn bytes(&self) -> Vec<u8> {
            let mut buf = Vec::new();
            write_u8(&mut buf, self.choice.is_some() as u8);
            if let Some((label, first_extent)) = &self.choice {
                write_byte_slice(&mut buf, label);
                write_uvarint(&mut buf, *first_extent);
            }
            write_u8(&mut buf, self.extents_label.is_some() as u8);
            if let Some(label) = &self.extents_label {
                write_byte_slice(&mut buf, label);
            }
            for field in [self.shared.0, self.shared.1, self.shared.2, 0, 0] {
                write_uvarint(&mut buf, field);
            }
            write_uvarint(&mut buf, self.declared_extents);
            for (group, delta, free, size) in &self.extents {
                write_byte_slice(&mut buf, group);
                for field in [*delta, *free, *size] {
                    write_uvarint(&mut buf, field);
                }
            }
            buf
        }
    }

    #[test]
    fn a_hand_written_valid_section_decodes() {
        let placement = Placement::decode(&mut RawPlacement::valid().bytes().as_slice()).unwrap();
        assert_eq!(placement.choice(), choice("pod", 16).as_ref());
        assert_eq!(placement.extents.get("a"), Some(&Extent::new(100, 104, 16)));
        assert_eq!(placement.extent_key_bytes, 1);
    }

    #[test]
    fn decode_rejects_an_extent_that_would_issue_id_zero() {
        // Free ids from 0: the next mint would be the "unassigned" id.
        let mut raw = RawPlacement::valid();
        raw.extents[0] = (b"a".to_vec(), 0, 4, 16);
        assert!(decode_err(&raw.bytes()).contains("starts at id 0"));

        // A used-up extent ending at 0, whose last reserved id would be 0 - 1.
        let mut raw = RawPlacement::valid();
        raw.shared = (0, 0, 16);
        assert!(decode_err(&raw.bytes()).contains("starts at id 0"));
    }

    #[test]
    fn decode_rejects_an_extent_that_claims_more_than_a_real_one_can() {
        let mut raw = RawPlacement::valid();
        raw.extents[0] = (b"a".to_vec(), 100, 17, 16);
        assert!(decode_err(&raw.bytes()).contains("17 free ids"));

        let mut raw = RawPlacement::valid();
        let oversized = MAX_EXTENT as u64 + 1;
        raw.extents[0] = (b"a".to_vec(), 100, 1, oversized);
        assert!(decode_err(&raw.bytes()).contains("placement extent of size"));

        let mut raw = RawPlacement::valid();
        raw.shared = (5, 2000, 1024);
        assert!(decode_err(&raw.bytes()).contains("2000 free ids"));

        let mut raw = RawPlacement::valid();
        raw.extents[0] = (b"a".to_vec(), 100, 0, 0);
        assert!(decode_err(&raw.bytes()).contains("has no size"));
    }

    #[test]
    fn decode_rejects_an_extent_past_the_end_of_the_id_space() {
        let mut raw = RawPlacement::valid();
        raw.extents[0] = (b"a".to_vec(), u64::MAX - 1, 8, 16);
        assert!(decode_err(&raw.bytes()).contains("end overflow"));

        let mut raw = RawPlacement::valid();
        raw.declared_extents = 2;
        raw.extents.push((b"b".to_vec(), u64::MAX, 1, 16));
        assert!(decode_err(&raw.bytes()).contains("start overflow"));
    }

    #[test]
    fn decode_rejects_a_first_extent_out_of_range() {
        for first_extent in [0, MIN_EXTENT as u64 - 1, MAX_EXTENT as u64 + 1, u64::MAX] {
            let mut raw = RawPlacement::valid();
            raw.choice = Some((b"pod".to_vec(), first_extent));
            assert!(decode_err(&raw.bytes()).contains("first extent"));
        }
    }

    #[test]
    fn decode_rejects_extents_it_cannot_key() {
        let mut raw = RawPlacement::valid();
        raw.extents_label = None;
        assert!(decode_err(&raw.bytes()).contains("without the label"));

        let mut raw = RawPlacement::valid();
        raw.declared_extents = 2;
        raw.extents.push((b"a".to_vec(), 16, 4, 16));
        assert!(decode_err(&raw.bytes()).contains("duplicate"));

        let mut raw = RawPlacement::valid();
        raw.extents[0].0 = vec![0xff, 0xfe];
        assert!(decode_err(&raw.bytes()).contains("not valid UTF-8"));

        let mut raw = RawPlacement::valid();
        raw.choice = Some((vec![0xff], 16));
        assert!(decode_err(&raw.bytes()).contains("not valid UTF-8"));
    }

    #[test]
    fn decode_rejects_a_count_the_bytes_cannot_hold() {
        let mut raw = RawPlacement::valid();
        raw.declared_extents = 1 << 40;
        assert!(decode_err(&raw.bytes()).contains("declared count"));
    }

    #[test]
    fn decode_rejects_an_invalid_presence_flag() {
        let mut bytes = RawPlacement::valid().bytes();
        bytes[0] = 2;
        assert!(decode_err(&bytes).contains("presence flag"));
    }

    #[test]
    fn decode_rejects_every_truncation() {
        let bytes = encoded(&busy_placement());
        for len in 0..bytes.len() {
            assert!(
                Placement::decode(&mut &bytes[..len]).is_err(),
                "a section cut to {len} of {} bytes must not decode",
                bytes.len()
            );
        }
    }

    // ---- rebuilt after a per-key load

    /// What a load that indexes key by key makes of `postings`: every series under the id it
    /// carries, and no placement state.
    fn reloaded_per_key(postings: &Postings) -> Postings {
        let mut labels_by_id: AHashMap<SeriesRef, Vec<(String, String)>> = AHashMap::new();
        for (key, bitmap) in postings.label_index.iter() {
            if let Some((name, value)) = key.split() {
                for id in bitmap.iter() {
                    labels_by_id
                        .entry(id)
                        .or_default()
                        .push((name.to_string(), value.to_string()));
                }
            }
        }
        let mut loaded = Postings::default();
        for (id, key) in postings.id_to_key.iter() {
            let pairs: Vec<(&str, &str)> = labels_by_id[id]
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str()))
                .collect();
            loaded.index_timeseries(&make_series(*id, &pairs), key);
        }
        loaded
    }

    fn extent_of(postings: &Postings, group: &str) -> Extent {
        postings.placement.extents[group]
    }

    /// The number of runs of consecutive ids `group`'s posting list holds.
    fn runs_of(postings: &Postings, label: &str, group: &str) -> usize {
        let bitmap = postings
            .label_index
            .get(&IndexKey::for_label_value(label, group))
            .expect("the group has a posting list");
        let ids: Vec<SeriesRef> = bitmap.iter().collect();
        1 + ids.windows(2).filter(|pair| pair[1] != pair[0] + 1).count()
    }

    #[test]
    fn a_rebuild_after_a_per_key_load_lets_each_group_go_on_filling_its_extent() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        import_fleet(
            &mut postings,
            &AUTO,
            &mut reserve,
            0,
            16,
            0..CENSUS_MIN_MINTS as usize,
        );
        assert_eq!(postings.placement.choice(), choice("pod", 16).as_ref());
        // Half of an extent of 16, then another pod's extent above it.
        let half: Vec<SeriesRef> = (0..8)
            .map(|_| import(&mut postings, &AUTO, &mut reserve, &[("pod", "late")]))
            .collect();
        import(&mut postings, &AUTO, &mut reserve, &[("pod", "above")]);

        let mut loaded = reloaded_per_key(&postings);
        assert_eq!(loaded.placement, Placement::default());
        let rebuilt = loaded.rebuild_placement(None);
        assert_eq!(rebuilt.label.as_deref(), Some("pod"));
        assert_eq!(rebuilt.groups, CENSUS_MIN_MINTS as usize / 16 + 2);

        // The other 8 arrive after the restart, with another pod's series in between.
        let rest: Vec<SeriesRef> = (0..8)
            .map(|_| {
                import(&mut loaded, &AUTO, &mut reserve, &[("pod", "other")]);
                import(&mut loaded, &AUTO, &mut reserve, &[("pod", "late")])
            })
            .collect();
        let all: Vec<SeriesRef> = half.iter().chain(&rest).copied().collect();
        assert_eq!(
            all,
            (half[0]..half[0] + 16).collect::<Vec<_>>(),
            "one extent of 16, filled across the load"
        );
    }

    #[test]
    fn a_rebuilt_run_stops_at_the_next_id_in_use_and_at_the_groups_size() {
        let mut postings = Postings::default();
        let groups: &[(&str, &[SeriesRef])] = &[
            ("a", &[100, 101, 102, 103]),
            ("b", &[200]),
            ("c", &[300, 301]),
            ("d", &[303]),
        ];
        for (pod, ids) in groups {
            for &id in *ids {
                postings.index_timeseries(
                    &make_series(id, &[("pod", pod)]),
                    format!("{id}").as_bytes(),
                );
            }
        }

        let rebuilt = postings.rebuild_placement(Some("pod"));
        let extent = Extent::new;
        // a: 4 series, so a size of 8 bounds its run before b's id does.
        assert_eq!(extent_of(&postings, "a"), extent(104, 112, 8));
        assert_eq!(extent_of(&postings, "b"), extent(201, 209, 8));
        // c: 302 is free, 303 is d's.
        assert_eq!(extent_of(&postings, "c"), extent(302, 303, 8));
        // d holds the highest id: what lies above it is the generator's.
        assert_eq!(extent_of(&postings, "d"), extent(304, 304, 8));
        assert_eq!(
            rebuilt,
            RebuiltPlacement {
                label: Some("pod".into()),
                groups: 4,
                groups_with_room: 3,
                free_ids: 8 + 8 + 1,
            }
        );
    }

    #[test]
    fn a_rebuilt_run_stops_at_a_stale_id() {
        let mut postings = Postings::default();
        for (id, pod) in [(100, "a"), (101, "a"), (106, "z"), (200, "b")] {
            postings.index_timeseries(
                &make_series(id, &[("pod", pod)]),
                format!("{id}").as_bytes(),
            );
        }
        // Out of the directory, but its label bits are still there until a drain.
        postings.mark_ids_as_stale(&[106]);

        postings.rebuild_placement(Some("pod"));
        let a = extent_of(&postings, "a");
        assert_eq!((a.next, a.end), (102, 106));
    }

    #[test]
    fn a_rebuild_with_no_group_label_leaves_ids_in_arrival_order() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        // One series per pod: no label groups anything.
        for i in 0..100 {
            import(
                &mut postings,
                &OFF,
                &mut reserve,
                &[("pod", &format!("p{i}"))],
            );
        }
        let rebuilt = postings.rebuild_placement(None);
        assert_eq!(rebuilt, RebuiltPlacement::default());
        assert_eq!(postings.placement.extent_count(), 0);
        assert_eq!(postings.placement.series_at_census, 100, "the census ran");

        let first = import(&mut postings, &AUTO, &mut reserve, &[("pod", "p0")]);
        let second = import(&mut postings, &AUTO, &mut reserve, &[("pod", "p1")]);
        assert_eq!(second, first + 1);
    }

    #[test]
    fn a_rebuild_starts_from_nothing_the_old_placement_held() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        let forced = PlacementConfig {
            enabled: true,
            forced_label: Some("zone"),
        };
        import(
            &mut postings,
            &forced,
            &mut reserve,
            &[("zone", "z1"), ("pod", "p")],
        );
        postings.placement.mints_since_census = 77;

        // Rebuilt by another label: no extent keyed by the old one survives.
        let rebuilt = postings.rebuild_placement(Some("pod"));
        assert_eq!(rebuilt.label.as_deref(), Some("pod"));
        assert_eq!(postings.placement.extents_label.as_deref(), Some("pod"));
        assert!(postings.placement.extents.contains_key("p"));
        assert!(!postings.placement.extents.contains_key("z1"));
        assert_eq!(postings.placement.mints_since_census, 0);
    }

    /// Every pod gains a series after each of several restarts that index key by key.
    #[test]
    fn growing_pods_keep_their_extents_across_restarts_that_index_key_by_key() {
        const PODS: usize = 64;
        const RESTARTS: usize = 4;
        let grow = |rebuild: bool| {
            let mut postings = Postings::default();
            let mut reserve = counter();
            import_fleet(&mut postings, &AUTO, &mut reserve, 0, 16, 0..PODS * 16);
            for restart in 0..RESTARTS {
                postings = reloaded_per_key(&postings);
                if rebuild {
                    postings.rebuild_placement(None);
                }
                // A different order each time.
                for i in scattered(PODS).map(|i| (i + restart * 7) % PODS) {
                    let metric = format!("metric_{}", 16 + restart);
                    let pod = format!("pod-{i}");
                    import(
                        &mut postings,
                        &AUTO,
                        &mut reserve,
                        &[(METRIC_NAME_LABEL, &metric), ("pod", &pod)],
                    );
                }
            }
            (0..PODS)
                .map(|i| runs_of(&postings, "pod", &format!("pod-{i}")))
                .collect::<Vec<_>>()
        };

        let rebuilt = grow(true);
        // The 16 created together, then one extent of 32 for everything after. Only the pod
        // whose extent holds the highest id gets no run and opens another.
        let over_two = rebuilt.iter().filter(|&&runs| runs > 2).count();
        assert!(over_two <= 1, "runs per pod with rebuilds: {rebuilt:?}");

        // Without, every restart scatters each pod's new series: too few mints for a census.
        let unplaced = grow(false);
        assert!(
            unplaced.iter().all(|&runs| runs >= RESTARTS),
            "runs per pod without rebuilds: {unplaced:?}"
        );
    }

    // ---- a census off the create path

    /// A deadline already passed: each step reads the fewest terms a step can.
    fn passed() -> Option<Instant> {
        Some(Instant::now())
    }

    /// Installs a walked `run` and sweeps in the shortest steps there are. Returns the steps
    /// the sweep took, `0` if the run was overtaken.
    fn finish_in_steps(postings: &mut Postings, run: CensusRun) -> usize {
        let Some(mut sweep) = postings.finish_census(run) else {
            return 0;
        };
        let mut steps = 1;
        while !postings.sweep_extents(&mut sweep, passed()) {
            steps += 1;
        }
        steps
    }

    fn groups(postings: &Postings) -> Vec<&str> {
        let mut groups: Vec<&str> = postings
            .placement
            .extents
            .keys()
            .map(|group| group.as_ref())
            .collect();
        groups.sort_unstable();
        groups
    }

    fn assert_key_bytes_kept(postings: &Postings) {
        let placement = &postings.placement;
        assert_eq!(placement.extent_key_bytes, key_bytes(&placement.extents));
    }

    /// `pods` pods of one series each under a forced `pod` label, with every even pod then
    /// deleted. Returns the ids of the odd pods' series.
    fn half_dead_pods(postings: &mut Postings, pods: usize) -> Vec<SeriesRef> {
        let mut reserve = counter();
        let mut alive = Vec::new();
        for i in 0..pods {
            let pod = format!("pod-{i:04}");
            let id = import(postings, &FORCED_POD, &mut reserve, &[("pod", &pod)]);
            if i % 2 == 0 {
                assert!(postings.remove_timeseries(&make_series(id, &[("pod", &pod)])));
            } else {
                alive.push(id);
            }
        }
        alive
    }

    const FORCED_POD: PlacementConfig<'static> = PlacementConfig {
        enabled: true,
        forced_label: Some("pod"),
    };

    /// `n` series in pods of `per_pod`, each with a label of its own, so the index holds more
    /// than `n` terms.
    fn import_wide(
        postings: &mut Postings,
        config: &PlacementConfig,
        reserve: &mut dyn FnMut(u32) -> SeriesRef,
        first: usize,
        n: usize,
        per_pod: usize,
    ) {
        for i in first..first + n {
            let pod = format!("pod-{}", i / per_pod);
            let uid = format!("u{i}");
            import(postings, config, reserve, &[("pod", &pod), ("uid", &uid)]);
        }
    }

    #[test]
    fn a_census_too_large_to_walk_inline_waits_for_the_background() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        // The first census, at 1024 series, walks about 1100 terms: inline.
        import_wide(&mut postings, &AUTO, &mut reserve, 0, 1024, 16);
        assert_eq!(postings.placement.choice(), choice("pod", 16).as_ref());
        assert!(!postings.census_requested());

        // By the next, due at 2048, pods hold 64 and the index has outgrown an inline walk.
        import_wide(&mut postings, &AUTO, &mut reserve, 1024 * 4, 1024, 64);
        assert!(postings.label_index.len() > INLINE_CENSUS_MAX_TERMS);
        assert!(postings.census_requested());
        assert_eq!(
            postings.placement.choice(),
            choice("pod", 16).as_ref(),
            "ids go by the last census meanwhile"
        );

        let mut run = postings.begin_census(None);
        let mut steps = 1;
        while !postings.census_step(&mut run, passed()) {
            steps += 1;
        }
        finish_in_steps(&mut postings, run);
        assert!(steps > 1, "walked in {steps} steps");
        assert!(!postings.census_requested());
        // 64 pods of 16 and 16 of 64: the median group still holds 16.
        assert_eq!(postings.placement.choice(), choice("pod", 16).as_ref());
        assert_eq!(postings.placement.series_at_census, 2048);
        assert_eq!(postings.placement.mints_since_census, 0);
    }

    #[test]
    fn a_census_walked_in_steps_matches_one_walked_at_once() {
        let mut at_once = Postings::default();
        let mut reserve = counter();
        import_fleet(&mut at_once, &AUTO, &mut reserve, 0, 16, scattered(3000));
        let mut stepped = at_once.clone();

        at_once.take_census(None);
        let mut run = stepped.begin_census(None);
        let mut steps = 1;
        while !stepped.census_step(&mut run, passed()) {
            steps += 1;
        }
        finish_in_steps(&mut stepped, run);

        assert!(steps > 1);
        assert_eq!(stepped.placement, at_once.placement);
        assert_eq!(
            stepped.placement.extent_count(),
            3000_usize.div_ceil(16),
            "every pod is alive"
        );
    }

    #[test]
    fn a_stepped_census_keeps_groups_that_mint_during_it_and_drops_dead_ones() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        let forced = PlacementConfig {
            enabled: true,
            forced_label: Some("pod"),
        };
        let doomed = import(&mut postings, &forced, &mut reserve, &[("pod", "doomed")]);
        import(&mut postings, &forced, &mut reserve, &[("pod", "kept")]);
        // Terms that sort after `pod=`, so the walk passes the pods within its first step.
        for i in 0..200 {
            let filler = format!("f{i:03}");
            import(&mut postings, &forced, &mut reserve, &[("zone", &filler)]);
        }
        assert!(postings.remove_timeseries(&make_series(doomed, &[("pod", "doomed")])));

        let mut run = postings.begin_census(Some("pod"));
        assert!(
            !postings.census_step(&mut run, passed()),
            "stopped among the filler"
        );
        // A group whose term the walk has already passed.
        import(&mut postings, &forced, &mut reserve, &[("pod", "arrived")]);
        while !postings.census_step(&mut run, passed()) {}
        finish_in_steps(&mut postings, run);

        assert_eq!(groups(&postings), ["arrived", "kept"]);
        assert_key_bytes_kept(&postings);
    }

    #[test]
    fn a_sweep_in_steps_drops_every_dead_extent_and_no_live_one() {
        let mut postings = Postings::default();
        half_dead_pods(&mut postings, 400);
        assert_eq!(postings.placement.extent_count(), 400);

        let mut run = postings.begin_census(Some("pod"));
        while !postings.census_step(&mut run, None) {}
        let steps = finish_in_steps(&mut postings, run);

        assert!(steps > 1, "swept in {steps} steps");
        let expected: Vec<String> = (1..400).step_by(2).map(|i| format!("pod-{i:04}")).collect();
        assert_eq!(groups(&postings), expected);
        assert_key_bytes_kept(&postings);
    }

    #[test]
    fn a_sweep_keeps_extents_that_mint_while_it_runs() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        half_dead_pods(&mut postings, 400);
        let mut run = postings.begin_census(Some("pod"));
        while !postings.census_step(&mut run, None) {}
        let mut sweep = postings.finish_census(run).unwrap();
        assert!(!postings.sweep_extents(&mut sweep, passed()));

        // A dead group the sweep has yet to reach (the first inserted, so swept last) comes
        // back, and a new group arrives behind the sweep.
        import(
            &mut postings,
            &FORCED_POD,
            &mut reserve,
            &[("pod", "pod-0000")],
        );
        import(&mut postings, &FORCED_POD, &mut reserve, &[("pod", "new")]);
        while !postings.sweep_extents(&mut sweep, passed()) {}

        let groups = groups(&postings);
        assert!(groups.contains(&"pod-0000") && groups.contains(&"new"));
        assert!(!groups.contains(&"pod-0002"));
        assert_eq!(groups.len(), 200 + 2);
        assert_key_bytes_kept(&postings);
    }

    #[test]
    fn a_sweep_overtaken_or_emptied_stops() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        half_dead_pods(&mut postings, 400);
        let mut run = postings.begin_census(Some("pod"));
        while !postings.census_step(&mut run, None) {}
        let mut sweep = postings.finish_census(run).unwrap();
        assert!(!postings.sweep_extents(&mut sweep, passed()));

        // A later census begins: its stamps are not this sweep's, so it drops nothing more.
        let left = postings.placement.extent_count();
        let _later = postings.begin_census(Some("pod"));
        assert!(postings.sweep_extents(&mut sweep, None));
        assert_eq!(postings.placement.extent_count(), left);

        // A change of group label empties the map under a sweep that is still running.
        let mut run = postings.begin_census(Some("pod"));
        while !postings.census_step(&mut run, None) {}
        let mut sweep = postings.finish_census(run).unwrap();
        let zone = PlacementConfig {
            enabled: true,
            forced_label: Some("zone"),
        };
        import(&mut postings, &zone, &mut reserve, &[("zone", "a")]);
        assert!(postings.sweep_extents(&mut sweep, passed()));
        assert_eq!(groups(&postings), ["a"]);
        assert_key_bytes_kept(&postings);
    }

    #[test]
    fn heap_size_counts_the_extents_and_their_keys() {
        let mut postings = Postings::default();
        let empty = postings.placement.heap_size();
        half_dead_pods(&mut postings, 400);
        let filled = postings.placement.heap_size();
        assert!(
            filled
                >= empty + 400 * (size_of::<Box<str>>() + size_of::<Extent>() + "pod-0000".len()),
            "{filled} bytes"
        );
    }

    #[test]
    fn a_census_overtaken_by_a_later_one_is_dropped() {
        let mut postings = Postings::default();
        let mut reserve = counter();
        import_fleet(&mut postings, &OFF, &mut reserve, 0, 16, 0..1024);
        postings.placement.census_requested = true;

        let mut stale_run = postings.begin_census(None);
        // A rebuild (or an inline census) begins after it and finishes first.
        postings.rebuild_placement(Some("namespace"));
        let rebuilt = postings.placement.clone();
        while !postings.census_step(&mut stale_run, None) {}
        assert!(postings.finish_census(stale_run).is_none());

        assert_eq!(postings.placement, rebuilt, "the older run changed nothing");
    }

    /// The prototype's gate: a node that holds a fleet takes a hash-order import of new pods.
    #[test]
    fn a_hash_order_import_stays_close_to_a_packed_one() {
        const PER_POD: usize = 100;
        const HELD: usize = 500 * PER_POD;
        const IMPORTED: usize = 4000 * PER_POD;
        let build = |config: &PlacementConfig, scatter: bool| {
            let mut postings = Postings::default();
            let mut reserve = counter();
            import_fleet(&mut postings, config, &mut reserve, 0, PER_POD, 0..HELD);
            let order: Box<dyn Iterator<Item = usize>> = if scatter {
                Box::new(scattered(IMPORTED))
            } else {
                Box::new(0..IMPORTED)
            };
            import_fleet(&mut postings, config, &mut reserve, 500, PER_POD, order);
            label_heap(&postings)
        };
        let packed = build(&OFF, false);
        let unplaced = build(&OFF, true);
        let placed = build(&AUTO, true);
        // 450k series span 7 chunks, so a scattered list has at most 7 containers: the gap
        // between unplaced and packed is far smaller here than on a real node.
        assert!(
            unplaced * 2 > packed * 3,
            "the scenario must scatter without placement: {unplaced} vs packed {packed}"
        );
        assert!(
            placed * 4 < packed * 5,
            "placed {placed} exceeds 1.25x packed {packed} (unplaced {unplaced})"
        );
    }
}
