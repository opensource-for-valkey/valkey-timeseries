//! A posting list: a set of series ids. One is stored for every term (the series carrying a
//! `label=value` pair), and one is what every read of the index returns.
//!
//! A `Bitmap64` costs about 300 bytes before it holds a second id, and about 60 more for every
//! 65,536-id chunk its ids fall in. Most terms have a handful of series, so on a realistic fleet
//! that fixed cost, not the ids, is most of the label index; and ids that arrive in hash order (a
//! slot import, a `RESTORE` copy) put nearly every id of a small term in a chunk of its own. A
//! short list is therefore a sorted array of ids, 8 bytes each wherever they fall.
//!
//! Nothing outside this module knows which form a list has. A [`PostingList`] has the set
//! functions, operators, iterator and cursor of a `Bitmap64`, each written once here over the two
//! forms, and each takes a list or a bare bitmap on its right. So the query layers combine lists
//! as they would bitmaps, and what is left of a short list is still a short list: testing its ids
//! against the other side builds no bitmap. Lists holding the same ids are equal whatever their
//! forms. A saved list is written in the form it has ([`PostingList::write`]), and a loaded one
//! takes the smaller.
//!
//! The ids stay whole 64-bit values rather than offsets from a base: a dataset may hold ids of
//! several epochs (`ids.rs`), such as one saved by a build that drew an epoch at every start, so
//! a list can span more than an offset could.

use super::PostingsBitmap;
use super::serialization::{DecodeResult, EncodeResult, read_bitmap, write_bitmap};
use crate::common::encoding::{try_read_u8, try_read_uvarint, write_u8, write_uvarint};
use crate::series::SeriesRef;
use crate::series::index::memory::{bitmap_heap_size, bitmap_heap_size_of_ids};
use ahash::AHashSet;
use croaring::bitmap64::{Bitmap64Cursor, Bitmap64Iterator};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::ops::{
    BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, RangeInclusive, Sub, SubAssign,
};

/// Longest list kept as an array. It bounds what inserting into the middle of one moves
/// (1 KiB). A longer list gains little from an array while its ids fall in few 65,536-id
/// chunks: 256 ids over 16 chunks cost the same either way. It would gain where ids are spread
/// over many chunks, as on a node whose id range has grown through churn and slot moves.
pub(super) const MAX_ARRAY_IDS: usize = 128;

/// The byte ahead of a saved list, naming the form that follows.
pub(super) const SAVED_ARRAY: u8 = 0;
pub(super) const SAVED_BITMAP: u8 = 1;

#[derive(Clone, Debug)]
pub struct PostingList(Repr);

#[derive(Clone, Debug)]
enum Repr {
    /// Strictly ascending, at most [`MAX_ARRAY_IDS`]. Sized exactly: the allocator's size classes
    /// already leave room for most appends.
    Array(Box<[SeriesRef]>),
    /// Any length: a list is not turned back when it shrinks, only by [`PostingList::optimize`].
    Bitmap(PostingsBitmap),
}

/// The two forms, borrowed. Every set function is written once over a pair of these, so nothing
/// outside this module needs to know which form a list has.
#[derive(Clone, Copy)]
pub enum Ids<'a> {
    /// Strictly ascending, at most [`MAX_ARRAY_IDS`].
    Array(&'a [SeriesRef]),
    Bitmap(&'a PostingsBitmap),
}

/// What a set function takes on its right: a list, or a bare bitmap such as the stale set.
pub trait AsIds {
    fn as_ids(&self) -> Ids<'_>;
}

impl AsIds for PostingList {
    #[inline]
    fn as_ids(&self) -> Ids<'_> {
        self.ids()
    }
}

impl AsIds for PostingsBitmap {
    #[inline]
    fn as_ids(&self) -> Ids<'_> {
        Ids::Bitmap(self)
    }
}

impl AsIds for Ids<'_> {
    #[inline]
    fn as_ids(&self) -> Ids<'_> {
        *self
    }
}

impl<T: AsIds + Clone> AsIds for Cow<'_, T> {
    #[inline]
    fn as_ids(&self) -> Ids<'_> {
        self.as_ref().as_ids()
    }
}

impl Ids<'_> {
    #[inline]
    fn contains(self, id: SeriesRef) -> bool {
        match self {
            Ids::Array(ids) => ids.binary_search(&id).is_ok(),
            Ids::Bitmap(bitmap) => bitmap.contains(id),
        }
    }

    #[inline]
    fn is_empty(self) -> bool {
        match self {
            Ids::Array(ids) => ids.is_empty(),
            Ids::Bitmap(bitmap) => bitmap.is_empty(),
        }
    }

    #[inline]
    fn cardinality(self) -> u64 {
        match self {
            Ids::Array(ids) => ids.len() as u64,
            Ids::Bitmap(bitmap) => bitmap.cardinality(),
        }
    }
}

impl PostingList {
    /// An empty list. Allocates nothing.
    #[inline]
    pub fn new() -> Self {
        Self(Repr::Array(Box::default()))
    }

    /// A list of `ids`, given in any order.
    pub fn of(ids: &[SeriesRef]) -> Self {
        if ids.len() > MAX_ARRAY_IDS {
            Self(Repr::Bitmap(PostingsBitmap::of(ids)))
        } else if is_ascending(ids) {
            Self(Repr::Array(ids.into()))
        } else {
            Self::from_unsorted(ids.to_vec())
        }
    }

    fn from_unsorted(mut ids: Vec<SeriesRef>) -> Self {
        if !is_ascending(&ids) {
            ids.sort_unstable();
            ids.dedup();
        }
        Self::from_sorted(ids)
    }

    /// `ids` strictly ascending: an array when they fit one.
    fn from_sorted(ids: Vec<SeriesRef>) -> Self {
        if ids.len() > MAX_ARRAY_IDS {
            Self(Repr::Bitmap(PostingsBitmap::of(&ids)))
        } else {
            Self(Repr::Array(ids.into_boxed_slice()))
        }
    }

    /// The smaller form of `bitmap`'s ids. `From<PostingsBitmap>` keeps the bitmap as it is,
    /// which costs nothing and is what a query result wants.
    pub fn from_bitmap(bitmap: PostingsBitmap) -> Self {
        let mut list = Self(Repr::Bitmap(bitmap));
        list.choose_form();
        list
    }

    #[inline]
    fn ids(&self) -> Ids<'_> {
        match &self.0 {
            Repr::Array(ids) => Ids::Array(ids),
            Repr::Bitmap(bitmap) => Ids::Bitmap(bitmap),
        }
    }

    /// The list as a bitmap: borrowed when it is one, built when it is an array.
    pub fn to_bitmap(&self) -> Cow<'_, PostingsBitmap> {
        match &self.0 {
            Repr::Array(ids) => Cow::Owned(PostingsBitmap::of(ids)),
            Repr::Bitmap(bitmap) => Cow::Borrowed(bitmap),
        }
    }

    pub fn into_bitmap(self) -> PostingsBitmap {
        match self.0 {
            Repr::Array(ids) => PostingsBitmap::of(&ids),
            Repr::Bitmap(bitmap) => bitmap,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.ids().is_empty()
    }

    #[inline]
    pub fn cardinality(&self) -> u64 {
        self.ids().cardinality()
    }

    #[inline]
    pub fn contains(&self, id: SeriesRef) -> bool {
        self.ids().contains(id)
    }

    pub fn minimum(&self) -> Option<SeriesRef> {
        match &self.0 {
            Repr::Array(ids) => ids.first().copied(),
            Repr::Bitmap(bitmap) => bitmap.minimum(),
        }
    }

    pub fn maximum(&self) -> Option<SeriesRef> {
        match &self.0 {
            Repr::Array(ids) => ids.last().copied(),
            Repr::Bitmap(bitmap) => bitmap.maximum(),
        }
    }

    /// The ids, ascending.
    #[inline]
    pub fn iter(&self) -> Iter<'_> {
        Iter(match &self.0 {
            Repr::Array(ids) => IterRepr::Array(ids.iter().copied()),
            Repr::Bitmap(bitmap) => IterRepr::Bitmap(bitmap.iter()),
        })
    }

    /// A cursor at the first id. See [`Cursor`].
    #[inline]
    pub fn cursor(&self) -> Cursor<'_> {
        Cursor(match &self.0 {
            Repr::Array(ids) => CursorRepr::Array { ids, at: 0 },
            Repr::Bitmap(bitmap) => CursorRepr::Bitmap(bitmap.cursor()),
        })
    }

    /// The ids both hold.
    ///
    /// A short list is intersected by testing its ids against the other side, which leaves a
    /// short list and builds no bitmap. That holds for ids sharing a chunk too: at
    /// [`MAX_ARRAY_IDS`] or fewer, building their bitmap costs more than testing them all.
    pub fn and(&self, other: &(impl AsIds + ?Sized)) -> Self {
        match (self.ids(), other.as_ids()) {
            (Ids::Array(a), Ids::Array(b)) => match few_and_many(a, b) {
                Some((few, many)) => filtered(few, |id| many.binary_search(&id).is_ok()),
                None => Self::new(),
            },
            (Ids::Array(ids), Ids::Bitmap(bitmap)) | (Ids::Bitmap(bitmap), Ids::Array(ids)) => {
                filtered(ids, |id| bitmap.contains(id))
            }
            (Ids::Bitmap(a), Ids::Bitmap(b)) => a.and(b).into(),
        }
    }

    pub fn and_inplace(&mut self, other: &(impl AsIds + ?Sized)) {
        let other = other.as_ids();
        match (&mut self.0, other) {
            (Repr::Bitmap(mine), Ids::Bitmap(theirs)) => mine.and_inplace(theirs),
            (Repr::Array(mine), Ids::Array(theirs)) => {
                retain(mine, |id| theirs.binary_search(&id).is_ok())
            }
            (Repr::Array(mine), Ids::Bitmap(theirs)) => retain(mine, |id| theirs.contains(id)),
            (Repr::Bitmap(_), Ids::Array(_)) => *self = self.and(&other),
        }
    }

    /// The ids either holds.
    pub fn or(&self, other: &(impl AsIds + ?Sized)) -> Self {
        match (self.ids(), other.as_ids()) {
            (Ids::Array(a), Ids::Array(b)) => Self::from_sorted(merged(a, b, true)),
            (Ids::Array(ids), Ids::Bitmap(bitmap)) | (Ids::Bitmap(bitmap), Ids::Array(ids)) => {
                let mut all = bitmap.clone();
                all.add_many(ids);
                all.into()
            }
            (Ids::Bitmap(a), Ids::Bitmap(b)) => a.or(b).into(),
        }
    }

    pub fn or_inplace(&mut self, other: &(impl AsIds + ?Sized)) {
        let other = other.as_ids();
        match (&mut self.0, other) {
            (Repr::Bitmap(mine), Ids::Bitmap(theirs)) => mine.or_inplace(theirs),
            (Repr::Bitmap(mine), Ids::Array(theirs)) => mine.add_many(theirs),
            // An array is sized exactly, so growing one is building one.
            (Repr::Array(_), _) => {
                if !other.is_empty() {
                    *self = self.or(&other);
                }
            }
        }
    }

    /// The ids exactly one of them holds.
    pub fn xor(&self, other: &(impl AsIds + ?Sized)) -> Self {
        match (self.ids(), other.as_ids()) {
            (Ids::Array(a), Ids::Array(b)) => Self::from_sorted(merged(a, b, false)),
            (Ids::Array(ids), Ids::Bitmap(bitmap)) | (Ids::Bitmap(bitmap), Ids::Array(ids)) => {
                let mut flipped = bitmap.clone();
                flip(&mut flipped, ids);
                flipped.into()
            }
            (Ids::Bitmap(a), Ids::Bitmap(b)) => a.xor(b).into(),
        }
    }

    pub fn xor_inplace(&mut self, other: &(impl AsIds + ?Sized)) {
        let other = other.as_ids();
        match (&mut self.0, other) {
            (Repr::Bitmap(mine), Ids::Bitmap(theirs)) => mine.xor_inplace(theirs),
            (Repr::Bitmap(mine), Ids::Array(theirs)) => flip(mine, theirs),
            (Repr::Array(_), _) => {
                if !other.is_empty() {
                    *self = self.xor(&other);
                }
            }
        }
    }

    /// The list's ids `other` lacks.
    pub fn andnot(&self, other: &(impl AsIds + ?Sized)) -> Self {
        match (self.ids(), other.as_ids()) {
            (Ids::Array(ids), other) => filtered(ids, |id| !other.contains(id)),
            (Ids::Bitmap(bitmap), Ids::Array(ids)) => {
                let mut left = bitmap.clone();
                left.remove_many(ids);
                left.into()
            }
            (Ids::Bitmap(a), Ids::Bitmap(b)) => a.andnot(b).into(),
        }
    }

    /// Drops every id `other` holds.
    pub fn andnot_inplace(&mut self, other: &(impl AsIds + ?Sized)) {
        match (&mut self.0, other.as_ids()) {
            (Repr::Array(mine), other) => retain(mine, |id| !other.contains(id)),
            (Repr::Bitmap(mine), Ids::Array(theirs)) => mine.remove_many(theirs),
            (Repr::Bitmap(mine), Ids::Bitmap(theirs)) => mine.andnot_inplace(theirs),
        }
    }

    /// How many of the list's ids `other` holds.
    pub fn and_cardinality(&self, other: &(impl AsIds + ?Sized)) -> u64 {
        match (self.ids(), other.as_ids()) {
            (Ids::Array(a), Ids::Array(b)) => few_and_many(a, b).map_or(0, |(few, many)| {
                (few.iter().filter(|id| many.binary_search(id).is_ok())).count() as u64
            }),
            (Ids::Array(ids), Ids::Bitmap(bitmap)) | (Ids::Bitmap(bitmap), Ids::Array(ids)) => {
                ids.iter().filter(|&&id| bitmap.contains(id)).count() as u64
            }
            (Ids::Bitmap(a), Ids::Bitmap(b)) => a.and_cardinality(b),
        }
    }

    pub fn or_cardinality(&self, other: &(impl AsIds + ?Sized)) -> u64 {
        self.cardinality() + other.as_ids().cardinality() - self.and_cardinality(other)
    }

    pub fn xor_cardinality(&self, other: &(impl AsIds + ?Sized)) -> u64 {
        self.cardinality() + other.as_ids().cardinality() - 2 * self.and_cardinality(other)
    }

    pub fn andnot_cardinality(&self, other: &(impl AsIds + ?Sized)) -> u64 {
        self.cardinality() - self.and_cardinality(other)
    }

    /// Whether they share an id. Stops at the first one.
    pub fn intersect(&self, other: &(impl AsIds + ?Sized)) -> bool {
        match (self.ids(), other.as_ids()) {
            (Ids::Array(a), Ids::Array(b)) => few_and_many(a, b)
                .is_some_and(|(few, many)| few.iter().any(|id| many.binary_search(id).is_ok())),
            (Ids::Array(ids), Ids::Bitmap(bitmap)) | (Ids::Bitmap(bitmap), Ids::Array(ids)) => {
                ids.iter().any(|&id| bitmap.contains(id))
            }
            (Ids::Bitmap(a), Ids::Bitmap(b)) => a.intersect(b),
        }
    }

    /// Whether `other` holds every id of the list. Stops at the first it lacks.
    pub fn is_subset(&self, other: &(impl AsIds + ?Sized)) -> bool {
        match (self.ids(), other.as_ids()) {
            (Ids::Array(ids), Ids::Array(held)) => {
                ids.len() <= held.len() && ids.iter().all(|id| held.binary_search(id).is_ok())
            }
            (Ids::Array(ids), Ids::Bitmap(held)) => ids.iter().all(|&id| held.contains(id)),
            // A bitmap with more ids than the array fails within the array's length, so this
            // never walks a long one.
            (Ids::Bitmap(bitmap), Ids::Array(ids)) => {
                bitmap.iter().all(|id| ids.binary_search(&id).is_ok())
            }
            (Ids::Bitmap(a), Ids::Bitmap(b)) => a.is_subset(b),
        }
    }

    pub fn is_strict_subset(&self, other: &(impl AsIds + ?Sized)) -> bool {
        self.is_subset(other) && self.cardinality() < other.as_ids().cardinality()
    }

    /// The union of `lists`: the one list that holds anything, borrowed, or a new one.
    ///
    /// Short lists come in key order, not id order: adding them one at a time lands mid-way
    /// into an array container, quadratic below 4,096 ids. Their ids are gathered, put in order
    /// once, and appended; a bitmap is built only when they outgrow an array.
    pub fn fast_or<'a>(lists: impl IntoIterator<Item = &'a Self>) -> Cow<'a, Self> {
        // One loop with one call to the iterator: a union may be over every value of a label, and
        // the filter that picks them is inlined into it. The iterator drives it, so a walk of
        // several ranges is a loop over each, not a check per list of which range it is in. Ids
        // are copied only once a second array turns up.
        let mut gathered: Vec<SeriesRef> = Vec::new();
        let mut array: Option<(&'a Self, &'a [SeriesRef])> = None;
        let mut bitmaps: Option<Cow<'a, Self>> = None;
        // Merges into the owned union, and whether its runs are dealt with.
        let (mut merges, mut settled) = (0u32, false);
        lists.into_iter().for_each(|list| {
            match &list.0 {
                Repr::Array(ids) => {
                    if ids.is_empty() {
                        return;
                    }
                    // One test for each list after the second: a walk can gather a million.
                    if gathered.is_empty() {
                        let Some((_, first)) = array else {
                            array = Some((list, ids));
                            return;
                        };
                        gathered.extend_from_slice(first);
                    }
                    gathered.extend_from_slice(ids);
                }
                Repr::Bitmap(bitmap) => {
                    if !bitmap.is_empty() {
                        bitmaps = Some(match bitmaps.take() {
                            None => Cow::Borrowed(list),
                            Some(Cow::Borrowed(one)) => Cow::Owned(one.or(list)),
                            Some(Cow::Owned(mut acc)) => {
                                // Asked at the third bitmap, then ever less often: the list
                                // with the runs may come later, and each answer costs a walk
                                // of the containers.
                                merges += 1;
                                if !settled && merges.is_power_of_two() {
                                    settled = acc.expand_many_runs();
                                }
                                acc.or_inplace(list);
                                Cow::Owned(acc)
                            }
                        });
                    }
                }
            }
        });
        let Some((only, first)) = array else {
            return bitmaps.unwrap_or_default();
        };
        let Some(bitmaps) = bitmaps else {
            if gathered.is_empty() {
                return Cow::Borrowed(only);
            }
            sort_ids(&mut gathered);
            // Only an array needs the repeats gone: a bitmap drops them as it is built.
            return Cow::Owned(if gathered.len() <= MAX_ARRAY_IDS {
                gathered.dedup();
                Self::from_sorted(gathered)
            } else {
                PostingsBitmap::of(&gathered).into()
            });
        };
        sort_ids(&mut gathered);
        let ids = if gathered.is_empty() {
            first
        } else {
            &gathered[..]
        };
        // An id added to a dense container sets a bit; added to a sparse one, it moves the ids
        // after it. So many ids for a sparse bitmap get one of their own, merged in one pass.
        if ids.len() <= MAX_ARRAY_IDS || bitmaps.is_dense() {
            let mut all = bitmaps.into_owned();
            all.add_many(ids);
            return Cow::Owned(all);
        }
        let ids = Self::from(PostingsBitmap::of(ids));
        // Into whichever side is already owned: the accumulated union can be far larger than
        // the gathered ids, and copying it would cost a second union.
        Cow::Owned(match bitmaps {
            Cow::Owned(all) => all | ids,
            Cow::Borrowed(one) => ids | one,
        })
    }

    /// Undoes the run-optimizing of a union that is about to be merged into again, when its run
    /// containers average many runs: each id merged into one moves the runs after it. Returns
    /// whether that settles it: the runs are gone, or every container is a flat bitset, which
    /// merging leaves one.
    ///
    /// A container of a few long runs is cheaper to merge into as it is, and that is what series
    /// created together leave. The two cost the same at about 500 runs, 4 bytes each.
    fn expand_many_runs(&mut self) -> bool {
        const MANY_RUNS_BYTES: u64 = 2000;
        let Repr::Bitmap(bitmap) = &mut self.0 else {
            return false;
        };
        let stats = bitmap.statistics();
        let runs = stats.n_run_containers;
        if runs == 0 {
            return stats.n_bitset_containers == stats.n_containers;
        }
        stats.n_bytes_run_containers >= runs * MANY_RUNS_BYTES && bitmap.remove_run_compression()
    }

    /// Whether the list averages more ids per 65,536-id chunk of its range than roaring keeps as
    /// a sorted array (4,096), so that most of its containers are flat bitsets.
    fn is_dense(&self) -> bool {
        const MAX_SORTED_IDS: u64 = 4096;
        match (self.minimum(), self.maximum()) {
            (Some(min), Some(max)) => {
                self.cardinality() / MAX_SORTED_IDS > (max >> 16) - (min >> 16)
            }
            _ => false,
        }
    }

    /// The range the ids fill, when they are consecutive and few enough for asking to be cheap.
    ///
    /// Past 4,096 ids a container that is not run-optimized is a flat bitset, and finding its
    /// ends can cost as much as the intersection this is meant to save.
    fn short_run(&self) -> Option<RangeInclusive<SeriesRef>> {
        const MAX_RUN_IDS: u64 = 4096;
        let len = self.cardinality();
        if len > MAX_RUN_IDS {
            return None;
        }
        let (first, last) = (self.minimum()?, self.maximum()?);
        (last - first == len - 1).then_some(first..=last)
    }

    /// Whether the list holds every id of `run`, which is not empty.
    fn holds_run(&self, run: &RangeInclusive<SeriesRef>) -> bool {
        match &self.0 {
            // Ascending without repeats, so a run is held when its ends are its length apart.
            Repr::Array(ids) => ids.binary_search(run.start()).is_ok_and(|at| {
                ids.get(at + (run.end() - run.start()) as usize) == Some(run.end())
            }),
            Repr::Bitmap(bitmap) => bitmap.contains_range(run.clone()),
        }
    }

    pub fn add(&mut self, id: SeriesRef) {
        match &mut self.0 {
            Repr::Bitmap(bitmap) => bitmap.add(id),
            Repr::Array(ids) => {
                // Ids are minted in ascending order, so a new series nearly always goes last.
                let at = match ids.last() {
                    Some(&last) if last >= id => match ids.binary_search(&id) {
                        Ok(_) => return,
                        Err(at) => at,
                    },
                    _ => ids.len(),
                };
                if ids.len() == MAX_ARRAY_IDS {
                    let mut bitmap = PostingsBitmap::of(ids);
                    bitmap.add(id);
                    self.0 = Repr::Bitmap(bitmap);
                    return;
                }
                let mut grown = std::mem::take(ids).into_vec();
                grown.reserve_exact(1);
                grown.insert(at, id);
                *ids = grown.into_boxed_slice();
            }
        }
    }

    /// Adds `ids`, given in any order.
    pub fn add_many(&mut self, ids: &[SeriesRef]) {
        match &mut self.0 {
            Repr::Bitmap(bitmap) => bitmap.add_many(ids),
            Repr::Array(_) => self.or_inplace(&Self::of(ids)),
        }
    }

    #[inline]
    pub fn remove(&mut self, id: SeriesRef) {
        self.remove_checked(id);
    }

    /// Removes `id`, returning whether the list held it.
    pub fn remove_checked(&mut self, id: SeriesRef) -> bool {
        match &mut self.0 {
            Repr::Bitmap(bitmap) => bitmap.remove_checked(id),
            Repr::Array(ids) => {
                let Ok(at) = ids.binary_search(&id) else {
                    return false;
                };
                let mut left = std::mem::take(ids).into_vec();
                left.remove(at);
                *ids = left.into_boxed_slice();
                true
            }
        }
    }

    /// Removes `ids`, given in any order.
    pub fn remove_many(&mut self, ids: &[SeriesRef]) {
        match &mut self.0 {
            Repr::Bitmap(bitmap) => bitmap.remove_many(ids),
            Repr::Array(mine) => {
                // One search of the array per id, however many are given.
                let mut gone = [false; MAX_ARRAY_IDS];
                let mut any = false;
                for id in ids {
                    if let Ok(at) = mine.binary_search(id) {
                        gone[at] = true;
                        any = true;
                    }
                }
                if any {
                    let mut left = std::mem::take(mine).into_vec();
                    let mut gone = gone.iter();
                    left.retain(|_| !gone.next().is_some_and(|&gone| gone));
                    *mine = left.into_boxed_slice();
                }
            }
        }
    }

    #[inline]
    pub fn clear(&mut self) {
        *self = Self::new();
    }

    /// Puts the list in its smaller form and trims it.
    pub fn optimize(&mut self) {
        self.choose_form();
        if let Repr::Bitmap(bitmap) = &mut self.0 {
            bitmap.run_optimize();
            bitmap.shrink_to_fit();
        }
    }

    /// Up to [`MAX_ARRAY_IDS`] ids, whichever form is smaller: ids next to each other pack into
    /// one container, which beats an array from about 40 of them. Depends on the ids alone, so a
    /// list that has not changed keeps its form.
    fn choose_form(&mut self) {
        match &mut self.0 {
            Repr::Array(ids) => {
                if bitmap_heap_size_of_ids(ids) < size_of_val::<[SeriesRef]>(ids) {
                    // It is the smaller form only once its runs are packed.
                    let mut bitmap = PostingsBitmap::of(ids);
                    bitmap.run_optimize();
                    self.0 = Repr::Bitmap(bitmap);
                }
            }
            Repr::Bitmap(bitmap) => {
                if bitmap.cardinality() <= MAX_ARRAY_IDS as u64 {
                    let ids: Box<[SeriesRef]> = bitmap.iter().collect();
                    if bitmap_heap_size_of_ids(&ids) >= size_of_val::<[SeriesRef]>(&ids) {
                        self.0 = Repr::Array(ids);
                    } else {
                        // As above: a loaded bitmap's runs may not be packed.
                        bitmap.run_optimize();
                    }
                }
            }
        }
    }

    /// Appends the list to `buf` in the form it has: a byte naming the form, then the ids.
    pub(super) fn write(&self, buf: &mut Vec<u8>) -> EncodeResult<()> {
        match &self.0 {
            Repr::Array(ids) => {
                write_u8(buf, SAVED_ARRAY);
                write_array(buf, ids)
            }
            Repr::Bitmap(bitmap) => {
                write_u8(buf, SAVED_BITMAP);
                write_bitmap(buf, bitmap)
            }
        }
    }

    /// Reads what [`Self::write`] wrote, advancing `buf` past it, into the smaller form. The
    /// input is not trusted. An empty list is not an error here.
    pub(super) fn read(buf: &mut &[u8]) -> DecodeResult<Self> {
        let mut list = Self(match try_read_u8(buf).map_err(|e| e.to_string())? {
            SAVED_ARRAY => Repr::Array(read_array(buf)?),
            SAVED_BITMAP => Repr::Bitmap(read_bitmap(buf)?),
            form => return Err(format!("unknown posting list form {form}")),
        });
        list.choose_form();
        Ok(list)
    }

    /// Bytes the list holds on the heap: exact for an array, estimated for a bitmap.
    pub fn heap_size(&self) -> usize {
        match &self.0 {
            Repr::Array(ids) => size_of_val::<[SeriesRef]>(ids),
            Repr::Bitmap(bitmap) => bitmap_heap_size(bitmap),
        }
    }

    #[cfg(test)]
    pub(in crate::series::index) fn is_array(&self) -> bool {
        matches!(self.0, Repr::Array(_))
    }
}

impl Default for PostingList {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

/// Keeps the bitmap as it is; [`PostingList::from_bitmap`] picks the smaller form.
impl From<PostingsBitmap> for PostingList {
    #[inline]
    fn from(bitmap: PostingsBitmap) -> Self {
        Self(Repr::Bitmap(bitmap))
    }
}

impl From<&[SeriesRef]> for PostingList {
    fn from(ids: &[SeriesRef]) -> Self {
        Self::of(ids)
    }
}

impl<const N: usize> From<[SeriesRef; N]> for PostingList {
    fn from(ids: [SeriesRef; N]) -> Self {
        Self::of(&ids)
    }
}

impl FromIterator<SeriesRef> for PostingList {
    fn from_iter<I: IntoIterator<Item = SeriesRef>>(ids: I) -> Self {
        Self::from_unsorted(ids.into_iter().collect())
    }
}

impl Extend<SeriesRef> for PostingList {
    fn extend<I: IntoIterator<Item = SeriesRef>>(&mut self, ids: I) {
        match &mut self.0 {
            Repr::Bitmap(bitmap) => bitmap.extend(ids),
            Repr::Array(_) => self.or_inplace(&ids.into_iter().collect::<Self>()),
        }
    }
}

impl<'a> IntoIterator for &'a PostingList {
    type Item = SeriesRef;
    type IntoIter = Iter<'a>;

    #[inline]
    fn into_iter(self) -> Iter<'a> {
        self.iter()
    }
}

/// A list's ids, ascending. See [`PostingList::iter`].
pub struct Iter<'a>(IterRepr<'a>);

enum IterRepr<'a> {
    Array(std::iter::Copied<std::slice::Iter<'a, SeriesRef>>),
    Bitmap(Bitmap64Iterator<'a>),
}

impl Iterator for Iter<'_> {
    type Item = SeriesRef;

    #[inline]
    fn next(&mut self) -> Option<SeriesRef> {
        match &mut self.0 {
            IterRepr::Array(ids) => ids.next(),
            IterRepr::Bitmap(ids) => ids.next(),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            IterRepr::Array(ids) => ids.size_hint(),
            IterRepr::Bitmap(ids) => ids.size_hint(),
        }
    }
}

/// A position in a list, for reading it a buffer at a time from any id on. The two calls a
/// `Bitmap64Cursor` is used for here, with the same meaning.
pub struct Cursor<'a>(CursorRepr<'a>);

enum CursorRepr<'a> {
    Array { ids: &'a [SeriesRef], at: usize },
    Bitmap(Bitmap64Cursor<'a>),
}

impl Cursor<'_> {
    /// Moves to the first id at or after `id`.
    #[inline]
    pub fn reset_at_or_after(&mut self, id: SeriesRef) {
        match &mut self.0 {
            CursorRepr::Array { ids, at } => *at = ids.partition_point(|&held| held < id),
            CursorRepr::Bitmap(cursor) => cursor.reset_at_or_after(id),
        }
    }

    /// Copies the next ids into `dst` and moves past them. Returns how many: fewer than `dst`
    /// holds only at the end of the list.
    #[inline]
    pub fn read_many(&mut self, dst: &mut [SeriesRef]) -> usize {
        match &mut self.0 {
            CursorRepr::Array { ids, at } => {
                let n = dst.len().min(ids.len() - *at);
                dst[..n].copy_from_slice(&ids[*at..*at + n]);
                *at += n;
                n
            }
            CursorRepr::Bitmap(cursor) => cursor.read_many(dst),
        }
    }
}

/// `lists` without repeats, for a union that may be given one list many times: each repeat of a
/// short list would be copied before the union drops it. Repeats that cost next to nothing are
/// let through: a list of a few ids, and a bitmap, which is merged in place.
pub(super) fn without_repeats<'a>(
    lists: impl Iterator<Item = &'a PostingList>,
) -> impl Iterator<Item = &'a PostingList> {
    const FEW: usize = 4;
    let mut seen: AHashSet<*const PostingList> = AHashSet::new();
    lists.filter(move |&list| match &list.0 {
        Repr::Array(ids) if ids.len() > FEW => seen.insert(std::ptr::from_ref(list)),
        _ => true,
    })
}

/// `list` without the ids `masked` holds: what a read may see of it. A borrowed list holding
/// none of them stays borrowed, so only a list that really loses an id is copied.
pub(super) fn mask_cow<'a>(
    list: Cow<'a, PostingList>,
    masked: &PostingsBitmap,
) -> Cow<'a, PostingList> {
    if masked.is_empty() {
        return list;
    }
    match list {
        Cow::Borrowed(list) if !list.intersect(masked) => Cow::Borrowed(list),
        Cow::Borrowed(list) => Cow::Owned(list.andnot(masked)),
        Cow::Owned(mut list) => {
            list.andnot_inplace(masked);
            Cow::Owned(list)
        }
    }
}

fn same_ids(a: Ids<'_>, b: Ids<'_>) -> bool {
    match (a, b) {
        (Ids::Array(a), Ids::Array(b)) => a == b,
        (Ids::Bitmap(a), Ids::Bitmap(b)) => a == b,
        // Stops within the array's length, however long the bitmap.
        (Ids::Array(ids), Ids::Bitmap(bitmap)) | (Ids::Bitmap(bitmap), Ids::Array(ids)) => {
            bitmap.iter().eq(ids.iter().copied())
        }
    }
}

/// Equal when they hold the same ids, whatever their forms.
impl PartialEq for PostingList {
    fn eq(&self, other: &Self) -> bool {
        same_ids(self.ids(), other.ids())
    }
}

impl Eq for PostingList {}

impl PartialEq<PostingsBitmap> for PostingList {
    fn eq(&self, other: &PostingsBitmap) -> bool {
        same_ids(self.ids(), Ids::Bitmap(other))
    }
}

impl PartialEq<PostingList> for PostingsBitmap {
    fn eq(&self, other: &PostingList) -> bool {
        other == self
    }
}

/// The operators a `Bitmap64` has, in the same combinations of owned and borrowed sides. An
/// owned left side is changed in place.
macro_rules! impl_operator {
    ($op:ident::$method:ident, $assign_op:ident::$assign:ident, $fresh:ident, $inplace:ident) => {
        impl $op<&PostingList> for &PostingList {
            type Output = PostingList;

            #[inline]
            fn $method(self, other: &PostingList) -> PostingList {
                self.$fresh(other)
            }
        }

        impl $op<PostingList> for &PostingList {
            type Output = PostingList;

            #[inline]
            fn $method(self, other: PostingList) -> PostingList {
                self.$fresh(&other)
            }
        }

        impl $op<&PostingList> for PostingList {
            type Output = PostingList;

            #[inline]
            fn $method(mut self, other: &PostingList) -> PostingList {
                self.$inplace(other);
                self
            }
        }

        impl $op for PostingList {
            type Output = PostingList;

            #[inline]
            fn $method(mut self, other: PostingList) -> PostingList {
                self.$inplace(&other);
                self
            }
        }

        impl $assign_op<&PostingList> for PostingList {
            #[inline]
            fn $assign(&mut self, other: &PostingList) {
                self.$inplace(other);
            }
        }

        impl $assign_op for PostingList {
            #[inline]
            fn $assign(&mut self, other: PostingList) {
                self.$inplace(&other);
            }
        }
    };
}

impl_operator!(
    BitAnd::bitand,
    BitAndAssign::bitand_assign,
    and,
    and_inplace
);
impl_operator!(BitOr::bitor, BitOrAssign::bitor_assign, or, or_inplace);
impl_operator!(
    BitXor::bitxor,
    BitXorAssign::bitxor_assign,
    xor,
    xor_inplace
);
impl_operator!(Sub::sub, SubAssign::sub_assign, andnot, andnot_inplace);

fn is_ascending(ids: &[SeriesRef]) -> bool {
    ids.windows(2).all(|w| w[0] < w[1])
}

/// The ids every one of `lists` holds: the list itself when there is only one, and none when
/// there are none. Reorders `lists` and may take one out of it.
///
/// A short list settles it alone: each of its ids is tested against all the others, so nothing
/// is learnt about how long they are and no intermediate list is built. Only long lists are put
/// in order, smallest first, and intersected in turn. Either way, a run of ids all of them hold
/// is returned as it was given.
pub(super) fn intersection<'a>(lists: &mut [Cow<'a, PostingList>]) -> Cow<'a, PostingList> {
    if let [only] = lists {
        return std::mem::take(only);
    }
    let shortest = (lists.iter().enumerate())
        .filter_map(|(at, list)| match &list.0 {
            Repr::Array(ids) => Some((ids.len(), at)),
            Repr::Bitmap(_) => None,
        })
        .min();
    if let Some((_, at)) = shortest {
        // One look at a range instead of a test per id, and no copy. Pays from a single id up.
        if let Some(run) = lists[at].short_run()
            && (lists.iter().enumerate()).all(|(i, list)| i == at || list.holds_run(&run))
        {
            return std::mem::take(&mut lists[at]);
        }
        let few = std::mem::take(&mut lists[at]);
        let (before, after) = (&lists[..at], &lists[at + 1..]);
        let in_all = |id| before.iter().chain(after).all(|list| list.contains(id));
        return Cow::Owned(match few {
            Cow::Borrowed(PostingList(Repr::Array(ids))) => filtered(ids, in_all),
            Cow::Owned(PostingList(Repr::Array(mut ids))) => {
                retain(&mut ids, in_all);
                PostingList(Repr::Array(ids))
            }
            _ => unreachable!("the shortest array"),
        });
    }

    lists.sort_by_cached_key(|list| list.cardinality());
    let mut lists = lists.iter_mut().map(std::mem::take);
    let mut found = lists.next().unwrap_or_default();
    // Series created together have consecutive ids, and one look at a range tells whether a
    // list holds them all. Then nothing is lost, and `found` stays as it is, borrowed or not.
    let mut run = found.short_run();
    for list in lists {
        if found.is_empty() {
            break;
        }
        if run.as_ref().is_some_and(|run| list.holds_run(run)) {
            continue;
        }
        run = None;
        // A borrowed first list gets a new one sized to what is left, not a copy to narrow.
        found = Cow::Owned(match found {
            Cow::Borrowed(first) => first.and(&list),
            Cow::Owned(mut found) => {
                found.and_inplace(&list);
                found
            }
        });
    }
    found
}

/// Two arrays, the shorter first, to test its ids against the other. `None` when one ends before
/// the other starts, or is empty: they share no id.
#[inline]
fn few_and_many<'i>(
    a: &'i [SeriesRef],
    b: &'i [SeriesRef],
) -> Option<(&'i [SeriesRef], &'i [SeriesRef])> {
    if a.last()? < b.first()? || b.last()? < a.first()? {
        return None;
    }
    Some(if a.len() <= b.len() { (a, b) } else { (b, a) })
}

/// The ids of an array that pass `keep`, as a list: one allocation, of the size left.
fn filtered(ids: &[SeriesRef], keep: impl Fn(SeriesRef) -> bool) -> PostingList {
    let kept: SmallVec<[SeriesRef; MAX_ARRAY_IDS]> =
        ids.iter().copied().filter(|&id| keep(id)).collect();
    PostingList(Repr::Array(kept.as_slice().into()))
}

/// Drops the ids that fail `keep`. Allocates only when one does.
fn retain(ids: &mut Box<[SeriesRef]>, keep: impl Fn(SeriesRef) -> bool) {
    let Some(first) = ids.iter().position(|&id| !keep(id)) else {
        return;
    };
    let mut left = std::mem::take(ids).into_vec();
    let mut kept = first;
    for at in first + 1..left.len() {
        if keep(left[at]) {
            left[kept] = left[at];
            kept += 1;
        }
    }
    left.truncate(kept);
    *ids = left.into_boxed_slice();
}

/// Two ascending arrays as one: every id (`both`), or those in exactly one of them.
fn merged(a: &[SeriesRef], b: &[SeriesRef], both: bool) -> Vec<SeriesRef> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            Ordering::Less => {
                out.push(a[i]);
                i += 1;
            }
            Ordering::Greater => {
                out.push(b[j]);
                j += 1;
            }
            Ordering::Equal => {
                if both {
                    out.push(a[i]);
                }
                i += 1;
                j += 1;
            }
        }
    }
    out.extend_from_slice(&a[i..]);
    out.extend_from_slice(&b[j..]);
    out
}

/// Adds the `ids` the bitmap lacks and removes the ones it holds.
fn flip(bitmap: &mut PostingsBitmap, ids: &[SeriesRef]) {
    for &id in ids {
        if !bitmap.remove_checked(id) {
            bitmap.add(id);
        }
    }
}

/// Fewest ids [`sort_ids`] orders through a bit per id in their range.
const BITSET_SORT_MIN: usize = 64;

/// Sorts `ids`, the concatenation of many ascending lists. May drop repeats.
///
/// Ids come from a counter, so a union over many of a label's values holds a good part of the
/// ids in its range: marking each in a flat bitset and reading that back is linear, where a sort
/// of hundreds of thousands costs more than the union it feeds. The bitset is never larger than
/// `ids` itself, which leaves a sparse range (few ids, or ids of several epochs) to the sort.
fn sort_ids(ids: &mut Vec<SeriesRef>) {
    if ids.len() < BITSET_SORT_MIN {
        ids.sort();
        return;
    }
    let range = ids.iter().fold(None, |range, &id| match range {
        None => Some((id, id)),
        Some((min, max)) => Some((id.min(min), id.max(max))),
    });
    let Some((min, max)) = range else { return };
    let words = (max - min) / 64 + 1;
    if words > ids.len() as u64 {
        // Stable: it merges the ascending runs, where an unstable sort starts over.
        ids.sort();
        return;
    }
    let mut bits = vec![0u64; words as usize];
    for &id in ids.iter() {
        let at = id - min;
        bits[(at / 64) as usize] |= 1 << (at % 64);
    }
    ids.clear();
    let mut base = min;
    for mut word in bits {
        while word != 0 {
            ids.push(base + u64::from(word.trailing_zeros()));
            word &= word - 1;
        }
        base = base.wrapping_add(64);
    }
}

/// Writes `arr`, strictly ascending, as varints: its length, the first id, then each id's distance
/// from the one before it. Ids less than 128 apart take one byte each.
fn write_array(buf: &mut Vec<u8>, arr: &[SeriesRef]) -> EncodeResult<()> {
    debug_assert!(arr.len() <= MAX_ARRAY_IDS && is_ascending(arr));
    write_uvarint(buf, arr.len() as u64);
    let mut prev = 0;
    for &id in arr {
        write_uvarint(buf, id - prev);
        prev = id;
    }
    Ok(())
}

/// Reads what [`write_array`] wrote, advancing `buf` past it. The input is not trusted: ids that
/// are not strictly ascending, or more of them than an array holds, are an error.
fn read_array(buf: &mut &[u8]) -> DecodeResult<Box<[SeriesRef]>> {
    let count = try_read_uvarint(buf).map_err(|e| e.to_string())?;
    // Checked before anything is allocated for them.
    if count > MAX_ARRAY_IDS as u64 {
        return Err(format!(
            "id array: declared count {count} exceeds maximum {MAX_ARRAY_IDS}"
        ));
    }
    let mut ids: Vec<SeriesRef> = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let delta = try_read_uvarint(buf).map_err(|e| e.to_string())?;
        ids.push(match ids.last() {
            None => delta,
            Some(&prev) if delta == 0 => {
                return Err(format!("id array: zero delta after id {prev}"));
            }
            Some(&prev) => prev
                .checked_add(delta)
                .ok_or_else(|| format!("id array: overflow after id {prev}"))?,
        });
    }
    Ok(ids.into_boxed_slice())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::collections::BTreeSet;

    const CUT: u64 = MAX_ARRAY_IDS as u64;

    /// Ids each in a 65,536-id chunk of its own.
    fn scattered(n: u64) -> impl Iterator<Item = u64> {
        (1..=n).map(|i| i << 20)
    }

    fn list(ids: impl IntoIterator<Item = u64>) -> PostingList {
        let mut list = PostingList::new();
        ids.into_iter().for_each(|id| list.add(id));
        list
    }

    fn ids(list: &PostingList) -> Vec<u64> {
        list.to_bitmap().iter().collect()
    }

    fn encoded(ids: &[u64]) -> Vec<u8> {
        let mut buf = Vec::new();
        write_array(&mut buf, ids).unwrap();
        buf
    }

    #[test]
    fn arrays_round_trip() {
        let epoch = 0xABCDEF << 40;
        let mut cases: Vec<Vec<u64>> = vec![
            vec![],
            vec![0],
            vec![u64::MAX],
            vec![7, 9],
            vec![0, 1, u64::MAX],
            (epoch..epoch + CUT).collect(),
            scattered(CUT).collect(),
            (1..=60).chain(epoch..epoch + 60).collect(),
        ];
        let mut rng = StdRng::seed_from_u64(1109);
        for spread in [200, 1 << 20, u64::MAX] {
            let set: BTreeSet<u64> = (0..CUT).map(|_| rng.random_range(0..spread)).collect();
            cases.push(set.into_iter().collect());
        }
        for ids in cases {
            let mut buf = encoded(&ids);
            buf.extend_from_slice(b"tail");
            let mut rest = buf.as_slice();
            assert_eq!(&read_array(&mut rest).unwrap()[..], &ids[..]);
            assert_eq!(rest, b"tail", "{ids:?}");
        }
    }

    #[test]
    fn nearby_ids_take_a_byte_each() {
        let buf = encoded(&(0..CUT).map(|i| 1 + i * 127).collect::<Vec<_>>());
        assert_eq!(
            buf.len() as u64,
            2 + CUT,
            "two bytes of count, then the ids"
        );
    }

    #[test]
    fn reading_an_array_rejects_what_writing_never_emits() {
        let error = |count: u64, deltas: &[u64]| {
            let mut buf = Vec::new();
            write_uvarint(&mut buf, count);
            deltas.iter().for_each(|&d| write_uvarint(&mut buf, d));
            read_array(&mut buf.as_slice()).unwrap_err()
        };
        assert!(error(CUT + 1, &[1; 129]).contains("exceeds maximum"));
        assert!(error(u64::MAX, &[1]).contains("exceeds maximum"));
        assert!(error(2, &[5, 0]).contains("zero delta"));
        assert!(error(2, &[0, 0]).contains("zero delta"));
        assert!(error(2, &[u64::MAX, 1]).contains("overflow"));

        let whole = encoded(&[3, 900, 1 << 30, 1 << 50]);
        for len in 0..whole.len() {
            assert!(read_array(&mut &whole[..len]).is_err(), "{len} bytes");
        }
    }

    /// A saved list loads as the same ids, in the form maintenance would give it, whichever form
    /// it was saved in.
    #[test]
    fn a_saved_list_loads_in_its_smaller_form() {
        for n in [0, 1, 2, 43, 44, 64, CUT, CUT + 1, 1000] {
            for step in [1, 2, 700, 1 << 20] {
                let ids: Vec<u64> = (0..n).map(|i| 5 + i * step).collect();
                let mut settled = PostingList::of(&ids);
                settled.optimize();
                for saved in [
                    PostingList::of(&ids),
                    PostingList::from(PostingsBitmap::of(&ids)),
                    settled.clone(),
                ] {
                    let mut buf = Vec::new();
                    saved.write(&mut buf).unwrap();
                    buf.extend_from_slice(b"tail");
                    let mut rest = buf.as_slice();
                    let loaded = PostingList::read(&mut rest).unwrap();
                    assert_eq!(rest, b"tail");
                    assert_holds(&loaded, &ids);
                    assert_eq!(
                        loaded.is_array(),
                        settled.is_array(),
                        "{n} ids {step} apart"
                    );
                    if n <= CUT {
                        assert!(
                            loaded.heap_size() <= 8 * ids.len(),
                            "{n} ids {step} apart take {} bytes",
                            loaded.heap_size()
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn a_list_becomes_a_bitmap_past_the_limit() {
        let mut l = list(scattered(CUT));
        assert!(l.is_array());
        l.add(1 << 20);
        assert!(l.is_array(), "an id it already holds adds nothing");
        l.add(5);
        assert!(!l.is_array());
        assert_eq!(ids(&l)[..2], [5, 1 << 20]);
        assert_eq!(l.cardinality(), CUT + 1);
    }

    #[test]
    fn optimizing_picks_the_smaller_form() {
        // Consecutive ids share one container.
        let mut packed = list(1..=100);
        assert!(packed.is_array());
        packed.optimize();
        assert!(!packed.is_array());
        assert_eq!(ids(&packed), (1..=100).collect::<Vec<_>>());

        // Too few to pay for a bitmap, however close together.
        let mut few = list(1..=8);
        few.optimize();
        assert!(few.is_array());

        // One removal does not turn a bitmap back; the optimizer does.
        let mut shrunk = list(scattered(CUT + 1));
        assert!(shrunk.remove_checked(1 << 20));
        assert!(!shrunk.is_array());
        shrunk.optimize();
        assert!(shrunk.is_array());
        assert_eq!(shrunk.cardinality(), CUT);
    }

    #[test]
    fn optimizing_settles_at_once() {
        for n in 1..=CUT + 2 {
            for step in [1, 2, 700, 1 << 20] {
                let mut l = list((1..=n).map(|i| i * step));
                l.optimize();
                let form = l.is_array();
                l.optimize();
                assert_eq!(l.is_array(), form, "{n} ids {step} apart");
            }
        }
    }

    #[test]
    fn lists_compare_by_their_ids() {
        let array = list(1..=100);
        let mut bitmap = array.clone();
        bitmap.optimize();
        assert!(array.is_array() && !bitmap.is_array());
        assert_eq!(array, bitmap);
        assert_eq!(bitmap, array);
        bitmap.remove_checked(7);
        assert_ne!(array, bitmap);
        bitmap.add(200);
        assert_ne!(array, bitmap, "as many ids, but not the same ones");
    }

    /// Every operation, against a set, with ids of two epochs and lists that cross the limit
    /// both ways.
    #[test]
    fn operations_match_a_set() {
        let mut rng = StdRng::seed_from_u64(235);
        for round in 0..60 {
            let spread = [40, 400, 1 << 34][round % 3];
            let first = rng.random_range(1..spread);
            let (mut list, mut set) = (PostingList::of(&[first]), BTreeSet::from([first]));
            for step in 0..600 {
                let epoch = u64::from(rng.random_bool(0.3)) << 41;
                let id = epoch + rng.random_range(1..spread);
                // Grow for half the round, then shrink.
                match rng.random_range(0..100) {
                    0..=1 => list.optimize(),
                    2 => {
                        let gone: Vec<u64> = set.iter().copied().step_by(3).collect();
                        list.andnot_inplace(&PostingsBitmap::of(&gone));
                        gone.iter().for_each(|id| {
                            set.remove(id);
                        });
                    }
                    n if (n < 75) == (step < 300) => {
                        list.add(id);
                        set.insert(id);
                    }
                    _ => {
                        let id = set.iter().copied().nth(step % 7).unwrap_or(id);
                        assert_eq!(list.remove_checked(id), set.remove(&id));
                        assert!(!list.remove_checked(id));
                    }
                }
                assert_eq!(list.cardinality(), set.len() as u64);
                assert_eq!(list.is_empty(), set.is_empty());
                assert_eq!(list.contains(id), set.contains(&id));
            }
            let expected: Vec<u64> = set.iter().copied().collect();
            assert_eq!(ids(&list), expected);
            let other: Vec<u64> = expected.iter().copied().step_by(2).chain([3]).collect();
            let common = other.iter().filter(|id| set.contains(id)).count();
            let held: BTreeSet<u64> = other.iter().copied().collect();
            let common = common - (other.len() - held.len());
            assert_eq!(
                list.and_cardinality(&PostingsBitmap::of(&other)),
                common as u64
            );
            assert_eq!(
                PostingList::from_bitmap(PostingsBitmap::of(&expected)),
                list
            );
        }
    }

    /// Sets that between them cover both forms, both ways of intersecting an array, two epochs,
    /// and lists either side of the limit.
    fn catalog() -> Vec<BTreeSet<u64>> {
        let mut rng = StdRng::seed_from_u64(64);
        let mut sets: Vec<BTreeSet<u64>> = vec![
            BTreeSet::new(),
            BTreeSet::from([7]),
            BTreeSet::from([3 << 20]),
            // One chunk, many ids.
            (1..=100).collect(),
            (50..=CUT + 60).collect(),
            scattered(40).collect(),
            scattered(CUT).collect(),
            scattered(CUT + 9).collect(),
            scattered(30)
                .map(|id| id + (1 << 41))
                .chain(1..=20)
                .collect(),
        ];
        for spread in [200, 1 << 30] {
            for n in [5, 90, 400] {
                sets.push((0..n).map(|_| rng.random_range(1..spread)).collect());
            }
        }
        sets
    }

    /// `set` as a bitmap and, when it is short enough, as an array.
    fn forms(set: &BTreeSet<u64>) -> Vec<PostingList> {
        let sorted: Vec<u64> = set.iter().copied().collect();
        let bitmap = PostingList::from(PostingsBitmap::of(&sorted));
        assert!(!bitmap.is_array());
        let mut forms = vec![bitmap];
        if sorted.len() <= MAX_ARRAY_IDS {
            let array = PostingList::of(&sorted);
            assert!(array.is_array());
            forms.push(array);
        }
        forms
    }

    /// Checks that `list` holds exactly `expected` and keeps what an array promises.
    #[track_caller]
    fn assert_holds<'s>(list: &PostingList, expected: impl IntoIterator<Item = &'s u64>) {
        let expected: Vec<u64> = expected.into_iter().copied().collect();
        assert_eq!(list.iter().collect::<Vec<_>>(), expected);
        assert_eq!(list.cardinality(), expected.len() as u64);
        if let Repr::Array(ids) = &list.0 {
            assert!(ids.len() <= MAX_ARRAY_IDS);
            assert!(ids.windows(2).all(|w| w[0] < w[1]));
        }
    }

    #[test]
    fn set_functions_match_a_set_in_every_pair_of_forms() {
        let sets = catalog();
        for a_set in &sets {
            for b_set in &sets {
                let and: Vec<u64> = a_set.intersection(b_set).copied().collect();
                let or: Vec<u64> = a_set.union(b_set).copied().collect();
                let xor: Vec<u64> = a_set.symmetric_difference(b_set).copied().collect();
                let andnot: Vec<u64> = a_set.difference(b_set).copied().collect();
                for a in forms(a_set) {
                    for b in forms(b_set) {
                        assert_holds(&a.and(&b), &and);
                        assert_holds(&a.or(&b), &or);
                        assert_holds(&a.xor(&b), &xor);
                        assert_holds(&a.andnot(&b), &andnot);

                        assert_eq!(a.and_cardinality(&b), and.len() as u64);
                        assert_eq!(a.or_cardinality(&b), or.len() as u64);
                        assert_eq!(a.xor_cardinality(&b), xor.len() as u64);
                        assert_eq!(a.andnot_cardinality(&b), andnot.len() as u64);

                        assert_eq!(a.intersect(&b), !and.is_empty());
                        assert_eq!(a.is_subset(&b), a_set.is_subset(b_set));
                        assert_eq!(
                            a.is_strict_subset(&b),
                            a_set.is_subset(b_set) && a_set != b_set
                        );
                        assert_eq!(a == b, a_set == b_set);

                        let mut narrowed = a.clone();
                        narrowed.and_inplace(&b);
                        assert_holds(&narrowed, &and);
                        let mut widened = a.clone();
                        widened.or_inplace(&b);
                        assert_holds(&widened, &or);
                        let mut flipped = a.clone();
                        flipped.xor_inplace(&b);
                        assert_holds(&flipped, &xor);
                        let mut cut = a.clone();
                        cut.andnot_inplace(&b);
                        assert_holds(&cut, &andnot);
                    }
                }
            }
        }
    }

    /// The stale and hidden sets are bare bitmaps: a list takes one on the right as it is.
    #[test]
    fn set_functions_take_a_bare_bitmap() {
        let sets = catalog();
        for a_set in &sets {
            for b_set in &sets {
                let b: PostingsBitmap = b_set.iter().copied().collect();
                for a in forms(a_set) {
                    assert_holds(&a.and(&b), a_set.intersection(b_set));
                    assert_holds(&a.or(&b), a_set.union(b_set));
                    assert_holds(&a.xor(&b), a_set.symmetric_difference(b_set));
                    assert_holds(&a.andnot(&b), a_set.difference(b_set));
                    assert_eq!(
                        a.and_cardinality(&b),
                        a_set.intersection(b_set).count() as u64
                    );
                    assert_eq!(a.is_subset(&b), a_set.is_subset(b_set));
                    assert_eq!(a.intersect(&b), !a_set.is_disjoint(b_set));
                    assert_eq!(a == b, a_set == b_set);
                    let mut all = a.clone();
                    all.or_inplace(&b);
                    assert_holds(&all, a_set.union(b_set));
                }
            }
        }
    }

    #[test]
    fn operators_match_the_set_functions() {
        let sets = catalog();
        for a_set in &sets {
            for b_set in &sets {
                for a in forms(a_set) {
                    for b in forms(b_set) {
                        let (and, or) = (a.and(&b), a.or(&b));
                        let (xor, andnot) = (a.xor(&b), a.andnot(&b));

                        assert_eq!(&a & &b, and);
                        assert_eq!(a.clone() & &b, and);
                        assert_eq!(&a & b.clone(), and);
                        assert_eq!(a.clone() & b.clone(), and);

                        assert_eq!(&a | &b, or);
                        assert_eq!(a.clone() | &b, or);
                        assert_eq!(&a | b.clone(), or);
                        assert_eq!(a.clone() | b.clone(), or);

                        assert_eq!(&a ^ &b, xor);
                        assert_eq!(a.clone() ^ &b, xor);
                        assert_eq!(&a ^ b.clone(), xor);
                        assert_eq!(a.clone() ^ b.clone(), xor);

                        assert_eq!(&a - &b, andnot);
                        assert_eq!(a.clone() - &b, andnot);
                        assert_eq!(&a - b.clone(), andnot);
                        assert_eq!(a.clone() - b.clone(), andnot);

                        let mut l = a.clone();
                        l &= &b;
                        assert_eq!(l, and);
                        let mut l = a.clone();
                        l &= b.clone();
                        assert_eq!(l, and);
                        let mut l = a.clone();
                        l |= &b;
                        assert_eq!(l, or);
                        let mut l = a.clone();
                        l |= b.clone();
                        assert_eq!(l, or);
                        let mut l = a.clone();
                        l ^= &b;
                        assert_eq!(l, xor);
                        let mut l = a.clone();
                        l ^= b.clone();
                        assert_eq!(l, xor);
                        let mut l = a.clone();
                        l -= &b;
                        assert_eq!(l, andnot);
                        let mut l = a.clone();
                        l -= b.clone();
                        assert_eq!(l, andnot);
                    }
                }
            }
        }
    }

    /// Scattered ids are tested against the other side one at a time, and what is left of a
    /// short list is still a short list: no bitmap is built on the way.
    #[test]
    fn intersecting_a_short_list_leaves_a_short_list() {
        let few = PostingList::of(&[1 << 20, 5 << 20, 9 << 20]);
        let many = PostingList::from(PostingsBitmap::from_range(0..(6 << 20)));
        assert!(few.and(&many).is_array());
        assert!(many.and(&few).is_array());
        assert!(few.andnot(&many).is_array());
        let mut narrowed = few.clone();
        narrowed &= &many;
        assert!(narrowed.is_array());
        assert_holds(&narrowed, &[1 << 20, 5 << 20]);
        let mut wide = many.clone();
        wide &= &few;
        assert!(wide.is_array(), "what is left fits an array");
        assert_holds(&wide, &[1 << 20, 5 << 20]);
    }

    /// Every way to hold each of three sets, borrowed and owned, in any order.
    #[test]
    fn an_intersection_of_several_lists_holds_what_all_of_them_do() {
        assert!(intersection(&mut []).is_empty());
        let mut rng = StdRng::seed_from_u64(7);
        let sets = catalog();
        for _ in 0..4_000 {
            let picked: Vec<&BTreeSet<u64>> = (0..rng.random_range(1..=4))
                .map(|_| &sets[rng.random_range(0..sets.len())])
                .collect();
            let want: Vec<u64> = (picked[0].iter().copied())
                .filter(|id| picked.iter().all(|set| set.contains(id)))
                .collect();
            let held: Vec<PostingList> = (picked.iter())
                .map(|set| {
                    let mut forms = forms(set);
                    forms.swap_remove(rng.random_range(0..forms.len()))
                })
                .collect();
            let mut lists: Vec<Cow<PostingList>> = (held.iter())
                .map(|list| match rng.random_bool(0.5) {
                    true => Cow::Borrowed(list),
                    false => Cow::Owned(list.clone()),
                })
                .collect();
            let any_array = held.iter().any(PostingList::is_array);
            let found = intersection(&mut lists);
            assert_holds(&found, &want);
            if any_array {
                assert!(found.is_array(), "a short list leaves a short list");
            }
        }
    }

    /// Long lists alone: a stored list the others hold is returned, not copied, wherever it is
    /// given. One id missing from any of them and it is not.
    #[test]
    fn an_intersection_borrows_a_bitmap_every_other_list_holds() {
        let bitmap = |ids: std::ops::Range<u64>| PostingList::from(PostingsBitmap::from_range(ids));
        let few = bitmap(70_000..70_200);
        let (more, most) = (bitmap(60_000..80_000), bitmap(0..200_000));
        let mut gapped = most.clone();
        gapped.remove(70_199);
        for optimized in [false, true] {
            let mut lists = [&few, &more, &most, &gapped].map(PostingList::clone);
            if optimized {
                lists.iter_mut().for_each(PostingList::optimize);
            }
            let [few, more, most, gapped] = &lists;
            let borrowed = |given: &[&PostingList]| {
                let mut given: Vec<Cow<PostingList>> =
                    given.iter().map(|&list| Cow::Borrowed(list)).collect();
                let found = intersection(&mut given);
                (
                    matches!(found, Cow::Borrowed(list) if std::ptr::eq(list, few)),
                    found.cardinality(),
                )
            };
            assert_eq!(borrowed(&[few, most]), (true, 200));
            assert_eq!(borrowed(&[most, few]), (true, 200));
            assert_eq!(borrowed(&[most, few, more]), (true, 200));
            assert_eq!(borrowed(&[few, few]), (true, 200));
            assert_eq!(borrowed(&[few, gapped]), (false, 199));
            assert_eq!(borrowed(&[few, more, gapped]), (false, 199));
        }
    }

    /// The same for a short list of consecutive ids, whichever form the others have.
    #[test]
    fn an_intersection_borrows_a_short_run_every_other_list_holds() {
        let few = PostingList::from_iter(70_000..70_064);
        let array = PostingList::from_iter(69_990..70_070);
        let long = PostingList::from(PostingsBitmap::from_range(0..200_000));
        let mut gapped = long.clone();
        gapped.remove(70_063);
        assert!(few.is_array() && array.is_array() && !long.is_array());
        let kept = |given: &[&PostingList]| {
            let mut given: Vec<Cow<PostingList>> =
                given.iter().map(|&list| Cow::Borrowed(list)).collect();
            let found = intersection(&mut given);
            (
                matches!(found, Cow::Borrowed(list) if std::ptr::eq(list, &few)),
                found.cardinality(),
            )
        };
        assert_eq!(kept(&[&few, &long]), (true, 64));
        assert_eq!(kept(&[&long, &few]), (true, 64));
        assert_eq!(kept(&[&long, &few, &array]), (true, 64));
        assert_eq!(kept(&[&few, &gapped]), (false, 63));
        assert_eq!(kept(&[&long, &gapped, &few]), (false, 63));
    }

    /// Runs of ids at the edges of a chunk, of the length limit and of the id space, against
    /// lists that hold them all or lack one, in each order and ownership.
    #[test]
    fn intersecting_runs_of_ids_matches_a_set() {
        let run = |first: u64, len: u64| (first..=first + (len - 1)).collect::<BTreeSet<u64>>();
        let end = |len: u64| run(u64::MAX - (len - 1), len);
        let without = |mut set: BTreeSet<u64>, id: u64| {
            assert!(set.remove(&id));
            set
        };
        let sets = [
            run(1, 200),
            run(0, 201),
            run(1, 31),
            run(1, 32),
            run(1, 100),
            without(run(1, 100), 50),
            without(run(0, 120), 100),
            run(65_500, 100),
            end(100),
            without(end(101), u64::MAX),
            run(1, 5_000),
            without(run(1, 5_000), 1),
            without(run(1, 5_000), 100),
            without(run(1, 5_000), 200),
            without(run(1, 200), 100),
            run(65_400, 300),
            run(65_000, 4_095),
            run(65_000, 4_096),
            run(65_000, 4_097),
            without(run(60_000, 20_000), 65_536),
            end(200),
            end(5_000),
            without(end(5_000), u64::MAX),
        ];
        for a_set in &sets {
            for b_set in &sets {
                let want: Vec<u64> = a_set.intersection(b_set).copied().collect();
                // Each a bitmap, an array when it can be one, and the form maintenance picks.
                for (form, optimized) in [(0, false), (1, false), (0, true)] {
                    let [a, b] = [a_set, b_set].map(|set| {
                        let mut forms = forms(set);
                        let mut list = forms.swap_remove(form.min(forms.len() - 1));
                        if optimized {
                            list.optimize();
                        }
                        list
                    });
                    for (own_a, own_b) in [(false, false), (true, false), (false, true)] {
                        let cow = |list, own| match own {
                            true => Cow::Owned(PostingList::clone(list)),
                            false => Cow::Borrowed(list),
                        };
                        let mut lists = [cow(&a, own_a), cow(&b, own_b)];
                        assert_holds(&intersection(&mut lists), &want);
                        let mut lists = [cow(&a, own_a), cow(&b, own_b), cow(&a, own_b)];
                        assert_holds(&intersection(&mut lists), &want);
                        let bitmap = forms(b_set).swap_remove(0);
                        let mut lists = [cow(&bitmap, own_b), cow(&a, own_a)];
                        assert_holds(&intersection(&mut lists), &want);
                    }
                }
            }
        }
    }

    #[test]
    fn a_union_borrows_the_only_list_that_holds_anything() {
        let empty = PostingList::new();
        for only in [
            PostingList::of(&[3, 9]),
            PostingList::from(PostingsBitmap::from_range(0..500)),
        ] {
            let union = PostingList::fast_or([&empty, &only, &empty]);
            assert!(matches!(union, Cow::Borrowed(list) if std::ptr::eq(list, &only)));
        }
    }

    /// A saved list is read back as a bitmap that has not been run-optimized. Whichever form is
    /// kept is no larger than an array of the ids.
    #[test]
    fn a_loaded_short_list_is_no_larger_than_an_array() {
        for n in 1..=CUT {
            for step in [1, 2, 70_000] {
                let ids: Vec<u64> = (0..n).map(|i| 5 + i * step).collect();
                let loaded = PostingList::from_bitmap(PostingsBitmap::of(&ids));
                assert_holds(&loaded, &ids);
                assert!(
                    loaded.heap_size() <= size_of_val(&ids[..]),
                    "{n} ids {step} apart: {} bytes",
                    loaded.heap_size()
                );
            }
        }
    }

    #[test]
    fn repeats_of_all_but_the_shortest_lists_are_left_out() {
        let (one, many) = (PostingList::of(&[7]), list(1..=100));
        let same_ids = many.clone();
        let given = [&many, &one, &many, &same_ids, &one, &many];
        let left: Vec<*const PostingList> = without_repeats(given.into_iter())
            .map(std::ptr::from_ref)
            .collect();
        assert_eq!(left, [&many, &one, &same_ids, &one].map(std::ptr::from_ref));
    }

    /// Merging into a container of many runs moves the runs after each id, so a union of several
    /// bitmaps expands it first. One of a few long runs stays packed: that is cheaper to merge.
    #[test]
    fn a_union_expands_only_containers_of_many_runs() {
        let packed = |ids: &mut dyn Iterator<Item = u64>| {
            let mut bitmap: PostingsBitmap = ids.collect();
            bitmap.run_optimize();
            assert!(bitmap.statistics().n_run_containers > 0);
            PostingList::from(bitmap)
        };
        let runs = |list: &PostingList| list.to_bitmap().statistics().n_run_containers;
        let few =
            |first: u64| PostingList::from(PostingsBitmap::from_iter((first..9_000).step_by(90)));

        let gapped = packed(&mut (0..9_000).filter(|id| id % 10 != 0));
        let lists = [gapped, few(0), few(10), few(20)];
        for count in 2..=lists.len() {
            let union = PostingList::fast_or(&lists[..count]);
            let want: BTreeSet<u64> = lists[..count].iter().flatten().collect();
            assert_holds(&union, &want);
            assert_eq!(runs(&union) == 0, count > 2, "{count} lists");
        }

        // The list with the runs need not come first.
        let [gapped, a, b, c] = &lists;
        let union = PostingList::fast_or([a, b, gapped, c]);
        assert_eq!(runs(&union), 0);
        assert_holds(&union, &lists.iter().flatten().collect::<BTreeSet<u64>>());

        let blocks: Vec<PostingList> = (0..5)
            .map(|i| packed(&mut (i * 2_000..i * 2_000 + 1_500)))
            .collect();
        let union = PostingList::fast_or(&blocks);
        assert_eq!(runs(&union), 1);
        assert_holds(&union, &blocks.iter().flatten().collect::<BTreeSet<u64>>());
    }

    /// Short lists joined to bitmaps, dense and sparse, that one list left or several.
    #[test]
    fn a_union_of_short_lists_and_bitmaps_holds_every_id() {
        let dense: Vec<u64> = (0..60_000).collect();
        let sparse: Vec<u64> = (0..200_000).step_by(100).collect();
        let more: Vec<u64> = (7..200_000).step_by(90).collect();
        let bitmap = |ids: &[u64]| PostingList::from(PostingsBitmap::of(ids));
        assert!(bitmap(&dense).is_dense());
        assert!(!bitmap(&sparse).is_dense());
        assert!(!PostingList::new().is_dense());

        for bitmaps in [
            vec![&dense],
            vec![&sparse],
            vec![&sparse, &more],
            vec![&dense, &sparse],
        ] {
            // One short list, a few, and more ids than an array holds.
            for shorts in [1u64, 5, 40] {
                let mut lists: Vec<PostingList> = (0..shorts)
                    .map(|i| (0..20).map(|k| (shorts - i) * 5_003 + k * 11).collect())
                    .collect();
                lists.extend(bitmaps.iter().map(|ids| bitmap(ids)));
                let want: BTreeSet<u64> = lists.iter().flatten().collect();
                assert_holds(&PostingList::fast_or(&lists), &want);
                lists.reverse();
                assert_holds(&PostingList::fast_or(&lists), &want);
            }
        }
    }

    /// Ids sharing a chunk, at every length an array has, against a bitmap holding all, half or
    /// none of them.
    #[test]
    fn intersecting_adjacent_ids_with_a_bitmap() {
        let all = PostingList::from(PostingsBitmap::from_range(0..10_000));
        let even = PostingList::from(PostingsBitmap::of(
            &(0..10_000).step_by(2).collect::<Vec<u64>>(),
        ));
        let none = PostingList::from(PostingsBitmap::from_range(20_000..30_000));
        for n in 0..=CUT {
            let few = list(500..500 + n);
            assert!(few.is_array());
            for bitmap in [&all, &even, &none] {
                assert!(!bitmap.is_array());
                let want: Vec<u64> = (500..500 + n).filter(|&id| bitmap.contains(id)).collect();
                assert_holds(&few.and(bitmap), &want);
                assert_holds(&bitmap.and(&few), &want);
                let mut narrowed = few.clone();
                narrowed.and_inplace(bitmap);
                assert_holds(&narrowed, &want);
                let mut narrowed = bitmap.clone();
                narrowed.and_inplace(&few);
                assert_holds(&narrowed, &want);
            }
        }
    }

    #[test]
    fn sort_ids_orders_dense_sparse_and_multi_epoch_ids() {
        let scramble = |n: u64, spread: u64| (0..n).map(move |i| (i * 7919 % n) * spread + 1);
        let epoch = 5 << 40;
        let min = BITSET_SORT_MIN as u64;
        let cases: Vec<Vec<u64>> = vec![
            vec![],
            vec![9],
            scramble(50, 1).collect(),
            // Either side of the bitset's length and density limits.
            scramble(min - 1, 1).collect(),
            scramble(min, 1).collect(),
            scramble(min, 63).collect(),
            scramble(min, 65).collect(),
            scramble(5_000, 63).collect(),
            scramble(5_000, 65).collect(),
            scramble(5_000, 1).chain(scramble(5_000, 1)).collect(),
            scramble(3_000, 2).map(|id| epoch + id).collect(),
            scramble(3_000, 2).chain([epoch + 1]).collect(),
            scramble(3_000, 1).map(|id| u64::MAX - id + 1).collect(),
        ];
        for (i, case) in cases.into_iter().enumerate() {
            let want: BTreeSet<u64> = case.iter().copied().collect();
            let mut got = case;
            sort_ids(&mut got);
            assert!(got.is_sorted(), "case {i}");
            got.dedup();
            assert!(got.into_iter().eq(want), "case {i}");
        }
    }

    #[test]
    fn a_list_is_read_in_ascending_order() {
        for set in catalog() {
            let sorted: Vec<u64> = set.iter().copied().collect();
            for list in forms(&set) {
                assert_eq!(list.iter().collect::<Vec<_>>(), sorted);
                assert_eq!((&list).into_iter().collect::<Vec<_>>(), sorted);
                assert_eq!(list.minimum(), sorted.first().copied());
                assert_eq!(list.maximum(), sorted.last().copied());

                // In buffers smaller than the list, from the start.
                let mut cursor = list.cursor();
                let (mut read, mut buf) = (Vec::new(), [0u64; 7]);
                loop {
                    let n = cursor.read_many(&mut buf);
                    read.extend_from_slice(&buf[..n]);
                    if n < buf.len() {
                        break;
                    }
                }
                assert_eq!(read, sorted);
                assert_eq!(cursor.read_many(&mut buf), 0, "nothing after the end");

                // From any id on: one the list holds, one it lacks, one past its end.
                let starts = sorted
                    .iter()
                    .flat_map(|&id| [id, id + 1])
                    .chain([0, u64::MAX]);
                for start in starts.step_by(5) {
                    let mut cursor = list.cursor();
                    cursor.reset_at_or_after(start);
                    let mut buf = [0u64; 4];
                    let n = cursor.read_many(&mut buf);
                    let expected: Vec<u64> = set.range(start..).copied().take(4).collect();
                    assert_eq!(buf[..n], expected[..], "from {start}");
                }
            }
        }
    }

    #[test]
    fn lists_are_built_from_ids_in_any_order() {
        assert!(PostingList::new().is_empty());
        assert!(PostingList::default().is_array());
        assert_holds(&PostingList::of(&[9, 3, 3, 7, 9]), &[3, 7, 9]);
        assert_holds(&PostingList::from([4, 1]), &[1, 4]);
        assert_holds(&PostingList::from(&[4, 1, 4][..]), &[1, 4]);
        assert_holds(&[5u64, 2, 5].into_iter().collect::<PostingList>(), &[2, 5]);

        let long: Vec<u64> = scattered(CUT + 3).collect();
        let reversed: Vec<u64> = long.iter().rev().copied().collect();
        let built = PostingList::of(&reversed);
        assert!(!built.is_array());
        assert_holds(&built, &long);
        assert_holds(&reversed.iter().copied().collect::<PostingList>(), &long);

        let mut grown = PostingList::of(&[8]);
        grown.extend([2, 8, 5]);
        assert_holds(&grown, &[2, 5, 8]);
    }

    #[test]
    fn a_list_is_a_bitmap_on_request() {
        for set in catalog() {
            let bitmap: PostingsBitmap = set.iter().copied().collect();
            for list in forms(&set) {
                assert_eq!(*list.to_bitmap(), bitmap);
                assert_eq!(list, bitmap);
                assert_eq!(list.clone().into_bitmap(), bitmap);
            }
        }
    }

    #[test]
    fn many_ids_are_added_and_removed_at_once() {
        for set in catalog() {
            // Out of order, as a caller's ids may be.
            let other: Vec<u64> = [61, 3, 60].into_iter().chain(scattered(20)).collect();
            for list in forms(&set) {
                let mut added = list.clone();
                added.add_many(&other);
                let expected: BTreeSet<u64> = set.iter().chain(&other).copied().collect();
                assert_holds(&added, &expected);

                let mut removed = list.clone();
                removed.remove_many(&other);
                assert_holds(&removed, set.iter().filter(|id| !other.contains(id)));

                let mut one = list.clone();
                one.remove(60);
                assert_holds(&one, set.iter().filter(|&&id| id != 60));

                let mut none = list.clone();
                none.clear();
                assert!(none.is_empty() && none.is_array());
            }
        }
    }

    #[test]
    fn a_union_of_many_lists_holds_every_id_once() {
        let sets = catalog();
        // Every window of the catalog, in each form its sets have: all arrays, all bitmaps, mixed.
        for width in 0..=4 {
            for window in sets.windows(width.max(1)) {
                let window = &window[..width];
                let expected: BTreeSet<u64> = window.iter().flatten().copied().collect();
                let arrays: Vec<PostingList> = window
                    .iter()
                    .map(|s| forms(s).pop().expect("a form"))
                    .collect();
                let bitmaps: Vec<PostingList> = window.iter().map(|s| forms(s).remove(0)).collect();
                let mixed: Vec<&PostingList> = arrays
                    .iter()
                    .zip(&bitmaps)
                    .enumerate()
                    .map(|(i, (array, bitmap))| if i % 2 == 0 { array } else { bitmap })
                    .collect();
                assert_holds(&PostingList::fast_or(&arrays), &expected);
                assert_holds(&PostingList::fast_or(&bitmaps), &expected);
                assert_holds(&PostingList::fast_or(mixed), &expected);
            }
        }
    }

    #[test]
    fn a_union_of_short_lists_is_built_without_a_bitmap() {
        let lists = [
            PostingList::of(&[9 << 20, 11 << 20]),
            PostingList::new(),
            PostingList::of(&[1 << 20, 9 << 20]),
        ];
        let union = PostingList::fast_or(&lists);
        assert!(union.is_array());
        assert_holds(&union, &[1 << 20, 9 << 20, 11 << 20]);

        // The only list holding anything is the answer as it stands.
        let alone = [PostingList::new(), PostingList::of(&[4, 5])];
        assert!(matches!(PostingList::fast_or(&alone), Cow::Borrowed(l) if *l == alone[1]));
        let empty: [PostingList; 0] = [];
        assert!(PostingList::fast_or(&empty).is_empty());
    }
}
