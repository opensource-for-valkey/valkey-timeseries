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
//! against the other side builds no bitmap. The saved index body is the same for both forms, and
//! lists holding the same ids are equal whatever their forms.
//!
//! The ids stay whole 64-bit values rather than offsets from a base: each process mints under an
//! epoch of its own (`ids.rs`), so a list that gained a series after a restart spans more than an
//! offset could.

use super::PostingsBitmap;
use crate::series::SeriesRef;
use crate::series::index::memory::{bitmap_heap_size, bitmap_heap_size_of_ids};
use croaring::bitmap64::{Bitmap64Cursor, Bitmap64Iterator};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, Sub, SubAssign};

/// Longest list kept as an array. It bounds what inserting into the middle of one moves
/// (1 KiB). A longer list gains little from an array while its ids fall in few 65,536-id
/// chunks: 256 ids over 16 chunks cost the same either way. It would gain where ids are spread
/// over many chunks, as on a node whose id range has grown through churn and slot moves.
pub(super) const MAX_ARRAY_IDS: usize = 128;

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
    /// short list and builds no bitmap; see [`probing_pays`] for when it is not.
    pub fn and(&self, other: &(impl AsIds + ?Sized)) -> Self {
        match (self.ids(), other.as_ids()) {
            (Ids::Array(a), Ids::Array(b)) => {
                let (few, many) = if a.len() <= b.len() { (a, b) } else { (b, a) };
                filtered(few, |id| many.binary_search(&id).is_ok())
            }
            (Ids::Array(ids), Ids::Bitmap(bitmap)) | (Ids::Bitmap(bitmap), Ids::Array(ids)) => {
                if probing_pays(ids) {
                    filtered(ids, |id| bitmap.contains(id))
                } else {
                    let mut found = PostingsBitmap::of(ids);
                    found.and_inplace(bitmap);
                    found.into()
                }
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
            (Repr::Array(mine), Ids::Bitmap(theirs)) if probing_pays(mine) => {
                retain(mine, |id| theirs.contains(id))
            }
            _ => *self = self.and(&other),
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
            (Ids::Array(ids), set) | (set, Ids::Array(ids)) => {
                ids.iter().filter(|&&id| set.contains(id)).count() as u64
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
            (Ids::Array(ids), set) | (set, Ids::Array(ids)) => {
                ids.iter().any(|&id| set.contains(id))
            }
            (Ids::Bitmap(a), Ids::Bitmap(b)) => a.intersect(b),
        }
    }

    /// Whether `other` holds every id of the list. Stops at the first it lacks.
    pub fn is_subset(&self, other: &(impl AsIds + ?Sized)) -> bool {
        match (self.ids(), other.as_ids()) {
            (Ids::Array(ids), set) => ids.iter().all(|&id| set.contains(id)),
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
        // the filter that picks them is inlined into it.
        let mut gathered: Vec<SeriesRef> = Vec::new();
        let mut last_array: Option<&'a Self> = None;
        let mut bitmaps: Option<Cow<'a, Self>> = None;
        for list in lists {
            match &list.0 {
                Repr::Array(ids) => {
                    if !ids.is_empty() {
                        gathered.extend_from_slice(ids);
                        last_array = Some(list);
                    }
                }
                Repr::Bitmap(bitmap) => {
                    if !bitmap.is_empty() {
                        bitmaps = Some(match bitmaps {
                            None => Cow::Borrowed(list),
                            Some(Cow::Borrowed(one)) => Cow::Owned(one.or(list)),
                            Some(Cow::Owned(mut acc)) => {
                                acc.or_inplace(list);
                                Cow::Owned(acc)
                            }
                        });
                    }
                }
            }
        }
        let Some(last_array) = last_array else {
            return bitmaps.unwrap_or_default();
        };
        // As many ids as the last array holds: it is the only one.
        if bitmaps.is_none() && last_array.cardinality() == gathered.len() as u64 {
            return Cow::Borrowed(last_array);
        }

        sort_ids(&mut gathered);
        // Only an array needs the repeats gone: a bitmap drops them as it is built.
        let gathered: Self = if gathered.len() <= MAX_ARRAY_IDS {
            gathered.dedup();
            Self::from_sorted(gathered)
        } else {
            PostingsBitmap::of(&gathered).into()
        };
        // Merge into whichever side is already owned: the accumulated union can be far larger
        // than the gathered ids, and copying it into their list would cost a second union.
        Cow::Owned(match bitmaps {
            None => gathered,
            Some(Cow::Owned(mut acc)) => {
                acc.or_inplace(&gathered);
                acc
            }
            Some(Cow::Borrowed(one)) => {
                let mut acc = gathered;
                acc.or_inplace(one);
                acc
            }
        })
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
                    let left: Vec<SeriesRef> = (mine.iter().zip(gone))
                        .filter_map(|(&id, gone)| (!gone).then_some(id))
                        .collect();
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
        match &self.0 {
            Repr::Array(ids) => {
                if bitmap_heap_size_of_ids(ids) < size_of_val::<[SeriesRef]>(ids) {
                    self.0 = Repr::Bitmap(PostingsBitmap::of(ids));
                }
            }
            Repr::Bitmap(bitmap) => {
                if bitmap.cardinality() <= MAX_ARRAY_IDS as u64 {
                    let ids: Box<[SeriesRef]> = bitmap.iter().collect();
                    if bitmap_heap_size_of_ids(&ids) >= size_of_val::<[SeriesRef]>(&ids) {
                        self.0 = Repr::Array(ids);
                    }
                }
            }
        }
    }

    /// Bytes the list holds on the heap: exact for an array, estimated for a bitmap.
    pub fn heap_size(&self) -> usize {
        match &self.0 {
            Repr::Array(ids) => size_of_val::<[SeriesRef]>(ids),
            Repr::Bitmap(bitmap) => bitmap_heap_size(bitmap),
        }
    }

    #[cfg(test)]
    pub(super) fn is_array(&self) -> bool {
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

/// Ids per 65,536-id chunk, on average, from which an array is intersected as a bitmap.
const PROBE_MAX_IDS_PER_CHUNK: usize = 16;

/// Whether testing each of `ids` (ascending) against a bitmap is cheaper than building their
/// bitmap and intersecting that.
///
/// A test costs about 10 ns per id wherever the id falls. Ids sharing a chunk enter one
/// container at about 7 ns each and are intersected a container at a time, so a long run of
/// them is cheaper as a bitmap, by up to half when most ids survive. Scattered ids cost a
/// container each to build (30 ns an id and up), and testing them wins by up to ten times when
/// few survive.
fn probing_pays(ids: &[SeriesRef]) -> bool {
    if ids.len() < PROBE_MAX_IDS_PER_CHUNK {
        return true;
    }
    let chunks = 1 + ids.windows(2).filter(|w| w[0] >> 16 != w[1] >> 16).count();
    ids.len() < PROBE_MAX_IDS_PER_CHUNK * chunks
}

/// Fewest ids [`sort_ids`] orders through a bit per id in their range.
const BITSET_SORT_MIN: usize = 1024;

/// Sorts `ids`, the concatenation of many ascending lists. May drop repeats.
///
/// Ids come from a counter, so a union over many of a label's values holds a good part of the
/// ids in its range: marking each in a flat bitset and reading that back is linear, where a sort
/// of hundreds of thousands costs more than the union it feeds. The bitset is never larger than
/// `ids` itself, which leaves a sparse range (few ids, or ids of several epochs) to the sort.
fn sort_ids(ids: &mut Vec<SeriesRef>) {
    let range = ids.iter().fold(None, |range, &id| match range {
        None => Some((id, id)),
        Some((min, max)) => Some((id.min(min), id.max(max))),
    });
    let Some((min, max)) = range else { return };
    let words = (max - min) / 64 + 1;
    if ids.len() < BITSET_SORT_MIN || words > ids.len() as u64 {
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
            // One chunk, many ids: intersected as a bitmap.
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

    #[test]
    fn probing_pays_for_few_ids_or_ids_spread_over_chunks() {
        let adjacent = |n: u64| (1..=n).collect::<Vec<u64>>();
        assert!(probing_pays(&[]));
        assert!(probing_pays(&adjacent(PROBE_MAX_IDS_PER_CHUNK as u64 - 1)));
        assert!(!probing_pays(&adjacent(PROBE_MAX_IDS_PER_CHUNK as u64)));
        assert!(!probing_pays(&adjacent(CUT)));
        assert!(probing_pays(&scattered(CUT).collect::<Vec<_>>()));
        let spaced = |step: u64| (0..CUT).map(|i| 1 + i * step).collect::<Vec<_>>();
        assert!(!probing_pays(&spaced(1000)), "64 to a chunk");
        assert!(probing_pays(&spaced(8192)), "8 to a chunk");
        // Two chunks' worth of ids in two chunks is still too dense; in three it is not.
        let per_chunk = PROBE_MAX_IDS_PER_CHUNK as u64;
        let in_chunks = |chunks: u64| -> Vec<u64> {
            (0..2 * per_chunk)
                .map(|i| ((i % chunks) << 16) + i)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        };
        assert!(!probing_pays(&in_chunks(2)));
        assert!(probing_pays(&in_chunks(3)));
    }

    #[test]
    fn sort_ids_orders_dense_sparse_and_multi_epoch_ids() {
        let scramble = |n: u64, spread: u64| (0..n).map(move |i| (i * 7919 % n) * spread + 1);
        let epoch = 5 << 40;
        let cases: Vec<Vec<u64>> = vec![
            vec![],
            vec![9],
            scramble(50, 1).collect(),
            // Either side of the bitset's length and density limits.
            scramble(1023, 1).collect(),
            scramble(1024, 1).collect(),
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
