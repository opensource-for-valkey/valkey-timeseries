//! One term's posting list: the ids of the series carrying a `label=value` pair.
//!
//! A `Bitmap64` costs about 300 bytes before it holds a second id, and about 60 more for every
//! 65,536-id chunk its ids fall in. Most terms have a handful of series, so on a realistic fleet
//! that fixed cost, not the ids, is most of the label index; and ids that arrive in hash order (a
//! slot import, a `RESTORE` copy) put nearly every id of a small term in a chunk of its own. A
//! short list is therefore a sorted array of ids, 8 bytes each wherever they fall.
//!
//! Only the term dictionary holds these. Reads get a `PostingsBitmap` from [`Terms`], so nothing
//! above it knows which form a list has. The saved index body is the same for both, and lists
//! holding the same ids are equal whatever their forms.
//!
//! The ids stay whole 64-bit values rather than offsets from a base: each process mints under an
//! epoch of its own (`ids.rs`), so a list that gained a series after a restart spans more than an
//! offset could.
//!
//! [`Terms`]: super::terms

use super::PostingsBitmap;
use crate::series::SeriesRef;
use crate::series::index::memory::{bitmap_heap_size, bitmap_heap_size_of_ids};
use std::borrow::Cow;

/// Longest list kept as an array. Longer ones gain next to nothing from it, and it bounds what
/// inserting into the middle of one moves (1 KiB).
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

/// The two forms, for the readers that can do better than go through a bitmap.
pub(super) enum Ids<'a> {
    Array(&'a [SeriesRef]),
    Bitmap(&'a PostingsBitmap),
}

impl PostingList {
    pub(super) fn of(id: SeriesRef) -> Self {
        Self(Repr::Array(Box::new([id])))
    }

    /// The smaller form of `bitmap`'s ids.
    pub(in crate::series::index) fn from_bitmap(bitmap: PostingsBitmap) -> Self {
        let mut list = Self(Repr::Bitmap(bitmap));
        list.choose_form();
        list
    }

    #[inline]
    pub(super) fn ids(&self) -> Ids<'_> {
        match &self.0 {
            Repr::Array(ids) => Ids::Array(ids),
            Repr::Bitmap(bitmap) => Ids::Bitmap(bitmap),
        }
    }

    /// The list as a bitmap: borrowed when it is one, built when it is an array.
    pub(in crate::series::index) fn to_bitmap(&self) -> Cow<'_, PostingsBitmap> {
        match &self.0 {
            Repr::Array(ids) => Cow::Owned(PostingsBitmap::of(ids)),
            Repr::Bitmap(bitmap) => Cow::Borrowed(bitmap),
        }
    }

    #[inline]
    pub(in crate::series::index) fn is_empty(&self) -> bool {
        match &self.0 {
            Repr::Array(ids) => ids.is_empty(),
            Repr::Bitmap(bitmap) => bitmap.is_empty(),
        }
    }

    #[inline]
    pub(in crate::series::index) fn cardinality(&self) -> u64 {
        match &self.0 {
            Repr::Array(ids) => ids.len() as u64,
            Repr::Bitmap(bitmap) => bitmap.cardinality(),
        }
    }

    #[inline]
    pub(in crate::series::index) fn contains(&self, id: SeriesRef) -> bool {
        match &self.0 {
            Repr::Array(ids) => ids.binary_search(&id).is_ok(),
            Repr::Bitmap(bitmap) => bitmap.contains(id),
        }
    }

    /// How many of the list's ids `other` holds.
    pub(in crate::series::index) fn and_cardinality(&self, other: &PostingsBitmap) -> u64 {
        match &self.0 {
            Repr::Array(ids) => ids.iter().filter(|&&id| other.contains(id)).count() as u64,
            Repr::Bitmap(bitmap) => bitmap.and_cardinality(other),
        }
    }

    pub(super) fn add(&mut self, id: SeriesRef) {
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

    /// Removes `id`, returning whether the list held it.
    pub(super) fn remove_checked(&mut self, id: SeriesRef) -> bool {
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

    /// Drops every id `other` holds.
    pub(super) fn andnot_inplace(&mut self, other: &PostingsBitmap) {
        match &mut self.0 {
            Repr::Bitmap(bitmap) => bitmap.andnot_inplace(other),
            Repr::Array(ids) => {
                if ids.iter().any(|&id| other.contains(id)) {
                    let mut left = std::mem::take(ids).into_vec();
                    left.retain(|&id| !other.contains(id));
                    *ids = left.into_boxed_slice();
                }
            }
        }
    }

    /// Puts the list in its smaller form and trims it.
    pub(super) fn optimize(&mut self) {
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
    pub(in crate::series::index) fn heap_size(&self) -> usize {
        match &self.0 {
            Repr::Array(ids) => size_of_val::<[SeriesRef]>(ids),
            Repr::Bitmap(bitmap) => bitmap_heap_size(bitmap),
        }
    }

    #[cfg(test)]
    pub(in crate::series::index) fn clear(&mut self) {
        self.0 = Repr::Array(Box::default());
    }

    #[cfg(test)]
    pub(super) fn is_array(&self) -> bool {
        matches!(self.0, Repr::Array(_))
    }
}

/// Equal when they hold the same ids, whatever their forms.
impl PartialEq for PostingList {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Repr::Array(a), Repr::Array(b)) => a == b,
            (Repr::Bitmap(a), Repr::Bitmap(b)) => a == b,
            (Repr::Array(ids), Repr::Bitmap(bitmap)) | (Repr::Bitmap(bitmap), Repr::Array(ids)) => {
                bitmap.cardinality() == ids.len() as u64 && bitmap.iter().eq(ids.iter().copied())
            }
        }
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
        let mut ids = ids.into_iter();
        let mut list = PostingList::of(ids.next().expect("at least one id"));
        ids.for_each(|id| list.add(id));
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
            let (mut list, mut set) = (PostingList::of(first), BTreeSet::from([first]));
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
}
