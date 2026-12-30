//! Tombstoned series ids.
//!
//! When the index is found to disagree with the keyspace (an id resolves to no series), or when a
//! migrated slot's series must go, we cannot do a proper label-by-label removal — the series data
//! needed to find its posting lists is gone. Instead the id is recorded here, masked out of every
//! read, and physically drained from the posting lists later by a background pass.
//!
//! [`StaleSet`] exists so that masking cannot be forgotten. The raw bitmap is private to this
//! module; every consumer must go through [`StaleSet::mask`] or [`StaleSet::mask_cow`], both of
//! which are free when nothing is marked. Reads sourced from `all_postings` need no masking at
//! all — [`Postings::mark_ids_as_stale`] evicts from that set eagerly.

use super::posting_list::mask_cow;
use super::{IndexKey, PostingList, Postings, PostingsBitmap};
use crate::common::metrics::task as metrics;
use crate::series::SeriesRef;
use std::borrow::Cow;
use std::ops::Bound;
use std::sync::atomic::Ordering;

/// The set of series ids that are marked for removal but still present in the label bitmaps.
#[derive(Clone, Debug, Default, PartialEq)]
pub(in crate::series::index) struct StaleSet {
    ids: PostingsBitmap,
    /// The ids a drain pass (see [`Postings::remove_stale_ids`]) may retire when it finishes:
    /// those marked when the pass started and not marked again since. `None` between passes.
    ///
    /// A pass walks the label index in batches, releasing the lock between them, so ids marked
    /// mid-pass are masked only in the keys it has yet to visit. Clearing the whole set at the
    /// end (as the drain used to) unmasked those ids in the keys it had already passed, and
    /// TS.CARD / TS.LABELSTATS / label values over-counted them until something marked them
    /// again. Only the snapshot is retired; later marks wait for the next pass.
    pass: Option<PostingsBitmap>,
}

impl StaleSet {
    #[inline]
    pub(in crate::series::index) fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    /// Bytes the tombstone bitmap's roaring containers occupy.
    #[inline]
    pub(in crate::series::index) fn heap_size(&self) -> usize {
        crate::series::index::memory::bitmap_heap_size(&self.ids)
            + self
                .pass
                .as_ref()
                .map_or(0, crate::series::index::memory::bitmap_heap_size)
    }

    /// How many of `list`'s ids are stale. Cheaper than masking when only the count is wanted.
    #[inline]
    pub(in crate::series::index) fn stale_count_in(&self, list: &PostingList) -> u64 {
        if self.ids.is_empty() {
            return 0;
        }
        list.and_cardinality(&self.ids)
    }

    /// Whether `list` holds an id that is not stale.
    #[inline]
    pub(in crate::series::index) fn has_live(&self, list: &PostingList) -> bool {
        if self.ids.is_empty() {
            !list.is_empty()
        } else {
            !list.is_subset(&self.ids)
        }
    }

    /// Drops every stale id from a stored `list`. No-op when nothing is marked.
    #[inline]
    fn drain(&self, list: &mut PostingList) {
        if !self.ids.is_empty() {
            list.andnot_inplace(&self.ids);
        }
    }

    /// Drops every stale id from `postings`. No-op when nothing is marked.
    #[inline]
    pub(super) fn mask(&self, postings: &mut PostingList) {
        self.drain(postings);
    }

    /// [`StaleSet::mask`] for a `Cow`: a borrowed input stays borrowed when none of its ids is
    /// marked, and an owned one is filtered in place rather than copied.
    #[inline]
    pub(in crate::series::index) fn mask_cow<'a>(
        &self,
        postings: Cow<'a, PostingList>,
    ) -> Cow<'a, PostingList> {
        mask_cow(postings, &self.ids)
    }

    #[cfg(test)]
    pub(in crate::series::index) fn contains(&self, id: SeriesRef) -> bool {
        self.ids.contains(id)
    }

    #[inline]
    fn mark_many(&mut self, ids: &[SeriesRef]) {
        self.ids.add_many(ids);
        // Marked (again) during a pass: its postings may sit in keys the pass already visited,
        // so this pass must not retire it.
        if let Some(pass) = self.pass.as_mut() {
            pass.remove_many(ids);
        }
    }

    /// Starts a drain pass: snapshot the ids it may retire.
    fn begin_pass(&mut self) {
        self.pass = Some(self.ids.clone());
    }

    /// Ends a drain pass that has visited every label key: retire the snapshot.
    fn finish_pass(&mut self) {
        if let Some(pass) = self.pass.take() {
            // Count the intersection: an id revoked since begin_pass is no longer retired.
            let retired = self.ids.and_cardinality(&pass);
            self.ids.andnot_inplace(&pass);
            metrics::TOMBSTONES_RETIRED.fetch_add(retired, Ordering::Relaxed);
            metrics::TOMBSTONE_PASSES_COMPLETED.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Un-marks an id, asserting it is alive again.
    #[inline]
    pub(super) fn revoke(&mut self, id: SeriesRef) {
        self.ids.remove(id);
    }

    #[inline]
    pub(super) fn clear(&mut self) {
        self.ids.clear();
        self.pass = None;
    }
}

impl Postings {
    pub(crate) fn mark_id_as_stale(&mut self, id: SeriesRef) {
        self.mark_ids_as_stale(&[id]);
    }

    /// Marks ids as stale by adding its ID to the stale IDs set.
    /// ## Context
    /// This is used in the case of possible index sync issues. When the index is queried and an id is returned
    /// with no corresponding series, we have no access to the series data to do a proper cleanup. Also, at the end
    /// of cluster migration, the source node needs to remove all series ids corresponding to the migrated slots.
    ///
    /// We remove the key from the index and mark the ID as stale, which will be cleaned up later in a background task.
    /// The stale IDs are stored in a bitmap for efficient removal and are checked to ensure that no stale IDs are
    /// returned in queries until they are removed.
    /// Returns how many of `ids` had a key mapping, i.e. were indexed until now; an id another
    /// path retired in the meantime is marked again harmlessly but not counted.
    pub(crate) fn mark_ids_as_stale(&mut self, ids: &[SeriesRef]) -> usize {
        if !self.hidden_ids.is_empty() {
            for &id in ids {
                self.forget_hidden(id);
            }
        }
        let removed = ids
            .iter()
            .filter(|id| self.id_to_key.remove(id).is_some())
            .count();
        self.stale_ids.mark_many(ids);
        self.all_postings.remove_many(ids);
        removed
    }

    #[cfg(test)]
    pub(super) fn has_stale_ids(&self) -> bool {
        !self.stale_ids.is_empty()
    }

    /// Removes stale series IDs from a subset of the index structures.
    ///
    /// This method processes at most `count` keys starting from `start_prefix`,
    /// removing stale IDs from their bitmaps and cleaning up empty entries.
    ///
    /// ## Arguments
    /// * `start_prefix` - The key to start processing from (inclusive)
    /// * `count` - Maximum number of keys to process in this batch
    ///
    /// ## Returns
    /// * `Option<IndexKey>` - The next key to continue processing from, or None if processing is complete
    ///
    pub(crate) fn remove_stale_ids(
        &mut self,
        start_prefix: Option<IndexKey>,
        count: usize,
    ) -> Option<IndexKey> {
        // Skip if there are no stale IDs to process
        if self.stale_ids.is_empty() {
            return None;
        }
        // A pass starts at the first key; a resumed batch keeps the pass's snapshot.
        if start_prefix.is_none() || self.stale_ids.pass.is_none() {
            self.stale_ids.begin_pass();
        }

        let mut keys_to_remove = Vec::new();
        let mut next_key = None;

        // Resume from the cursor key using an ordered range (NOT a prefix scan): a full key used
        // as a prefix only matches itself and its extensions, which would abandon the remaining
        // keys and prematurely clear `stale_ids`.
        let range = match start_prefix {
            Some(k) => (Bound::Included(k), Bound::Unbounded),
            None => (Bound::Unbounded, Bound::Unbounded),
        };

        let stale = &self.stale_ids;
        for (keys_processed, (key, list)) in
            self.label_index.range_mut::<IndexKey, _>(range).enumerate()
        {
            if keys_processed == count {
                // Save the first *unprocessed* key as the next starting point.
                next_key = Some(key.clone());
                break;
            }

            // Remove stale IDs from the list
            let should_remove = if !list.is_empty() {
                stale.drain(list);
                list.is_empty()
            } else {
                true
            };

            if should_remove {
                keys_to_remove.push(key.clone());
            }
        }

        // Process empty keys
        for key in keys_to_remove {
            self.label_index.remove(&key);
        }

        // A batch that stopped short returns the key to continue from. One that ran out of keys
        // has reached the end of the index, so the pass's stale ids are masked out of every
        // bitmap and retire. That includes a pass that visited no key at all: an empty label
        // index (every series in the db is unlabelled) holds no posting to mask.
        if next_key.is_none() {
            self.stale_ids.finish_pass();
        }

        next_key
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A db whose series all lack labels has an empty label index, so a drain pass visits no
    /// key. It has still reached the end: the tombstones must retire, or `masks_any_ids` stays
    /// true for good and every read takes the masking path.
    #[test]
    fn a_pass_over_an_empty_label_index_retires_the_tombstones() {
        let mut postings = Postings::default();
        postings.id_to_key.insert(7, b"k".to_vec().into());
        postings.all_postings.add(7);
        postings.mark_ids_as_stale(&[7]);
        assert!(postings.has_stale_ids());

        assert!(postings.remove_stale_ids(None, 50).is_none());
        assert!(!postings.has_stale_ids(), "the pass reached the end");
        assert!(!postings.masks_any_ids());
    }

    #[test]
    fn test_remove_stale_ids_across_multiple_batches() {
        // Regression test: draining stale ids must visit *every* label key, not just those sharing
        // a prefix with the resume cursor. Previously the resume used the cursor as a prefix, which
        // abandoned later keys and cleared `stale_ids` while their bitmaps were still dirty.
        let mut postings = Postings::default();
        let n: u64 = 250;
        for i in 0..n {
            postings.add_posting_for_label_value(i as SeriesRef, "host", &format!("h{i:04}"));
            postings.add_posting_for_label_value(i as SeriesRef, "job", "web");
        }

        // Mark the even ids stale.
        let stale: Vec<SeriesRef> = (0..n).step_by(2).map(|i| i as SeriesRef).collect();
        postings.mark_ids_as_stale(&stale);
        assert!(postings.has_stale_ids());

        // Drain in small batches, like the background maintenance task.
        let mut cursor = None;
        while let Some(next) = postings.remove_stale_ids(cursor.take(), 16) {
            cursor = Some(next);
        }

        assert!(
            !postings.has_stale_ids(),
            "stale ids should be fully drained"
        );

        // The shared `job=web` bitmap sorts after all the `host=*` keys, so with the old
        // prefix-based resume it was never cleaned. Inspect the raw bitmap directly (queries mask
        // stale ids regardless of whether the bitmap was physically cleaned).
        let key = IndexKey::for_label_value("job", "web");
        let bmp = postings
            .label_index
            .get::<IndexKey>(&key)
            .expect("job=web posting list should exist");
        for id in &stale {
            assert!(
                !bmp.contains(*id),
                "stale id {id} should have been removed from the bitmap"
            );
        }
        // Odd (non-stale) ids remain.
        assert!(bmp.contains(1));
        assert!(bmp.contains(3));
    }

    #[test]
    fn a_list_is_live_until_its_last_id_is_stale() {
        // An array, and a list long enough to be a bitmap.
        for n in [3u64, 200] {
            let mut postings = Postings::default();
            for id in 1..=n {
                postings.add_posting_for_label_value(id, "job", "web");
            }
            let key = IndexKey::for_label_value("job", "web");
            let live = |postings: &Postings| {
                let list = postings.label_index.get::<IndexKey>(&key).unwrap();
                postings.stale_ids.has_live(list)
            };
            assert!(live(&postings), "{n} ids, none stale");
            postings.mark_ids_as_stale(&(2..=n).collect::<Vec<_>>());
            assert!(live(&postings), "{n} ids, the first left");
            postings.mark_id_as_stale(1);
            assert!(!live(&postings), "{n} ids, all stale");
        }
    }

    #[test]
    fn mask_cow_leaves_borrowed_untouched_when_nothing_is_marked() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "web");
        postings.add_posting_for_label_value(2, "job", "web");

        let web = IndexKey::for_label_value("job", "web");
        let stored = |postings: &Postings| {
            let list = postings.label_index.get::<IndexKey>(&web);
            list.expect("posting list should exist").clone()
        };

        let raw = stored(&postings);
        let out = postings.stale_ids.mask_cow(Cow::Borrowed(&raw));
        assert!(matches!(out, Cow::Borrowed(_)), "no marks: stays borrowed");

        // A mark on a series of another list leaves this one as it is.
        postings.mark_id_as_stale(99);
        let out = postings.stale_ids.mask_cow(Cow::Borrowed(&raw));
        assert!(matches!(out, Cow::Borrowed(_)), "none of its ids marked");
        assert_eq!(out.iter().collect::<Vec<_>>(), [1, 2]);

        postings.mark_id_as_stale(1);
        let raw = stored(&postings);
        let out = postings.stale_ids.mask_cow(Cow::Borrowed(&raw));
        assert!(
            matches!(out, Cow::Owned(_)),
            "one of its ids marked: must copy"
        );
        assert!(!out.contains(1));
        assert!(out.contains(2));
    }

    #[test]
    fn test_ids_marked_mid_pass_survive_the_pass() {
        // An id marked while a pass is between batches was masked only in the keys still to
        // come; clearing every stale id at the end unmasked it in the keys already visited.
        let mut postings = Postings::default();
        for i in 0..40u64 {
            postings.add_posting_for_label_value(i as SeriesRef, "host", &format!("h{i:04}"));
            postings.add_posting_for_label_value(i as SeriesRef, "job", "web");
        }
        postings.mark_ids_as_stale(&[0]);

        // First batch covers the early `host=*` keys only.
        let cursor = postings
            .remove_stale_ids(None, 4)
            .expect("more keys to visit");
        // Id 1 goes stale now: its `host=h0001` key has already been visited.
        postings.mark_ids_as_stale(&[1]);

        let mut cursor = Some(cursor);
        while let Some(next) = postings.remove_stale_ids(cursor.take(), 4) {
            cursor = Some(next);
        }

        assert!(
            !postings.stale_ids.contains(0),
            "id 0 was drained everywhere"
        );
        assert!(
            postings.stale_ids.contains(1),
            "id 1 must stay marked until a pass has visited every key after its marking"
        );

        // The next full pass retires it.
        let mut cursor = None;
        while let Some(next) = postings.remove_stale_ids(cursor.take(), 4) {
            cursor = Some(next);
        }
        assert!(!postings.has_stale_ids());
        let host1 = IndexKey::for_label_value("host", "h0001");
        assert!(postings.label_index.get::<IndexKey>(&host1).is_none());
    }

    #[test]
    fn test_id_remarked_mid_pass_survives_the_pass() {
        let mut postings = Postings::default();
        for i in 0..40u64 {
            postings.add_posting_for_label_value(i as SeriesRef, "host", &format!("h{i:04}"));
        }
        postings.mark_ids_as_stale(&[2]);
        let cursor = postings
            .remove_stale_ids(None, 4)
            .expect("more keys to visit");
        // Re-indexed, then stale again, all within the pass.
        postings.stale_ids.revoke(2);
        postings.mark_ids_as_stale(&[2]);
        let mut cursor = Some(cursor);
        while let Some(next) = postings.remove_stale_ids(cursor.take(), 4) {
            cursor = Some(next);
        }
        assert!(postings.stale_ids.contains(2));
    }
}
