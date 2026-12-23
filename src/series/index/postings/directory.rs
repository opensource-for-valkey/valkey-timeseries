//! The id directory: the `SeriesRef -> key` forward map.
//!
//! This is the only part of the index that answers "which Valkey key holds series N?", and it is
//! also the authoritative membership set — [`Postings::count`] and [`Postings::has_id`] read it
//! rather than the posting lists, since a series with no labels still has a key.

use super::{KeyType, Postings};
use crate::series::SeriesRef;
use std::sync::Arc;

impl Postings {
    /// Maps `id` to `new_key`. `shared` is the series' own handle when it already holds these
    /// bytes: the entry then points at that allocation rather than at a copy of it.
    pub(super) fn set_timeseries_key(
        &mut self,
        id: SeriesRef,
        new_key: &[u8],
        shared: Option<&KeyType>,
    ) {
        match (self.id_to_key.get_mut(&id), shared) {
            (Some(existing), Some(shared)) => {
                if !Arc::ptr_eq(existing, shared) {
                    *existing = Arc::clone(shared);
                }
            }
            (Some(existing), None) => {
                if existing.as_ref() != new_key {
                    *existing = new_key.into();
                }
            }
            (None, Some(shared)) => {
                self.id_to_key.insert(id, Arc::clone(shared));
            }
            (None, None) => {
                self.id_to_key.insert(id, new_key.into());
            }
        }
    }

    /// How many series a read may see: the directory also holds hidden ones.
    pub fn count(&self) -> usize {
        self.id_to_key.len() - self.hidden_ids.cardinality() as usize
    }

    /// Every series in the directory, hidden ones included.
    pub(in crate::series::index) fn indexed_count(&self) -> usize {
        self.id_to_key.len()
    }

    /// Entries freeing these postings walks one by one: every series in the directory, hidden
    /// ones included, and every term of the label index.
    pub(in crate::series::index) fn retained_entries(&self) -> usize {
        self.id_to_key.len() + self.label_index.len()
    }

    /// Whether the index holds no series at all, hidden ones included.
    pub(in crate::series::index) fn holds_no_series(&self) -> bool {
        self.id_to_key.is_empty()
    }

    pub(in crate::series::index) fn has_id(&self, id: SeriesRef) -> bool {
        self.id_to_key.contains_key(&id)
    }

    pub(crate) fn get_key_by_id(&self, id: SeriesRef) -> Option<&KeyType> {
        self.id_to_key.get(&id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_memory_postings_set_timeseries_key() {
        let mut postings = Postings::default();

        postings.set_timeseries_key(1, b"key1", None);
        postings.set_timeseries_key(2, b"key2", None);

        assert_eq!(
            postings.get_key_by_id(1).map(|k| &k[..]),
            Some(&b"key1"[..])
        );
        assert_eq!(
            postings.get_key_by_id(2).map(|k| &k[..]),
            Some(&b"key2"[..])
        );
        assert_eq!(postings.get_key_by_id(3), None);
    }
}
