//! Term-dictionary lookups: resolving label keys and prefixes to posting bitmaps.
//!
//! [`Terms`] is the read side of the index, and the only thing the query layers above it
//! ([`super::predicate`], [`super::planner`]) are handed. It carries four borrows — the term
//! index, the tombstone set, the hidden set, and the live-id set — which is exactly what reading requires and
//! nothing more: with no access to `id_to_key` and no `&mut`, a query cannot reach the id
//! directory or mutate the index even by accident.
//!
//! Everything here reads `label_index` and therefore masks stale and hidden ids before returning;
//! see [`super::stale`] and [`super::hidden`]. Results derived solely from [`Terms::all`] are
//! exempt, since that set holds neither by construction.

use super::posting_list::Ids;
use super::{
    EMPTY_BITMAP, HiddenSet, PostingList, Postings, PostingsBitmap, PostingsIndex, StaleSet,
};
use crate::labels::SeriesLabel;
use crate::series::SeriesRef;
use crate::series::index::key_buffer::KeyBuffer;
use smallvec::SmallVec;
use std::borrow::Cow;
use std::collections::BTreeSet;

/// A read-only view of the term dictionary. Cheap to copy — it is four references.
#[derive(Clone, Copy)]
pub(super) struct Terms<'a> {
    index: &'a PostingsIndex,
    stale: &'a StaleSet,
    hidden: &'a HiddenSet,
    all: &'a PostingsBitmap,
}

impl Postings {
    /// Borrow the read side of the index. This is the entry point for all querying.
    #[inline]
    pub(super) fn terms(&self) -> Terms<'_> {
        Terms {
            index: &self.label_index,
            stale: &self.stale_ids,
            hidden: &self.hidden_ids,
            all: &self.all_postings,
        }
    }

    #[cfg(test)]
    pub(in crate::series::index) fn postings_for_label_value<'a>(
        &'a self,
        name: &str,
        value: &str,
    ) -> Cow<'a, PostingsBitmap> {
        self.terms().postings_for_label_value(name, value)
    }

    pub fn get_label_names(&self) -> BTreeSet<String> {
        self.terms().get_label_names()
    }

    pub fn get_label_values(&self, label_name: &str) -> Vec<String> {
        self.terms().get_label_values(label_name)
    }

    /// Every visible series carrying all of `labels`. See [`Terms::postings_by_labels`].
    pub fn postings_by_labels<I>(&self, labels: I) -> PostingsBitmap
    where
        I: IntoIterator,
        I::Item: SeriesLabel,
    {
        self.terms().postings_by_labels(labels)
    }
}

impl<'a> Terms<'a> {
    /// Every id a read may see. Free of stale and hidden ids by construction, so bitmaps derived
    /// from this alone need no masking.
    #[inline]
    pub(super) fn all(self) -> &'a PostingsBitmap {
        self.all
    }

    /// Drop stale and hidden ids from `postings`. See [`StaleSet::mask`].
    #[inline]
    pub(super) fn mask(self, postings: &mut PostingsBitmap) {
        self.stale.mask(postings);
        self.hidden.mask(postings);
    }

    /// Drop stale and hidden ids from a `Cow`. See [`StaleSet::mask_cow`].
    #[inline]
    pub(super) fn mask_cow(self, postings: Cow<'a, PostingsBitmap>) -> Cow<'a, PostingsBitmap> {
        self.hidden.mask_cow(self.stale.mask_cow(postings))
    }

    /// Whether a read may see any id of `list`.
    #[inline]
    fn has_visible(self, list: &PostingList) -> bool {
        // The usual case, and far cheaper: counting walks the list's containers.
        if self.stale.is_empty() && self.hidden.is_empty() {
            return !list.is_empty();
        }
        list.cardinality() > self.stale.stale_count_in(list) + self.hidden.count_in(list)
    }

    /// Union of `lists`, stale ids removed. Borrows when the only non-empty one is a bitmap.
    fn union_of(self, lists: impl Iterator<Item = &'a PostingList>) -> Cow<'a, PostingsBitmap> {
        // Short lists come in key order, not id order: adding them one at a time lands mid-way
        // into an array container, quadratic below 4,096 ids. Gather their ids, put them in order
        // once, and build one bitmap by appending.
        let mut multi = Cow::Borrowed(&*EMPTY_BITMAP);
        let mut gathered: Vec<SeriesRef> = Vec::new();
        for list in lists {
            match list.ids() {
                Ids::Array(ids) => gathered.extend_from_slice(ids),
                Ids::Bitmap(bitmap) => multi = union_cow(multi, Cow::Borrowed(bitmap)),
            }
        }
        if gathered.is_empty() {
            return self.mask_cow(multi);
        }
        sort_ids(&mut gathered);
        let gathered = PostingsBitmap::of(&gathered);
        // Merge into whichever side is already owned: the accumulated union can be far larger
        // than the gathered ids, and copying it into their bitmap would cost a second union.
        let mut acc = match multi {
            Cow::Owned(mut acc) => {
                acc.or_inplace(&gathered);
                acc
            }
            Cow::Borrowed(multi) => {
                let mut acc = gathered;
                acc.or_inplace(multi);
                acc
            }
        };
        self.mask(&mut acc);
        Cow::Owned(acc)
    }

    /// Return postings for a key, applying stale removal. Borrowed when the list is a bitmap and
    /// nothing is stale or hidden.
    fn postings_for_key(self, key: &[u8]) -> Cow<'a, PostingsBitmap> {
        match self.index.get(key) {
            Some(list) => self.mask_cow(list.to_bitmap()),
            None => Cow::Borrowed(&*EMPTY_BITMAP),
        }
    }

    pub(super) fn postings_for_label_value(
        self,
        name: &str,
        value: &str,
    ) -> Cow<'a, PostingsBitmap> {
        let key = KeyBuffer::for_label_value(name, value);
        self.postings_for_key(key.as_bytes())
    }

    pub(super) fn get_label_names(self) -> BTreeSet<String> {
        let mut names: BTreeSet<String> = BTreeSet::new();
        for (key, map) in self.index.iter() {
            if !self.has_visible(map) {
                continue;
            }
            if let Some((name, _)) = key.split()
                && !names.contains(name)
            {
                names.insert(name.to_owned());
            }
        }
        names
    }

    pub(super) fn get_label_values(self, label_name: &str) -> Vec<String> {
        let prefix = KeyBuffer::for_prefix(label_name);
        let mut values = Vec::with_capacity(8);
        for (k, map) in self.index.prefix(prefix.as_bytes()) {
            if self.has_visible(map)
                && let Some((_key, value)) = k.split()
                && !value.is_empty()
            {
                values.push(value.to_string());
            }
        }
        values
    }

    /// Postings of every series that has the label `label_name`, whatever its value.
    pub(super) fn postings_for_all_label_values(self, label_name: &str) -> Cow<'a, PostingsBitmap> {
        let prefix = KeyBuffer::for_prefix(label_name);
        self.union_of(self.index.prefix(prefix.as_bytes()).map(|(_, map)| map))
    }

    /// `postings_for_label_values` returns a `PostingsBitmap` for the label pairs.
    /// The postings here contain the ids to the series inside the index.
    pub(super) fn postings_for_label_values(
        self,
        name: &str,
        values: &[String],
    ) -> Cow<'a, PostingsBitmap> {
        if let [value] = values {
            let key = KeyBuffer::for_label_value(name, value);
            return self.postings_for_key(key.as_bytes());
        }

        self.union_of(values.iter().filter_map(|value| {
            let key = KeyBuffer::for_label_value(name, value);
            self.index.get(key.as_bytes())
        }))
    }

    /// `postings_for_label_matching` returns postings having a label with the given name and a value
    /// for which `match_fn` returns true. If no postings are found having at least one matching label,
    /// an empty bitmap is returned.
    pub(super) fn postings_for_label_matching<F, STATE>(
        self,
        name: &str,
        state: &mut STATE,
        match_fn: F,
    ) -> Cow<'a, PostingsBitmap>
    where
        F: Fn(&str, &mut STATE) -> bool,
    {
        let prefix = KeyBuffer::for_prefix(name);
        let start_pos = prefix.len();
        self.union_of(
            self.index
                .prefix(prefix.as_bytes())
                .filter(|(key, _)| match_fn(key.sub_string(start_pos), state))
                .map(|(_, map)| map),
        )
    }

    /// Postings of the series whose `name` value is one `source` names and passes `keep`.
    pub(super) fn postings_for_values_where<F>(
        self,
        name: &str,
        source: &ValueSource<'_>,
        keep: F,
    ) -> Cow<'a, PostingsBitmap>
    where
        F: Fn(&str) -> bool,
    {
        match source {
            ValueSource::Values(values) => {
                self.union_of(values.iter().filter(|v| keep(v)).filter_map(|value| {
                    let key = KeyBuffer::for_label_value(name, value);
                    self.index.get(key.as_bytes())
                }))
            }
            ValueSource::Prefixes(prefixes) => {
                // A prefix that extends another (or repeats it) lies inside that one's range,
                // so only the shortest are walked. One union over every walk, not one per
                // prefix folded together.
                let start_pos = name.len() + 1;
                let keep = &keep;
                self.union_of(
                    minimal_prefixes(prefixes.iter().copied())
                        .into_iter()
                        .flat_map(move |prefix| {
                            let search_prefix = KeyBuffer::for_label_value_prefix(name, prefix);
                            self.index
                                .prefix(&search_prefix)
                                .filter(move |(key, _)| keep(key.sub_string(start_pos)))
                                .map(|(_, map)| map)
                        }),
                )
            }
            ValueSource::All => {
                let mut state = ();
                self.postings_for_label_matching(name, &mut state, |value, _| keep(value))
            }
        }
    }

    /// Every visible series carrying all of `labels` — a superset of each series whose label set
    /// *is* `labels`, so callers that need an exact match must compare the candidates' full label
    /// sets. Empty when `labels` is empty.
    ///
    /// Takes any iterator of labels, so a series' stored set can be passed as it is
    /// (`MetricName::iter`) without materializing owned labels first.
    pub(super) fn postings_by_labels<I>(self, labels: I) -> PostingsBitmap
    where
        I: IntoIterator,
        I::Item: SeriesLabel,
    {
        // Look every list up before intersecting any: a new series nearly always carries one
        // unseen value, which this answers with key lookups alone.
        let labels = labels.into_iter();
        let mut lists: SmallVec<[&'a PostingList; 8]> =
            SmallVec::with_capacity(labels.size_hint().0);
        for label in labels {
            let key = KeyBuffer::for_label_value(label.name(), label.value());
            match self.index.get(key.as_bytes()) {
                Some(list) if !list.is_empty() => lists.push(list),
                _ => return PostingsBitmap::new(),
            }
        }

        // Smallest first, so the cost no longer depends on how the label names sort.
        lists.sort_unstable_by_key(|list| list.cardinality());
        let Some((&smallest, rest)) = lists.split_first() else {
            return PostingsBitmap::new();
        };

        let mut acc = match smallest.ids() {
            // Usually a per-series or per-host label pins a few candidates: probe the rest for
            // them instead of intersecting.
            Ids::Array(ids) => {
                let found: SmallVec<[SeriesRef; 8]> = ids
                    .iter()
                    .copied()
                    .filter(|&id| rest.iter().all(|list| list.contains(id)))
                    .collect();
                PostingsBitmap::of(&found)
            }
            Ids::Bitmap(bitmap) => {
                let mut acc = bitmap.clone();
                for list in rest {
                    acc.and_inplace(&list.to_bitmap());
                    if acc.is_empty() {
                        return acc;
                    }
                }
                acc
            }
        };
        self.mask(&mut acc);
        acc
    }

    /// Retrieves a `PostingsBitmap` containing postings that match the specified label and prefix.
    ///
    /// This function searches for postings in the internal term index where the keys start with
    /// a combination of the provided `label` and `prefix`. For each match, the function accumulates
    /// the corresponding postings into a `PostingsBitmap`. After the accumulation, it ensures
    /// that stale entries (if any) are removed from the resulting bitmap.
    ///
    /// # Parameters
    /// - `label`: A string slice representing the label to search for in the index.
    /// - `prefix`: A string slice representing the prefix to match against the label values in the index.
    ///
    /// # Returns
    /// A `PostingsBitmap` that contains the union of all postings that match the given label and prefix.
    pub(super) fn postings_by_prefix(self, label: &str, prefix: &str) -> Cow<'a, PostingsBitmap> {
        let search_prefix = KeyBuffer::for_label_value_prefix(label, prefix);
        self.union_of(self.index.prefix(&search_prefix).map(|(_, map)| map))
    }

    pub(super) fn postings_by_prefix_and_predicate<F>(
        self,
        label: &str,
        prefix: &str,
        predicate: F,
    ) -> Cow<'a, PostingsBitmap>
    where
        F: Fn(&str) -> bool,
    {
        let search_prefix = KeyBuffer::for_label_value_prefix(label, prefix);
        let start_pos = label.len() + 1;
        self.union_of(
            self.index
                .prefix(&search_prefix)
                .filter(|(key, _)| predicate(key.sub_string(start_pos)))
                .map(|(_, map)| map),
        )
    }

    pub(super) fn postings_without_label(self, label: &str) -> Cow<'a, PostingsBitmap> {
        let to_remove = self.postings_for_all_label_values(label);
        if to_remove.is_empty() {
            Cow::Borrowed(self.all)
        } else {
            Cow::Owned(self.all.andnot(&to_remove))
        }
    }
}

/// `prefixes` sorted, without those that extend or repeat another: every string starting with
/// one of `prefixes` starts with exactly one of these. Sorted, every string between a prefix and
/// one extending it also extends it, so one pass against the last kept prefix finds them all
/// without comparing every pair.
pub(super) fn minimal_prefixes<'p>(
    prefixes: impl Iterator<Item = &'p str>,
) -> SmallVec<[&'p str; 8]> {
    let mut sorted: SmallVec<[&str; 8]> = prefixes.collect();
    sorted.sort_unstable();
    sorted.dedup_by(|p, kept| p.starts_with(*kept));
    sorted
}

/// The values of one label a read visits, from the cheapest dictionary access to the widest.
pub(super) enum ValueSource<'f> {
    /// Exactly these values: one key lookup each, no walk.
    Values(&'f [String]),
    /// The values starting with any of these prefixes: a walk of each prefix's range.
    Prefixes(SmallVec<[&'f str; 2]>),
    /// Every value of the label.
    All,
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

/// `a | b`, borrowing whichever side is the whole answer and reusing an owned side's buffer
/// otherwise.
pub(super) fn union_cow<'a>(
    a: Cow<'a, PostingsBitmap>,
    b: Cow<'a, PostingsBitmap>,
) -> Cow<'a, PostingsBitmap> {
    if b.is_empty() {
        return a;
    }
    if a.is_empty() {
        return b;
    }
    match (a, b) {
        (Cow::Owned(mut a), b) | (b, Cow::Owned(mut a)) => {
            a |= b.as_ref();
            Cow::Owned(a)
        }
        (Cow::Borrowed(a), Cow::Borrowed(b)) => Cow::Owned(a.or(b)),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::labels::Label;
    use crate::series::SeriesRef;

    fn single_value_fixture() -> Postings {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "api");
        postings.add_posting_for_label_value(2, "job", "api");
        postings.add_posting_for_label_value(3, "env", "prod");
        postings.add_posting_for_label_value(3, "env", "dev");
        postings
    }

    /// `single_value_fixture` with lists too long to be arrays.
    fn long_list_fixture() -> Postings {
        let mut postings = Postings::default();
        for id in 1..=200 {
            postings.add_posting_for_label_value(id, "job", "api");
            postings.add_posting_for_label_value(id, "env", "prod");
            postings.add_posting_for_label_value(id, "env", "dev");
        }
        postings
    }

    #[test]
    fn unions_over_one_short_list_hold_its_ids() {
        let postings = single_value_fixture();
        let terms = postings.terms();
        assert_eq!(ids(&terms.postings_for_all_label_values("job")), [1, 2]);
        assert_eq!(ids(&terms.postings_by_prefix("job", "a")), [1, 2]);
        assert_eq!(ids(&terms.postings_for_label_value("env", "dev")), [3]);
        assert!(terms.postings_for_label_value("env", "qa").is_empty());
    }

    #[test]
    fn unions_over_one_bitmap_stay_borrowed() {
        let postings = long_list_fixture();
        let terms = postings.terms();

        let all_values = terms.postings_for_all_label_values("job");
        assert!(matches!(all_values, Cow::Borrowed(_)));
        assert_eq!(ids(&all_values), (1..=200).collect::<Vec<_>>());

        let values = vec!["api".to_string(), "web".to_string()];
        assert!(matches!(
            terms.postings_for_label_values("job", &values),
            Cow::Borrowed(_)
        ));
        assert!(matches!(
            terms.postings_for_label_matching("env", &mut (), |v, _| v == "dev"),
            Cow::Borrowed(_)
        ));
        assert!(matches!(
            terms.postings_by_prefix("job", "a"),
            Cow::Borrowed(_)
        ));
        assert!(matches!(
            terms.postings_by_prefix_and_predicate("env", "d", |_| true),
            Cow::Borrowed(_)
        ));
        assert!(terms.postings_by_prefix("job", "zzz").is_empty());
    }

    #[test]
    fn unions_over_several_keys_are_owned_and_correct() {
        let mut postings = single_value_fixture();
        postings.add_posting_for_label_value(4, "env", "prod");
        let terms = postings.terms();

        let env = terms.postings_for_all_label_values("env");
        assert!(matches!(env, Cow::Owned(_)));
        assert_eq!(env.iter().collect::<Vec<_>>(), vec![3, 4]);
    }

    #[test]
    fn unions_mask_stale_ids_even_when_borrowable() {
        let mut postings = single_value_fixture();
        postings.mark_ids_as_stale(&[2]);
        let terms = postings.terms();

        let job = terms.postings_for_all_label_values("job");
        assert_eq!(job.iter().collect::<Vec<_>>(), vec![1]);
        let by_prefix = terms.postings_by_prefix("job", "a");
        assert_eq!(by_prefix.iter().collect::<Vec<_>>(), vec![1]);
    }

    fn ids(bmp: &PostingsBitmap) -> Vec<u64> {
        bmp.iter().collect()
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
    fn union_of_one_id_bitmaps_out_of_id_order() {
        // Keys sort in reverse id order, so the walk meets the ids descending.
        let mut postings = Postings::default();
        for id in 1..=5_000u64 {
            postings.add_posting_for_label_value(id, "host", &format!("h{:05}", 10_000 - id));
        }
        let terms = postings.terms();
        let all = terms.postings_for_all_label_values("host");
        assert_eq!(ids(&all), (1..=5_000).collect::<Vec<_>>());

        let some = terms.postings_for_label_matching("host", &mut (), |v, _| v.ends_with('7'));
        let want: Vec<u64> = (1..=5_000).filter(|id| (10_000 - id) % 10 == 7).collect();
        assert_eq!(ids(&some), want);
    }

    #[test]
    fn union_of_mixes_one_id_and_multi_id_bitmaps() {
        // Values `a`..`p` sort in key order; ids run against it so the one-id lists arrive out
        // of id order. `e` and `m` hold several ids, overlapping some one-id values.
        let mut postings = Postings::default();
        let mut want = Vec::new();
        for (i, value) in ('a'..='p').enumerate() {
            let value = value.to_string();
            match value.as_str() {
                "e" => {
                    for id in [1, 15, 70_000] {
                        postings.add_posting_for_label_value(id, "pod", &value);
                        want.push(id);
                    }
                }
                "m" => {
                    for id in [3, 4, 100] {
                        postings.add_posting_for_label_value(id, "pod", &value);
                        want.push(id);
                    }
                }
                _ => {
                    let id = 20 - i as u64;
                    postings.add_posting_for_label_value(id, "pod", &value);
                    want.push(id);
                }
            }
        }
        want.sort_unstable();
        want.dedup();
        let terms = postings.terms();
        let all = terms.postings_for_all_label_values("pod");
        assert!(matches!(all, Cow::Owned(_)));
        assert_eq!(ids(&all), want);

        // only one-id bitmaps, and a value named twice
        let values: Vec<String> = ["c", "a", "b", "a"].map(String::from).to_vec();
        assert_eq!(
            ids(&terms.postings_for_label_values("pod", &values)),
            [18, 19, 20]
        );
    }

    #[test]
    fn union_of_merges_one_id_bitmaps_into_a_large_accumulator() {
        // One dense value, seven small multi-id values, then one-id values: the shape where
        // the accumulated union is owned and much larger than the gathered ids.
        let mut postings = Postings::default();
        for id in 1..=5_000u64 {
            postings.add_posting_for_label_value(id, "tier", "a");
        }
        for (k, value) in ["b0", "b1", "b2", "b3", "b4", "b5", "b6"]
            .iter()
            .enumerate()
        {
            for id in [6_000 + k as u64, 7_000 + k as u64] {
                postings.add_posting_for_label_value(id, "tier", value);
            }
        }
        for id in [9_003u64, 9_001, 9_002] {
            postings.add_posting_for_label_value(id, "tier", &format!("u{}", 10_000 - id));
        }
        postings.mark_ids_as_stale(&[42, 9_002]);
        let terms = postings.terms();
        let all = terms.postings_for_all_label_values("tier");

        let mut want: Vec<u64> = (1..=5_000).filter(|&id| id != 42).collect();
        want.extend((0..7).flat_map(|k| [6_000 + k, 7_000 + k]));
        want.extend([9_001, 9_003]);
        want.sort_unstable();
        assert_eq!(ids(&all), want);
    }

    #[test]
    fn prefix_walks_union_once() {
        // 3 prefixes x 10 one-id values.
        let mut postings = Postings::default();
        for (p, prefix) in ["x", "y", "z"].iter().enumerate() {
            for v in 0..10u64 {
                let id = 100 - (p as u64 * 10 + v);
                postings.add_posting_for_label_value(id, "host", &format!("{prefix}{v}"));
            }
        }
        postings.add_posting_for_label_value(500, "host", "w0");
        postings.mark_ids_as_stale(&[80]);
        let terms = postings.terms();
        let source = ValueSource::Prefixes(smallvec::smallvec!["z", "x", "x1"]);
        let got = terms.postings_for_values_where("host", &source, |v| !v.ends_with('5'));
        // x0..x9 -> 100..91, z0..z9 -> 80..71; drop *5 (95, 75) and stale 80
        let mut want: Vec<u64> = (71..=100).filter(|id| !(81..=90).contains(id)).collect();
        want.retain(|id| ![95, 75, 80].contains(id));
        assert_eq!(ids(&got), want);
    }

    #[test]
    fn union_of_masks_stale_one_id_bitmaps() {
        let mut postings = Postings::default();
        for id in 1..=10 {
            postings.add_posting_for_label_value(id, "host", &format!("h{}", 11 - id));
        }
        postings.add_posting_for_label_value(11, "host", "multi");
        postings.add_posting_for_label_value(12, "host", "multi");
        postings.mark_ids_as_stale(&[4, 12]);
        let all = postings.terms().postings_for_all_label_values("host");
        assert_eq!(ids(&all), [1, 2, 3, 5, 6, 7, 8, 9, 10, 11]);
    }

    #[test]
    fn union_of_borrows_the_only_non_empty_bitmap() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "api");
        for id in 2..=200 {
            postings.add_posting_for_label_value(id, "job", "web");
        }
        // an emptied list whose key is still indexed
        let api = super::super::IndexKey::for_label_value("job", "api");
        postings.label_index.get_mut(&api).unwrap().clear();
        let web = postings.terms().postings_for_all_label_values("job");
        assert!(matches!(web, Cow::Borrowed(_)));
        assert_eq!(ids(&web), (2..=200).collect::<Vec<_>>());
    }

    fn ids_with(postings: &Postings, labels: &[Label]) -> Vec<SeriesRef> {
        postings.postings_by_labels(labels).iter().collect()
    }

    #[test]
    fn postings_by_labels_pins_a_per_series_label() {
        let mut postings = Postings::default();
        for id in 1..=100 {
            postings.add_posting_for_label_value(id, "__name__", "cpu");
            postings.add_posting_for_label_value(id, "host", &format!("h{id}"));
        }
        let labels = [Label::new("__name__", "cpu"), Label::new("host", "h42")];
        assert_eq!(ids_with(&postings, &labels), [42]);

        // every series carrying the label, not only one whose label set it is
        assert_eq!(
            ids_with(&postings, &[Label::new("__name__", "cpu")]),
            (1..=100).collect::<Vec<_>>()
        );
        assert_eq!(ids_with(&postings, &[Label::new("host", "h7")]), [7]);

        postings.mark_ids_as_stale(&[42]);
        assert!(ids_with(&postings, &labels).is_empty());
        assert!(ids_with(&postings, &[]).is_empty());
    }

    #[test]
    fn postings_by_labels_ignores_label_order() {
        let mut postings = Postings::default();
        for id in 1..=100 {
            postings.add_posting_for_label_value(id, "__name__", "cpu");
            postings.add_posting_for_label_value(id, "host", &format!("h{id}"));
        }
        let forward = [Label::new("__name__", "cpu"), Label::new("host", "h42")];
        let reversed = [Label::new("host", "h42"), Label::new("__name__", "cpu")];
        assert_eq!(ids_with(&postings, &forward), [42]);
        assert_eq!(ids_with(&postings, &reversed), [42]);

        // the single candidate must carry every other label too
        let mismatch = [Label::new("__name__", "mem"), Label::new("host", "h42")];
        assert!(ids_with(&postings, &mismatch).is_empty());
        postings.add_posting_for_label_value(42, "__name__", "mem");
        postings.add_posting_for_label_value(43, "__name__", "mem");
        assert_eq!(ids_with(&postings, &mismatch), [42]);
        let missing = [Label::new("__name__", "cpu"), Label::new("host", "h-new")];
        assert!(ids_with(&postings, &missing).is_empty());
    }

    #[test]
    fn postings_by_labels_without_a_unique_label() {
        let mut postings = Postings::default();
        for id in [1, 2, 3] {
            postings.add_posting_for_label_value(id, "a", "x");
        }
        for id in [2, 3, 4] {
            postings.add_posting_for_label_value(id, "b", "y");
        }
        for id in [3, 5] {
            postings.add_posting_for_label_value(id, "c", "z");
        }
        let labels = [
            Label::new("a", "x"),
            Label::new("b", "y"),
            Label::new("c", "z"),
        ];
        assert_eq!(ids_with(&postings, &labels), [3]);

        let ab = [Label::new("a", "x"), Label::new("b", "y")];
        assert_eq!(ids_with(&postings, &ab), [2, 3]);
        postings.mark_ids_as_stale(&[2]);
        assert_eq!(ids_with(&postings, &ab), [3]);
    }

    #[test]
    fn union_cow_borrows_the_non_empty_side() {
        let a = PostingsBitmap::of(&[1, 2]);
        let b = PostingsBitmap::of(&[3]);
        let empty = PostingsBitmap::new();

        let only_a = union_cow(Cow::Borrowed(&a), Cow::Borrowed(&empty));
        assert!(matches!(only_a, Cow::Borrowed(x) if std::ptr::eq(x, &a)));
        let only_b = union_cow(Cow::Borrowed(&empty), Cow::Borrowed(&b));
        assert!(matches!(only_b, Cow::Borrowed(x) if std::ptr::eq(x, &b)));

        let both = union_cow(Cow::Borrowed(&a), Cow::Owned(b.clone()));
        assert_eq!(both.iter().collect::<Vec<_>>(), vec![1, 2, 3]);
    }

    #[test]
    fn test_postings_multiple_values_same_label() {
        let mut postings = Postings::default();

        // Add postings for multiple values of the same label
        postings.add_posting_for_label_value(1, "label1", "value1");
        postings.add_posting_for_label_value(2, "label1", "value2");
        postings.add_posting_for_label_value(3, "label1", "value3");
        postings.add_posting_for_label_value(4, "label1", "value1");

        // Query for multiple values of the same label
        let values = vec!["value1".to_string(), "value3".to_string()];
        let result = postings
            .terms()
            .postings_for_label_values("label1", &values);

        // Check that the result contains the correct series IDs
        assert_eq!(result.cardinality(), 3);
        assert!(result.contains(1));
        assert!(result.contains(3));
        assert!(result.contains(4));
        assert!(!result.contains(2));
    }

    #[test]
    fn test_postings_with_duplicate_values() {
        let mut postings = Postings::default();

        // Add some postings
        postings.add_posting_for_label_value(1, "label", "value1");
        postings.add_posting_for_label_value(2, "label", "value2");
        postings.add_posting_for_label_value(3, "label", "value1");

        // Create an array with duplicate values
        let values = vec![
            "value1".to_string(),
            "value2".to_string(),
            "value1".to_string(),
        ];

        // Call the postings method
        let result = postings.terms().postings_for_label_values("label", &values);

        // Check the result
        assert_eq!(result.cardinality(), 3);
        assert!(result.contains(1));
        assert!(result.contains(2));
        assert!(result.contains(3));
    }

    #[test]
    fn test_postings_all_values_match() {
        let mut postings = Postings::default();

        // Add some postings
        postings.add_posting_for_label_value(1, "label", "value1");
        postings.add_posting_for_label_value(2, "label", "value2");
        postings.add_posting_for_label_value(3, "label", "value3");
        postings.add_posting_for_label_value(4, "label", "value1");

        // Create values to search for
        let values = vec![
            "value1".to_string(),
            "value2".to_string(),
            "value3".to_string(),
        ];

        // Get the postings
        let result = postings.terms().postings_for_label_values("label", &values);

        // Check if the result contains all the expected series IDs
        assert_eq!(result.cardinality(), 4);
        assert!(result.contains(1));
        assert!(result.contains(2));
        assert!(result.contains(3));
        assert!(result.contains(4));
    }

    #[test]
    fn test_postings_with_large_number_of_values() {
        let mut postings = Postings::default();
        let label_name = "large_label";
        let num_values = 10_000;

        // Add postings for a large number of values
        for i in 0..num_values {
            postings.add_posting_for_label_value(i as SeriesRef, label_name, &format!("value_{i}"));
        }

        // Create a large array of values to search for
        let values: Vec<String> = (0..num_values).map(|i| format!("value_{i}")).collect();

        // Measure the time taken to execute the postings function
        let start_time = std::time::Instant::now();
        let result = postings
            .terms()
            .postings_for_label_values(label_name, &values);
        let duration = start_time.elapsed();

        // Assert that all series IDs are present in the result
        assert_eq!(result.cardinality() as usize, num_values);
        for i in 0..num_values {
            assert!(result.contains(i as SeriesRef));
        }

        // Check that the execution time is reasonable (adjust the threshold as needed)
        assert!(
            duration < std::time::Duration::from_secs(1),
            "Postings retrieval took too long: {duration:?}"
        );
    }

    #[test]
    fn test_postings_with_unicode_characters() {
        let mut postings = Postings::default();

        // Add postings with Unicode characters
        postings.add_posting_for_label_value(1, "标签", "值1");
        postings.add_posting_for_label_value(2, "标签", "値2");
        postings.add_posting_for_label_value(3, "标签", "🌟");

        // Test postings method with Unicode characters
        let values = vec!["值1".to_string(), "値2".to_string(), "🌟".to_string()];
        let result = postings.terms().postings_for_label_values("标签", &values);

        assert_eq!(result.cardinality(), 3);
        assert!(result.contains(1));
        assert!(result.contains(2));
        assert!(result.contains(3));
    }

    #[test]
    fn test_postings_for_label_value_exceeds_stack_size() {
        let mut postings = Postings::default();

        // The STACK_SIZE in KeyBuffer is 64 bytes
        // We need label_name + "=" + value + "\0" to exceed 64 bytes
        // Let's create a label name and value that together exceed this

        // Create a label name of 30 characters
        let label_name = "very_long_label_name_here_1234";

        // Create a value of 40 characters, so the total length is:
        // 30 (label) + 1 (=) + 40 (value) + 1 (\0) = 72 bytes > 64
        let value = "this_is_a_very_long_value_string_12345";

        // Verify our assumption about the length
        let total_len = label_name.len() + 1 + value.len() + 1; // +1 for '=', +1 for '\0'
        assert!(
            total_len > 64,
            "Test setup error: combined length should exceed STACK_SIZE"
        );

        // Add a posting with this long label-value pair
        postings.add_posting_for_label_value(1, label_name, value);
        postings.add_posting_for_label_value(2, label_name, value);
        postings.add_posting_for_label_value(3, label_name, "short");

        // Test that we can retrieve postings for the long label-value pair
        let result = postings.postings_for_label_value(label_name, value);

        // Verify the result contains the correct series IDs
        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(1));
        assert!(result.contains(2));
        assert!(!result.contains(3));

        // Test that we can also retrieve the short value
        let result_short = postings.postings_for_label_value(label_name, "short");
        assert_eq!(result_short.cardinality(), 1);
        assert!(result_short.contains(3));
    }

    #[test]
    fn test_postings_for_all_label_values_exceeds_stack_size() {
        let mut postings = Postings::default();

        // The STACK_SIZE in KeyBuffer is 64 bytes
        // KeyBuffer::for_prefix creates: label_name + "="
        // We need label_name + "=" to exceed 64 bytes

        // Create a label name of 70 characters to exceed the stack size
        let label_name = "very_long_label_name_here_that_definitely_exceeds_the_stack_buffer_size";

        // Verify our assumption about the length
        let prefix_len = label_name.len() + 1; // +1 for '='
        assert!(
            prefix_len > 64,
            "Test setup error: prefix length should exceed STACK_SIZE"
        );

        // Add multiple postings with different values for the same long label name
        postings.add_posting_for_label_value(1, label_name, "value1");
        postings.add_posting_for_label_value(2, label_name, "value2");
        postings.add_posting_for_label_value(3, label_name, "value3");
        postings.add_posting_for_label_value(4, "short_label", "value1");

        // Test that we can retrieve all postings for the long label name
        let result = postings.terms().postings_for_all_label_values(label_name);

        // Verify the result contains all series IDs with the long label name
        assert_eq!(result.cardinality(), 3);
        assert!(result.contains(1));
        assert!(result.contains(2));
        assert!(result.contains(3));
        assert!(!result.contains(4)); // This has a different label

        // Also test that we can retrieve postings for the short label
        let result_short = postings
            .terms()
            .postings_for_all_label_values("short_label");
        assert_eq!(result_short.cardinality(), 1);
        assert!(result_short.contains(4));
    }

    #[test]
    fn test_memory_postings_postings_by_labels() {
        let mut postings = Postings::default();

        postings.add_posting_for_label_value(1, "label1", "value1");
        postings.add_posting_for_label_value(1, "label2", "value2");
        postings.add_posting_for_label_value(2, "label1", "value1");
        postings.add_posting_for_label_value(2, "label2", "value3");

        let labels = vec![
            Label::new("label1", "value1"),
            Label::new("label2", "value2"),
        ];
        let result = postings.postings_by_labels(&labels);

        assert_eq!(result.cardinality(), 1);
        assert!(result.contains(1));
    }
}
