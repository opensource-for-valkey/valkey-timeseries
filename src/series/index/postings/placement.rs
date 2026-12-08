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
//! The group label is chosen by a **census** of the label index ([`Census`]), run inline when
//! the index has doubled since the last one. Until the first census there is no group label and
//! ids come one at a time, as they did before.
//!
//! Extent state is not persisted: after a load, a group's next series opens a new extent.

use super::{IndexKey, Postings};
use crate::common::constants::METRIC_NAME_LABEL;
use crate::labels::MetricName;
use crate::series::SeriesRef;
use ahash::AHashMap;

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

    pub(in crate::series::index) fn finish(mut self) -> Option<LocalityChoice> {
        self.close_label();
        let (label, tally) = self.best?;
        Some(LocalityChoice {
            label,
            first_extent: tally.median_size().clamp(MIN_EXTENT, MAX_EXTENT),
        })
    }
}

/// A run of ids reserved for one group: `next..end` are still free.
#[derive(Clone, Copy, Default)]
struct Extent {
    next: SeriesRef,
    end: SeriesRef,
    size: u32,
}

impl Extent {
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

/// A db's placement state. Lives in [`Postings`], under its lock.
#[derive(Clone, Default)]
pub(in crate::series::index) struct Placement {
    choice: Option<LocalityChoice>,
    /// The label `extents` is keyed by the values of.
    extents_label: Option<Box<str>>,
    extents: AHashMap<Box<str>, Extent>,
    shared: Extent,
    mints_since_census: u64,
    series_at_census: u64,
}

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
            self.extents_label = Some(label.into());
        }
        let Some(group) = labels.get_value(label) else {
            return self.shared.take(SHARED_EXTENT, reserve);
        };
        if !self.extents.contains_key(group) {
            self.extents.insert(group.into(), Extent::default());
        }
        let extent = self.extents.get_mut(group).expect("just inserted");
        let size = match extent.size {
            0 => first_extent,
            size => size.saturating_mul(2).min(MAX_EXTENT),
        };
        extent.take(size, reserve)
    }

    fn census_due(&self) -> bool {
        self.mints_since_census >= CENSUS_MIN_MINTS.max(self.series_at_census)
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

impl Postings {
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
                self.take_census(config.forced_label);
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
    /// groups that no longer have a series.
    fn take_census(&mut self, forced: Option<&str>) {
        let total_series = self.id_to_key.len() as u64;
        let mut census = Census::new(total_series, forced);
        for (key, bitmap) in self.label_index.iter() {
            if let Some((label, _)) = key.split() {
                census.observe(label, bitmap.cardinality());
            }
        }
        let placement = &mut self.placement;
        placement.choice = census.finish();
        placement.mints_since_census = 0;
        placement.series_at_census = total_series;
        if let Some(label) = placement.extents_label.as_deref() {
            let label_index = &self.label_index;
            placement.extents.retain(|group, _| {
                label_index
                    .get(&IndexKey::for_label_value(label, group))
                    .is_some_and(|bitmap| !bitmap.is_empty())
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::make_series;
    use super::*;
    use crate::series::index::memory::bitmap_heap_size;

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
