//! How a batch must reach a series' rules to leave what its single writes would.
//!
//! A batch normally merges into its source and then runs each rule over all of it at once, which
//! costs a fraction of what its single writes do. Where a rule's result depends on what a
//! destination held *between* two of the writes, that loses the order the result depends on, so
//! the batch is applied in parts, each with its whole cascade: see [`BatchOrder`].
use super::TEMP_VEC_LEN;
use crate::common::{Sample, Timestamp};
use crate::series::{SampleDuplicatePolicy, TimeSeries, try_get_timeseries};
use ahash::AHashSet;
use smallvec::{SmallVec, smallvec};
use valkey_module::{Context, ValkeyError, ValkeyResult};

/// The parts a batch is applied in, from the cheapest to the one that is right for any batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BatchOrder {
    /// All at once.
    Merge,
    /// Run by run, each only appends or only back-fills: see [`TimeSeries::leading_run`].
    Runs,
    /// One write at a time.
    Items,
}

impl TimeSeries {
    /// The parts `batch`, in write order, must be applied to this series in. Three kinds of rule
    /// ask for more than a merge:
    ///
    /// - A `twa` rule on this series, when a sample back-fills or repeats a stored timestamp or
    ///   an earlier one in the batch. A back-fill refreshes the buckets beside it as they are at
    ///   that moment: the retention floor then in force, whether the rule has seen the sample
    ///   before its bucket, and which buckets the destination's IGNORE dropped.
    /// - A chain with retention on a destination that feeds rules of its own, and any rule into
    ///   a destination with IGNORE: see [`chain_order`].
    ///
    /// Other batches merge, ordinary appends into any of them included.
    ///
    /// Opens the destinations below this series for reading, so no series among them may be held
    /// for writing.
    pub(crate) fn batch_order(&self, ctx: &Context, batch: &[Sample]) -> BatchOrder {
        if self.rules.is_empty() {
            return BatchOrder::Merge;
        }
        let back_fills = self.is_back_filled_by(batch);
        if back_fills && self.has_neighbor_rule() {
            return BatchOrder::Items;
        }
        // One write has no order to keep.
        if batch.len() < 2 {
            return BatchOrder::Merge;
        }
        chain_order(&self.key, ChainLevel::of(self), back_fills, |key| {
            chain_level(ctx, key)
        })
    }

    /// How many of `batch`'s first samples, in write order, make up its first run: samples that
    /// each append to this series, or that each land at or before its newest sample.
    ///
    /// Judged against what the series holds now, so a run is to be applied before the next one is
    /// measured. An appended sample that the series' own IGNORE drops does not become its newest,
    /// and a later one between the two is still an append.
    pub(crate) fn leading_run(&self, batch: &[Sample]) -> usize {
        let newest = self.last_sample.map(|last| last.timestamp);
        let appends = |sample: &Sample| newest.is_none_or(|newest| sample.timestamp > newest);
        match batch.first() {
            None => 0,
            Some(first) if appends(first) => batch
                .windows(2)
                .position(|pair| pair[1].timestamp <= pair[0].timestamp)
                .map_or(batch.len(), |at| at + 1),
            Some(_) => batch.iter().position(appends).unwrap_or(batch.len()),
        }
    }

    fn has_neighbor_rule(&self) -> bool {
        self.rules
            .iter()
            .any(|rule| rule.aggregator.reads_neighbors())
    }

    /// Whether any of `batch`, in write order, lands at or before the newest sample by then.
    fn is_back_filled_by(&self, batch: &[Sample]) -> bool {
        let mut high_water = self.last_sample.map(|last| last.timestamp);
        batch.iter().any(|sample| {
            let back_fill = high_water.is_some_and(|max| sample.timestamp <= max);
            high_water = high_water.max(Some(sample.timestamp));
            back_fill
        })
    }
}

/// Whether `policy` can ignore a write. A window of 0 still matches the newest sample itself,
/// which a direct write can put at the bucket a rule closes next.
fn can_ignore(policy: &SampleDuplicatePolicy) -> bool {
    policy.max_time_delta > 0 || policy.max_value_delta > 0.0
}

/// One series of a rule chain, as [`chain_order`] sees it.
#[derive(Clone, Debug, Default)]
struct ChainLevel {
    /// The source its back-link names, if any.
    source: Option<Box<[u8]>>,
    has_retention: bool,
    /// Whether its IGNORE can drop a bucket a rule closes into it.
    ignores: bool,
    last: Option<Timestamp>,
    rules: SmallVec<[ChainRule; 2]>,
}

/// One rule of a [`ChainLevel`].
#[derive(Clone, Debug)]
struct ChainRule {
    dest: Box<[u8]>,
    /// The start of the bucket the rule is accumulating, which it writes next.
    open: Option<Timestamp>,
    dirty: bool,
}

impl ChainLevel {
    fn of(series: &TimeSeries) -> Self {
        Self {
            source: series.src_series.as_ref().map(|link| link.key().into()),
            has_retention: !series.retention.is_zero(),
            ignores: can_ignore(&series.sample_duplicates),
            last: series.last_sample.map(|last| last.timestamp),
            rules: series
                .rules
                .iter()
                .map(|rule| ChainRule {
                    dest: rule.dest.key().into(),
                    open: rule.bucket_start,
                    dirty: rule.dirty,
                })
                .collect(),
        }
    }
}

/// A series whose rules [`chain_order`] has still to follow.
struct PendingLevel {
    key: Box<[u8]>,
    rules: SmallVec<[ChainRule; 2]>,
    /// Whether the batch can write it a bucket at or before its newest sample.
    back_fills: bool,
}

/// The level stored under `key`. A key that holds no series is none, as for the cascade.
fn chain_level(ctx: &Context, key: &[u8]) -> ValkeyResult<Option<ChainLevel>> {
    let key = ctx.create_string(key);
    match try_get_timeseries(ctx, &key, None) {
        Err(ValkeyError::WrongType) => Ok(None),
        other => Ok(other?.map(|series| ChainLevel::of(&series))),
    }
}

/// The order a batch into `source`, stored under `source_key`, must keep to leave every series
/// down the chain as its single writes do. Two kinds of destination depend on it.
///
/// **One with retention whose own rules read it.** Each bucket written there can raise its
/// retention floor, which decides whether it accepts an older bucket and what its rules still see
/// when they recalculate one. The batch path writes its appends first and hands the next level
/// only what the destination holds at the end, so an older bucket it should have passed on is
/// lost, or one already published further down is recalculated from nothing and deleted. Ordering
/// the bucket writes as the batch does would not be enough: by then the source holds the batch's
/// last values, not those each write saw. So it takes single writes.
///
/// **One with IGNORE.** It compares a bucket that closes with the newest one it holds and may
/// drop it, while a recalculated bucket is always written. So the order of the two decides which
/// buckets it keeps, and the batch path closes all of them first. A run of appends only closes
/// buckets, and a run of back-fills only recalculates them, so for the source's own destinations
/// the order of the runs is enough. Further down it is not: one run of back-fills can give the
/// level in between both older buckets and new ones, so that also takes single writes.
///
/// None of that happens while every write on the way down appends. So `back_fills`, whether the
/// batch back-fills the source, matters, and so does any destination on the way that has reached
/// the bucket its rule writes next: a direct write can put it there. A `dirty` rule's open bucket
/// is not to be relied on, so it counts as reached.
///
/// Only live rules count, as in the cascade: one whose destination no longer names its source is
/// skipped. The destination may since have been recreated and given to another series of this
/// chain, and its own path is then the one that says whether a write there back-fills.
///
/// A level that cannot be read asks for single writes, which are right for any batch.
/// `source_key` is never looked up, since the caller holds it. Iterative, like the walks in
/// `links`.
fn chain_order(
    source_key: &[u8],
    source: ChainLevel,
    back_fills: bool,
    level: impl Fn(&[u8]) -> ValkeyResult<Option<ChainLevel>>,
) -> BatchOrder {
    let mut order = BatchOrder::Merge;
    // Destinations with rules of their own whose rules were followed. Each has one live source,
    // so only a corrupt topology, such as two rules for one destination, comes back to one.
    let mut visited: AHashSet<Box<[u8]>> = AHashSet::new();
    let mut pending: SmallVec<[PendingLevel; TEMP_VEC_LEN]> = smallvec![PendingLevel {
        key: source_key.into(),
        rules: source.rules,
        back_fills,
    }];

    while let Some(PendingLevel {
        key,
        rules,
        back_fills,
    }) = pending.pop()
    {
        for rule in rules {
            if *rule.dest == *source_key || visited.contains(&rule.dest) {
                continue;
            }
            let dest = match level(&rule.dest) {
                Ok(Some(dest)) => dest,
                Ok(None) => continue,
                Err(_) => return BatchOrder::Items,
            };
            if dest.source.as_ref() != Some(&key) {
                continue;
            }
            if back_fills && dest.ignores {
                if *key != *source_key {
                    return BatchOrder::Items;
                }
                order = BatchOrder::Runs;
            }
            if dest.rules.is_empty() {
                continue;
            }
            let reached = dest
                .last
                .is_some_and(|last| rule.open.is_none_or(|open| last >= open));
            let back_fills = back_fills || rule.dirty || reached;
            if back_fills && dest.has_retention {
                return BatchOrder::Items;
            }
            visited.insert(rule.dest.clone());
            pending.push(PendingLevel {
                key: rule.dest,
                rules: dest.rules,
                back_fills,
            });
        }
    }
    order
}

#[cfg(test)]
mod tests {
    use super::BatchOrder::{Items, Merge, Runs};
    use super::*;
    use crate::aggregators::{AggregationType, Aggregator};
    use crate::series::compaction::CompactionRule;
    use crate::series::{DuplicatePolicy, SampleAddResult, SeriesLink};
    use std::collections::HashMap;
    use std::time::Duration;

    /// A series with a rule of 10, holding `stored`.
    fn series_with_rule(aggregation: AggregationType, stored: &[Timestamp]) -> TimeSeries {
        let mut series = TimeSeries::new();
        series.rules.push(CompactionRule {
            dest: SeriesLink::from("dst"),
            aggregator: Aggregator::try_from(aggregation).unwrap(),
            bucket_duration: 10,
            align_timestamp: 0,
            bucket_start: None,
            has_samples: false,
            dirty: false,
        });
        for &ts in stored {
            assert!(series.add(ts, 0.0, None).is_ok(), "fixture add {ts}");
        }
        series
    }

    fn batch(timestamps: &[Timestamp]) -> Vec<Sample> {
        timestamps.iter().map(|&t| Sample::new(t, 1.0)).collect()
    }

    #[test]
    fn a_batch_back_fills_at_or_before_the_newest_sample_by_then() {
        for retention in [Duration::ZERO, Duration::from_millis(30)] {
            let mut series = series_with_rule(AggregationType::Twa, &[30]);
            series.retention = retention;
            assert!(series.is_back_filled_by(&batch(&[31, 0, 40])));
            // A repeat of a stored timestamp, or of one earlier in the batch, is a back-fill.
            assert!(series.is_back_filled_by(&batch(&[30])));
            assert!(series.is_back_filled_by(&batch(&[35, 35])));
            assert!(!series.is_back_filled_by(&batch(&[35, 40])));

            let mut series = series_with_rule(AggregationType::Twa, &[]);
            series.retention = retention;
            assert!(series.is_back_filled_by(&batch(&[50, 20])));
            assert!(!series.is_back_filled_by(&batch(&[20, 50])));
        }
    }

    #[test]
    fn only_a_twa_rule_reads_neighbors() {
        assert!(series_with_rule(AggregationType::Twa, &[]).has_neighbor_rule());
        assert!(!series_with_rule(AggregationType::Sum, &[]).has_neighbor_rule());
    }

    /// `(key, has_retention, last sample, rules as (destination, open bucket))`.
    type Level<'a> = (
        &'a str,
        bool,
        Option<Timestamp>,
        &'a [(&'a str, Option<Timestamp>)],
    );

    /// The chain's levels by key; the first is the source. Each destination links back to the
    /// first level with a rule for it, and none has IGNORE until [`Levels::ignoring`].
    struct Levels(Vec<u8>, HashMap<Vec<u8>, ChainLevel>);

    impl Levels {
        fn new(levels: &[Level]) -> Self {
            let mut by_key: HashMap<Vec<u8>, ChainLevel> = levels
                .iter()
                .map(|&(key, has_retention, last, rules)| {
                    let rules = rules
                        .iter()
                        .map(|&(dest, open)| ChainRule {
                            dest: dest.as_bytes().into(),
                            open,
                            dirty: false,
                        })
                        .collect();
                    let level = ChainLevel {
                        source: None,
                        has_retention,
                        ignores: false,
                        last,
                        rules,
                    };
                    (key.as_bytes().to_vec(), level)
                })
                .collect();
            for &(key, _, _, rules) in levels {
                for (dest, _) in rules {
                    if let Some(dest) = by_key.get_mut(dest.as_bytes()) {
                        dest.source.get_or_insert_with(|| key.as_bytes().into());
                    }
                }
            }
            Self(levels[0].0.as_bytes().to_vec(), by_key)
        }

        /// Makes `dest`, recreated since, name `source` as its source.
        fn relink(mut self, dest: &str, source: &str) -> Self {
            self.1.get_mut(dest.as_bytes()).unwrap().source = Some(source.as_bytes().into());
            self
        }

        /// Gives each of `keys` an IGNORE.
        fn ignoring(mut self, keys: &[&str]) -> Self {
            for key in keys {
                self.1.get_mut(key.as_bytes()).unwrap().ignores = true;
            }
            self
        }

        fn order(&self, back_fills: bool) -> BatchOrder {
            chain_order(&self.0, self.1[&self.0].clone(), back_fills, |key| {
                assert_ne!(key, self.0, "the source is held for writing: never open it");
                Ok(self.1.get(key).cloned())
            })
        }
    }

    #[test]
    fn a_back_fill_above_a_retained_middle_level_needs_single_writes() {
        for (mid, dst) in [(true, false), (false, true), (true, true)] {
            let chain = Levels::new(&[
                ("src", false, Some(35), &[("mid", Some(30))]),
                ("mid", mid, Some(20), &[("dst", Some(20))]),
                ("dst", dst, Some(0), &[("end", Some(0))]),
                ("end", false, None, &[]),
            ]);
            assert_eq!(chain.order(true), Items, "retention {mid} {dst}");
            // Each level is behind the bucket its source writes next, so appends stay appends.
            assert_eq!(chain.order(false), Merge, "retention {mid} {dst}");
        }
    }

    /// Retention on the source, or on a destination that feeds nothing, is already handled by
    /// the batch path.
    #[test]
    fn retention_at_either_end_of_a_chain_merges() {
        let chain = Levels::new(&[
            ("src", true, Some(35), &[("mid", Some(30))]),
            ("mid", false, Some(90), &[("dst", Some(80))]),
            ("dst", true, Some(90), &[]),
        ]);
        assert_eq!(chain.order(true), Merge);
        assert_eq!(chain.order(false), Merge);
    }

    /// A direct write can put a destination at or past the bucket its source writes next, so
    /// even an appending batch back-fills it.
    #[test]
    fn an_append_below_a_level_ahead_of_its_source_needs_single_writes() {
        let ahead = |mid_last, open| {
            Levels::new(&[
                ("src", false, Some(35), &[("mid", open)]),
                ("mid", false, mid_last, &[("dst", Some(0))]),
                ("dst", true, None, &[("end", None)]),
                ("end", false, None, &[]),
            ])
            .order(false)
        };
        assert_eq!(ahead(Some(31), Some(30)), Items);
        assert_eq!(ahead(Some(30), Some(30)), Items);
        assert_eq!(ahead(Some(29), Some(30)), Merge);
        // With no open bucket the next one written is unknown.
        assert_eq!(ahead(Some(0), None), Items);
        assert_eq!(ahead(None, None), Merge);
    }

    #[test]
    fn a_dirty_rule_above_a_retained_level_needs_single_writes() {
        let mut chain = Levels::new(&[
            ("src", false, Some(35), &[("mid", Some(30))]),
            ("mid", true, Some(20), &[("dst", Some(20))]),
            ("dst", false, Some(0), &[]),
        ]);
        assert_eq!(chain.order(false), Merge);
        chain.1.get_mut(&b"src"[..]).unwrap().rules[0].dirty = true;
        assert_eq!(chain.order(false), Items);
    }

    /// One branch being ahead says nothing about its sibling.
    #[test]
    fn branches_are_judged_apart() {
        let chain = Levels::new(&[
            ("src", false, Some(35), &[("a", Some(30)), ("b", Some(30))]),
            ("a", false, Some(90), &[("a2", Some(80))]),
            ("a2", false, None, &[]),
            ("b", true, Some(20), &[("b2", Some(20))]),
            ("b2", false, None, &[]),
        ]);
        assert_eq!(chain.order(false), Merge);
        assert_eq!(chain.order(true), Items);
    }

    /// `dst` was deleted, recreated and given to `mid`, so the rule `src` still has for it is
    /// stale until the next write prunes it. Whichever rule comes first, only the live path
    /// counts: `mid` is ahead of `src`, while the stale rule has `dst` behind it.
    #[test]
    fn a_stale_rule_does_not_hide_the_live_path_to_its_destination() {
        let rules = [("mid", Some(160)), ("dst", Some(160))];
        for rules in [[rules[0], rules[1]], [rules[1], rules[0]]] {
            let chain = Levels::new(&[
                ("src", false, Some(162), &rules),
                ("mid", false, Some(230), &[("dst", Some(230))]),
                ("dst", true, None, &[("end", None)]),
                ("end", false, None, &[]),
            ])
            .relink("dst", "mid");
            assert_eq!(chain.order(false), Items, "{rules:?}");
        }
    }

    /// The cascade never follows a stale rule, so what lies below one cannot need write order.
    #[test]
    fn nothing_below_a_stale_rule_counts() {
        let chain = Levels::new(&[
            ("src", false, Some(162), &[("dst", Some(160))]),
            ("dst", true, Some(200), &[("end", Some(200))]),
            ("end", false, None, &[]),
        ])
        .relink("dst", "other");
        assert_eq!(chain.order(true), Merge);
    }

    /// Nothing caps how many rules a source has, so the walk opens each series once however many
    /// there are.
    #[test]
    fn a_wide_chain_opens_each_series_once() {
        const WIDTH: usize = 5_000;
        let names: Vec<(String, String)> = (0..WIDTH)
            .map(|i| (format!("mid:{i}"), format!("dst:{i}")))
            .collect();
        let from_source: Vec<(&str, Option<Timestamp>)> = names
            .iter()
            .map(|(mid, _)| (mid.as_str(), Some(30)))
            .collect();
        let below: Vec<[(&str, Option<Timestamp>); 1]> = names
            .iter()
            .map(|(_, dst)| [(dst.as_str(), Some(20))])
            .collect();
        let mut levels: Vec<Level> = vec![("src", false, Some(35), &from_source)];
        for ((mid, dst), rules) in names.iter().zip(&below) {
            levels.push((mid, true, Some(20), rules));
            levels.push((dst, false, None, &[]));
        }
        let chain = Levels::new(&levels);

        let opened = std::cell::Cell::new(0);
        let source = chain.1[&chain.0].clone();
        let order = chain_order(&chain.0, source, false, |key| {
            opened.set(opened.get() + 1);
            Ok(chain.1.get(key).cloned())
        });
        assert_eq!(order, Merge);
        assert_eq!(opened.get(), 2 * WIDTH);
        assert_eq!(chain.order(true), Items);
    }

    /// Rule creation refuses cycles, but a corrupt topology must neither loop nor open the
    /// source, whose guard the caller holds.
    #[test]
    fn a_cycle_ends_the_walk() {
        let chain = Levels::new(&[
            ("src", false, Some(35), &[("mid", Some(30))]),
            ("mid", false, Some(20), &[("dst", Some(20))]),
            ("dst", false, Some(0), &[("src", Some(0)), ("mid", Some(0))]),
        ]);
        assert_eq!(chain.order(true), Merge);
    }

    /// Applying items one by one is right for any batch, so a level that cannot be read asks
    /// for it. A missing one has nothing below it.
    #[test]
    fn an_unreadable_level_needs_single_writes_and_a_missing_one_does_not() {
        let source = Levels::new(&[("src", false, Some(35), &[("mid", Some(30))])]);
        let level = source.1[&b"src"[..]].clone();
        assert_eq!(source.order(true), Merge);
        let order = chain_order(b"src", level, true, |_| Err(ValkeyError::Str("busy")));
        assert_eq!(order, Items);
    }

    #[test]
    fn a_back_fill_into_an_ignoring_destination_needs_runs() {
        let chain = || {
            Levels::new(&[
                (
                    "src",
                    false,
                    Some(35),
                    &[("mid", Some(30)), ("other", Some(30))],
                ),
                ("mid", false, Some(20), &[("dst", Some(20))]),
                ("other", false, Some(20), &[]),
                ("dst", false, Some(0), &[]),
            ])
        };
        for ignoring in ["mid", "other"] {
            let chain = chain().ignoring(&[ignoring]);
            assert_eq!(chain.order(true), Runs, "{ignoring}");
            assert_eq!(chain.order(false), Merge, "{ignoring}");
        }
        // A run of back-fills can append to `mid`, so the order within one matters to `dst`.
        for ignoring in [&["dst"][..], &["mid", "dst"], &["other", "dst"]] {
            let chain = chain().ignoring(ignoring);
            assert_eq!(chain.order(true), Items, "{ignoring:?}");
            assert_eq!(chain.order(false), Merge, "{ignoring:?}");
        }
    }

    /// Whatever else a chain holds, a level that needs single writes decides.
    #[test]
    fn single_writes_outrank_runs() {
        for rules in [["a", "b"], ["b", "a"]] {
            let rules = rules.map(|dest| (dest, Some(30)));
            let chain = Levels::new(&[
                ("src", false, Some(35), &rules),
                ("a", false, Some(20), &[]),
                ("b", true, Some(20), &[("b2", Some(20))]),
                ("b2", false, None, &[]),
            ])
            .ignoring(&["a"]);
            assert_eq!(chain.order(true), Items, "{rules:?}");
        }
    }

    /// Appends close buckets in order, wherever the destination's newest sample is. One level
    /// further down they can be back-fills.
    #[test]
    fn an_append_below_a_level_ahead_of_its_source_reaches_ignore_out_of_order() {
        let chain = |ignoring| {
            Levels::new(&[
                ("src", false, Some(35), &[("mid", Some(30))]),
                ("mid", false, Some(90), &[("dst", Some(80))]),
                ("dst", false, None, &[]),
            ])
            .ignoring(&[ignoring])
        };
        assert_eq!(chain("mid").order(false), Merge);
        assert_eq!(chain("dst").order(false), Items);
    }

    #[test]
    fn a_policy_ignores_by_time_or_at_the_newest_sample() {
        let policy = |max_time_delta, max_value_delta| SampleDuplicatePolicy {
            policy: None,
            max_time_delta,
            max_value_delta,
        };
        assert!(!can_ignore(&policy(0, 0.0)));
        assert!(can_ignore(&policy(10, 0.0)));
        assert!(can_ignore(&policy(0, 3.0)));
    }

    #[test]
    fn a_run_only_appends_or_only_back_fills() {
        /// The runs `timestamps` fall into, each applied before the next is measured.
        fn runs(series: &mut TimeSeries, timestamps: &[Timestamp]) -> Vec<Vec<Timestamp>> {
            let batch = batch(timestamps);
            let mut rest = batch.as_slice();
            let mut runs = Vec::new();
            while !rest.is_empty() {
                let (run, after) = rest.split_at(series.leading_run(rest));
                for sample in run {
                    series.add(sample.timestamp, sample.value, None);
                }
                runs.push(run.iter().map(|s| s.timestamp).collect());
                rest = after;
            }
            runs
        }
        let series = |stored: &[Timestamp]| series_with_rule(AggregationType::Sum, stored);

        assert_eq!(series(&[]).leading_run(&[]), 0);
        assert_eq!(runs(&mut series(&[]), &[10, 20, 30]), [[10, 20, 30]]);
        // At the newest sample is a back-fill, stored before the batch or by it.
        assert_eq!(
            runs(&mut series(&[30]), &[30, 5, 40, 50, 50, 45, 60]),
            [vec![30, 5], vec![40, 50], vec![50, 45], vec![60]]
        );
    }

    /// 19 is dropped, so the newest sample is still 10 and 15 appends.
    #[test]
    fn an_ignored_sample_does_not_make_a_later_one_a_back_fill() {
        let mut series = series_with_rule(AggregationType::Sum, &[10]);
        series.sample_duplicates = SampleDuplicatePolicy {
            policy: Some(DuplicatePolicy::KeepLast),
            max_time_delta: 10,
            max_value_delta: 0.5,
        };
        let batch = [
            Sample::new(19, 0.0),
            Sample::new(15, 9.0),
            Sample::new(5, 1.0),
        ];
        assert_eq!(series.leading_run(&batch), 1);
        assert!(matches!(
            series.add(19, 0.0, None),
            SampleAddResult::Ignored(10)
        ));
        // The run of appends ends before the back-fill.
        assert_eq!(series.leading_run(&batch[1..]), 1);
    }
}
