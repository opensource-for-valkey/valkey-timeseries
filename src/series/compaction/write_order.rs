//! Whether a batch must reach a series' rules one write at a time.
//!
//! A batch normally merges into its source and then runs each rule over all of it at once, which
//! costs a fraction of what its single writes do. Where a rule's result depends on what a
//! destination held *between* two of the writes, only the single writes' order gives the single
//! writes' result, so such a batch is applied item by item, each item with its whole cascade.
use super::TEMP_VEC_LEN;
use crate::common::{Sample, Timestamp};
use crate::series::{TimeSeries, try_get_timeseries};
use ahash::AHashSet;
use smallvec::{SmallVec, smallvec};
use valkey_module::{Context, ValkeyError, ValkeyResult};

impl TimeSeries {
    /// Whether `batch`, in write order, must be applied to this series item by item. Two kinds of
    /// rule ask for it:
    ///
    /// - A `twa` rule on this series, when a sample back-fills or repeats a stored timestamp or
    ///   an earlier one in the batch. A back-fill refreshes the buckets beside it as they are at
    ///   that moment: the retention floor then in force, whether the rule has seen the sample
    ///   before its bucket, and which buckets the destination's IGNORE dropped.
    /// - A chain with retention on a destination that feeds rules of its own: see
    ///   [`chain_needs_write_order`].
    ///
    /// Other batches merge, ordinary appends into either kind included.
    ///
    /// Opens the destinations below this series for reading, so no series among them may be held
    /// for writing.
    pub(crate) fn needs_write_order(&self, ctx: &Context, batch: &[Sample]) -> bool {
        if self.rules.is_empty() {
            return false;
        }
        let back_fills = self.is_back_filled_by(batch);
        if back_fills && self.has_neighbor_rule() {
            return true;
        }
        // One write has no order to keep.
        batch.len() > 1
            && chain_needs_write_order(&self.key, ChainLevel::of(self), back_fills, |key| {
                chain_level(ctx, key)
            })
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

/// One series of a rule chain, as [`chain_needs_write_order`] sees it.
#[derive(Clone, Debug, Default)]
struct ChainLevel {
    /// The source its back-link names, if any.
    source: Option<Box<[u8]>>,
    has_retention: bool,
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

/// A series whose rules [`chain_needs_write_order`] has still to follow.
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

/// Whether a batch into `source`, stored under `source_key`, could leave a series further down
/// the chain unlike its single writes do.
///
/// That takes a destination with retention whose own rules read it. Each bucket written there can
/// raise its retention floor, which decides whether it accepts an older bucket and what its rules
/// still see when they recalculate one. The batch path writes its appends first and hands the
/// next level only what the destination holds at the end, so an older bucket it should have
/// passed on is lost, or one already published further down is recalculated from nothing and
/// deleted. Ordering the bucket writes as the batch does would not be enough: by then the source
/// holds the batch's last values, not those each write saw.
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
/// A level that cannot be read asks for write order, which is right for any batch. `source_key`
/// is never looked up, since the caller holds it. Iterative, like the walks in `links`.
fn chain_needs_write_order(
    source_key: &[u8],
    source: ChainLevel,
    back_fills: bool,
    level: impl Fn(&[u8]) -> ValkeyResult<Option<ChainLevel>>,
) -> bool {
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
                Err(_) => return true,
            };
            if dest.rules.is_empty() || dest.source.as_ref() != Some(&key) {
                continue;
            }
            let reached = dest
                .last
                .is_some_and(|last| rule.open.is_none_or(|open| last >= open));
            let back_fills = back_fills || rule.dirty || reached;
            if back_fills && dest.has_retention {
                return true;
            }
            visited.insert(rule.dest.clone());
            pending.push(PendingLevel {
                key: rule.dest,
                rules: dest.rules,
                back_fills,
            });
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregators::{AggregationType, Aggregator};
    use crate::series::SeriesLink;
    use crate::series::compaction::CompactionRule;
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
    /// first level with a rule for it.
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

        fn need_write_order(&self, back_fills: bool) -> bool {
            chain_needs_write_order(&self.0, self.1[&self.0].clone(), back_fills, |key| {
                assert_ne!(key, self.0, "the source is held for writing: never open it");
                Ok(self.1.get(key).cloned())
            })
        }
    }

    #[test]
    fn a_back_fill_above_a_retained_middle_level_needs_write_order() {
        for (mid, dst) in [(true, false), (false, true), (true, true)] {
            let chain = Levels::new(&[
                ("src", false, Some(35), &[("mid", Some(30))]),
                ("mid", mid, Some(20), &[("dst", Some(20))]),
                ("dst", dst, Some(0), &[("end", Some(0))]),
                ("end", false, None, &[]),
            ]);
            assert!(chain.need_write_order(true), "retention {mid} {dst}");
            // Each level is behind the bucket its source writes next, so appends stay appends.
            assert!(!chain.need_write_order(false), "retention {mid} {dst}");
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
        assert!(!chain.need_write_order(true));
        assert!(!chain.need_write_order(false));
    }

    /// A direct write can put a destination at or past the bucket its source writes next, so
    /// even an appending batch back-fills it.
    #[test]
    fn an_append_below_a_level_ahead_of_its_source_needs_write_order() {
        let ahead = |mid_last, open| {
            Levels::new(&[
                ("src", false, Some(35), &[("mid", open)]),
                ("mid", false, mid_last, &[("dst", Some(0))]),
                ("dst", true, None, &[("end", None)]),
                ("end", false, None, &[]),
            ])
            .need_write_order(false)
        };
        assert!(ahead(Some(31), Some(30)));
        assert!(ahead(Some(30), Some(30)));
        assert!(!ahead(Some(29), Some(30)));
        // With no open bucket the next one written is unknown.
        assert!(ahead(Some(0), None));
        assert!(!ahead(None, None));
    }

    #[test]
    fn a_dirty_rule_above_a_retained_level_needs_write_order() {
        let mut chain = Levels::new(&[
            ("src", false, Some(35), &[("mid", Some(30))]),
            ("mid", true, Some(20), &[("dst", Some(20))]),
            ("dst", false, Some(0), &[]),
        ]);
        assert!(!chain.need_write_order(false));
        chain.1.get_mut(&b"src"[..]).unwrap().rules[0].dirty = true;
        assert!(chain.need_write_order(false));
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
        assert!(!chain.need_write_order(false));
        assert!(chain.need_write_order(true));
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
            assert!(chain.need_write_order(false), "{rules:?}");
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
        assert!(!chain.need_write_order(true));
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
        assert!(!chain_needs_write_order(&chain.0, source, false, |key| {
            opened.set(opened.get() + 1);
            Ok(chain.1.get(key).cloned())
        }));
        assert_eq!(opened.get(), 2 * WIDTH);
        assert!(chain.need_write_order(true));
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
        assert!(!chain.need_write_order(true));
    }

    /// Applying items one by one is right for any batch, so a level that cannot be read asks
    /// for it. A missing one has nothing below it.
    #[test]
    fn an_unreadable_level_needs_write_order_and_a_missing_one_does_not() {
        let source = Levels::new(&[("src", false, Some(35), &[("mid", Some(30))])]);
        let level = source.1[&b"src"[..]].clone();
        assert!(!source.need_write_order(true));
        assert!(chain_needs_write_order(b"src", level, true, |_| {
            Err(ValkeyError::Str("busy"))
        }));
    }
}
