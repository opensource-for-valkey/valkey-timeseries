//! Whether a batch must reach a series' rules one write at a time.
//!
//! A batch normally merges into its source and then runs each rule over all of it at once, which
//! costs a fraction of what its single writes do. Where a rule's result depends on what a
//! destination held *between* two of the writes, only the single writes' order gives the single
//! writes' result, so such a batch is applied item by item, each item with its whole cascade.
use super::TEMP_VEC_LEN;
use crate::common::{Sample, Timestamp};
use crate::series::{TimeSeries, try_get_timeseries};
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
/// A level that cannot be read asks for write order, which is right for any batch. A stale rule,
/// whose destination no longer names its source, is followed like a live one: the cascade skips
/// it, so this can only cost time. `source_key` is never looked up, since the caller holds it.
/// Iterative and visiting each key once, like the walks in `links`.
fn chain_needs_write_order(
    source_key: &[u8],
    source: ChainLevel,
    back_fills: bool,
    level: impl Fn(&[u8]) -> ValkeyResult<Option<ChainLevel>>,
) -> bool {
    let mut visited: SmallVec<[Box<[u8]>; TEMP_VEC_LEN]> = smallvec![source_key.into()];
    // Rules left to follow, each with whether a write can reach its source as a back-fill.
    let mut pending: SmallVec<[(ChainRule, bool); TEMP_VEC_LEN]> = SmallVec::new();
    pending.extend(source.rules.into_iter().map(|rule| (rule, back_fills)));

    while let Some((rule, back_fills)) = pending.pop() {
        if visited.contains(&rule.dest) {
            continue;
        }
        let dest = match level(&rule.dest) {
            Ok(Some(dest)) => dest,
            Ok(None) => continue,
            Err(_) => return true,
        };
        visited.push(rule.dest);
        if dest.rules.is_empty() {
            continue;
        }
        let reached = dest
            .last
            .is_some_and(|last| rule.open.is_none_or(|open| last >= open));
        let back_fills = back_fills || rule.dirty || reached;
        if back_fills && dest.has_retention {
            return true;
        }
        pending.extend(dest.rules.into_iter().map(|rule| (rule, back_fills)));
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

    /// The chain's levels by key; the first is the source.
    struct Levels(Vec<u8>, HashMap<Vec<u8>, ChainLevel>);

    impl Levels {
        fn new(levels: &[Level]) -> Self {
            let by_key = levels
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
                        has_retention,
                        last,
                        rules,
                    };
                    (key.as_bytes().to_vec(), level)
                })
                .collect();
            Self(levels[0].0.as_bytes().to_vec(), by_key)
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
