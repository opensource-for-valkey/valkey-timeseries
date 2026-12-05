//! Planning the filters of one AND-list into steps, folding filters on one label into one read.
//!
//! A series carries at most one value per label, so for a series that carries the label, each
//! filter on it is a test of that one value. Filters that would each walk the label's values can
//! therefore share one walk. Prometheus does this for its same-polarity regex scans
//! (prometheus/prometheus#18887). An in-memory dictionary allows more: a group can be narrowed to
//! the values or prefixes one of its members requires.
//!
//! There are two kinds of group:
//!
//! * **Intersecting**: some filter on the label rejects `""`, so every match carries the label.
//!   Then *every* filter on the label, whichever way it would run alone, folds into one test: a
//!   series matches when its value passes them all. A filter that accepts `""` would only remove
//!   the series whose value it rejects, and with the label required that is the same test. The
//!   read visits an equality's values when a member has one, else the range of a prefix a member
//!   requires, else every value.
//! * **Subtracting**: every filter on the label accepts `""`, so each only removes the series
//!   whose value it rejects. The ones that would walk every value (regexes, substring exclusions)
//!   share one walk that removes a value any of them rejects. The rest keep their key lookups and
//!   range walks, which are cheaper than a full walk.

use super::predicate::inverse_walks_all_values;
use super::terms::ValueSource;
use crate::labels::filters::{LabelFilter, PredicateMatch, PredicateValue};
use smallvec::{SmallVec, smallvec};

/// One unit of the planner's work.
pub(super) enum Step<'f> {
    Filter(&'f LabelFilter),
    /// Two or more filters on one label read with one pass over its values; see the module
    /// docs. Ordered cheapest first, so the per-value test fails as early as it can. Boxed so a
    /// step stays two words: every query plans and sorts steps, and few have a group.
    Group(Box<[&'f LabelFilter]>),
}

pub(super) struct Planned<'f> {
    pub(super) step: Step<'f>,
    /// The step only removes series: it also selects the series without its label.
    pub(super) subtracting: bool,
    pub(super) cost: usize,
}

/// The steps for `filters`, unordered. One step per filter unless two filters share a label.
pub(super) fn plan(filters: &[LabelFilter]) -> SmallVec<[Planned<'_>; 4]> {
    if !shares_a_label(filters) {
        return filters
            .iter()
            .map(|filter| Planned {
                step: Step::Filter(filter),
                subtracting: filter.matches_empty(),
                cost: filter.cost(),
            })
            .collect();
    }

    let empties: SmallVec<[bool; 8]> = filters.iter().map(LabelFilter::matches_empty).collect();
    let single = |i: usize| Planned {
        step: Step::Filter(&filters[i]),
        subtracting: empties[i],
        cost: filters[i].cost(),
    };

    let mut steps = SmallVec::with_capacity(filters.len());
    let mut taken: SmallVec<[bool; 8]> = smallvec![false; filters.len()];
    for (i, filter) in filters.iter().enumerate() {
        if taken[i] {
            continue;
        }
        taken[i] = true;
        if !groupable(filter) {
            steps.push(single(i));
            continue;
        }
        let mut same: SmallVec<[usize; 4]> = smallvec![i];
        same.extend(
            (i + 1..filters.len()).filter(|&j| {
                !taken[j] && groupable(&filters[j]) && filters[j].label == filter.label
            }),
        );

        if same.len() > 1 && same.iter().any(|&k| !empties[k]) {
            for &k in &same {
                taken[k] = true;
            }
            let cost = same
                .iter()
                .filter(|&&k| !empties[k])
                .map(|&k| filters[k].cost())
                .min()
                .unwrap_or_default();
            steps.push(group(filters, &same, false, cost));
            continue;
        }

        same.retain(|k| inverse_walks_all_values(&filters[*k]));
        if same.len() > 1 {
            for &k in &same {
                taken[k] = true;
            }
            let cost = same.iter().map(|&k| filters[k].cost()).min().unwrap_or(0);
            steps.push(group(filters, &same, true, cost));
        }
        if !same.contains(&i) || same.len() == 1 {
            steps.push(single(i));
        }
    }
    steps
}

fn group<'f>(
    filters: &'f [LabelFilter],
    ids: &[usize],
    subtracting: bool,
    cost: usize,
) -> Planned<'f> {
    let mut members: Box<[&LabelFilter]> = ids.iter().map(|&k| &filters[k]).collect();
    members.sort_by_cached_key(|f| f.cost());
    Planned {
        step: Step::Group(members),
        subtracting,
        cost,
    }
}

/// `.*` and its negation are answered without reading the label, so they never join a group.
fn groupable(filter: &LabelFilter) -> bool {
    !matches!(
        filter.matcher,
        PredicateMatch::MatchAll | PredicateMatch::MatchNone
    )
}

fn shares_a_label(filters: &[LabelFilter]) -> bool {
    filters.iter().enumerate().any(|(i, a)| {
        groupable(a)
            && filters[i + 1..]
                .iter()
                .any(|b| groupable(b) && a.label == b.label)
    })
}

/// The values an intersecting group's read visits: the fewest values an equality member names,
/// else a prefix a member requires (the longest single one, or the shortest list), else all.
pub(super) fn value_source<'f>(members: &[&'f LabelFilter]) -> ValueSource<'f> {
    let values = members
        .iter()
        .filter_map(|f| match &f.matcher {
            PredicateMatch::Equal(PredicateValue::String(value)) if !value.is_empty() => {
                Some(std::slice::from_ref(value))
            }
            PredicateMatch::Equal(PredicateValue::List(list))
                if !list.is_empty() && list.iter().all(|v| !v.is_empty()) =>
            {
                Some(list.as_slice())
            }
            _ => None,
        })
        .min_by_key(|values| values.len());
    if let Some(values) = values {
        return ValueSource::Values(values);
    }

    let prefixes = members
        .iter()
        .filter_map(|f| {
            let prefixes: SmallVec<[&str; 2]> = match &f.matcher {
                PredicateMatch::RegexEqual(re) => smallvec![re.prefix()?],
                PredicateMatch::StartsWith(PredicateValue::String(prefix)) => {
                    smallvec![prefix.as_str()]
                }
                PredicateMatch::StartsWith(PredicateValue::List(list)) => {
                    list.iter().map(String::as_str).collect()
                }
                _ => return None,
            };
            // An empty prefix narrows nothing.
            (!prefixes.is_empty() && prefixes.iter().all(|p| !p.is_empty())).then_some(prefixes)
        })
        // One range beats several; between single ranges, the longer prefix is the narrower.
        .min_by_key(|prefixes| {
            (
                prefixes.len(),
                std::cmp::Reverse(prefixes.first().map_or(0, |p| p.len())),
            )
        });
    match prefixes {
        Some(prefixes) => ValueSource::Prefixes(prefixes),
        None => ValueSource::All,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::labels::filters::MatchOp;

    fn f(op: MatchOp, label: &str, value: &str) -> LabelFilter {
        LabelFilter::create(op, label, value).unwrap()
    }

    /// (is a group, subtracting, labels of members) per step, in plan order.
    fn shape(filters: &[LabelFilter]) -> Vec<(bool, bool, usize)> {
        plan(filters)
            .iter()
            .map(|p| match &p.step {
                Step::Filter(_) => (false, p.subtracting, 1),
                Step::Group(members) => (true, p.subtracting, members.len()),
            })
            .collect()
    }

    #[test]
    fn distinct_labels_plan_one_step_per_filter() {
        let filters = [
            f(MatchOp::RegexEqual, "a", ".*x.*"),
            f(MatchOp::RegexEqual, "b", ".*y.*"),
        ];
        assert_eq!(shape(&filters), vec![(false, false, 1), (false, false, 1)]);
    }

    #[test]
    fn a_required_label_folds_every_filter_on_it() {
        // `!~` accepts "", `!=` too: alone they subtract, here they fold into the intersection.
        let filters = [
            f(MatchOp::RegexEqual, "pod", "api-.*"),
            f(MatchOp::RegexNotEqual, "pod", ".*-canary"),
            f(MatchOp::NotEqual, "pod", "api-0"),
            f(MatchOp::Equal, "job", "x"),
        ];
        assert_eq!(shape(&filters), vec![(true, false, 3), (false, false, 1)]);
    }

    #[test]
    fn subtracting_filters_share_only_full_walks() {
        // The two regexes walk every value; `!=` is a key lookup and stays apart.
        let filters = [
            f(MatchOp::NotEqual, "pod", "a"),
            f(MatchOp::RegexNotEqual, "pod", ".*x"),
            f(MatchOp::RegexNotEqual, "pod", ".*y"),
        ];
        assert_eq!(shape(&filters), vec![(true, true, 2), (false, true, 1)]);
    }

    #[test]
    fn a_lone_walk_among_lookups_is_not_grouped() {
        let filters = [
            f(MatchOp::NotEqual, "pod", "a"),
            f(MatchOp::NotEqual, "pod", "b"),
            f(MatchOp::RegexNotEqual, "pod", ".*y"),
        ];
        assert_eq!(
            shape(&filters),
            vec![(false, true, 1), (false, true, 1), (false, true, 1)]
        );
    }

    #[test]
    fn match_all_and_none_stay_single() {
        let filters = [
            f(MatchOp::RegexEqual, "pod", ".*"),
            f(MatchOp::RegexEqual, "pod", ".*x.*"),
        ];
        assert_eq!(shape(&filters), vec![(false, true, 1), (false, false, 1)]);
    }

    #[test]
    fn the_narrowest_source_wins() {
        let source = |filters: &[LabelFilter]| {
            let members: Vec<&LabelFilter> = filters.iter().collect();
            match value_source(&members) {
                ValueSource::Values(v) => format!("values {v:?}"),
                ValueSource::Prefixes(p) => format!("prefixes {p:?}"),
                ValueSource::All => "all".to_string(),
            }
        };
        assert_eq!(
            source(&[
                f(MatchOp::RegexEqual, "l", "api-.*"),
                f(MatchOp::RegexEqual, "l", "api-1|api-2"),
            ]),
            r#"values ["api-1", "api-2"]"#
        );
        assert_eq!(
            source(&[
                f(MatchOp::RegexEqual, "l", "a.*"),
                f(MatchOp::RegexEqual, "l", "api-.*"),
            ]),
            r#"prefixes ["api-"]"#
        );
        assert_eq!(
            source(&[
                f(MatchOp::RegexEqual, "l", ".*a"),
                f(MatchOp::RegexNotEqual, "l", "b.*"),
            ]),
            "all"
        );
    }
}
