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
//!   whose value it rejects. The ones that test values one by one (regexes, substring exclusions)
//!   share one walk that removes a value any of them rejects: of the ranges their prefixes cover
//!   when every one of them has prefixes, else of every value. The rest keep their key lookups and
//!   range walks, which are cheaper than a full walk.

use super::predicate::inverse_walks_all_values;
use super::terms::{ValueSource, minimal_prefixes};
use crate::labels::MAX_SCAN_PREFIXES;
use crate::labels::filters::{LabelFilter, PredicateMatch, PredicateValue};
use smallvec::{SmallVec, smallvec};
use std::collections::HashSet;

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
    let single = |i: usize| Planned {
        step: Step::Filter(&filters[i]),
        subtracting: filters[i].matches_empty(),
        cost: filters[i].cost(),
    };

    // Most selectors have a few filters on distinct labels: comparing their pairs costs less
    // than collecting and sorting them.
    let few = filters.len() <= PAIRWISE_MAX;
    if few && !shares_a_label(filters) {
        return (0..filters.len()).map(single).collect();
    }

    // The groupable filters ordered by label, then position, so the filters on one label are
    // adjacent: one sort instead of comparing every pair, which a selector with many labels
    // would make quadratic.
    let mut by_label: SmallVec<[usize; 8]> = (0..filters.len())
        .filter(|&i| groupable(&filters[i]))
        .collect();
    by_label.sort_unstable_by(|&a, &b| filters[a].label.cmp(&filters[b].label).then(a.cmp(&b)));
    if !few
        && by_label
            .windows(2)
            .all(|w| filters[w[0]].label != filters[w[1]].label)
    {
        return (0..filters.len()).map(single).collect();
    }

    let empties: SmallVec<[bool; 8]> = filters.iter().map(LabelFilter::matches_empty).collect();
    let mut grouped: SmallVec<[bool; 8]> = smallvec![false; filters.len()];
    // Each group with the position of the first filter on its label, where it is planned.
    let mut groups: SmallVec<[(usize, Planned<'_>); 2]> = SmallVec::new();
    for same in by_label.chunk_by(|&a, &b| filters[a].label == filters[b].label) {
        if same.len() < 2 {
            continue;
        }
        let (members, subtracting): (SmallVec<[usize; 4]>, bool) =
            if same.iter().any(|&k| !empties[k]) {
                (same.into(), false)
            } else {
                let walks = same
                    .iter()
                    .copied()
                    .filter(|&k| inverse_walks_all_values(&filters[k]));
                (walks.collect(), true)
            };
        if members.len() < 2 {
            continue;
        }
        // An intersecting group costs its cheapest member that rejects "": only those narrow
        // the read.
        let cost = members
            .iter()
            .filter(|&&k| subtracting || !empties[k])
            .map(|&k| filters[k].cost())
            .min()
            .unwrap_or_default();
        for &k in &members {
            grouped[k] = true;
        }
        groups.push((same[0], group(filters, &members, subtracting, cost)));
    }
    groups.sort_unstable_by_key(|(at, _)| *at);

    let mut groups = groups.into_iter().peekable();
    let mut steps = SmallVec::with_capacity(filters.len());
    for i in 0..filters.len() {
        if let Some((_, planned)) = groups.next_if(|(at, _)| *at == i) {
            steps.push(planned);
        }
        if !grouped[i] {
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

/// Up to this many filters, [`plan`] looks for a shared label by comparing pairs.
const PAIRWISE_MAX: usize = 8;

/// Whether two groupable filters share a label, by comparing every pair: for few filters only.
fn shares_a_label(filters: &[LabelFilter]) -> bool {
    filters.iter().enumerate().any(|(i, a)| {
        groupable(a)
            && filters[i + 1..]
                .iter()
                .any(|b| groupable(b) && a.label == b.label)
    })
}

/// `.*` and its negation are answered without reading the label, so they never join a group.
fn groupable(filter: &LabelFilter) -> bool {
    !matches!(
        filter.matcher,
        PredicateMatch::MatchAll | PredicateMatch::MatchNone
    )
}

/// Where an intersecting group's read gets its values.
pub(super) struct GroupSource<'f> {
    pub(super) values: ValueSource<'f>,
    /// The member every value from `values` already passes, which the per-value test can skip:
    /// the equality that names the values, or the prefix filter whose ranges they come from. A
    /// long list is matched by a scan, so retesting it per value would be quadratic.
    pub(super) implied: Option<usize>,
}

/// The values an intersecting group's read visits: the fewest values an equality member names,
/// else a prefix a member requires (the longest single one, or the shortest list, unless another
/// member requires a few longer prefixes that all lie in that one range), else all.
pub(super) fn value_source<'f>(members: &[&'f LabelFilter]) -> GroupSource<'f> {
    let values = members
        .iter()
        .enumerate()
        .filter_map(|(k, f)| match &f.matcher {
            PredicateMatch::Equal(PredicateValue::String(value)) if !value.is_empty() => {
                Some((k, std::slice::from_ref(value)))
            }
            PredicateMatch::Equal(PredicateValue::List(list))
                if !list.is_empty() && list.iter().all(|v| !v.is_empty()) =>
            {
                Some((k, list.as_slice()))
            }
            _ => None,
        })
        .min_by_key(|(_, values)| values.len());
    if let Some((k, values)) = values {
        return GroupSource {
            values: ValueSource::Values(values),
            implied: Some(k),
        };
    }

    let candidates: SmallVec<[_; 4]> = members
        .iter()
        .enumerate()
        .filter_map(|(k, f)| {
            // A regex's prefixes are only necessary, so their values still need the regex.
            let (prefixes, implied): (SmallVec<[&str; 2]>, _) = match &f.matcher {
                PredicateMatch::RegexEqual(re) => {
                    (re.prefixes().iter().map(String::as_str).collect(), None)
                }
                PredicateMatch::StartsWith(PredicateValue::String(prefix)) => {
                    (smallvec![prefix.as_str()], Some(k))
                }
                PredicateMatch::StartsWith(PredicateValue::List(list)) => {
                    (list.iter().map(String::as_str).collect(), Some(k))
                }
                _ => return None,
            };
            // An empty prefix narrows nothing.
            (!prefixes.is_empty() && prefixes.iter().all(|p| !p.is_empty()))
                .then_some((prefixes, implied))
        })
        .collect();
    // One range beats several; between single ranges, the longer prefix is the narrower.
    let shortest = candidates.iter().min_by_key(|(prefixes, _)| {
        (
            prefixes.len(),
            std::cmp::Reverse(prefixes.first().map_or(0, |p| p.len())),
        )
    });
    // But several ranges inside that one leave out some of what it reads: `api-01-`, `api-02-`
    // against `api-`. Not a long list, whose seeks can cost more than the values they skip.
    let inside = shortest.and_then(|(prefixes, _)| {
        let [outer] = prefixes.as_slice() else {
            return None;
        };
        candidates
            .iter()
            .filter(|(prefixes, _)| {
                (2..=MAX_SCAN_PREFIXES).contains(&prefixes.len())
                    && prefixes
                        .iter()
                        .all(|p| p.len() > outer.len() && p.starts_with(outer))
            })
            .min_by_key(|(prefixes, _)| prefixes.len())
    });
    match inside.or(shortest) {
        Some((prefixes, implied)) => GroupSource {
            values: ValueSource::Prefixes(prefixes.clone()),
            implied: *implied,
        },
        None => GroupSource {
            values: ValueSource::All,
            implied: None,
        },
    }
}

/// The values a subtracting group's read visits: those some member may reject. That is every value
/// unless each member has prefixes to look under.
pub(super) fn subtracting_source<'f>(members: &[&'f LabelFilter]) -> ValueSource<'f> {
    let mut prefixes = SmallVec::new();
    for member in members {
        match &member.matcher {
            PredicateMatch::RegexNotEqual(re) if !re.prefixes().is_empty() => {
                prefixes.extend(re.prefixes().iter().map(String::as_str));
            }
            _ => return ValueSource::All,
        }
    }
    ValueSource::Prefixes(prefixes)
}

/// Lists longer than this are tested through a set or sorted prefixes built once per read,
/// instead of a scan of the list per value.
const SCANNED_LIST_MAX: usize = 16;

/// The per-value tests of a group's read. Usually every member is tested as written, and the
/// read runs exactly those filters; only a long list gets a test of its own.
pub(super) enum MemberTests<'f> {
    Filters(SmallVec<[&'f LabelFilter; 4]>),
    /// Boxed: only a group with a long list builds it.
    Mixed(Box<[MemberTest<'f>]>),
}

/// One member's test of each value a group's read visits.
pub(super) enum MemberTest<'f> {
    Filter(&'f LabelFilter),
    /// The value is one of these (`!negated`) or none of them (`negated`).
    In {
        values: HashSet<&'f str, ahash::RandomState>,
        negated: bool,
    },
    /// The value starts with one of these (`!negated`) or none of them (`negated`); see
    /// [`minimal_prefixes`]. Boxed so the variant stays small.
    StartsWith {
        prefixes: Box<[&'f str]>,
        negated: bool,
    },
}

impl MemberTest<'_> {
    #[inline]
    pub(super) fn passes(&self, value: &str) -> bool {
        match self {
            MemberTest::Filter(filter) => filter.matches(value),
            MemberTest::In { values, negated } => values.contains(value) != *negated,
            MemberTest::StartsWith { prefixes, negated } => {
                // With no prefix extending another, the only one `value` can start with is the
                // greatest not after it.
                let i = prefixes.partition_point(|p| *p <= value);
                (i > 0 && value.starts_with(prefixes[i - 1])) != *negated
            }
        }
    }
}

/// Whether `filter` is a list long enough to get a [`MemberTest`] of its own.
fn is_long_list(filter: &LabelFilter) -> bool {
    match &filter.matcher {
        PredicateMatch::Equal(PredicateValue::List(list))
        | PredicateMatch::NotEqual(PredicateValue::List(list))
        | PredicateMatch::StartsWith(PredicateValue::List(list))
        | PredicateMatch::NotStartsWith(PredicateValue::List(list)) => {
            list.len() > SCANNED_LIST_MAX
        }
        _ => false,
    }
}

/// The per-value tests of a group's `members`, without `implied`, the one that supplies the
/// values the read visits: every one of them already passes it.
pub(super) fn member_tests<'f>(
    members: &[&'f LabelFilter],
    implied: Option<usize>,
) -> MemberTests<'f> {
    let tested: SmallVec<[&LabelFilter; 4]> = members
        .iter()
        .enumerate()
        .filter(|&(k, _)| implied != Some(k))
        .map(|(_, &filter)| filter)
        .collect();
    if !tested.iter().any(|f| is_long_list(f)) {
        return MemberTests::Filters(tested);
    }
    MemberTests::Mixed(
        tested
            .into_iter()
            .map(|filter| match &filter.matcher {
                // A list this long is not empty, so it matches exactly its members.
                PredicateMatch::Equal(PredicateValue::List(list))
                | PredicateMatch::NotEqual(PredicateValue::List(list))
                    if is_long_list(filter) =>
                {
                    MemberTest::In {
                        values: list.iter().map(String::as_str).collect(),
                        negated: matches!(filter.matcher, PredicateMatch::NotEqual(_)),
                    }
                }
                PredicateMatch::StartsWith(PredicateValue::List(list))
                | PredicateMatch::NotStartsWith(PredicateValue::List(list))
                    if is_long_list(filter) =>
                {
                    MemberTest::StartsWith {
                        prefixes: minimal_prefixes(list.iter().map(String::as_str))
                            .into_boxed_slice(),
                        negated: matches!(filter.matcher, PredicateMatch::NotStartsWith(_)),
                    }
                }
                _ => MemberTest::Filter(filter),
            })
            .collect(),
    )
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
    fn a_subtracting_group_reads_ranges_only_if_all_its_members_do() {
        let source = |filters: &[LabelFilter]| {
            let members: Vec<&LabelFilter> = filters.iter().collect();
            match subtracting_source(&members) {
                ValueSource::Prefixes(p) => format!("{p:?}"),
                ValueSource::Values(_) => panic!("a subtracting group never reads named values"),
                ValueSource::All => "all".to_string(),
            }
        };
        let several = || f(MatchOp::RegexNotEqual, "pod", "(api|web)-[0-9]+");
        let one = || f(MatchOp::RegexNotEqual, "pod", "db-[0-9]+");
        assert_eq!(source(&[several(), one()]), r#"["api-", "web-", "db-"]"#);
        for unlimited in [
            f(MatchOp::RegexNotEqual, "pod", ".*x"),
            f(MatchOp::NotContains, "pod", "x"),
        ] {
            assert_eq!(source(&[several(), unlimited]), "all");
        }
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
    fn groups_keep_the_place_of_their_label_among_interleaved_filters() {
        let filters = [
            f(MatchOp::Equal, "job", "x"),
            f(MatchOp::RegexEqual, "pod", "api-.*"),
            f(MatchOp::Equal, "env", "prod"),
            f(MatchOp::NotEqual, "pod", "api-0"),
            f(MatchOp::RegexNotEqual, "zone", ".*a"),
            f(MatchOp::RegexNotEqual, "zone", ".*b"),
            f(MatchOp::NotEqual, "zone", "c"),
        ];
        assert_eq!(
            shape(&filters),
            vec![
                (false, false, 1),
                (true, false, 2),
                (false, false, 1),
                (true, true, 2),
                (false, true, 1),
            ]
        );
    }

    #[test]
    fn many_filters_group_as_few_do() {
        // Past `PAIRWISE_MAX` the shared labels are found by sorting; the plan is the same.
        let mut filters = vec![
            f(MatchOp::RegexEqual, "pod", "api-.*"),
            f(MatchOp::RegexNotEqual, "zone", ".*a"),
        ];
        filters.extend((0..PAIRWISE_MAX).map(|i| f(MatchOp::Equal, &format!("l{i}"), "x")));
        filters.push(f(MatchOp::NotEqual, "pod", "api-0"));
        filters.push(f(MatchOp::RegexNotEqual, "zone", ".*b"));
        assert!(filters.len() > PAIRWISE_MAX);

        let mut want = vec![(true, false, 2), (true, true, 2)];
        want.extend((0..PAIRWISE_MAX).map(|_| (false, false, 1)));
        assert_eq!(shape(&filters), want);
    }

    #[test]
    fn many_distinct_labels_plan_one_step_each() {
        let filters: Vec<LabelFilter> = (0..10_000)
            .map(|i| f(MatchOp::RegexEqual, &format!("l{i}"), ".*x.*"))
            .collect();
        let steps = plan(&filters);
        assert_eq!(steps.len(), filters.len());
        assert!(steps.iter().all(|p| matches!(p.step, Step::Filter(_))));
    }

    #[test]
    fn the_member_supplying_the_values_is_implied() {
        let implied = |filters: &[LabelFilter]| {
            let members: Vec<&LabelFilter> = filters.iter().collect();
            value_source(&members).implied
        };
        let eq = f(MatchOp::RegexEqual, "l", "api-1|api-2");
        let ne = f(MatchOp::NotEqual, "l", "api-1");
        assert_eq!(implied(&[ne.clone(), eq.clone()]), Some(1));
        let starts = f(MatchOp::StartsWith, "l", "api");
        assert_eq!(implied(&[ne.clone(), starts]), Some(1));
        // A regex's literal prefix narrows the read but does not imply the regex.
        let regex = f(MatchOp::RegexEqual, "l", "api-[0-9]+");
        assert_eq!(implied(&[ne, regex]), None);
    }

    #[test]
    fn long_list_tests_agree_with_the_filters() {
        let list = |op, values: &[&str]| {
            let values: Vec<String> = values.iter().map(|v| v.to_string()).collect();
            LabelFilter::create_with_value(op, "l", PredicateValue::from(values)).unwrap()
        };
        let mut words: Vec<&str> = vec!["a", "ab", "abc", "b", "ba", "bz", "c", "ca", "cab"];
        words.extend(["d", "e", "f", "g", "h", "i", "j", "k", "m", "n", "z"]);
        assert!(words.len() > SCANNED_LIST_MAX);
        let filters = [
            list(MatchOp::Equal, &words),
            list(MatchOp::NotEqual, &words),
            list(MatchOp::StartsWith, &words),
            list(MatchOp::NotStartsWith, &words),
        ];
        let members: Vec<&LabelFilter> = filters.iter().collect();
        let MemberTests::Mixed(tests) = member_tests(&members, None) else {
            panic!("long lists get tests of their own");
        };
        assert!(tests.iter().all(|t| !matches!(t, MemberTest::Filter(_))));

        let probes = [
            "", "a", "aa", "abd", "abcd", "b", "bb", "by", "cb", "caba", "l", "zz",
        ];
        for (filter, test) in filters.iter().zip(&tests) {
            for value in probes {
                assert_eq!(
                    test.passes(value),
                    filter.matches(value),
                    "{filter:?} {value:?}"
                );
            }
        }
    }

    #[test]
    fn the_narrowest_source_wins() {
        let source = |filters: &[LabelFilter]| {
            let members: Vec<&LabelFilter> = filters.iter().collect();
            match value_source(&members).values {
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
                f(MatchOp::RegexEqual, "l", "(api|web)-[0-9]+"),
            ]),
            r#"prefixes ["api-", "web-"]"#
        );
        // Several ranges inside the single one read less than it does, in either order.
        let few = || f(MatchOp::RegexEqual, "l", "api-0[1-3]-.+");
        for outer in ["api-.*", "api-[0-9]+-x.*"] {
            let outer = || f(MatchOp::RegexEqual, "l", outer);
            for filters in [[few(), outer()], [outer(), few()]] {
                assert_eq!(
                    source(&filters),
                    r#"prefixes ["api-01-", "api-02-", "api-03-"]"#
                );
            }
        }
        // Not when one of them reaches outside it, or only repeats it.
        for several in ["(api-0|web)-[0-9]+", "(api-|api-1)[0-9]+"] {
            assert_eq!(
                source(&[
                    f(MatchOp::RegexEqual, "l", several),
                    f(MatchOp::RegexEqual, "l", "api-.*"),
                ]),
                r#"prefixes ["api-"]"#
            );
        }
        assert_eq!(
            source(&[
                f(MatchOp::RegexEqual, "l", ".*a"),
                f(MatchOp::RegexNotEqual, "l", "b.*"),
            ]),
            "all"
        );
    }
}
