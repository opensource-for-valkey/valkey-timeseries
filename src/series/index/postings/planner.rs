//! Boolean set algebra: assembling a list of filters or selectors into a single posting list.
//!
//! Follows Prometheus's `PostingsForMatchers` strategy. Matchers are split into intersecting and
//! subtracting sets, ordered so the intersecting ones run first (keeping the base of subtraction
//! small and stable), and cheap matchers run before expensive ones. Degenerate matchers
//! (`.*`, and the presence checks `l!=""` / `l=""` however they are spelled) are answered
//! without running a predicate over label values. Filters sharing a label are first folded into
//! one read of its values; see [`super::label_groups`].

use super::label_groups::{MemberTests, Planned, Step, member_tests, plan, value_source};
use super::terms::{Terms, ValueSource, intersection, union_cow};
use super::{PostingList, Postings};
use crate::labels::filters::{FilterList, LabelFilter, PredicateMatch, SeriesSelector};
use smallvec::SmallVec;
use std::borrow::Cow;
use valkey_module::ValkeyResult;

impl<'a> Terms<'a> {
    /// `postings_for_label_filters` assembles a single postings iterator against the index
    /// based on the given matchers.
    pub(super) fn postings_for_label_filters(
        self,
        filters: &[LabelFilter],
    ) -> ValkeyResult<Cow<'a, PostingList>> {
        if filters.is_empty() {
            return Ok(Cow::Borrowed(self.all()));
        }
        if filters.len() == 1 {
            let filter = &filters[0];
            // shortcut the handling of simple equality matchers
            if !filter.is_negative_matcher() && !filter.matches_empty() {
                let it = self.postings_for_filter(filter)?;
                if it.is_empty() {
                    return Ok(Cow::Owned(PostingList::new()));
                }
                return Ok(it);
            }
        }

        let mut its: SmallVec<[Cow<PostingList>; 4]> = SmallVec::new();
        let mut not_its: SmallVec<[Cow<PostingList>; 4]> = SmallVec::new();

        // A filter that accepts "" also selects the series without its label, so it can only
        // remove series (`not_its`, or nothing for `.*`). One that rejects "" needs the label
        // present and intersects (`its`), even when negative (`l!=""`, `l!~"a*"`). Intersecting
        // filters run first, cheapest first, so an empty one returns before any subtracting work.
        // Filters on one label that would each read its values share one read; see
        // `label_groups`.
        let mut steps = plan(filters);
        steps.sort_by_key(|step| (step.subtracting, step.cost));

        for Planned {
            step,
            subtracting: matches_empty,
            ..
        } in steps
        {
            let filter = match step {
                Step::Filter(filter) => filter,
                // Every series whose value passes every member.
                Step::Group(members) if !matches_empty => {
                    let source = value_source(&members);
                    let (label, values) = (&members[0].label, &source.values);
                    // One closure per kind, so the usual one runs the filters directly.
                    let it = match member_tests(&members, source.implied) {
                        MemberTests::Filters(tests) => {
                            self.postings_for_values_where(label, values, |value| {
                                tests.iter().all(|t| t.matches(value))
                            })
                        }
                        MemberTests::Mixed(tests) => {
                            self.postings_for_values_where(label, values, |value| {
                                tests.iter().all(|t| t.passes(value))
                            })
                        }
                    };
                    if it.is_empty() {
                        return Ok(Cow::Owned(PostingList::new()));
                    }
                    its.push(it);
                    continue;
                }
                // Every series carrying the label with a value some member rejects.
                Step::Group(members) => {
                    let label = &members[0].label;
                    not_its.push(match member_tests(&members, None) {
                        MemberTests::Filters(tests) => {
                            self.postings_for_values_where(label, &ValueSource::All, |value| {
                                tests.iter().any(|t| !t.matches(value))
                            })
                        }
                        MemberTests::Mixed(tests) => {
                            self.postings_for_values_where(label, &ValueSource::All, |value| {
                                tests.iter().any(|t| !t.passes(value))
                            })
                        }
                    });
                    continue;
                }
            };
            // `.*` and its spellings were turned into MatchAll / MatchNone when the pattern was
            // parsed; `l!=""`, `l=~".+"` and theirs into HasLabel, and `l=""`, `l!~".+"` and
            // theirs into LacksLabel.
            match &filter.matcher {
                PredicateMatch::MatchAll => {
                    continue;
                }
                PredicateMatch::MatchNone => {
                    return Ok(Cow::Owned(PostingList::new()));
                }
                // Every series carrying the label.
                PredicateMatch::HasLabel => {
                    let it = self.postings_for_all_label_values(&filter.label);
                    if it.is_empty() {
                        return Ok(Cow::Owned(PostingList::new()));
                    }
                    its.push(it);
                }
                // Every series without the label: subtract the ones carrying it.
                PredicateMatch::LacksLabel => {
                    not_its.push(self.postings_for_all_label_values(&filter.label));
                }
                // See which label must be non-empty.
                // Optimization for a case like {l=~".", l!="1"}.
                _ if !matches_empty => {
                    let it = if filter.is_negative_matcher() {
                        // l!~"a*": the inner matcher matches empty, so the label must be present
                        // with a value the inner matcher rejects.
                        let inverse = filter.clone().inverse();
                        self.inverse_postings_for_filter(&inverse)
                    } else {
                        // l="a", l=~"a|b", etc.
                        self.postings_for_filter(filter)?
                    };
                    if it.is_empty() {
                        return Ok(Cow::Owned(PostingList::new()));
                    }
                    its.push(it);
                }
                _ => {
                    // l=""
                    // If the matchers for a label name selects an empty value, it selects all
                    // the series which also don't have the label name. See:
                    // https://github.com/prometheus/prometheus/issues/3575 and
                    // https://github.com/prometheus/prometheus/pull/3578#issuecomment-351653555
                    let it = self.inverse_postings_for_filter(filter);

                    not_its.push(it)
                }
            }
        }

        // Smallest first, to reduce the amount of work: a short list is tested against the
        // others rather than intersected with them. See `PostingList::and`.
        its.sort_by_cached_key(|it| it.cardinality());
        let base = match its.len() {
            // No intersecting filter: subtract from every series.
            0 => Cow::Borrowed(self.all()),
            // A single intersecting set stays borrowed if nothing is subtracted from it.
            _ => intersection(its),
        };

        let mut not_its = not_its.into_iter().filter(|not| !not.is_empty());
        let Some(first_not) = not_its.next() else {
            return Ok(base);
        };
        if base.is_empty() {
            return Ok(base);
        }
        // `andnot` on a borrowed base allocates only the difference, not a full clone.
        let mut result = match base {
            Cow::Borrowed(base) => base.andnot(&first_not),
            Cow::Owned(mut base) => {
                base.andnot_inplace(&first_not);
                base
            }
        };
        for not in not_its {
            result.andnot_inplace(&not)
        }

        Ok(Cow::Owned(result))
    }

    pub(super) fn postings_for_selector(
        self,
        selector: &SeriesSelector,
    ) -> ValkeyResult<Cow<'a, PostingList>> {
        match &selector {
            SeriesSelector::And(filters) => self.postings_for_label_filters(filters),
            SeriesSelector::Or(filters) => self.process_or_matchers(filters),
        }
    }

    pub(super) fn postings_for_selectors(
        self,
        selectors: &[SeriesSelector],
    ) -> ValkeyResult<Cow<'a, PostingList>> {
        match selectors {
            [] => Ok(Cow::Owned(PostingList::new())),
            [selector] => {
                let result = self.postings_for_selector(selector)?;
                Ok(self.mask_cow(result))
            }
            _ => {
                let first = self.postings_for_selector(&selectors[0])?;

                let mut result = first.into_owned();
                for selector in &selectors[1..] {
                    result.and_inplace(&self.postings_for_selector(selector)?);
                }

                self.mask(&mut result);

                Ok(Cow::Owned(result))
            }
        }
    }

    fn process_or_matchers(self, filters: &[FilterList]) -> ValkeyResult<Cow<'a, PostingList>> {
        match filters {
            // A union of no groups is empty. The parser never builds one, and it must not widen
            // to every series.
            [] => Ok(Cow::Owned(PostingList::new())),
            [filters] => self.postings_for_label_filters(filters),
            _ => filters
                .iter()
                .try_fold(Cow::Owned(PostingList::new()), |acc, matchers| {
                    Ok(union_cow(acc, self.postings_for_label_filters(matchers)?))
                }),
        }
    }
}

impl Postings {
    /// The postings matching every filter in `filters` (an AND-list), stale ids removed.
    /// An empty list matches every series.
    pub fn postings_for_label_filters<'a>(
        &'a self,
        filters: &[LabelFilter],
    ) -> ValkeyResult<Cow<'a, PostingList>> {
        let terms = self.terms();
        let result = terms.postings_for_label_filters(filters)?;
        Ok(terms.mask_cow(result))
    }

    pub fn postings_for_selector<'a>(
        &'a self,
        selector: &SeriesSelector,
    ) -> ValkeyResult<Cow<'a, PostingList>> {
        self.terms().postings_for_selector(selector)
    }

    pub fn postings_for_selectors<'a>(
        &'a self,
        selectors: &[SeriesSelector],
    ) -> ValkeyResult<Cow<'a, PostingList>> {
        self.terms().postings_for_selectors(selectors)
    }
}

#[cfg(test)]
mod tests {
    use super::super::IndexKey;
    use super::*;
    use crate::labels::filters::{MatchOp, PredicateValue};

    fn filter(label: &str, matcher: PredicateMatch) -> LabelFilter {
        LabelFilter {
            label: label.to_string(),
            matcher,
        }
    }

    /// Series 1 to 200 under `job=api`: too long a list to be an array, so a read can borrow it.
    fn long_job_api_list() -> Postings {
        let mut postings = Postings::default();
        for id in 1..=200 {
            postings.add_posting_for_label_value(id, "job", "api");
        }
        postings
    }

    /// What a filter of [`short_list_fleet`] asks of one label.
    #[derive(Clone, Copy, Debug)]
    enum Want {
        Is(&'static str),
        IsNot(&'static str),
        OneOf(&'static [&'static str]),
        Present,
        Absent,
    }

    impl Want {
        fn accepts(self, value: Option<&str>) -> bool {
            match self {
                Want::Is(want) => value == Some(want),
                Want::IsNot(want) => value != Some(want),
                Want::OneOf(wants) => value.is_some_and(|value| wants.contains(&value)),
                Want::Present => value.is_some(),
                Want::Absent => value.is_none(),
            }
        }

        fn filter(self, label: &str) -> LabelFilter {
            let label = label.to_string();
            match self {
                Want::Is(value) => LabelFilter::equals(label, value),
                Want::IsNot(value) => LabelFilter::not_equals(label, value),
                Want::OneOf(values) => filter(
                    &label,
                    PredicateMatch::Equal(PredicateValue::from(
                        values.iter().map(|v| v.to_string()).collect::<Vec<_>>(),
                    )),
                ),
                Want::Present => filter(&label, PredicateMatch::HasLabel),
                Want::Absent => filter(&label, PredicateMatch::LacksLabel),
            }
        }
    }

    type Labels = std::collections::HashMap<&'static str, String>;

    /// 600 series, the first 300 with consecutive ids and the rest a chunk apart, so a `pod`
    /// (20 series) is an array of either kind. `team` (4) and `zone` (60, on every fifth series)
    /// are arrays too; `env` (300) and `job` (200) are bitmaps. Some series are stale and some
    /// hidden, their ids still in the lists. Returns the visible series beside the index.
    fn short_list_fleet() -> (Postings, Vec<(u64, Labels)>) {
        let mut postings = Postings::default();
        let mut series = Vec::new();
        for i in 0..600u64 {
            let id = if i < 300 {
                1 + i
            } else {
                (1 << 20) + (i - 300) * 70_000
            };
            let mut labels = Labels::from([
                ("pod", format!("p{}", i / 20)),
                ("team", format!("t{}", i % 150)),
                ("env", ["prod", "dev"][(i % 2) as usize].to_string()),
                ("job", format!("j{}", i % 3)),
            ]);
            if i % 5 == 0 {
                labels.insert("zone", format!("z{}", i % 2));
            }
            for (name, value) in &labels {
                postings.add_posting_for_label_value(id, name, value);
            }
            postings.all_postings.add(id);
            series.push((id, labels));
        }
        let id_of = |i: usize| series[i].0;
        // In `p0`, `p1` (consecutive ids) and `p15` (a chunk apart); `p2` and `p16` likewise.
        let stale = [id_of(5), id_of(25), id_of(310)];
        let hidden = [id_of(45), id_of(330)];
        postings.mark_ids_as_stale(&stale);
        for id in hidden {
            postings.hidden_ids.hide(id, 0, &mut postings.all_postings);
        }
        series.retain(|(id, _)| !stale.contains(id) && !hidden.contains(id));
        (postings, series)
    }

    #[test]
    fn intersections_with_short_lists_match_a_scan_of_the_series() {
        use Want::*;
        let (postings, series) = short_list_fleet();
        let key = |name: &str, value: &str| IndexKey::for_label_value(name, value);
        for (name, value, array) in [
            ("pod", "p0", true),
            ("pod", "p15", true),
            ("team", "t5", true),
            ("zone", "z0", true),
            ("env", "prod", false),
            ("job", "j0", false),
        ] {
            let list = postings.label_index.get(&key(name, value)).unwrap();
            assert_eq!(list.is_array(), array, "{name}={value}");
        }

        // `t5` has a series in each of `p0`, `p7`, `p15` and `p22`.
        let others: &[&[(&str, Want)]] = &[
            &[],
            &[("env", Is("prod"))],
            &[("env", Is("prod")), ("job", Is("j0"))],
            &[("env", IsNot("dev"))],
            &[("env", Is("prod")), ("job", IsNot("j1"))],
            &[("job", IsNot("j1")), ("env", IsNot("dev"))],
            &[("team", Is("t5"))],
            &[("team", Is("t6")), ("env", Is("dev"))],
            &[("team", OneOf(&["t5", "t6", "t7"]))],
            &[("team", OneOf(&["t5", "t6"])), ("env", Is("prod"))],
            &[("zone", Present)],
            &[("zone", Absent)],
            &[("zone", Is("z0")), ("job", Is("j0"))],
            &[("zone", Is("z1")), ("env", IsNot("dev"))],
            &[("env", Is("nope"))],
        ];
        let pods = [
            "p0", "p1", "p2", "p7", "p14", "p15", "p16", "p22", "p29", "nope",
        ];
        let mut cases: Vec<Vec<(&str, Want)>> = Vec::new();
        for pod in pods {
            for other in others {
                // Either order: the planner sorts its steps, and must not depend on theirs.
                cases.push([&[("pod", Is(pod))], *other].concat());
                cases.push([*other, &[("pod", Is(pod))]].concat());
            }
        }
        cases.push(vec![("team", Is("t5")), ("env", Is("prod"))]);
        cases.push(vec![("team", Is("t5")), ("pod", OneOf(&["p0", "p15"]))]);
        cases.push(vec![("zone", Is("z0")), ("env", Is("dev"))]);
        cases.push(vec![("zone", Is("z0")), ("team", Is("t5"))]);

        let terms = postings.terms();
        for case in cases {
            let filters: Vec<LabelFilter> = case.iter().map(|(l, want)| want.filter(l)).collect();
            let mut expected: Vec<u64> = series
                .iter()
                .filter(|(_, labels)| {
                    case.iter()
                        .all(|(l, want)| want.accepts(labels.get(l).map(String::as_str)))
                })
                .map(|(id, _)| *id)
                .collect();
            expected.sort_unstable();
            let found = terms.postings_for_label_filters(&filters).unwrap();
            assert_eq!(found.iter().collect::<Vec<_>>(), expected, "{case:?}");
        }
    }

    /// Three series a chunk apart under `host=a`, and with every other series under `job=api`.
    fn short_host_list() -> Postings {
        let mut postings = long_job_api_list();
        for id in [1 << 20, 2 << 20, 3 << 20] {
            postings.add_posting_for_label_value(id, "host", "a");
            postings.add_posting_for_label_value(id, "job", "api");
            postings.all_postings.add(id);
        }
        postings
    }

    #[test]
    fn an_equality_on_a_short_list_is_answered_with_the_stored_list() {
        let postings = short_host_list();
        let key = IndexKey::for_label_value("host", "a");
        let stored = postings.label_index.get::<IndexKey>(&key).unwrap();
        assert!(stored.is_array());

        let filters = [LabelFilter::equals("host".to_string(), "a")];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert!(matches!(result, Cow::Borrowed(list) if std::ptr::eq(list, stored)));
    }

    #[test]
    fn a_short_list_stays_one_through_an_intersection_and_a_subtraction() {
        let mut postings = short_host_list();
        postings.add_posting_for_label_value(2 << 20, "env", "dev");

        let filters = [
            LabelFilter::equals("job".to_string(), "api"),
            LabelFilter::equals("host".to_string(), "a"),
            LabelFilter::not_equals("env".to_string(), "dev"),
        ];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert!(result.is_array(), "no bitmap is built of three ids");
        assert_eq!(result.iter().collect::<Vec<_>>(), [1 << 20, 3 << 20]);

        // Nor of what a stale id leaves of them.
        postings.mark_id_as_stale(1 << 20);
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert!(result.is_array());
        assert_eq!(result.iter().collect::<Vec<_>>(), [3 << 20]);
    }

    #[test]
    fn subtracting_an_absent_value_keeps_the_base_borrowed() {
        let mut postings = long_job_api_list();
        postings.add_posting_for_label_value(2, "env", "prod");

        let filters = [
            filter("job", PredicateMatch::Equal(PredicateValue::from("api"))),
            filter("env", PredicateMatch::NotEqual(PredicateValue::from("dev"))),
        ];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert!(matches!(result, Cow::Borrowed(_)));
        assert!(result.iter().eq(1..=200));

        let filters = [
            filter("job", PredicateMatch::Equal(PredicateValue::from("api"))),
            filter(
                "env",
                PredicateMatch::NotEqual(PredicateValue::from("prod")),
            ),
        ];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert!(result.iter().eq((1..=200).filter(|&id| id != 2)));
    }

    #[test]
    fn or_selector_with_one_non_empty_branch_stays_borrowed() {
        let mut postings = long_job_api_list();
        postings.add_posting_for_label_value(201, "job", "web");

        let branch = |value: &str| {
            FilterList::from(vec![filter(
                "job",
                PredicateMatch::Equal(PredicateValue::from(value)),
            )])
        };
        let selector = SeriesSelector::Or(vec![branch("api"), branch("missing")]);
        let result = postings.postings_for_selector(&selector).unwrap();
        assert!(matches!(result, Cow::Borrowed(_)));
        assert!(result.iter().eq(1..=200));

        let selector = SeriesSelector::Or(vec![branch("api"), branch("web")]);
        let result = postings.postings_for_selector(&selector).unwrap();
        assert!(result.iter().eq(1..=201));
    }

    #[test]
    fn test_equal_list_includes_empty_alternative() {
        // Ensure that an equality list containing an explicit empty alternative
        // includes series that do not have the label (postings_without_label).
        let mut postings = Postings::default();

        // Series 1 has label "i" with value "x"
        postings.add_posting_for_label_value(1, "i", "x");

        // Series 2 exists in all_postings but does not have label "i"
        postings.all_postings.add(2);

        // Create a LabelFilter for i in ("x", "")
        let lf = LabelFilter {
            label: "i".to_string(),
            matcher: PredicateMatch::Equal(PredicateValue::from(vec![
                "x".to_string(),
                "".to_string(),
            ])),
        };

        let res = postings.terms().postings_for_label_filters(&[lf]).unwrap();
        let res = res.into_owned();

        // Both series 1 (has value x) and 2 (no label) should be present.
        assert!(res.contains(1));
        assert!(res.contains(2));
    }

    #[test]
    fn test_postings_equal_list_matcher() {
        // Test case for decomposed regex node[12] -> Equal(List(["node1", "node2"]))
        let mut postings = Postings::default();

        // Add test series with various node labels
        postings.add_posting_for_label_value(1, "node", "node1");
        postings.add_posting_for_label_value(2, "node", "node2");
        postings.add_posting_for_label_value(3, "node", "node3");
        postings.add_posting_for_label_value(4, "node", "node1");

        // Create a label filter for node = ("node1", "node2")
        // This is what parse_regex_matcher("node[12]", true) should now produce
        let lf = LabelFilter {
            label: "node".to_string(),
            matcher: PredicateMatch::Equal(PredicateValue::from(vec![
                "node1".to_string(),
                "node2".to_string(),
            ])),
        };

        // Query using this filter
        let result = postings.terms().postings_for_label_filters(&[lf]).unwrap();
        let result = result.into_owned();

        // Should match series 1, 2, and 4 (all with node1 or node2)
        assert_eq!(result.cardinality(), 3);
        assert!(result.contains(1));
        assert!(result.contains(2));
        assert!(result.contains(4));
        assert!(!result.contains(3)); // node3 should not be matched
    }

    fn not_equal_empty_fixture() -> Postings {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "i", "x");
        postings.add_posting_for_label_value(1, "n", "1");
        postings.add_posting_for_label_value(2, "i", "y");
        postings.add_posting_for_label_value(3, "n", "1");
        postings
    }

    #[test]
    fn test_not_equal_empty_selects_series_with_label() {
        let postings = not_equal_empty_fixture();

        // Built directly: the parser turns `i!=` into `HasLabel`.
        for value in [PredicateValue::Empty, PredicateValue::String(String::new())] {
            let filter = LabelFilter {
                label: "i".to_string(),
                matcher: PredicateMatch::NotEqual(value.clone()),
            };
            let result = postings
                .terms()
                .postings_for_label_filters(&[filter])
                .unwrap();
            assert_eq!(result.iter().collect::<Vec<_>>(), vec![1, 2], "{value:?}");
        }
    }

    #[test]
    fn test_not_equal_empty_intersects_with_other_matchers() {
        let postings = not_equal_empty_fixture();
        let filters = [
            LabelFilter::equals("n".to_string(), "1"),
            LabelFilter {
                label: "i".to_string(),
                matcher: PredicateMatch::NotEqual(PredicateValue::Empty),
            },
        ];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert_eq!(result.iter().collect::<Vec<_>>(), vec![1]);
    }

    #[test]
    fn test_not_equal_empty_on_absent_label_is_empty() {
        let postings = not_equal_empty_fixture();
        let filters = [
            LabelFilter::equals("n".to_string(), "1"),
            LabelFilter::not_equals("missing".to_string(), ""),
        ];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_negative_regex_matching_empty_requires_label() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "i", "x");
        postings.add_posting_for_label_value(2, "i", "xx");
        postings.add_posting_for_label_value(3, "i", "y");
        postings.add_posting_for_label_value(4, "n", "1");

        // `x*` matches "", so `i!~"x*"` excludes series without `i`.
        let filter = LabelFilter::create(MatchOp::RegexNotEqual, "i", "x*").unwrap();
        let result = postings
            .terms()
            .postings_for_label_filters(&[filter])
            .unwrap();
        assert_eq!(result.iter().collect::<Vec<_>>(), vec![3]);
    }

    #[test]
    fn test_match_none_filter_returns_empty_postings() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::MatchNone,
        };

        let result = postings
            .terms()
            .postings_for_label_filters(&[filter])
            .unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_not_starts_with_filter_with_value_list_requires_all_absent() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "proxy-1");
        postings.all_postings.add(4);

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::NotStartsWith(PredicateValue::from(vec![
                "server".to_string(),
                "client".to_string(),
            ])),
        };

        let result = postings
            .terms()
            .postings_for_label_filters(&[filter])
            .unwrap();
        let result = result.into_owned();
        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(3));
        assert!(result.contains(4));
        assert!(!result.contains(1));
        assert!(!result.contains(2));
    }

    #[test]
    fn test_not_contains_filter_returns_non_matching_and_missing_labels() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "web-server-2");
        postings.add_posting_for_label_value(4, "other", "value");
        postings.all_postings.add(4);

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::NotContains(PredicateValue::String("server".to_string())),
        };

        let result = postings
            .terms()
            .postings_for_label_filters(&[filter])
            .unwrap();
        let result = result.into_owned();

        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(2));
        assert!(result.contains(4));
        assert!(!result.contains(1));
        assert!(!result.contains(3));
    }

    #[test]
    fn test_not_contains_filter_with_value_list_requires_all_absent() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "proxy-1");
        postings.all_postings.add(4);

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::NotContains(PredicateValue::from(vec![
                "server".to_string(),
                "client".to_string(),
            ])),
        };

        let result = postings
            .terms()
            .postings_for_label_filters(&[filter])
            .unwrap();
        let result = result.into_owned();
        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(3));
        assert!(result.contains(4));
        assert!(!result.contains(1));
        assert!(!result.contains(2));
    }

    #[test]
    fn test_postings_regex_with_empty_alternative() {
        // `foo|` decomposes to the literal list ["foo", ""]: it matches `l=foo`
        // and the series without `l`; its negation matches any other value.
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "l", "foo");
        postings.add_posting_for_label_value(1, "n", "1");
        postings.add_posting_for_label_value(2, "l", "bar");
        postings.add_posting_for_label_value(2, "n", "1");
        postings.add_posting_for_label_value(3, "n", "1");
        let n = LabelFilter::create(MatchOp::Equal, "n", "1").unwrap();

        for (op, expected) in [
            (MatchOp::RegexEqual, vec![1, 3]),
            (MatchOp::RegexNotEqual, vec![2]),
        ] {
            let filter = LabelFilter::create(op, "l", "foo|").unwrap();
            for filters in [vec![filter.clone()], vec![n.clone(), filter.clone()]] {
                let got: Vec<u64> = postings
                    .terms()
                    .postings_for_label_filters(&filters)
                    .unwrap()
                    .iter()
                    .collect();
                assert_eq!(got, expected, "{op:?} with {} filter(s)", filters.len());
            }
        }
    }

    /// `l!=""` has several spellings (`PredicateValue::Empty` from the RTS `l!=` form,
    /// `String("")`, a list holding only `""`). All of them must select the series that carry
    /// the label, through the same planner arm.
    #[test]
    fn not_equal_absent_selects_series_with_the_label_in_every_spelling() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "env", "prod");
        postings.add_posting_for_label_value(2, "env", "dev");
        postings.add_posting_for_label_value(3, "job", "api");
        for operand in [
            PredicateValue::Empty,
            PredicateValue::from(""),
            PredicateValue::from(vec![String::new()]),
            PredicateValue::from(vec![String::new(), String::new()]),
        ] {
            let filters = [
                filter("env", PredicateMatch::NotEqual(operand.clone())),
                filter("env", PredicateMatch::NotEqual(PredicateValue::from("dev"))),
            ];
            let result = postings.postings_for_label_filters(&filters).unwrap();
            assert_eq!(result.iter().collect::<Vec<_>>(), vec![1], "{operand:?}");
        }
    }

    /// A union of no groups is empty.
    #[test]
    fn an_or_of_no_groups_matches_nothing() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "api");
        postings.add_posting_for_label_value(2, "job", "web");
        let result = postings
            .postings_for_selector(&SeriesSelector::Or(vec![]))
            .unwrap();
        assert!(result.is_empty());
        // An AND of no filters, by contrast, matches every series.
        let all = postings
            .postings_for_selector(&SeriesSelector::And(FilterList::default()))
            .unwrap();
        assert_eq!(all.iter().collect::<Vec<_>>(), vec![1, 2]);
    }

    /// Every spelling of `.+` takes the label-values path, not only the text `.+`.
    #[test]
    fn any_non_empty_regex_selects_by_label_presence_in_any_spelling() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "env", "prod");
        postings.add_posting_for_label_value(2, "env", "dev");
        postings.add_posting_for_label_value(3, "job", "api");
        let ids = |op, pattern: &str| {
            let filters = [
                LabelFilter::create(op, "env", pattern).unwrap(),
                LabelFilter::create(MatchOp::RegexEqual, "job", ".*").unwrap(),
            ];
            let result = postings.postings_for_label_filters(&filters).unwrap();
            result.iter().collect::<Vec<_>>()
        };
        for pattern in [".+", "^.+$", "(.+)", ".+.*"] {
            assert_eq!(ids(MatchOp::RegexEqual, pattern), vec![1, 2], "{pattern}");
            assert_eq!(ids(MatchOp::RegexNotEqual, pattern), vec![3], "{pattern}");
        }
    }

    /// `HasLabel` and `LacksLabel` partition the series by the label, alone and beside other
    /// matchers, in either order, and agree with the same filter written as `!=""` / `=""`
    /// built without normalizing.
    #[test]
    fn presence_checks_partition_series_by_label() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "env", "prod");
        postings.add_posting_for_label_value(1, "job", "api");
        postings.add_posting_for_label_value(2, "env", "dev");
        postings.add_posting_for_label_value(3, "job", "api");
        postings.add_posting_for_label_value(4, "job", "web");
        let ids = |filters: &[LabelFilter]| {
            let result = postings.postings_for_label_filters(filters).unwrap();
            result.iter().collect::<Vec<_>>()
        };
        let has = filter("env", PredicateMatch::HasLabel);
        let lacks = filter("env", PredicateMatch::LacksLabel);
        let has_raw = filter("env", PredicateMatch::NotEqual(PredicateValue::from("")));
        let lacks_raw = filter("env", PredicateMatch::Equal(PredicateValue::from("")));
        let job_api = filter("job", PredicateMatch::Equal(PredicateValue::from("api")));
        let missing = |matcher| filter("absent", matcher);
        let none: Vec<u64> = vec![];

        assert_eq!(ids(std::slice::from_ref(&has)), vec![1, 2]);
        assert_eq!(ids(std::slice::from_ref(&lacks)), vec![3, 4]);
        assert_eq!(ids(&[has.clone(), job_api.clone()]), vec![1]);
        assert_eq!(ids(&[job_api.clone(), has.clone()]), vec![1]);
        assert_eq!(ids(&[lacks.clone(), job_api.clone()]), vec![3]);
        assert_eq!(ids(&[has.clone(), lacks.clone()]), none);
        assert_eq!(ids(&[missing(PredicateMatch::HasLabel)]), none);
        assert_eq!(
            ids(&[missing(PredicateMatch::LacksLabel)]),
            vec![1, 2, 3, 4]
        );
        for (normalized, raw) in [(&has, &has_raw), (&lacks, &lacks_raw)] {
            assert_eq!(
                ids(std::slice::from_ref(normalized)),
                ids(std::slice::from_ref(raw))
            );
            assert_eq!(
                ids(&[normalized.clone(), job_api.clone()]),
                ids(&[raw.clone(), job_api.clone()])
            );
        }
    }

    /// The parser rejects an empty label name, so the planner needs no guard for one: built
    /// directly, it reads as a label no series has.
    #[test]
    fn an_empty_label_name_reads_as_a_label_no_series_has() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "a");
        postings.add_posting_for_label_value(2, "job", "b");
        let job_a = filter("job", PredicateMatch::Equal(PredicateValue::from("a")));
        let cases = [
            // Accepts "": removes nothing.
            (PredicateMatch::Equal(PredicateValue::from("")), vec![1]),
            (PredicateMatch::NotEqual(PredicateValue::from("x")), vec![1]),
            (PredicateMatch::MatchAll, vec![1]),
            (PredicateMatch::LacksLabel, vec![1]),
            // Rejects "": matches nothing.
            (PredicateMatch::HasLabel, vec![]),
            (PredicateMatch::Equal(PredicateValue::from("x")), vec![]),
            (PredicateMatch::NotEqual(PredicateValue::from("")), vec![]),
        ];
        for (matcher, want) in cases {
            let filters = [job_a.clone(), filter("", matcher.clone())];
            let got = postings.postings_for_label_filters(&filters).unwrap();
            assert_eq!(got.iter().collect::<Vec<_>>(), want, "{matcher:?}");
        }
    }

    /// Filters sharing a label are planned into one read (`label_groups`); every combination of
    /// two or three from a pool, with and without a filter on another label, must select exactly
    /// the series a per-series evaluation selects.
    #[test]
    fn filters_on_one_label_select_what_evaluating_each_series_selects() {
        // (pod, job) per series id; "" means the series lacks the label.
        let fleet: &[(&str, &str)] = &[
            ("api-1", "a"),
            ("api-2", "a"),
            ("api-1-canary", "b"),
            ("web-2", "a"),
            ("web-2-canary", ""),
            ("db", "b"),
            ("", "a"),
            ("", ""),
            ("api-10", "b"),
            ("apix", "a"),
        ];
        let mut postings = Postings::default();
        for (i, &(pod, job)) in fleet.iter().enumerate() {
            let id = i as u64 + 1;
            postings.all_postings.add(id);
            if !pod.is_empty() {
                postings.add_posting_for_label_value(id, "pod", pod);
            }
            if !job.is_empty() {
                postings.add_posting_for_label_value(id, "job", job);
            }
        }

        let create = |op, value: &str| LabelFilter::create(op, "pod", value).unwrap();
        let list = |op, values: &[&str]| {
            let values: Vec<String> = values.iter().map(|v| v.to_string()).collect();
            LabelFilter::create_with_value(op, "pod", PredicateValue::from(values)).unwrap()
        };
        let pool = [
            create(MatchOp::Equal, "api-1"),
            create(MatchOp::NotEqual, "api-1"),
            create(MatchOp::Equal, ""),
            create(MatchOp::NotEqual, ""),
            create(MatchOp::RegexEqual, "api-.*"),
            create(MatchOp::RegexEqual, "api-1.*"),
            create(MatchOp::RegexEqual, ".*-canary"),
            create(MatchOp::RegexNotEqual, ".*-canary"),
            create(MatchOp::RegexNotEqual, "api-.*"),
            create(MatchOp::RegexEqual, "api-1|web-2"),
            create(MatchOp::RegexEqual, "api-1|"),
            create(MatchOp::RegexNotEqual, "db|"),
            create(MatchOp::RegexEqual, ".*2.*"),
            create(MatchOp::RegexEqual, ".*"),
            create(MatchOp::RegexNotEqual, ".*"),
            create(MatchOp::StartsWith, "api"),
            list(MatchOp::StartsWith, &["web", "api-1", "api"]),
            list(MatchOp::StartsWith, &["db", "api-1", "web-2-", "api-1"]),
            list(MatchOp::Equal, &["api-1", "db", "absent"]),
            create(MatchOp::NotStartsWith, "web"),
            create(MatchOp::Contains, "-1"),
            create(MatchOp::NotContains, "canary"),
        ];
        let other = LabelFilter::create(MatchOp::Equal, "job", "a").unwrap();

        let check = |filters: &[LabelFilter]| {
            let want: Vec<u64> = fleet
                .iter()
                .enumerate()
                .filter(|(_, (pod, job))| {
                    filters.iter().all(|f| {
                        let value = if f.label == "pod" { pod } else { job };
                        f.matches(value)
                    })
                })
                .map(|(i, _)| i as u64 + 1)
                .collect();
            let got = postings.postings_for_label_filters(filters).unwrap();
            assert_eq!(got.iter().collect::<Vec<_>>(), want, "{filters:?}");
        };

        let n = pool.len();
        for i in 0..n {
            for j in i + 1..n {
                check(&[pool[i].clone(), pool[j].clone()]);
                check(&[pool[i].clone(), other.clone(), pool[j].clone()]);
                for k in j + 1..n {
                    check(&[pool[i].clone(), pool[j].clone(), pool[k].clone()]);
                }
            }
        }
    }

    #[test]
    fn long_lists_in_a_group_select_what_each_series_passes() {
        // 10,000 names in an equality and in a prefix list, each grouped with an exclusion: the
        // source member is not retested per value and covered prefixes are dropped in one pass.
        let mut postings = Postings::default();
        for id in 0..200u64 {
            postings.all_postings.add(id);
            postings.add_posting_for_label_value(id, "host", &format!("h{:05}", id * 7));
        }
        let names: Vec<String> = (0..10_000).map(|i| format!("h{i:05}")).collect();
        let excluded = "h00070";

        let equal = LabelFilter::create_with_value(
            MatchOp::Equal,
            "host",
            PredicateValue::from(names.clone()),
        )
        .unwrap();
        let mut prefixes: Vec<String> = names.iter().rev().map(|n| n[..5].to_string()).collect();
        prefixes.push("h0".to_string());
        let starts_with = LabelFilter::create_with_value(
            MatchOp::StartsWith,
            "host",
            PredicateValue::from(prefixes),
        )
        .unwrap();
        let not_excluded = LabelFilter::create(MatchOp::NotEqual, "host", excluded).unwrap();
        // Long lists that do not supply the values: tested through a set or sorted prefixes.
        let odd: Vec<String> = names.iter().skip(1).step_by(2).cloned().collect();
        let not_odd =
            LabelFilter::create_with_value(MatchOp::NotEqual, "host", PredicateValue::from(odd))
                .unwrap();
        let high: Vec<String> = (5..10).map(|d| format!("h0{d}")).collect();
        let high: Vec<String> = high.iter().cycle().take(40).cloned().collect();
        let not_high = LabelFilter::create_with_value(
            MatchOp::NotStartsWith,
            "host",
            PredicateValue::from(high),
        )
        .unwrap();

        let want: Vec<u64> = (0..200u64)
            .filter(|id| id * 7 < 10_000 && id * 7 != 70)
            .collect();
        let want_even_low: Vec<u64> = want
            .iter()
            .copied()
            .filter(|id| (id * 7) % 2 == 0 && id * 7 < 5_000)
            .collect();
        for source in [equal, starts_with] {
            let got = postings
                .postings_for_label_filters(&[source.clone(), not_excluded.clone()])
                .unwrap();
            assert_eq!(got.iter().collect::<Vec<_>>(), want);
            let got = postings
                .postings_for_label_filters(&[
                    not_odd.clone(),
                    source,
                    not_high.clone(),
                    not_excluded.clone(),
                ])
                .unwrap();
            assert_eq!(got.iter().collect::<Vec<_>>(), want_even_low);
        }
    }
}
