//! Translating a single `LabelFilter` into a posting list.
//!
//! Each `PredicateMatch` variant gets a handler that picks the cheapest term-dictionary access for
//! it — an exact key hit, a prefix scan, or a full scan of one label's values with a predicate.
//! [`Terms::inverse_postings_for_filter`] serves the planner's negation path, where Prometheus
//! semantics require "matches the inverse" rather than "does not match".

use super::PostingList;
use super::terms::{Terms, ValueSource, union_cow};
use crate::error_consts::INTERNAL_ERROR;
use crate::labels::filters::{LabelFilter, PredicateMatch, PredicateValue, RegexMatcher};
use std::borrow::Cow;
use valkey_module::{ValkeyError, ValkeyResult};

impl<'a> Terms<'a> {
    pub(super) fn postings_for_filter(
        self,
        filter: &LabelFilter,
    ) -> ValkeyResult<Cow<'a, PostingList>> {
        let result = match filter.matcher {
            PredicateMatch::Equal(ref value) => handle_equal_match(self, &filter.label, value),
            PredicateMatch::NotEqual(ref value) => {
                handle_not_equal_match(self, &filter.label, value)
            }
            PredicateMatch::MatchAll => Cow::Borrowed(self.all()),
            PredicateMatch::MatchNone => Cow::Owned(PostingList::new()),
            PredicateMatch::HasLabel => self.postings_for_all_label_values(&filter.label),
            PredicateMatch::LacksLabel => self.postings_without_label(&filter.label),
            PredicateMatch::RegexEqual(_) => handle_regex_equal_match(self, filter)?,
            PredicateMatch::RegexNotEqual(_) => handle_regex_not_equal_match(self, filter)?,
            PredicateMatch::StartsWith(ref prefix) => {
                handle_starts_with(self, &filter.label, prefix)
            }
            PredicateMatch::NotStartsWith(ref prefix) => {
                handle_not_starts_with(self, &filter.label, prefix)
            }
            PredicateMatch::Contains(ref needle) => handle_contains(self, &filter.label, needle),
            PredicateMatch::NotContains(_) => handle_not_contains(self, filter)?,
        };
        Ok(result)
    }

    pub(super) fn inverse_postings_for_filter(self, filter: &LabelFilter) -> Cow<'a, PostingList> {
        match &filter.matcher {
            PredicateMatch::NotEqual(pv) => handle_equal_match(self, &filter.label, pv),
            // If the matcher being inverted is ="", we just want all the values.
            PredicateMatch::Equal(PredicateValue::String(s)) if s.is_empty() => {
                self.postings_for_all_label_values(&filter.label)
            }
            PredicateMatch::MatchAll => Cow::Owned(PostingList::new()),
            PredicateMatch::MatchNone => Cow::Borrowed(self.all()),
            PredicateMatch::HasLabel => self.postings_without_label(&filter.label),
            PredicateMatch::LacksLabel => self.postings_for_all_label_values(&filter.label),
            // A series has at most one value per label, so "has the label, minus has a matching
            // value" is the series whose value doesn't match: one scan, no difference.
            PredicateMatch::StartsWith(prefix) => {
                let mut state = prefix;
                self.postings_for_label_matching(&filter.label, &mut state, |value, prefix| {
                    !prefix.matches_starts_with_any(value)
                })
            }
            PredicateMatch::NotStartsWith(prefix) => {
                postings_by_prefix_value(self, &filter.label, prefix)
            }
            PredicateMatch::Contains(needle) => {
                let mut state = needle;
                self.postings_for_label_matching(&filter.label, &mut state, |value, needle| {
                    !needle.matches_contains_any(value)
                })
            }
            PredicateMatch::NotContains(needle) => handle_contains(self, &filter.label, needle),
            PredicateMatch::RegexNotEqual(re) => handle_regex_match(self, &filter.label, re),
            _ => {
                let mut state = filter;
                self.postings_for_label_matching(&filter.label, &mut state, |s, state| {
                    !state.matches(s)
                })
            }
        }
    }
}

/// Whether [`Terms::inverse_postings_for_filter`] answers `filter` by testing values of its label
/// one by one, rather than by key lookups, a prefix range or an unfiltered union. Such filters
/// share one read; [`super::label_groups::subtracting_source`] says of which values. Keep in step
/// with it.
pub(super) fn inverse_walks_all_values(filter: &LabelFilter) -> bool {
    match &filter.matcher {
        PredicateMatch::NotEqual(_)
        | PredicateMatch::MatchAll
        | PredicateMatch::MatchNone
        | PredicateMatch::HasLabel
        | PredicateMatch::LacksLabel
        | PredicateMatch::NotStartsWith(_) => false,
        PredicateMatch::Equal(PredicateValue::String(s)) => !s.is_empty(),
        PredicateMatch::Equal(_)
        | PredicateMatch::RegexEqual(_)
        | PredicateMatch::RegexNotEqual(_)
        | PredicateMatch::StartsWith(_)
        | PredicateMatch::Contains(_)
        | PredicateMatch::NotContains(_) => true,
    }
}

fn handle_equal_match<'a>(
    ix: Terms<'a>,
    label: &str,
    value: &PredicateValue,
) -> Cow<'a, PostingList> {
    match value {
        PredicateValue::String(s) => {
            if s.is_empty() {
                return ix.postings_without_label(label);
            }
            ix.postings_for_label_value(label, s)
        }
        PredicateValue::List(val) => match val.len() {
            0 => ix.postings_without_label(label),
            1 => {
                if val[0].is_empty() {
                    ix.postings_without_label(label)
                } else {
                    ix.postings_for_label_value(label, &val[0])
                }
            }
            _ => {
                // An explicit empty alternative also selects the series without the label.
                if !val.iter().any(String::is_empty) {
                    return ix.postings_for_label_values(label, val);
                }
                let non_empty_values: Vec<String> =
                    val.iter().filter(|s| !s.is_empty()).cloned().collect();

                if non_empty_values.is_empty() {
                    // only empty alternative -> postings without label
                    return ix.postings_without_label(label);
                }
                union_cow(
                    ix.postings_for_label_values(label, &non_empty_values),
                    ix.postings_without_label(label),
                )
            }
        },
        PredicateValue::Empty => ix.postings_without_label(label),
    }
}

/// Every series except those in `remove`; borrows the full set when there is nothing to remove.
fn all_except<'a>(ix: Terms<'a>, remove: &PostingList) -> Cow<'a, PostingList> {
    let all = ix.all();
    if remove.is_empty() {
        Cow::Borrowed(all)
    } else {
        Cow::Owned(all.andnot(remove))
    }
}

fn handle_not_equal_match<'a>(
    ix: Terms<'a>,
    label: &str,
    value: &PredicateValue,
) -> Cow<'a, PostingList> {
    // the time series has a label named label
    match value {
        PredicateValue::String(s) => {
            if s.is_empty() {
                return ix.postings_for_all_label_values(label);
            }
            all_except(ix, &ix.postings_for_label_value(label, s))
        }
        PredicateValue::List(values) if values.is_empty() => {
            ix.postings_for_all_label_values(label)
        }
        PredicateValue::List(values) => {
            all_except(ix, &ix.postings_for_label_values(label, values))
        }
        PredicateValue::Empty => ix.postings_for_all_label_values(label),
    }
}

fn handle_regex_equal_match<'a>(
    postings: Terms<'a>,
    filter: &LabelFilter,
) -> ValkeyResult<Cow<'a, PostingList>> {
    if filter.matches_empty() {
        return Ok(postings.postings_without_label(&filter.label));
    }
    // The caller dispatches on this same enum (`postings_for_filter`), so this arm is only
    // reached for `RegexEqual` filters; a mismatch means that invariant broke.
    let PredicateMatch::RegexEqual(re) = &filter.matcher else {
        debug_assert!(false, "unexpected matcher type in handle_regex_equal_match");
        return Err(ValkeyError::Str(INTERNAL_ERROR));
    };
    Ok(handle_regex_match(postings, &filter.label, re))
}

/// The series whose value the pattern matches, reading only the ranges its prefixes cover.
fn handle_regex_match<'a>(
    postings: Terms<'a>,
    label: &str,
    re: &RegexMatcher,
) -> Cow<'a, PostingList> {
    let source = match re.prefixes() {
        [] => ValueSource::All,
        prefixes => ValueSource::Prefixes(prefixes.iter().map(String::as_str).collect()),
    };
    postings.postings_for_values_where(label, &source, |v| re.is_match(v))
}

fn handle_regex_not_equal_match<'a>(
    postings: Terms<'a>,
    filter: &LabelFilter,
) -> ValkeyResult<Cow<'a, PostingList>> {
    if filter.matches_empty() {
        return Ok(postings.postings_for_all_label_values(&filter.label));
    }
    // The caller dispatches on this same enum (`postings_for_filter`), so this arm is only
    // reached for `RegexNotEqual` filters; a mismatch means that invariant broke.
    let PredicateMatch::RegexNotEqual(re) = &filter.matcher else {
        debug_assert!(
            false,
            "unexpected matcher type in handle_regex_not_equal_match"
        );
        return Err(ValkeyError::Str(INTERNAL_ERROR));
    };
    let mut state = ();
    Ok(postings
        .postings_for_label_matching(&filter.label, &mut state, |value, _| !re.is_match(value)))
}

fn handle_starts_with<'a>(
    postings: Terms<'a>,
    label: &str,
    prefix: &PredicateValue,
) -> Cow<'a, PostingList> {
    postings_by_prefix_value(postings, label, prefix)
}

fn handle_not_starts_with<'a>(
    postings: Terms<'a>,
    label: &str,
    prefix: &PredicateValue,
) -> Cow<'a, PostingList> {
    all_except(postings, &postings_by_prefix_value(postings, label, prefix))
}

fn postings_by_prefix_value<'a>(
    postings: Terms<'a>,
    label: &str,
    value: &PredicateValue,
) -> Cow<'a, PostingList> {
    match value {
        PredicateValue::Empty => Cow::Owned(PostingList::new()),
        PredicateValue::String(prefix) => postings.postings_by_prefix(label, prefix),
        PredicateValue::List(prefixes) => prefixes
            .iter()
            .fold(Cow::Owned(PostingList::new()), |acc, prefix| {
                union_cow(acc, postings.postings_by_prefix(label, prefix))
            }),
    }
}

fn handle_contains<'a>(
    postings: Terms<'a>,
    label: &str,
    value: &PredicateValue,
) -> Cow<'a, PostingList> {
    let mut state = value;
    postings.postings_for_label_matching(label, &mut state, |candidate, value| {
        value.matches_contains_any(candidate)
    })
}

fn handle_not_contains<'a>(
    postings: Terms<'a>,
    filter: &LabelFilter,
) -> ValkeyResult<Cow<'a, PostingList>> {
    // The caller dispatches on this same enum (`postings_for_filter`), so this arm is only
    // reached for `NotContains` filters; a mismatch means that invariant broke.
    let PredicateMatch::NotContains(value) = &filter.matcher else {
        debug_assert!(false, "unexpected matcher type in handle_not_contains");
        return Err(ValkeyError::Str(INTERNAL_ERROR));
    };
    let mut state = value;
    let contains_matches =
        postings.postings_for_label_matching(&filter.label, &mut state, |candidate, value| {
            value.matches_contains_any(candidate)
        });
    Ok(all_except(postings, &contains_matches))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::labels::filters::{MatchOp, SeriesSelector};
    use crate::series::index::postings::Postings;

    #[test]
    fn test_not_starts_with_filter_returns_non_matching_label_values() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "server-2");
        postings.add_posting_for_label_value(4, "other", "value");

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::NotStartsWith(PredicateValue::String("server".to_string())),
        };

        let result = postings.terms().postings_for_filter(&filter).unwrap();
        // Prometheus-compatible negative matchers include series that do not have the label.
        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(2));
        assert!(result.contains(4));
        assert!(!result.contains(1));
        assert!(!result.contains(3));
    }

    #[test]
    fn test_not_starts_with_empty_prefix_returns_only_series_without_label() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.all_postings.add(4);

        let err = LabelFilter::create(MatchOp::NotStartsWith, "instance", "")
            .expect_err("empty prefixes should be rejected");
        assert!(
            err.to_string()
                .contains("starts with matcher does not allow empty values")
        );
    }

    #[test]
    fn test_starts_with_filter_with_value_list_uses_any_match_semantics() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "proxy-1");

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::StartsWith(PredicateValue::from(vec![
                "server".to_string(),
                "client".to_string(),
            ])),
        };

        let result = postings.terms().postings_for_filter(&filter).unwrap();
        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(1));
        assert!(result.contains(2));
        assert!(!result.contains(3));
    }

    #[test]
    fn test_contains_filter_returns_matching_label_values() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "web-server-2");
        postings.add_posting_for_label_value(4, "other", "value");

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::Contains(PredicateValue::String("server".to_string())),
        };

        let result = postings.terms().postings_for_filter(&filter).unwrap();

        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(1));
        assert!(result.contains(3));
        assert!(!result.contains(2));
        assert!(!result.contains(4));
    }

    #[test]
    fn test_contains_filter_with_value_list_uses_any_match_semantics() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "proxy-1");

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::Contains(PredicateValue::from(vec![
                "server".to_string(),
                "client".to_string(),
            ])),
        };

        let result = postings.terms().postings_for_filter(&filter).unwrap();
        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(1));
        assert!(result.contains(2));
        assert!(!result.contains(3));
    }

    /// Every short pattern against every short value, alone and sharing its label with a second
    /// filter: reading only some ranges of the index must select what testing every value does,
    /// for `=~` and for `!~`, which also keeps the series without the label.
    #[test]
    fn regex_prefix_ranges_select_what_a_full_scan_does() {
        fn sequences(tokens: &[&str], max: usize) -> Vec<String> {
            let mut all = vec![String::new()];
            let mut from = 0;
            for _ in 0..max {
                let to = all.len();
                for i in from..to {
                    all.extend(
                        tokens
                            .iter()
                            .map(|t| format!("{}{t}", all[i]))
                            .collect::<Vec<_>>(),
                    );
                }
                from = to;
            }
            all
        }
        let values = sequences(&["a", "b", "é", "A"], 4);
        let mut postings = Postings::default();
        for (id, value) in values.iter().enumerate().skip(1) {
            postings.add_posting_for_label_value(id as u64, "l", value);
        }
        // Stands in for the empty value, which is not indexed.
        postings.add_posting_for_label_value(0, "other", "x");
        // Narrowed to several ranges, to one that overlaps many patterns', and not at all.
        let also_negated = ["(ab|é)[ab]+", "a[ab]+", ".*A[^b]*"].map(|pattern| {
            (
                LabelFilter::create(MatchOp::RegexNotEqual, "l", pattern).unwrap(),
                regex::Regex::new(&format!("^(?s:{pattern})$")).unwrap(),
            )
        });
        let excluded = LabelFilter::create(MatchOp::RegexNotEqual, "l", ".*AbA?.*").unwrap();
        let tokens = [
            "a",
            "é",
            "(a|b)",
            "(ab|é)",
            "[ab]",
            "b?",
            "a+",
            ".*",
            ".+",
            "(?i:a)",
            "(a.*|b.+)",
            "|",
        ];
        let mut narrowed = 0;
        for pattern in sequences(&tokens, 3).iter().skip(1) {
            let filter = LabelFilter::create(MatchOp::RegexEqual, "l", pattern.as_str()).unwrap();
            let regex = regex::Regex::new(&format!("^(?s:{pattern})$")).unwrap();
            let ids = |filters: Vec<LabelFilter>| -> Vec<u64> {
                let selector = SeriesSelector::with_filters(filters);
                let found = postings.terms().postings_for_selector(&selector).unwrap();
                found.iter().collect()
            };
            let negated =
                LabelFilter::create(MatchOp::RegexNotEqual, "l", pattern.as_str()).unwrap();
            let rejected = |keep: &dyn Fn(&str) -> bool| -> Vec<u64> {
                let values = values.iter().enumerate();
                values
                    .filter(|(_, v)| !regex.is_match(v) && keep(v))
                    .map(|(id, _)| id as u64)
                    .collect()
            };
            assert_eq!(
                ids(vec![negated.clone()]),
                rejected(&|_| true),
                "not {pattern}"
            );
            for (other, other_regex) in &also_negated {
                assert_eq!(
                    ids(vec![negated.clone(), other.clone()]),
                    rejected(&|v| !other_regex.is_match(v)),
                    "not {pattern}, not {other_regex}"
                );
            }
            if regex.is_match("") {
                continue;
            }
            if let PredicateMatch::RegexEqual(re) = &filter.matcher {
                narrowed += usize::from(re.prefixes().len() > 1);
            }
            let expected = |keep: &dyn Fn(&str) -> bool| -> Vec<u64> {
                let matching = values.iter().enumerate().skip(1);
                matching
                    .filter(|(_, v)| regex.is_match(v) && keep(v))
                    .map(|(id, _)| id as u64)
                    .collect()
            };
            assert_eq!(ids(vec![filter.clone()]), expected(&|_| true), "{pattern}");
            assert_eq!(
                ids(vec![filter, excluded.clone()]),
                expected(&|v| !v.contains("Ab")),
                "{pattern} with a second filter"
            );
        }
        assert!(
            narrowed > 100,
            "only {narrowed} patterns had several prefixes"
        );
    }

    fn inverse_fixture() -> Postings {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "proxy-server");
        postings.add_posting_for_label_value(4, "other", "value");
        postings
    }

    fn inverse_ids(postings: &Postings, matcher: PredicateMatch) -> Vec<u64> {
        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher,
        };
        let result = postings.terms().inverse_postings_for_filter(&filter);
        result.iter().collect()
    }

    #[test]
    fn test_inverse_starts_with_keeps_only_labelled_non_matching() {
        let postings = inverse_fixture();
        let single = PredicateMatch::StartsWith(PredicateValue::String("server".to_string()));
        assert_eq!(inverse_ids(&postings, single), vec![2, 3]);

        let list = PredicateMatch::StartsWith(PredicateValue::from(vec![
            "server".to_string(),
            "client".to_string(),
        ]));
        assert_eq!(inverse_ids(&postings, list), vec![3]);
    }

    #[test]
    fn test_inverse_contains_keeps_only_labelled_non_matching() {
        let postings = inverse_fixture();
        let single = PredicateMatch::Contains(PredicateValue::String("server".to_string()));
        assert_eq!(inverse_ids(&postings, single), vec![2]);

        let list = PredicateMatch::Contains(PredicateValue::from(vec![
            "proxy".to_string(),
            "client".to_string(),
        ]));
        assert_eq!(inverse_ids(&postings, list), vec![1]);
    }

    #[test]
    fn test_decompose_vs_fullmatch_server_wildcard() {
        // Test to verify that decomposed regex matching for "server.*" works correctly
        use regex::Regex;

        // Pattern: "server.*" decomposes to prefix "server" + remainder ".*" (compiled as ^.*$)
        let re_decomposed = Regex::new("^.*$").unwrap();

        // Full pattern: "server.*" (for reference)
        let re_full = Regex::new("^server.*$").unwrap();

        let test_values = vec!["server1", "server", "serverx", "serverabc"];

        for val in test_values {
            // Check full regex
            let full_match = re_full.is_match(val);

            // Check decomposed: if starts with "server", check if remainder matches ^.*$
            let decomposed_match = if let Some(remainder) = val.strip_prefix("server") {
                re_decomposed.is_match(remainder)
            } else {
                false
            };

            assert_eq!(
                full_match, decomposed_match,
                "Mismatch for value '{}': full={}, decomposed={}",
                val, full_match, decomposed_match
            );

            // debug printing removed
        }
    }
}
