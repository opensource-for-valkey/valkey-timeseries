//! Cursor pages: a search walked page by page, each page resuming after the last result of
//! the one before, returns every result of the unpaged search once, in order.

use super::{
    LabelQueryResult, LabelSearchResult, RESUME_SCORE_RANGE, RESUME_WITH_CARDINALITY_ORDER,
    ResumePoint, SearchHints, SearchResultOrdering, StringFilter, TimeSeriesIndex,
    apply_search_hints, collect_counted, collect_unscoped_label_names,
    collect_unscoped_label_values_in_holds, compare_search_results,
    label_search_exceeds_inline_budget,
};
use crate::series::index::postings::Postings;
use ahash::AHashMap;

const RESUMABLE_ORDERS: [SearchResultOrdering; 3] = [
    SearchResultOrdering::ValueAsc,
    SearchResultOrdering::ValueDesc,
    SearchResultOrdering::ScoreDesc,
];

/// Scores by the first byte, so many values tie and page boundaries fall inside ties; refuses
/// values holding a `b`.
struct FirstByteScore;

impl StringFilter for FirstByteScore {
    fn accept(&self, value: &str) -> (bool, f64) {
        (
            !value.contains('b'),
            value.as_bytes().first().map_or(0.0, |&b| b as f64 / 256.0),
        )
    }
}

/// Names (or values) dense in ones that extend one another by bytes either side of `=`.
fn dense_strings() -> Vec<String> {
    let alphabet = ["-", ".", "2", "a", "b", "z"];
    let mut all = Vec::new();
    for a in alphabet {
        all.push(a.to_owned());
        for b in alphabet {
            all.push(format!("{a}{b}"));
            all.push(format!("{a}{b}a"));
            all.push(format!("{a}{b}2"));
        }
    }
    all
}

fn hints(
    filtered: bool,
    order: SearchResultOrdering,
    limit: usize,
    resume_after: Option<ResumePoint>,
) -> SearchHints<'static> {
    SearchHints {
        filter: filtered.then(|| Box::new(FirstByteScore) as Box<dyn StringFilter>),
        limit,
        order_by: order,
        include_meta: false,
        resume_after,
    }
}

/// Every result of a search, walked a page at a time.
fn walk(
    limit: usize,
    mut page: impl FnMut(Option<ResumePoint>) -> LabelQueryResult,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut resume = None;
    for _ in 0..10_000 {
        let result = page(resume.take());
        assert!(result.results.len() <= limit);
        let more = result.has_more;
        if more {
            assert_eq!(result.results.len(), limit, "a page with more is full");
        }
        let last = result.results.last().cloned();
        out.extend(result.results.into_iter().map(|r| r.value));
        if !more {
            return out;
        }
        let last = last.expect("a full page has a last result");
        resume = Some(ResumePoint {
            value: last.value,
            score: last.score,
        });
    }
    panic!("the walk did not end");
}

/// The accepted strings, sorted as the search orders them.
fn expected(strings: &[String], filtered: bool, order: SearchResultOrdering) -> Vec<String> {
    let mut accepted: Vec<LabelSearchResult> = strings
        .iter()
        .filter_map(|s| {
            let (ok, score) = if filtered {
                FirstByteScore.accept(s)
            } else {
                (true, 1.0)
            };
            ok.then(|| LabelSearchResult {
                value: s.clone(),
                score,
                cardinality: 0,
            })
        })
        .collect();
    accepted.sort_by(compare_search_results(order));
    accepted.into_iter().map(|r| r.value).collect()
}

#[test]
fn name_pages_cover_every_name_once() {
    let names = dense_strings();
    let mut postings = Postings::default();
    for (id, name) in names.iter().enumerate() {
        postings.add_posting_for_label_value(id as u64 + 1, name, "v");
    }
    let index = TimeSeriesIndex::from_postings(postings);
    for filtered in [false, true] {
        for order in RESUMABLE_ORDERS {
            let want = expected(&names, filtered, order);
            for limit in [1, 2, 3, 7, 1000] {
                let got = walk(limit, |resume| {
                    collect_unscoped_label_names(&index, &hints(filtered, order, limit, resume))
                        .unwrap()
                });
                assert_eq!(got, want, "filtered {filtered}, {order:?}, limit {limit}");
            }
        }
    }
}

#[test]
fn value_pages_cover_every_value_once() {
    let values = dense_strings();
    let mut postings = Postings::default();
    let mut id = 1;
    for value in &values {
        postings.add_posting_for_label_value(id, "l", value);
        // Neighbouring labels the scan must not stray into, either side of `l=`.
        postings.add_posting_for_label_value(id + 1, "l2", value);
        postings.add_posting_for_label_value(id + 2, "k", value);
        id += 3;
    }
    let index = TimeSeriesIndex::from_postings(postings);
    for filtered in [false, true] {
        for order in RESUMABLE_ORDERS {
            let want = expected(&values, filtered, order);
            for limit in [1, 3, 7] {
                for entries_per_hold in [1, 3, usize::MAX] {
                    let got = walk(limit, |resume| {
                        collect_unscoped_label_values_in_holds(
                            &index,
                            "l",
                            &hints(filtered, order, limit, resume),
                            entries_per_hold,
                        )
                        .unwrap()
                    });
                    assert_eq!(
                        got, want,
                        "filtered {filtered}, {order:?}, limit {limit}, {entries_per_hold} per hold"
                    );
                }
            }
        }
    }
}

#[test]
fn scoped_pages_cover_every_value_once() {
    let values = dense_strings();
    let counts: AHashMap<String, usize> = values.iter().map(|v| (v.clone(), 1)).collect();
    for filtered in [false, true] {
        for order in RESUMABLE_ORDERS {
            let want = expected(&values, filtered, order);
            for limit in [1, 4] {
                let got = walk(limit, |resume| {
                    collect_counted(counts.clone(), &hints(filtered, order, limit, resume))
                });
                assert_eq!(got, want, "filtered {filtered}, {order:?}, limit {limit}");
            }
        }
    }
}

/// A resume point that no longer exists still resumes at the right place: the next page
/// starts at what follows it, whether or not it is still indexed.
#[test]
fn a_page_resumes_after_a_value_that_is_gone() {
    let mut postings = Postings::default();
    for (id, value) in ["a", "c", "e"].iter().enumerate() {
        postings.add_posting_for_label_value(id as u64 + 1, "l", value);
    }
    let index = TimeSeriesIndex::from_postings(postings);
    let page = |order, after: &str| {
        let resume = Some(ResumePoint::after_value(after));
        collect_unscoped_label_values_in_holds(&index, "l", &hints(false, order, 10, resume), 1)
            .unwrap()
            .results
            .into_iter()
            .map(|r| r.value)
            .collect::<Vec<_>>()
    };
    assert_eq!(page(SearchResultOrdering::ValueAsc, "b"), ["c", "e"]);
    assert_eq!(page(SearchResultOrdering::ValueDesc, "d"), ["c", "a"]);
    assert!(page(SearchResultOrdering::ValueAsc, "z").is_empty());
}

#[test]
fn resume_points_are_checked_against_the_ordering() {
    let resume = |score| {
        Some(ResumePoint {
            value: "x".into(),
            score,
        })
    };
    for order in [
        SearchResultOrdering::CardinalityAsc,
        SearchResultOrdering::CardinalityDesc,
    ] {
        assert_eq!(
            hints(false, order, 1, resume(0.0)).check_resume_point(),
            Err(RESUME_WITH_CARDINALITY_ORDER)
        );
        assert!(hints(false, order, 1, None).check_resume_point().is_ok());
    }
    let score = SearchResultOrdering::ScoreDesc;
    for ok in [0.0, 0.5, 1.0] {
        assert!(
            hints(false, score, 1, resume(ok))
                .check_resume_point()
                .is_ok()
        );
    }
    for bad in [-0.1, 1.1, f64::NAN, f64::INFINITY] {
        assert_eq!(
            hints(false, score, 1, resume(bad)).check_resume_point(),
            Err(RESUME_SCORE_RANGE),
            "{bad}"
        );
    }
    // A value order ignores the score.
    assert!(
        hints(false, SearchResultOrdering::ValueAsc, 1, resume(f64::NAN))
            .check_resume_point()
            .is_ok()
    );
}

/// The inline-budget probe of a value-order cursor page starts where the page's scan does.
#[test]
fn the_inline_probe_starts_at_the_resume_point() {
    let mut postings = Postings::default();
    for id in 1..=6u64 {
        postings.add_posting_for_label_value(id, "region", &format!("r{id}"));
    }
    let index = TimeSeriesIndex::from_postings(postings);
    let exceeds = |order, after: Option<&str>| {
        let resume = after.map(ResumePoint::after_value);
        // LIMIT 2 stops the probe at 3 live entries; the budget is 2 entries.
        label_search_exceeds_inline_budget(
            &index,
            Some("region"),
            false,
            None,
            &hints(false, order, 2, resume),
            2,
        )
    };
    assert!(exceeds(SearchResultOrdering::ValueAsc, None));
    assert!(!exceeds(SearchResultOrdering::ValueAsc, Some("r4")));
    assert!(exceeds(SearchResultOrdering::ValueDesc, None));
    assert!(!exceeds(SearchResultOrdering::ValueDesc, Some("r3")));
}

/// The cluster merge drops what a shard should have left out: one on an older build ignores
/// the resume fields and answers from the start, and its values must not reach the page.
#[test]
fn the_merge_drops_values_at_or_before_the_resume_point() {
    let result = |value: &str, score: f64| LabelSearchResult {
        value: value.to_owned(),
        score,
        cardinality: 0,
    };
    let merged = || {
        vec![
            result("a", 0.9),
            result("b", 0.5),
            result("c", 0.5),
            result("d", 0.1),
        ]
    };
    let page = |order, resume| {
        let values: Vec<String> =
            apply_search_hints(merged(), &hints(false, order, 10, Some(resume)))
                .results
                .into_iter()
                .map(|r| r.value)
                .collect();
        values
    };
    assert_eq!(
        page(
            SearchResultOrdering::ValueAsc,
            ResumePoint::after_value("b")
        ),
        ["c", "d"]
    );
    assert_eq!(
        page(
            SearchResultOrdering::ValueDesc,
            ResumePoint::after_value("c")
        ),
        ["b", "a"]
    );
    let after_b = ResumePoint {
        value: "b".into(),
        score: 0.5,
    };
    assert_eq!(page(SearchResultOrdering::ScoreDesc, after_b), ["c", "d"]);
}
