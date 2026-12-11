// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Ported from Prometheus `web/api/v1/search.go` (buildSearchFilter, newSearchTermFilter) at
// 03bfb64967, with the `substring` and `substring_left` algorithms of
// prometheus/prometheus#20668 and the single search expression of prometheus/prometheus#20791.

//! Build the filter of a label search from its search expression.
//!
//! `threshold` is a whole percentage in `[0, 100]`, as upstream takes it. Each term filter
//! normalizes it to `[0.0, 1.0]`, the scale of the scores it returns. `substring` and
//! `substring_left` match literally and ignore the threshold: `substring` scores every match
//! 1.0, `substring_left` scores by position, as Jaro-Winkler does at a zero threshold. Upstream
//! treats any other algorithm but subsequence as Jaro-Winkler; [`SearchAlgorithm::NoOp`] builds
//! the substring-only term filter that Jaro-Winkler builds at a zero threshold.
//!
//! Upstream also wraps filters that score at a non-trivial cost in a memo cache, because a
//! value reaches its filter once per TSDB block. Here a search sees each distinct value about
//! once, so every lookup would miss: the builder leaves the cache out.

use super::combining::OrFilter;
use super::term::{ContainsFilter, JaroWinklerFilter, SubsequenceFilter, SubstringFilter};
use super::types::StringFilter;
use super::wrapping::CaseFoldingFilter;
use crate::common::search_expr::{Expr, SearchExprError, compile};
use crate::common::strings::filter::SearchAlgorithm;
use std::convert::Infallible;

/// Compiles a search expression into the filter of a search. Positive terms use the matching
/// `algorithm`. Negated terms match literally, because a fuzzy match would also exclude values
/// that do not contain the term; their filter computes no score, since [`compile`] ignores it.
///
/// For a case-insensitive search the terms are lowercased here and the filter is wrapped in a
/// [`CaseFoldingFilter`], so each value is lowercased once.
pub fn build_search_filter(
    expr: &Expr,
    threshold: u8,
    algorithm: SearchAlgorithm,
    case_sensitive: bool,
) -> Result<Box<dyn StringFilter>, SearchExprError> {
    let filter = compile(expr, |term, negated| {
        let term = fold_case(term, case_sensitive);
        let filter: Box<dyn StringFilter> = if negated {
            Box::new(ContainsFilter::new(term))
        } else {
            new_search_term_filter(term, threshold, algorithm)
        };
        Ok::<_, Infallible>(filter)
    })?;
    Ok(if case_sensitive {
        filter
    } else {
        Box::new(CaseFoldingFilter::new(filter))
    })
}

fn fold_case(term: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        term.to_owned()
    } else {
        term.to_lowercase()
    }
}

/// The filter of one search term, which must already be lowercased for a case-insensitive
/// search.
fn new_search_term_filter(
    term: String,
    threshold: u8,
    algorithm: SearchAlgorithm,
) -> Box<dyn StringFilter> {
    debug_assert!(
        threshold <= 100,
        "threshold {threshold} is not a percentage"
    );
    let ratio = f64::from(threshold) / 100.0;
    match algorithm {
        SearchAlgorithm::Subsequence => Box::new(SubsequenceFilter::new(term, ratio)),
        SearchAlgorithm::Substring => Box::new(ContainsFilter::new(term)),
        SearchAlgorithm::SubstringLeft => Box::new(SubstringFilter::new(term)),
        // A substring match, or failing that a Jaro-Winkler one above a non-zero threshold.
        SearchAlgorithm::JaroWinkler if threshold > 0 => {
            let fuzzy = JaroWinklerFilter::new(term.clone(), ratio);
            Box::new(OrFilter::new(
                Some(Box::new(SubstringFilter::new(term))),
                Some(Box::new(fuzzy)),
            ))
        }
        SearchAlgorithm::JaroWinkler | SearchAlgorithm::NoOp => {
            Box::new(SubstringFilter::new(term))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::search_expr::parse;

    const JW: SearchAlgorithm = SearchAlgorithm::JaroWinkler;
    const SUBSEQ: SearchAlgorithm = SearchAlgorithm::Subsequence;

    /// A case-sensitive search.
    fn search(input: &str, threshold: u8, algorithm: SearchAlgorithm) -> Box<dyn StringFilter> {
        expr(input, threshold, algorithm, true)
    }

    fn expr(
        input: &str,
        threshold: u8,
        algorithm: SearchAlgorithm,
        case_sensitive: bool,
    ) -> Box<dyn StringFilter> {
        let expr = parse(input).unwrap_or_else(|err| panic!("parse({input:?}): {err}"));
        build_search_filter(&expr, threshold, algorithm, case_sensitive)
            .unwrap_or_else(|err| panic!("build({input:?}): {err}"))
    }

    #[test]
    fn one_term_scores_as_its_term_filter() {
        let filter = search("cpu", 0, JW);
        let term = SubstringFilter::new("cpu");
        for value in ["cpu", "node_cpu", "memory"] {
            assert_eq!(filter.accept(value), term.accept(value), "{value}");
        }
    }

    #[test]
    fn or_terms_score_the_best_term() {
        let filter = search("cpu OR node", 0, JW);
        assert_eq!(filter.accept("node_cpu"), (true, 1.0));
        assert_eq!(
            filter.accept("xx_cpu"),
            SubstringFilter::new("cpu").accept("xx_cpu")
        );
        assert_eq!(filter.accept("memory"), (false, 0.0));
    }

    #[test]
    fn zero_threshold_jaro_winkler_is_substring_only() {
        let filter = search("metric", 0, JW);
        assert_eq!(filter.accept("metirc"), (false, 0.0));
    }

    #[test]
    fn jaro_winkler_falls_back_from_a_substring_match() {
        let filter = search("metric", 80, JW);
        assert_eq!(
            filter.accept("my_metric"),
            SubstringFilter::new("metric").accept("my_metric")
        );
        let fuzzy = JaroWinklerFilter::new("metric", 0.8).accept("metirc");
        assert!(fuzzy.0);
        assert_eq!(filter.accept("metirc"), fuzzy);
    }

    #[test]
    fn percentage_thresholds_are_normalized_for_the_term_filters() {
        // `metirc` scores about 0.96 against `metric`: 96 % accepts it, 97 % does not.
        let score = JaroWinklerFilter::new("metric", 0.0).accept("metirc").1;
        let pct = (score * 100.0).floor() as u8;
        assert!(search("metric", pct, JW).accept("metirc").0);
        assert!(!search("metric", pct + 1, JW).accept("metirc").0);
        // Scores stay in [0.0, 1.0], whatever the threshold.
        assert_eq!(search("metric", pct, JW).accept("metirc").1, score);

        for pct in [0, 30, 100] {
            let term = SubsequenceFilter::new("nde", f64::from(pct) / 100.0);
            let filter = search("nde", pct, SUBSEQ);
            for value in ["nde_x", "node", "nxdxe", "disk"] {
                assert_eq!(filter.accept(value), term.accept(value), "{pct} {value}");
            }
        }
    }

    #[test]
    fn subsequence_uses_the_subsequence_filter() {
        let filter = search("nde", 0, SUBSEQ);
        let term = SubsequenceFilter::new("nde", 0.0);
        for value in ["nde_x", "node", "disk"] {
            assert_eq!(filter.accept(value), term.accept(value), "{value}");
        }
    }

    #[test]
    fn substring_left_is_jaro_winkler_at_a_zero_threshold() {
        for input in [
            "goroutine",
            "go AND NOT gc",
            "(go AND duration) OR goroutines",
        ] {
            let left = search(input, 0, SearchAlgorithm::SubstringLeft);
            let jw = search(input, 0, JW);
            for value in ["go_goroutines", "go_gc_duration_seconds", "xgo", "metirc"] {
                assert_eq!(left.accept(value), jw.accept(value), "{input} {value}");
            }
        }
    }

    #[test]
    fn noop_is_substring_only_at_any_threshold() {
        let filter = search("metric", 80, SearchAlgorithm::NoOp);
        assert_eq!(filter.accept("metirc"), (false, 0.0));
        assert_eq!(filter.accept("metric"), (true, 1.0));
    }

    #[test]
    fn substring_left_scores_by_position_and_ignores_the_threshold() {
        const LEFT: SearchAlgorithm = SearchAlgorithm::SubstringLeft;
        assert_eq!(
            search("go_gor", 0, LEFT).accept("go_goroutines"),
            (true, 1.0)
        );
        // The position score of a Jaro-Winkler substring match, at any threshold: offset 3 of 4.
        for threshold in [0, 100] {
            let filter = search("goroutine", threshold, LEFT);
            assert_eq!(
                filter.accept("go_goroutines"),
                (true, 1.0 - 0.9 * 3.0 / 4.0),
                "{threshold}"
            );
        }
        // Jaro-Winkler accepts this typo at 80; substring_left has no fuzzy match.
        assert!(search("go_goroutins", 80, JW).accept("go_goroutines").0);
        assert_eq!(
            search("go_goroutins", 80, LEFT).accept("go_goroutines"),
            (false, 0.0)
        );
        let folded = expr("GO_GOR", 0, LEFT, false);
        assert_eq!(folded.accept("go_goroutines"), (true, 1.0));
    }

    #[test]
    fn substring_scores_every_match_one() {
        const SUB: SearchAlgorithm = SearchAlgorithm::Substring;
        let filter = search("goroutine", 0, SUB);
        assert_eq!(filter.accept("go_goroutines"), (true, 1.0));
        assert_eq!(filter.accept("goroutine_x"), (true, 1.0));
        // No fuzzy match at any threshold, and a subsequence is not a substring.
        assert_eq!(
            search("go_goroutins", 80, SUB).accept("go_goroutines"),
            (false, 0.0)
        );
        assert_eq!(
            search("gortns", 0, SUB).accept("go_goroutines"),
            (false, 0.0)
        );
        assert_eq!(
            search("GOROUTINE", 0, SUB).accept("go_goroutines"),
            (false, 0.0)
        );
        let folded = expr("GOROUTINE", 0, SUB, false);
        assert_eq!(folded.accept("go_goroutines"), (true, 1.0));
    }

    #[test]
    fn substring_algorithms_in_expressions() {
        let input = "(go AND duration) OR goroutines";
        // substring_left ignores the threshold, so 100 scores as 0 would.
        let left = expr(input, 100, SearchAlgorithm::SubstringLeft, true);
        let duration = 1.0 - 0.9 * 6.0 / 14.0;
        let (accepted, score) = left.accept("go_gc_duration_seconds");
        assert!(accepted);
        assert!((score - (1.0 + duration) / 2.0).abs() < 1e-12, "{score}");
        assert_eq!(left.accept("go_goroutines"), (true, 1.0 - 0.9 * 3.0 / 3.0));

        let flat = expr(input, 0, SearchAlgorithm::Substring, true);
        assert_eq!(flat.accept("go_gc_duration_seconds"), (true, 1.0));
        assert_eq!(flat.accept("go_goroutines"), (true, 1.0));

        // "grtn" is a subsequence of go_goroutines but not a substring.
        let literal = expr("grtn AND NOT gc", 0, SearchAlgorithm::Substring, true);
        assert!(!literal.accept("go_goroutines").0);
        assert!(
            expr("grtn AND NOT gc", 0, SUBSEQ, true)
                .accept("go_goroutines")
                .0
        );
    }

    #[test]
    fn algorithm_names_round_trip() {
        for algorithm in [
            JW,
            SUBSEQ,
            SearchAlgorithm::Substring,
            SearchAlgorithm::SubstringLeft,
            SearchAlgorithm::NoOp,
        ] {
            let name = algorithm.to_string();
            assert_eq!(
                SearchAlgorithm::try_from(name.as_str()),
                Ok(algorithm),
                "{name}"
            );
        }
        assert_eq!(
            SearchAlgorithm::try_from("SUBSTRING_LEFT"),
            Ok(SearchAlgorithm::SubstringLeft)
        );
    }

    #[test]
    fn case_insensitive_search_folds_terms_and_values() {
        let filter = expr("CPU", 0, JW, false);
        assert_eq!(
            filter.accept("Node_Cpu"),
            SubstringFilter::new("cpu").accept("node_cpu")
        );
        assert_eq!(filter.accept("CPU"), (true, 1.0));

        let sensitive = search("CPU", 0, JW);
        assert_eq!(sensitive.accept("cpu"), (false, 0.0));
    }

    #[test]
    fn expression_terms_use_the_search_term_filter() {
        let filter = expr("cpu AND node", 0, JW, true);
        assert_eq!(filter.accept("node_cpu"), {
            let cpu = SubstringFilter::new("cpu").accept("node_cpu").1;
            (true, (1.0 + cpu) / 2.0)
        });
        assert_eq!(filter.accept("cpu"), (false, 0.0));
    }

    #[test]
    fn negated_expression_terms_match_literally() {
        // A fuzzy "memry" would also exclude "cpu_memory"; the literal one does not.
        let filter = expr("cpu AND NOT memry", 80, JW, true);
        assert!(filter.accept("cpu_memory").0);
        assert!(!filter.accept("cpu_memry").0);

        let subsequence = expr("cpu AND NOT mry", 0, SUBSEQ, true);
        assert!(
            subsequence.accept("cpu_memory").0,
            "mry is a subsequence, not a substring"
        );
        assert!(!subsequence.accept("cpu_mry").0);
    }

    #[test]
    fn case_insensitive_expression_folds_every_term() {
        let filter = expr("CPU AND NOT Idle", 0, JW, false);
        assert_eq!(
            filter.accept("Node_cpu"),
            SubstringFilter::new("cpu").accept("node_cpu")
        );
        assert!(!filter.accept("cpu_IDLE").0);
    }

    #[test]
    fn invalid_expression_is_refused() {
        let expr = parse("NOT cpu").unwrap();
        assert!(build_search_filter(&expr, 0, JW, true).is_err());
    }
}
