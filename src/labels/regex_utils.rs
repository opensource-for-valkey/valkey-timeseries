//! Optimize matches against the postings index by decomposing regexes into simpler components when possible.
//! For example, `^prod.*` can be decomposed into a simple prefix match for `prod`, and `foo|bar|baz` can be
//! decomposed into a set of literal alternatives. More complex patterns that cannot be simplified will be
//! returned as-is for full regex matching.
use crate::labels::filters::{
    PredicateMatch, PredicateValue, RegexMatcher, validate_contains_value,
    validate_starts_with_value,
};
use crate::labels::regex::{CompiledRegex, RegexError, compile_matcher, parse_matcher_hir};
use crate::labels::regex_cache::{
    HeapSize, MATCHER_CACHE_MAX_BYTES, PatternCache, REGEX_CACHE_CAPACITY,
    REGEX_CACHE_MAX_PATTERN_LEN,
};
use crate::parser::{ParseError, ParseResult};
use regex_syntax::hir::Class::{Bytes, Unicode};
use regex_syntax::hir::literal::Extractor;
use regex_syntax::hir::{Class, Hir, HirKind, Look};
use std::collections::BTreeMap;
use std::sync::LazyLock;

// The most strings decomposition will build out of a character class, a concatenation's
// product, or one non-literal branch of an alternation; beyond this, the regex is cheaper.
// Flat lists of literal alternatives are not capped; see `get_or_values`.
const MAX_OR_VALUES: usize = 16;
// Prefix extraction is an index optimization, not a reason to materialize an
// unbounded string from an otherwise compact regex repetition. Larger patterns
// fall back to the regular compiler, whose size limit applies.
const MAX_REPETITION_PREFIX_BYTES: u64 = 4 * 1024;
// The most index ranges one regex is read through.
pub(crate) const MAX_SCAN_PREFIXES: usize = 64;
// The most ranges worth splitting one range into by adding a character to its prefix. A seek
// per range costs more than testing the few values it would skip.
const MAX_PREFIX_SPLIT: usize = 4;

/// Decomposed `=~` and `!~` matchers by pattern. A matcher depends only on its pattern and
/// operator, and building one costs a regex-syntax parse (1–5 µs) plus, when no literal, prefix
/// or list form applies, a compile; a hit is one clone. Bounded like the regex cache, whose
/// rules (only `is_match` is called, failures are not cached) apply here too. A matcher is
/// stored on the second sighting of its pattern: a miss that only decomposes is cheap enough
/// that storing and evicting one-off patterns would cost a quarter of it.
static EQUAL_MATCHERS: LazyLock<PatternCache<PredicateMatch>> = LazyLock::new(|| {
    PatternCache::admitting_on_second_sighting(
        REGEX_CACHE_CAPACITY,
        REGEX_CACHE_MAX_PATTERN_LEN,
        MATCHER_CACHE_MAX_BYTES,
    )
});
static NOT_EQUAL_MATCHERS: LazyLock<PatternCache<PredicateMatch>> = LazyLock::new(|| {
    PatternCache::admitting_on_second_sighting(
        REGEX_CACHE_CAPACITY,
        REGEX_CACHE_MAX_PATTERN_LEN,
        MATCHER_CACHE_MAX_BYTES,
    )
});

/// The matcher for `=~ expr` (or `!~ expr` when `is_equal` is false), decomposed into a
/// literal, prefix, list or contains match where the regex allows it.
pub(crate) fn parse_regex_matcher(expr: &str, is_equal: bool) -> ParseResult<PredicateMatch> {
    let cache = if is_equal {
        &EQUAL_MATCHERS
    } else {
        &NOT_EQUAL_MATCHERS
    };
    cache.get_or_compile(expr, |expr| decompose_matcher(expr, is_equal))
}

fn decompose_matcher(expr: &str, is_equal: bool) -> ParseResult<PredicateMatch> {
    let invalid = |err: RegexError| ParseError::InvalidRegex(format!("`{expr}`: {err}"));
    // Parse once: the degenerate-pattern check, the decomposition and the matcher's prefilter
    // hints all read this tree.
    let inner = parse_anchored_hir(expr).map_err(invalid)?;
    if is_match_all(&inner) {
        return Ok(if is_equal {
            PredicateMatch::MatchAll
        } else {
            PredicateMatch::MatchNone
        });
    }
    // `.+` and its spellings: a presence check, answered without running a regex.
    if is_any_non_empty(&inner) {
        return Ok(if is_equal {
            PredicateMatch::HasLabel
        } else {
            PredicateMatch::LacksLabel
        });
    }
    let decomposed = decompose_parsed(expr, &inner).map_err(invalid)?;
    Ok(decomposed_regex_to_predicate_match(
        expr, &inner, decomposed, is_equal,
    ))
}

fn regex_predicate(
    expr: &str,
    inner: &Hir,
    test: PatternTest,
    prefix: Option<String>,
    is_equal: bool,
) -> PredicateMatch {
    let mut hints = regex_hints(inner, prefix.as_deref());
    // `!~` tests every value of the label, so it has no use for these.
    if is_equal {
        hints.scan_prefixes = scan_prefixes(inner, prefix.as_deref());
    }
    // `test` covers the entire string, prefix included; `expr` is kept for display.
    let matcher = Box::new(RegexMatcher::with_hints(
        test,
        expr.to_string(),
        prefix,
        hints,
    ));
    if is_equal {
        PredicateMatch::RegexEqual(matcher)
    } else {
        PredicateMatch::RegexNotEqual(matcher)
    }
}

fn decomposed_regex_to_predicate_match(
    expr: &str,
    inner: &Hir,
    decomposed: RegexDecomposition,
    is_equal: bool,
) -> PredicateMatch {
    match decomposed {
        RegexDecomposition::PrefixWithRegex(prefix, test) => {
            regex_predicate(expr, inner, test, Some(prefix), is_equal)
        }
        RegexDecomposition::Regex(test) => regex_predicate(expr, inner, test, None, is_equal),
        RegexDecomposition::Prefix(prefix) => {
            if is_equal {
                PredicateMatch::StartsWith(prefix)
            } else {
                PredicateMatch::NotStartsWith(prefix)
            }
        }
        RegexDecomposition::Contains(needle) => {
            // `extract_contains_value`, the only producer, validates before
            // returning. A panic here would abort the server, so only debug
            // builds check it again.
            debug_assert!(
                validate_contains_value(&needle).is_ok(),
                "contains decomposition must reject empty values"
            );
            if is_equal {
                PredicateMatch::Contains(needle)
            } else {
                PredicateMatch::NotContains(needle)
            }
        }
        RegexDecomposition::Literals(mut lits) => {
            // `=~""` is `=""`, which `equal` turns into `LacksLabel`.
            let value = if lits.len() == 1 {
                PredicateValue::String(lits.pop().unwrap())
            } else {
                PredicateValue::from(lits)
            };
            if is_equal {
                PredicateMatch::equal(value)
            } else {
                PredicateMatch::not_equal(value)
            }
        }
    }
}

/// `sre` (anchors already stripped) matches every value: a `.*`, or a concatenation of them.
fn is_match_all(sre: &Hir) -> bool {
    match sre.kind() {
        HirKind::Concat(subs) => subs.iter().all(is_dot_star),
        _ => is_dot_star(sre),
    }
}

/// `sre` (anchors already stripped) matches exactly the non-empty values: `.+`, or a
/// concatenation of one `.+` with any number of `.*` (`(.+)`, `.+.*`, `^.+$`). Two `.+`
/// would need two characters.
fn is_any_non_empty(sre: &Hir) -> bool {
    match sre.kind() {
        HirKind::Concat(subs) => {
            subs.iter().all(|s| is_dot_star(s) || is_dot_plus(s))
                && subs.iter().filter(|s| is_dot_plus(s)).count() == 1
        }
        _ => is_dot_plus(sre),
    }
}

/// The finite set of strings `sre` matches, when it is small enough to look up value by value
/// instead of running a regex; `None` otherwise.
///
/// [`MAX_OR_VALUES`] bounds every set this function has to *build*: a character class, a
/// concatenation's product, and each non-literal branch of an alternation. A literal branch
/// costs one value, and a flat list of literal alternatives (`a|b|c|…`, as dashboards generate
/// for multi-value variables) is not capped: it is a direct postings lookup per value, and its
/// size is the size of the pattern.
///
/// Work is linear in the size of `sre`. Each node is visited once, without building new trees,
/// and recursion follows only the nesting the parser allows (`regex_syntax`'s nest limit), not
/// the length of a concatenation. A concatenation is folded from the left and stops at the
/// first child that would push the product over the budget, so `[ab]` repeated thousands of
/// times gives up after five terms.
fn get_or_values(sre: &Hir) -> Option<Vec<String>> {
    use HirKind::*;

    match sre.kind() {
        // Expand a small character class into single-character strings. This handles cases
        // like `1|2`, which the parser represents as the class `[12]`.
        Class(Unicode(uni)) => {
            let mut total = 0usize;
            for r in uni.ranges() {
                total = total.saturating_add((r.end() as u32 - r.start() as u32 + 1) as usize);
                if total > MAX_OR_VALUES {
                    return None;
                }
            }
            let mut values = Vec::with_capacity(total);
            for r in uni.ranges() {
                for cp in r.start() as u32..=r.end() as u32 {
                    values.push(std::char::from_u32(cp)?.to_string());
                }
            }
            Some(values)
        }
        // Don't attempt to expand arbitrary byte classes.
        Class(Bytes(_)) => None,
        Empty => Some(vec![String::new()]),
        Capture(cap) => get_or_values(cap.sub.as_ref()),
        Literal(literal) => String::from_utf8(literal.0.to_vec()).ok().map(|s| vec![s]),
        Alternation(alt) => {
            let mut values = Vec::with_capacity(alt.len());
            for sub in alt.iter() {
                if let Some(literal) = get_literal(sub) {
                    values.push(literal);
                    continue;
                }
                let branch = get_or_values(sub)?;
                if branch.len() > MAX_OR_VALUES {
                    return None;
                }
                values.extend(branch);
            }
            Some(values)
        }
        Concat(subs) => {
            let mut product = vec![String::new()];
            for sub in subs {
                let suffixes = get_or_values(sub)?;
                if product.len().saturating_mul(suffixes.len()) > MAX_OR_VALUES {
                    // It is cheaper to use the regex here.
                    return None;
                }
                if let [suffix] = suffixes.as_slice() {
                    // The common step: extend in place rather than copy every prefix.
                    for prefix in &mut product {
                        prefix.push_str(suffix);
                    }
                } else {
                    product = product
                        .iter()
                        .flat_map(|prefix| suffixes.iter().map(move |s| format!("{prefix}{s}")))
                        .collect();
                }
            }
            Some(product)
        }
        // Repetitions are not expanded, `?` included: listing `b?` as `""` and `"b"` turned
        // `ab?c` into a literal list, where the decomposition proper keeps prefix `a` with the
        // remainder `b?c`.
        _ => None,
    }
}

/// [`get_or_values`], treating an empty set (a class that matches nothing) as "not
/// decomposable" the way every caller wants it.
fn non_empty_or_values(sre: &Hir) -> Option<Vec<String>> {
    get_or_values(sre).filter(|values| !values.is_empty())
}

fn get_literal(sre: &Hir) -> Option<String> {
    match sre.kind() {
        HirKind::Capture(cap) => get_literal(cap.sub.as_ref()),
        HirKind::Literal(lit) => String::from_utf8(lit.0.to_vec()).ok(),
        _ => None,
    }
}

fn get_repetition(sre: &Hir) -> Option<&regex_syntax::hir::Repetition> {
    match sre.kind() {
        HirKind::Capture(cap) => get_repetition(cap.sub.as_ref()),
        HirKind::Repetition(repetition) => Some(repetition),
        _ => None,
    }
}

fn is_dot_star(sre: &Hir) -> bool {
    match sre.kind() {
        HirKind::Capture(cap) => is_dot_star(cap.sub.as_ref()),
        HirKind::Alternation(alternate) => alternate.iter().any(is_dot_star),
        HirKind::Repetition(repetition) => {
            if let HirKind::Class(clazz) = repetition.sub.kind() {
                repetition.min == 0
                    && repetition.max.is_none()
                    && repetition.greedy
                    && is_any_char_class(clazz)
            } else {
                false
            }
        }
        _ => false,
    }
}

// Unlike `is_dot_star`, this does not look through alternations: `x|.+` is
// only `.+` when `x` cannot match the empty string.
fn is_dot_plus(sre: &Hir) -> bool {
    match sre.kind() {
        HirKind::Capture(cap) => is_dot_plus(cap.sub.as_ref()),
        HirKind::Repetition(repetition) => {
            if let HirKind::Class(clazz) = repetition.sub.kind() {
                repetition.min == 1
                    && repetition.max.is_none()
                    && repetition.greedy
                    && is_any_char_class(clazz)
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Whether `class` is `.`, i.e. matches every character.
///
/// `build_hir` parses with `dot_matches_new_line`, so `.` is a single range
/// spanning all of Unicode (or all bytes). A multi-range class such as `[^a]`
/// is never `.`, and neither is the empty class, which matches nothing.
fn is_any_char_class(class: &Class) -> bool {
    match class {
        Unicode(uni) => matches!(
            uni.ranges(),
            [r] if r.start() == '\0' && r.end() == '\u{10ffff}'
        ),
        Bytes(bytes) => matches!(bytes.ranges(), [r] if r.start() == 0 && r.end() == 255),
    }
}

/// Parse `pattern` the way `compile_regex` compiles it (Go syntax, `.` matching a newline), so
/// the decomposition and the compiled regex agree on what it means.
fn build_hir(pattern: &str) -> Result<Hir, RegexError> {
    parse_matcher_hir(pattern)
}

/// Result of decomposing a regex for postings-index optimization.
#[derive(Debug, Clone)]
pub enum RegexDecomposition {
    /// The regex is a simple alternation of literals, e.g. `foo|bar|baz`.
    Literals(Vec<String>),
    /// The regex is an anchored prefix followed by a wildcard, e.g. `^prod.*`.
    Prefix(PredicateValue),
    /// The regex is exactly `.*literal.*` or `.*(a|b|c).*` after anchor normalization.
    Contains(PredicateValue),
    /// The regex is an anchored literal prefix followed by a (non-.*) remainder.
    PrefixWithRegex(String, PatternTest),
    /// No index lookup or prefix answers it: every value has to be tested.
    Regex(PatternTest),
}

impl PartialEq for RegexDecomposition {
    fn eq(&self, other: &Self) -> bool {
        use RegexDecomposition::*;
        match (self, other) {
            (Literals(a), Literals(b)) => a == b,
            (Prefix(a), Prefix(b)) => a == b,
            (Contains(a), Contains(b)) => a == b,
            (PrefixWithRegex(a_pref, a_re), PrefixWithRegex(b_pref, b_re)) => {
                a_pref == b_pref && a_re == b_re
            }
            (Regex(a), Regex(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for RegexDecomposition {}

/// Parse and decompose `expr` in one call; see [`decompose_parsed`].
#[cfg(test)]
fn decompose_regex(expr: &str) -> Result<RegexDecomposition, RegexError> {
    decompose_parsed(expr, &parse_anchored_hir(expr)?)
}

/// Parse `expr` and strip the redundant outer anchors.
fn parse_anchored_hir(expr: &str) -> Result<Hir, RegexError> {
    Ok(strip_anchors_hir(&build_hir(expr)?))
}

/// Attempt to decompose `expr`, already parsed as `inner` (see
/// [`parse_anchored_hir`]), into a form that can be resolved directly against
/// the inverted postings index without running the full regex engine.
///
/// Matchers are fully anchored (Prometheus semantics), so leading `^` and
/// trailing `$` are stripped before decomposition.
///
/// Recognized patterns:
/// - **Simple alternations** (`foo|bar|baz`) -> `RegexDecomposition::Literals`
/// - **Anchored prefix** (`^prod.*`) -> `RegexDecomposition::Prefix`
/// - **Exact contains** (`.*foo.*`) -> `RegexDecomposition::Contains`
/// - **Plain literal** (`prod`) -> `RegexDecomposition::Literals` (single element)
/// - **Literal prefix with a non-wildcard remainder** (`^foo.+bar`, `^foo.*bar`, `^foo.?bar`,
///   `^foo.bar`, `a{2,3}`) -> `RegexDecomposition::PrefixWithRegex(prefix, regex)`
///
/// Anything else is `RegexDecomposition::Regex`. Both carry a [`PatternTest`] for the whole
/// value, prefix included. A regex is always compiled from `expr` itself: printing the tree
/// back to text can change what it means.
/// Returns `Err` if the compiled regex exceeds the size limit.
fn decompose_parsed(expr: &str, inner: &Hir) -> Result<RegexDecomposition, RegexError> {
    // Prefix alternatives followed by `.*`, e.g. `^prod.*` or `(a|b).*`.
    if let Some(prefix) = extract_anchored_prefix_value(inner) {
        return Ok(RegexDecomposition::Prefix(prefix));
    }

    // A repeated literal at the start, e.g. `a{2,3}` or `a{2}rest`: its minimum is a prefix.
    let first = match inner.kind() {
        HirKind::Concat(subs) => subs.first(),
        _ => Some(inner),
    };
    if let Some(rep) = first.and_then(get_repetition)
        && let Some(prefix) = repetition_prefix(rep)
    {
        // An exact count with nothing after it is a plain literal.
        if rep.max == Some(rep.min) && !matches!(inner.kind(), HirKind::Concat(_)) {
            return Ok(RegexDecomposition::Literals(vec![prefix]));
        }
        return Ok(RegexDecomposition::PrefixWithRegex(
            prefix,
            PatternTest::new(expr, inner)?,
        ));
    }

    // Literal prefix followed by nothing, by `.*`, or by some other remainder.
    if let Some((prefix, tail)) = extract_anchored_prefix_or_remainder(inner) {
        let remainder = match tail {
            PrefixTail::Exact => return Ok(RegexDecomposition::Literals(vec![prefix])),
            PrefixTail::Anything => {
                return Ok(RegexDecomposition::Prefix(PredicateValue::String(prefix)));
            }
            PrefixTail::Rest(remainder) => remainder,
        };
        // A remainder that expands into a few literals (e.g. a character
        // class) becomes a flat literal list carrying the prefix.
        if let Some(or_values) = non_empty_or_values(&remainder) {
            let lits = or_values
                .into_iter()
                .map(|s| format!("{prefix}{s}"))
                .collect();
            return Ok(RegexDecomposition::Literals(lits));
        }
        return Ok(RegexDecomposition::PrefixWithRegex(
            prefix,
            PatternTest::new(expr, inner)?,
        ));
    }

    if let Some(needle) = extract_contains_value(inner) {
        return Ok(RegexDecomposition::Contains(needle));
    }

    // Flat list of literal alternatives.
    if let Some(or_values) = non_empty_or_values(inner) {
        return Ok(RegexDecomposition::Literals(or_values));
    }

    Ok(RegexDecomposition::Regex(PatternTest::new(expr, inner)?))
}

/// Compile a user's pattern (Go syntax), anchored at both ends, through the process-wide
/// cache of compiled matchers (`regex_cache`).
pub(crate) fn compile_regex(expr: &str) -> Result<CompiledRegex, RegexError> {
    compile_matcher(expr)
}

/// The literal that a repetition of a literal must start with: `aa` for `a{2,3}`. `None`
/// if the repeated node is not a literal, may be absent, or would build too long a string.
fn repetition_prefix(rep: &regex_syntax::hir::Repetition) -> Option<String> {
    let literal = get_literal(rep.sub.as_ref())?;
    let len = u64::from(rep.min).checked_mul(literal.len() as u64)?;
    (rep.min > 0 && len <= MAX_REPETITION_PREFIX_BYTES).then(|| literal.repeat(rep.min as usize))
}

/// Strip a leading `Look(Start)` and a trailing `Look(End)` from a concat HIR.
/// Matchers are fully anchored, so explicit anchors at the ends are redundant.
fn strip_anchors_hir(sre: &Hir) -> Hir {
    let HirKind::Concat(subs) = sre.kind() else {
        return sre.clone();
    };
    let mut slice = &subs[..];
    if let Some(HirKind::Look(Look::Start | Look::StartLF | Look::StartCRLF)) =
        slice.first().map(Hir::kind)
    {
        slice = &slice[1..];
    }
    if let Some(HirKind::Look(Look::End | Look::EndLF | Look::EndCRLF)) =
        slice.last().map(Hir::kind)
    {
        slice = &slice[..slice.len() - 1];
    }
    match slice {
        [single] => single.clone(),
        _ if slice.len() == subs.len() => sre.clone(),
        _ => Hir::concat(Vec::from(slice)),
    }
}

/// What follows the literal prefix found by [`extract_anchored_prefix_or_remainder`].
enum PrefixTail {
    /// Nothing: the pattern is exactly the prefix, e.g. `(foo)(bar)`.
    Exact,
    /// `.*`: any value starting with the prefix.
    Anything,
    /// Any other remainder.
    Rest(Hir),
}

/// If `sre` is a concat starting with literals (captures included), return the
/// literal prefix and what follows it.
fn extract_anchored_prefix_or_remainder(sre: &Hir) -> Option<(String, PrefixTail)> {
    match sre.kind() {
        HirKind::Concat(subs) => {
            if subs.is_empty() {
                return None;
            }

            // Collect contiguous leading literal-like nodes (allowing Capture(Literal)).
            let mut prefix = String::new();
            let mut idx = 0usize;
            for (i, sub) in subs.iter().enumerate() {
                if let Some(lit) = get_literal(sub) {
                    prefix.push_str(&lit);
                    idx = i + 1;
                } else {
                    break;
                }
            }

            if prefix.is_empty() {
                return None;
            }

            if idx == subs.len() {
                return Some((prefix, PrefixTail::Exact));
            }

            // Build remainder HIR from the tail.
            let tail = Vec::from(&subs[idx..]);
            let remainder = Hir::concat(tail);

            if is_dot_star(&remainder) {
                return Some((prefix, PrefixTail::Anything));
            }

            Some((prefix, PrefixTail::Rest(remainder)))
        }
        _ => None,
    }
}

fn extract_anchored_prefix_value(sre: &Hir) -> Option<PredicateValue> {
    let HirKind::Concat(subs) = sre.kind() else {
        return None;
    };

    let (last, prefix_parts) = subs.split_last()?;
    if !is_dot_star(last) || prefix_parts.is_empty() {
        return None;
    }

    let prefix_hir = if prefix_parts.len() == 1 {
        prefix_parts[0].clone()
    } else {
        Hir::concat(prefix_parts.to_vec())
    };

    if let Some(literal) = get_literal(&prefix_hir) {
        let value = PredicateValue::String(literal);
        return validate_starts_with_value(&value).ok().map(|_| value);
    }

    let mut values = non_empty_or_values(&prefix_hir)?;

    let value = if values.len() == 1 {
        PredicateValue::String(values.pop().unwrap())
    } else {
        PredicateValue::from(values)
    };
    validate_starts_with_value(&value).ok().map(|_| value)
}

/// What may stand between two literals of a [`WildcardPattern`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gap {
    /// Nothing: the literal is anchored where the previous part ended.
    None,
    /// `.*`
    Any,
    /// `.+`
    NonEmpty,
}

/// A pattern made only of literals, `.*` and `.+`, such as `.*foo`, `foo.+` or `.*a.*b.*`.
/// String searches decide it exactly, so a value never reaches the regex engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WildcardPattern {
    /// Each literal with the gap before it. Never empty; only the first gap can be `None`.
    parts: Vec<(Gap, String)>,
    /// The gap after the last literal.
    tail: Gap,
}

impl WildcardPattern {
    /// `sre` (anchors already stripped) as a wildcard pattern, if it is one. Without a literal
    /// it is not: `.*` and `.+` have matchers of their own.
    fn from_hir(sre: &Hir) -> Option<Self> {
        let subs = match sre.kind() {
            HirKind::Concat(subs) => subs.as_slice(),
            _ => std::slice::from_ref(sre),
        };
        let mut parts: Vec<(Gap, String)> = Vec::new();
        let mut gap = Gap::None;
        for sub in subs {
            if let Some(literal) = get_literal(sub) {
                match parts.last_mut() {
                    // Captures split a literal the parser would otherwise merge.
                    Some((_, last)) if gap == Gap::None => last.push_str(&literal),
                    _ => parts.push((gap, literal)),
                }
                gap = Gap::None;
            } else if is_dot_star(sub) {
                if gap == Gap::None {
                    gap = Gap::Any;
                }
            } else if is_dot_plus(sub) {
                // `.+.+` needs two characters, which `Gap` does not count.
                if gap == Gap::NonEmpty {
                    return None;
                }
                gap = Gap::NonEmpty;
            } else {
                return None;
            }
        }
        (!parts.is_empty()).then_some(Self { parts, tail: gap })
    }

    /// Whether the whole of `value` matches. The anchored ends are checked first: that is one
    /// comparison each, where a literal between them has to be searched for. Gaps are unbounded,
    /// so taking the leftmost occurrence of each of those leaves the most room for the rest: no
    /// backtracking.
    pub(crate) fn is_match(&self, value: &str) -> bool {
        let mut rest = value;
        let mut parts = self.parts.as_slice();
        // The gap before whatever is consumed at the end: the suffix, or the end itself.
        let mut last_gap = self.tail;

        if let [(Gap::None, prefix), others @ ..] = parts {
            let Some(after) = rest.strip_prefix(prefix.as_str()) else {
                return false;
            };
            rest = after;
            parts = others;
        }
        if self.tail == Gap::None
            && let [others @ .., (gap, suffix)] = parts
        {
            let Some(before) = rest.strip_suffix(suffix.as_str()) else {
                return false;
            };
            rest = before;
            parts = others;
            last_gap = *gap;
        }
        for (gap, literal) in parts {
            if *gap == Gap::NonEmpty {
                // Give `.+` its one character before searching.
                let mut chars = rest.chars();
                if chars.next().is_none() {
                    return false;
                }
                rest = chars.as_str();
            }
            let Some((_, after)) = rest.split_once(literal.as_str()) else {
                return false;
            };
            rest = after;
        }
        match last_gap {
            Gap::None => rest.is_empty(),
            Gap::Any => true,
            Gap::NonEmpty => !rest.is_empty(),
        }
    }

    /// Heap bytes held, for the matcher cache's budget.
    pub(crate) fn heap_size(&self) -> usize {
        self.parts.capacity() * size_of::<(Gap, String)>()
            + self.parts.iter().map(|(_, l)| l.capacity()).sum::<usize>()
    }
}

/// The exact test of a whole value against a pattern.
#[derive(Debug, Clone)]
pub enum PatternTest {
    /// Literals and wildcards only: no regex is compiled, which would cost tens of
    /// microseconds and several KiB for a pattern that never runs it.
    Wildcard(WildcardPattern),
    Regex(CompiledRegex),
}

impl PatternTest {
    /// The test for `expr`, already parsed as `inner` (see [`parse_anchored_hir`]). Fails only
    /// if a regex is needed and is over the size limit.
    fn new(expr: &str, inner: &Hir) -> Result<Self, RegexError> {
        match WildcardPattern::from_hir(inner) {
            Some(wildcard) => Ok(Self::Wildcard(wildcard)),
            None => compile_regex(expr).map(Self::Regex),
        }
    }

    /// [`Self::new`] for a pattern that has not been parsed yet.
    pub(crate) fn for_pattern(expr: &str) -> Result<Self, RegexError> {
        Self::new(expr, &parse_anchored_hir(expr)?)
    }

    pub(crate) fn is_match(&self, value: &str) -> bool {
        match self {
            Self::Wildcard(wildcard) => wildcard.is_match(value),
            Self::Regex(regex) => regex.is_match(value),
        }
    }

    /// Whether "" matches, without claiming the regex's match cache for the calling thread: the
    /// first thread to match owns it, and every other thread then takes a slower path. The
    /// thread that parses may not be the one that reads.
    pub(crate) fn matches_empty(&self) -> bool {
        match self {
            Self::Wildcard(wildcard) => wildcard.is_match(""),
            Self::Regex(regex) => regex.clone().is_match(""),
        }
    }

    /// Heap bytes held, for the matcher cache's budget.
    pub(crate) fn heap_size(&self) -> usize {
        match self {
            Self::Wildcard(wildcard) => wildcard.heap_size(),
            Self::Regex(regex) => regex.heap_size(),
        }
    }
}

impl PartialEq for PatternTest {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Wildcard(a), Self::Wildcard(b)) => a == b,
            (Self::Regex(a), Self::Regex(b)) => a.as_str() == b.as_str(),
            _ => false,
        }
    }
}

impl Eq for PatternTest {}

/// Cheap prefilters `RegexMatcher::is_match` runs before the full regex.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct RegexHints {
    /// Literals the value must contain, in order, after the prefix.
    pub(crate) required_literals: Vec<String>,
    /// A literal the value must end with.
    pub(crate) suffix: Option<String>,
    /// Prefixes of which every matching value has one, when that says more than the literal
    /// prefix alone; see [`scan_prefixes`]. Only `=~` reads the index by them, so
    /// [`regex_predicate`] fills them in for it and [`regex_hints`] leaves them empty.
    pub(crate) scan_prefixes: Vec<String>,
}

/// [`regex_hints`] for a pattern that has not been parsed yet. A pattern that
/// does not parse gets no hints.
pub(crate) fn regex_hints_for_pattern(expr: &str, prefix: Option<&str>) -> RegexHints {
    parse_anchored_hir(expr)
        .map(|inner| regex_hints(&inner, prefix))
        .unwrap_or_default()
}

/// Derive the prefilter hints from `inner`, the anchor-stripped pattern.
///
/// With a `prefix`, the hints describe the remainder after it, and only when
/// `inner` starts with exactly that literal prefix; otherwise there are none.
fn regex_hints(inner: &Hir, prefix: Option<&str>) -> RegexHints {
    let Some(prefix) = prefix else {
        return hints_from(inner);
    };
    match extract_anchored_prefix_or_remainder(inner) {
        Some((actual, PrefixTail::Rest(remainder))) if actual == prefix => hints_from(&remainder),
        _ => RegexHints::default(),
    }
}

fn without_last_char(s: &str) -> &str {
    let mut chars = s.chars();
    chars.next_back();
    chars.as_str()
}

/// Prefixes that between them start every value `inner` matches, for reading only those ranges
/// of the index: `api-` and `web-` for `(api|web)-[0-9]+`, or each spelling of `(?i)api.+`.
/// Empty if there are none, or if they would not beat `prefix`, the literal prefix already
/// known.
fn scan_prefixes(inner: &Hir, prefix: Option<&str>) -> Vec<String> {
    let mut extractor = Extractor::new();
    extractor
        .limit_class(MAX_OR_VALUES)
        .limit_total(MAX_SCAN_PREFIXES);
    let seq = extractor.extract(inner);
    let Some(literals) = seq.literals() else {
        return Vec::new();
    };
    let mut prefixes: Vec<&str> = Vec::with_capacity(literals.len());
    for literal in literals {
        // The extractor may cut a long literal inside a character. An empty prefix starts
        // every value.
        match std::str::from_utf8(literal.as_bytes()) {
            Ok(literal) if !literal.is_empty() => prefixes.push(literal),
            _ => return Vec::new(),
        }
    }
    prefixes.sort_unstable();
    prefixes.dedup();

    // Where one character splits a prefix too finely, scan the shorter prefix's range instead.
    // That only widens the read, so it never loses a value.
    loop {
        let mut children: BTreeMap<&str, usize> = BTreeMap::new();
        for prefix in &prefixes {
            *children.entry(without_last_char(prefix)).or_default() += 1;
        }
        children.retain(|parent, count| !parent.is_empty() && *count > MAX_PREFIX_SPLIT);
        if children.is_empty() {
            break;
        }
        for prefix in &mut prefixes {
            let parent = without_last_char(prefix);
            if children.contains_key(parent) {
                *prefix = parent;
            }
        }
        prefixes.sort_unstable();
        prefixes.dedup();
    }

    let refines = match prefix {
        None => !prefixes.is_empty(),
        Some(prefix) => {
            (2..=MAX_PREFIX_SPLIT).contains(&prefixes.len())
                && prefixes.iter().all(|p| p.starts_with(prefix))
        }
    };
    if refines {
        prefixes.into_iter().map(str::to_string).collect()
    } else {
        Vec::new()
    }
}

fn hints_from(sre: &Hir) -> RegexHints {
    RegexHints {
        required_literals: extract_literal_sequence(sre).unwrap_or_default(),
        suffix: extract_trailing_literal_sequence(sre),
        scan_prefixes: Vec::new(),
    }
}

fn extract_contains_value(sre: &Hir) -> Option<PredicateValue> {
    let HirKind::Concat(subs) = sre.kind() else {
        return None;
    };

    if subs.len() < 3 || !is_dot_star(&subs[0]) || !is_dot_star(subs.last()?) {
        return None;
    }

    let middle = Hir::concat(Vec::from(&subs[1..subs.len() - 1]));

    if let Some(literal) = get_literal(&middle) {
        let value = PredicateValue::String(literal);
        return validate_contains_value(&value).ok().map(|_| value);
    }

    let mut values = non_empty_or_values(&middle)?;

    let value = if values.len() == 1 {
        PredicateValue::String(values.pop().unwrap())
    } else {
        PredicateValue::from(values)
    };
    validate_contains_value(&value).ok().map(|_| value)
}

fn extract_literal_sequence(sre: &Hir) -> Option<Vec<String>> {
    if let Some(literal) = get_literal(sre) {
        return Some(vec![literal]);
    }
    if is_dot_star(sre) || is_dot_plus(sre) {
        return Some(Vec::new());
    }

    let HirKind::Concat(subs) = sre.kind() else {
        return None;
    };

    let mut literals = Vec::new();
    let mut current = String::new();
    for sub in subs {
        if let Some(literal) = get_literal(sub) {
            current.push_str(&literal);
            continue;
        }
        if is_dot_star(sub) || is_dot_plus(sub) {
            if !current.is_empty() {
                literals.push(std::mem::take(&mut current));
            }
            continue;
        }
        return None;
    }
    if !current.is_empty() {
        literals.push(current);
    }
    Some(literals)
}

fn extract_trailing_literal_sequence(sre: &Hir) -> Option<String> {
    if let Some(literal) = get_literal(sre) {
        return (!literal.is_empty()).then_some(literal);
    }

    let HirKind::Concat(subs) = sre.kind() else {
        return None;
    };

    let mut suffix_parts = Vec::new();
    for sub in subs.iter().rev() {
        let Some(literal) = get_literal(sub) else {
            break;
        };
        if literal.is_empty() {
            continue;
        }
        suffix_parts.push(literal);
    }

    if suffix_parts.is_empty() {
        return None;
    }

    suffix_parts.reverse();
    Some(suffix_parts.concat())
}

#[cfg(test)]
mod test {
    use super::{RegexDecomposition, decompose_regex, parse_regex_matcher};
    use crate::labels::filters::{PredicateMatch, PredicateValue};

    #[test]
    fn test_is_dot_star() {
        fn check(s: &str, expected: bool) {
            let sre = super::build_hir(s).unwrap();
            let got = super::is_dot_star(&sre);
            assert_eq!(
                got, expected,
                "unexpected is_dot_star for s={:?}; got {:?}; want {:?}",
                s, got, expected
            );
        }

        check(".*", true);
        check(".+", false);
        check("foo.*", false);
        check(".*foo", false);
        check("foo.*bar", false);
        check(".*foo.*", false);
        check(".*foo.*bar", false);
        check(".*foo.*bar.*", false);
        check(".*foo.*bar.*baz", false);
        check(".*foo.*bar.*baz.*", false);
        check(".*foo.*bar.*baz.*qux.*", false);
        check(".*foo.*bar.*baz.*qux.*quux.*quuz.*corge.*grault", false);
        check(".*foo.*bar.*baz.*qux.*quux.*quuz.*corge.*grault.*", false);
    }

    #[test]
    fn test_is_dot_plus() {
        fn check(s: &str, expected: bool) {
            let sre = super::build_hir(s).unwrap();
            let got = super::is_dot_plus(&sre);
            assert_eq!(
                got, expected,
                "unexpected is_dot_plus for s={:?}; got {:?}; want {:?}",
                s, got, expected
            );
        }

        check(".*", false);
        check(".+", true);
        check("foo.*", false);
        check(".*foo.*bar.*baz.*qux.*quux.*quuz.*corge.*grault", false);
        check(".*foo.*bar.*baz.*qux.*quux.*quuz.*corge.*grault.*", false);
    }

    #[test]
    fn test_regex_failure() {
        let s = "a(";
        let got = super::build_hir(s);
        assert!(got.is_err());
    }

    #[test]
    fn test_decompose_regex_literals() {
        assert_eq!(
            decompose_regex("foo|bar|baz").unwrap(),
            RegexDecomposition::Literals(vec!["foo".into(), "bar".into(), "baz".into()])
        );
    }

    #[test]
    fn test_decompose_regex_numeric_alternation() {
        // Ensure patterns like "1|2" (often parsed as a char class) are
        // decomposed into literal alternatives ["1","2"].
        assert_eq!(
            decompose_regex("1|2").unwrap(),
            RegexDecomposition::Literals(vec!["1".into(), "2".into()])
        );
    }

    #[test]
    fn test_decompose_regex_single_literal() {
        assert_eq!(
            decompose_regex("prod").unwrap(),
            RegexDecomposition::Literals(vec!["prod".into()])
        );
    }

    #[test]
    fn test_decompose_regex_anchored_prefix_dotstar() {
        assert_eq!(
            decompose_regex("^prod.*").unwrap(),
            RegexDecomposition::Prefix(PredicateValue::String("prod".into()))
        );
    }

    #[test]
    fn test_decompose_regex_anchored_prefix_dotplus() {
        let got = decompose_regex("^prod.+").unwrap();
        match got {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "prod");
                // regex matches the full string; at least one char after prefix is required
                assert!(re.is_match("prodx"));
                assert!(re.is_match("prodxy"));
                assert!(!re.is_match("prod")); // .+ requires at least one char after prefix
            }
            other => panic!("unexpected decomposition: {:?}", other),
        }
    }

    #[test]
    fn test_decompose_regex_complex_returns_regex() {
        // Patterns that cannot be decomposed should return RegexDecompostion::Regex.
        // Note: `foo.*bar` is now decomposable as PrefixWithRegex(foo, .*bar)
        let got1 = decompose_regex("[a-z]+").unwrap();
        match got1 {
            RegexDecomposition::Regex(_re) => {}
            other => panic!("pattern '[a-z]+' unexpectedly decomposed: {:?}", other),
        }
        let got2 = decompose_regex(".*foo.*bar.*").unwrap();
        match got2 {
            RegexDecomposition::Regex(_re) => {}
            other => panic!(
                "pattern '.*foo.*bar.*' unexpectedly decomposed: {:?}",
                other
            ),
        }
    }

    #[test]
    fn test_decompose_regex_contains() {
        assert_eq!(
            decompose_regex(".*foo.*").unwrap(),
            RegexDecomposition::Contains(PredicateValue::String("foo".into()))
        );
        assert_eq!(
            decompose_regex("^.*foo.*$").unwrap(),
            RegexDecomposition::Contains(PredicateValue::String("foo".into()))
        );
    }

    #[test]
    fn test_decompose_regex_contains_with_captured_literal() {
        assert_eq!(
            decompose_regex(".*foo(bar)baz.*").unwrap(),
            RegexDecomposition::Contains(PredicateValue::String("foobarbaz".into()))
        );
    }

    #[test]
    fn test_decompose_regex_contains_with_literal_alternation() {
        assert_eq!(
            decompose_regex(".*(foo|bar|baz).*").unwrap(),
            RegexDecomposition::Contains(PredicateValue::from(vec![
                "foo".to_string(),
                "bar".to_string(),
                "baz".to_string(),
            ]))
        );
    }

    #[test]
    fn test_decompose_regex_contains_rejects_empty_alternation() {
        match decompose_regex(".*(foo||bar).*").unwrap() {
            RegexDecomposition::Contains(_) => {
                panic!("contains decomposition should reject empty alternatives")
            }
            RegexDecomposition::Regex(_) => {}
            other => panic!("unexpected decomposition: {other:?}"),
        }
    }

    #[test]
    fn test_parse_regex_matcher_contains() {
        use crate::labels::filters::PredicateMatch;

        let got = super::parse_regex_matcher(".*server.*", true).unwrap();
        assert_eq!(
            got,
            PredicateMatch::Contains(PredicateValue::String("server".to_string()))
        );

        let got = super::parse_regex_matcher(".*server.*", false).unwrap();
        assert_eq!(
            got,
            PredicateMatch::NotContains(PredicateValue::String("server".to_string()))
        );
    }

    #[test]
    fn test_parse_regex_matcher_contains_list() {
        let got = super::parse_regex_matcher(".*(server|client).*", true).unwrap();
        assert_eq!(
            got,
            PredicateMatch::Contains(PredicateValue::from(vec![
                "server".to_string(),
                "client".to_string(),
            ]))
        );
    }

    #[test]
    fn test_parse_regex_matcher_match_all() {
        assert_eq!(
            super::parse_regex_matcher(".*", true).unwrap(),
            PredicateMatch::MatchAll
        );
        assert_eq!(
            super::parse_regex_matcher("^.*$", true).unwrap(),
            PredicateMatch::MatchAll
        );
        assert_eq!(
            super::parse_regex_matcher(".*", false).unwrap(),
            PredicateMatch::MatchNone
        );
        assert_eq!(
            super::parse_regex_matcher("^.*$", false).unwrap(),
            PredicateMatch::MatchNone
        );
    }

    #[test]
    fn test_regex_hints_required_literals_prefixed_regex() {
        let hints = super::regex_hints_for_pattern("^server.*db.*prod$", Some("server"));
        assert_eq!(
            hints.required_literals,
            vec!["db".to_string(), "prod".to_string()]
        );
    }

    #[test]
    fn test_regex_hints_required_literals_generic_regex() {
        let hints = super::regex_hints_for_pattern(".*foo.*bar.*", None);
        assert_eq!(
            hints.required_literals,
            vec!["foo".to_string(), "bar".to_string()]
        );
    }

    #[test]
    fn test_regex_hints_suffix_prefixed_regex() {
        let suffix = super::regex_hints_for_pattern("^server.*db.*prod$", Some("server")).suffix;
        assert_eq!(suffix.as_deref(), Some("prod"));
    }

    #[test]
    fn test_regex_hints_suffix_without_prefix() {
        let suffix = super::regex_hints_for_pattern("^.*bar$", None).suffix;
        assert_eq!(suffix.as_deref(), Some("bar"));
    }

    #[test]
    fn test_regex_hints_suffix_ignores_wildcard_only_tail() {
        let suffix = super::regex_hints_for_pattern("^server.*$", Some("server")).suffix;
        assert_eq!(suffix, None);
    }

    #[test]
    fn test_decompose_regex_empty() {
        assert_eq!(
            decompose_regex("").unwrap(),
            RegexDecomposition::Literals(vec!["".into()])
        );
    }

    #[test]
    fn test_decompose_regex_prefix_with_alternation_expands_to_literals() {
        // Pattern with simple alternation (foo|bar) should expand to literals
        let got = decompose_regex("^prod(foo|bar)").unwrap();
        match got {
            RegexDecomposition::Literals(literals) => {
                assert_eq!(literals.len(), 2);
                assert!(literals.contains(&"prodfoo".to_string()));
                assert!(literals.contains(&"prodbar".to_string()));
            }
            _ => panic!("pattern ^prod(foo|bar) should expand to Literals"),
        }
    }

    #[test]
    fn test_decompose_regex_prefix_with_non_capturing_group() {
        // Non-capturing group with alternation should also expand to literals
        let got = decompose_regex("^prod(?:foo|bar)").unwrap();
        match got {
            RegexDecomposition::Literals(literals) => {
                assert_eq!(literals.len(), 2);
                assert!(literals.contains(&"prodfoo".to_string()));
                assert!(literals.contains(&"prodbar".to_string()));
            }
            _ => panic!(
                "pattern ^prod(?:foo|bar) should expand to Literals, got {:?}",
                got
            ),
        }
    }

    #[test]
    fn test_decompose_regex_prefix_with_charclass_plus() {
        let got = decompose_regex("^prod[a-z]+").unwrap();
        match got {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "prod");
                assert!(re.is_match("proda"));
                assert!(re.is_match("prodabc"));
                assert!(!re.is_match("prod"));
            }
            other => panic!("unexpected decomposition: {:?}", other),
        }
    }

    #[test]
    fn test_decompose_regex_prefix_with_trailing_literal() {
        // Pattern with alternation and trailing literal should expand to all combinations
        let got = decompose_regex("^prod(foo|bar)baz").unwrap();
        match got {
            RegexDecomposition::Literals(literals) => {
                assert_eq!(literals.len(), 2);
                assert!(literals.contains(&"prodfoobaz".to_string()));
                assert!(literals.contains(&"prodbarbaz".to_string()));
            }
            _ => panic!(
                "pattern ^prod(foo|bar)baz should expand to Literals, got {:?}",
                got
            ),
        }
    }

    #[test]
    fn test_decompose_regex_negative_cases() {
        // Patterns that are too complex for decomposition should return RegexDecomposition::Regex.
        // With Prometheus-compatible anchored matching, repetition
        // prefixes like `a{2,3}` may be treated as a fixed prefix and thus
        // decomposed. We still expect other complex constructs to return RegexDecomposition::Regex.
        let cases = vec!["\\w+", "(?=foo)bar"];
        for c in cases {
            // If the pattern fails to parse, decompose_regex should return Err.
            match super::build_hir(c) {
                Ok(_) => {
                    // The important property here is that complex patterns should
                    // not be decomposed into simpler forms; they should be
                    // returned as RegexDecomposition::Regex. Compiling the actual
                    // Regex object can fail if the pattern exceeds the compiled-size
                    // limit (e.g. `\w+`'s Unicode-aware character class) -- that is
                    // also an acceptable outcome, since the limit must be enforced
                    // consistently rather than silently bypassed.
                    match decompose_regex(c) {
                        Ok(RegexDecomposition::Regex(_)) => {}
                        Ok(other) => {
                            panic!("pattern {} unexpectedly decomposed to {:?}", c, other)
                        }
                        Err(_) => {}
                    }
                }
                Err(_) => assert!(
                    decompose_regex(c).is_err(),
                    "pattern {} should error on parse",
                    c
                ),
            }
        }
    }

    #[test]
    fn test_decompose_regex_optional_question() {
        // `ab?c` should be represented as a prefix `a` with remainder `b?c`.
        let got = decompose_regex("ab?c").unwrap();
        match got {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "a");
                // regex matches the full string including the prefix
                assert!(re.is_match("ac"));
                assert!(re.is_match("abc"));
                assert!(!re.is_match("axc"));
            }
            other => panic!("unexpected decomposition: {:?}", other),
        }
    }

    #[test]
    fn test_decompose_regex_empty_alternate() {
        assert_eq!(
            decompose_regex("c||d").unwrap(),
            RegexDecomposition::Literals(vec!["c".into(), "".into(), "d".into()])
        );
    }

    #[test]
    fn test_decompose_regex_repetition_prefix() {
        // ^a{2,3} should yield prefix "aa" and PrefixWithRegex when followed by other tokens
        let p = decompose_regex("^a{2,3}").unwrap();
        match p {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "aa");
                // regex matches full string; "aa" or "aaa" are valid
                assert!(re.is_match("aa"));
                assert!(re.is_match("aaa"));
            }
            other => panic!("unexpected decomposition: {:?}", other),
        }

        let p2 = decompose_regex("^a{2,3}b").unwrap();
        match p2 {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "aa");
                // regex matches full string; "aab" (prefix + zero optional 'a' + 'b')
                // or "aaab" (prefix + one optional 'a' + 'b')
                assert!(re.is_match("aab"));
                assert!(re.is_match("aaab"));
                assert!(!re.is_match("aa")); // missing 'b'
                assert!(!re.is_match("aaa")); // missing 'b'
            }
            other => panic!("unexpected decomposition: {:?}", other),
        }
    }

    #[test]
    fn test_oversized_repetition_prefix_falls_back_to_limited_compilation() {
        // Decomposition must not expand this compact syntax into a multi-gigabyte
        // prefix. The normal compiler rejects it under its configured size limit.
        assert!(decompose_regex("^(abcde){900000000}").is_err());
        assert!(parse_regex_matcher("a{999999999}", true).is_err());
    }

    #[test]
    fn test_decompose_regex_optional_after_multiple_literals() {
        // Pattern: `abc?d` -> prefix `ab`, remainder `c?d`
        let got = decompose_regex("abc?d").unwrap();
        match got {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "ab");
                // regex matches full string including prefix
                assert!(re.is_match("abcd"));
                assert!(re.is_match("abd"));
                assert!(!re.is_match("abacd"));
                assert!(!re.is_match("abad"));
            }
            other => panic!("unexpected decomposition for 'abc?d': {:?}", other),
        }
    }

    #[test]
    fn test_decompose_regex_multiple_optionals() {
        // Pattern: `abc?d?e` -> prefix `ab`, remainder `c?d?e`
        let got = decompose_regex("abc?d?e").unwrap();
        match got {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "ab");
                // regex matches full string including prefix
                assert!(re.is_match("abcde"));
                assert!(re.is_match("abde"));
                assert!(re.is_match("abce"));
                assert!(re.is_match("abe"));
                assert!(!re.is_match("abcd")); // missing 'e'
                assert!(!re.is_match("ababc")); // wrong pattern
            }
            other => panic!("unexpected decomposition for 'abc?d?e': {:?}", other),
        }
    }

    #[test]
    fn test_decompose_regex_optional_with_trailing_literal() {
        // Pattern: `abcd?ef` -> prefix `abc`, remainder `d?ef`
        let got = decompose_regex("abcd?ef").unwrap();
        match got {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "abc");
                // regex matches full string including prefix
                assert!(re.is_match("abcdef"));
                assert!(re.is_match("abcef"));
                assert!(!re.is_match("abce")); // missing 'f'
                assert!(!re.is_match("abcdf")); // missing 'e'
            }
            other => panic!("unexpected decomposition for 'abcd?ef': {:?}", other),
        }
    }

    #[test]
    fn test_decompose_regex_no_leading_literals() {
        // Pattern: `a?bc` -> no fixed prefix, should fall through and not decompose to PrefixWithRegex
        // (but might match as literals if `a?bc` can be enumerated)
        let got = decompose_regex("a?bc").unwrap();
        // Since `a?bc` is not anchored and starts with optional, it shouldn't decompose to PrefixWithRegex
        // It might return None or Literals depending on enumeration; we just verify it's not a bad decomposition.
        match got {
            RegexDecomposition::PrefixWithRegex(_, _) => {
                panic!("unexpected PrefixWithRegex for 'a?bc' (no leading fixed prefix)")
            }
            _ => {
                // Ok: either None, Literals, or Prefix is acceptable
            }
        }
    }

    #[test]
    fn test_decompose_regex_prefix_dotstar_suffix() {
        // Pattern: `^foo.*bar$` -> prefix `foo`, remainder `.*bar`
        let got = decompose_regex("^foo.*bar$").unwrap();
        match got {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "foo");
                // regex matches full string including prefix
                assert!(re.is_match("foobar"));
                assert!(re.is_match("fooxbar"));
                assert!(re.is_match("fooxybar"));
                assert!(!re.is_match("foobaz"));
            }
            other => panic!("unexpected decomposition for '^foo.*bar$': {:?}", other),
        }
    }

    #[test]
    fn test_decompose_regex_prefix_dotplus_suffix() {
        // Pattern: `^foo.+bar$` -> prefix `foo`, remainder `.+bar`
        let got = decompose_regex("^foo.+bar$").unwrap();
        match got {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "foo");
                // regex matches full string including prefix
                assert!(re.is_match("fooxbar"));
                assert!(re.is_match("fooxybar"));
                assert!(!re.is_match("foobar")); // .+ requires at least one char between prefix and "bar"
                assert!(!re.is_match("foobaz"));
            }
            other => panic!("unexpected decomposition for '^foo.+bar$': {:?}", other),
        }
    }

    #[test]
    fn test_decompose_regex_prefix_dotstar_complex_suffix() {
        // Pattern: `^prod.*[0-9]+$` -> prefix `prod`, remainder `.*[0-9]+`
        let got = decompose_regex("^prod.*[0-9]+$").unwrap();
        match got {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "prod");
                // regex matches full string including prefix
                assert!(re.is_match("prod123"));
                assert!(re.is_match("prodx123"));
                assert!(re.is_match("prodxyz789"));
                assert!(!re.is_match("prodx"));
                assert!(!re.is_match("prodxyz"));
            }
            other => panic!("unexpected decomposition for '^prod.*[0-9]+$': {:?}", other),
        }
    }

    #[test]
    fn test_decompose_regex_multichar_prefix_wildcard_suffix() {
        // Pattern: `^production.+metrics$` -> prefix `production`, remainder `.+metrics`
        let got = decompose_regex("^production.+metrics$").unwrap();
        match got {
            RegexDecomposition::PrefixWithRegex(pref, re) => {
                assert_eq!(pref, "production");
                // regex matches full string including prefix
                assert!(re.is_match("productionxmetrics"));
                assert!(re.is_match("production_metrics"));
                assert!(!re.is_match("productionmetrics")); // .+ requires at least one char
            }
            other => panic!(
                "unexpected decomposition for 'production.+metrics': {:?}",
                other
            ),
        }
    }

    #[test]
    fn test_parse_regex_matcher_charclass_node12() {
        use crate::labels::filters::{PredicateMatch, PredicateValue};

        let got = super::parse_regex_matcher("node[12]", true).unwrap();

        let expected = PredicateMatch::Equal(PredicateValue::from(vec![
            "node1".to_string(),
            "node2".to_string(),
        ]));

        assert_eq!(got, expected);
    }

    #[test]
    fn test_decompose_regex_prefix_wildcard_only() {
        // Pattern: `^server.*$` -> prefix `server` (wildcard only, no suffix)
        // When the remainder is just .* or .+, it's optimized to Prefix
        let got = decompose_regex("^server.*$").unwrap();
        match got {
            RegexDecomposition::Prefix(PredicateValue::String(pref)) => {
                assert_eq!(pref, "server");
            }
            other => panic!("unexpected decomposition for '^server.*$': {:?}", other),
        }
    }

    #[test]
    fn test_decompose_regex_multi_node_prefix() {
        // Pattern where the literal prefix is split across multiple HIR nodes,
        // e.g., a capture in the middle: `^pro(d)uction.*$` -> prefix `production`.
        let got = decompose_regex("^pro(d)uction.*$").unwrap();
        match got {
            RegexDecomposition::Prefix(PredicateValue::String(pref)) => {
                assert_eq!(pref, "production");
            }
            other => panic!(
                "unexpected decomposition for '^pro(d)uction.*$': {:?}",
                other
            ),
        }
    }

    #[test]
    fn test_decompose_regex_prefix_alternation_to_prefix_list() {
        assert_eq!(
            decompose_regex("(A|B|C).*").unwrap(),
            RegexDecomposition::Prefix(PredicateValue::from(vec![
                "A".to_string(),
                "B".to_string(),
                "C".to_string(),
            ]))
        );
    }

    #[test]
    fn test_parse_regex_matcher_prefix_alternation() {
        let got = super::parse_regex_matcher("(A|B|C).+", true).unwrap();
        match got {
            PredicateMatch::RegexEqual(re) => {
                assert!(re.is_match("A1"));
                assert!(re.is_match("B1"));
                assert!(!re.is_match("A"));
            }
            other => panic!("expected full regex for .+ suffix, got {other:?}"),
        }

        let got = super::parse_regex_matcher("(A|B|C).*", true).unwrap();
        assert_eq!(
            got,
            PredicateMatch::StartsWith(PredicateValue::from(vec![
                "A".to_string(),
                "B".to_string(),
                "C".to_string(),
            ]))
        );
    }

    #[test]
    fn test_decompose_regex_prefix_alternation_rejects_empty_prefixes() {
        match decompose_regex("(A||B).*").unwrap() {
            RegexDecomposition::Prefix(_) => {
                panic!("prefix decomposition should reject empty alternatives")
            }
            RegexDecomposition::Regex(_) => {}
            other => panic!("unexpected decomposition: {other:?}"),
        }
    }

    #[test]
    fn test_scan_prefixes() {
        let prefixes = |pattern: &str| match parse_regex_matcher(pattern, true).unwrap() {
            PredicateMatch::RegexEqual(matcher) => matcher.prefixes().to_vec(),
            other => panic!("{pattern} should stay a regex: {other:?}"),
        };
        for (pattern, expected) in [
            ("(api|web)-[0-9]+", &["api-", "web-"][..]),
            ("(api|web)-.+", &["api-", "web-"]),
            ("api-.+|web[0-9]+", &["api-", "web"]),
            ("api-0[1-3]-.+", &["api-01-", "api-02-", "api-03-"]),
            ("(?i)ab.+", &["AB", "Ab", "aB", "ab"]),
            ("(é|ab)+", &["ab", "é"]),
            // One known prefix, and nothing worth splitting it by.
            ("api-.+", &["api-"]),
            ("api-[0-9a-f]+", &["api-"]),
            ("api-[0-3][0-9]+", &["api-0", "api-1", "api-2", "api-3"]),
            ("api-[0-3][0-3].+", &["api-"]),
            ("(api|web)-[0-9a-f]+-x.+", &["api-", "web-"]),
            // A class at the start has no shorter prefix to fall back to.
            ("[0-4]+x", &["0", "1", "2", "3", "4"]),
            // Some match starts with anything.
            (".*foo", &[]),
            ("[a-z]+foo", &[]),
            ("(api|.+x)-[0-9]+", &[]),
            ("(api)?[^x]", &[]),
        ] {
            assert_eq!(prefixes(pattern), expected, "{pattern}");
        }
        // `!~` reads no ranges, so it does not carry any.
        match parse_regex_matcher("(api|web)-[0-9]+", false).unwrap() {
            PredicateMatch::RegexNotEqual(matcher) => assert!(matcher.prefixes().is_empty()),
            other => panic!("should stay a regex: {other:?}"),
        }
        // Too many to look up one by one.
        let many: Vec<String> = (0..500).map(|i| format!("{i:03}")).collect();
        assert!(prefixes(&format!("({})x+", many.join("|"))).len() <= super::MAX_SCAN_PREFIXES);
    }

    /// `pattern` as a wildcard pattern, if it is one.
    fn wildcard(pattern: &str) -> Option<super::WildcardPattern> {
        super::WildcardPattern::from_hir(&super::parse_anchored_hir(pattern).unwrap())
    }

    /// Every string of up to `max` of `tokens`, the empty one first.
    fn sequences(tokens: &[&str], max: usize) -> Vec<String> {
        let mut all = vec![String::new()];
        let mut from = 0;
        for _ in 0..max {
            let to = all.len();
            for i in from..to {
                for token in tokens {
                    all.push(format!("{}{token}", all[i]));
                }
            }
            from = to;
        }
        all
    }

    #[test]
    fn test_wildcard_pattern_shapes() {
        for pattern in [
            ".*foo",
            ".+foo",
            "foo.+",
            "foo.*bar",
            "^.+foo.+$",
            ".*a.*b.*",
            ".*.+foo",
            "f(o)o.+",
            r".*\.com",
        ] {
            assert!(wildcard(pattern).is_some(), "{pattern}");
        }
        for pattern in [
            ".*",
            ".+",
            ".+.+foo",
            ".*foo.",
            ".*fo?o",
            "(?i).*foo",
            ".*[0-9]",
            ".*(a|bc)",
            r".*\bfoo",
            "[^a]*foo",
        ] {
            assert!(wildcard(pattern).is_none(), "{pattern}");
        }
    }

    /// Every short pattern of literals and wildcards against every short value: overlapping and
    /// repeated literals, multi-byte characters and newlines included.
    #[test]
    fn test_wildcard_pattern_agrees_with_regex() {
        let values = sequences(&["a", "b", "é", "\n"], 4);
        let mut wildcards = 0;
        for pattern in sequences(&["a", "ab", "é", ".*", ".+", "(b)"], 4) {
            let Some(wildcard) = wildcard(&pattern) else {
                continue;
            };
            wildcards += 1;
            let regex = super::compile_regex(&pattern).unwrap();
            for value in &values {
                assert_eq!(
                    wildcard.is_match(value),
                    regex.is_match(value),
                    "{pattern:?} on {value:?}"
                );
            }
        }
        assert!(wildcards > 1000, "only {wildcards} patterns were wildcards");
    }

    /// Every decomposition must accept exactly what the whole pattern accepts
    /// when compiled by `compile_regex`, without decomposition.
    #[test]
    fn test_decomposition_agrees_with_direct_regex() {
        let patterns = [
            // Remainders with escaped metacharacters or grouped alternations.
            r"^foo.+a\.b",
            r"^foo.+a\.b(x|y)",
            r"^foo.+a\+b$",
            r"^foo.+(?:a|bc)",
            r"^a{2,3}x\.y",
            r"^a{2,3}(?:x|yz)",
            r"^x(?:a|b)c.+d",
            r"^foo.+(?i)bar",
            // A repeat directly inside a repeat, once the group around it is parsed away.
            r"^foo.(?:a+)?",
            r"^a{2}(?:x+)?y",
            // Negated and empty classes are not `.`.
            r"^prod[^a]*",
            r"^prod[^\n]*",
            r"^prod[^a-m]*",
            r"^prod.*[^0]*",
            r"^prod[^\x00-\x{10FFFF}]*",
            r".*[^a]*foo.*",
            // `.` matches newlines, as in the compiled regex.
            r"^prod.*",
            r"^prod.+",
            r"prod(?s:.)*",
            r".*foo.*",
            r".*(foo|bar).*",
            // Shapes already covered by the structural tests above.
            r"^foo.*bar$",
            r"^prod.*[0-9]+$",
            r"(A|B|C).*",
            r"(A|B|C).+",
            r"node[12]",
            r"ab?c",
            r"abc?d?e",
            r"^server.*db.*prod$",
            r"foo|bar|baz",
            r"a\.b",
            r"foo\$",
            // Exact repetitions and capture-split literals have no tail.
            r"a{2}",
            r"^a{2}$",
            r"x{3}",
            r"(?:ab){2}",
            r"a{2}b",
            r"a{2,}",
            r"(foo)(bar)",
            r"foo(bar)",
            r"(foo)bar",
            r"^pro(d)uction$",
            r"(foo)(bar).*",
            // Go-style braces that are not a repeat are literals.
            r"abc{def}",
            r"x{,2}",
            r"a{}",
            r"{",
            r"^foo.+{bar}$",
            r"node{1,2}x{y}",
            r".*{a}.*",
        ];
        let values = [
            "prod",
            "proda",
            "prodb",
            "prodn",
            "prod\nx",
            "prod0",
            "prodx123",
            "fooXaZb",
            "fooXa.b",
            "fooXaZbx",
            "fooXa.bx",
            "fooXbc",
            "fooXa",
            "fooXaab",
            "fooXa+b",
            "aaxZy",
            "aax.y",
            "aaax.y",
            "aayz",
            "aaayz",
            "xacZd",
            "xbcZd",
            "fooXBAR",
            "foobar",
            "fooxbar",
            "Xfoo",
            "a\nfoo\nb",
            "A",
            "A1",
            "B\n",
            "node1",
            "node3",
            "ac",
            "abc",
            "abde",
            "serverXdbYprod",
            "baz",
            "a.b",
            "aXb",
            "foo$",
            "a",
            "aa",
            "aaa",
            "aab",
            "aabx",
            "xxx",
            "xxxx",
            "abab",
            "ababx",
            "foobarbaz",
            "foobarx",
            "production",
            "productionx",
            "abc{def}",
            "abcdef",
            "x{,2}",
            "xx",
            "a{}",
            "{",
            "fooX{bar}",
            "foo{bar}",
            "nodex{y}",
            "nodeex{y}",
            "nodeeex{y}",
            "Q{a}Q",
            "fooX",
            "aay",
        ];

        for pattern in patterns {
            let direct = super::compile_regex(pattern)
                .unwrap_or_else(|e| panic!("reference regex {pattern:?} failed: {e}"));
            let equal = parse_regex_matcher(pattern, true).unwrap();
            let not_equal = parse_regex_matcher(pattern, false).unwrap();
            for value in values {
                let want = direct.is_match(value);
                assert_eq!(
                    equal.matches(value),
                    want,
                    "{pattern:?} =~ {value:?}: decomposed as {equal:?}"
                );
                assert_eq!(
                    not_equal.matches(value),
                    !want,
                    "{pattern:?} !~ {value:?}: decomposed as {not_equal:?}"
                );
            }
        }
    }

    #[test]
    fn test_negated_class_is_not_a_wildcard() {
        for pattern in [r"^prod[^a]*", r"^prod[^\n]*", r"^prod[^\x00-\x{10FFFF}]*"] {
            assert!(
                !matches!(
                    decompose_regex(pattern).unwrap(),
                    RegexDecomposition::Prefix(_)
                ),
                "{pattern:?} must not decompose to a bare prefix"
            );
        }
        assert!(!super::is_dot_star(&super::build_hir("[^a]*").unwrap()));
        assert!(!super::is_dot_plus(&super::build_hir("[^\\n]+").unwrap()));
    }

    #[test]
    fn test_dotall_dot_is_a_wildcard() {
        assert!(super::is_dot_star(&super::build_hir("(?s:.)*").unwrap()));
        assert_eq!(
            decompose_regex("^prod(?s:.)*").unwrap(),
            RegexDecomposition::Prefix(PredicateValue::String("prod".into()))
        );
    }

    #[test]
    fn test_prefix_remainder_keeps_escapes_and_grouping() {
        let RegexDecomposition::PrefixWithRegex(prefix, re) =
            decompose_regex(r"^foo.+a\.b(x|y)").unwrap()
        else {
            panic!("expected PrefixWithRegex");
        };
        assert_eq!(prefix, "foo");
        assert!(re.is_match("fooXa.bx"));
        assert!(!re.is_match("fooXaZbx"));

        let RegexDecomposition::PrefixWithRegex(prefix, re) =
            decompose_regex(r"^foo.+(?:a|bc)").unwrap()
        else {
            panic!("expected PrefixWithRegex");
        };
        assert_eq!(prefix, "foo");
        assert!(re.is_match("fooXbc"));
        assert!(!re.is_match("bc"));
    }

    #[test]
    fn test_decompose_regex_exact_patterns_are_literals() {
        for (pattern, literal) in [
            ("a{2}", "aa"),
            ("^x{3}$", "xxx"),
            ("(?:ab){2}", "abab"),
            ("(foo)(bar)", "foobar"),
            ("foo(bar)", "foobar"),
            ("^pro(d)uction$", "production"),
        ] {
            assert_eq!(
                decompose_regex(pattern).unwrap(),
                RegexDecomposition::Literals(vec![literal.into()]),
                "{pattern:?}"
            );
        }
        // A trailing `.*` still makes it a prefix.
        assert_eq!(
            decompose_regex("(foo)(bar).*").unwrap(),
            RegexDecomposition::Prefix(PredicateValue::String("foobar".into()))
        );
    }

    #[test]
    fn test_parse_regex_matcher_accepts_go_style_literal_braces() {
        assert_eq!(
            parse_regex_matcher("abc{def}", true).unwrap(),
            PredicateMatch::Equal(PredicateValue::String("abc{def}".into()))
        );
        assert_eq!(
            parse_regex_matcher(".*{a}.*", true).unwrap(),
            PredicateMatch::Contains(PredicateValue::String("{a}".into()))
        );
        // A valid repeat next to literal braces keeps its meaning.
        let PredicateMatch::RegexEqual(matcher) =
            parse_regex_matcher("node{1,2}x{y}", true).unwrap()
        else {
            panic!("expected a regex matcher");
        };
        assert!(matcher.is_match("nodeex{y}"));
        assert!(!matcher.is_match("nodeeex{y}"));
        // Patterns that are invalid for another reason still fail.
        assert!(parse_regex_matcher("a{b}(", true).is_err());
    }

    #[test]
    fn cached_matchers_equal_freshly_decomposed_ones() {
        // Literal, list, prefix, contains, prefix + regex, plain regex, and an invalid pattern,
        // each through the cache three times for both operators. The matcher caches admit a
        // pattern on its second sighting, so on a cold cache the first request only records
        // it, the second stores it, and the third is a hit; a warm one hits sooner.
        for pattern in [
            "api",
            "prod|staging|dev",
            "api.*",
            ".*server.*",
            "api-[0-9]+",
            "^host-(a|b)[0-9]{2}$",
            "a{999999999}",
        ] {
            for is_equal in [true, false] {
                let fresh = super::decompose_matcher(pattern, is_equal);
                for _ in 0..3 {
                    let cached = parse_regex_matcher(pattern, is_equal);
                    match (&fresh, &cached) {
                        (Ok(f), Ok(c)) => assert_eq!(f, c, "{pattern} {is_equal}"),
                        (Err(_), Err(_)) => {}
                        _ => panic!("{pattern} {is_equal}: {fresh:?} vs {cached:?}"),
                    }
                }
            }
        }
    }

    fn or_values(pattern: &str) -> Option<Vec<String>> {
        super::get_or_values(&super::build_hir(pattern).unwrap())
    }

    #[test]
    fn test_or_values_concat_product_order_and_budget() {
        assert_eq!(
            or_values("[ab][cd]").unwrap(),
            ["ac", "ad", "bc", "bd"].map(String::from)
        );
        assert_eq!(
            or_values("x[ab]y(c|d)z").unwrap(),
            ["xaycz", "xaydz", "xbycz", "xbydz"].map(String::from)
        );
        // 2^4 = 16 is within the budget, 2^5 is not.
        assert_eq!(or_values(&"[ab]".repeat(4)).unwrap().len(), 16);
        assert_eq!(or_values(&"[ab]".repeat(5)), None);
        // A class that matches nothing yields no values to look up, so the pattern is not
        // turned into a (vacuous) literal list; it stays a regex that matches nothing.
        let empty_class = r"[ab][^\x00-\x{10FFFF}]";
        assert!(!matches!(or_values(empty_class), Some(values) if !values.is_empty()));
        assert!(!matches!(
            decompose_regex(empty_class).unwrap(),
            RegexDecomposition::Literals(_)
        ));
    }

    #[test]
    fn test_or_values_alternation_budget_is_per_built_branch() {
        // Literal branches are not capped: a long list stays a list of lookups.
        let words: Vec<String> = (0..40).map(|i| format!("host{i}")).collect();
        assert_eq!(or_values(&words.join("|")).unwrap(), words);
        // Earlier literal branches no longer count against a later non-literal one.
        let pattern = format!("{}|x[yz]", words.join("|"));
        assert_eq!(or_values(&pattern).unwrap().len(), 42);
        // A branch that has to be built is held to the budget.
        assert_eq!(or_values(&format!("a|{}", "[ab]".repeat(5))), None);
    }

    /// LABELS-01: decomposing a long flat concatenation used to recurse once per term and
    /// clone the remaining terms at every level -- quadratic work, and a stack overflow at a
    /// few thousand terms (16 KB of pattern). A stack overflow aborts the whole test binary,
    /// so the patterns run in a child process and the parent checks that it exited normally.
    #[test]
    fn test_long_flat_concat_decomposes_without_deep_recursion() {
        const CHILD: &str = "VALKEY_TS_TEST_LONG_CONCAT_CHILD";
        const NAME: &str = "test_long_flat_concat_decomposes_without_deep_recursion";

        if std::env::var_os(CHILD).is_some() {
            let terms = 8192;
            let classes = "[ab]".repeat(terms);
            let captures = "(a)".repeat(terms);
            let mixed = "a[bc]".repeat(terms / 2);
            for pattern in [
                // Plain product: gives up after five terms, then the regex compiler's size
                // limit rejects the pattern.
                classes.clone(),
                // Leading literal: reaches decomposition through the prefix remainder.
                format!("x{classes}"),
                // Contains: reaches it through the middle of `.*…*.`.
                format!(".*{classes}.*"),
                // Prefix: through the part before a trailing `.*`.
                format!("{classes}.*"),
                // One value per term: the product never grows, every term is visited.
                captures,
                mixed,
            ] {
                for is_equal in [true, false] {
                    // Accepting or rejecting is not the point; returning is.
                    let _ = parse_regex_matcher(&pattern, is_equal);
                }
            }
            return;
        }

        let module = module_path!();
        let test = format!(
            "{}::{NAME}",
            module.split_once("::").map_or(module, |(_, m)| m)
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([test.as_str(), "--exact", "--test-threads=1", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .expect("spawn the test binary");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "child exited with {:?}\nstdout:\n{stdout}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        // Guard against a filter that matched nothing and "passed" vacuously.
        assert!(stdout.contains("1 passed"), "child ran no test:\n{stdout}");
    }

    /// LABELS-13: degenerate patterns are recognized on the parsed tree, so every spelling of
    /// `.*` becomes MatchAll / MatchNone and every spelling of `.+` is flagged, not only the
    /// exact texts `.*` and `.+`.
    #[test]
    fn test_degenerate_patterns_are_recognized_in_any_spelling() {
        for pattern in [
            ".*", "^.*$", "(.*)", "(?:.*)", ".*.*", "(?s:.*)", ".*|foo", "^(.*)$",
        ] {
            assert_eq!(
                parse_regex_matcher(pattern, true).unwrap(),
                PredicateMatch::MatchAll,
                "{pattern}"
            );
            assert_eq!(
                parse_regex_matcher(pattern, false).unwrap(),
                PredicateMatch::MatchNone,
                "{pattern}"
            );
        }
        for pattern in ["", "a.*", ".*a", ".+", "(?-s:.*)", "[^a]*", "("] {
            assert_ne!(
                parse_regex_matcher(pattern, true).ok(),
                Some(PredicateMatch::MatchAll),
                "{pattern}"
            );
        }

        let values = ["", "a", "abc", "\n", "x\ny"];
        for (pattern, any_non_empty) in [
            (".+", true),
            ("^.+$", true),
            ("(.+)", true),
            (".+.*", true),
            (".*.+", true),
            (".+.+", false), // needs two characters
            ("a.+", false),
            (".+a", false),
            (".?", false),
            ("(?-s:.+)", false), // `.` without newlines is not every character
        ] {
            for is_equal in [true, false] {
                let matcher = parse_regex_matcher(pattern, is_equal).unwrap();
                // `.+` and its spellings parse to the presence checks; the rest stay regexes.
                match (&matcher, any_non_empty, is_equal) {
                    (PredicateMatch::HasLabel, true, true)
                    | (PredicateMatch::LacksLabel, true, false) => {}
                    (PredicateMatch::RegexEqual(_), false, true)
                    | (PredicateMatch::RegexNotEqual(_), false, false) => {}
                    _ => panic!("{pattern} (is_equal: {is_equal}): {matcher:?}"),
                }
                // The shortcut must agree with the compiled regex on every value.
                let direct = super::compile_regex(pattern).unwrap();
                for v in values {
                    assert_eq!(
                        matcher.matches(v),
                        direct.is_match(v) == is_equal,
                        "{pattern} on {v:?}"
                    );
                }
            }
        }
    }
}
