//! Label-matcher regexes, compiled the way Prometheus compiles them.
//!
//! Prometheus matches a label value against a regex with Go's `regexp` package (RE2 syntax),
//! fully anchored and with `.` matching a newline (`^(?s:pattern)$`). The `regex` crate is close
//! to RE2 but not identical, so a user's pattern is first rewritten into the Rust pattern that
//! means what Go would make of it ([`go_to_rust_syntax`]), then held to Go's repeat-count rules
//! ([`check_repeat_counts`]), then compiled. The differences that change what a pattern
//! *matches*, rather than only whether it parses, are:
//!
//! - `\d`, `\s`, `\w` and `\b` are ASCII in Go and Unicode in Rust. `\d+` must not match `٣٤`.
//!   Being ASCII also keeps them small: Unicode `\w+` alone is over 16 KiB of compiled program.
//! - Inside a bracket class, Go treats `[`, `&&`, `~~` and `--` as ordinary characters, where
//!   Rust reads nested classes and set operations.
//! - A `{` that does not start a valid repeat (`abc{def}`, `x{,2}`, `a{01}`) is a literal in Go
//!   and a syntax error in Rust.
//! - `\Q…\E` quotes a literal in Go; Rust has no such syntax.
//! - `\<` and `\>` are the characters in Go and word boundaries in Rust, and Go spells a
//!   negated Unicode class `\p{^Greek}` too.
//!
//! Syntax Go rejects is rejected, except that `\p{...}` takes every property name Rust knows.
//! `tools/go_regex` checks both directions against Go.

use crate::labels::regex_cache::{
    HeapSize, REGEX_CACHE_CAPACITY, REGEX_CACHE_MAX_BYTES, REGEX_CACHE_MAX_PATTERN_LEN, RegexCache,
};
use regex_automata::MatchKind;
use regex_automata::meta;
use regex_automata::util::syntax;
use regex_syntax::ast::{self, Ast, RepetitionKind, RepetitionRange};
use regex_syntax::hir::Hir;
use regex_syntax::hir::translate::TranslatorBuilder;
use std::fmt::{self, Display, Formatter};
use std::sync::{Arc, LazyLock};

/// The approximate size limit, in bytes, of a compiled matcher regex. Go has no equivalent
/// limit, only the repeat-count rule below, so this is where the two can still differ: it
/// admits every counted repeat Go allows over `.`, ASCII and bracket classes (`.{1,1000}` needs
/// about 1 MiB), and rejects long repeats of the big Unicode classes (`\pL{1000}` would need
/// 128 MiB and 200 ms to compile).
const REGEX_SIZE_LIMIT: usize = 4 << 20;
/// The approximate size limit, in bytes, of the cache used by the lazy DFA at match time (the
/// `regex` crate's default). The cache only grows as matching visits new states, so a small
/// pattern stays small. It used to be 16 KiB, which costs nothing on small patterns but sends
/// the larger ones [`REGEX_SIZE_LIMIT`] admits to a slower engine: `.{1,1000}` and
/// `(?:/[^/]{1,255}){1,8}` measured 10-20x slower per value.
const DFA_SIZE_LIMIT: usize = 2 << 20;
/// Go's limit on a counted repeat (`{n}`, `{n,}`, `{n,m}`), and on the product of the counts
/// of repeats nested inside one another.
const MAX_REPEAT_COUNT: u64 = 1000;

/// Why a matcher regex was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RegexError {
    /// Not accepted; the message says why.
    Syntax(String),
    /// Valid, but its compiled form is over [`REGEX_SIZE_LIMIT`].
    TooLarge,
}

impl Display for RegexError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            RegexError::Syntax(reason) => f.write_str(reason),
            RegexError::TooLarge => write!(
                f,
                "too large to compile (the limit is {} MiB of compiled program)",
                REGEX_SIZE_LIMIT >> 20
            ),
        }
    }
}

impl From<meta::BuildError> for RegexError {
    /// As `regex::Regex` maps its builder's errors: over a size limit is "too large", a syntax
    /// error is reported as the parser's.
    fn from(err: meta::BuildError) -> Self {
        if err.size_limit().is_some() {
            return RegexError::TooLarge;
        }
        match err.syntax_error() {
            Some(syntax) => RegexError::Syntax(syntax.to_string()),
            None => RegexError::Syntax(err.to_string()),
        }
    }
}

/// A compiled label-matcher regex: the engine `regex::Regex` wraps (`regex_automata`'s meta
/// regex), built with the settings `regex` 1.x uses. Only this layer reports its heap size,
/// which the caches charge against their byte budgets (see `regex_cache`). A clone costs what a
/// `regex::Regex` clone does: it shares the program and gets its own, empty match-cache pool.
#[derive(Clone, Debug)]
pub(crate) struct CompiledRegex {
    regex: meta::Regex,
    /// The anchored source it was compiled from.
    source: Arc<str>,
}

impl CompiledRegex {
    pub(crate) fn is_match(&self, haystack: &str) -> bool {
        self.regex.is_match(haystack)
    }

    /// The anchored source it was compiled from.
    pub(crate) fn as_str(&self) -> &str {
        &self.source
    }

    /// Compile `anchored`, a Rust-syntax pattern, with `.` matching a newline and the module's
    /// limits. `regex::RegexBuilder` makes the same meta regex: its `size_limit` is the NFA
    /// limit and its `dfa_size_limit` the lazy DFA's cache capacity.
    fn build(anchored: &str) -> Result<Self, RegexError> {
        let regex = meta::Builder::new()
            .configure(
                meta::Config::new()
                    .match_kind(MatchKind::LeftmostFirst)
                    .utf8_empty(true)
                    .nfa_size_limit(Some(REGEX_SIZE_LIMIT))
                    .hybrid_cache_capacity(DFA_SIZE_LIMIT),
            )
            .syntax(syntax::Config::new().dot_matches_new_line(true))
            .build(anchored)?;
        Ok(Self {
            regex,
            source: anchored.into(),
        })
    }
}

impl HeapSize for CompiledRegex {
    /// The compiled program, as the engine reports it, and the source. Match caches belong to
    /// the clones that run matches, not to the copy a cache stores.
    fn heap_size(&self) -> usize {
        self.regex.memory_usage() + self.source.len()
    }
}

/// Compile a user's matcher pattern (Go syntax), anchored at both ends, through the
/// process-wide cache of compiled matchers. Callers must only call `is_match` on the result
/// (see `regex_cache`).
pub(crate) fn compile_matcher(pattern: &str) -> Result<CompiledRegex, RegexError> {
    let rust = go_to_rust_syntax(pattern)?;
    parse_ast(&rust)?;
    let anchored = format!("^(?:{rust})$");
    COMPILED_MATCHERS.get_or_compile(&anchored, CompiledRegex::build)
}

/// Parse a user's matcher pattern (Go syntax) into the tree [`compile_matcher`] compiles, for
/// decomposition. It accepts and rejects exactly the patterns `compile_matcher` does, apart from
/// the size limit, which only compiling can tell, and patterns that only the anchoring group nests
/// past the parser's limit.
pub(crate) fn parse_matcher_hir(pattern: &str) -> Result<Hir, RegexError> {
    let rust = go_to_rust_syntax(pattern)?;
    let ast = parse_ast(&rust)?;
    TranslatorBuilder::new()
        .dot_matches_new_line(true)
        .build()
        .translate(&rust, &ast)
        .map_err(|err| RegexError::Syntax(err.kind().to_string()))
}

/// Label-matcher regexes compiled so far, keyed by their anchored Rust-syntax source: see
/// `regex_cache`. Keying on the translated source, not the user's Go pattern, keeps the two
/// syntaxes from sharing a key (`\d` means different things in each).
static COMPILED_MATCHERS: LazyLock<RegexCache> = LazyLock::new(|| {
    RegexCache::new(
        REGEX_CACHE_CAPACITY,
        REGEX_CACHE_MAX_PATTERN_LEN,
        REGEX_CACHE_MAX_BYTES,
    )
});

/// Parse the (already translated) pattern and apply Go's repeat-count rule.
fn parse_ast(rust: &str) -> Result<Ast, RegexError> {
    let ast = ast::parse::Parser::new()
        .parse(rust)
        .map_err(|err| RegexError::Syntax(err.kind().to_string()))?;
    check_repeat_counts(rust, &ast)?;
    Ok(ast)
}

/// Go rejects a counted repeat over 1000, and a repeat whose count, multiplied by the counts of
/// the repeats inside it, exceeds 1000 along any path: `(a{10}){100}` is accepted and
/// `(a{10}){101}` is not, while `*`, `+` and `?` count as 1 (`(a{1000})*` is accepted). The
/// error names the repeat that went over, as Go's does. Returns the largest product inside
/// `ast`.
fn check_repeat_counts(pattern: &str, ast: &Ast) -> Result<u64, RegexError> {
    Ok(match ast {
        Ast::Repetition(rep) => {
            // Go rejects a repeat applied directly to a repeat (`a**`, `a{2}{3}`); Rust
            // accepts it. A lazy repeat (`a*?`) is one operator in both.
            if let Ast::Repetition(inner) = rep.ast.as_ref() {
                let op = &pattern[inner.op.span.start.offset..rep.op.span.end.offset];
                return Err(RegexError::Syntax(format!(
                    "invalid nested repetition operator: `{op}`"
                )));
            }
            let inner = check_repeat_counts(pattern, &rep.ast)?;
            let count = match &rep.op.kind {
                RepetitionKind::ZeroOrOne
                | RepetitionKind::ZeroOrMore
                | RepetitionKind::OneOrMore => 1,
                RepetitionKind::Range(RepetitionRange::Exactly(n)) => u64::from(*n),
                RepetitionKind::Range(RepetitionRange::AtLeast(n)) => u64::from(*n).max(1),
                RepetitionKind::Range(RepetitionRange::Bounded(_, max)) => u64::from(*max),
            };
            let product = inner.saturating_mul(count);
            if count > MAX_REPEAT_COUNT || product > MAX_REPEAT_COUNT {
                let span = &rep.op.span;
                let op = &pattern[span.start.offset..span.end.offset];
                return Err(RegexError::Syntax(format!("invalid repeat count: `{op}`")));
            }
            // A count of 0 does not cancel the counts around it.
            product.max(1)
        }
        Ast::Group(group) => check_repeat_counts(pattern, &group.ast)?,
        Ast::Alternation(alt) => max_repeat_count(pattern, &alt.asts)?,
        Ast::Concat(concat) => max_repeat_count(pattern, &concat.asts)?,
        _ => 1,
    })
}

fn max_repeat_count(pattern: &str, asts: &[Ast]) -> Result<u64, RegexError> {
    asts.iter().try_fold(
        1,
        |max, ast| Ok(max.max(check_repeat_counts(pattern, ast)?)),
    )
}

/// The POSIX class names Go accepts in `[[:name:]]` (Rust accepts the same set).
const POSIX_CLASSES: [&str; 14] = [
    "alnum", "alpha", "ascii", "blank", "cntrl", "digit", "graph", "lower", "print", "punct",
    "space", "upper", "word", "xdigit",
];

const ASCII_DIGIT: &str = "0-9";
// Go's `\s` is `[\t\n\f\r ]`: no vertical tab, unlike Rust's ASCII `\s`.
const ASCII_SPACE: &str = r"\t\n\f\r ";
const ASCII_WORD: &str = "0-9A-Za-z_";

/// The class a Go Perl escape (`\d`, `\D`, `\s`, …) stands for, as a bracket class.
fn perl_class(escape: char) -> Option<String> {
    let (body, negated) = match escape {
        'd' => (ASCII_DIGIT, false),
        'D' => (ASCII_DIGIT, true),
        's' => (ASCII_SPACE, false),
        'S' => (ASCII_SPACE, true),
        'w' => (ASCII_WORD, false),
        'W' => (ASCII_WORD, true),
        _ => return None,
    };
    Some(format!("[{}{body}]", if negated { "^" } else { "" }))
}

/// Rewrite a Go (RE2) pattern into the Rust pattern that matches the same strings.
///
/// This is a lexical pass: it tracks escapes and bracket classes, which is all the rewriting
/// needs, and leaves grouping, alternation and repetition to the parser. A pattern the pass
/// leaves malformed is reported by the parser afterwards.
pub(crate) fn go_to_rust_syntax(pattern: &str) -> Result<String, RegexError> {
    let mut out = String::with_capacity(pattern.len() + 8);
    let mut rest = pattern;
    // What is left from the last `:]` on. Where more than this is left, a search for `:]`
    // succeeds, so no failed search repeats: the pass must stay linear in the pattern.
    let posix_end = pattern
        .rfind(":]")
        .map_or(usize::MAX, |at| pattern.len() - at);
    while let Some(c) = rest.chars().next() {
        rest = &rest[c.len_utf8()..];
        match c {
            '\\' => (rest, _) = translate_escape(rest, false, &mut out)?,
            '(' => {
                out.push('(');
                rest = translate_group_start(rest, &mut out)?;
            }
            '[' => {
                out.push('[');
                rest = translate_class(rest, posix_end, &mut out)?;
            }
            '{' => {
                let len = repeat_len(rest);
                if len == 0 {
                    out.push_str(r"\{");
                } else {
                    let op = &rest[..len];
                    // Checked here as well as on the tree: a count too big for the parser
                    // would otherwise fail with the parser's own message, not Go's.
                    let too_big = op[..len - 1]
                        .split(',')
                        .filter(|n| !n.is_empty())
                        .any(|n| n.parse::<u64>().map_or(true, |n| n > MAX_REPEAT_COUNT));
                    if too_big {
                        return Err(RegexError::Syntax(format!(
                            "invalid repeat count: `{{{op}`"
                        )));
                    }
                    out.push('{');
                    out.push_str(op);
                    rest = &rest[len..];
                }
            }
            _ => out.push(c),
        }
    }
    Ok(out)
}

/// Accept after a `(?` only what Go does: the flags `i`, `m`, `s` and `U`, or a group name of
/// ASCII letters, digits and `_`. Rust has more of both. A name is dropped: matching does not
/// use it, and the parser takes quadratic time over many. Returns what is left to translate.
fn translate_group_start<'a>(rest: &'a str, out: &mut String) -> Result<&'a str, RegexError> {
    let Some(header) = rest.strip_prefix('?') else {
        return Ok(rest);
    };
    let name = header.strip_prefix("P<").or(header.strip_prefix('<'));
    if let Some(name) = name {
        let after = name.trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c == '_');
        if after.len() < name.len()
            && let Some(after) = after.strip_prefix('>')
        {
            // Not a bare `(`, which would join a `?` that follows.
            out.push_str("?:");
            return Ok(after);
        }
    } else if header
        .trim_start_matches(['i', 'm', 's', 'U', '-'])
        .starts_with([':', ')'])
    {
        return Ok(rest);
    }
    Err(RegexError::Syntax(
        "invalid or unsupported Perl syntax: `(?`".to_string(),
    ))
}

/// Translate the escape that follows a `\`, inside a class or outside one. Only Go's escapes
/// get through: Rust has others (`\u`), and reads some differently (`\<`, `\d`, `\b`).
/// Returns what follows it, and whether it was a class (`\d`, `\pL`).
fn translate_escape<'a>(
    rest: &'a str,
    in_class: bool,
    out: &mut String,
) -> Result<(&'a str, bool), RegexError> {
    let Some(e) = rest.chars().next() else {
        // A dangling `\`: keep it so the parser rejects the pattern.
        out.push('\\');
        return Ok((rest, false));
    };
    let mut rest = &rest[e.len_utf8()..];
    if let Some((ch, after)) = octal_escape(e, rest) {
        push_hex_escape(out, ch);
        return Ok((after, false));
    }
    if let Some(class) = perl_class(e) {
        // In a class this nests, which is how Rust spells a union.
        out.push_str(&class);
        return Ok((rest, true));
    }
    let mut is_class = false;
    match e {
        // Go's word boundary is ASCII.
        'b' if !in_class => out.push_str(r"(?-u:\b)"),
        'B' if !in_class => out.push_str(r"(?-u:\B)"),
        'Q' if !in_class => {
            let Some(end) = rest.find(r"\E") else {
                // Prometheus wraps the pattern, so an open `\Q` swallows the closing `)` and
                // Go fails to parse it.
                return Err(RegexError::Syntax("missing closing `\\E`".to_string()));
            };
            let quoted = &rest[..end];
            rest = &rest[end + 2..];
            // An empty quote leaves nothing behind, so a repeat after it would join what is
            // before it: `a+\Q\E?` is `(a+)?` in Go and would become the lazy `a+?`.
            if quoted.is_empty()
                && (rest.starts_with(['?', '*', '+'])
                    || rest.strip_prefix('{').is_some_and(|r| repeat_len(r) > 0))
            {
                return Err(RegexError::Syntax(
                    "a repeat after an empty `\\Q\\E` is not supported".to_string(),
                ));
            }
            out.push_str(&regex_syntax::escape(quoted));
        }
        'a' | 'f' | 'n' | 'r' | 't' | 'v' => out.extend(['\\', e]),
        'A' | 'z' if !in_class => out.extend(['\\', e]),
        'x' => {
            out.push_str(r"\x");
            rest = copy_escape_argument(rest, 2, out)?;
        }
        'p' | 'P' => {
            is_class = true;
            // `\p{^X}` is `\P{X}`, and `\P{^X}` is `\p{X}`.
            if let Some(name) = rest.strip_prefix("{^") {
                out.push_str(if e == 'p' { r"\P{" } else { r"\p{" });
                rest = copy_through_brace(name, out)?;
            } else {
                out.extend(['\\', e]);
                rest = copy_escape_argument(rest, 1, out)?;
            }
        }
        _ if regex_syntax::is_meta_character(e) => out.extend(['\\', e]),
        // Any other punctuation is itself.
        _ if e.is_ascii() && !e.is_ascii_alphanumeric() => push_hex_escape(out, e),
        _ => {
            return Err(RegexError::Syntax(format!(
                "invalid escape sequence: `\\{e}`"
            )));
        }
    }
    Ok((rest, is_class))
}

/// Copy the argument of `\p`, `\P` or `\x`: braced (`\p{Greek}`, `\x{41}`) through the `}`, or
/// the short form of `short_len` characters (`\pL`, `\x41`). Copied whole, a brace is not
/// mistaken for a repeat and, in a class, none of its characters for a range end. Returns what
/// follows it.
fn copy_escape_argument<'a>(
    rest: &'a str,
    short_len: usize,
    out: &mut String,
) -> Result<&'a str, RegexError> {
    if rest.starts_with('{') {
        return copy_through_brace(rest, out);
    }
    let len = rest.chars().take(short_len).map(char::len_utf8).sum();
    out.push_str(&rest[..len]);
    Ok(&rest[len..])
}

fn copy_through_brace<'a>(rest: &'a str, out: &mut String) -> Result<&'a str, RegexError> {
    let Some(end) = rest.find('}') else {
        return Err(RegexError::Syntax("missing closing `}`".to_string()));
    };
    out.push_str(&rest[..=end]);
    Ok(&rest[end + 1..])
}

/// A Go octal escape, `first` being the digit after the `\`: `\0` and up to two more octal
/// digits, or `\1`-`\7` and one or two more (`\141` is `a`). A lone non-zero digit is a
/// backreference, which Go rejects, so it is not an octal escape. Returns the character and
/// what follows the escape.
fn octal_escape(first: char, rest: &str) -> Option<(char, &str)> {
    let mut value = first.to_digit(8)?;
    let mut rest = rest;
    let mut digits = 1;
    while digits < 3 {
        let Some(digit) = rest.chars().next().and_then(|c| c.to_digit(8)) else {
            break;
        };
        value = value * 8 + digit;
        rest = &rest[1..];
        digits += 1;
    }
    if first != '0' && digits == 1 {
        return None;
    }
    // At most `\777`, 511: always a valid character.
    Some((char::from_u32(value)?, rest))
}

/// `ch` as a Rust escape, which reads the same inside and outside a class.
fn push_hex_escape(out: &mut String, ch: char) {
    use std::fmt::Write;
    let _ = write!(out, "\\x{{{:x}}}", u32::from(ch));
}

/// If `rest` (what follows a `{`) is the rest of a repeat Go accepts — `n}`, `n,}` or `n,m}`,
/// each count a decimal without leading zeros — its length through the `}`; otherwise 0.
fn repeat_len(rest: &str) -> usize {
    fn count_len(s: &str) -> usize {
        let len = s.bytes().take_while(u8::is_ascii_digit).count();
        // Go reads `01` as no count at all, which makes the braces literal.
        if len > 1 && s.starts_with('0') {
            0
        } else {
            len
        }
    }
    let min = count_len(rest);
    if min == 0 {
        return 0;
    }
    let mut at = min;
    if rest[at..].starts_with(',') {
        at += 1;
        if !rest[at..].starts_with('}') {
            let max = count_len(&rest[at..]);
            if max == 0 {
                return 0;
            }
            at += max;
        }
    }
    if rest[at..].starts_with('}') {
        at + 1
    } else {
        0
    }
}

/// Translate the inside of a bracket class, `rest` being what follows its `[`, through the
/// closing `]`. Returns what follows the class. `posix_end` is the length of the pattern from
/// its last `:]` on.
///
/// Go reads a class as a sequence of items, each a character, a range `a-z`, a class escape
/// (`\d`, `\pL`), or a POSIX class `[:alpha:]`. A `]` first in the class is a character like any
/// other, so it can start a range (`[]-a]`). Only a character starts a range: a `-` after a class
/// item is literal (`[\d-z]` is digits, `-` and `z`), and a class after `-` is an error. Everything
/// else is literal, so `[`, `&` and `~` are escaped (they open nested classes and set operations in
/// Rust), and so is a `-` that is not a range operator, which keeps `--` from reading as a set
/// difference.
fn translate_class<'a>(
    mut rest: &'a str,
    posix_end: usize,
    out: &mut String,
) -> Result<&'a str, RegexError> {
    if let Some(r) = rest.strip_prefix('^') {
        out.push('^');
        rest = r;
    }
    let mut first = true;
    loop {
        let Some(c) = rest.chars().next() else {
            // Unclosed: let the parser report it.
            return Ok(rest);
        };
        if c == ']' && !first {
            out.push(']');
            return Ok(&rest[1..]);
        }
        first = false;
        // The closing `:]` is looked for after the `[:`, so the two cannot share a `:`.
        if let Some(inner) = rest.strip_prefix("[:")
            && inner.len() >= posix_end
            && let Some(end) = inner.find(":]")
        {
            let class = &rest[..end + 4];
            let name = &inner[..end];
            let name = name.strip_prefix('^').unwrap_or(name);
            if !POSIX_CLASSES.contains(&name) {
                return Err(RegexError::Syntax(format!(
                    "invalid character class range: `{class}`"
                )));
            }
            out.push_str(class);
            rest = &rest[class.len()..];
            continue;
        }
        let item = rest;
        let is_class;
        (rest, is_class) = class_item(item, out)?;
        // A range: `-` between this character and a following item that is not the closing `]`.
        if !is_class
            && let Some(after) = rest.strip_prefix('-')
            && !after.is_empty()
            && !after.starts_with(']')
        {
            out.push('-');
            let hi_is_class;
            (rest, hi_is_class) = class_item(after, out)?;
            if hi_is_class {
                let range = &item[..item.len() - rest.len()];
                return Err(RegexError::Syntax(format!(
                    "invalid character class range: `{range}`"
                )));
            }
        }
    }
}

/// Translate one item of a class: a character (a literal or an escape) or a class escape
/// (`\d`, `\pL`). Returns what follows it, and whether it was a class.
fn class_item<'a>(rest: &'a str, out: &mut String) -> Result<(&'a str, bool), RegexError> {
    let Some(c) = rest.chars().next() else {
        return Ok((rest, false));
    };
    let rest = &rest[c.len_utf8()..];
    match c {
        '\\' => return translate_escape(rest, true, out),
        // `]` is only an item when it comes first; the class closes on any later one.
        '[' | ']' | '&' | '~' | '-' => out.extend(['\\', c]),
        _ => out.push(c),
    }
    Ok((rest, false))
}

#[cfg(test)]
mod tests {
    use super::{RegexError, compile_matcher, go_to_rust_syntax};
    use crate::labels::regex_utils::parse_regex_matcher;

    #[test]
    fn test_translates_go_syntax() {
        for (go, rust) in [
            (r"\d+", r"[0-9]+"),
            (r"\W", r"[^0-9A-Za-z_]"),
            (r"\s", r"[\t\n\f\r ]"),
            (r"\bfoo\B", r"(?-u:\b)foo(?-u:\B)"),
            (r"[\w-]", r"[[0-9A-Za-z_]\-]"),
            (r"[a[b]", r"[a\[b]"),
            (r"[a&&b~~c]", r"[a\&\&b\~\~c]"),
            (r"[--b]", r"[\--b]"),
            (r"[a-]", r"[a\-]"),
            (r"[]a]", r"[\]a]"),
            (r"[^]a]", r"[^\]a]"),
            (r"[]-a]", r"[\]-a]"),
            (r"[\d-z]", r"[[0-9]\-z]"),
            (r"[\pL-z]", r"[\pL\-z]"),
            (r"[\x41-\x5a]", r"[\x41-\x5a]"),
            (r"\141", r"\x{61}"),
            (r"[\0-\x01]", r"[\x{0}-\x01]"),
            (r"[[:^alpha:]x]", r"[[:^alpha:]x]"),
            // `[:` with no `:]` after it is two ordinary characters.
            (r"[[:]", r"[\[:]"),
            (r"[a[:]]", r"[a\[:]]"),
            (r"\Qa.b\E+", r"a\.b+"),
            (r"abc{def}", r"abc\{def}"),
            (r"x{,2}", r"x\{,2}"),
            (r"a{01}", r"a\{01}"),
            (r"a{1,2,}", r"a\{1,2,}"),
            (r"a{2}b{1,}c{3,4}", r"a{2}b{1,}c{3,4}"),
            (r"\p{Greek}x{y}", r"\p{Greek}x\{y}"),
            (r"\x{41}b{c}", r"\x{41}b\{c}"),
            (r"[\p{Greek}x]", r"[\p{Greek}x]"),
            (r"abc\{", r"abc\{"),
            (r"abc\", r"abc\"),
            // Punctuation is itself; Rust reads `\<` and `\>` as word boundaries.
            (r"\<\!\.", r"\x{3c}\x{21}\."),
            (r"\p{^Greek}[\P{^Greek}]", r"\P{Greek}[\p{Greek}]"),
        ] {
            assert_eq!(go_to_rust_syntax(go).unwrap(), rust, "{go:?}");
        }
        assert!(go_to_rust_syntax(r"\Qa").is_err());
    }

    /// Go's own answers, written by `tools/go_regex` (see its README): which of the values on
    /// the first line each pattern matches, or that Go rejects it.
    #[test]
    fn test_answers_are_gos() {
        let mut lines = include_str!("fixtures/go_regex.txt").lines();
        let values: Vec<String> = serde_json::from_str(lines.next().unwrap()).unwrap();
        // Go accepts these and we report an error. filter-syntax.md lists each kind.
        let nested = format!("{}a{}", "(".repeat(300), ")".repeat(300));
        let rejected_here = [
            r"\x{D800}",
            r"\p{Cs}",
            "a)(b",
            "a(?i)*",
            "(?ii)a",
            "(?i-i)a",
            "(?)a",
            r"a+\Q\E?",
            r"a*\Q\E*",
            r"a\Q\E+",
            r"a\Q\E{2}",
            &nested,
        ];
        // Go has no such property names; here they are an extension.
        let extensions = [
            r"\p{Alphabetic}",
            r"\p{Emoji}",
            r"\p{^Emoji}",
            r"\p{sc=Greek}",
        ];
        let distinct: std::collections::HashSet<_> = values.iter().collect();
        assert!((60..=64).contains(&distinct.len()), "one bit a value");
        assert_eq!(distinct.len(), values.len());
        let (mut compared, mut errors) = (0, 0);
        let mut listed = 0;
        let mut wrong = Vec::new();
        for line in lines {
            let (pattern, mut go) = line.rsplit_once('\t').unwrap();
            let is_extension = extensions.contains(&pattern);
            if rejected_here.contains(&pattern) {
                assert_ne!(go, "error", "{pattern:?} is no longer a difference");
                go = "error";
                listed += 1;
            }
            if is_extension {
                assert_eq!(go, "error", "{pattern:?} is no longer an extension");
                listed += 1;
            }
            let mask = |matches: &dyn Fn(&str) -> bool| {
                let bit = |(i, v): (usize, &String)| u64::from(matches(v)) << i;
                values.iter().enumerate().map(bit).sum::<u64>()
            };
            // Queries use the optimized matcher, so it must agree too, negated as well.
            let ours = match (
                compile_matcher(pattern),
                parse_regex_matcher(pattern, true),
                parse_regex_matcher(pattern, false),
            ) {
                (Err(_), Err(_), Err(_)) => {
                    errors += 1;
                    "error".to_string()
                }
                (Ok(re), Ok(equal), Ok(not_equal)) => {
                    let answer = mask(&|v| re.is_match(v));
                    let equal = mask(&|v| equal.matches(v));
                    let not_equal = mask(&|v| !not_equal.matches(v));
                    assert_eq!(
                        (equal, not_equal),
                        (answer, answer),
                        "{pattern:?}: optimized"
                    );
                    compared += 1;
                    if is_extension {
                        continue;
                    }
                    format!("{answer:x}")
                }
                _ => "accepted by one path only".to_string(),
            };
            assert!(!is_extension, "{pattern:?}: {ours}");
            if ours != go {
                wrong.push(format!("{pattern:?}: Go {go}, here {ours}"));
            }
        }
        assert!(
            compared >= 1900 && errors >= 700,
            "only {compared} and {errors}"
        );
        assert_eq!(listed, rejected_here.len() + extensions.len());
        assert!(
            wrong.is_empty(),
            "{} differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }

    /// The pattern is translated on the main thread, so the cost must not grow with the square
    /// of its length.
    #[test]
    fn translating_a_pattern_is_linear() {
        for (open, piece, valid) in [
            ("[", "[:", true),
            ("", "[[:a]", true),
            ("", r"\p{", false),
            ("", r"\p{^", false),
            ("", r"\x{", false),
            ("", "(?P<a", false),
            ("", "(?i", false),
            ("", "{1", true),
            ("", r"\Q\E", true),
        ] {
            let start = std::time::Instant::now();
            let read = go_to_rust_syntax(&format!("{open}{}", piece.repeat(250_000)));
            assert!(start.elapsed().as_secs() < 5, "{piece}");
            // `valid` as far as this step goes: the parser reports an unclosed `[`.
            assert_eq!(read.is_ok(), valid, "{piece}");
            if piece == "[:" {
                assert_eq!(read.unwrap(), format!("[{}", r"\[:".repeat(250_000)));
            }
        }

        // The parser keeps group names in a sorted list: worst when each new one goes first.
        let named = |i: u32| format!("(?P<g{:06}>)", 999_999 - i);
        let pattern = (0..200_000).map(named).collect::<String>() + "(?P<z>a)";
        let start = std::time::Instant::now();
        let matcher = parse_regex_matcher(&pattern, true).unwrap();
        assert!(start.elapsed().as_secs() < 5, "group names");
        assert!(matcher.matches("a") && !matcher.matches(""));
    }

    proptest::proptest! {
        /// A panic aborts the server, and a client chooses the pattern.
        #[test]
        fn no_pattern_panics(pattern in proptest::prelude::any::<String>()) {
            let _ = parse_regex_matcher(&pattern, true);
        }
    }

    #[test]
    fn test_perl_classes_are_ascii() {
        let digits = compile_matcher(r"\d+").unwrap();
        assert!(digits.is_match("123"));
        assert!(
            !digits.is_match("٣٤"),
            "Arabic-Indic digits are not \\d in Go"
        );
        let word = compile_matcher(r"\w+").unwrap();
        assert!(word.is_match("region_1"));
        assert!(!word.is_match("région"));
        let boundary = compile_matcher(r".*\bfoo\b.*").unwrap();
        assert!(boundary.is_match("a foo b"));
        // `é` is not an ASCII word character, so there is a boundary between it and `foo`.
        assert!(boundary.is_match("éfoo"));
        assert!(!boundary.is_match("xfoo"));
    }

    #[test]
    fn test_repeat_counts_follow_go() {
        for ok in [
            "a{1000}",
            "a{1000,}",
            "(a{10}){100}",
            "(a{2}){500}",
            "((a{10}){10}){10}",
            "(a{2}b{500}){2}",
            "(a*){1000}",
            "(a{1000})*",
            "(a{1,}){1000}",
            "a{0}",
        ] {
            assert!(compile_matcher(ok).is_ok(), "{ok:?} should compile");
        }
        for (bad, op) in [
            ("a{1001}", "{1001}"),
            ("(a{10}){101}", "{101}"),
            ("(a{2}){501}", "{501}"),
            ("((a{10}){10}){11}", "{11}"),
            ("(a{2}|b{500}){3}", "{3}"),
            ("(.{1,1000}){1,1000}", "{1,1000}"),
            ("a{99999999999}", "{99999999999}"),
        ] {
            assert_eq!(
                compile_matcher(bad).unwrap_err(),
                RegexError::Syntax(format!("invalid repeat count: `{op}`")),
                "{bad:?}"
            );
        }
    }

    /// Patterns Go accepts that the old 16 KiB limit, with Unicode Perl classes, rejected.
    #[test]
    fn test_ordinary_patterns_compile() {
        for pattern in [
            r"\w+",
            r"[\w-]+",
            r"host-\w+",
            r"\W+",
            r"\pL+",
            r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}",
            r".{1,64}",
            r".{1,256}",
            r".{1,1000}",
            r".{1000}.{1000}.{1000}",
            r"[^/]{1,1000}/[^/]{1,1000}",
            r"\p{Greek}{1000}",
        ] {
            assert!(compile_matcher(pattern).is_ok(), "{pattern:?}");
        }
    }

    #[test]
    fn test_oversized_pattern_says_so() {
        // Valid for Go, but its compiled form is far past the limit.
        assert_eq!(
            compile_matcher(r"\pL{1000}").unwrap_err(),
            RegexError::TooLarge
        );
        assert!(
            RegexError::TooLarge.to_string().contains("too large"),
            "{}",
            RegexError::TooLarge
        );
    }
}
