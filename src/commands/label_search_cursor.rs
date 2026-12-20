//! Cursors for the label search commands (`TS.LABELNAMES`, `TS.LABELVALUES`,
//! `TS.METRICNAMES`), after the Prometheus search API's.
//!
//! When a page in value or score order has more results, the reply carries a `next_cursor`.
//! The client sends it back as the only option (`TS.LABELNAMES CURSOR c`) for the next page.
//!
//! A cursor is base64url JSON without padding, at version 1. It holds every option of the
//! search, the date range resolved as the first page resolved it, and the last result of the
//! page: its value, and under `SORTBY score` its exact score. Nothing signs it. Instead each
//! field is read again with the checks a fresh request gets ([`finish_label_search_args`] and
//! the per-option parsers), unknown keys are refused, and a cursor is at most
//! [`MAX_CURSOR_LEN`] bytes, so a cursor can do no more than the arguments it stands for.
//! A cursor names the command that issued it, and no other command takes it.
//!
//! The cardinality orders have no cursor: a series count changes with every write, so a page
//! boundary drawn on one would not hold. A page whose cursor would exceed [`MAX_CURSOR_LEN`]
//! has none either.
//!
//! In a cluster any node continues a cursor, except one from a `LOCAL` search: that read only
//! the issuing node's series, so the cursor names the node, and only that node takes it.

use super::fanout_codec::LabelSearchType;
use super::label_search_utils::{
    LabelNameSearchArgs, check_search_limit, finish_label_search_args, is_search_token,
    parse_filter_selector, parse_search_algorithm, parse_threshold, set_search,
};
use crate::commands::command_parser::validate_selector_list;
use crate::common::strings::filter::SearchAlgorithm;
use crate::series::DateRange;
use crate::series::index::{LabelQueryResult, ResumePoint, SearchResultOrdering};
use crate::series::request_types::MetaDateRangeFilter;
use serde::{Deserialize, Serialize};
use valkey_module::{ValkeyError, ValkeyResult, ValkeyString};

/// The longest cursor issued or accepted, in bytes of its base64url text.
pub(crate) const MAX_CURSOR_LEN: usize = 16 * 1024;

/// A server refuses a cursor of any other version. It also refuses unknown fields, so a renamed
/// or removed field fails an old cursor without a bump. A new field whose default changes the
/// search, or a field whose meaning changes, must bump it.
const CURSOR_VERSION: u32 = 1;

const CURSOR_KEYWORD: &str = "CURSOR";

const INVALID_CURSOR: &str = "TSDB: invalid cursor";
const CURSOR_TOO_LONG: &str = "TSDB: cursor is too long";
const CURSOR_ALONE: &str = "TSDB: CURSOR must be the only argument";
const CURSOR_OTHER_COMMAND: &str = "TSDB: the cursor belongs to another command";
pub(super) const CURSOR_OTHER_NODE: &str =
    "TSDB: a LOCAL cursor continues only on the node that issued it";

/// The command a cursor belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CursorCommand {
    LabelNames,
    LabelValues,
    MetricNames,
}

impl CursorCommand {
    fn of(search_type: LabelSearchType) -> Option<Self> {
        match search_type {
            LabelSearchType::Name => Some(Self::LabelNames),
            LabelSearchType::Value => Some(Self::LabelValues),
            LabelSearchType::MetricName => Some(Self::MetricNames),
            LabelSearchType::Unspecified => None,
        }
    }
}

/// The date range of the first page, resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorRange {
    start: i64,
    end: i64,
    #[serde(default, skip_serializing_if = "is_false")]
    not: bool,
}

/// A cursor's JSON. Every field but `v`, `cmd` and `after` is left out at its default, so a
/// cursor carries only the options its search set.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPayload {
    v: u32,
    cmd: CursorCommand,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    search: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    threshold: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    algorithm: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    ignore_case: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    include_metadata: bool,
    /// `score`, or absent for value order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sort_by: Option<String>,
    /// `desc`, or absent for ascending; value order only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sort_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    filter: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    range: Option<CursorRange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    hashtag: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    local: bool,
    /// The cluster node that issued a `LOCAL` cursor; only with `local`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    node: Option<String>,
    /// The last value of the page.
    after: String,
    /// Its score, under `sort_by = score` only. JSON writes the shortest text that parses back
    /// to the same `f64`, and `serde_json`'s `float_roundtrip` parses it back exactly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    score_after: Option<f64>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u8) -> bool {
    *value == 0
}

const SORT_BY_SCORE: &str = "score";
const SORT_DIR_ASC: &str = "asc";
const SORT_DIR_DESC: &str = "desc";

impl LabelNameSearchArgs {
    /// The cursor of the page after `result`, if there is one: the page must have more
    /// results, an ordering that a cursor can resume (value or score), and a cursor no longer
    /// than [`MAX_CURSOR_LEN`].
    pub(crate) fn next_cursor(&self, result: &LabelQueryResult) -> Option<String> {
        if !result.has_more {
            return None;
        }
        let last = result.results.last()?;
        // A cheap bound before anything is copied: the cursor holds at least these bytes, and
        // base64 adds a third. An unbounded option such as HASHTAG would otherwise be copied
        // and encoded only to be thrown away.
        if self.cursor_text_len(&last.value).saturating_mul(4) / 3 > MAX_CURSOR_LEN {
            return None;
        }
        let payload = self.cursor_payload(&last.value, last.score)?;
        let json = serde_json::to_vec(&payload).ok()?;
        let cursor = base64url::encode(&json);
        (cursor.len() <= MAX_CURSOR_LEN).then_some(cursor)
    }

    /// The bytes of the strings a cursor copies verbatim: a lower bound on its JSON's length.
    fn cursor_text_len(&self, after: &str) -> usize {
        let strings = |v: &[String]| v.iter().map(String::len).sum::<usize>();
        after.len()
            + self.label.as_ref().map_or(0, String::len)
            + self.search.len()
            + strings(&self.filter_texts)
            + strings(&self.tags)
            + self.local_node.as_ref().map_or(0, String::len)
    }

    fn cursor_payload(&self, after: &str, score: f64) -> Option<CursorPayload> {
        let (sort_by, sort_dir, score_after) = match self.sort_order {
            SearchResultOrdering::ValueAsc => (None, None, None),
            SearchResultOrdering::ValueDesc => (None, Some(SORT_DIR_DESC.to_owned()), None),
            SearchResultOrdering::ScoreDesc => {
                // Every filter scores in [0, 1]; a score outside it could not be resumed.
                if !(0.0..=1.0).contains(&score) {
                    return None;
                }
                (Some(SORT_BY_SCORE.to_owned()), None, Some(score))
            }
            SearchResultOrdering::CardinalityAsc | SearchResultOrdering::CardinalityDesc => {
                return None;
            }
        };
        // Selectors travel as the client wrote them; without their text (a request built
        // from a fan-out message) there is no cursor.
        if self.filter_texts.len() != self.series_filter.matchers.len() {
            return None;
        }
        let range = self.series_filter.date_range.map(|filter| {
            let (start, end) = filter.range();
            CursorRange {
                start,
                end,
                not: filter.is_exclude(),
            }
        });
        // The algorithm matters only to a search; without one it is left out and defaults
        // again on decode.
        let algorithm = match self.algorithm {
            SearchAlgorithm::NoOp => None,
            _ if !self.has_search() => None,
            algorithm => Some(algorithm.to_string()),
        };
        Some(CursorPayload {
            v: CURSOR_VERSION,
            cmd: CursorCommand::of(self.search_type)?,
            label: self.label.clone(),
            search: self.search.clone(),
            threshold: self.threshold,
            algorithm,
            ignore_case: self.ignore_case,
            include_metadata: self.include_metadata,
            sort_by,
            sort_dir,
            limit: self.series_filter.limit.map(|limit| limit as u64),
            filter: self.filter_texts.clone(),
            range,
            hashtag: self.tags.clone(),
            local: self.local,
            node: self.local_node.clone(),
            after: after.to_owned(),
            score_after,
        })
    }
}

/// The cursor of a `CURSOR c` request, or `None` for a request with options.
///
/// `args[0]` is the command name. `CURSOR c` must be all that follows it. For `TS.LABELVALUES`,
/// whose first argument is the label, `CURSOR` followed by one argument that is not an option
/// is a cursor; `TS.LABELVALUES CURSOR` and `TS.LABELVALUES CURSOR LIMIT 5` still search the
/// values of a label named `CURSOR`. No cursor reads as an option: base64url JSON begins `ey`.
pub(super) fn cursor_argument(
    args: &[ValkeyString],
    search_type: LabelSearchType,
) -> ValkeyResult<Option<&ValkeyString>> {
    let Some(first) = args.get(1) else {
        return Ok(None);
    };
    if !first
        .as_slice()
        .eq_ignore_ascii_case(CURSOR_KEYWORD.as_bytes())
    {
        return Ok(None);
    }
    if search_type == LabelSearchType::Value {
        match args.get(2) {
            None => return Ok(None),
            Some(next) if is_search_token(next.as_slice()) => return Ok(None),
            Some(_) => {}
        }
    }
    match args.len() {
        3 => Ok(Some(&args[2])),
        2 => Err(ValkeyError::Str("TSDB: missing CURSOR value")),
        _ => Err(ValkeyError::Str(CURSOR_ALONE)),
    }
}

/// The search a cursor continues, checked as a fresh request is, with its resume point set.
pub(super) fn decode_cursor(
    cursor: &ValkeyString,
    search_type: LabelSearchType,
) -> ValkeyResult<LabelNameSearchArgs> {
    decode_cursor_bytes(cursor.as_slice(), search_type)
}

fn decode_cursor_bytes(
    cursor: &[u8],
    search_type: LabelSearchType,
) -> ValkeyResult<LabelNameSearchArgs> {
    if cursor.len() > MAX_CURSOR_LEN {
        return Err(ValkeyError::Str(CURSOR_TOO_LONG));
    }
    let json = base64url::decode(cursor).ok_or(ValkeyError::Str(INVALID_CURSOR))?;
    let payload: CursorPayload =
        serde_json::from_slice(&json).map_err(|_| ValkeyError::Str(INVALID_CURSOR))?;
    args_from_payload(payload, search_type)
}

fn args_from_payload(
    payload: CursorPayload,
    search_type: LabelSearchType,
) -> ValkeyResult<LabelNameSearchArgs> {
    if payload.v != CURSOR_VERSION {
        return Err(ValkeyError::Str("TSDB: unsupported cursor version"));
    }
    if Some(payload.cmd) != CursorCommand::of(search_type) {
        return Err(ValkeyError::Str(CURSOR_OTHER_COMMAND));
    }
    let mut parsed = LabelNameSearchArgs {
        search_type,
        ..Default::default()
    };

    // The label: required by TS.LABELVALUES, as its first argument is; refused elsewhere.
    match (search_type, payload.label) {
        (LabelSearchType::Value, Some(label)) => parsed.label = Some(label),
        (LabelSearchType::Value, None) | (_, Some(_)) => {
            return Err(ValkeyError::Str(INVALID_CURSOR));
        }
        (_, None) => {}
    }

    set_search(&mut parsed, payload.search)?;
    parsed.threshold = parse_threshold(&payload.threshold.to_string())?;
    let algo_specified = match &payload.algorithm {
        Some(name) => {
            parsed.algorithm = parse_search_algorithm(name)?;
            true
        }
        None => false,
    };
    parsed.ignore_case = payload.ignore_case;
    parsed.include_metadata = payload.include_metadata;

    parsed.sort_order = match (payload.sort_by.as_deref(), payload.sort_dir.as_deref()) {
        (None, None | Some(SORT_DIR_ASC)) => SearchResultOrdering::ValueAsc,
        (None, Some(SORT_DIR_DESC)) => SearchResultOrdering::ValueDesc,
        (Some(SORT_BY_SCORE), None) => SearchResultOrdering::ScoreDesc,
        _ => return Err(ValkeyError::Str(INVALID_CURSOR)),
    };

    if let Some(limit) = payload.limit {
        parsed.series_filter.limit = Some(check_search_limit(limit)?);
    }

    for text in payload.filter {
        // The text parsed when the cursor was issued, so a failure here means a corrupt cursor.
        let selector =
            parse_filter_selector(&text).map_err(|_| ValkeyError::Str(INVALID_CURSOR))?;
        parsed.series_filter.matchers.push(selector);
        parsed.filter_texts.push(text);
    }
    if !parsed.series_filter.matchers.is_empty() {
        validate_selector_list(&parsed.series_filter.matchers)?;
    }
    parsed.series_filter.date_range = payload.range.map(|range| {
        let range_value = DateRange {
            start: range.start,
            end: range.end,
        };
        if range.not {
            MetaDateRangeFilter::Excludes(range_value)
        } else {
            MetaDateRangeFilter::Includes(range_value)
        }
    });

    // As `parse_hash_tags` reads `HASHTAG a,b`: no tag is empty or holds a comma.
    if payload
        .hashtag
        .iter()
        .any(|tag| tag.is_empty() || tag.contains(','))
    {
        return Err(ValkeyError::Str(INVALID_CURSOR));
    }
    parsed.tags = payload.hashtag;
    parsed.local = payload.local;
    // A node is named only by a LOCAL cursor; `run_label_search` checks it is this one.
    if payload.node.is_some() && !payload.local {
        return Err(ValkeyError::Str(INVALID_CURSOR));
    }
    parsed.local_node = payload.node;

    finish_label_search_args(&mut parsed, true, algo_specified)?;

    // The resume point: a score under score order, and only there.
    let score = match (parsed.sort_order, payload.score_after) {
        (SearchResultOrdering::ScoreDesc, Some(score)) => score,
        (SearchResultOrdering::ScoreDesc, None) | (_, Some(_)) => {
            return Err(ValkeyError::Str(INVALID_CURSOR));
        }
        (_, None) => 0.0,
    };
    parsed.resume_after = Some(ResumePoint {
        value: payload.after,
        score,
    });
    // Also checked when the hints are built; checked here so a bad cursor fails before a
    // cluster search fans out.
    parsed.build_search_hints()?;
    Ok(parsed)
}

/// base64url without padding (RFC 4648 §5).
mod base64url {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

    pub(super) fn encode(input: &[u8]) -> String {
        let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
        for chunk in input.chunks(3) {
            let b = [
                chunk[0],
                chunk.get(1).copied().unwrap_or(0),
                chunk.get(2).copied().unwrap_or(0),
            ];
            let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
            let chars = chunk.len() + 1;
            for i in 0..chars {
                let index = (n >> (18 - 6 * i)) & 0x3F;
                out.push(ALPHABET[index as usize] as char);
            }
        }
        out
    }

    fn value_of(c: u8) -> Option<u32> {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        Some(u32::from(v))
    }

    /// `None` for padding, a character outside the alphabet, a length no encoding has, or
    /// trailing bits that are not zero: each byte string has one encoding.
    pub(super) fn decode(input: &[u8]) -> Option<Vec<u8>> {
        if input.len() % 4 == 1 {
            return None;
        }
        let mut out = Vec::with_capacity(input.len() / 4 * 3 + 2);
        for chunk in input.chunks(4) {
            let mut n = 0u32;
            for (i, &c) in chunk.iter().enumerate() {
                n |= value_of(c)? << (18 - 6 * i);
            }
            let bytes = n.to_be_bytes();
            let len = chunk.len() - 1;
            // The bits past the last whole byte must be zero.
            let kept_bits = 8 * len as u32;
            let mask = if kept_bits == 24 {
                0
            } else {
                (1u32 << (24 - kept_bits)) - 1
            };
            if n & mask != 0 {
                return None;
            }
            out.extend_from_slice(&bytes[1..=len]);
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::series::index::LabelSearchResult;

    fn page(values: &[(&str, f64)], has_more: bool) -> LabelQueryResult {
        LabelQueryResult::new(
            values
                .iter()
                .map(|(value, score)| LabelSearchResult {
                    value: (*value).to_owned(),
                    score: *score,
                    cardinality: 0,
                })
                .collect(),
            has_more,
        )
    }

    fn values_args() -> LabelNameSearchArgs {
        LabelNameSearchArgs {
            search_type: LabelSearchType::Value,
            label: Some("job".to_owned()),
            ..Default::default()
        }
    }

    fn round_trip(args: &LabelNameSearchArgs, last: (&str, f64)) -> LabelNameSearchArgs {
        let cursor = args.next_cursor(&page(&[last], true)).expect("a cursor");
        decode_cursor_bytes(cursor.as_bytes(), args.search_type).expect("decodes")
    }

    #[test]
    fn base64url_round_trips_every_length() {
        let data: Vec<u8> = (0..=255u8).collect();
        for len in 0..data.len() {
            let encoded = base64url::encode(&data[..len]);
            assert!(!encoded.contains('='));
            assert_eq!(base64url::decode(encoded.as_bytes()).unwrap(), &data[..len]);
        }
    }

    #[test]
    fn base64url_refuses_non_canonical_text() {
        assert!(base64url::decode(b"eyJ=").is_none(), "padding");
        assert!(base64url::decode(b"eyJ+").is_none(), "standard alphabet");
        assert!(base64url::decode(b"A").is_none(), "impossible length");
        // "QQ" is "A"; "QR" carries a set bit past the byte.
        assert_eq!(base64url::decode(b"QQ").unwrap(), b"A");
        assert!(base64url::decode(b"QR").is_none(), "trailing bits");
    }

    #[test]
    fn no_cursor_without_more_results_or_for_cardinality_orders() {
        let args = values_args();
        assert!(args.next_cursor(&page(&[("a", 1.0)], false)).is_none());
        assert!(args.next_cursor(&page(&[], true)).is_none());
        for order in [
            SearchResultOrdering::CardinalityAsc,
            SearchResultOrdering::CardinalityDesc,
        ] {
            let args = LabelNameSearchArgs {
                sort_order: order,
                ..values_args()
            };
            assert!(args.next_cursor(&page(&[("a", 1.0)], true)).is_none());
        }
    }

    #[test]
    fn a_cursor_restores_every_option() {
        let selector = "up{env=\"prod\"}";
        let args = LabelNameSearchArgs {
            search: r#"api OR "web server""#.into(),
            threshold: 70,
            algorithm: SearchAlgorithm::JaroWinkler,
            ignore_case: true,
            include_metadata: true,
            sort_order: SearchResultOrdering::ValueDesc,
            series_filter: crate::series::request_types::MatchFilterOptions {
                matchers: vec![parse_filter_selector(selector).unwrap()],
                date_range: Some(MetaDateRangeFilter::Excludes(DateRange {
                    start: -5,
                    end: 1_700_000_000_000,
                })),
                limit: Some(7),
            },
            filter_texts: vec![selector.to_owned()],
            tags: vec!["{a}".into(), "{b}".into()],
            ..values_args()
        };
        let decoded = round_trip(&args, ("prod-api", 0.5));
        assert_eq!(decoded.label.as_deref(), Some("job"));
        assert_eq!(decoded.search, args.search);
        assert_eq!(decoded.threshold, 70);
        assert_eq!(decoded.algorithm, SearchAlgorithm::JaroWinkler);
        assert!(decoded.ignore_case && decoded.include_metadata);
        assert_eq!(decoded.sort_order, SearchResultOrdering::ValueDesc);
        assert_eq!(decoded.series_filter.limit, Some(7));
        assert_eq!(
            decoded.series_filter.date_range,
            args.series_filter.date_range
        );
        assert_eq!(decoded.series_filter.matchers.len(), 1);
        assert_eq!(decoded.filter_texts, args.filter_texts);
        assert_eq!(decoded.tags, args.tags);
        assert!(!decoded.local);
        assert_eq!(
            decoded.resume_after,
            Some(ResumePoint::after_value("prod-api"))
        );
    }

    #[test]
    fn a_cursor_keeps_the_substring_algorithms() {
        for algorithm in [SearchAlgorithm::Substring, SearchAlgorithm::SubstringLeft] {
            let args = LabelNameSearchArgs {
                search: "_g".into(),
                algorithm,
                ..values_args()
            };
            let decoded = round_trip(&args, ("go_gc", 1.0));
            assert_eq!(decoded.algorithm, algorithm, "{algorithm}");
        }
    }

    #[test]
    fn a_score_cursor_keeps_every_bit_of_the_score() {
        let args = LabelNameSearchArgs {
            search: "cpu OR mem".into(),
            sort_order: SearchResultOrdering::ScoreDesc,
            algorithm: SearchAlgorithm::Subsequence,
            ..values_args()
        };
        for score in [
            0.0,
            1.0,
            0.1,
            1.0 / 3.0,
            std::f64::consts::FRAC_1_SQRT_2,
            f64::MIN_POSITIVE,
            1.0 - f64::EPSILON / 2.0,
            5e-324,
        ] {
            let decoded = round_trip(&args, ("node_cpu", score));
            let resume = decoded.resume_after.unwrap();
            assert_eq!(resume.score.to_bits(), score.to_bits(), "{score}");
            assert_eq!(decoded.sort_order, SearchResultOrdering::ScoreDesc);
            assert_eq!(decoded.search, "cpu OR mem");
        }
        // A score outside [0, 1] could not be resumed, so no cursor is issued.
        assert!(
            args.next_cursor(&page(&[("x", 1.5)], true)).is_none(),
            "out of range"
        );
    }

    fn encode_payload(json: &str) -> String {
        base64url::encode(json.as_bytes())
    }

    fn decode_json(json: &str, search_type: LabelSearchType) -> ValkeyResult<LabelNameSearchArgs> {
        decode_cursor_bytes(encode_payload(json).as_bytes(), search_type)
    }

    #[test]
    fn a_cursor_is_checked_as_a_fresh_request() {
        let names = LabelSearchType::Name;
        let ok = r#"{"v":1,"cmd":"label_names","after":"a"}"#;
        assert!(decode_json(ok, names).is_ok());
        let refused = [
            // Unknown keys and versions.
            r#"{"v":1,"cmd":"label_names","after":"a","extra":1}"#,
            r#"{"v":2,"cmd":"label_names","after":"a"}"#,
            r#"{"cmd":"label_names","after":"a"}"#,
            // No resume point.
            r#"{"v":1,"cmd":"label_names"}"#,
            // Another command's cursor, and a label where none is taken.
            r#"{"v":1,"cmd":"metric_names","after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","label":"job","after":"a"}"#,
            // Limits a request could not set.
            r#"{"v":1,"cmd":"label_names","limit":0,"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","limit":1001,"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","threshold":101,"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","algorithm":"noop","search":"a","after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","search":"NOT a","after":"a"}"#,
            // The fields of cursors from before the search options were renamed.
            r#"{"v":1,"cmd":"label_names","search":["a"],"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","search_expr":"a","after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","fuzzy_threshold":5,"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","filter":["{"],"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","range":{"start":0,"end":1},"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","hashtag":["{a}"],"local":true,"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","hashtag":["a,b"],"after":"a"}"#,
            // A node without LOCAL.
            r#"{"v":1,"cmd":"label_names","node":"abc","after":"a"}"#,
            // Orderings and scores that do not go together.
            r#"{"v":1,"cmd":"label_names","sort_by":"cardinality","after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","sort_by":"score","after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","sort_by":"score","sort_dir":"desc","score_after":1,"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","score_after":1,"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","sort_by":"score","score_after":1.5,"after":"a"}"#,
            r#"{"v":1,"cmd":"label_names","sort_by":"score","score_after":-0.5,"after":"a"}"#,
        ];
        for json in refused {
            assert!(decode_json(json, names).is_err(), "{json}");
        }
        let too_many: Vec<String> = (0..=crate::common::search_expr::MAX_EXPRESSION_TERMS)
            .map(|i| format!("t{i}"))
            .collect();
        let json = format!(
            r#"{{"v":1,"cmd":"label_names","search":"{}","after":"a"}}"#,
            too_many.join(" OR ")
        );
        assert!(decode_json(&json, names).is_err(), "too many terms");
        let json = r#"{"v":1,"cmd":"label_names","search":"a OR b","threshold":5,"after":"a"}"#;
        let decoded = decode_json(json, names).unwrap();
        assert_eq!((decoded.search.as_str(), decoded.threshold), ("a OR b", 5));
        // TS.LABELVALUES needs its label.
        assert!(
            decode_json(
                r#"{"v":1,"cmd":"label_values","after":"a"}"#,
                LabelSearchType::Value
            )
            .is_err()
        );
        assert!(
            decode_json(
                r#"{"v":1,"cmd":"label_values","label":"job","after":"a"}"#,
                LabelSearchType::Value
            )
            .is_ok()
        );
    }

    #[test]
    fn a_cursor_whose_filter_does_not_parse_is_invalid() {
        let json = r#"{"v":1,"cmd":"label_names","filter":["{"],"after":"a"}"#;
        let err = decode_json(json, LabelSearchType::Name).unwrap_err();
        assert!(
            matches!(err, ValkeyError::Str(text) if text == INVALID_CURSOR),
            "{err:?}"
        );
    }

    #[test]
    fn a_metric_name_cursor_keeps_the_default_limit() {
        let decoded = decode_json(
            r#"{"v":1,"cmd":"metric_names","after":"a"}"#,
            LabelSearchType::MetricName,
        )
        .unwrap();
        assert_eq!(
            decoded.series_filter.limit,
            Some(crate::series::index::SEARCH_RESULT_DEFAULT_LIMIT)
        );
    }

    #[test]
    fn cursor_text_is_bounded_and_must_be_base64url_json() {
        let names = LabelSearchType::Name;
        assert!(decode_cursor_bytes(b"not base64!", names).is_err());
        assert!(decode_cursor_bytes(encode_payload("[1]").as_bytes(), names).is_err());
        let long = vec![b'A'; MAX_CURSOR_LEN + 4];
        let err = decode_cursor_bytes(&long, names).unwrap_err();
        assert!(matches!(err, ValkeyError::Str(CURSOR_TOO_LONG)));
    }

    #[test]
    fn no_cursor_past_the_size_limit() {
        // A SEARCH of control characters: JSON writes each as six bytes.
        let args = LabelNameSearchArgs {
            search: "\u{1}".repeat(3000),
            algorithm: SearchAlgorithm::Subsequence,
            ..values_args()
        };
        assert!(args.next_cursor(&page(&[("a", 1.0)], true)).is_none());
    }

    #[test]
    fn no_cursor_when_copied_text_alone_is_past_the_limit() {
        // One long hash tag: the bound refuses it before anything is copied or encoded.
        let args = LabelNameSearchArgs {
            tags: vec!["t".repeat(MAX_CURSOR_LEN)],
            ..values_args()
        };
        assert!(args.cursor_text_len("a") * 4 / 3 > MAX_CURSOR_LEN);
        assert!(args.next_cursor(&page(&[("a", 1.0)], true)).is_none());
    }

    #[test]
    fn a_local_cursor_keeps_its_node() {
        let args = LabelNameSearchArgs {
            local: true,
            local_node: Some("node-a".into()),
            ..values_args()
        };
        let decoded = round_trip(&args, ("x", 1.0));
        assert!(decoded.local);
        assert_eq!(decoded.local_node.as_deref(), Some("node-a"));
        // Without LOCAL there is no node.
        let decoded = round_trip(&values_args(), ("x", 1.0));
        assert!(decoded.local_node.is_none());
    }

    #[test]
    fn a_cursor_is_base64url_json_that_reads_as_no_option() {
        let cursor = values_args()
            .next_cursor(&page(&[("a", 1.0)], true))
            .unwrap();
        assert!(cursor.starts_with("ey"));
        assert!(!is_search_token(cursor.as_bytes()));
        let json = base64url::decode(cursor.as_bytes()).unwrap();
        assert_eq!(
            std::str::from_utf8(&json).unwrap(),
            r#"{"v":1,"cmd":"label_values","label":"job","after":"a"}"#
        );
    }
}
