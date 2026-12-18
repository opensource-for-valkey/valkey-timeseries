use crate::aggregators::AggregationType;
use crate::commands::command_parser::{parse_inline_condition, split_aggregator_condition};
use crate::common::Timestamp;
use crate::common::logging::log_warning;
use crate::common::metrics::WarningLimit;
use crate::labels::MAX_LABELS_PER_SERIES;
use crate::parser::parse_policy_duration_ms;
use crate::series::compaction::MAX_COMPACTION_RULES_PER_SOURCE;
use crate::series::request_types::AggregatorConfig;
use crate::series::{COMPACTION_POLICY_SKIPS, CompactionRule, SeriesLink};
use regex::bytes::RegexSet;
use std::fmt::Display;
use std::sync::atomic::Ordering;
use std::sync::{LazyLock, RwLock};
use valkey_module::{ValkeyError, ValkeyResult};

#[derive(Debug, Copy, Clone, PartialEq, Hash, Eq)]
pub struct CompactionPolicy {
    /// The aggregator and, for a filtered one (`countif>5`), its condition.
    pub aggregator: AggregatorConfig,
    pub bucket_duration_ms: u64,
    pub retention_ms: u64,
    pub bucket_alignment: Timestamp,
}

impl CompactionPolicy {
    /// The destination key: `{key}_{AGG}_{bucket}[_{align}]` (`cpu_MAX_60000`, the reference
    /// naming), or `{key}_{AGG}_{OP}_{value}_{bucket}[_{align}]` for a filtered aggregator
    /// (`cpu_COUNTIF_GT_5_60000`). The condition is part of the key so policies differing only
    /// by condition get distinct destinations rather than colliding on one.
    ///
    /// Built from the source key's bytes, as RedisTimeSeries does: keys are binary-safe, and a
    /// lossy conversion mapped distinct sources (`a\xfe`, `a\xff`) to one destination.
    pub fn format_key(&self, key: impl AsRef<[u8]>) -> Vec<u8> {
        let name = self.aggregator.aggregation_name().to_ascii_uppercase();
        let mut suffix = match self.aggregator.filter() {
            Some(filter) => format!("_{name}_{}", filter.key_fragment()),
            None => format!("_{name}"),
        };
        if self.bucket_duration_ms > 0 {
            suffix.push_str(&format!("_{}", self.bucket_duration_ms));
        }
        if self.bucket_alignment > 0 {
            suffix.push_str(&format!("_{}", self.bucket_alignment));
        }
        let mut result = key.as_ref().to_vec();
        result.extend_from_slice(suffix.as_bytes());
        result
    }
}

impl Display for CompactionPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}:{}:{}",
            self.aggregator, self.bucket_duration_ms, self.retention_ms,
        )?;
        if self.bucket_alignment > 0 {
            write!(f, ":{}", self.bucket_alignment)
        } else {
            Ok(())
        }
    }
}

/// The rules `ts-compaction-policy` creates for one new series: one per destination key, in the
/// order the policies are configured.
#[derive(Debug, Default)]
pub struct PolicyRules(Vec<(Vec<u8>, (CompactionRule, u64))>);

impl PolicyRules {
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn get(&self, dest_key: impl AsRef<[u8]>) -> Option<&(CompactionRule, u64)> {
        let dest_key = dest_key.as_ref();
        self.0
            .iter()
            .find(|(key, _)| key.as_slice() == dest_key)
            .map(|(_, rule)| rule)
    }

    pub fn contains_key(&self, dest_key: impl AsRef<[u8]>) -> bool {
        self.get(dest_key).is_some()
    }

    /// The destination keys, in rule order.
    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.0.iter().map(|(key, _)| key.as_slice())
    }
}

impl std::ops::Index<&[u8]> for PolicyRules {
    type Output = (CompactionRule, u64);

    fn index(&self, dest_key: &[u8]) -> &Self::Output {
        self.get(dest_key).unwrap_or_else(|| {
            panic!(
                "no policy rule for destination {:?}",
                String::from_utf8_lossy(dest_key)
            )
        })
    }
}

impl std::ops::Index<&str> for PolicyRules {
    type Output = (CompactionRule, u64);

    fn index(&self, dest_key: &str) -> &Self::Output {
        &self[dest_key.as_bytes()]
    }
}

impl IntoIterator for PolicyRules {
    type Item = (Vec<u8>, (CompactionRule, u64));
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// The parsed `ts-compaction-policy`.
///
/// Policies keep their configured order, which is the order a new series gets its rules in and
/// which decides between two policies naming the same destination (the first wins), as on
/// RedisTimeSeries. A filtered policy (`|regex`, an extension) holds the index of its filter in
/// `filters`, which are compiled together once per configuration.
pub struct PolicyConfig {
    policies: Vec<(CompactionPolicy, Option<usize>)>,
    filters: RegexSet,
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl PolicyConfig {
    pub fn new() -> Self {
        PolicyConfig {
            policies: Vec::new(),
            filters: RegexSet::empty(),
        }
    }

    pub(crate) fn clear(&mut self) {
        *self = Self::new();
    }

    /// A configuration holding `entries` in order. Fails, leaving nothing changed, when the
    /// filters do not compile together (each one was already checked alone by the parser).
    ///
    /// Also fails when more than [`MAX_COMPACTION_RULES_PER_SOURCE`] unfiltered policies name
    /// distinct destinations: every new series would get more rules than one may hold.
    /// Filtered ones are only known to overlap per key, so the cap is applied there too (see
    /// [`note_policy_rule_cap`]).
    fn build(entries: Vec<(CompactionPolicy, Option<String>)>) -> ValkeyResult<Self> {
        let mut unfiltered: Vec<Vec<u8>> = Vec::new();
        for (policy, _) in entries.iter().filter(|(_, filter)| filter.is_none()) {
            let suffix = policy.format_key(b"");
            if !unfiltered.contains(&suffix) {
                unfiltered.push(suffix);
            }
        }
        if unfiltered.len() > MAX_COMPACTION_RULES_PER_SOURCE {
            return Err(ValkeyError::String(format!(
                "TSDB: compaction policy gives every series {} rules; at most \
                 {MAX_COMPACTION_RULES_PER_SOURCE} are allowed",
                unfiltered.len()
            )));
        }
        let mut patterns: Vec<String> = Vec::new();
        let mut policies = Vec::with_capacity(entries.len());
        for (policy, filter) in entries {
            let index = filter.map(|filter| {
                patterns
                    .iter()
                    .position(|p| *p == filter)
                    .unwrap_or_else(|| {
                        patterns.push(filter);
                        patterns.len() - 1
                    })
            });
            policies.push((policy, index));
        }
        let filters = RegexSet::new(&patterns).map_err(|e| {
            ValkeyError::String(format!("TSDB: invalid compaction regex filters: {e}"))
        })?;
        Ok(Self { policies, filters })
    }

    /// The configured policies, in order, with their filters.
    fn entries(&self) -> Vec<(CompactionPolicy, Option<String>)> {
        let patterns = self.filters.patterns();
        self.policies
            .iter()
            .map(|(policy, index)| (*policy, index.map(|i| patterns[i].clone())))
            .collect()
    }

    /// Parses `config_value` and replaces the configuration with it (`replace`) or appends it.
    /// The new configuration is built in full before it takes effect, so a failure leaves the one
    /// in effect untouched.
    pub fn add_policies_from_config(
        &mut self,
        config_value: &str,
        replace: bool,
    ) -> ValkeyResult<()> {
        let parsed = parse_compaction_policies(config_value)?;
        let mut entries = if replace { Vec::new() } else { self.entries() };
        entries.extend(parsed);
        *self = Self::build(entries)?;
        Ok(())
    }

    /// The rules a new series named `key` gets: one for each policy that applies to it, in
    /// configured order, skipping a policy whose destination an earlier one already names.
    pub fn create_compaction_rules(&self, key: impl AsRef<[u8]>) -> Option<PolicyRules> {
        if self.policies.is_empty() {
            return None;
        }
        let key = key.as_ref();
        let matched = (!self.filters.is_empty()).then(|| self.filters.matches(key));
        let mut rules: Vec<(Vec<u8>, (CompactionRule, u64))> = Vec::new();
        for (policy, filter) in &self.policies {
            if let Some(index) = filter
                && !matched.as_ref().is_some_and(|m| m.matched(*index))
            {
                continue;
            }
            let dest_key = policy.format_key(key);
            if rules.iter().any(|(existing, _)| *existing == dest_key) {
                continue;
            }
            let rule = CompactionRule {
                dest: SeriesLink::from_key(&dest_key),
                aggregator: policy.aggregator.create_aggregator(),
                bucket_duration: policy.bucket_duration_ms,
                align_timestamp: policy.bucket_alignment,
                bucket_start: None,
                has_samples: false,
                dirty: false,
            };
            rules.push((dest_key, (rule, policy.retention_ms)));
        }
        (!rules.is_empty()).then_some(PolicyRules(rules))
    }
}

/// Rate limit for [`note_cross_slot_destination`]'s warning.
static CROSS_SLOT_WARNING: WarningLimit = WarningLimit::new();

/// Counts a policy destination skipped because it would hash to another slot than its source,
/// and logs at most one warning per [`WarningLimit`] interval: with untagged keys every new
/// series would otherwise log one.
pub(crate) fn note_cross_slot_destination(source: &[u8], dest: &[u8]) {
    let total = COMPACTION_POLICY_SKIPS.fetch_add(1, Ordering::Relaxed) + 1;
    if CROSS_SLOT_WARNING.due() {
        log_warning(format!(
            "TSDB: ts-compaction-policy destination '{}' of '{}' hashes to another slot, so it was \
             not created; give the source a hash tag (e.g. '{{cpu}}.load') to keep them together. \
             {total} such destinations skipped since start (compaction_policy_skipped_total)",
            String::from_utf8_lossy(dest),
            String::from_utf8_lossy(source)
        ));
    }
}

/// Rate limit for [`note_policy_rule_cap`]'s warning.
static RULE_CAP_WARNING: WarningLimit = WarningLimit::new();

/// Counts a policy destination skipped because its source already holds
/// [`MAX_COMPACTION_RULES_PER_SOURCE`] rules (filtered policies that overlap on one key), and logs
/// at most one warning per [`WarningLimit`] interval.
pub(crate) fn note_policy_rule_cap(source: &[u8], dest: &[u8]) {
    let total = COMPACTION_POLICY_SKIPS.fetch_add(1, Ordering::Relaxed) + 1;
    if RULE_CAP_WARNING.due() {
        log_warning(format!(
            "TSDB: ts-compaction-policy destination '{}' of '{}' was not created: a series may \
             hold at most {MAX_COMPACTION_RULES_PER_SOURCE} compaction rules. {total} policy \
             destinations skipped since start (compaction_policy_skipped_total)",
            String::from_utf8_lossy(dest),
            String::from_utf8_lossy(source)
        ));
    }
}

/// Rate limit for [`note_policy_label_cap`]'s warning.
static LABEL_CAP_WARNING: WarningLimit = WarningLimit::new();

/// Counts a policy destination skipped because it would hold `count` labels, more than
/// [`MAX_LABELS_PER_SERIES`], and logs at most one warning per [`WarningLimit`] interval. No
/// `TS.CREATE` creates such a series, so a replica could not apply the destination's replicated
/// one, nor the rule after it.
pub(crate) fn note_policy_label_cap(source: &[u8], dest: &[u8], count: usize) {
    let total = COMPACTION_POLICY_SKIPS.fetch_add(1, Ordering::Relaxed) + 1;
    if LABEL_CAP_WARNING.due() {
        log_warning(format!(
            "TSDB: ts-compaction-policy destination '{}' of '{}' was not created: it would hold \
             {count} labels, and a series may hold at most {MAX_LABELS_PER_SERIES}. {total} policy \
             destinations skipped since start (compaction_policy_skipped_total)",
            String::from_utf8_lossy(dest),
            String::from_utf8_lossy(source)
        ));
    }
}

pub static COMPACTION_POLICY_CONFIG: LazyLock<RwLock<PolicyConfig>> =
    LazyLock::new(|| RwLock::new(PolicyConfig::new()));

/// A policy duration in milliseconds: `m` is milliseconds and `M` minutes (the RTS spelling),
/// in every segment of a compound value. A bare number is milliseconds.
fn parse_policy_duration(val: &str) -> ValkeyResult<u64> {
    parse_policy_duration_ms(val)
        .map(|ms| ms as u64)
        .map_err(|_| ValkeyError::String(format!("TSDB: invalid duration value: '{val}'")))
}

/// A compaction policy is a set of rules that define how to compact time series data.
/// The value from configuration is expected to be in the format:
///  `aggregation_type:bucket_duration:retention:[align_timestamp]`
///
/// E.g., `avg:60:2h:0`, `countif>5:1M:1h`
///
/// Where:
///  - `aggregation_type` is the type of aggregation to use (e.g., `avg`, `sum`, etc.), with the
///    same inline condition `TS.CREATERULE` takes (`countif>5`) for a filtered aggregator
///  - `bucket_duration` is the duration of each bucket (`m` = milliseconds, `M` = minutes,
///    `s`, `h`, `d`; a bare number is milliseconds)
///  - `retention` is the retention period, in the same units
///  - The `align_timestamp` is optional and defaults to 0 if not provided.
///
fn parse_compaction_policy(val: &str) -> ValkeyResult<CompactionPolicy> {
    let args: Vec<&str> = val.split(':').collect();
    if args.len() < 3 || args.len() > 4 {
        let msg = format!(
            "TSDB: invalid compaction policy format: '{val}'. Expected: aggregation_type:bucket_duration:retention[:align_timestamp]",
        );
        return Err(ValkeyError::String(msg));
    }
    let aggregator = parse_policy_aggregator(args[0])?;
    let Ok(bucket_duration_ms) = parse_policy_duration(args[1]) else {
        return Err(ValkeyError::String(
            "TSDB: invalid bucket duration in compaction policy".to_string(),
        ));
    };
    if bucket_duration_ms == 0 {
        return Err(ValkeyError::String(
            "TSDB: compaction policy bucket duration cannot be zero".to_string(),
        ));
    }
    let Ok(retention_ms) = parse_policy_duration(args[2]) else {
        return Err(ValkeyError::Str(
            "TSDB: invalid retention in compaction policy",
        ));
    };
    // Same redis-style duration grammar as the other fields ('m' = ms,
    // 'M' = minutes). Any alignment value is valid — bucket assignment is
    // modular, so an alignment larger than the bucket duration is simply
    // congruent to `align % bucket_duration` (RTS accepts these too).
    let bucket_alignment = if args.len() == 4 {
        match parse_policy_duration(args[3]) {
            Ok(ts) => ts as i64,
            _ => {
                return Err(ValkeyError::String(
                    "TSDB: invalid align timestamp in compaction policy".to_string(),
                ));
            }
        }
    } else {
        0 // Default align timestamp
    };

    Ok(CompactionPolicy {
        aggregator,
        bucket_duration_ms,
        retention_ms,
        bucket_alignment,
    })
}

/// Parse a policy's aggregator field with the grammar `TS.CREATERULE` uses: a bare name (`avg`)
/// or one carrying an inline condition (`countif>5`). A filtered aggregator needs its condition
/// here — the rule is replicated as `TS.CREATERULE`, which refuses one without — and an
/// aggregator that takes none must not carry one (`AggregatorConfig::new` enforces both).
fn parse_policy_aggregator(val: &str) -> ValkeyResult<AggregatorConfig> {
    let (name, cond_str) = split_aggregator_condition(val)?;
    let mut aggregation = AggregationType::try_from(name)?;
    let condition = cond_str.map(parse_inline_condition).transpose()?;
    if aggregation.is_filtered() && condition.is_none() {
        let name = aggregation.name();
        return Err(ValkeyError::String(format!(
            "TSDB: compaction policy aggregation '{name}' requires a condition \
             (e.g. '{name}>0')"
        )));
    }
    // `count>5`/`sum>5` run as countif/sumif; name them so, as the rule (and its destination key
    // and labels) will.
    if condition.is_some() {
        aggregation = match aggregation {
            AggregationType::Count => AggregationType::CountIf,
            AggregationType::Sum => AggregationType::SumIf,
            other => other,
        };
    }
    AggregatorConfig::new(aggregation, condition)
}

/// Parse a single compaction policy with optional regex filter
/// Format: `aggregation_type:bucket_duration:retention[:align_timestamp][|regex_filter]`
///
/// Examples:
/// - `avg:60:2h:0` (no filter)
/// - `avg:60:2h:0|^metrics\..*` (with filter)
/// - `sum:30:1h|cpu_.*|memory_.*` (multiple filters with OR logic)
fn parse_compaction_policy_with_filter(
    val: &str,
) -> ValkeyResult<(CompactionPolicy, Option<String>)> {
    // Split on the first pipe to separate policy from filter
    let (policy_part, filter_part) = match val.split_once('|') {
        Some((policy, filter)) => (policy, Some(filter.to_string())),
        None => (val, None),
    };

    // Parse the policy part
    let policy = parse_compaction_policy(policy_part)?;

    // Validate regex filter if present
    if let Some(ref filter) = filter_part {
        if filter.trim().is_empty() {
            return Err(ValkeyError::String(
                "TSDB: empty regex filter in compaction policy".to_string(),
            ));
        }

        // Compiled as the byte regex it is matched with (`PolicyConfig::build`), so it accepts
        // what that accepts: `(?-u:…)` byte classes such as `(?-u:\xff)`, which a text regex
        // rejects, are the only way to match a key byte that is not valid UTF-8.
        regex::bytes::Regex::new(filter)
            .map_err(|_| ValkeyError::String(format!("TSDB: invalid regex filter \"{filter}\"")))?;
    }

    Ok((policy, filter_part))
}

/// Parse multiple compaction policies with optional filters
/// Format: `policy1[|filter1];policy2[|filter2];...`
pub(crate) fn parse_compaction_policies(
    val: &str,
) -> ValkeyResult<Vec<(CompactionPolicy, Option<String>)>> {
    let policies: Vec<&str> = val.split(';').collect();
    if policies.is_empty() {
        return Err(ValkeyError::String(
            "TSDB: no compaction policies provided".to_string(),
        ));
    }

    let mut resolved_policies: Vec<(CompactionPolicy, Option<String>)> =
        Vec::with_capacity(policies.len());
    for policy_str in policies.iter() {
        if policy_str.is_empty() {
            return Err(ValkeyError::String(
                "Empty compaction policy found".to_string(),
            ));
        }

        let (policy, filter) = parse_compaction_policy_with_filter(policy_str)?;
        resolved_policies.push((policy, filter));
    }

    Ok(resolved_policies)
}

/// Add policies with filters to the global configuration
pub fn add_compaction_policies_from_config(config_value: &str, replace: bool) -> ValkeyResult<()> {
    let mut config = COMPACTION_POLICY_CONFIG.write().map_err(|_| {
        ValkeyError::Str("TSDB: failed to acquire write lock on compaction policy config")
    })?;

    config.add_policies_from_config(config_value, replace)
}

pub fn clear_compaction_policy_config() {
    let mut config = COMPACTION_POLICY_CONFIG
        .write()
        .expect("Failed to acquire write lock on compaction policy config");
    config.clear();
}

pub fn create_compaction_rules_from_config(series_key: &[u8]) -> Option<PolicyRules> {
    let compaction_config = COMPACTION_POLICY_CONFIG
        .read()
        .expect("Failed to acquire compaction policy config read lock");
    compaction_config.create_compaction_rules(series_key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregators::AggregationType;
    use crate::common::binop::ComparisonOperator;
    use crate::series::request_types::ValueComparisonFilter;

    fn create_policy(
        aggregator: AggregationType,
        bucket_duration_ms: u64,
        align_timestamp: i64,
    ) -> CompactionPolicy {
        CompactionPolicy {
            aggregator: aggregator.into(),
            bucket_duration_ms,
            retention_ms: 0, // Not used in format_key
            bucket_alignment: align_timestamp,
        }
    }

    fn hash_of<T: std::hash::Hash>(value: &T) -> u64 {
        use std::hash::{BuildHasher, RandomState};
        // One `RandomState` for every value compared, so equal values hash equal.
        static STATE: std::sync::LazyLock<RandomState> = std::sync::LazyLock::new(RandomState::new);
        STATE.hash_one(value)
    }

    #[test]
    fn equal_conditions_hash_alike_so_a_policy_set_dedupes_them() {
        let policies: Vec<CompactionPolicy> =
            parse_compaction_policies("countif>0:1M:1h;countif>-0:1M:1h;countif>0.0:1M:1h")
                .unwrap()
                .into_iter()
                .map(|(policy, _)| policy)
                .collect();
        assert!(policies.windows(2).all(|w| w[0] == w[1]));
        assert!(
            policies
                .windows(2)
                .all(|w| hash_of(&w[0]) == hash_of(&w[1]))
        );
        assert_eq!(
            policies
                .iter()
                .copied()
                .collect::<std::collections::HashSet<_>>()
                .len(),
            1
        );

        // NaN equals itself under the filter's `eq`, so it must hash alike too; distinct values
        // and operators still differ.
        let nan = ValueComparisonFilter {
            operator: ComparisonOperator::Equal,
            value: f64::NAN,
        };
        let other_nan = ValueComparisonFilter {
            value: -f64::NAN,
            ..nan
        };
        assert_eq!(nan, other_nan);
        assert_eq!(hash_of(&nan), hash_of(&other_nan));
        let one = ValueComparisonFilter {
            operator: ComparisonOperator::GreaterThan,
            value: 1.0,
        };
        let zero = ValueComparisonFilter { value: 0.0, ..one };
        assert_ne!(one, zero);
        assert_ne!(
            zero,
            ValueComparisonFilter {
                operator: ComparisonOperator::LessThan,
                ..zero
            }
        );
    }

    #[test]
    /// Make sure we can parse redis-style durations correctly.
    fn test_parse_duration_milliseconds() {
        // Test lowercase 'm' for milliseconds
        assert_eq!(parse_policy_duration("100m").unwrap(), 100);
        assert_eq!(parse_policy_duration("1m").unwrap(), 1);
        assert_eq!(parse_policy_duration("1000m").unwrap(), 1000);
        assert_eq!(parse_policy_duration("0m").unwrap(), 0);
    }

    #[test]
    /// Make sure we can parse redis-style durations correctly.
    fn test_parse_duration_minutes() {
        // Test uppercase 'M' for minutes
        assert_eq!(parse_policy_duration("1M").unwrap(), 60_000);
        assert_eq!(parse_policy_duration("5M").unwrap(), 300_000);
        assert_eq!(parse_policy_duration("60M").unwrap(), 3_600_000);
        assert_eq!(parse_policy_duration("0M").unwrap(), 0);
    }

    #[test]
    fn test_parse_policy_without_filter() {
        let (policy, filter) = parse_compaction_policy_with_filter("avg:5M:2h:10s").unwrap();
        assert_eq!(policy.aggregator, AggregationType::Avg.into());
        assert_eq!(policy.bucket_duration_ms, 300000);
        assert!(filter.is_none());
    }

    #[test]
    fn test_parse_policy_with_filter() {
        let (policy, filter) =
            parse_compaction_policy_with_filter("sum:30s:1h|^metrics\\..*").unwrap();
        assert_eq!(policy.aggregator, AggregationType::Sum.into());
        assert_eq!(policy.bucket_duration_ms, 30000);
        assert_eq!(filter.unwrap(), "^metrics\\..*");
    }

    #[test]
    fn test_parse_multiple_policies_mixed() {
        let policies =
            parse_compaction_policies("avg:1M:2h:10s;sum:5M:1h|cpu_.*;max:15s:30m|memory_.*")
                .unwrap();

        assert_eq!(policies.len(), 3);
        assert!(policies[0].1.is_none()); // No filter
        assert_eq!(policies[1].1.as_ref().unwrap(), "cpu_.*");
        assert_eq!(policies[2].1.as_ref().unwrap(), "memory_.*");
    }

    #[test]
    fn test_invalid_regex_filter() {
        let result = parse_compaction_policy_with_filter("avg:60:2h:0|[invalid");
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("invalid regex filter")
        );
    }

    #[test]
    fn test_empty_filter() {
        let result = parse_compaction_policy_with_filter("avg:60:2h:0|");
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("empty regex filter")
        );
    }

    #[test]
    fn test_format_key_basic() {
        let policy = create_policy(AggregationType::Avg, 60000, 0);
        assert_eq!(
            policy.format_key("temperature"),
            "temperature_AVG_60000".as_bytes()
        );
    }

    #[test]
    fn test_format_key_with_bucket_duration() {
        let policy = create_policy(AggregationType::Sum, 30000, 0);
        assert_eq!(
            policy.format_key("cpu_usage"),
            "cpu_usage_SUM_30000".as_bytes()
        );
    }

    #[test]
    fn test_format_key_with_both_duration_and_alignment() {
        let policy = create_policy(AggregationType::Min, 60000, 5000);
        assert_eq!(
            policy.format_key("disk_io"),
            "disk_io_MIN_60000_5000".as_bytes()
        );
    }

    #[test]
    fn test_format_key_all_aggregation_types() {
        let test_cases = vec![
            (AggregationType::Avg, "AVG"),
            (AggregationType::Sum, "SUM"),
            (AggregationType::Min, "MIN"),
            (AggregationType::Max, "MAX"),
            (AggregationType::Range, "RANGE"),
            (AggregationType::Count, "COUNT"),
            (AggregationType::StdP, "STD.P"),
            (AggregationType::VarP, "VAR.P"),
            (AggregationType::First, "FIRST"),
            (AggregationType::Last, "LAST"),
        ];

        for (aggregator, expected_name) in test_cases {
            let policy = create_policy(aggregator, 2000, 0);
            let result = policy.format_key("test");
            assert_eq!(result, format!("test_{expected_name}_2000").into_bytes());
        }
    }

    #[test]
    fn test_format_key_zero_alignment() {
        // Only align_timestamp is zero
        let policy = create_policy(AggregationType::Sum, 45000, 0);
        assert_eq!(
            policy.format_key("requests"),
            "requests_SUM_45000".as_bytes()
        );
    }

    #[test]
    fn test_format_key_unicode_characters() {
        let policy = create_policy(AggregationType::Sum, 30000, 1000);
        assert_eq!(
            policy.format_key("温度传感器"),
            "温度传感器_SUM_30000_1000".as_bytes()
        );
        assert_eq!(
            policy.format_key("señor_métrica"),
            "señor_métrica_SUM_30000_1000".as_bytes()
        );
    }

    #[test]
    fn test_format_key_case_insensitive_aggregator() {
        // Verify that aggregator names are always uppercase regardless of internal representation
        let policy = create_policy(AggregationType::Sum, 60000, 0);
        let result = String::from_utf8(policy.format_key("test")).unwrap();
        assert!(result.contains("SUM"));
        assert!(!result.contains("sum"));
        assert!(!result.contains("Sum"));
    }

    #[test]
    fn test_no_policies_configured() {
        let config = PolicyConfig::new();
        let result = config.create_compaction_rules("any_key");
        assert!(result.is_none());
    }

    #[test]
    fn test_global_policies_without_filters() {
        let mut config = PolicyConfig::new();

        // Add global policies (no filters)
        let config_str = "avg:60s:2h;sum:30s:1h";
        config.add_policies_from_config(config_str, false).unwrap();

        let rules = config.create_compaction_rules("temperature").unwrap();

        // Should have 2 rules
        assert_eq!(rules.len(), 2);

        // Check AVG rule
        assert!(rules.contains_key("temperature_AVG_60000"));
        let (avg_rule, avg_retention) = &rules["temperature_AVG_60000"];
        assert_eq!(
            avg_rule.aggregator,
            crate::aggregators::Aggregator::try_from(AggregationType::Avg).unwrap()
        );
        assert_eq!(avg_rule.bucket_duration, 60000);
        assert_eq!(avg_rule.align_timestamp, 0);
        assert_eq!(*avg_retention, 7200000); // 2h in ms

        // Check SUM rule
        assert!(rules.contains_key("temperature_SUM_30000"));
        let (sum_rule, sum_retention) = &rules["temperature_SUM_30000"];
        assert_eq!(
            sum_rule.aggregator,
            crate::aggregators::Aggregator::try_from(AggregationType::Sum).unwrap()
        );
        assert_eq!(sum_rule.bucket_duration, 30000);
        assert_eq!(sum_rule.align_timestamp, 0);
        assert_eq!(*sum_retention, 3600000); // 1h in ms
    }

    #[test]
    fn test_filtered_policies_matching_key() {
        let mut config = PolicyConfig::new();

        // Add policies with regex filters
        let config_str = "max:60s:1h:2s|^temp.*";
        config.add_policies_from_config(config_str, false).unwrap();

        // Key matches filter
        let rules = config
            .create_compaction_rules("temperature_sensor")
            .unwrap();
        assert_eq!(rules.len(), 1);

        let rule_key = "temperature_sensor_MAX_60000_2000";
        assert!(rules.contains_key(rule_key));
        let (rule, retention) = &rules[rule_key];
        assert_eq!(
            rule.aggregator,
            crate::aggregators::Aggregator::try_from(AggregationType::Max).unwrap()
        );
        assert_eq!(*retention, 3600000);
    }

    #[test]
    fn filters_match_utf8_by_character_and_other_bytes_through_byte_classes() {
        // Unicode mode, the default: `.` is one UTF-8 character, so `é` (two bytes) is one
        // `.`, and a byte that is not valid UTF-8 matches no `.`.
        let mut config = PolicyConfig::new();
        config
            .add_policies_from_config("avg:1M:1d|^a.$", false)
            .unwrap();
        assert!(config.create_compaction_rules("aé").is_some());
        assert!(config.create_compaction_rules(b"a\xff").is_none());

        // A `(?-u:…)` class matches any byte. It used to be rejected at CONFIG SET, as the
        // filter was validated as a text regex and only then compiled as a byte one.
        for filter in [r"^a(?-u:.)$", r"^a(?-u:\xff)$"] {
            let mut config = PolicyConfig::new();
            config
                .add_policies_from_config(&format!("avg:1M:1d|{filter}"), false)
                .unwrap_or_else(|e| panic!("{filter}: {e:?}"));
            let rules = config.create_compaction_rules(b"a\xff").expect(filter);
            assert!(
                rules.contains_key(b"a\xff_AVG_60000".as_slice()),
                "{filter}"
            );
        }
    }

    #[test]
    fn test_filtered_policies_non_matching_key() {
        let mut config = PolicyConfig::new();

        // Add policies with regex filters
        let config_str = "max:60s:1h:5s|^temp.*";
        config.add_policies_from_config(config_str, false).unwrap();

        // Key doesn't match filter
        let rules = config.create_compaction_rules("pressure_sensor");
        assert!(rules.is_none());
    }

    #[test]
    fn test_mixed_global_and_filtered_policies() {
        let mut config = PolicyConfig::new();

        // Add both global and filtered policies
        let config_str = "avg:60s:2h;sum:30s:1h:5s|^cpu.*";
        config.add_policies_from_config(config_str, false).unwrap();

        // Test key that matches filter - should get both global and filtered
        let rules = config.create_compaction_rules("cpu_usage").unwrap();
        assert_eq!(rules.len(), 2);

        // Should have global AVG rule
        assert!(rules.contains_key("cpu_usage_AVG_60000"));

        // Should have filtered SUM rule
        assert!(rules.contains_key("cpu_usage_SUM_30000_5000"));
    }

    #[test]
    fn test_mixed_policies_non_matching_key() {
        let mut config = PolicyConfig::new();

        // Add both global and filtered policies
        let config_str = "avg:60s:2h;sum:30s:1h|^cpu.*";
        config.add_policies_from_config(config_str, false).unwrap();

        // Test key that doesn't match filter - should only get global
        let rules = config.create_compaction_rules("memory_usage").unwrap();
        assert_eq!(rules.len(), 1);

        // Should only have global AVG rule
        assert!(rules.contains_key("memory_usage_AVG_60000"));
        assert!(!rules.contains_key("memory_usage_SUM_30000"));
    }

    #[test]
    fn test_multiple_filters_different_patterns() {
        let mut config = PolicyConfig::new();

        // Add policies with different filter patterns
        let config_str = "max:60s:1h|^temp.*;min:30s:30m|^pressure.*";
        config.add_policies_from_config(config_str, false).unwrap();

        // Test key matching first filter
        let temp_rules = config.create_compaction_rules("temperature").unwrap();
        assert_eq!(temp_rules.len(), 1);
        assert!(temp_rules.contains_key("temperature_MAX_60000"));

        // Test key matching the second filter
        let pressure_rules = config.create_compaction_rules("pressure_gauge").unwrap();
        assert_eq!(pressure_rules.len(), 1);
        assert!(pressure_rules.contains_key("pressure_gauge_MIN_30000"));

        // Test key matching neither filter
        let cpu_rules = config.create_compaction_rules("cpu_usage");
        assert!(cpu_rules.is_none());
    }

    #[test]
    fn test_multiple_policies_same_filter() {
        let mut config = PolicyConfig::new();

        // Add multiple policies with the same filter
        let config_str = "avg:60s:2h|^metrics.*;sum:30s:1h|^metrics.*";
        config.add_policies_from_config(config_str, false).unwrap();

        let rules = config.create_compaction_rules("metrics_cpu").unwrap();
        assert_eq!(rules.len(), 2);

        assert!(rules.contains_key("metrics_cpu_AVG_60000"));
        assert!(rules.contains_key("metrics_cpu_SUM_30000"));
    }

    #[test]
    fn test_complex_regex_patterns() {
        let mut config = PolicyConfig::new();

        // Add policies with complex regex patterns
        let config_str = r#"avg:60s:1h|^(temp|cpu)_.*$;max:30s:30m|.*_sensor$"#;
        config.add_policies_from_config(config_str, false).unwrap();

        // Test keys matching the first pattern
        let temp_rules = config.create_compaction_rules("temp_indoor").unwrap();
        assert_eq!(temp_rules.len(), 1);
        assert!(temp_rules.contains_key("temp_indoor_AVG_60000"));

        let cpu_rules = config.create_compaction_rules("cpu_load").unwrap();
        assert_eq!(cpu_rules.len(), 1);
        assert!(cpu_rules.contains_key("cpu_load_AVG_60000"));

        // Test key matching the second pattern
        let sensor_rules = config.create_compaction_rules("humidity_sensor").unwrap();
        assert_eq!(sensor_rules.len(), 1);
        assert!(sensor_rules.contains_key("humidity_sensor_MAX_30000"));

        // Test key matching both patterns
        let both_rules = config.create_compaction_rules("temp_sensor").unwrap();
        assert_eq!(both_rules.len(), 2);
        assert!(both_rules.contains_key("temp_sensor_AVG_60000"));
        assert!(both_rules.contains_key("temp_sensor_MAX_30000"));
    }

    #[test]
    fn test_rule_properties_are_correct() {
        let mut config = PolicyConfig::new();

        let config_str = "std.p:45s:90M:5000|^test.*";
        config.add_policies_from_config(config_str, false).unwrap();

        let rules = config.create_compaction_rules("test_key").unwrap();
        assert_eq!(rules.len(), 1);

        let rule_key = "test_key_STD.P_45000_5000";
        let (rule, retention) = &rules[rule_key];

        // Check all rule properties
        assert_eq!(rule.dest, SeriesLink::from_key(rule_key.as_bytes()));
        assert_eq!(
            rule.aggregator,
            crate::aggregators::Aggregator::try_from(AggregationType::StdP).unwrap()
        );
        assert_eq!(rule.bucket_duration, 45000); // 45s in ms
        assert_eq!(rule.align_timestamp, 5000);
        assert!(rule.bucket_start.is_none()); // Should be None initially
        assert_eq!(*retention, 5400000); // 90m in ms
    }

    #[test]
    fn test_duplicate_policies_same_config() {
        let mut config = PolicyConfig::new();

        // This should work fine - same policy applied to different keys
        let config_str = "avg:60s:1h|^temp.*;avg:60s:1h|^cpu.*";
        config.add_policies_from_config(config_str, false).unwrap();

        let temp_rules = config.create_compaction_rules("temp_1").unwrap();
        let cpu_rules = config.create_compaction_rules("cpu_1").unwrap();

        assert_eq!(temp_rules.len(), 1);
        assert_eq!(cpu_rules.len(), 1);
    }

    #[test]
    fn test_special_characters_in_key() {
        let mut config = PolicyConfig::new();

        let config_str = "sum:30s:1h|.*sensor.*";
        config.add_policies_from_config(config_str, false).unwrap();

        let test_keys = vec![
            "temp-sensor",
            "pressure.sensor",
            "humidity_sensor",
            "sensor:outdoor",
            "sensor with spaces",
        ];

        for key in test_keys {
            let rules = config.create_compaction_rules(key);
            assert!(rules.is_some(), "Rules should exist for key: {key}");
            let rules = rules.unwrap();
            assert_eq!(rules.len(), 1);

            let expected_key = format!("{key}_SUM_30000");
            assert!(rules.contains_key(&expected_key));
        }
    }

    #[test]
    fn test_special_regex_characters_in_keys() {
        let mut config = PolicyConfig::new();
        let policy_str = r"avg:10s:1h|^app\.prod\..*"; // Escaped dots to match literal dots

        config.add_policies_from_config(policy_str, false).unwrap();

        let test_cases = vec![
            ("app.prod.latency", true),   // Should match (literal dots)
            ("app.prod.cpu.usage", true), // Should match
            ("appXprodXlatency", false),  // Should not match (X instead of .)
            ("app-prod-latency", false),  // Should not match (- instead of .)
            ("app.dev.latency", false),   // Should not match (dev instead of prod)
        ];

        for (key, should_match) in test_cases {
            let rules = config.create_compaction_rules(key);
            if should_match {
                assert!(rules.is_some(), "Expected match for key: {key}");
            } else {
                assert!(rules.is_none(), "Expected no match for key: {key}");
            }
        }
    }

    #[test]
    fn test_case_sensitive_regex_matching() {
        let mut config = PolicyConfig::new();

        let config_str = "avg:60s:1h|^TEMP.*";
        config.add_policies_from_config(config_str, false).unwrap();

        // Should match
        let upper_rules = config.create_compaction_rules("TEMPERATURE");
        assert!(upper_rules.is_some());

        // Should not match (case-sensitive)
        let lower_rules = config.create_compaction_rules("temperature");
        assert!(lower_rules.is_none());
    }

    #[test]
    fn test_replace_vs_append_policies() {
        let mut config = PolicyConfig::new();

        // Add initial policy
        let config_str1 = "avg:60s:1h";
        config.add_policies_from_config(config_str1, false).unwrap();

        let rules1 = config.create_compaction_rules("test").unwrap();
        assert_eq!(rules1.len(), 1);

        // Append another policy
        let config_str2 = "sum:30s:30m";
        config.add_policies_from_config(config_str2, false).unwrap();

        let rules2 = config.create_compaction_rules("test").unwrap();
        assert_eq!(rules2.len(), 2); // Should have both

        // Replace with the new policy
        let config_str3 = "max:45s:45m:0";
        config.add_policies_from_config(config_str3, true).unwrap();

        let rules3 = config.create_compaction_rules("test").unwrap();
        assert_eq!(rules3.len(), 1); // Should only have the new one
        assert!(rules3.contains_key("test_MAX_45000"));
    }

    fn dest_keys(config: &PolicyConfig, key: &str) -> Vec<String> {
        config
            .create_compaction_rules(key)
            .map(|rules| {
                rules
                    .keys()
                    .map(|k| String::from_utf8_lossy(k).into_owned())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Rules are created in the order the policies are configured, as RedisTimeSeries does:
    /// `TS.INFO` lists them in that order, and with them their destinations are created and
    /// replicated in that order.
    #[test]
    fn rules_follow_the_configured_order() {
        let mut config = PolicyConfig::new();
        for (policy, expected) in [
            (
                "max:1M:1d;avg:1M:1d;min:1M:1d",
                ["k_MAX_60000", "k_AVG_60000", "k_MIN_60000"],
            ),
            (
                "min:1M:1d;max:1M:1d;avg:1M:1d",
                ["k_MIN_60000", "k_MAX_60000", "k_AVG_60000"],
            ),
            (
                "min:1M:1d|^k;max:1M:1d;avg:1M:1d|k",
                ["k_MIN_60000", "k_MAX_60000", "k_AVG_60000"],
            ),
        ] {
            config.add_policies_from_config(policy, true).unwrap();
            for _ in 0..20 {
                assert_eq!(dest_keys(&config, "k"), expected, "{policy}");
            }
        }
    }

    /// Two policies that name the same destination (they differ only in retention) give one
    /// rule, from the first configured, as on RedisTimeSeries. It used to depend on hash order.
    #[test]
    fn the_first_policy_for_a_destination_wins() {
        let mut config = PolicyConfig::new();
        for (policy, retention) in [
            ("avg:1M:1d;avg:1M:7d|^important", 86_400_000),
            ("avg:1M:7d|^important;avg:1M:1d", 604_800_000),
            ("avg:1M:1d;avg:1M:7d", 86_400_000),
            ("avg:1M:1d;avg:1M:1d", 86_400_000),
        ] {
            config.add_policies_from_config(policy, true).unwrap();
            for _ in 0..20 {
                let rules = config.create_compaction_rules("important:1").unwrap();
                assert_eq!(rules.len(), 1, "{policy}");
                let (_, kept) = &rules["important:1_AVG_60000"];
                assert_eq!(*kept, retention, "{policy}");
            }
        }
    }

    /// Keys are binary-safe: a destination is the source's bytes plus the suffix, and a filter
    /// matches the raw bytes. Converting lossily mapped `a\xfe` and `a\xff` to one destination.
    #[test]
    fn destinations_and_filters_use_the_raw_key_bytes() {
        let mut config = PolicyConfig::new();
        config
            .add_policies_from_config("avg:1M:1d;max:1M:1d|^a", true)
            .unwrap();
        for key in [&b"a\xfe"[..], b"a\xff"] {
            let rules = config.create_compaction_rules(key).unwrap();
            let mut expected = vec![key.to_vec(), key.to_vec()];
            expected[0].extend_from_slice(b"_AVG_60000");
            expected[1].extend_from_slice(b"_MAX_60000");
            assert_eq!(rules.keys().collect::<Vec<_>>(), expected, "{key:?}");
            let (rule, _) = &rules[&expected[1][..]];
            assert_eq!(rule.dest.key(), &expected[1][..]);
        }
        assert_eq!(
            config.create_compaction_rules(b"b\xff").unwrap().len(),
            1,
            "the filter does not match"
        );
    }

    /// A replacement whose filter does not compile leaves the previous policy in effect. It used
    /// to clear first, so the failure left an empty or partial configuration while the stored
    /// parameter text kept the old value.
    #[test]
    fn a_failed_replacement_keeps_the_previous_policy() {
        let mut config = PolicyConfig::new();
        config
            .add_policies_from_config("max:1M:1h;min:1M:1h|^k", true)
            .unwrap();
        assert!(
            config
                .add_policies_from_config("avg:1M:1h|^k;sum:1M:1h|([", true)
                .is_err()
        );
        assert_eq!(dest_keys(&config, "k"), ["k_MAX_60000", "k_MIN_60000"]);
    }

    /// Unfiltered policies apply to every series, so more than a series may hold is refused
    /// up front, appended or not, and the policy in force is kept. Repeats of one destination
    /// count once, and filtered policies are capped where they are applied instead.
    #[test]
    fn more_unfiltered_policies_than_a_series_may_hold_are_refused() {
        let policy = |count: usize| {
            (1..=count)
                .map(|minutes| format!("avg:{minutes}M:1h"))
                .collect::<Vec<_>>()
                .join(";")
        };
        let mut config = PolicyConfig::new();
        config
            .add_policies_from_config(&policy(MAX_COMPACTION_RULES_PER_SOURCE), true)
            .unwrap();
        assert!(
            config
                .add_policies_from_config(&policy(MAX_COMPACTION_RULES_PER_SOURCE + 1), true)
                .is_err()
        );
        assert!(config.add_policies_from_config("max:1M:1h", false).is_err());
        assert_eq!(config.policies.len(), MAX_COMPACTION_RULES_PER_SOURCE);

        // The same destination again is not another rule.
        config
            .add_policies_from_config("avg:1M:1h;avg:1M:1h", false)
            .unwrap();
        // Filtered policies may outnumber the cap: they need not overlap on any one key.
        let filtered = (0..MAX_COMPACTION_RULES_PER_SOURCE * 2)
            .map(|i| format!("max:{}M:1h|^m{i}$", i + 1))
            .collect::<Vec<_>>()
            .join(";");
        config.add_policies_from_config(&filtered, false).unwrap();
    }
}

#[cfg(test)]
mod rts_grammar_parity {
    use super::*;

    /// RTS 8.6 accepts every one of these policy strings (verified black-box
    /// against the pinned reference image; compat plan §7.1). `twa` variants
    /// are excluded — the TWA aggregator itself is not implemented yet.
    #[test]
    fn accepts_rts_grammar() {
        for s in [
            "max:1M:1h",
            "avg:2h:10d",
            "avg:2h:10d:2d", // alignment larger than the bucket (modular)
            "std.p:1m:1h",
            "avg:1h:0", // zero retention
            "max:1M:1h;min:10s:5d",
            "max:1M:1h;min:10s:5d:5m",
        ] {
            assert!(
                parse_compaction_policies(s).is_ok(),
                "RTS accepts {s:?}; our parser rejected it"
            );
        }
    }

    const FILTERED_AGGREGATIONS: [&str; 6] = ["all", "any", "countif", "sumif", "share", "none"];

    #[test]
    fn accepts_every_filtered_aggregation_with_a_condition() {
        for name in FILTERED_AGGREGATIONS {
            let agg = AggregationType::try_from(name).unwrap();
            assert!(agg.is_filtered(), "{name} is expected to need a condition");
            for (spec, policy) in [
                (format!("{name}>5"), format!("{name}>5:1M:1h")),
                (format!("{name}<=-2.5"), format!("{name}<=-2.5:1M:1h|^cpu")),
            ] {
                let parsed =
                    parse_compaction_policies(&policy).unwrap_or_else(|e| panic!("{policy}: {e}"));
                let config = parsed[0].0.aggregator;
                assert_eq!(config.aggregation_type(), agg, "{policy}");
                assert!(config.filter().is_some(), "{policy}");
                // Display renders the AGGREGATION argument the rule replicates with.
                assert_eq!(config.to_string(), spec, "{policy}");
            }
        }
    }

    #[test]
    fn rejects_filtered_aggregation_without_condition() {
        for name in FILTERED_AGGREGATIONS {
            for policy in [format!("{name}:1M:1h"), format!("{name}:1M:1h|^cpu")] {
                let err = parse_compaction_policies(&policy)
                    .expect_err("a filtered aggregation needs a condition")
                    .to_string();
                assert!(err.contains(name), "{policy}: {err}");
                assert!(err.contains("requires a condition"), "{policy}: {err}");
            }
        }
    }

    #[test]
    fn filtered_aggregation_without_condition_rejects_the_whole_policy() {
        let mut config = PolicyConfig::new();
        config
            .add_policies_from_config("max:1M:1h", true)
            .expect("valid policy");
        assert!(
            config
                .add_policies_from_config("avg:1M:1h;countif:2M:1h;min:1M:1h", true)
                .is_err()
        );
        // Parsing fails before anything is replaced: the previous policy stays in effect.
        let rules = config
            .create_compaction_rules("k")
            .expect("previous policy kept");
        assert_eq!(rules.keys().collect::<Vec<_>>(), vec![&b"k_MAX_60000"[..]]);
    }

    #[test]
    fn rejects_malformed_or_unsupported_conditions() {
        for policy in [
            "avg>5:1M:1h",     // avg takes no condition
            "max<=0:1M:1h",    // nor does max
            "countif>:1M:1h",  // missing value
            "countif>x:1M:1h", // non-numeric value
            "countif=5:1M:1h", // `=` is not an operator (`==` is)
            ">5:1M:1h",        // condition without an aggregator
        ] {
            assert!(
                parse_compaction_policies(policy).is_err(),
                "{policy} should be rejected"
            );
        }
    }

    #[test]
    fn conditional_count_and_sum_become_their_if_variants() {
        for (policy, expected) in [
            ("count>0:1M:1h", AggregationType::CountIf),
            ("sum!=0:1M:1h", AggregationType::SumIf),
        ] {
            let parsed = parse_compaction_policies(policy).unwrap();
            assert_eq!(
                parsed[0].0.aggregator.aggregation_type(),
                expected,
                "{policy}"
            );
        }
        // Spelled either way, the policy is the same one.
        assert_eq!(
            parse_compaction_policies("count>0:1M:1h").unwrap()[0].0,
            parse_compaction_policies("countif>0:1M:1h").unwrap()[0].0,
        );
    }

    #[test]
    fn filtered_policy_builds_a_rule_with_its_condition() {
        let mut config = PolicyConfig::new();
        config
            .add_policies_from_config("countif>5:1M:1h;countif<0:1M:1h;share>=1e300:1M:1h", true)
            .expect("valid policy");
        let rules = config.create_compaction_rules("k").expect("rules");
        let mut keys: Vec<String> = rules
            .keys()
            .map(|k| String::from_utf8_lossy(k).into_owned())
            .collect();
        keys.sort();
        // Policies differing only by condition get distinct destinations.
        assert_eq!(
            keys,
            vec![
                "k_COUNTIF_GT_5_60000",
                "k_COUNTIF_LT_0_60000",
                "k_SHARE_GTE_1e300_60000",
            ]
        );
        let (rule, retention) = &rules["k_COUNTIF_GT_5_60000"];
        assert_eq!(*retention, 3_600_000);
        assert_eq!(rule.aggregator.aggregation_type(), AggregationType::CountIf);
        let condition = rule.aggregator.condition().expect("a condition");
        assert_eq!(condition.to_string(), ">5");
    }

    #[test]
    fn filtered_condition_round_trips_through_its_rendering() {
        // The replicated TS.CREATERULE carries the rendered condition; a replica parsing it
        // must rebuild exactly the primary's filter.
        for value in [5.0, -2.5, 0.1, 1e300, 1e-300, f64::MAX, f64::MIN_POSITIVE] {
            let policy = format!("sumif>={value:?}:1M:1h");
            let config = parse_compaction_policies(&policy).unwrap()[0].0.aggregator;
            let rendered = config.to_string();
            let (_, cond) = split_aggregator_condition(&rendered).unwrap();
            let reparsed = parse_inline_condition(cond.unwrap()).unwrap();
            assert_eq!(reparsed.value.to_bits(), value.to_bits(), "{rendered}");
            assert_eq!(Some(reparsed), config.filter(), "{rendered}");
        }
    }

    #[test]
    fn accepts_every_unfiltered_aggregation() {
        for name in [
            "avg", "count", "countall", "countnan", "first", "increase", "irate", "last", "min",
            "max", "range", "rate", "std.s", "std.p", "sum", "var.s", "var.p",
        ] {
            assert!(!AggregationType::try_from(name).unwrap().is_filtered());
            assert!(
                parse_compaction_policies(&format!("{name}:1M:1h")).is_ok(),
                "{name} should be accepted"
            );
        }
    }

    #[test]
    fn rejects_invalid_grammar() {
        for s in ["max:1M", "max", "bogus:x:y"] {
            assert!(
                parse_compaction_policies(s).is_err(),
                "RTS rejects {s:?}; our parser accepted it"
            );
        }
    }
}
