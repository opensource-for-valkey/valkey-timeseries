use crate::aggregators::{
    Aggregator, AllAggregator, AnyAggregator, CountIfAggregator, NoneAggregator, ShareAggregator,
    SumIfAggregator,
};
use crate::common::binop::ComparisonOperator;
use crate::common::hash::hash_f64;
use crate::common::{MultiSample, Sample, Timestamp};
use crate::labels::filters::SeriesSelector;
use crate::labels::{Label, MetricName};
use crate::series::chunks::{ChunkOps, TimeSeriesChunk};
use crate::series::{DateRange, TimestampRange, ValueFilter};
use get_size2::GetSize;
use smallvec::{SmallVec, smallvec};
use std::fmt::Display;
use std::hash::Hash;
use std::sync::Arc;
use valkey_module::{RedisModuleIO, ValkeyError, ValkeyResult, ValkeyString};

pub use crate::aggregators::{AggregationType, BucketAlignment, BucketTimestamp};
use crate::common::rdb::{rdb_load_f64, rdb_load_u8, rdb_save_f64, rdb_save_u8};

#[derive(Debug, Copy, Clone, GetSize)]
pub struct ValueComparisonFilter {
    pub operator: ComparisonOperator,
    pub value: f64,
}

impl ValueComparisonFilter {
    pub(crate) fn save_to_rdb(&self, rdb: *mut RedisModuleIO) {
        let op = self.operator as u8;
        rdb_save_u8(rdb, op);
        rdb_save_f64(rdb, self.value);
    }

    pub fn load_from_rdb(rdb: *mut RedisModuleIO) -> ValkeyResult<Self> {
        let op_byte = rdb_load_u8(rdb)?;
        let operator: ComparisonOperator = op_byte.try_into()?;
        let value = rdb_load_f64(rdb)?;
        Ok(Self { operator, value })
    }
}

impl Hash for ValueComparisonFilter {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.operator.hash(state);
        // `eq` compares with `==`, under which `-0.0` equals `0.0` (and every comparison against
        // the two agrees), so they must hash alike or `countif>0` and `countif>-0` both survive a
        // policy set's dedupe. Normalized here rather than in `hash_f64`, which also digests
        // stored samples, where a stored `-0.0` and `0.0` are different values. NaN is already
        // canonicalized by `hash_f64`, matching `eq`'s NaN == NaN.
        let value = if self.value == 0.0 { 0.0 } else { self.value };
        hash_f64(value, state);
    }
}

impl PartialEq for ValueComparisonFilter {
    fn eq(&self, other: &Self) -> bool {
        self.operator == other.operator
            && (self.value.is_nan() && other.value.is_nan() || self.value == other.value)
    }
}

// Reflexive: `eq` treats a NaN comparand as equal to itself.
impl Eq for ValueComparisonFilter {}

/// The inline-condition suffix `parse_inline_condition` accepts (`>5`, `!=-1.5`); the value
/// round-trips exactly, so a replica parsing it rebuilds the same filter.
impl Display for ValueComparisonFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}{}", self.operator, format_comparand(self.value))
    }
}

impl ValueComparisonFilter {
    /// A key-name fragment for this condition, e.g. `GT_5` for `>5`: the operator spelled out
    /// so a derived key holds no comparison characters.
    pub fn key_fragment(&self) -> String {
        let op = match self.operator {
            ComparisonOperator::Equal => "EQ",
            ComparisonOperator::NotEqual => "NE",
            ComparisonOperator::GreaterThan => "GT",
            ComparisonOperator::GreaterThanOrEqual => "GTE",
            ComparisonOperator::LessThan => "LT",
            ComparisonOperator::LessThanOrEqual => "LTE",
        };
        format!("{op}_{}", format_comparand(self.value))
    }
}

/// Shortest exact rendering of a condition value: plain decimal (`5`, `0.25`), or exponent form
/// where the decimal would run to hundreds of digits (`1e300`). Both parse back as the same f64.
fn format_comparand(value: f64) -> String {
    let debug = format!("{value:?}");
    if debug.contains('e') {
        debug
    } else {
        format!("{value}")
    }
}

impl Default for ValueComparisonFilter {
    fn default() -> Self {
        Self {
            operator: ComparisonOperator::NotEqual,
            value: f64::NAN,
        }
    }
}

impl ValueComparisonFilter {
    pub fn compare(&self, sample_value: f64) -> bool {
        self.operator.compare(sample_value, self.value)
    }
}

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub struct AggregatorConfig {
    pub(crate) aggregation: AggregationType,
    pub(crate) value_filter: Option<ValueComparisonFilter>,
}

impl AggregatorConfig {
    pub fn new(
        aggregation: AggregationType,
        value_filter: Option<ValueComparisonFilter>,
    ) -> ValkeyResult<Self> {
        if aggregation.is_filtered() && value_filter.is_none() {
            return Err(ValkeyError::Str("TSDB: missing condition for aggregator"));
        } else if !(aggregation.is_filtered() || aggregation.has_filtered_variant())
            && value_filter.is_some()
        {
            return Err(ValkeyError::Str(
                "TSDB: aggregation type does not support a filter condition",
            ));
        }
        Ok(Self {
            aggregation,
            value_filter,
        })
    }

    pub fn aggregation_type(&self) -> AggregationType {
        self.aggregation
    }

    pub fn aggregation_name(&self) -> &'static str {
        self.aggregation.name()
    }

    pub fn filter(&self) -> Option<ValueComparisonFilter> {
        self.value_filter
    }

    pub fn create_aggregator(&self) -> Aggregator {
        // `new` is the only constructor: it gives every filtered type a condition and refuses one
        // on a type that cannot take it, so neither `expect` can fire.
        let Some(filter) = self.value_filter else {
            return Aggregator::try_from(self.aggregation)
                .expect("AggregatorConfig::new gives every filtered aggregator a condition");
        };
        let (op, value) = (filter.operator, filter.value);
        match self.aggregation {
            AggregationType::All => Aggregator::All(AllAggregator::new(op, value)),
            AggregationType::Any => Aggregator::Any(AnyAggregator::new(op, value)),
            AggregationType::Count | AggregationType::CountIf => {
                Aggregator::CountIf(CountIfAggregator::new(op, value))
            }
            AggregationType::None => Aggregator::None(NoneAggregator::new(op, value)),
            AggregationType::Share => Aggregator::Share(ShareAggregator::new(op, value)),
            AggregationType::Sum | AggregationType::SumIf => {
                Aggregator::SumIf(SumIfAggregator::new(op, value))
            }
            other => unreachable!("AggregatorConfig::new refuses a condition on {other}"),
        }
    }
}

/// The `AGGREGATION` argument that recreates this config: `avg`, or `countif>5` with its
/// inline condition.
impl Display for AggregatorConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.aggregation.name())?;
        if let Some(filter) = &self.value_filter {
            write!(f, "{filter}")?;
        }
        Ok(())
    }
}

impl Default for AggregatorConfig {
    fn default() -> Self {
        Self {
            aggregation: AggregationType::Avg,
            value_filter: None,
        }
    }
}

/// Test shorthand for an unconditional config. Production goes through [`AggregatorConfig::new`],
/// which refuses a filtered type without its condition; this does not check.
#[cfg(test)]
impl From<AggregationType> for AggregatorConfig {
    fn from(aggregation: AggregationType) -> Self {
        Self {
            aggregation,
            value_filter: None,
        }
    }
}

/// Hard cap on the number of aggregators in one AGGREGATION clause.
pub const MAX_AGGREGATIONS: usize = 16;

#[derive(Debug, Clone, PartialEq)]
pub struct AggregationOptions {
    /// 1..=MAX_AGGREGATIONS entries; index = output column order.
    pub aggregations: SmallVec<[AggregatorConfig; 2]>,
    pub bucket_duration: u64,
    pub timestamp_output: BucketTimestamp,
    pub alignment: BucketAlignment,
    pub report_empty: bool,
}

/// A filter that can be either inclusive or exclusive over a date range.
/// Used primarily in metadata queries.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MetaDateRangeFilter {
    Includes(DateRange),
    Excludes(DateRange),
}

impl Default for MetaDateRangeFilter {
    fn default() -> Self {
        MetaDateRangeFilter::Includes(DateRange::default())
    }
}

impl Display for MetaDateRangeFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MetaDateRangeFilter::Includes(range) => {
                write!(f, "[{} .. {}]", range.start, range.end)
            }
            MetaDateRangeFilter::Excludes(range) => {
                write!(f, "NOT IN [{} .. {}]", range.start, range.end)
            }
        }
    }
}

impl MetaDateRangeFilter {
    pub fn new(start: Timestamp, end: Timestamp) -> ValkeyResult<Self> {
        Ok(MetaDateRangeFilter::Includes(DateRange { start, end }))
    }

    pub fn excludes(start: Timestamp, end: Timestamp) -> ValkeyResult<Self> {
        Ok(MetaDateRangeFilter::Excludes(DateRange { start, end }))
    }

    pub fn range(&self) -> (Timestamp, Timestamp) {
        match self {
            MetaDateRangeFilter::Includes(range) => (range.start, range.end),
            MetaDateRangeFilter::Excludes(range) => (range.start, range.end),
        }
    }

    pub fn is_exclude(&self) -> bool {
        matches!(self, MetaDateRangeFilter::Excludes(_))
    }
}

impl From<TimestampRange> for MetaDateRangeFilter {
    fn from(value: TimestampRange) -> Self {
        let (start, end) = value.get_timestamps(None);
        MetaDateRangeFilter::Includes(DateRange { start, end })
    }
}

impl Default for AggregationOptions {
    fn default() -> Self {
        Self {
            aggregations: smallvec![AggregatorConfig::default()],
            bucket_duration: 60_000, // default 1 minute
            timestamp_output: BucketTimestamp::Start,
            alignment: BucketAlignment::Default,
            report_empty: false,
        }
    }
}

impl AggregationOptions {
    /// The first (or only) aggregator of the clause.
    pub fn primary(&self) -> &AggregatorConfig {
        self.aggregations
            .first()
            .expect("AggregationOptions.aggregations must contain at least one entry")
    }

    pub fn is_multi(&self) -> bool {
        self.aggregations.len() > 1
    }

    /// Whether any column [`AggregationType::reads_neighbors`].
    pub fn reads_neighbors(&self) -> bool {
        self.aggregations
            .iter()
            .any(|config| config.aggregation.reads_neighbors())
    }

    pub fn create_aggregator(&self) -> Aggregator {
        self.primary().create_aggregator()
    }

    /// One stateful aggregator per list entry, in output column order.
    pub fn create_aggregators(&self) -> SmallVec<[Aggregator; 2]> {
        self.aggregations
            .iter()
            .map(|config| config.create_aggregator())
            .collect()
    }
}

#[derive(Default, Clone, Debug)]
pub struct MatchFilterOptions {
    pub date_range: Option<MetaDateRangeFilter>,
    pub matchers: Vec<SeriesSelector>,
    pub limit: Option<usize>,
}

impl From<Vec<SeriesSelector>> for MatchFilterOptions {
    fn from(matchers: Vec<SeriesSelector>) -> Self {
        Self {
            matchers,
            ..Default::default()
        }
    }
}

impl From<SeriesSelector> for MatchFilterOptions {
    fn from(matcher: SeriesSelector) -> Self {
        Self {
            matchers: vec![matcher],
            ..Default::default()
        }
    }
}

#[derive(Debug, Clone)]
pub struct RangeGroupingOptions {
    pub aggregation: AggregatorConfig,
    pub group_label: String,
}

#[derive(Debug, Default, Clone)]
pub struct RangeOptions {
    pub date_range: TimestampRange,
    pub count: Option<usize>,
    pub latest: bool,
    pub aggregation: Option<AggregationOptions>,
    pub timestamp_filter: Option<Vec<Timestamp>>,
    pub value_filter: Option<ValueFilter>,
}

impl RangeOptions {
    /// See [`AggregationOptions::reads_neighbors`].
    pub fn reads_neighbors(&self) -> bool {
        self.aggregation
            .as_ref()
            .is_some_and(AggregationOptions::reads_neighbors)
    }

    pub fn get_timestamp_range(&self) -> (Timestamp, Timestamp) {
        self.date_range.get_timestamps(None)
    }

    pub fn with_range(start_ts: Timestamp, end_ts: Timestamp) -> ValkeyResult<Self> {
        Ok(Self {
            date_range: TimestampRange::from_timestamps(start_ts, end_ts)?,
            ..Default::default()
        })
    }
}

#[derive(Debug, Default, Clone)]
pub struct MRangeOptions {
    pub range: RangeOptions,
    pub filters: Vec<SeriesSelector>,
    pub with_labels: bool,
    /// Shared with every series of the reply ([`ReplyLabels`]), which reads its labels by them.
    pub selected_labels: Arc<[String]>,
    pub tags: Vec<String>,
    /// `LOCAL`: answer from this node alone, skipping the cluster fan-out.
    pub local: bool,
    pub grouping: Option<RangeGroupingOptions>,
    pub is_reverse: bool,
    /// Set on a shard, whose `is_reverse` is cleared because it streams ascending for the
    /// coordinator to reverse: the reply is still newest-first, and EMPTY depends on that.
    pub reply_reverse: bool,
    /// `EXCLUDEEMPTY`: drop matched series that report no samples/buckets for the
    /// query. Mutually exclusive with `grouping` (rejected at parse time).
    pub exclude_empty: bool,
}

/// TS.NRANGE / TS.NREVRANGE: a range over an explicit list of keys, pivoted so
/// that each reply row is one timestamp followed by one value per requested
/// column.
///
/// Key order is significant and duplicates are allowed — the reply has one
/// column block per `keys` entry, in the order given — so this holds the keys
/// verbatim rather than a set.
#[derive(Debug, Default, Clone)]
pub struct NRangeOptions {
    /// Shared range parameters. `range.aggregation` is unused: TS.NRANGE takes
    /// one aggregation clause per key, held in [`Self::aggregations`].
    pub range: RangeOptions,
    pub keys: Vec<ValkeyString>,
    /// Empty in raw mode; otherwise exactly one entry per key, in key order.
    /// The syntax has a single `bucketDuration`/`ALIGN`/`BUCKETTIMESTAMP`/`EMPTY`,
    /// so every entry carries the same bucket parameters and they differ only in
    /// their aggregator list.
    pub aggregations: Vec<AggregationOptions>,
    pub is_reverse: bool,
}

impl NRangeOptions {
    /// The aggregation clause requested for key `index`, or `None` in raw mode.
    pub fn aggregation_for(&self, index: usize) -> Option<&AggregationOptions> {
        self.aggregations.get(index)
    }

    /// Number of reply columns contributed by key `index`: one per aggregator
    /// under `AGGREGATION`, otherwise the single raw sample value.
    pub fn column_count(&self, index: usize) -> usize {
        self.aggregation_for(index)
            .map_or(1, |agg| agg.aggregations.len())
    }
}

/// Per-series MRANGE result data. `TimeSeriesChunk` can only store
/// `(ts, f64)` pairs, so multi-aggregation output uses a second
/// representation. Only the `Chunk` variant ever crosses the wire in fanout
/// responses; `Rows` exists purely on the coordinator/local reply path.
#[derive(Clone, Debug)]
pub(crate) enum SeriesResultData {
    Chunk(TimeSeriesChunk),
    Rows(Vec<MultiSample>),
}

impl Default for SeriesResultData {
    fn default() -> Self {
        SeriesResultData::Chunk(TimeSeriesChunk::default())
    }
}

impl From<TimeSeriesChunk> for SeriesResultData {
    fn from(chunk: TimeSeriesChunk) -> Self {
        SeriesResultData::Chunk(chunk)
    }
}

impl SeriesResultData {
    /// Whether this series reports nothing at all — the emptiness `EXCLUDEEMPTY`
    /// tests. It is the *reported* payload that counts, so a series whose samples
    /// were all removed by FILTER_BY_TS/FILTER_BY_VALUE, or whose only in-range
    /// samples produced no bucket, is empty; one reporting a NaN sample is not.
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            SeriesResultData::Chunk(chunk) => chunk.is_empty(),
            SeriesResultData::Rows(rows) => rows.is_empty(),
        }
    }

    /// Iterate the raw samples of the `Chunk` variant. The coordinator ingest
    /// paths only ever hold chunks (rows never cross the wire); `Rows` yields
    /// nothing.
    pub(crate) fn sample_iter(&self) -> Box<dyn Iterator<Item = Sample> + '_> {
        match self {
            SeriesResultData::Chunk(chunk) => Box::new(chunk.iter()),
            SeriesResultData::Rows(_) => {
                unreachable!("sample_iter called on multi-aggregation rows")
            }
        }
    }
}

/// The labels a `TS.MRANGE` reply shows of one series.
#[derive(Clone, Debug, PartialEq)]
pub enum ReplyLabels {
    /// Those of a series on this node, shared with it rather than copied: a label set is
    /// immutable, so this outlives the module lock, and the series.
    Series {
        labels: MetricName,
        /// `SELECTED_LABELS`, or empty for every label.
        selected: Arc<[String]>,
    },
    /// Those of a group, or of a series a peer sent.
    Owned(Vec<Label>),
}

impl Default for ReplyLabels {
    fn default() -> Self {
        Self::Owned(Vec::new())
    }
}

impl From<Vec<Label>> for ReplyLabels {
    fn from(labels: Vec<Label>) -> Self {
        Self::Owned(labels)
    }
}

impl ReplyLabels {
    /// How many labels the reply shows, a selected one the series lacks included.
    pub fn count(&self) -> usize {
        match self {
            Self::Series { labels, selected } if selected.is_empty() => labels.len(),
            Self::Series { selected, .. } => selected.len(),
            Self::Owned(labels) => labels.len(),
        }
    }

    /// Appends the labels as `(name, value)`. An empty value stands for a selected label the
    /// series lacks ([`MetricName::push_shown`]).
    pub fn push_pairs<'a>(&'a self, out: &mut Vec<(&'a str, &'a str)>) {
        match self {
            Self::Series { labels, selected } => labels.push_shown(selected, out),
            Self::Owned(labels) => out.extend(
                labels
                    .iter()
                    .map(|label| (label.name.as_str(), label.value.as_str())),
            ),
        }
    }

    #[cfg(test)]
    pub fn pairs(&self) -> Vec<(&str, &str)> {
        let mut pairs = Vec::new();
        self.push_pairs(&mut pairs);
        pairs
    }
}

#[derive(Default, Clone, Debug)]
pub(crate) struct MRangeSeriesResult {
    /// The series key, verbatim. Valkey key names are binary-safe, so this is
    /// raw bytes rather than a `String`: routing them through `String` means a
    /// lossy UTF-8 conversion, and the client would get a mangled name back for
    /// any key holding a non-UTF-8 byte. For a GROUPBY result this instead holds
    /// the synthetic `<label>=<value>` group name.
    pub key: Vec<u8>,
    pub group_label_value: Option<String>,
    pub labels: ReplyLabels,
    /// Source series keys backing a GROUPBY group (sorted). Empty for
    /// non-grouped results. RESP3 replies report these in the per-group
    /// `sources` metadata map regardless of WITHLABELS.
    pub sources: Vec<Vec<u8>>,
    pub data: SeriesResultData,
}

#[derive(Debug, Default, Clone)]
pub struct MGetRequest {
    pub with_labels: bool,
    pub filters: Vec<SeriesSelector>,
    pub selected_labels: Vec<String>,
    pub latest: bool,
    /// Optional hash tags to restrict the fanout to a subset of cluster nodes. The fanout will
    /// only be sent to nodes that own at least one of the specified tags. If empty, the fanout
    /// will be sent to all nodes.
    pub tags: Vec<String>,
    /// `LOCAL`: answer from this node alone, skipping the cluster fan-out.
    pub local: bool,
}

#[derive(Debug, Default, Clone)]
pub struct MDelRequest {
    pub range: Option<TimestampRange>,
    pub filters: Vec<SeriesSelector>,
}

#[derive(Debug, Default, Clone)]
pub struct MDelResponse {
    pub deleted_count: usize,
}

#[cfg(test)]
mod tests {}
