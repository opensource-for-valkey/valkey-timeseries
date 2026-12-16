use crate::common::Timestamp;
use crate::error_consts;
use crate::parser::timestamp::parse_timestamp;
use std::fmt::Display;
use valkey_module::{ValkeyError, ValkeyString};

mod aggregate_iterator;
mod bucket;
mod filtered;
mod handlers;
#[cfg(test)]
mod handlers_tests;
mod kahan;
mod partial_reducer;
mod twa;
mod twa_handler;
#[cfg(test)]
mod twa_tests;

pub use aggregate_iterator::*;
pub use bucket::*;
pub use filtered::*;
pub use handlers::*;
pub use partial_reducer::*;
pub use twa::*;
pub use twa_handler::TwaAggregator;

#[derive(Debug, Default, PartialEq, Clone, Copy, Eq)]
pub enum BucketTimestamp {
    #[default]
    Start,
    End,
    Mid,
}

impl BucketTimestamp {
    pub fn calculate(&self, ts: Timestamp, time_delta: u64) -> Timestamp {
        match self {
            Self::Start => ts,
            Self::Mid => ts.saturating_add_unsigned(time_delta / 2),
            Self::End => ts.saturating_add_unsigned(time_delta),
        }
    }
}

impl TryFrom<&str> for BucketTimestamp {
    type Error = ValkeyError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let ts = hashify::map_ignore_case!(
            value.as_bytes(),
            BucketTimestamp,
            "-" => BucketTimestamp::Start,
            "+" => BucketTimestamp::End,
            "~" => BucketTimestamp::Mid,
            "start" => BucketTimestamp::Start,
            "end" => BucketTimestamp::End,
            "mid" => BucketTimestamp::Mid,
        )
        .copied();
        match ts {
            Some(ts) => Ok(ts),
            None => Err(ValkeyError::Str(
                error_consts::INVALID_BUCKET_TIMESTAMP_TYPE,
            )),
        }
    }
}

impl TryFrom<&ValkeyString> for BucketTimestamp {
    type Error = ValkeyError;
    fn try_from(value: &ValkeyString) -> Result<Self, Self::Error> {
        value.to_string_lossy().as_str().try_into()
    }
}

#[derive(Debug, Default, PartialEq, Clone, Copy, Eq)]
pub enum BucketAlignment {
    #[default]
    Default,
    Start,
    End,
    Timestamp(Timestamp),
}

impl BucketAlignment {
    pub fn get_aligned_timestamp(&self, start: Timestamp, end: Timestamp) -> Timestamp {
        match self {
            BucketAlignment::Default => 0,
            BucketAlignment::Start => start,
            BucketAlignment::End => end,
            BucketAlignment::Timestamp(ts) => *ts,
        }
    }
}

impl TryFrom<&str> for BucketAlignment {
    type Error = ValkeyError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let alignment = hashify::map_ignore_case!(
            value.as_bytes(),
            BucketAlignment,
            "start" => BucketAlignment::Start,
            "end" => BucketAlignment::End,
            "-" => BucketAlignment::Start,
            "+" => BucketAlignment::End,
        )
        .copied();
        match alignment {
            Some(alignment) => Ok(alignment),
            None => {
                let timestamp = parse_timestamp(value)
                    .map_err(|_| ValkeyError::Str(error_consts::INVALID_ALIGN))?;
                Ok(BucketAlignment::Timestamp(timestamp))
            }
        }
    }
}

impl TryFrom<&ValkeyString> for BucketAlignment {
    type Error = ValkeyError;
    fn try_from(value: &ValkeyString) -> Result<Self, Self::Error> {
        let str = value.to_string_lossy();
        BucketAlignment::try_from(str.as_str())
    }
}

impl From<Timestamp> for BucketAlignment {
    fn from(value: Timestamp) -> Self {
        BucketAlignment::Timestamp(value)
    }
}

/// How an aggregator can serve as a `GROUPBY ... REDUCE` reducer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReducerSupport {
    /// Rejected by the parser. `first`/`last` depend on scan order; a reducer sees every member
    /// at one timestamp, where the counter family has no time delta or depends on member order.
    Invalid,
    /// Shards pre-reduce into a mergeable state (`PartialReducer`).
    Decomposable,
    /// Valid, but the coordinator reduces finalized member values itself.
    FallbackOnly,
}

/// The discriminants are persisted: compaction rules write them to RDB (`Aggregator::rdb_save`)
/// and read them back through `TryFrom<u8>`. They are pinned explicitly so reordering or
/// inserting a variant cannot silently change the on-disk meaning — new variants take new
/// numbers.
#[derive(Debug, PartialEq, Eq, Clone, Copy, Hash)]
#[repr(u8)]
pub enum AggregationType {
    All = 0,
    Any = 1,
    Avg = 2,
    Count = 3,
    CountAll = 4,
    CountIf = 5,
    CountNan = 6,
    First = 7,
    Increase = 8,
    IRate = 9,
    Last = 10,
    Max = 11,
    Min = 12,
    None = 13,
    Range = 14,
    Rate = 15,
    Share = 16,
    StdP = 17,
    StdS = 18,
    Sum = 19,
    SumIf = 20,
    VarP = 21,
    VarS = 22,
    /// RDB code 23, the next free one. The fanout wire format numbers the aggregators on its
    /// own (`AGGREGATION_TYPE_TWA = 24` in `proto/v1/common.proto`, where 0 is unspecified), and
    /// `fanout_codec/conversions.rs` maps the two by name, so the numbers need not match.
    Twa = 23,
}

impl AggregationType {
    pub fn name(&self) -> &'static str {
        match self {
            AggregationType::All => "all",
            AggregationType::Any => "any",
            AggregationType::Avg => "avg",
            AggregationType::Count => "count",
            AggregationType::CountAll => "countall",
            AggregationType::CountIf => "countif",
            AggregationType::CountNan => "countnan",
            AggregationType::First => "first",
            AggregationType::Increase => "increase",
            AggregationType::IRate => "irate",
            AggregationType::Last => "last",
            AggregationType::Min => "min",
            AggregationType::Max => "max",
            AggregationType::None => "none",
            AggregationType::Share => "share",
            AggregationType::StdS => "std.s",
            AggregationType::StdP => "std.p",
            AggregationType::Sum => "sum",
            AggregationType::SumIf => "sumif",
            AggregationType::Range => "range",
            AggregationType::Rate => "rate",
            AggregationType::VarS => "var.s",
            AggregationType::VarP => "var.p",
            AggregationType::Twa => "twa",
        }
    }

    pub fn is_filtered(&self) -> bool {
        matches!(
            self,
            AggregationType::All
                | AggregationType::Any
                | AggregationType::CountIf
                | AggregationType::SumIf
                | AggregationType::Share
                | AggregationType::None
        )
    }

    pub fn has_filtered_variant(&self) -> bool {
        matches!(self, AggregationType::Count | AggregationType::Sum)
    }

    /// Whether a bucket's value depends on the sample before it: the counter aggregators carry
    /// their last sample across [`AggregationHandler::reset`]. Recomputing one of their buckets
    /// in isolation must seed it with that sample, and changing a bucket can change the next.
    pub fn carries_baseline(&self) -> bool {
        matches!(
            self,
            AggregationType::Increase | AggregationType::Rate | AggregationType::IRate
        )
    }

    /// Whether a bucket's value depends on the nearest samples outside it: `twa` draws lines to
    /// them across the bucket's edges. Reading such a bucket needs those samples, and changing a
    /// sample can change the buckets on either side.
    pub fn reads_neighbors(&self) -> bool {
        matches!(self, AggregationType::Twa)
    }

    /// What this aggregator reports for a group it accepted nothing from — `true` for 0,
    /// `false` for NaN. Reached when every member value is NaN, which `EMPTY` makes routine:
    /// the per-series fill contributes a NaN to the reduce.
    ///
    /// A tally of nothing is 0, while a function of nothing is undefined. RedisTimeSeries
    /// agrees on the two aggregators it has here — `count` reduces an all-NaN group to 0 and
    /// `sum`/`min`/`max`/`avg`/`std.*` reduce it to NaN (confirmed against the reference) —
    /// even though an empty *bucket* sums to 0. `sumif`/`countif` follow `count` because
    /// their condition gates accumulation rather than acceptance, so "nothing matched" is
    /// still a count of zero.
    pub fn reduces_empty_to_zero(&self) -> bool {
        matches!(
            self,
            AggregationType::Count
                | AggregationType::CountAll
                | AggregationType::CountIf
                | AggregationType::CountNan
                | AggregationType::SumIf
        )
    }

    /// Whether and how this aggregator serves as a `GROUPBY ... REDUCE` reducer: the one
    /// definition, used by the parser and pinned against `PartialReducer::for_config`.
    pub fn reducer_support(&self) -> ReducerSupport {
        match self {
            AggregationType::Sum
            | AggregationType::SumIf
            | AggregationType::Count
            | AggregationType::CountIf
            | AggregationType::CountAll
            | AggregationType::CountNan
            | AggregationType::Min
            | AggregationType::Max
            | AggregationType::Range
            | AggregationType::Avg
            | AggregationType::StdP
            | AggregationType::StdS
            | AggregationType::VarP
            | AggregationType::VarS => ReducerSupport::Decomposable,
            AggregationType::All
            | AggregationType::Any
            | AggregationType::None
            | AggregationType::Share => ReducerSupport::FallbackOnly,
            AggregationType::First
            | AggregationType::Last
            | AggregationType::Rate
            | AggregationType::IRate
            | AggregationType::Increase
            | AggregationType::Twa => ReducerSupport::Invalid,
        }
    }
}

impl Display for AggregationType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl TryFrom<&str> for AggregationType {
    type Error = ValkeyError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let value = hashify::map_ignore_case!(
            value.as_bytes(),
            AggregationType,
            "all" => AggregationType::All,
            "any" => AggregationType::Any,
            "avg" => AggregationType::Avg,
            "count" => AggregationType::Count,
            "countall" => AggregationType::CountAll,
            "countif" => AggregationType::CountIf,
            "countnan" => AggregationType::CountNan,
            "first" => AggregationType::First,
            "increase" => AggregationType::Increase,
            "irate" => AggregationType::IRate,
            "last" => AggregationType::Last,
            "min" => AggregationType::Min,
            "max" => AggregationType::Max,
            "none" => AggregationType::None,
            "range" => AggregationType::Range,
            "rate" => AggregationType::Rate,
            "share" => AggregationType::Share,
            "std.s" => AggregationType::StdS,
            "std.p" => AggregationType::StdP,
            "sum" => AggregationType::Sum,
            "sumif" => AggregationType::SumIf,
            "var.s" => AggregationType::VarS,
            "var.p" => AggregationType::VarP,
            "twa" => AggregationType::Twa,
        )
        .copied();

        match value {
            Some(agg) => Ok(agg),
            None => Err(ValkeyError::Str(error_consts::UNKNOWN_AGGREGATION_TYPE)),
        }
    }
}

impl TryFrom<&ValkeyString> for AggregationType {
    type Error = ValkeyError;

    fn try_from(value: &ValkeyString) -> Result<Self, Self::Error> {
        let str = value.to_string_lossy();
        AggregationType::try_from(str.as_str())
    }
}

impl TryFrom<u8> for AggregationType {
    type Error = ValkeyError;
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(AggregationType::All),
            1 => Ok(AggregationType::Any),
            2 => Ok(AggregationType::Avg),
            3 => Ok(AggregationType::Count),
            4 => Ok(AggregationType::CountAll),
            5 => Ok(AggregationType::CountIf),
            6 => Ok(AggregationType::CountNan),
            7 => Ok(AggregationType::First),
            8 => Ok(AggregationType::Increase),
            9 => Ok(AggregationType::IRate),
            10 => Ok(AggregationType::Last),
            11 => Ok(AggregationType::Max),
            12 => Ok(AggregationType::Min),
            13 => Ok(AggregationType::None),
            14 => Ok(AggregationType::Range),
            15 => Ok(AggregationType::Rate),
            16 => Ok(AggregationType::Share),
            17 => Ok(AggregationType::StdP),
            18 => Ok(AggregationType::StdS),
            19 => Ok(AggregationType::Sum),
            20 => Ok(AggregationType::SumIf),
            21 => Ok(AggregationType::VarP),
            22 => Ok(AggregationType::VarS),
            23 => Ok(AggregationType::Twa),
            _ => Err(ValkeyError::Str("TSDB: invalid AGGREGATION value")),
        }
    }
}

impl From<AggregationType> for u8 {
    /// The persisted discriminant — the inverse of `TryFrom<u8>`. A hand-written table here
    /// used to disagree with that for `Sum`, `SumIf`, `StdP` and `StdS`.
    fn from(value: AggregationType) -> Self {
        value as u8
    }
}

/// Calculates the start of the bucket for a given timestamp, aligning it to the specified
/// `align_timestamp` and `bucket_duration`.
pub fn calc_bucket_start(
    ts: Timestamp,
    align_timestamp: Timestamp,
    bucket_duration: u64,
) -> Timestamp {
    bucket_start_for(ts, align_timestamp, bucket_duration).max(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calc_bucket_start_handles_the_largest_duration() {
        let duration = i64::MAX as u64;
        assert_eq!(calc_bucket_start(Timestamp::MAX - 1, 0, duration), 0);
        assert_eq!(calc_bucket_start(1, 0, duration), 0);
        assert_eq!(
            calc_bucket_start(Timestamp::MAX, 0, duration),
            Timestamp::MAX
        );
    }

    #[test]
    fn calc_bucket_start_clamps_a_negative_start() {
        assert_eq!(calc_bucket_start(100, 250, 1000), 0);
        assert_eq!(calc_bucket_start(250, 250, 1000), 250);
    }

    #[test]
    fn bucket_timestamp_calculates_correctly_for_start() {
        let ts = Timestamp::from(1000);
        let delta = 500;
        assert_eq!(BucketTimestamp::Start.calculate(ts, delta), ts);
    }

    #[test]
    fn bucket_timestamp_calculates_correctly_for_mid() {
        let ts = Timestamp::from(1000);
        let delta = 500;
        assert_eq!(
            BucketTimestamp::Mid.calculate(ts, delta),
            Timestamp::from(1250)
        );
    }

    #[test]
    fn bucket_timestamp_calculates_correctly_for_end() {
        let ts = Timestamp::from(1000);
        let delta = 500;
        assert_eq!(
            BucketTimestamp::End.calculate(ts, delta),
            Timestamp::from(1500)
        );
    }

    #[test]
    fn bucket_timestamp_try_from_str_parses_valid_values() {
        assert_eq!(
            BucketTimestamp::try_from("start").unwrap(),
            BucketTimestamp::Start
        );
        assert_eq!(
            BucketTimestamp::try_from("end").unwrap(),
            BucketTimestamp::End
        );
        assert_eq!(
            BucketTimestamp::try_from("mid").unwrap(),
            BucketTimestamp::Mid
        );
        assert_eq!(
            BucketTimestamp::try_from("-").unwrap(),
            BucketTimestamp::Start
        );
        assert_eq!(
            BucketTimestamp::try_from("+").unwrap(),
            BucketTimestamp::End
        );
        assert_eq!(
            BucketTimestamp::try_from("~").unwrap(),
            BucketTimestamp::Mid
        );
    }

    #[test]
    fn bucket_timestamp_try_from_str_returns_error_for_invalid_value() {
        assert!(BucketTimestamp::try_from("invalid").is_err());
    }

    #[test]
    fn bucket_alignment_gets_correct_aligned_timestamp() {
        let start = Timestamp::from(1000);
        let end = Timestamp::from(2000);
        assert_eq!(
            BucketAlignment::Default.get_aligned_timestamp(start, end),
            0
        );
        assert_eq!(
            BucketAlignment::Start.get_aligned_timestamp(start, end),
            start
        );
        assert_eq!(BucketAlignment::End.get_aligned_timestamp(start, end), end);
        assert_eq!(
            BucketAlignment::Timestamp(Timestamp::from(1500)).get_aligned_timestamp(start, end),
            Timestamp::from(1500)
        );
    }

    #[test]
    fn bucket_alignment_try_from_str_parses_valid_values() {
        assert_eq!(
            BucketAlignment::try_from("start").unwrap(),
            BucketAlignment::Start
        );
        assert_eq!(
            BucketAlignment::try_from("end").unwrap(),
            BucketAlignment::End
        );
        assert_eq!(
            BucketAlignment::try_from("-").unwrap(),
            BucketAlignment::Start
        );
        assert_eq!(
            BucketAlignment::try_from("+").unwrap(),
            BucketAlignment::End
        );
        assert_eq!(
            BucketAlignment::try_from("1500").unwrap(),
            BucketAlignment::Timestamp(Timestamp::from(1500))
        );
    }

    #[test]
    fn bucket_alignment_try_from_str_returns_error_for_invalid_value() {
        assert!(BucketAlignment::try_from("invalid").is_err());
    }

    #[test]
    fn aggregation_name_returns_correct_value() {
        assert_eq!(AggregationType::All.name(), "all");
        assert_eq!(AggregationType::Any.name(), "any");
        assert_eq!(AggregationType::Avg.name(), "avg");
        assert_eq!(AggregationType::Count.name(), "count");
        assert_eq!(AggregationType::CountAll.name(), "countall");
        assert_eq!(AggregationType::CountIf.name(), "countif");
        assert_eq!(AggregationType::CountNan.name(), "countnan");
        assert_eq!(AggregationType::First.name(), "first");
        assert_eq!(AggregationType::Increase.name(), "increase");
        assert_eq!(AggregationType::Last.name(), "last");
        assert_eq!(AggregationType::Min.name(), "min");
        assert_eq!(AggregationType::Max.name(), "max");
        assert_eq!(AggregationType::None.name(), "none");
        assert_eq!(AggregationType::Share.name(), "share");
        assert_eq!(AggregationType::Sum.name(), "sum");
        assert_eq!(AggregationType::SumIf.name(), "sumif");
        assert_eq!(AggregationType::Range.name(), "range");
        assert_eq!(AggregationType::Rate.name(), "rate");
        assert_eq!(AggregationType::StdS.name(), "std.s");
        assert_eq!(AggregationType::StdP.name(), "std.p");
        assert_eq!(AggregationType::VarS.name(), "var.s");
        assert_eq!(AggregationType::VarP.name(), "var.p");
    }

    #[test]
    fn aggregation_type_try_from_str_parses_valid_values() {
        assert_eq!(
            AggregationType::try_from("all").unwrap(),
            AggregationType::All
        );
        assert_eq!(
            AggregationType::try_from("any").unwrap(),
            AggregationType::Any
        );
        assert_eq!(
            AggregationType::try_from("avg").unwrap(),
            AggregationType::Avg
        );
        assert_eq!(
            AggregationType::try_from("count").unwrap(),
            AggregationType::Count
        );
        assert_eq!(
            AggregationType::try_from("CountIf").unwrap(),
            AggregationType::CountIf
        );
        assert_eq!(
            AggregationType::try_from("CountAll").unwrap(),
            AggregationType::CountAll
        );
        assert_eq!(
            AggregationType::try_from("CountNAN").unwrap(),
            AggregationType::CountNan
        );
        assert_eq!(
            AggregationType::try_from("first").unwrap(),
            AggregationType::First
        );
        assert_eq!(
            AggregationType::try_from("increase").unwrap(),
            AggregationType::Increase
        );
        assert_eq!(
            AggregationType::try_from("irate").unwrap(),
            AggregationType::IRate
        );
        assert_eq!(
            AggregationType::try_from("last").unwrap(),
            AggregationType::Last
        );
        assert_eq!(
            AggregationType::try_from("min").unwrap(),
            AggregationType::Min
        );
        assert_eq!(
            AggregationType::try_from("max").unwrap(),
            AggregationType::Max
        );
        assert_eq!(
            AggregationType::try_from("none").unwrap(),
            AggregationType::None
        );
        assert_eq!(
            AggregationType::try_from("sum").unwrap(),
            AggregationType::Sum
        );
        assert_eq!(
            AggregationType::try_from("sumif").unwrap(),
            AggregationType::SumIf
        );
        assert_eq!(
            AggregationType::try_from("range").unwrap(),
            AggregationType::Range
        );
        assert_eq!(
            AggregationType::try_from("rate").unwrap(),
            AggregationType::Rate
        );
        assert_eq!(
            AggregationType::try_from("share").unwrap(),
            AggregationType::Share
        );
        assert_eq!(
            AggregationType::try_from("std.s").unwrap(),
            AggregationType::StdS
        );
        assert_eq!(
            AggregationType::try_from("std.p").unwrap(),
            AggregationType::StdP
        );
        assert_eq!(
            AggregationType::try_from("var.s").unwrap(),
            AggregationType::VarS
        );
        assert_eq!(
            AggregationType::try_from("var.p").unwrap(),
            AggregationType::VarP
        );
    }

    #[test]
    fn aggregation_try_from_str_returns_error_for_invalid_value() {
        assert!(AggregationType::try_from("invalid").is_err());
    }

    const ALL_AGGREGATION_TYPES: [AggregationType; 23] = [
        AggregationType::All,
        AggregationType::Any,
        AggregationType::Avg,
        AggregationType::Count,
        AggregationType::CountAll,
        AggregationType::CountIf,
        AggregationType::CountNan,
        AggregationType::First,
        AggregationType::Increase,
        AggregationType::IRate,
        AggregationType::Last,
        AggregationType::Max,
        AggregationType::Min,
        AggregationType::None,
        AggregationType::Range,
        AggregationType::Rate,
        AggregationType::Share,
        AggregationType::StdP,
        AggregationType::StdS,
        AggregationType::Sum,
        AggregationType::SumIf,
        AggregationType::VarP,
        AggregationType::VarS,
    ];

    #[test]
    fn aggregation_type_u8_round_trips() {
        for (discriminant, aggregation) in ALL_AGGREGATION_TYPES.iter().enumerate() {
            let byte = u8::from(*aggregation);
            // The persisted values: declaration order, pinned by explicit discriminants.
            assert_eq!(byte as usize, discriminant, "{aggregation:?}");
            assert_eq!(AggregationType::try_from(byte).unwrap(), *aggregation);
        }
    }

    #[test]
    fn aggregation_type_from_u8_invalid_values() {
        assert!(AggregationType::try_from(255u8).is_err());

        // Test that the error message is correct
        match AggregationType::try_from(33u8) {
            Err(err) => assert_eq!(err.to_string(), "TSDB: invalid AGGREGATION value"),
            Ok(_) => panic!("Expected error for invalid u8 value"),
        }
    }
}
