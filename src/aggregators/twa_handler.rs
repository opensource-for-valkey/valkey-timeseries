use super::{AggregationHandler, BucketInterval, TwaOpening, TwaState};
use crate::common::hash::hash_f64;
use crate::common::rdb::{
    RdbSerializable, rdb_load_bool, rdb_load_f64, rdb_load_optional_f64, rdb_load_timestamp,
    rdb_save_bool, rdb_save_f64, rdb_save_optional_f64, rdb_save_timestamp,
};
use crate::common::{Sample, Timestamp};
use get_size2::GetSize;
use std::hash::{Hash, Hasher};
use valkey_module::{RedisModuleIO, ValkeyError, ValkeyResult};

/// Stores a compaction bucket's TWA calculation between writes and in RDB snapshots.
/// Uses the same calculation as range queries, including the sample carried in from the
/// previous bucket, which can be NaN.
/// Boxed, as `RateAggregator` is, so the state does not widen every [`super::Aggregator`].
#[derive(Debug, Clone, PartialEq, GetSize)]
pub struct TwaAggregator {
    pub(crate) state: Box<TwaState>,
}

/// The opening of a rule's state before its first bucket.
const UNSTARTED: TwaOpening = TwaOpening {
    interval: BucketInterval {
        start: Timestamp::MIN,
        end: Timestamp::MAX,
    },
    incoming: None,
};

impl Default for TwaAggregator {
    fn default() -> Self {
        Self {
            state: Box::new(TwaState::new(UNSTARTED)),
        }
    }
}

impl TwaAggregator {
    /// Starts the next bucket with no samples.
    pub fn begin(&mut self, opening: TwaOpening) {
        *self.state = TwaState::new(opening);
    }

    /// The bucket's value, once `closing`, the first sample after it, is known.
    pub fn close(&self, closing: Option<Sample>) -> f64 {
        self.state.finish(closing)
    }
}

impl AggregationHandler for TwaAggregator {
    fn update(&mut self, timestamp: Timestamp, value: f64) -> bool {
        self.state.push(Sample::new(timestamp, value));
        !value.is_nan()
    }

    fn reset(&mut self) {
        self.begin(UNSTARTED);
    }

    fn current(&self) -> Option<f64> {
        // LATEST exposes an unfinished compaction bucket. Before it covers any
        // time, use its real endpoint; an entirely unseeded bucket starts at 0.
        let value = if self.state.duration > 0.0 || self.state.point_value.is_some() {
            self.close(None)
        } else {
            self.state.previous_real().map_or(0.0, |p| p.value)
        };
        Some(value)
    }
}

impl Hash for TwaAggregator {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.state.opening.interval.start.hash(state);
        self.state.opening.interval.end.hash(state);
        self.state.opening.incoming.hash(state);
        self.state.last_real.hash(state);
        hash_f64(self.state.area, state);
        hash_f64(self.state.scaled_area, state);
        hash_f64(self.state.duration, state);
        hash_f64(self.state.point_value.unwrap_or(f64::NAN), state);
    }
}

/// Saves a presence flag, then the timestamp and value when present.
fn save_sample(rdb: *mut RedisModuleIO, sample: Option<Sample>) {
    rdb_save_bool(rdb, sample.is_some());
    if let Some(sample) = sample {
        rdb_save_timestamp(rdb, sample.timestamp);
        rdb_save_f64(rdb, sample.value);
    }
}

/// Loads what [`save_sample`] saved.
fn load_sample(rdb: *mut RedisModuleIO) -> ValkeyResult<Option<Sample>> {
    if rdb_load_bool(rdb)? {
        Ok(Some(Sample::new(
            rdb_load_timestamp(rdb)?,
            rdb_load_f64(rdb)?,
        )))
    } else {
        Ok(None)
    }
}

impl RdbSerializable for TwaAggregator {
    /// Saves every [`TwaState`] field, in declaration order, so a reloaded rule continues its
    /// open bucket as if it had not stopped.
    fn rdb_save(&self, rdb: *mut RedisModuleIO) {
        rdb_save_timestamp(rdb, self.state.opening.interval.start);
        rdb_save_timestamp(rdb, self.state.opening.interval.end);
        save_sample(rdb, self.state.opening.incoming);
        save_sample(rdb, self.state.last_real);
        rdb_save_f64(rdb, self.state.area);
        rdb_save_f64(rdb, self.state.scaled_area);
        rdb_save_f64(rdb, self.state.duration);
        rdb_save_optional_f64(rdb, self.state.point_value);
    }

    fn rdb_load(rdb: *mut RedisModuleIO) -> ValkeyResult<Self> {
        let interval = BucketInterval {
            start: rdb_load_timestamp(rdb)?,
            end: rdb_load_timestamp(rdb)?,
        };
        if interval.start > interval.end {
            return Err(ValkeyError::Str("TSDB: invalid TWA bucket interval"));
        }
        Ok(Self {
            state: Box::new(TwaState {
                opening: TwaOpening {
                    interval,
                    incoming: load_sample(rdb)?,
                },
                last_real: load_sample(rdb)?,
                area: rdb_load_f64(rdb)?,
                scaled_area: rdb_load_f64(rdb)?,
                duration: rdb_load_f64(rdb)?,
                point_value: rdb_load_optional_f64(rdb)?,
            }),
        })
    }
}
