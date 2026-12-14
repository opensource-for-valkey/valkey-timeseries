use super::{
    AggregationHandler, AggregationType, Aggregator, TwaGap, TwaOpening, TwaState, twa_gap,
};
use crate::common::Sample;
use crate::series::request_types::AggregatorConfig;
use smallvec::SmallVec;

/// Every column of one query bucket, fed the bucket's samples in time order. It holds no
/// samples: each column keeps its own running state, and the bucket keeps the facts the next
/// bucket and EMPTY read.
pub struct BucketColumns {
    /// Every twa column's state: they read the same samples and neighbors. It also holds the
    /// bucket's last real sample.
    twa: TwaState,
    /// Every column in column order: `None` for a twa column, which reads `twa`.
    columns: SmallVec<[Option<OtherColumn>; 2]>,
    /// The bucket's last sample, NaN or not.
    last: Option<Sample>,
}

/// A column of an aggregator other than twa, such as `avg` or `last` in `twa,avg,last`. It
/// reads only the bucket's own samples, so it keeps its own handler.
struct OtherColumn {
    handler: Aggregator,
    /// Whether the handler accepted any of the bucket's samples.
    accepted: bool,
}

impl BucketColumns {
    /// Starts a bucket with no samples. `opening` is the twa columns' interval and incoming
    /// sample; `baseline` is the last counted sample before the bucket, for
    /// [`super::AggregationType::carries_baseline`].
    pub fn begin(
        configs: &[AggregatorConfig],
        duration: u64,
        opening: TwaOpening,
        baseline: Option<Sample>,
    ) -> Self {
        let columns = configs
            .iter()
            .map(|config| {
                if config.aggregation == AggregationType::Twa {
                    return None;
                }
                let mut handler = config.create_aggregator();
                if let Aggregator::Rate(rate) = &mut handler {
                    rate.set_window_ms(duration);
                }
                if handler.carries_baseline()
                    && let Some(seed) = baseline
                {
                    handler.update(seed.timestamp, seed.value);
                    handler.reset();
                }
                Some(OtherColumn {
                    handler,
                    accepted: false,
                })
            })
            .collect();
        Self {
            twa: TwaState::new(opening),
            columns,
            last: None,
        }
    }

    /// Feeds the bucket's next sample, in time order, to every column.
    pub fn push(&mut self, sample: Sample) {
        self.twa.push(sample);
        for column in self.columns.iter_mut().flatten() {
            column.accepted |= column.handler.update(sample.timestamp, sample.value);
        }
        self.last = Some(sample);
    }

    /// Whether the bucket received any sample, NaN or not.
    pub fn has_samples(&self) -> bool {
        self.last.is_some()
    }

    /// Whether any column accepted a sample: twa accepts a real one.
    pub fn accepted(&self) -> bool {
        self.last_real().is_some() || self.columns.iter().flatten().any(|column| column.accepted)
    }

    /// The bucket's last sample that is not NaN.
    pub fn last_real(&self) -> Option<Sample> {
        self.twa.last_real
    }

    /// The next bucket's incoming sample: this bucket's last real sample, else its last NaN,
    /// else the sample it received.
    pub fn carry(&self, incoming: Option<Sample>) -> Option<Sample> {
        self.last_real().or(self.last).or(incoming)
    }

    /// Each column's value, in column order. `closing` is the sample after the bucket; `gap`
    /// is needed only when the bucket has no real sample.
    pub fn finish(self, closing: Option<Sample>, gap: Option<&TwaGap>) -> SmallVec<[f64; 4]> {
        let twa = if self.last_real().is_some() {
            self.twa.finish(closing)
        } else {
            gap.map_or(f64::NAN, twa_gap)
        };
        self.columns
            .into_iter()
            .map(|column| column.map_or(twa, |mut column| column.handler.finalize()))
            .collect()
    }
}
