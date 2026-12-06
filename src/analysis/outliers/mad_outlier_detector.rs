use crate::analysis::TimeSeriesAnalysisResult;
use crate::analysis::outliers::mad_estimator::{
    HarrellDavisNormalizedEstimator, InvariantMADEstimator, MedianAbsoluteDeviationEstimator,
    SimpleNormalizedEstimator,
};
use crate::analysis::outliers::utils::{deviation_and_fence_distance, normalize_evidence};
use crate::analysis::outliers::{
    AnomalyDetector, AnomalyMADEstimator, AnomalyMethod, AnomalyResult, AnomalySignal, MethodInfo,
    PointDetector, detect_pointwise,
};
use crate::analysis::quantile_estimators::QuantileEstimator;
use crate::analysis::quantile_estimators::Samples;

/// Outlier detector based on the median absolute deviation.
/// Considers all values outside [median - k * Mad, median + k * Mad] as outliers.
#[derive(Debug)]
pub struct MadOutlierDetector {
    is_trained: bool,
    estimator: AnomalyMADEstimator,
    lower_fence: f64,
    upper_fence: f64,
    mad: f64,
    median: f64,
    k: f64,
}

impl Default for MadOutlierDetector {
    fn default() -> Self {
        MadOutlierDetector {
            is_trained: false,
            estimator: AnomalyMADEstimator::Simple,
            lower_fence: f64::NAN,
            upper_fence: f64::NAN,
            mad: f64::NAN,
            median: f64::NAN,
            k: Self::DEFAULT_K,
        }
    }
}

impl MadOutlierDetector {
    pub const DEFAULT_K: f64 = 3.0;

    pub fn new(k: f64, estimator: AnomalyMADEstimator) -> Self {
        Self {
            k,
            estimator,
            ..Default::default()
        }
    }

    #[cfg(test)]
    pub fn with_estimator(estimator: AnomalyMADEstimator) -> Self {
        Self::new(Self::DEFAULT_K, estimator)
    }

    /// Returns whether a value is an outlier, according to the detector.
    #[cfg(test)]
    pub fn is_outlier(&self, value: f64) -> bool {
        self.classify(value).is_anomaly()
    }

    /// Returns the upper fence.
    #[cfg(test)]
    pub fn upper_fence(&self) -> f64 {
        self.upper_fence
    }

    /// Deviation from the median, and the distance out to the fence on the
    /// value's own side.
    ///
    /// The single source of truth for scoring and classification, so the two
    /// cannot disagree about which side of the fence a value falls on. The
    /// boundary is taken as `fence - median` rather than the algebraically equal
    /// `k * mad` so that a value sitting *exactly on the reported fence* yields
    /// evidence and boundary from the identical subtraction, and therefore
    /// scores exactly `0.5`. Recomputing `k * mad` instead leaves the two
    /// differing by a rounding step, which lands the fence on the flagged side.
    #[inline]
    fn deviation_and_boundary(&self, value: f64) -> (f64, f64) {
        deviation_and_fence_distance(value, self.median, self.lower_fence, self.upper_fence)
    }

    /// Returns a normalized anomaly score in `[0..1]` describing how "anomalous" `value` is.
    ///
    /// Interpretation:
    /// - `0.0` means "at the median" (no deviation).
    /// - `0.5` means "exactly on the configured MAD fence" (i.e., `k * mad` away
    ///   from the median).
    /// - values approaching `1.0` lie progressively further beyond the fence.
    ///
    /// This used to `clamp(|value - median| / (k * mad), 0..1)`, which saturated
    /// at the fence: a point 3.1 MADs out and one 300 MADs out both scored
    /// exactly `1.0`, so the field advertised as a score carried no ranking at
    /// all among the samples it had flagged.
    pub fn get_anomaly_score(&self, value: f64) -> f64 {
        let (deviation, boundary) = self.deviation_and_boundary(value);
        normalize_evidence(deviation.abs(), boundary)
    }

    pub fn detect(&mut self, ts: &[f64]) -> TimeSeriesAnalysisResult<AnomalyResult> {
        Ok(detect_pointwise(self, ts, self.k))
    }
}

impl AnomalyDetector for MadOutlierDetector {
    fn method(&self) -> AnomalyMethod {
        AnomalyMethod::Mad
    }

    fn model_info(&self) -> Option<MethodInfo> {
        Some(MethodInfo::Fenced {
            lower_fence: self.lower_fence,
            upper_fence: self.upper_fence,
            // The fences are `median ± k * mad`, and deviation is measured from
            // the median. A fit on all-missing data leaves it NaN, which is not
            // a fitted center.
            center_line: self
                .is_trained
                .then_some(self.median)
                .filter(|median| median.is_finite()),
        })
    }

    fn train(&mut self, data: &[f64]) -> TimeSeriesAnalysisResult<()> {
        debug_assert!(!data.is_empty(), "Sample cannot be empty");
        fn get_mad_median(
            data: &[f64],
            estimator: impl MedianAbsoluteDeviationEstimator,
        ) -> (f64, f64) {
            let samples = Samples::from(data.to_vec());
            // Every reading was NaN (missing): nothing survived filtering, and
            // the quantile estimators index into `sample.values`
            // unconditionally, panicking on an empty sample. NaN here is the
            // detector's own untrained state (see `Default`), which already
            // reads as "nothing to measure against" everywhere fences are used.
            if samples.is_empty() {
                return (f64::NAN, f64::NAN);
            }
            let median = estimator.quantile_estimator().median(&samples);
            let mad = estimator.mad(&samples);
            (median, mad)
        }

        let (median, mad) = match self.estimator {
            AnomalyMADEstimator::Simple => {
                let estimator = SimpleNormalizedEstimator::new();
                get_mad_median(data, estimator)
            }
            AnomalyMADEstimator::Invariant => {
                let estimator = InvariantMADEstimator::new();
                get_mad_median(data, estimator)
            }
            AnomalyMADEstimator::HarrellDavis => {
                let estimator = HarrellDavisNormalizedEstimator;
                get_mad_median(data, estimator)
            }
        };

        let k = self.k;
        self.median = median;
        self.mad = mad;
        self.lower_fence = median - k * mad;
        self.upper_fence = median + k * mad;
        self.is_trained = true;
        Ok(())
    }

    fn detect(&mut self, ts: &[f64]) -> TimeSeriesAnalysisResult<AnomalyResult> {
        MadOutlierDetector::detect(self, ts)
    }
}

impl PointDetector for MadOutlierDetector {
    fn score(&self, value: f64) -> f64 {
        MadOutlierDetector::get_anomaly_score(self, value)
    }

    fn classify(&self, value: f64) -> AnomalySignal {
        let (deviation, boundary) = self.deviation_and_boundary(value);
        // A NaN on either side — a missing reading, or a scale that was never
        // fitted — fails this comparison, which is how it stays unflagged.
        if deviation.abs() > boundary {
            if deviation > 0.0 {
                AnomalySignal::Positive
            } else {
                AnomalySignal::Negative
            }
        } else {
            AnomalySignal::None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A negative `k` inverts the fences. Before `deviation_and_boundary`
    /// mapped a negative fence distance to NaN, this flagged essentially every
    /// point — including the median itself — while still scoring it `0.0`,
    /// since `normalize_evidence` already treated the negative boundary as
    /// unusable. Both must now agree that there is nothing to be past.
    #[test]
    fn negative_k_does_not_flag_the_median() {
        let data = [1.0, 2.0, 2.0, 2.0, 3.0, 14.0];
        let mut detector = MadOutlierDetector::new(-3.0, AnomalyMADEstimator::Simple);
        detector.train(&data).unwrap();

        assert!(!detector.is_outlier(detector.median));
        assert_eq!(detector.get_anomaly_score(detector.median), 0.0);
    }

    /// All-NaN training data (every reading in the window was missing) used to
    /// panic: NaN filtering left `Samples` empty, and the quantile estimators
    /// index into `sample.values` unconditionally. Training must instead land
    /// in the detector's own untrained-equivalent state — NaN fences — so
    /// nothing is flagged.
    #[test]
    fn train_on_all_nan_data_does_not_panic() {
        let data = [f64::NAN, f64::NAN, f64::NAN];
        let mut detector = MadOutlierDetector::default();
        detector.train(&data).unwrap();

        assert!(detector.median.is_nan());
        assert!(detector.mad.is_nan());
        assert!(!detector.is_outlier(0.0));
        assert_eq!(detector.get_anomaly_score(0.0), 0.0);
    }

    #[test]
    fn model_info_reports_the_median_as_center_line() {
        let data = [1.0, 2.0, 2.0, 2.0, 3.0, 14.0];
        let mut detector = MadOutlierDetector::default();
        assert!(matches!(
            detector.model_info(),
            Some(MethodInfo::Fenced {
                center_line: None,
                ..
            })
        ));

        detector.train(&data).unwrap();
        let Some(MethodInfo::Fenced {
            lower_fence,
            upper_fence,
            center_line: Some(center),
        }) = detector.model_info()
        else {
            panic!("a trained MAD detector reports a center line");
        };
        assert_eq!(center, 2.0);
        assert!((upper_fence - center - (center - lower_fence)).abs() < 1e-12);
    }

    #[test]
    fn unusable_fit_reports_no_center_line() {
        let mut detector = MadOutlierDetector::default();
        detector.train(&[f64::NAN, f64::NAN, f64::NAN]).unwrap();
        assert!(matches!(
            detector.model_info(),
            Some(MethodInfo::Fenced {
                center_line: None,
                ..
            })
        ));
    }

    #[test]
    fn test_mad_outlier_detector() {
        let data = [1.0, 2.0, 2.0, 2.0, 3.0, 14.0];
        let mut detector = MadOutlierDetector::default();
        detector.train(&data).unwrap();

        // 14.0 is an outlier
        assert!(detector.is_outlier(14.0));
        // 1.0 is not an outlier for k=3
        assert!(!detector.is_outlier(1.0));
        // 2.0 is not an outlier
        assert!(!detector.is_outlier(2.0));
    }

    #[test]
    fn test_get_anomaly_score_is_normalized() {
        let data = [1.0, 2.0, 2.0, 2.0, 3.0, 14.0];
        let mut detector = MadOutlierDetector::default();
        detector.train(&data).unwrap();

        let score_at_median = detector.get_anomaly_score(2.0);
        assert_eq!(score_at_median, 0.0);

        // Exactly at the upper fence is the detection boundary, so 0.5.
        let score_at_upper_fence = detector.get_anomaly_score(detector.upper_fence());
        assert!(
            (score_at_upper_fence - 0.5).abs() < 1e-9,
            "the fence is the boundary and must score 0.5, got {score_at_upper_fence}"
        );

        // Beyond the fence the score keeps climbing without ever reaching 1.0.
        let score_beyond = detector.get_anomaly_score(1e9);
        assert!(
            score_beyond > 0.5 && score_beyond < 1.0,
            "expected a strictly-inside-(0.5, 1.0) score past the fence, got {score_beyond}"
        );

        // A missing reading is not evidence of an anomaly.
        let score_nan = detector.get_anomaly_score(f64::NAN);
        assert_eq!(score_nan, 0.0);

        // Called directly, a detector treats an infinite reading as maximal and flags
        // it. Through `detect_anomalies` it never gets this far: non-finite samples
        // are excluded before any detector sees them.
        assert_eq!(detector.get_anomaly_score(f64::INFINITY), 1.0);
        assert!(detector.is_outlier(f64::INFINITY));
    }

    /// The saturation this replaced made every flagged sample score exactly
    /// `1.0`, so `FULL` output could not tell a marginal outlier from an extreme
    /// one.
    #[test]
    fn test_scores_rank_samples_beyond_the_fence() {
        let data = [1.0, 2.0, 2.0, 2.0, 3.0, 14.0];
        let mut detector = MadOutlierDetector::default();
        detector.train(&data).unwrap();

        let fence = detector.upper_fence();
        let span = fence - detector.median;

        let just_past = detector.get_anomaly_score(fence + span * 0.1);
        let well_past = detector.get_anomaly_score(fence + span * 10.0);
        let far_past = detector.get_anomaly_score(fence + span * 1000.0);

        assert!(
            0.5 < just_past && just_past < well_past && well_past < far_past && far_past < 1.0,
            "expected a strict ranking, got {just_past} < {well_past} < {far_past}"
        );
    }
}
