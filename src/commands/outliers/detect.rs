//! Outlier detection over one series' samples, wherever they were read from.
//!
//! Failures come back as [`DetectError`] rather than a command error, so a caller that
//! detects over many series can decide per series what a failure means.

use crate::analysis::TimeSeriesAnalysisError;
use crate::analysis::outliers::{
    AnomalyDetectionMethodOptions, AnomalyOptions, AnomalyResult, detect_anomalies,
};
use crate::common::Sample;
use std::fmt;
use valkey_module::ValkeyError;

/// Why detection over a series produced no result.
#[derive(Debug)]
pub(crate) enum DetectError {
    /// The RCF shingle is wider than the samples detection would see.
    ShingleTooLarge { shingle_size: usize, finite: usize },
    /// The method refused the series or failed on it.
    Analysis(TimeSeriesAnalysisError),
}

impl fmt::Display for DetectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DetectError::ShingleTooLarge {
                shingle_size,
                finite,
            } => write!(
                f,
                "TSDB: SHINGLE_SIZE ({shingle_size}) cannot exceed the number of finite samples ({finite})"
            ),
            DetectError::Analysis(err) => write!(f, "TSDB: outlier detection failed: {err}"),
        }
    }
}

impl From<DetectError> for ValkeyError {
    fn from(err: DetectError) -> Self {
        ValkeyError::String(err.to_string())
    }
}

/// Runs `options` over the values of `samples`. The result's indexes are positions in
/// `samples`; NaN and infinite values are left out of the analysis and score `NaN`.
pub(crate) fn detect_series(
    samples: &[Sample],
    options: &AnomalyOptions,
) -> Result<AnomalyResult, DetectError> {
    // Detection leaves NaN and infinities out, so the shingle must fit the finite samples.
    validate_rcf_shingle_size(options, finite_sample_count(samples))?;
    let values: Vec<f64> = samples.iter().map(|s| s.value).collect();
    detect_anomalies(&values, options).map_err(DetectError::Analysis)
}

/// The samples detection will actually see: NaN and infinities are left out of the analysis.
fn finite_sample_count(samples: &[Sample]) -> usize {
    samples.iter().filter(|s| s.value.is_finite()).count()
}

fn validate_rcf_shingle_size(
    options: &AnomalyOptions,
    finite_sample_count: usize,
) -> Result<(), DetectError> {
    let AnomalyDetectionMethodOptions::Rcf(rcf_options) = &options.options else {
        return Ok(());
    };

    if let Some(shingle_size) = rcf_options.shingle_size
        && shingle_size > finite_sample_count
    {
        return Err(DetectError::ShingleTooLarge {
            shingle_size,
            finite: finite_sample_count,
        });
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis::outliers::RCFOptions;

    fn rcf_options_with_shingle(shingle_size: usize) -> AnomalyOptions {
        AnomalyOptions {
            options: AnomalyDetectionMethodOptions::Rcf(RCFOptions {
                shingle_size: Some(shingle_size),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn finite_sample_count_skips_nan_and_infinities() {
        let values = [1.0, f64::NAN, 2.0, f64::INFINITY, f64::NEG_INFINITY, 3.0];
        let samples: Vec<Sample> = values
            .iter()
            .enumerate()
            .map(|(i, &v)| Sample::new(i as i64, v))
            .collect();
        assert_eq!(finite_sample_count(&samples), 3);
    }

    #[test]
    fn validate_rcf_shingle_size_is_bounded_by_the_finite_samples() {
        let options = rcf_options_with_shingle(12);

        let err = validate_rcf_shingle_size(&options, 10)
            .expect_err("a shingle larger than the finite samples must be rejected");
        assert!(
            err.to_string()
                .contains("SHINGLE_SIZE (12) cannot exceed the number of finite samples (10)"),
            "unexpected error message: {err}"
        );

        validate_rcf_shingle_size(&options, 12).expect("a shingle equal to the count is valid");
        validate_rcf_shingle_size(&options, 15).expect("a shingle below the count is valid");
    }

    #[test]
    fn validate_rcf_shingle_size_ignores_other_methods() {
        let options = AnomalyOptions {
            options: AnomalyDetectionMethodOptions::Cusum,
            ..Default::default()
        };
        validate_rcf_shingle_size(&options, 0).expect("only RCF has a shingle size");
    }

    #[test]
    fn a_shingle_wider_than_the_finite_samples_is_refused_before_detection() {
        let samples: Vec<Sample> = [1.0, f64::NAN, 2.0, 3.0]
            .iter()
            .enumerate()
            .map(|(i, &v)| Sample::new(i as i64, v))
            .collect();
        let err = detect_series(&samples, &rcf_options_with_shingle(4))
            .expect_err("three finite samples cannot hold a shingle of four");
        assert!(matches!(
            err,
            DetectError::ShingleTooLarge {
                shingle_size: 4,
                finite: 3
            }
        ));
    }
}
