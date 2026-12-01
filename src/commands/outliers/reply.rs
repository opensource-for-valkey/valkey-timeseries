//! The `SIMPLE`, `FULL` and `CLEANED` replies for one series.

use super::spec::{OutlierSpec, OutputFormat};
use crate::aggregators::BucketTimestamp;
use crate::analysis::outliers::{
    Anomaly, AnomalyDetectionMethodOptions, AnomalyDirection, AnomalyOptions, AnomalyResult,
    EWMA_DEFAULT_ALPHA, MethodInfo, RCF_DEFAULT_NUM_TREES, RCF_DEFAULT_SAMPLE_SIZE, RCFThreshold,
};
use crate::analysis::seasonality::Seasonality;
use crate::common::hash::{IntMap, IntSet};
use crate::common::replies::{ReplyContext, reply_with_counted_array, reply_with_sample};
use crate::common::{Sample, Timestamp};

/// How the analyzed series was bucketed, which `FULL` echoes as `aggregation`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BucketEcho {
    pub aggregator: &'static str,
    pub bucket_duration: u64,
    pub bucket_timestamp: BucketTimestamp,
    pub empty: bool,
    /// The epoch the buckets are aligned to.
    pub align: Timestamp,
}

/// Writes the reply `spec` asks for: `result` is detection over `samples`, and its indexes are
/// positions in `samples`. `buckets` describes how `samples` were bucketed, if they were.
pub(crate) fn reply_with_outliers(
    ctx: &ReplyContext,
    result: AnomalyResult,
    samples: &[Sample],
    spec: &OutlierSpec,
    buckets: Option<&BucketEcho>,
) {
    match spec.output {
        OutputFormat::Full => {
            reply_output_full(ctx, result, samples, spec.direction, &spec.options, buckets)
        }
        OutputFormat::Simple => reply_with_anomalies(ctx, &result, samples, spec.direction),
        OutputFormat::Cleaned => {
            reply_with_cleaned_samples(ctx, samples, &result.anomalies, spec.direction)
        }
    }
}

/// Returns only samples excluding anomalies in the specified direction.
fn reply_with_cleaned_samples(
    ctx: &ReplyContext,
    samples: &[Sample],
    outliers: &[Anomaly],
    direction: AnomalyDirection,
) {
    if outliers.is_empty() {
        return reply_with_samples(ctx, samples);
    }

    let excluded_indices: IntSet<usize> = outliers
        .iter()
        .filter(|anomaly| anomaly.signal.matches_direction(direction))
        .map(|anomaly| anomaly.index)
        .collect();

    let kept = samples.iter().enumerate().filter_map(|(idx, sample)| {
        if excluded_indices.contains(&idx) {
            None
        } else {
            Some(sample)
        }
    });
    reply_with_counted_array(ctx, kept, |sample| reply_with_sample(ctx, sample));
}

/// Returns anomalies only as a list of tuples (timestamp, value, anomaly_direction, score)
fn reply_with_anomalies(
    ctx: &ReplyContext,
    result: &AnomalyResult,
    samples: &[Sample],
    direction: AnomalyDirection,
) {
    // Collect only the anomalies
    let matching = result.anomalies.iter().filter_map(|outlier| {
        if !outlier.signal.matches_direction(direction) {
            return None;
        }
        samples.get(outlier.index).map(|sample| (outlier, sample))
    });
    reply_with_counted_array(ctx, matching, |(outlier, sample)| {
        reply_with_outlier(ctx, outlier, sample);
    });
}

fn reply_output_full(
    ctx: &ReplyContext,
    result: AnomalyResult,
    samples: &[Sample],
    direction: AnomalyDirection,
    options: &AnomalyOptions,
    buckets: Option<&BucketEcho>,
) {
    let mut map_len = 4; // method, direction, samples, parameters
    if result.method_info.is_some() {
        map_len += 1;
    }
    if options.seasonality.is_some() {
        map_len += 1;
    }
    if buckets.is_some() {
        map_len += 1;
    }

    ctx.reply_with_map(map_len);

    // Add method info
    ctx.reply_with_string("method");
    ctx.reply_with_string(result.method.short_name());
    ctx.reply_with_string("direction");
    ctx.reply_with_string(direction.name());

    // Add samples with scores and signal
    ctx.reply_with_string("samples");
    reply_with_samples_scores_and_signals(
        ctx,
        samples,
        &result.anomalies,
        &result.scores,
        direction,
    );

    // Add parameters
    ctx.reply_with_string("parameters");
    reply_with_parameters(ctx, &options.options, result.threshold);

    // Add seasonality info if available
    if let Some(seasonality) = &options.seasonality {
        ctx.reply_with_string("seasonality");
        match seasonality {
            Seasonality::Auto => {
                ctx.reply_with_map(1);
                ctx.reply_with_string("method");
                ctx.reply_with_string("auto");
            }
            Seasonality::Periods(periods) => {
                ctx.reply_with_map(1);
                ctx.reply_with_string("periods");
                ctx.reply_with_array(periods.len());
                for p in periods {
                    ctx.reply_with_integer(*p as i64);
                }
            }
        }
    }

    if let Some(buckets) = buckets {
        ctx.reply_with_string("aggregation");
        reply_with_buckets(ctx, buckets);
    }

    // Add method-specific info if available
    if let Some(method_info) = result.method_info {
        ctx.reply_with_string("method_info");
        match method_info {
            MethodInfo::Fenced {
                lower_fence,
                upper_fence,
                center_line,
            } => {
                let mut map_len: usize = 2;
                if center_line.is_some() {
                    map_len += 1;
                }
                ctx.reply_with_map(map_len);
                ctx.reply_with_string("lower_fence");
                ctx.reply_with_double(lower_fence);
                ctx.reply_with_string("upper_fence");
                ctx.reply_with_double(upper_fence);
                if let Some(center) = center_line {
                    ctx.reply_with_string("center_line");
                    ctx.reply_with_double(center);
                }
            }
            MethodInfo::Spc {
                control_limits,
                center_line,
            } => {
                ctx.reply_with_map(2);

                ctx.reply_with_string("control_limits");
                ctx.reply_with_array(2);
                ctx.reply_with_double(control_limits.0);
                ctx.reply_with_double(control_limits.1);

                ctx.reply_with_string("center_line");
                ctx.reply_with_double(center_line);
            }
        }
    }
}

fn reply_with_buckets(ctx: &ReplyContext, buckets: &BucketEcho) {
    ctx.reply_with_map(5);
    ctx.reply_with_string("aggregator");
    ctx.reply_with_string(buckets.aggregator);
    ctx.reply_with_string("bucket_duration");
    ctx.reply_with_integer(buckets.bucket_duration as i64);
    ctx.reply_with_string("bucket_timestamp");
    ctx.reply_with_string(match buckets.bucket_timestamp {
        BucketTimestamp::Start => "start",
        BucketTimestamp::Mid => "mid",
        BucketTimestamp::End => "end",
    });
    ctx.reply_with_string("empty");
    ctx.reply_with_bool(buckets.empty);
    ctx.reply_with_string("align");
    ctx.reply_with_integer(buckets.align);
}

fn reply_with_samples(ctx: &ReplyContext, samples: &[Sample]) {
    ctx.reply_with_array(samples.len());
    for sample in samples {
        reply_with_sample(ctx, sample);
    }
}

fn reply_with_samples_scores_and_signals(
    ctx: &ReplyContext,
    samples: &[Sample],
    anomalies: &[Anomaly],
    scores: &[f64],
    direction: AnomalyDirection,
) {
    if anomalies.is_empty() {
        ctx.reply_with_array(samples.len());
        for (sample, &score) in samples.iter().zip(scores.iter()) {
            ctx.reply_with_array(4);
            ctx.reply_with_integer(sample.timestamp);
            ctx.reply_with_double(sample.value);
            ctx.reply_with_double(score);
            ctx.reply_with_integer(0);
        }
        return;
    }

    let map: IntMap<usize, &Anomaly> = anomalies
        .iter()
        .map(|anomaly| (anomaly.index, anomaly))
        .collect();

    ctx.reply_with_array(samples.len());

    for (idx, (sample, &score)) in samples.iter().zip(scores.iter()).enumerate() {
        let mut signal = 0;

        if let Some(anomaly) = map
            .get(&idx)
            .filter(|a| a.signal.matches_direction(direction))
        {
            signal = anomaly.signal as i64;
        }

        ctx.reply_with_array(4);
        ctx.reply_with_integer(sample.timestamp);
        ctx.reply_with_double(sample.value);
        ctx.reply_with_double(score);
        ctx.reply_with_integer(signal);
    }
}

fn reply_with_outlier(ctx: &ReplyContext, outlier: &Anomaly, sample: &Sample) {
    ctx.reply_with_array(4);
    ctx.reply_with_integer(sample.timestamp);
    ctx.reply_with_double(sample.value);
    ctx.reply_with_integer(outlier.signal as i64);
    ctx.reply_with_double(outlier.score);
}

fn reply_with_parameters(
    ctx: &ReplyContext,
    options: &AnomalyDetectionMethodOptions,
    threshold: f64,
) {
    match options {
        AnomalyDetectionMethodOptions::Ewma(alpha) => {
            ctx.reply_with_map(1);
            ctx.reply_with_string("alpha");
            ctx.reply_with_double(alpha.unwrap_or(EWMA_DEFAULT_ALPHA));
        }
        AnomalyDetectionMethodOptions::ZScore(_)
        | AnomalyDetectionMethodOptions::ModifiedZScore(_)
        | AnomalyDetectionMethodOptions::InterQuartileRange(_) => {
            ctx.reply_with_map(1);
            ctx.reply_with_string("threshold");
            ctx.reply_with_double(threshold);
        }
        AnomalyDetectionMethodOptions::SmoothedZScore(opts) => {
            ctx.reply_with_map(3);
            ctx.reply_with_string("threshold");
            ctx.reply_with_double(opts.threshold);
            ctx.reply_with_string("lag");
            ctx.reply_with_integer(opts.lag as i64);
            ctx.reply_with_string("influence");
            ctx.reply_with_double(opts.influence);
        }
        AnomalyDetectionMethodOptions::Mad(opts)
        | AnomalyDetectionMethodOptions::DoubleMAD(opts) => {
            ctx.reply_with_map(2);
            ctx.reply_with_string("threshold");
            ctx.reply_with_double(opts.k);
            ctx.reply_with_string("estimator");
            ctx.reply_with_string(opts.estimator.alias());
        }
        AnomalyDetectionMethodOptions::Rcf(opts) => {
            let mut map_len = 3; // num_trees, sample_size, threshold
            if opts.time_decay.is_some() {
                map_len += 1;
            }
            if opts.shingle_size.is_some() {
                map_len += 1;
            }
            if opts.output_after.is_some() {
                map_len += 1;
            }
            ctx.reply_with_map(map_len);

            ctx.reply_with_string("num_trees");
            ctx.reply_with_integer(opts.num_trees.unwrap_or(RCF_DEFAULT_NUM_TREES) as i64);
            ctx.reply_with_string("sample_size");
            ctx.reply_with_integer(opts.sample_size.unwrap_or(RCF_DEFAULT_SAMPLE_SIZE) as i64);

            if let Some(threshold_opt) = &opts.threshold {
                match threshold_opt {
                    RCFThreshold::Contamination(c) => {
                        ctx.reply_with_string("contamination");
                        ctx.reply_with_double(*c);
                    }
                    RCFThreshold::StdDev(s) => {
                        ctx.reply_with_string("threshold");
                        ctx.reply_with_double(*s);
                    }
                }
            } else {
                // Always include threshold, even if default
                ctx.reply_with_string("threshold");
                ctx.reply_with_double(threshold);
            }

            if let Some(decay) = opts.time_decay {
                ctx.reply_with_string("decay");
                ctx.reply_with_double(decay);
            }
            if let Some(shingle) = opts.shingle_size {
                ctx.reply_with_string("shingle_size");
                ctx.reply_with_integer(shingle as i64);
            }
            if let Some(warmup) = opts.output_after {
                ctx.reply_with_string("output_after");
                ctx.reply_with_integer(warmup as i64);
            }
        }
        AnomalyDetectionMethodOptions::Esd(opts) => {
            let o = opts.clone().unwrap_or_default();
            let mut map_len = 1; // alpha
            if o.max_outliers.is_some() {
                map_len += 1;
            }
            ctx.reply_with_map(map_len);
            ctx.reply_with_string("alpha");
            ctx.reply_with_double(o.alpha);
            if let Some(max) = o.max_outliers {
                ctx.reply_with_string("max_outliers");
                ctx.reply_with_integer(max as i64);
            }
        }
        AnomalyDetectionMethodOptions::Cusum => {
            ctx.reply_with_map(0);
        }
    }
}
