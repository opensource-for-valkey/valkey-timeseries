//! Shape-oriented sample generation.
//!
//! Where [`crate::tests::generators::generator`] produces range-bounded random
//! noise, the helpers here produce recognisable *shapes* (drift, periodic,
//! bursty, counters, ...) together with the timestamp spacing models used to
//! exercise the timestamp compressors. Values are absolute: the generator's
//! value range does not apply to these workloads.

use crate::common::{Sample, Timestamp};
use crate::common::rounding::round_to_decimal_digits;
use rand::prelude::{IndexedRandom, StdRng};
use rand_distr::{Distribution, Exp, Normal, Poisson, Uniform};

/// Decimal places kept by the `*_quantized` workloads. Two decimals is the
/// precision most collection agents report at, and it clears the low mantissa
/// bits that the XOR family would otherwise have to carry.
pub const QUANTIZED_DECIMALS: u8 = 2;

/// Spacing model applied to generated timestamps.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Default)]
pub enum TimestampModel {
    /// Fixed interval between samples.
    #[default]
    Regular,
    /// Fixed interval perturbed by +/- 50ms.
    Jitter,
    /// Exponentially distributed gaps with a mean of the sample interval.
    Irregular,
}

impl TimestampModel {
    pub const fn id(self) -> &'static str {
        match self {
            Self::Regular => "regular",
            Self::Jitter => "jitter",
            Self::Irregular => "irregular",
        }
    }

    pub const fn all() -> &'static [TimestampModel] {
        &[Self::Regular, Self::Jitter, Self::Irregular]
    }
}

/// Fraction of samples that arrive late under [`ArrivalOrder::Delayed`].
pub const LATE_SAMPLE_FRACTION: f64 = 0.10;

/// Furthest, in sample positions, that a late sample falls behind where it
/// belongs.
///
/// Bounded on purpose. Real out-of-order ingest is near-sorted - a collection
/// agent retries, a shard flushes a moment behind its neighbours - so lateness
/// is measured in samples, not in eras. A uniform shuffle would instead drop
/// nearly every write far below the block's last timestamp, which is a
/// different workload and not one anything generates.
pub const MAX_LATENESS: usize = 32;

/// The order in which a dataset's samples are presented to a chunk.
///
/// This is an axis of its own, not a spacing model: it leaves both the
/// timestamps and the values exactly as generated and changes only the sequence
/// they are written in. The stored result is therefore identical for any
/// encoding that sorts on write, and differs only where arrival order is
/// itself recorded in the layout - which, for a [`BlockChunk`], is the point.
///
/// [`BlockChunk`]: crate::series::chunks::block::BlockChunk
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Default)]
pub enum ArrivalOrder {
    /// Every sample arrives after the one before it.
    #[default]
    InOrder,
    /// Near-sorted: [`LATE_SAMPLE_FRACTION`] of samples arrive up to
    /// [`MAX_LATENESS`] positions behind where they belong.
    Delayed,
}

impl ArrivalOrder {
    pub const fn id(self) -> &'static str {
        match self {
            Self::InOrder => "in_order",
            Self::Delayed => "delayed",
        }
    }

    /// Whether a chunk fed this order can be filled by plain appends.
    ///
    /// The streaming encoders reject a backwards timestamp outright rather than
    /// re-encoding around it, so anything but [`InOrder`](Self::InOrder) has to
    /// be written through `upsert_sample`.
    pub const fn is_sorted(self) -> bool {
        matches!(self, Self::InOrder)
    }
}

/// Reorders `samples` to model how they arrive, leaving the multiset untouched.
///
/// Permuting rather than regenerating is what keeps an out-of-order row
/// comparable with its in-order twin: same timestamps, same values, same seed,
/// so any difference the report shows is the arrival order and nothing else.
/// It also guarantees the timestamps stay distinct, so a duplicate policy never
/// fires and the measurement is not quietly one of collision handling.
pub fn apply_arrival_order(
    order: ArrivalOrder,
    samples: Vec<Sample>,
    rng: &mut StdRng,
) -> Vec<Sample> {
    match order {
        ArrivalOrder::InOrder => samples,
        ArrivalOrder::Delayed => delay_samples(samples, rng),
    }
}

/// Holds back a minority of samples for a bounded number of positions.
///
/// Each sample is either emitted where it belongs or held with a due position
/// no more than [`MAX_LATENESS`] ahead; whatever has come due is released
/// first, so a held sample lands after the writes it was overtaken by. The
/// holding set stays small - the late fraction times the window - which is why
/// the linear scan of it costs nothing.
fn delay_samples(samples: Vec<Sample>, rng: &mut StdRng) -> Vec<Sample> {
    let unit = Uniform::new(0.0_f64, 1.0).expect("valid uniform distribution");
    let lateness =
        Uniform::new_inclusive(1_usize, MAX_LATENESS).expect("valid uniform distribution");

    let mut out = Vec::with_capacity(samples.len());
    let mut held: Vec<(usize, Sample)> = Vec::new();

    for (index, sample) in samples.into_iter().enumerate() {
        let mut position = 0;
        while position < held.len() {
            if held[position].0 <= index {
                out.push(held.remove(position).1);
            } else {
                position += 1;
            }
        }

        if unit.sample(rng) < LATE_SAMPLE_FRACTION {
            held.push((index + lateness.sample(rng), sample));
        } else {
            out.push(sample);
        }
    }

    held.sort_by_key(|(due, _)| *due);
    out.extend(held.into_iter().map(|(_, sample)| sample));
    out
}

pub fn generate_timestamps_with_model(
    model: TimestampModel,
    count: usize,
    start: Timestamp,
    interval_millis: i64,
    rng: &mut StdRng,
) -> Vec<Timestamp> {
    let mut timestamps = Vec::with_capacity(count);
    if count == 0 {
        return timestamps;
    }

    let mut ts = start;
    timestamps.push(ts);

    let jitter = Uniform::new_inclusive(-50_i64, 50_i64).expect("valid uniform distribution");
    let irregular = Exp::new(1.0 / interval_millis.max(1) as f64).expect("valid exp lambda");

    for _ in 1..count {
        let delta = match model {
            TimestampModel::Regular => interval_millis.max(1),
            TimestampModel::Jitter => (interval_millis + jitter.sample(rng)).max(1),
            TimestampModel::Irregular => irregular.sample(rng).round().max(1.0) as i64,
        };
        ts += delta;
        timestamps.push(ts);
    }
    timestamps
}

/// A value that never changes.
pub fn constant_values(count: usize) -> Vec<f64> {
    vec![42.0; count]
}

/// A value that never changes and is integral.
pub fn constant_int_values(count: usize) -> Vec<f64> {
    vec![1000.0; count]
}

/// A slowly wandering value bounded to a narrow band.
pub fn drift_values(count: usize, rng: &mut StdRng) -> Vec<f64> {
    let noise = Normal::new(0.0, 0.01).expect("valid normal");
    let mut value = 100.0;
    let min: f64 = 95.0;
    let max: f64 = 105.0;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let next: f64 = value + noise.sample(rng);
        value = next.clamp(min, max);
        out.push(value);
    }
    out
}

/// Alternating sine and sawtooth segments with a little noise.
pub fn periodic_values(count: usize, rng: &mut StdRng) -> Vec<f64> {
    let amplitude = 50.0;
    let period = 3600.0;
    let noise = Normal::new(0.0, amplitude / 100.0).expect("valid normal");
    let sawtooth_every = 5_000;
    let mut out = Vec::with_capacity(count);
    for idx in 0..count {
        let base = if (idx / sawtooth_every) % 2 == 0 {
            (2.0 * std::f64::consts::PI * (idx as f64) / period).sin() * amplitude
        } else {
            let pos = (idx % 512) as f64 / 512.0;
            (2.0 * pos - 1.0) * amplitude
        };
        out.push(base + noise.sample(rng));
    }
    out
}

/// Normally distributed values with a wide spread.
pub fn noisy_values(count: usize, rng: &mut StdRng) -> Vec<f64> {
    let dist = Normal::new(100.0, 25.0).expect("valid normal");
    (0..count).map(|_| dist.sample(rng)).collect()
}

/// Long quiet stretches punctuated by short high-amplitude bursts.
pub fn bursty_values(count: usize, rng: &mut StdRng) -> Vec<f64> {
    let quiet_noise = Normal::new(0.0, 0.01).expect("valid normal");
    let burst_noise = Normal::new(0.0, 20.0).expect("valid normal");
    let burst_length =
        Uniform::new_inclusive(200_usize, 500_usize).expect("valid uniform distribution");
    let mut out = Vec::with_capacity(count);
    let mut value: f64 = 100.0;
    let mut idx = 0;

    while idx < count {
        let quiet_segment = ((count - idx) as f64 * 0.8).round() as usize;
        let quiet_segment = quiet_segment.clamp(50, 4_000).min(count - idx);
        for _ in 0..quiet_segment {
            value = (value + quiet_noise.sample(rng)).clamp(95.0, 105.0);
            out.push(value);
        }
        idx += quiet_segment;
        if idx >= count {
            break;
        }

        let len = burst_length.sample(rng).min(count - idx);
        for _ in 0..len {
            out.push((value * 10.0) + burst_noise.sample(rng));
        }
        idx += len;
    }

    out
}

/// A monotonically increasing counter that periodically resets to zero.
pub fn counter_values(count: usize, rng: &mut StdRng) -> Vec<f64> {
    let inc = Poisson::new(10.0).expect("valid poisson");
    let reset_every = 50_000;
    let mut value = 0.0;
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        if i > 0 && i % reset_every == 0 {
            value = 0.0;
        }
        value += inc.sample(rng);
        out.push(value);
    }
    out
}

/// Values drawn from a small fixed set.
pub fn discrete_values(count: usize, rng: &mut StdRng) -> Vec<f64> {
    let choices = [0.0, 0.25, 0.5, 1.0];
    (0..count)
        .map(|_| *choices.choose(rng).expect("choices non-empty"))
        .collect()
}

/// Round every value to [`QUANTIZED_DECIMALS`] decimal places.
fn quantize(mut values: Vec<f64>) -> Vec<f64> {
    for value in values.iter_mut() {
        *value = round_to_decimal_digits(*value, QUANTIZED_DECIMALS);
    }
    values
}

/// [`drift_values`] reported at two decimal places.
pub fn drift_quantized_values(count: usize, rng: &mut StdRng) -> Vec<f64> {
    quantize(drift_values(count, rng))
}

/// [`periodic_values`] reported at two decimal places.
pub fn periodic_quantized_values(count: usize, rng: &mut StdRng) -> Vec<f64> {
    quantize(periodic_values(count, rng))
}

/// [`noisy_values`] reported at two decimal places.
pub fn noisy_quantized_values(count: usize, rng: &mut StdRng) -> Vec<f64> {
    quantize(noisy_values(count, rng))
}

/// [`bursty_values`] reported at two decimal places.
pub fn bursty_quantized_values(count: usize, rng: &mut StdRng) -> Vec<f64> {
    quantize(bursty_values(count, rng))
}

#[cfg(test)]
mod arrival_tests {
    use super::*;
    use rand::SeedableRng;

    fn sorted_samples(count: usize) -> Vec<Sample> {
        (0..count)
            .map(|i| Sample::new((i as i64 + 1) * 1000, i as f64))
            .collect()
    }

    fn reorder(count: usize, seed: u64) -> Vec<Sample> {
        let mut rng = StdRng::seed_from_u64(seed);
        apply_arrival_order(ArrivalOrder::Delayed, sorted_samples(count), &mut rng)
    }

    #[test]
    fn in_order_is_the_identity() {
        let samples = sorted_samples(500);
        let mut rng = StdRng::seed_from_u64(7);
        let out = apply_arrival_order(ArrivalOrder::InOrder, samples.clone(), &mut rng);
        assert_eq!(out, samples);
    }

    /// The permutation is what makes an out-of-order row comparable with its
    /// in-order twin, so it has to move samples without adding, dropping or
    /// altering any.
    #[test]
    fn delaying_preserves_the_samples_exactly() {
        let expected = sorted_samples(5_000);
        let mut actual = reorder(5_000, 42);
        assert_eq!(actual.len(), expected.len());
        actual.sort_by_key(|sample| sample.timestamp);
        assert_eq!(actual, expected);
    }

    /// Distinct timestamps in, distinct timestamps out - otherwise the report
    /// would be measuring duplicate-policy handling rather than arrival order.
    #[test]
    fn delaying_keeps_timestamps_distinct() {
        let out = reorder(5_000, 43);
        let mut seen: Vec<i64> = out.iter().map(|sample| sample.timestamp).collect();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), out.len());
    }

    #[test]
    fn delaying_actually_reorders() {
        let out = reorder(5_000, 44);
        let late = out
            .windows(2)
            .filter(|pair| pair[1].timestamp < pair[0].timestamp)
            .count();
        assert!(late > 0, "expected out-of-order arrivals, got none");
    }

    /// Lateness is bounded, which is what keeps this a near-sorted stream
    /// rather than a shuffle. A sample may arrive at most `MAX_LATENESS`
    /// positions after the position it belongs at.
    #[test]
    fn lateness_stays_within_the_window() {
        let out = reorder(20_000, 45);
        for (arrived_at, sample) in out.iter().enumerate() {
            // Timestamps are `(index + 1) * 1000`, so the sorted position is
            // recoverable from the timestamp itself.
            let belongs_at = (sample.timestamp / 1000 - 1) as usize;
            assert!(
                arrived_at >= belongs_at.saturating_sub(MAX_LATENESS)
                    && arrived_at <= belongs_at + MAX_LATENESS,
                "sample for position {belongs_at} arrived at {arrived_at}, beyond ±{MAX_LATENESS}"
            );
        }
    }

    /// The matrix is only reproducible if the permutation is.
    #[test]
    fn delaying_is_deterministic() {
        assert_eq!(reorder(2_000, 46), reorder(2_000, 46));
        assert_ne!(reorder(2_000, 46), reorder(2_000, 47));
    }
}
