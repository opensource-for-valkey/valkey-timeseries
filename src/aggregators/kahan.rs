use crate::common::hash::hash_f64;
use crate::common::rdb::{RdbSerializable, rdb_load_f64};
use get_size2::GetSize;
use std::hash::Hash;
use std::ops::{Add, AddAssign};
use valkey_module::{RedisModuleIO, ValkeyResult, raw};

/// Kahan summation for improved numerical stability when summing floating-point numbers.
#[derive(Clone, Copy, Debug, Default, GetSize, PartialEq)]
pub struct KahanSum {
    sum: f64,
    compensation: f64,
}

impl KahanSum {
    pub fn new() -> Self {
        Self {
            sum: 0.0,
            compensation: 0.0,
        }
    }

    pub fn reset(&mut self) {
        self.sum = 0.0;
        self.compensation = 0.0;
    }

    /// Reconstitutes a sum from its transported parts (see
    /// `PartialState::acc1`/`acc1_c` in the partial reducer). A plain f64 sum
    /// round-trips as `from_parts(sum, 0.0)`.
    pub(crate) fn from_parts(sum: f64, compensation: f64) -> Self {
        Self { sum, compensation }
    }

    /// Decomposes into `(sum, compensation)` for transport.
    pub(crate) fn into_parts(self) -> (f64, f64) {
        (self.sum, self.compensation)
    }

    /// The compensated sum. Neumaier's algorithm accumulates the running sum
    /// and the rounding error separately; the result is their sum.
    pub fn value(&self) -> f64 {
        self.sum + self.compensation
    }

    /// Returns the current error value
    pub fn err(&self) -> f64 {
        self.compensation
    }
}

impl Add<f64> for KahanSum {
    type Output = KahanSum;

    fn add(self, rhs: f64) -> Self::Output {
        let mut result = self;
        result += rhs;
        result
    }
}

impl AddAssign<f64> for KahanSum {
    fn add_assign(&mut self, rhs: f64) {
        let (sum, c) = kahan_inc(rhs, self.sum, self.compensation);
        self.sum = sum;
        self.compensation = c;
    }
}

impl AddAssign<&KahanSum> for KahanSum {
    /// Merges two independently accumulated sums (e.g. shard partials):
    /// two-sums the running sums via `kahan_inc` — which folds the rounding
    /// error into this side's compensation — then adds the other side's
    /// compensation. Order-insensitive up to one ulp of the compensation term.
    fn add_assign(&mut self, rhs: &KahanSum) {
        let (sum, compensation) = kahan_inc(rhs.sum, self.sum, self.compensation);
        self.sum = sum;
        self.compensation = compensation + rhs.compensation;
    }
}

impl AddAssign<KahanSum> for KahanSum {
    fn add_assign(&mut self, rhs: KahanSum) {
        *self += &rhs;
    }
}

impl RdbSerializable for KahanSum {
    fn rdb_save(&self, rdb: *mut RedisModuleIO) {
        raw::save_double(rdb, self.sum);
        raw::save_double(rdb, self.compensation);
    }

    fn rdb_load(rdb: *mut RedisModuleIO) -> ValkeyResult<Self> {
        let sum = rdb_load_f64(rdb)?;
        let compensation = rdb_load_f64(rdb)?;
        Ok(Self { sum, compensation })
    }
}

impl Hash for KahanSum {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        hash_f64(self.sum, state);
        hash_f64(self.compensation, state);
    }
}

#[derive(Clone, Copy, Debug, Default, GetSize, PartialEq)]
pub struct KahanAvg {
    /// `u64`, like the partial reducer's: a `u32` saturated and then inflated the mean. Free in
    /// size, since the `u32` was padded to 8 bytes anyway.
    count: u64,
    sum: KahanSum,
    /// The plain sum of every term times [`AVG_SHADOW_SCALE`]; see [`mean_of`].
    shadow: f64,
}

impl KahanAvg {
    pub fn reset(&mut self) {
        *self = Self::default();
    }

    #[inline]
    pub fn add(&mut self, inc: f64) {
        self.sum += inc;
        self.shadow += inc * AVG_SHADOW_SCALE;
        self.count = self.count.saturating_add(1);
    }

    pub fn value(&self) -> Option<f64> {
        if self.count == 0 {
            None
        } else {
            Some(mean_of(&self.sum, self.shadow, self.count as f64))
        }
    }
}

impl Hash for KahanAvg {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.count.hash(state);
        self.sum.hash(state);
        hash_f64(self.shadow, state);
    }
}

impl AddAssign<f64> for KahanAvg {
    fn add_assign(&mut self, rhs: f64) {
        self.add(rhs);
    }
}

impl RdbSerializable for KahanAvg {
    fn rdb_save(&self, rdb: *mut RedisModuleIO) {
        self.sum.rdb_save(rdb);
        raw::save_unsigned(rdb, self.count);
        raw::save_double(rdb, self.shadow);
    }

    fn rdb_load(rdb: *mut RedisModuleIO) -> ValkeyResult<Self> {
        let sum = KahanSum::rdb_load(rdb)?;
        let count = raw::load_unsigned(rdb)?;
        let shadow = rdb_load_f64(rdb)?;
        Ok(Self { count, sum, shadow })
    }
}

/// `2^-32`. AVG also sums its terms scaled by this, in a plain shadow sum read only when the
/// compensated sum overflowed: finite values then still have a representable mean (up to
/// `2^32` terms of `f64::MAX`). Scaling by a power of two is exact, and the shadow is an
/// independent chain, so the common path pays an extra multiply-add and nothing else.
///
/// The shadow is deliberately uncompensated, so after an overflow the mean is only as precise as
/// a naive sum of the inputs: `[M, M, 1, -M, -M]` (`M = f64::MAX`) averages to `0`, not `0.2`,
/// since the `1` is far below one ulp of the running total. Compensating it would put a second
/// Neumaier chain on every AVG sample to recover digits the inputs' magnitude doesn't carry.
pub(crate) const AVG_SHADOW_SCALE: f64 = 1.0 / 4_294_967_296.0;

/// The mean of `count` values, from their compensated sum and their [`AVG_SHADOW_SCALE`]d
/// shadow. A finite sum is used as is, so results without overflow are unchanged. Otherwise the
/// shadow decides: it is non-finite only when an input was, and then it carries the right sign,
/// whereas the compensated sum can't tell an overflow from an infinite input — `[-M, -M, +inf]`
/// overflows to `-inf` and then to NaN, where the mean is `+inf`.
#[inline]
pub(crate) fn mean_of(sum: &KahanSum, shadow: f64, count: f64) -> f64 {
    let total = sum.value();
    if total.is_finite() {
        total / count
    } else {
        shadow / count / AVG_SHADOW_SCALE
    }
}

/// Kahan summation increment with Neumaier improvement (1974)
///
/// Performs compensated summation to minimize floating-point rounding errors.
/// The Neumaier variant handles the case where the next term is larger than
/// the running sum, which the original Kahan algorithm (1965) did not address.
///
/// Returns (new_sum, new_compensation)
///
/// Adapted from opendata (https://github.com/databricks/opendata,
/// `timeseries/src/promql/operators/rollup.rs`).
/// Copyright (c) 2025 opendata-oss. Licensed under the MIT License.
// Safe to inline: Rust has no fast-math, so LLVM may not reassociate these operations.
#[inline(always)]
fn kahan_inc(inc: f64, sum: f64, c: f64) -> (f64, f64) {
    let t = sum + inc;

    let new_c = if t.is_infinite() {
        0.0
    } else if sum.abs() >= inc.abs() {
        // Neumaier improvement: swap roles when next term is larger
        c + ((sum - t) + inc)
    } else {
        c + ((inc - t) + sum)
    };

    (t, new_c)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A bucket past `u32::MAX` samples keeps counting: a saturated count kept adding to the
    /// sum and inflated the mean.
    #[test]
    fn test_avg_count_does_not_saturate_at_u32() {
        let n = u32::MAX as f64;
        let mut avg = KahanAvg {
            count: u32::MAX as _,
            sum: KahanSum::from_parts(2.0 * n, 0.0),
            shadow: 2.0 * n * AVG_SHADOW_SCALE,
        };
        for _ in 0..3 {
            avg.add(2.0);
        }
        assert_eq!(avg.value(), Some(2.0));
    }

    #[test]
    fn kahan_pins_the_compensated_result() {
        // A sequence whose naive sum loses bits: the compensated result is fixed here
        // bit-for-bit so a change in how `kahan_inc` is compiled (or written) shows up.
        let terms = [
            1e16, 1.0, -1e16, 0.1, 0.2, 0.3, 1e-8, -0.6, 1e16, 1.0, -1e16,
        ];
        let mut s = KahanSum::new();
        for t in terms {
            s += t;
        }
        let naive: f64 = terms.iter().sum();
        assert_ne!(
            s.value().to_bits(),
            naive.to_bits(),
            "the sequence must exercise compensation"
        );
        assert_eq!(s.value().to_bits(), 0x4000_0000_0157_98EE, "{}", s.value());
    }

    #[test]
    fn test_add_and_add_assign_f64() {
        let mut s = KahanSum::new();
        let s2 = s + 2.5f64;
        assert_eq!(s.value(), 0.0); // original unchanged
        assert!((s2.value() - 2.5).abs() < 1e-12);

        s += 1.5f64;
        assert!((s.value() - 1.5).abs() < 1e-12);

        s += 2.5f64;
        assert!((s.value() - 4.0).abs() < 1e-12);
    }

    #[test]
    fn test_add_assign_kahansum_combination() {
        let mut a = KahanSum::new();
        for _ in 0..1000 {
            a += 1e-6;
        }

        let mut b = KahanSum::new();
        b += 1000.0;

        let total_expected = a.value() + b.value();

        // combine by reference
        let mut combined = a;
        combined += &b;
        assert!((combined.value() - total_expected).abs() < 1e-9);

        // combine by value
        let mut combined2 = a;
        combined2 += b;
        assert!((combined2.value() - total_expected).abs() < 1e-9);
    }

    #[test]
    fn test_value_applies_compensation() {
        // Naive summation loses the 1.0s entirely (1e16 + 1.0 == 1e16), so
        // this only passes if value() folds the Neumaier compensation in.
        let mut s = KahanSum::new();
        for inc in [1e16, 1.0, 1.0, -1e16] {
            s += inc;
        }
        assert_eq!(s.value(), 2.0);
    }

    #[test]
    fn test_merge_catastrophic_cancellation() {
        // Split so each side carries a nonzero compensation and the running
        // sums cancel on merge; the naive merge of running sums yields 0.
        let mut a = KahanSum::new();
        a += 1e16;
        a += 1.0;
        let mut b = KahanSum::new();
        b += 1.0;
        b += -1e16;

        let mut merged = a;
        merged += &b;
        assert_eq!(merged.value(), 2.0);

        // merge order must not matter
        let mut merged2 = b;
        merged2 += &a;
        assert_eq!(merged2.value(), 2.0);
    }

    #[test]
    fn test_compensation_survives_inlining() {
        let mut sum = KahanSum::default();
        for value in [1e16, 1.0, 1.0, -1e16] {
            sum += value;
        }
        assert_eq!(sum.value(), 2.0);

        let mut sum = KahanSum::default();
        for value in [1.0, 1e100, 1.0, -1e100] {
            sum += value;
        }
        assert_eq!(sum.value(), 2.0);
    }

    /// An infinite input after an overflow decides the mean: the compensated sum overflowed to
    /// the opposite infinity and then to NaN, while the shadow saw only the infinite input.
    #[test]
    fn test_avg_infinite_input_after_overflow() {
        for sign in [1.0, -1.0] {
            let mut avg = KahanAvg::default();
            for v in [-f64::MAX, -f64::MAX, f64::INFINITY] {
                avg.add(sign * v);
            }
            assert_eq!(avg.value(), Some(sign * f64::INFINITY), "sign {sign}");
        }

        // Both infinities: no mean.
        let mut avg = KahanAvg::default();
        for v in [f64::MAX, f64::MAX, f64::INFINITY, f64::NEG_INFINITY] {
            avg.add(v);
        }
        assert!(avg.value().unwrap().is_nan());
    }

    #[test]
    fn test_kahan_avg() {
        let mut avg = KahanAvg::default();
        assert_eq!(avg.value(), None);

        avg.add(1.0);
        avg.add(2.0);
        avg.add(3.0);

        let v = avg.value().unwrap();
        assert!((v - 2.0).abs() < 1e-12);
        // the check count didn't overflow and is correct
        assert_eq!(avg.count, 3);
    }
}
