//! Time-weighted averages are areas under straight lines between real samples,
//! divided by the time those lines cover. Storage traversal supplies endpoints;
//! this module only calculates values and the sample carried to the next bucket.
use crate::common::{Sample, Timestamp};
use get_size2::GetSize;

/// Time boundaries used to clip a bucket's line segments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, GetSize)]
pub struct BucketInterval {
    pub start: Timestamp,
    pub end: Timestamp,
}

impl BucketInterval {
    /// Whether `timestamp` is inside the interval, both ends included.
    pub fn contains(&self, timestamp: Timestamp) -> bool {
        self.start <= timestamp && timestamp <= self.end
    }
}

/// Bucket boundaries and the incoming sample, known before processing the bucket.
#[derive(Debug, Clone, Copy, PartialEq, GetSize)]
pub struct TwaOpening {
    pub interval: BucketInterval,
    pub incoming: Option<Sample>,
}

/// Bucket boundaries and neighboring samples used to calculate its average.
/// Unlike `TwaOpening`, this includes the closing sample found when leaving the bucket.
#[derive(Debug, Clone, Copy)]
pub struct TwaBucket {
    pub interval: BucketInterval,
    pub incoming: Option<Sample>,
    pub closing: Option<Sample>,
}

impl TwaBucket {
    /// The part of the bucket known before its first sample.
    pub fn opening(self) -> TwaOpening {
        TwaOpening {
            interval: self.interval,
            incoming: self.incoming,
        }
    }
}

/// Nearest real samples, in chronological order. Each side holds at most two:
/// the second timestamp sets the support of a gap at an edge of the series.
#[derive(Debug, Default, Clone)]
pub struct TwaNeighbors {
    pub left: Vec<Sample>,
    pub right: Vec<Sample>,
}

/// An empty or NaN-only bucket's boundaries and neighboring real samples.
#[derive(Debug, Clone)]
pub struct TwaGap {
    pub interval: BucketInterval,
    pub neighbors: TwaNeighbors,
}

/// Values times 2^-66: a duration is below 2^64 ms, so a scaled value times a duration,
/// and a difference of two scaled values times a duration, stay below `f64::MAX`.
const TWA_SHADOW_SCALE: f64 = 1.0 / 73_786_976_294_838_206_464.0;

/// Running area, covered time, and latest samples for one bucket.
/// Compaction keeps this state between writes; queries process a bucket at once.
/// `scaled_area` is `area` over values times [`TWA_SHADOW_SCALE`]. It is read only when `area`
/// overflows, so it does not change a result that `area` gives.
#[derive(Debug, Clone, Copy, PartialEq, GetSize)]
pub struct TwaState {
    pub(crate) opening: TwaOpening,
    pub(crate) last_real: Option<Sample>,
    pub(crate) area: f64,
    pub(crate) scaled_area: f64,
    pub(crate) duration: f64,
    pub(crate) point_value: Option<f64>,
}

impl TwaState {
    /// A bucket with no samples yet. An incoming real sample inside the interval is its value
    /// until a line covers any time.
    pub fn new(opening: TwaOpening) -> Self {
        Self {
            point_value: opening
                .incoming
                .filter(|p| !p.value.is_nan() && opening.interval.contains(p.timestamp))
                .map(|p| p.value),
            opening,
            last_real: None,
            area: 0.0,
            scaled_area: 0.0,
            duration: 0.0,
        }
    }

    /// Whether the bucket received a sample that is not NaN.
    pub fn has_real_samples(&self) -> bool {
        self.last_real.is_some()
    }

    /// The real sample a line to the next sample starts from: this bucket's last, else the
    /// incoming one.
    pub fn previous_real(&self) -> Option<Sample> {
        self.last_real
            .or(self.opening.incoming.filter(|p| !p.value.is_nan()))
    }

    /// Adds the bucket's next sample, in time order. A NaN sample is skipped.
    pub fn step(mut self, sample: Sample) -> Self {
        self.push(sample);
        self
    }

    /// [`Self::step`] in place.
    pub fn push(&mut self, sample: Sample) {
        if sample.value.is_nan() {
            return;
        }
        if let Some(previous) = self.previous_real() {
            self.add_segment(previous, sample);
        }
        if self.point_value.is_none() && self.opening.interval.contains(sample.timestamp) {
            self.point_value = Some(sample.value);
        }
        self.last_real = Some(sample);
    }

    /// The bucket's average, once `closing`, the sample after it, ends its last line.
    pub fn finish(mut self, closing: Option<Sample>) -> f64 {
        if let Some(closing) = closing.filter(|p| !p.value.is_nan()) {
            if let Some(previous) = self.previous_real() {
                self.add_segment(previous, closing);
            } else if self.point_value.is_none()
                && self.opening.interval.contains(closing.timestamp)
            {
                self.point_value = Some(closing.value);
            }
        }
        if self.duration > 0.0 {
            self.mean()
        } else {
            self.point_value.unwrap_or(f64::NAN)
        }
    }

    /// `area / duration`, from the scaled area when `area` overflowed. A finite scaled area
    /// means finite values, whose average is finite: rounding must not carry it past the limit.
    fn mean(&self) -> f64 {
        if self.area.is_finite() {
            self.area / self.duration
        } else if self.scaled_area.is_finite() {
            (self.scaled_area / self.duration / TWA_SHADOW_SCALE).clamp(-f64::MAX, f64::MAX)
        } else {
            self.scaled_area / self.duration / TWA_SHADOW_SCALE
        }
    }

    /// Adds the part of the line from `a` to `b` inside the interval, and the value at the
    /// interval's start when the line crosses it.
    fn add_segment(&mut self, mut a: Sample, mut b: Sample) {
        if a.timestamp > b.timestamp {
            std::mem::swap(&mut a, &mut b);
        }
        if a.timestamp == b.timestamp {
            // LATEST at a stored sample's timestamp: with no line through the bucket, the later
            // sample is its value, as the closed bucket will be.
            if self.duration == 0.0 && self.opening.interval.contains(b.timestamp) {
                self.point_value = Some(b.value);
            }
            return;
        }
        let interval = self.opening.interval;
        let start = interval.start.max(a.timestamp);
        let end = interval.end.min(b.timestamp);
        let crosses_start = a.timestamp <= interval.start && interval.start <= b.timestamp;
        if end > start {
            let duration = timestamp_distance(start, end);
            let (first, last) = (interpolate(a, b, start), interpolate(a, b, end));
            self.area += (first + last) * (duration / 2.0);
            self.scaled_area +=
                (first * TWA_SHADOW_SCALE + last * TWA_SHADOW_SCALE) * (duration / 2.0);
            self.duration += duration;
            if crosses_start {
                // `start` is the interval's start here, so `first` is the value there.
                self.point_value = Some(first);
            }
        } else if crosses_start {
            self.point_value = Some(interpolate(a, b, interval.start));
        }
    }
}

/// `end - start` in milliseconds, without overflow.
fn timestamp_distance(start: Timestamp, end: Timestamp) -> f64 {
    (i128::from(end) - i128::from(start)) as f64
}

/// The value at `timestamp` on the line from `a` to `b`. A point between two finite values
/// is finite: when the slope overflows, the line is drawn through scaled values instead.
/// A line with an infinite end is that infinity inside, and NaN between opposite
/// infinities, as `avg` of the two ends is.
fn interpolate(a: Sample, b: Sample, timestamp: Timestamp) -> f64 {
    if timestamp == a.timestamp {
        return a.value;
    }
    if timestamp == b.timestamp {
        return b.value;
    }
    if a.value.is_infinite() || b.value.is_infinite() {
        return a.value + b.value;
    }
    let point_between = |from: f64, to: f64| {
        from + (to - from) * timestamp_distance(a.timestamp, timestamp)
            / timestamp_distance(a.timestamp, b.timestamp)
    };
    let value = point_between(a.value, b.value);
    if value.is_finite() {
        value
    } else {
        // Undoing the scale can round past the limit; the point lies between its ends.
        let scaled = point_between(a.value * TWA_SHADOW_SCALE, b.value * TWA_SHADOW_SCALE);
        (scaled / TWA_SHADOW_SCALE).clamp(a.value.min(b.value), a.value.max(b.value))
    }
}

/// The average of one bucket, from its own samples in time order and the samples around it.
pub fn twa_bucket(bucket: TwaBucket, samples: &[Sample]) -> f64 {
    samples
        .iter()
        .copied()
        .fold(TwaState::new(bucket.opening()), TwaState::step)
        .finish(bucket.closing)
}

/// Gap filling skips NaNs independently of the carry used by populated buckets.
/// At a data edge, hold the edge value over half the adjacent sample spacing,
/// rounded down. A bucket that overlaps this support reports the edge value.
pub fn twa_gap(gap: &TwaGap) -> f64 {
    let TwaNeighbors { left, right } = &gap.neighbors;
    if let (Some(&a), Some(&b)) = (left.last(), right.first()) {
        return twa_bucket(
            TwaBucket {
                interval: gap.interval,
                incoming: Some(a),
                closing: Some(b),
            },
            &[],
        );
    }
    if left.len() >= 2 {
        let a = left[left.len() - 2];
        let b = left[left.len() - 1];
        let limit =
            i128::from(b.timestamp) + (i128::from(b.timestamp) - i128::from(a.timestamp)) / 2;
        return if i128::from(gap.interval.start) < limit {
            b.value
        } else {
            f64::NAN
        };
    }
    if right.len() >= 2 {
        let a = right[0];
        let b = right[1];
        let limit =
            i128::from(a.timestamp) - (i128::from(b.timestamp) - i128::from(a.timestamp)) / 2;
        return if i128::from(gap.interval.end) > limit {
            a.value
        } else {
            f64::NAN
        };
    }
    f64::NAN
}
