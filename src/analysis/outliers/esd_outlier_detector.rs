use crate::analysis::math::{is_constant, robust_scale_from_mad};
use crate::analysis::outliers::utils::normalize_evidence;
use crate::analysis::outliers::{
    Anomaly, AnomalyDetector, AnomalyMethod, AnomalyResult, AnomalySignal,
};
use crate::analysis::{TimeSeriesAnalysisError, TimeSeriesAnalysisResult};
use statrs::distribution::{ContinuousCDF, StudentsT};
use statrs::function::{beta::beta_reg, gamma::ln_gamma};
use std::f64::consts::PI;

/// How many outliers ESD searches for when `max_outliers` is not given, upper-bounded
/// by `n / 2`. `Classic` re-fits the whole sample at each step, so an `n / 2` default made
/// the cost at least quadratic in the sample size.
pub const ESD_DEFAULT_MAX_OUTLIERS: usize = 100;

/// The largest explicit `max_outliers` ESD accepts. Bounds the number of step-down
/// iterations, and with it the cost of one detection.
pub const ESD_MAX_ITERATIONS: usize = 1_000;

/// Which location/scale pair the studentized statistic is built from.
///
/// The distinction is the one the literature draws between Rosner's generalized
/// ESD and the "hybrid" variant. Rosner's procedure studentizes against the
/// mean and sample standard deviation; both are themselves pulled by the
/// outliers under test, which is the masking effect ESD's step-down loop is
/// trying to overcome. The hybrid form substitutes the median and a
/// normal-consistent MAD, so the reference point barely moves as outliers are
/// removed.
///
/// This was previously a `hybrid: bool` whose `true` arm selected *mean/std* —
/// the opposite of what the name claims in Rosner and in Twitter's S-H-ESD.
/// Naming the two variants removes the polarity that hid the inversion.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum EsdEstimator {
    /// Median and normal-consistent MAD. Robust, and the default.
    #[default]
    Hybrid,
    /// Mean and sample standard deviation, as in Rosner (1983).
    Classic,
}

impl EsdEstimator {
    pub fn is_hybrid(&self) -> bool {
        *self == EsdEstimator::Hybrid
    }
}

impl std::fmt::Display for EsdEstimator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                EsdEstimator::Hybrid => "hybrid",
                EsdEstimator::Classic => "classic",
            }
        )
    }
}

/// ESD (Extreme Studentized Deviate) anomaly detector
/// https://www.itl.nist.gov/div898/handbook/eda/section3/eda35h3.htm
#[derive(Clone, Debug)]
pub struct ESDOutlierOptions {
    /// Significance level for the statistical test (e.g., 0.05)
    pub alpha: f64,
    /// Location/scale pair backing the test statistic.
    pub estimator: EsdEstimator,
    /// Maximum number of outliers to detect. Must be < n/2 and at most [`ESD_MAX_ITERATIONS`].
    /// If None, uses n/2, capped at [`ESD_DEFAULT_MAX_OUTLIERS`].
    pub max_outliers: Option<usize>,
}

impl Default for ESDOutlierOptions {
    fn default() -> Self {
        ESDOutlierOptions {
            alpha: 0.05,
            estimator: EsdEstimator::Hybrid,
            max_outliers: None,
        }
    }
}

/// Outlier detector based on the Extreme Studentized Deviate (ESD) test. Used to detect one or more outliers in a
/// univariate data set that follows an approximately normal distribution
///
/// Rosner, Bernard (May 1983), Percentage Points for a Generalized ESD Many-Outlier Procedure, Technometrics, 25(2), pp. 165-172.
/// https://www.itl.nist.gov/div898/handbook/eda/section3/eda35h3.htm
pub struct ESDOutlierDetector {
    /// Significance level for a hypothesis test. Lower alpha means more conservative (fewer outliers).
    alpha: f64,
    /// Location/scale pair backing the test statistic.
    estimator: EsdEstimator,
    /// Maximum number of outliers to detect. Must be < n/2 and at most [`ESD_MAX_ITERATIONS`].
    /// If None, uses n/2, capped at [`ESD_DEFAULT_MAX_OUTLIERS`].
    max_outliers: Option<usize>,
}

impl Default for ESDOutlierDetector {
    fn default() -> Self {
        ESDOutlierDetector {
            alpha: 0.05,
            estimator: EsdEstimator::Hybrid,
            max_outliers: None,
        }
    }
}

impl ESDOutlierDetector {
    pub fn new(alpha: f64, estimator: EsdEstimator, max_outliers: Option<usize>) -> Self {
        ESDOutlierDetector {
            alpha,
            estimator,
            max_outliers,
        }
    }
}

/// ESD deliberately implements only [`AnomalyDetector`], not [`PointDetector`]:
/// its verdict comes from iteratively removing the most extreme observation and
/// re-testing, so "is this point an outlier?" has no answer independent of the
/// rest of the sample.
impl AnomalyDetector for ESDOutlierDetector {
    fn method(&self) -> AnomalyMethod {
        AnomalyMethod::Esd
    }

    fn detect(&mut self, ts: &[f64]) -> TimeSeriesAnalysisResult<AnomalyResult> {
        detect_anomalies_esd(ts, self.alpha, self.estimator, self.max_outliers)
    }
}

/// The number of step-down iterations ESD runs on `n` observations: `explicit` when given,
/// otherwise `n / 2` capped at [`ESD_DEFAULT_MAX_OUTLIERS`].
///
/// This is the single statement of the bound. It does not validate `explicit` — that stays in
/// [`detect_anomalies_esd`] — so a caller predicting cost must pass a value that already passed it.
pub(crate) fn effective_max_outliers(n: usize, explicit: Option<usize>) -> usize {
    explicit.unwrap_or_else(|| (n / 2).min(ESD_DEFAULT_MAX_OUTLIERS))
}

fn detect_anomalies_esd(
    data: &[f64],
    alpha: f64,
    estimator: EsdEstimator,
    max_outliers: Option<usize>,
) -> TimeSeriesAnalysisResult<AnomalyResult> {
    let n = data.len();

    // Parameter check: max_outliers
    let rejection = max_outliers.and_then(|m| {
        if m >= n / 2 {
            Some(format!(
                "max_outliers must be less than n/2. Got max_outliers = {m} and n = {n}"
            ))
        } else if m > ESD_MAX_ITERATIONS {
            Some(format!(
                "max_outliers must be at most {ESD_MAX_ITERATIONS}. Got max_outliers = {m}"
            ))
        } else {
            None
        }
    });
    if let Some(message) = rejection {
        return Err(TimeSeriesAnalysisError::InvalidParameter {
            name: "max_outliers".to_string(),
            message,
        });
    }
    let max_outliers = effective_max_outliers(n, max_outliers);

    // Perform ESD test
    let (anomalies, scores) = esd_test(data, alpha, estimator, max_outliers)?;

    Ok(AnomalyResult {
        anomalies,
        scores,
        method_info: None,
        threshold: max_outliers as f64, // ESD doesn't have a fixed threshold, so we can return the max outlier count as info
        method: AnomalyMethod::Esd,
    })
}

/// A candidate produced by one iteration of the step-down loop, with everything
/// the decision rule and the score each need.
///
/// The statistic and its critical value are kept *as numbers*. The truncation
/// rule used to recover "was `stat > lambda`?" by asking whether the presentation
/// score exceeded 0.5, which coupled a statistical decision to a display
/// convention — and made rescoring the retained candidates impossible without
/// changing the values the decision reads.
struct Candidate {
    index: usize,
    value: f64,
    signal: AnomalySignal,
    /// The studentized statistic for this iteration.
    stat: f64,
    /// The critical value this iteration's statistic was tested against.
    lambda: f64,
}

impl Candidate {
    /// Rosner's per-iteration test, asked of the statistics directly.
    fn rejects_null(&self) -> bool {
        self.stat > self.lambda
    }
}

/// Rosner's critical values for the steps of one test, in order.
///
/// Step `i` needs `λ = (n − 1)·t / sqrt((n − 2 + t²)·n)`, where `t` is the Student-t quantile
/// with `n − 2` degrees of freedom whose upper tail is `alpha / (2n)`. Inverting the t
/// distribution costs about 2 µs, most of a step once the fit is logarithmic. Consecutive
/// steps differ by one observation, so the last two quantiles, extrapolated, start within about
/// 1e-6 of the next one, and Halley's method on the upper tail finishes it in about two tail
/// evaluations (~0.3 µs each). `StudentsT::inverse_cdf` seeds the first step and is the
/// fallback.
///
/// The tail comes from `statrs`' regularized incomplete beta, which loses about 1e-10 of
/// relative accuracy at large degrees of freedom (its prefactor subtracts two large
/// `ln_gamma` values). That bounds both methods; the iteration stops on a step below 1e-9 of
/// `t`, whose tail then matches `alpha / (2n)` to about 1e-10, where `inverse_cdf`, handed
/// `1 − alpha / (2n)`, misses it by up to 1e-8.
struct CriticalValues {
    alpha: f64,
    /// The last two `(n, t)` pairs, most recent last.
    previous: [Option<(f64, f64)>; 2],
}

impl CriticalValues {
    fn new(alpha: f64) -> Self {
        CriticalValues {
            alpha,
            previous: [None, None],
        }
    }

    /// The critical value for a step with `n > 2` observations still active.
    fn lambda(&mut self, n: f64) -> TimeSeriesAnalysisResult<f64> {
        let t = self.quantile(n)?;
        self.previous = [self.previous[1], Some((n, t))];
        Ok(((n - 1.0) * t) / (n * n - 2.0 * n + n * t * t).sqrt())
    }

    fn quantile(&self, n: f64) -> TimeSeriesAnalysisResult<f64> {
        let nu = n - 2.0;
        let tail = self.alpha / (2.0 * n);
        let guess = match self.previous {
            [Some((n2, t2)), Some((n1, t1))] if n1 == n + 1.0 && n2 == n + 2.0 => {
                Some(2.0 * t1 - t2)
            }
            [_, Some((n1, t1))] if n1 == n + 1.0 => Some(t1),
            _ => None,
        };
        if let Some(t) = guess.and_then(|guess| refine_t_quantile(nu, tail, guess)) {
            return Ok(t);
        }
        let seed = t_quantile_by_inversion(self.alpha, n)?;
        Ok(refine_t_quantile(nu, tail, seed).unwrap_or(seed))
    }
}

/// The Student-t quantile with `n − 2` degrees of freedom and upper tail `alpha / (2n)`, by
/// inverting the distribution.
fn t_quantile_by_inversion(alpha: f64, n: f64) -> TimeSeriesAnalysisResult<f64> {
    // A valid alpha/n pair already produces a value in this interval. Clamp
    // as a final guard against future changes or floating-point edge cases:
    // `StudentsT::inverse_cdf` asserts rather than returning an error for a
    // probability outside its closed input range.
    let prob = (1.0 - alpha / (2.0 * n)).clamp(f64::MIN_POSITIVE, 1.0 - f64::EPSILON);
    let student_t = StudentsT::new(0.0, 1.0, n - 2.0).map_err(|e| {
        TimeSeriesAnalysisError::InvalidParameter {
            name: "df".to_string(),
            message: format!("Failed to create t-distribution: {}", e),
        }
    })?;
    Ok(student_t.inverse_cdf(prob))
}

/// The upper tail of the Student-t distribution with `nu` degrees of freedom at `t > 0`.
fn t_upper_tail(nu: f64, t: f64) -> f64 {
    0.5 * beta_reg(nu / 2.0, 0.5, nu / (nu + t * t))
}

/// Refine `guess` to the `t > 0` whose upper tail with `nu` degrees of freedom is `tail`, by
/// Halley's method. `None` when it does not settle within a few steps or leaves `t > 0`.
fn refine_t_quantile(nu: f64, tail: f64, guess: f64) -> Option<f64> {
    if !(guess.is_finite() && guess > 0.0) {
        return None;
    }
    // log of the density's normalizing constant.
    let ln_norm = ln_gamma((nu + 1.0) / 2.0) - ln_gamma(nu / 2.0) - 0.5 * (nu * PI).ln();
    let mut t = guess;
    for _ in 0..8 {
        let density = (ln_norm - (nu + 1.0) / 2.0 * (t * t / nu).ln_1p()).exp();
        // Newton's step on `tail − upper_tail(t)`, then Halley's correction for its curvature:
        // the density's log-derivative is `−(nu + 1)·t / (nu + t²)`.
        let newton = (tail - t_upper_tail(nu, t)) / density;
        let step = newton / (1.0 + newton * (nu + 1.0) * t / (2.0 * (nu + t * t)));
        let next = t - step;
        if !(next.is_finite() && next > 0.0) {
            return None;
        }
        if step.abs() <= 1e-9 * next {
            return Some(next);
        }
        t = next;
    }
    None
}

/// Perform the Extreme Studentized Deviate (ESD) test to detect potential outliers in the data.
///
/// - `data`: slice of f64 values (original data)
/// - `alpha`: significance level (default 0.05)
/// - `estimator`: location/scale pair backing the statistic — see [`EsdEstimator`]
/// - `max_out`: the number of step-down iterations to run, already resolved by [`effective_max_outliers`]
///
/// Returns a `TimeSeriesAnalysisResult<(Vec<Anomaly>, Vec<f64>)>` pair where `anomalies` contains
/// detailed `Anomaly` structs (signal direction, original value/index, normalized score) and `scores`
/// provides a [0.0, 1.0] normalized anomaly score for every observation.
fn esd_test(
    data: &[f64],
    alpha: f64,
    estimator: EsdEstimator,
    max_out: usize,
) -> TimeSeriesAnalysisResult<(Vec<Anomaly>, Vec<f64>)> {
    esd_test_with(data, alpha, estimator, max_out, true)
}

/// [`esd_test`], with `allow_window = false` forcing the per-step refit so tests can hold
/// the sorted window to it bit for bit.
fn esd_test_with(
    data: &[f64],
    alpha: f64,
    estimator: EsdEstimator,
    max_out: usize,
    allow_window: bool,
) -> TimeSeriesAnalysisResult<(Vec<Anomaly>, Vec<f64>)> {
    // This is normally enforced by the command parser, but ESD is also used
    // through the analysis API. Keeping the invariant here prevents invalid
    // quantiles from reaching `statrs`, which asserts its CDF input range.
    if !(alpha > 0.0 && alpha < 1.0) {
        return Err(TimeSeriesAnalysisError::InvalidParameter {
            name: "alpha".to_string(),
            message: format!("alpha must be in the range (0, 1), got {alpha}"),
        });
    }

    let n_total = data.len();

    // A finite constant Hybrid sample scores zero at every step, so skip the loop.
    if estimator.is_hybrid() && data.first().is_some_and(|v| v.is_finite()) && is_constant(data) {
        return Ok((Vec::new(), vec![0.0; n_total]));
    }

    let mut active = ActiveSet::new(data, estimator, allow_window);
    let mut candidates: Vec<Candidate> = Vec::new();

    // per-observation scores (original ordering)
    let mut scores: Vec<f64> = vec![0.0; n_total];

    // track the last computed lambda to score remaining points consistently
    let mut last_lambda: Option<f64> = None;
    let mut critical_values = CriticalValues::new(alpha);

    for _ in 0..max_out {
        if active.len() < 3 {
            // need at least 3 to compute t with df = n - 2 > 0
            break;
        }

        // One fit per step: the statistic is studentized against this same loc/scale.
        let Some(step) = active.step(estimator) else {
            break;
        };

        // compute critical value using the current active count
        let n = active.len() as f64;
        if n - 2.0 <= 0.0 {
            break;
        }
        let critical_value = critical_values.lambda(n)?;

        // remember latest lambda
        last_lambda = Some(critical_value);

        let signal = if step.value > step.loc {
            AnomalySignal::Positive
        } else {
            AnomalySignal::Negative
        };

        candidates.push(Candidate {
            index: step.index,
            // The active set may hold the values rescaled; report the observation itself.
            value: data[step.index],
            signal,
            stat: step.stat,
            lambda: critical_value,
        });

        active.remove(step.removal);
    }

    // Rosner's step-down rule: find the largest k whose statistic beats its own
    // critical value, and declare all candidates i <= k outliers — including any
    // that individually failed their own test. The decision reads the statistics
    // directly, so it no longer depends on the presentation scale.
    let k = candidates
        .iter()
        .rposition(Candidate::rejects_null)
        .map_or(0, |i| i + 1);

    // Candidates past k were tested and not rejected. They keep their own
    // per-iteration score, which sits at or below 0.5 by construction.
    for candidate in &candidates[k..] {
        scores[candidate.index] = normalize_evidence(candidate.stat, candidate.lambda);
    }

    candidates.truncate(k);

    // Retained candidates are scored against lambda_k — the critical value that
    // actually justified the family-wise decision — rather than each against its
    // own. Every retained candidate was admitted by that one test, so that is
    // the test they should be measured against.
    //
    // The statistic is generally non-increasing across iterations (each removes
    // the most extreme remaining point), so retained candidates land above
    // lambda_k on their own. That is not guaranteed, though: the scale estimate
    // shrinks alongside the statistic. Flooring at the accepted statistic keeps
    // every retained candidate at least as anomalous as the one whose test
    // admitted the whole family, which is what makes `score > 0.5 <=> flagged`
    // hold here without a carve-out.
    let anomalies: Vec<Anomaly> = if let Some(accepted) = candidates.last() {
        let (lambda_k, stat_k) = (accepted.lambda, accepted.stat);
        candidates
            .iter()
            .map(|candidate| {
                let score = normalize_evidence(candidate.stat.max(stat_k), lambda_k);
                scores[candidate.index] = score;
                Anomaly {
                    signal: candidate.signal,
                    value: candidate.value,
                    score,
                    index: candidate.index,
                }
            })
            .collect()
    } else {
        Vec::new()
    };

    // Score whatever the loop never masked. These points were examined and not
    // rejected, so their scores must sit on the not-flagged side — but `max_out`
    // can stop the loop with strong outliers still active, whose statistic would
    // otherwise exceed the last critical value. Widening the boundary to the
    // largest surviving statistic puts the most extreme of them exactly on 0.5
    // and the rest below, which keeps them ranked instead of clamping them into
    // a tie.
    active.score_remaining(estimator, last_lambda.unwrap_or(0.0), &mut scores);

    Ok((anomalies, scores))
}

/// One step-down iteration's fit and its most extreme observation.
struct Step {
    loc: f64,
    stat: f64,
    index: usize,
    value: f64,
    removal: Removal,
}

/// Where the chosen observation sits in its [`ActiveSet`].
#[derive(Clone, Copy)]
enum Removal {
    /// Position in [`ActiveSet::Points`], or a sorted position in [`ActiveSet::Window`] once
    /// it tracks removals in its tree.
    At(usize),
    /// The low end of [`ActiveSet::Window`].
    Low,
    /// The high end of [`ActiveSet::Window`].
    High,
}

/// The observations still under test. Both forms produce the same fit and the same choice at
/// every step, bit for bit.
enum ActiveSet {
    /// `(original index, value)` in arbitrary order, refitted from scratch at each step. Each
    /// step removes the chosen point with `swap_remove`, so nothing may depend on the order.
    /// Serves `Classic`, and `Hybrid` on input the window does not take.
    Points {
        points: Vec<(usize, f64)>,
        scratch: Vec<f64>,
        /// `points` rescaled by [`hybrid_rescale`], on the steps that need it.
        scaled: Vec<(usize, f64)>,
    },
    /// Hybrid on finite values: sorted once, then shrunk.
    Window(SortedWindow),
}

impl ActiveSet {
    fn new(data: &[f64], estimator: EsdEstimator, allow_window: bool) -> Self {
        let points: Vec<(usize, f64)> = data.iter().copied().enumerate().collect();
        // `TS.OUTLIERS` leaves non-finite values out before detection; the window's ordering
        // of deviations needs them gone, and its tree stores positions as `u32`.
        if allow_window
            && estimator.is_hybrid()
            && data.len() < u32::MAX as usize
            && data.iter().all(|v| v.is_finite())
        {
            ActiveSet::Window(SortedWindow::new(points))
        } else {
            ActiveSet::Points {
                points,
                scratch: Vec::new(),
                scaled: Vec::new(),
            }
        }
    }

    fn len(&self) -> usize {
        match self {
            ActiveSet::Points { points, .. } => points.len(),
            ActiveSet::Window(window) => window.len,
        }
    }

    fn step(&mut self, estimator: EsdEstimator) -> Option<Step> {
        match self {
            ActiveSet::Points {
                points,
                scratch,
                scaled,
            } => {
                let points = rescaled_points(points, estimator, scaled);
                let (loc, scale) = loc_and_scale(points, estimator, scratch)?;
                let (stat, pos) = calc_test_statistic(points, loc, scale);
                let (index, value) = points[pos];
                Some(Step {
                    loc,
                    stat,
                    index,
                    value,
                    removal: Removal::At(pos),
                })
            }
            ActiveSet::Window(window) => Some(window.step()),
        }
    }

    fn remove(&mut self, removal: Removal) {
        match self {
            ActiveSet::Points { points, .. } => {
                let Removal::At(pos) = removal else {
                    unreachable!("a removal always comes from the set's own step");
                };
                points.swap_remove(pos);
            }
            ActiveSet::Window(window) => window.remove(removal),
        }
    }

    fn score_remaining(&mut self, estimator: EsdEstimator, lambda: f64, scores: &mut [f64]) {
        match self {
            ActiveSet::Points {
                points,
                scratch,
                scaled,
            } => {
                let points = rescaled_points(points, estimator, scaled);
                if let Some((loc, scale)) = loc_and_scale(points, estimator, scratch) {
                    score_points(points.iter().copied(), loc, scale, lambda, scores);
                }
            }
            ActiveSet::Window(window) => {
                if window.len > 0 {
                    let (loc, scale) = window.fit();
                    let factor = window.factor;
                    let active = window
                        .active()
                        .map(move |(index, value)| (index, value * factor));
                    score_points(active, loc, scale, lambda, scores);
                }
            }
        }
    }
}

/// The refit's active points as this step fits them: rescaled by [`hybrid_rescale`] into
/// `scaled` when Hybrid needs it, and `points` itself otherwise. Positions match.
fn rescaled_points<'a>(
    points: &'a [(usize, f64)],
    estimator: EsdEstimator,
    scaled: &'a mut Vec<(usize, f64)>,
) -> &'a [(usize, f64)] {
    if !estimator.is_hybrid() {
        return points;
    }
    // Compared by bits, NaN sorts above infinity, and either keeps the factor at 1.
    let max_abs = points
        .iter()
        .map(|p| p.1.to_bits() & !(1 << 63))
        .max()
        .map_or(0.0, f64::from_bits);
    let factor = hybrid_rescale(max_abs, points.len());
    if factor == 1.0 {
        return points;
    }
    scaled.clear();
    scaled.extend(points.iter().map(|&(index, value)| (index, value * factor)));
    scaled
}

/// A power of two to multiply the active Hybrid points by so that a step's arithmetic stays
/// finite, given their largest magnitude `max_abs` and their number `n`.
///
/// A deviation from the median is at most `2·max_abs`, the scale at most 1.5× a deviation,
/// and the zero-MAD fallback sums at most `n` deviations, so below `f64::MAX / 4n` nothing
/// overflows and the factor is 1: ordinary samples keep their arithmetic bit for bit. Above
/// it, halving is exact and the statistic is scale-invariant, so the step still sees the same
/// sample. Values the halving pushes into the subnormal range lose precision, but only while a
/// value near `f64::MAX` is active: the factor is chosen afresh at each step, from the
/// original values, so it returns to 1 once those values are removed. Non-finite input is
/// left alone.
fn hybrid_rescale(max_abs: f64, n: usize) -> f64 {
    // `4n < 2^66` for any `usize`, so below this nothing can overflow, without dividing by `n`.
    const ALWAYS_SAFE: f64 = f64::MAX / (1u128 << 66) as f64;
    if max_abs <= ALWAYS_SAFE || !max_abs.is_finite() {
        return 1.0;
    }
    let limit = f64::MAX / (4.0 * n as f64);
    let mut factor = 1.0;
    while max_abs * factor > limit {
        factor *= 0.5;
    }
    factor
}

/// The Hybrid active set as a window of the sample sorted once.
///
/// The point farthest from any location is the smallest or the largest, so removals come off
/// the ends and the active set stays contiguous. The median is then the middle of the window,
/// and the MAD an order statistic of two sorted runs of deviations (those below the median grow
/// leftwards, those above grow rightwards), found by binary search. Each value and each
/// deviation is computed exactly as the per-step refit computes it, so both produce the same
/// bits.
///
/// Ties go to the highest original index, as in [`calc_test_statistic`]. Points are sorted by
/// value, then by index, so the high end already holds the highest index of its run of equal
/// values. The run at the low end is reversed when it becomes the low end, for the same reason.
///
/// Rounding can also tie distinct values on their deviation, when they are closer together
/// than the median's precision, and then the highest index may sit inside the window. The
/// first time that happens the window builds an [`ActiveTree`] over its sorted positions and
/// removes points wherever they are. Ranks then come from the tree, so a step costs
/// `O(log² n)` instead of `O(log n)`, and the test never refits from scratch.
///
/// The window keeps the original values, sorted and grouped into runs by them, and each step
/// reads them multiplied by its [`hybrid_rescale`] factor, as the refit does. Halving can tie
/// distinct values, so a tie can cross runs; the checks for one already compare deviations.
struct SortedWindow {
    points: Vec<(usize, f64)>,
    /// Sorted positions bounding the active points; both ends are active.
    lo: usize,
    hi: usize,
    /// The number of active points.
    len: usize,
    /// End of the run of equal values at `lo`, already reversed to descending index. Unused
    /// once `tree` exists.
    low_run_end: usize,
    /// Which positions in `[lo, hi)` are still active, once a tie needed an interior point.
    tree: Option<ActiveTree>,
    zero_mad: Option<ZeroMadSums>,
    /// The current step's [`hybrid_rescale`] factor, set by [`SortedWindow::fit`].
    factor: f64,
}

/// The ascending sums the zero-MAD fallback needs, for one location.
///
/// A zero MAD means more than half the window equals the location. Each step removes a point
/// whose deviation is at least every other's, so while the location holds, the nonzero
/// deviations still active are the smallest of those present when this was built, and their
/// ascending sum is a prefix sum.
///
/// The location is compared by value, not by bits: a median alternating between `-0.0` and
/// `0.0` bounds the same points and leaves every deviation the same. A new factor rebuilds them.
struct ZeroMadSums {
    loc: f64,
    factor: f64,
    /// Sorted positions bounding the points equal to the location.
    equal_start: usize,
    equal_end: usize,
    /// `prefix[i]` is the ascending sum of the `i` smallest nonzero deviations.
    prefix: Vec<f64>,
}

/// What a step chose: the point, and how to remove it.
struct Pick {
    index: usize,
    value: f64,
    removal: Removal,
}

impl SortedWindow {
    fn new(mut points: Vec<(usize, f64)>) -> Self {
        points.sort_unstable_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
        let hi = points.len();
        SortedWindow {
            points,
            lo: 0,
            hi,
            len: hi,
            low_run_end: 0,
            tree: None,
            zero_mad: None,
            factor: 1.0,
        }
    }

    /// The sorted position of the active point of rank `rank`.
    fn position(&self, rank: usize) -> usize {
        match &self.tree {
            Some(tree) => tree.select(rank),
            None => self.lo + rank,
        }
    }

    /// The number of active points in sorted positions `[start, end)`.
    fn active_in(&self, start: usize, end: usize) -> usize {
        if start >= end {
            return 0;
        }
        match &self.tree {
            Some(tree) => tree.count(start, end),
            None => end - start,
        }
    }

    fn is_active(&self, pos: usize) -> bool {
        self.tree.as_ref().is_none_or(|tree| tree.is_active(pos))
    }

    /// The active points, in sorted order.
    fn active(&self) -> impl Iterator<Item = (usize, f64)> + Clone + '_ {
        (self.lo..self.hi)
            .filter(|&pos| self.is_active(pos))
            .map(|pos| self.points[pos])
    }

    /// The fit of [`loc_and_scale`]'s Hybrid arm, on a nonempty window, in values scaled by
    /// the step's factor, which it sets.
    fn fit(&mut self) -> (f64, f64) {
        let len = self.len;
        let half = len / 2;
        // Both ends are active, and the largest magnitude is at one of them.
        let max_abs = self.points[self.lo]
            .1
            .abs()
            .max(self.points[self.hi - 1].1.abs());
        let factor = hybrid_rescale(max_abs, len);
        self.factor = factor;
        let value = |rank: usize| self.points[self.position(rank)].1 * factor;
        let loc = if len.is_multiple_of(2) {
            value(half - 1).midpoint(value(half))
        } else {
            value(half)
        };

        let dev = |rank: usize| (value(rank) - loc).abs();
        let rank = |k: usize| {
            kth_of_two_sorted(
                |i| dev(half - 1 - i),
                half,
                |j| dev(half + j),
                len - half,
                k,
            )
        };
        let mad = if len.is_multiple_of(2) {
            rank(half - 1).midpoint(rank(half))
        } else {
            rank(half)
        };

        if self
            .zero_mad
            .as_ref()
            .is_some_and(|sums| sums.loc != loc || sums.factor != factor)
        {
            self.zero_mad = None;
        }
        let scale = robust_scale_from_mad(mad, || self.mean_abs_dev(loc));
        (loc, scale)
    }

    /// The zero-MAD fallback of [`loc_and_scale`]: the ascending sum of the nonzero deviations,
    /// over the number of active points.
    fn mean_abs_dev(&mut self, loc: f64) -> f64 {
        if self.zero_mad.is_none() {
            self.zero_mad = Some(self.zero_mad_sums(loc));
        }
        let sums = self.zero_mad.as_ref().expect("built above");
        let nonzero = self.active_in(self.lo, sums.equal_start)
            + self.active_in(sums.equal_end.max(self.lo), self.hi);
        sums.prefix[nonzero] / self.len as f64
    }

    fn zero_mad_sums(&self, loc: f64) -> ZeroMadSums {
        let factor = self.factor;
        let window = &self.points[self.lo..self.hi];
        let equal_start = self.lo + window.partition_point(|p| p.1 * factor < loc);
        let equal_end = self.lo + window.partition_point(|p| p.1 * factor <= loc);
        let dev = |pos: usize| (self.points[pos].1 * factor - loc).abs();

        // Merge the deviations outwards from the points equal to `loc`: both sides grow away
        // from it, so the merge is ascending.
        let mut left = (self.lo..equal_start)
            .rev()
            .filter(|&pos| self.is_active(pos));
        let mut right = (equal_end..self.hi).filter(|&pos| self.is_active(pos));
        let (mut next_left, mut next_right) = (left.next(), right.next());
        let mut prefix = vec![0.0];
        let mut sum = 0.0;
        loop {
            let take_left = match (next_left, next_right) {
                (None, None) => break,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (Some(l), Some(r)) => dev(l) <= dev(r),
            };
            let d = if take_left {
                let d = dev(next_left.expect("matched above"));
                next_left = left.next();
                d
            } else {
                let d = dev(next_right.expect("matched above"));
                next_right = right.next();
                d
            };
            sum += d;
            prefix.push(sum);
        }
        ZeroMadSums {
            loc,
            factor,
            equal_start,
            equal_end,
            prefix,
        }
    }

    /// Reverse the run of equal values at `lo` the first time it is the low end.
    fn prepare_low_run(&mut self) {
        if self.lo < self.low_run_end {
            return;
        }
        let value = self.points[self.lo].1;
        let run = self.points[self.lo..self.hi].partition_point(|p| p.1.total_cmp(&value).is_le());
        self.low_run_end = self.lo + run;
        self.points[self.lo..self.low_run_end].reverse();
    }

    /// One step on a window of at least two active points.
    fn step(&mut self) -> Step {
        if self.tree.is_none() {
            self.prepare_low_run();
        }
        let (loc, scale) = self.fit();
        let factor = self.factor;
        let dev = |pos: usize| (self.points[pos].1 * factor - loc).abs();
        let max_dev = dev(self.lo).max(dev(self.hi - 1));

        let pick = match self.pick_from_ends(loc, max_dev) {
            Some(pick) => pick,
            None => {
                if self.tree.is_none() {
                    self.tree = Some(ActiveTree::new(&self.points, self.lo, self.hi));
                }
                self.pick_from_tree(loc, max_dev)
            }
        };
        let stat = if scale == 0.0 || scale.is_nan() {
            0.0
        } else {
            max_dev / scale
        };
        Step {
            loc,
            stat,
            index: pick.index,
            // Scaled like `loc`, which it is compared with.
            value: pick.value * factor,
            removal: pick.removal,
        }
    }

    /// The pick when every point tied on `max_dev` sits in an end's run of equal values, which
    /// is the common case; `None` without a tree otherwise, or once there is one.
    fn pick_from_ends(&self, loc: f64, max_dev: f64) -> Option<Pick> {
        if self.tree.is_some() {
            return None;
        }
        let (lo, hi) = (self.lo, self.hi);
        let points = &self.points;
        let factor = self.factor;
        let dev = |pos: usize| (points[pos].1 * factor - loc).abs();
        let (low_dev, high_dev) = (dev(lo), dev(hi - 1));
        let low_run_end = self.low_run_end.min(hi);
        let high_value = points[hi - 1].1;
        let high_run_start =
            lo + points[lo..hi].partition_point(|p| p.1.total_cmp(&high_value).is_lt());
        // Deviations fall towards the median from either end, so a tie past an end's run of
        // equal values shows on the first point past it.
        if low_dev == max_dev && low_run_end < high_run_start && dev(low_run_end) == max_dev {
            return None;
        }
        if high_dev == max_dev && high_run_start > low_run_end && dev(high_run_start - 1) == max_dev
        {
            return None;
        }

        // Each end holds the highest index of its run. When the window is one run, it is
        // reversed, so `lo` holds the highest and the comparison still picks it.
        let take_low = match low_dev.total_cmp(&high_dev) {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Equal => points[lo].0 > points[hi - 1].0,
        };
        let ((index, value), removal) = if take_low {
            (points[lo], Removal::Low)
        } else {
            (points[hi - 1], Removal::High)
        };
        Some(Pick {
            index,
            value,
            removal,
        })
    }

    /// The pick among every active point tied on `max_dev`, wherever it sits.
    fn pick_from_tree(&self, loc: f64, max_dev: f64) -> Pick {
        let tree = self.tree.as_ref().expect("built before picking from it");
        let (lo, hi) = (self.lo, self.hi);
        let points = &self.points;
        let factor = self.factor;
        let dev = |p: &(usize, f64)| (p.1 * factor - loc).abs();
        let best = if max_dev == 0.0 {
            tree.best(points, lo, hi)
        } else {
            // Deviations fall from `lo` up to the points equal to `loc` and rise from there to
            // `hi`, so the points tied on `max_dev` are a prefix of the first stretch and a
            // suffix of the second. Removed positions keep their place in both.
            let below = lo + points[lo..hi].partition_point(|p| p.1 * factor < loc);
            let above = lo + points[lo..hi].partition_point(|p| p.1 * factor <= loc);
            let low_ties = lo + points[lo..below].partition_point(|p| dev(p) == max_dev);
            let high_ties = above + points[above..hi].partition_point(|p| dev(p) < max_dev);
            ActiveTree::higher(
                points,
                tree.best(points, lo, low_ties),
                tree.best(points, high_ties, hi),
            )
        };
        let pos = best.expect("an end of the window always ties on max_dev");
        let (index, value) = points[pos];
        Pick {
            index,
            value,
            removal: Removal::At(pos),
        }
    }

    fn remove(&mut self, removal: Removal) {
        self.len -= 1;
        match (&mut self.tree, removal) {
            (None, Removal::Low) => self.lo += 1,
            (None, Removal::High) => self.hi -= 1,
            (Some(tree), Removal::At(pos)) => {
                tree.remove(&self.points, pos);
                while self.lo < self.hi && !tree.is_active(self.lo) {
                    self.lo += 1;
                }
                while self.hi > self.lo && !tree.is_active(self.hi - 1) {
                    self.hi -= 1;
                }
            }
            _ => unreachable!("a removal always comes from the window's own step"),
        }
    }
}

/// A segment tree over sorted positions: how many are active in a range, for selecting by
/// rank, and which active position holds the highest original index, for breaking ties.
struct ActiveTree {
    /// Leaves, a power of two at least the number of positions.
    size: usize,
    count: Vec<u32>,
    /// One more than the position with the highest original index in the node; 0 for none.
    best: Vec<u32>,
}

impl ActiveTree {
    /// A tree with positions `[lo, hi)` active.
    fn new(points: &[(usize, f64)], lo: usize, hi: usize) -> Self {
        let size = points.len().next_power_of_two();
        let mut count = vec![0; 2 * size];
        let mut best = vec![0; 2 * size];
        for pos in lo..hi {
            count[size + pos] = 1;
            best[size + pos] = pos as u32 + 1;
        }
        let mut tree = ActiveTree { size, count, best };
        for node in (1..size).rev() {
            tree.pull(points, node);
        }
        tree
    }

    fn pull(&mut self, points: &[(usize, f64)], node: usize) {
        let (left, right) = (2 * node, 2 * node + 1);
        self.count[node] = self.count[left] + self.count[right];
        self.best[node] = Self::higher_encoded(points, self.best[left], self.best[right]);
    }

    fn higher_encoded(points: &[(usize, f64)], a: u32, b: u32) -> u32 {
        match (a, b) {
            (0, _) => b,
            (_, 0) => a,
            _ if points[a as usize - 1].0 >= points[b as usize - 1].0 => a,
            _ => b,
        }
    }

    /// Of two positions, the one with the higher original index.
    fn higher(points: &[(usize, f64)], a: Option<usize>, b: Option<usize>) -> Option<usize> {
        let encode = |pos: Option<usize>| pos.map_or(0, |pos| pos as u32 + 1);
        let best = Self::higher_encoded(points, encode(a), encode(b));
        (best != 0).then(|| best as usize - 1)
    }

    fn is_active(&self, pos: usize) -> bool {
        self.count[self.size + pos] != 0
    }

    fn remove(&mut self, points: &[(usize, f64)], pos: usize) {
        let mut node = self.size + pos;
        self.count[node] = 0;
        self.best[node] = 0;
        while node > 1 {
            node /= 2;
            self.pull(points, node);
        }
    }

    /// The number of active positions in `[start, end)`.
    fn count(&self, start: usize, end: usize) -> usize {
        let (mut l, mut r) = (start + self.size, end + self.size);
        let mut total = 0;
        while l < r {
            if l % 2 == 1 {
                total += self.count[l] as usize;
                l += 1;
            }
            if r % 2 == 1 {
                r -= 1;
                total += self.count[r] as usize;
            }
            l /= 2;
            r /= 2;
        }
        total
    }

    /// The active position in `[start, end)` with the highest original index.
    fn best(&self, points: &[(usize, f64)], start: usize, end: usize) -> Option<usize> {
        let (mut l, mut r) = (start + self.size, end + self.size);
        let mut best = 0;
        while l < r {
            if l % 2 == 1 {
                best = Self::higher_encoded(points, best, self.best[l]);
                l += 1;
            }
            if r % 2 == 1 {
                r -= 1;
                best = Self::higher_encoded(points, best, self.best[r]);
            }
            l /= 2;
            r /= 2;
        }
        (best != 0).then(|| best as usize - 1)
    }

    /// The position of the active point of rank `rank`, counting from the lowest position.
    fn select(&self, mut rank: usize) -> usize {
        let mut node = 1;
        while node < self.size {
            let left = self.count[2 * node] as usize;
            if rank < left {
                node *= 2;
            } else {
                rank -= left;
                node = 2 * node + 1;
            }
        }
        node - self.size
    }
}

/// The `k`-th smallest (from 0) of two ascending sequences of non-NaN values, read through `a`
/// and `b`, in `O(log(a_len + b_len))`.
fn kth_of_two_sorted(
    a: impl Fn(usize) -> f64,
    a_len: usize,
    b: impl Fn(usize) -> f64,
    b_len: usize,
    k: usize,
) -> f64 {
    debug_assert!(k < a_len + b_len);
    // Take `i` from `a` and `take - i` from `b` so that together they are the `take` smallest.
    let take = k + 1;
    let (mut low, mut high) = (take.saturating_sub(b_len), take.min(a_len));
    loop {
        let i = low + (high - low) / 2;
        let j = take - i;
        if i > 0 && j < b_len && a(i - 1) > b(j) {
            high = i - 1;
        } else if j > 0 && i < a_len && b(j - 1) > a(i) {
            low = i + 1;
        } else {
            return match (i, j) {
                (0, _) => b(j - 1),
                (_, 0) => a(i - 1),
                _ => a(i - 1).max(b(j - 1)),
            };
        }
    }
}

/// The studentized statistic of the most extreme observation in `values`, against a `loc`/`scale`
/// the caller has already fitted — fitting here would repeat the step's most expensive work.
///
/// Returns `(test_statistic, position_in_values)`; the position, not the original index, is what
/// the caller needs to remove the point. Ties in deviation go to the highest original index, so
/// the answer does not depend on the order of `values`. A zero or NaN scale yields a zero
/// statistic, to avoid dividing by it, still at the most extreme point.
fn calc_test_statistic(values: &[(usize, f64)], loc: f64, scale: f64) -> (f64, usize) {
    let Some((pos, max_dev)) = values
        .iter()
        .enumerate()
        .map(|(pos, &(idx, x))| (pos, idx, (x - loc).abs()))
        .max_by(|a, b| a.2.total_cmp(&b.2).then(a.1.cmp(&b.1)))
        .map(|(pos, _, dev)| (pos, dev))
    else {
        return (0.0, 0);
    };

    if scale == 0.0 || scale.is_nan() {
        return (0.0, pos);
    }

    (max_dev / scale, pos)
}

/// Compute the location and scale used by the ESD detector.
fn loc_and_scale(
    values: &[(usize, f64)],
    estimator: EsdEstimator,
    scratch: &mut Vec<f64>,
) -> Option<(f64, f64)> {
    if values.is_empty() {
        return None;
    }

    match estimator {
        EsdEstimator::Classic => {
            let loc = mean_values(values);
            let scale = std_sample_values(values, loc);
            Some((loc, scale))
        }
        EsdEstimator::Hybrid => {
            scratch.clear();
            scratch.extend(values.iter().map(|&(_, value)| value));
            let loc = select_median(scratch);
            for value in scratch.iter_mut() {
                *value = (*value - loc).abs();
            }
            let mad = select_median(scratch);
            let scale = robust_scale_from_mad(mad, || {
                // Keep the ascending sum for the fallback. Zero deviations
                // contribute only to the denominator.
                scratch.retain(|&dev| dev != 0.0);
                scratch.sort_unstable_by(f64::total_cmp);
                let sum = scratch.iter().fold(0.0, |sum, &dev| sum + dev);
                sum / values.len() as f64
            });
            Some((loc, scale))
        }
    }
}

/// Score the observations the step-down loop never rejected.
///
/// The boundary is widened to the largest surviving statistic when that exceeds
/// `lambda`. The procedure declined to reject any of these points, so none of
/// them may score above 0.5 — but `max_outliers` can halt the loop while genuine
/// outliers are still active, and those would otherwise beat the last critical
/// value. Widening rather than clamping keeps the ordering among them intact.
fn score_points(
    values: impl Iterator<Item = (usize, f64)> + Clone,
    loc: f64,
    scale: f64,
    lambda: f64,
    scores: &mut [f64],
) {
    if scale <= 0.0 || !scale.is_finite() {
        return;
    }

    let stat = |value: f64| (value - loc).abs() / scale;
    let boundary = values
        .clone()
        .map(|(_, value)| stat(value))
        .fold(lambda, f64::max);

    for (idx, value) in values {
        scores[idx] = normalize_evidence(stat(value), boundary);
    }
}

/// Helper: compute mean from Vec<(idx, value)>
fn mean_values(values: &[(usize, f64)]) -> f64 {
    let sum: f64 = values.iter().map(|(_, v)| *v).sum();
    sum / (values.len() as f64)
}

/// Helper: sample std dev (ddof=1)
fn std_sample_values(values: &[(usize, f64)], mean: f64) -> f64 {
    let n = values.len();
    if n < 2 {
        return 0.0;
    }
    let sum_sq = values.iter().map(|(_, v)| (v - mean).powi(2)).sum::<f64>();
    (sum_sq / (n as f64 - 1.0)).sqrt()
}

/// Select the median of a nonempty slice in linear time.
fn select_median(values: &mut [f64]) -> f64 {
    let n = values.len();
    let (lower, middle, _) = values.select_nth_unstable_by(n / 2, f64::total_cmp);
    if n.is_multiple_of(2) {
        let lower_middle = lower.iter().copied().max_by(f64::total_cmp).unwrap();
        lower_middle.midpoint(*middle)
    } else {
        *middle
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis::math::{calculate_median_sorted, robust_scale_from_sorted_abs_devs};
    use proptest::prelude::*;

    /// The active observations as the step-down loop holds them: `(original index, value)`.
    fn points(data: &[f64]) -> Vec<(usize, f64)> {
        data.iter().copied().enumerate().collect()
    }

    #[test]
    fn test_calc_test_statistic_median_mad() {
        // simple data with an outlier at index 4
        let data = [1.0, 1.1, 0.9, 1.05, 10.0];
        let values = points(&data);
        let (loc, scale) = loc_and_scale(&values, EsdEstimator::Hybrid, &mut Vec::new()).unwrap();
        let (stat, pos) = calc_test_statistic(&values, loc, scale);
        assert_eq!(pos, 4);
        assert!(stat > 0.0);
        assert_eq!(stat, (10.0 - loc).abs() / scale);
    }

    /// The statistic is studentized against the `loc`/`scale` it is handed, so the caller
    /// fits once per step. A zero scale yields a zero statistic at the most extreme point.
    #[test]
    fn calc_test_statistic_uses_the_given_fit_and_survives_a_zero_scale() {
        let values = points(&[1.0, 1.0, 4.0, 1.0]);
        assert_eq!(calc_test_statistic(&values, 1.0, 1.5), (2.0, 2));
        assert_eq!(calc_test_statistic(&values, 1.0, 0.0), (0.0, 2));
        assert_eq!(calc_test_statistic(&[], 1.0, 1.0), (0.0, 0));
    }

    /// The loop removes points with `swap_remove`, which reorders the active set, so the
    /// tie-break must not depend on slice order: equal deviations go to the highest
    /// original index, as they did when the active set was always in index order.
    #[test]
    fn ties_resolve_to_the_highest_original_index_whatever_the_slice_order() {
        // 8 has been swapped in ahead of 1; both sit 4.0 from the location.
        let values = [(8, 5.0), (1, 5.0), (2, 1.0), (3, 1.0), (4, 1.0)];
        assert_eq!(calc_test_statistic(&values, 1.0, 2.0), (2.0, 0));

        let reversed = [(4, 1.0), (3, 1.0), (2, 1.0), (1, 5.0), (8, 5.0)];
        assert_eq!(calc_test_statistic(&reversed, 1.0, 2.0), (2.0, 4));
    }

    /// `Hybrid` must studentize against median/MAD and `Classic` against
    /// mean/std. The two were transposed behind a `hybrid: bool` whose `true`
    /// arm selected mean/std — the opposite of the name. A single left-skewed
    /// sample separates them: the mean is dragged below the median, so the two
    /// locations cannot coincide.
    #[test]
    fn estimator_selects_the_documented_location_and_scale() {
        let data = [-20.0, 1.0, 1.1, 0.9, 1.05, 1.2];
        let values = points(&data);

        let mut scratch = Vec::new();
        let (hybrid_loc, hybrid_scale) =
            loc_and_scale(&values, EsdEstimator::Hybrid, &mut scratch).unwrap();
        let (classic_loc, classic_scale) =
            loc_and_scale(&values, EsdEstimator::Classic, &mut scratch).unwrap();

        let expected_median = 1.025; // mean of the two middle values, 1.0 and 1.05
        assert!(
            (hybrid_loc - expected_median).abs() < 1e-9,
            "Hybrid must locate at the median, got {hybrid_loc}"
        );

        let expected_mean = data.iter().sum::<f64>() / data.len() as f64;
        assert!(
            (classic_loc - expected_mean).abs() < 1e-9,
            "Classic must locate at the mean, got {classic_loc}"
        );

        // The mean is dragged toward the outlier; the median is not.
        assert!(classic_loc < hybrid_loc);

        // Classic's scale is the sample standard deviation, which the outlier
        // inflates far beyond a MAD-based scale.
        assert!(
            classic_scale > hybrid_scale,
            "the outlier must inflate Classic's scale ({classic_scale}) past Hybrid's ({hybrid_scale})"
        );
    }

    #[test]
    fn hybrid_fit_matches_the_sorted_fit() {
        let tiny = f64::from_bits(1);
        let fixtures: &[&[f64]] = &[
            &[3.0, -10.0, 5.0, 2.0, 1.0],
            &[3.0, -10.0, 5.0, 2.0, 1.0, 1.0],
            &[1e16, 0.0, 1.0, 0.0, 1.0, 0.0, 0.0],
            &[0.0, tiny, 2.0 * tiny, 0.0],
            &[-0.0, 0.0, -0.0],
        ];
        let mut scratch = Vec::new();
        for &data in fixtures {
            let mut sorted = data.to_vec();
            sorted.sort_by(f64::total_cmp);
            let expected_loc = calculate_median_sorted(&sorted);
            for value in &mut sorted {
                *value = (*value - expected_loc).abs();
            }
            sorted.sort_by(f64::total_cmp);
            let expected_scale = robust_scale_from_sorted_abs_devs(&sorted);

            let (loc, scale) =
                loc_and_scale(&points(data), EsdEstimator::Hybrid, &mut scratch).unwrap();
            assert_eq!(loc.to_bits(), expected_loc.to_bits(), "{data:?}");
            assert_eq!(scale.to_bits(), expected_scale.to_bits(), "{data:?}");
        }
    }

    #[test]
    fn hybrid_removes_the_highest_index_first_on_a_tie() {
        let data = [-20.0, 0.0, 0.0, 20.0, 0.0, 0.0, 0.0];
        let (anomalies, scores) = esd_test(&data, 0.05, EsdEstimator::Hybrid, 2).unwrap();
        let indices: Vec<usize> = anomalies.iter().map(|anomaly| anomaly.index).collect();
        assert_eq!(indices, [3, 0]);
        assert!(scores[3] > 0.5 && scores[0] > 0.5);
    }

    #[test]
    fn constant_hybrid_samples_have_zero_scores() {
        for data in [
            [1.0; 8],
            [f64::MAX; 8],
            [0.0, -0.0, 0.0, -0.0, 0.0, -0.0, 0.0, -0.0],
        ] {
            let result = detect_anomalies_esd(&data, 0.05, EsdEstimator::Hybrid, None).unwrap();
            assert!(result.anomalies.is_empty());
            assert_eq!(result.scores, [0.0; 8]);
            assert_eq!(result.threshold, 4.0);
        }
    }

    /// Samples near `f64::MAX` must flag what the same sample at unit scale flags, on both
    /// paths, and report the observations themselves.
    /// - The two middle values sum past `f64::MAX`: averaging them gave an infinite median and
    ///   nothing was flagged.
    /// - The median is finite but `-0.9e308 - 1e308` overflows: the infinite deviation flagged
    ///   a point whose statistic is about 1.71, under a cutoff of about 1.89.
    /// - The MAD is zero and the two deviations sum past `f64::MAX`: the infinite scale zeroed
    ///   the spike's statistic of about 3.99.
    #[test]
    fn hybrid_samples_near_f64_max_do_not_overflow() {
        // (shape, MAX_OUTLIERS, expected flags)
        type Fixture = (&'static [f64], usize, &'static [(usize, AnomalySignal)]);
        let fixtures: &[Fixture] = &[
            (
                &[1.00, 1.01, 1.02, 1.03, 1.04, 1.05, 1.06, 0.0],
                3,
                &[(7, AnomalySignal::Negative)],
            ),
            (&[-0.9, -0.9, 0.95, 1.05, 1.75, 1.75], 1, &[]),
            (
                &[0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 1.0],
                1,
                &[(9, AnomalySignal::Positive)],
            ),
        ];
        for &(shape, max_out, expected) in fixtures {
            let flagged = |scale: f64, allow_window: bool| {
                let data: Vec<f64> = shape.iter().map(|v| v * scale).collect();
                let (anomalies, scores) =
                    esd_test_with(&data, 0.05, EsdEstimator::Hybrid, max_out, allow_window)
                        .unwrap();
                assert!(scores.iter().all(|s| s.is_finite()), "{scores:?}");
                for anomaly in &anomalies {
                    assert_eq!(anomaly.value.to_bits(), data[anomaly.index].to_bits());
                }
                anomalies
                    .iter()
                    .map(|a| (a.index, a.signal))
                    .collect::<Vec<_>>()
            };
            assert_eq!(flagged(1.0, false), expected, "{shape:?}");
            for allow_window in [false, true] {
                assert_eq!(
                    flagged(1e308, allow_window),
                    expected,
                    "{shape:?}, window: {allow_window}"
                );
            }
        }
    }

    /// A sample whose largest magnitude stays under the limit is not rescaled at all.
    #[test]
    fn hybrid_rescale_leaves_ordinary_samples_alone() {
        assert_eq!(hybrid_rescale(1e300, 20_000), 1.0);
        // Past the constant fast path, the largest halving under `f64::MAX / 4n`.
        let limit = f64::MAX / 80_000.0;
        let factor = hybrid_rescale(1e306, 20_000);
        assert!(1e306 * factor <= limit && 1e306 * factor * 2.0 > limit);
        assert_eq!(hybrid_rescale(0.0, 0), 1.0);
        assert_eq!(hybrid_rescale(f64::INFINITY, 10), 1.0);
        assert_eq!(hybrid_rescale(f64::NAN, 10), 1.0);
        let factor = hybrid_rescale(f64::MAX, 10);
        assert!(factor < 1.0 && factor.log2().fract() == 0.0);
        assert!(f64::MAX * factor <= f64::MAX / 40.0);
    }

    /// The factor follows the active points, not the whole sample. Scaled for `f64::MAX`, the
    /// subnormal value rounds to zero; once `f64::MAX` is removed, the next step must see it
    /// again and flag it beside eight zeros.
    #[test]
    fn rescaling_ends_with_the_values_that_needed_it() {
        let mut data = vec![0.0; 8];
        data.extend([f64::from_bits(20), f64::MAX]);
        for allow_window in [false, true] {
            let (anomalies, scores) =
                esd_test_with(&data, 0.05, EsdEstimator::Hybrid, 2, allow_window).unwrap();
            let flagged: Vec<_> = anomalies.iter().map(|a| (a.index, a.signal)).collect();
            assert_eq!(
                flagged,
                [(9, AnomalySignal::Positive), (8, AnomalySignal::Positive)],
                "window: {allow_window}"
            );
            assert_eq!(anomalies[1].value.to_bits(), 20);
            assert!(scores.iter().all(|s| s.is_finite()), "{scores:?}");
        }
    }

    /// A median alternating between `-0.0` and `0.0` keeps the zero-MAD sums: the highest-index
    /// tie removes `1.0` and `-1.0` in turn, and the middle of the window moves between the
    /// two zeros. Rebuilding the sums would leave fewer nonzero deviations in them.
    #[test]
    fn signed_zero_medians_share_the_zero_mad_sums() {
        let mut data = vec![-0.0; 600];
        data.extend([0.0; 600]);
        for _ in 0..400 {
            data.extend([-1.0, 1.0]);
        }
        let mut set = ActiveSet::new(&data, EsdEstimator::Hybrid, true);
        let prefix_len = |set: &ActiveSet| match set {
            ActiveSet::Window(window) => window.zero_mad.as_ref().map(|sums| sums.prefix.len()),
            ActiveSet::Points { .. } => panic!("Hybrid on finite values runs on the window"),
        };
        let mut locs = Vec::new();
        let mut built = None;
        for _ in 0..20 {
            let step = set.step(EsdEstimator::Hybrid).unwrap();
            locs.push(step.loc.to_bits());
            set.remove(step.removal);
            let len = prefix_len(&set).expect("the MAD is zero throughout");
            assert_eq!(*built.get_or_insert(len), len);
        }
        assert!(locs.contains(&0.0f64.to_bits()) && locs.contains(&(-0.0f64).to_bits()));
    }

    /// Run `steps` Hybrid steps and report whether the window needed its tree.
    fn window_builds_tree(data: &[f64], steps: usize) -> bool {
        let mut set = ActiveSet::new(data, EsdEstimator::Hybrid, true);
        for _ in 0..steps {
            let step = set.step(EsdEstimator::Hybrid).unwrap();
            set.remove(step.removal);
        }
        let ActiveSet::Window(window) = set else {
            panic!("Hybrid on finite values always runs on the window");
        };
        window.tree.is_some()
    }

    #[test]
    fn plateaus_and_tied_ends_need_no_tree() {
        let zero_mad: Vec<f64> = (0..2_000)
            .map(|i| {
                if i % 4 == 0 {
                    ((i * 7919) % 8191) as f64
                } else {
                    0.0
                }
            })
            .collect();
        assert!(!window_builds_tree(&zero_mad, 100));
        assert!(!window_builds_tree(
            &[-20.0, 0.0, 0.0, 20.0, 0.0, 0.0, 0.0],
            2
        ));
        assert!(!window_builds_tree(
            &[2.0, 2.0, 1.0, 2.0, 0.0, 2.0, 2.0, 1.0],
            3
        ));
    }

    /// `1e16 - 1.0` rounds to `1e16`, so 0.0 and 1.0 tie on deviation and the tie goes to
    /// the higher index: 1.0, which is not at the end of the window.
    #[test]
    fn rounding_ties_move_the_window_to_its_tree() {
        let data = [1e16, 1e16, 1e16, 1e16, 0.0, 1.0, 2.0];
        assert!(window_builds_tree(&data, 1));
        let mut set = ActiveSet::new(&data, EsdEstimator::Hybrid, true);
        let step = set.step(EsdEstimator::Hybrid).unwrap();
        assert_eq!((step.index, step.value), (5, 1.0));
        // Sorted positions: 0.0, 1.0, 2.0, then the plateau.
        assert!(matches!(step.removal, Removal::At(1)));
        let (anomalies, _) = esd_test(&data, 0.05, EsdEstimator::Hybrid, 2).unwrap();
        let (expected, _) = esd_test_with(&data, 0.05, EsdEstimator::Hybrid, 2, false).unwrap();
        let indices = |a: &[Anomaly]| a.iter().map(|a| a.index).collect::<Vec<_>>();
        assert_eq!(indices(&anomalies), indices(&expected));
    }

    /// The tree's ranks, counts and tie-breaks against a plain scan of the active positions.
    #[test]
    fn active_tree_matches_a_scan() {
        let points: Vec<(usize, f64)> = [7, 3, 9, 1, 4, 8, 2, 6, 0, 5]
            .iter()
            .enumerate()
            .map(|(pos, &index)| (index, pos as f64))
            .collect();
        let (lo, hi) = (1, 9);
        let mut tree = ActiveTree::new(&points, lo, hi);
        let mut active: Vec<usize> = (lo..hi).collect();
        for pos in [4, 1, 8, 6] {
            tree.remove(&points, pos);
            active.retain(|&p| p != pos);
            for (rank, &p) in active.iter().enumerate() {
                assert_eq!(tree.select(rank), p);
            }
            for start in 0..=points.len() {
                for end in start..=points.len() {
                    let inside: Vec<usize> = active
                        .iter()
                        .copied()
                        .filter(|p| (start..end).contains(p))
                        .collect();
                    assert_eq!(tree.count(start, end), inside.len());
                    let best = inside.iter().copied().max_by_key(|&p| points[p].0);
                    assert_eq!(tree.best(&points, start, end), best);
                }
            }
        }
    }

    fn esd_sample() -> impl Strategy<Value = (Vec<f64>, usize, f64)> {
        let any_finite = any::<f64>().prop_filter("finite", |v| v.is_finite());
        let value = prop_oneof![
            6 => (-3i32..=3).prop_map(f64::from),
            2 => Just(0.0),
            1 => Just(-0.0),
            1 => (0u64..4).prop_map(f64::from_bits),
            1 => prop_oneof![Just(1e6), Just(-1e6), Just(f64::MAX), Just(-f64::MAX)],
            1 => (0i32..4).prop_map(|k| 1e16 + f64::from(k)),
            2 => any_finite,
        ];
        // Mostly zeros, so that more than half the sample often sits on the median.
        let plateau = prop_oneof![8 => Just(0.0), 1 => (-50i32..50).prop_map(f64::from)];
        // Small values beside a median of ±1e16 tie on deviation by rounding.
        let rounding =
            (prop_oneof![Just(1e16), Just(-1e16)], -3i32..=3).prop_flat_map(|(median, offset)| {
                prop::collection::vec(
                    prop_oneof![
                        3 => Just(median),
                        2 => (-3i32..=3).prop_map(f64::from),
                        1 => Just(median + 2.0 * f64::from(offset)),
                    ],
                    3..60,
                )
            });
        let alpha = prop_oneof![Just(0.05), Just(0.5), Just(0.95)];
        prop_oneof![
            prop::collection::vec(value, 3..120),
            prop::collection::vec(plateau, 3..120),
            rounding,
        ]
        .prop_flat_map(move |data| {
            let max_out = 1..=data.len() / 2 + 1;
            (Just(data), max_out, alpha.clone())
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2_000))]

        /// The sorted window must reproduce the per-step refit bit for bit: same candidates in
        /// the same order, same scores.
        #[test]
        fn window_matches_the_per_step_refit((data, max_out, alpha) in esd_sample()) {
            let (anomalies, scores) =
                esd_test_with(&data, alpha, EsdEstimator::Hybrid, max_out, true).unwrap();
            let (expected, expected_scores) =
                esd_test_with(&data, alpha, EsdEstimator::Hybrid, max_out, false).unwrap();

            let key = |a: &Anomaly| (a.index, a.value.to_bits(), a.score.to_bits(), a.signal);
            let got: Vec<_> = anomalies.iter().map(key).collect();
            let want: Vec<_> = expected.iter().map(key).collect();
            prop_assert_eq!(got, want);
            let bits = |s: &[f64]| s.iter().map(|v| v.to_bits()).collect::<Vec<_>>();
            prop_assert_eq!(bits(&scores), bits(&expected_scores));
        }
    }

    /// The default must be the robust variant, so `METHOD ESD` with no estimator
    /// token keeps studentizing against median/MAD.
    #[test]
    fn default_estimator_is_hybrid() {
        assert_eq!(EsdEstimator::default(), EsdEstimator::Hybrid);
        assert_eq!(ESDOutlierOptions::default().estimator, EsdEstimator::Hybrid);
        assert!(ESDOutlierOptions::default().estimator.is_hybrid());
    }

    #[test]
    fn test_esd_detects_outlier() {
        // index 4 (value 10.0) is a positive outlier
        let data = vec![1.0, 1.1, 0.9, 1.05, 10.0];
        // For n=5, alpha=0.05, max_outliers=2
        // Mean = 2.81, Std = 4.02, max_dev = (10-2.81) = 7.19, R = 1.78
        // t_crit (df=3, p=0.005) = 4.54, Lambda = (4*4.54)/sqrt(25-10+5*20.6) = 1.71
        // Since R > Lambda, index 4 is an outlier.
        // The arithmetic above is mean/std, so this case is `Classic`.
        let (anomalies, scores) = esd_test(&data, 0.05, EsdEstimator::Classic, 2).unwrap();

        // outlier at index 4 should be detected
        assert!(anomalies.iter().any(|a| a.index == 4));

        // value 10.0 is above the location estimate, so the signal must be Positive
        let outlier = anomalies.iter().find(|a| a.index == 4).unwrap();
        assert!(matches!(outlier.signal, AnomalySignal::Positive));
        assert_eq!(outlier.value, 10.0);
        assert!(outlier.score > 0.5); // stat >> lambda so score > 0.5

        // scores vector length matches data
        assert_eq!(scores.len(), data.len());

        // all scores are in [0, 1]
        for &s in &scores {
            assert!((0.0..=1.0).contains(&s));
        }

        // the outlier index has the highest score
        let max_idx = scores
            .iter()
            .enumerate()
            .max_by(|a, b| a.1.partial_cmp(b.1).unwrap())
            .map(|(i, _)| i)
            .unwrap();
        assert_eq!(max_idx, 4);
    }

    #[test]
    fn invalid_alpha_returns_an_error_before_calling_statrs() {
        let data = [1.0, 1.1, 0.9, 1.05, 1.2, 1.0, 0.95, 1.1, 1.05, 10.0];
        let err = detect_anomalies_esd(&data, 13.0, EsdEstimator::Classic, Some(1))
            .expect_err("an ESD alpha outside (0, 1) must be rejected");

        assert!(matches!(
            err,
            TimeSeriesAnalysisError::InvalidParameter { ref name, .. } if name == "alpha"
        ));
    }

    #[test]
    fn alpha_zero_is_rejected() {
        assert!(matches!(
            detect_anomalies_esd(&[1.0, 2.0, 3.0, 9.0], 0.0, EsdEstimator::Hybrid, Some(1)),
            Err(TimeSeriesAnalysisError::InvalidParameter { ref name, .. }) if name == "alpha"
        ));
    }

    #[test]
    fn test_esd_detects_negative_outlier() {
        // index 0 (value -10.0) is below the median — should be Negative signal
        let data = vec![-10.0, 1.0, 1.1, 0.9, 1.05];
        let (anomalies, scores) =
            esd_test(&data, 0.05, EsdEstimator::Hybrid, data.len() / 2).unwrap();

        assert!(anomalies.iter().any(|a| a.index == 0));
        let outlier = anomalies.iter().find(|a| a.index == 0).unwrap();
        assert!(matches!(outlier.signal, AnomalySignal::Negative));
        assert_eq!(outlier.value, -10.0);
        assert_eq!(scores.len(), data.len());
    }

    /// Rosner's rule admits candidates as a family: every candidate up to the
    /// largest `k` with `stat_k > lambda_k` is declared an outlier, including
    /// any that failed its own test. Those retained candidates are scored
    /// against `lambda_k` — the critical value that actually justified the
    /// decision — so a flagged sample can never score at or below the boundary.
    #[test]
    fn retained_candidates_all_score_past_the_boundary() {
        let fixtures: Vec<Vec<f64>> = vec![
            // Rosner (1983).
            vec![
                -0.25, 0.68, 0.94, 1.15, 1.20, 1.26, 1.26, 1.34, 1.38, 1.43, 1.49, 1.49, 1.55,
                1.56, 1.58, 1.65, 1.69, 1.70, 1.76, 1.77, 1.81, 1.91, 1.94, 1.96, 1.99, 2.06, 2.09,
                2.10, 2.14, 2.15, 2.23, 2.24, 2.26, 2.35, 2.37, 2.40, 2.47, 2.54, 2.62, 2.64, 2.90,
                2.92, 2.92, 2.93, 3.21, 3.26, 3.30, 3.59, 3.68, 4.30, 4.64, 5.34, 5.42, 6.01,
            ],
            // A cluster of outliers on one side, which is where the step-down
            // rule retains candidates that failed their own test.
            {
                let mut v: Vec<f64> = (0..40).map(|i| 10.0 + (i % 5) as f64 * 0.1).collect();
                v.extend([60.0, 62.0, 64.0, 66.0]);
                v
            },
            // Outliers on both sides.
            {
                let mut v: Vec<f64> = (0..40).map(|i| 10.0 + (i % 5) as f64 * 0.1).collect();
                v.extend([80.0, 82.0, -60.0, -62.0]);
                v
            },
        ];

        for (estimator, alpha) in [
            (EsdEstimator::Classic, 0.05),
            (EsdEstimator::Hybrid, 0.05),
            (EsdEstimator::Classic, 0.2),
            (EsdEstimator::Hybrid, 0.01),
        ] {
            for data in &fixtures {
                let result =
                    detect_anomalies_esd(data, alpha, estimator, Some(data.len() / 4)).unwrap();

                let flagged: Vec<usize> = result.anomalies.iter().map(|a| a.index).collect();
                for (i, &score) in result.scores.iter().enumerate() {
                    assert_eq!(
                        score > 0.5,
                        flagged.contains(&i),
                        "{estimator:?}/alpha={alpha}: score[{i}] = {score} disagrees with the verdict"
                    );
                }
            }
        }
    }

    /// The truncation rule must read the statistics, not the presentation
    /// score. Coupling them meant a change to the score scale would silently
    /// change which samples ESD reports — and made rescoring the retained
    /// candidates impossible, since that changes the values the loop reads.
    #[test]
    fn truncation_is_independent_of_the_score_scale() {
        let mut data: Vec<f64> = (0..40).map(|i| 10.0 + (i % 5) as f64 * 0.1).collect();
        data.extend([60.0, 62.0, 64.0]);

        let result = detect_anomalies_esd(&data, 0.05, EsdEstimator::Classic, Some(10)).unwrap();

        // The three planted outliers, and nothing else.
        let mut indices: Vec<usize> = result.anomalies.iter().map(|a| a.index).collect();
        indices.sort_unstable();
        assert_eq!(indices, vec![40, 41, 42]);
    }

    /// `max_outliers` can stop the loop while genuine outliers are still active.
    /// Those points were not rejected, so they must not read as flagged however
    /// extreme they are — while still being ranked against each other.
    #[test]
    fn unrejected_points_stay_on_the_not_flagged_side() {
        let mut data: Vec<f64> = (0..40).map(|i| 10.0 + (i % 5) as f64 * 0.1).collect();
        data.extend([500.0, 400.0, 300.0, 200.0]);

        // Only one removal allowed, so three strong outliers survive the loop.
        let result = detect_anomalies_esd(&data, 0.05, EsdEstimator::Classic, Some(1)).unwrap();

        let flagged: Vec<usize> = result.anomalies.iter().map(|a| a.index).collect();
        for (i, &score) in result.scores.iter().enumerate() {
            assert_eq!(
                score > 0.5,
                flagged.contains(&i),
                "score[{i}] = {score} disagrees with the verdict"
            );
        }

        // The survivors are still ordered by how extreme they are.
        assert!(
            result.scores[41] > result.scores[42] && result.scores[42] > result.scores[43],
            "surviving outliers must stay ranked, got {} {} {}",
            result.scores[41],
            result.scores[42],
            result.scores[43]
        );
    }

    #[test]
    fn test_esd_rosner_data() {
        // Data from Rosner (1983)
        let data = [
            -0.25, 0.68, 0.94, 1.15, 1.20, 1.26, 1.26, 1.34, 1.38, 1.43, 1.49, 1.49, 1.55, 1.56,
            1.58, 1.65, 1.69, 1.70, 1.76, 1.77, 1.81, 1.91, 1.94, 1.96, 1.99, 2.06, 2.09, 2.10,
            2.14, 2.15, 2.23, 2.24, 2.26, 2.35, 2.37, 2.40, 2.47, 2.54, 2.62, 2.64, 2.90, 2.92,
            2.92, 2.93, 3.21, 3.26, 3.30, 3.59, 3.68, 4.30, 4.64, 5.34, 5.42, 6.01,
        ];

        // Rosner's published result is the mean/std procedure, i.e. `Classic`.
        let result = detect_anomalies_esd(&data, 0.05, EsdEstimator::Classic, Some(10)).unwrap();
        // Rosner's test on this data (with alpha=0.05) detects 3 outliers: 6.01, 5.42, 5.34
        assert_eq!(result.anomalies.len(), 3);
        let indices: Vec<usize> = result.anomalies.iter().map(|a| a.index).collect();
        assert!(indices.contains(&53)); // 6.01
        assert!(indices.contains(&52)); // 5.42
        assert!(indices.contains(&51)); // 5.34
    }

    /// The refined quantiles agree with `StudentsT::inverse_cdf` to its own accuracy, and their
    /// upper tail matches `alpha / (2n)` far more closely than its answer's does.
    #[test]
    fn critical_values_match_inversion_and_hit_the_tail() {
        for alpha in [1e-6, 0.01, 0.05, 0.5, 0.999] {
            for start in [3usize, 4, 5, 10, 54, 1_000, 20_000, 1_000_000] {
                let mut chain = CriticalValues::new(alpha);
                for n in (3..=start).rev().take(300) {
                    let n = n as f64;
                    let lambda = chain.lambda(n).unwrap();
                    let (_, t) = chain.previous[1].unwrap();

                    let tail = alpha / (2.0 * n);
                    let miss = |t: f64| ((t_upper_tail(n - 2.0, t) - tail) / tail).abs();
                    assert!(
                        miss(t) < 1e-9,
                        "alpha {alpha} n {n}: tail missed by {:e}",
                        miss(t)
                    );

                    // Inversion is handed `1 − tail`, which keeps only `eps / tail` of the
                    // tail's precision, so it is the less accurate of the two.
                    let by_inversion = t_quantile_by_inversion(alpha, n).unwrap();
                    assert!(miss(t) <= miss(by_inversion) + 1e-10, "alpha {alpha} n {n}");
                    let gap = ((t - by_inversion) / by_inversion).abs();
                    assert!(gap < 1e-4, "alpha {alpha} n {n}: {t} vs {by_inversion}");

                    // Warm-started or cold, the iteration settles on the same root.
                    let cold = CriticalValues::new(alpha).lambda(n).unwrap();
                    assert!(
                        ((lambda - cold) / cold).abs() < 1e-10,
                        "alpha {alpha} n {n}"
                    );
                }
            }
        }
    }

    #[test]
    fn default_max_outliers_is_capped() {
        let v: Vec<f64> = (0..5000).map(|i| (i % 7) as f64).collect();
        let r = detect_anomalies_esd(&v, 0.05, EsdEstimator::Hybrid, None).unwrap();
        assert_eq!(r.threshold, ESD_DEFAULT_MAX_OUTLIERS as f64);
    }

    #[test]
    fn explicit_max_outliers_above_the_iteration_cap_is_rejected() {
        let v: Vec<f64> = (0..5000).map(|i| (i % 7) as f64).collect();
        assert!(
            detect_anomalies_esd(&v, 0.05, EsdEstimator::Hybrid, Some(ESD_MAX_ITERATIONS + 1))
                .is_err()
        );
    }

    #[test]
    fn smallest_legal_bound_terminates() {
        let r = detect_anomalies_esd(
            &[1.0, 1.1, 0.9, 1.05, 1.0, 10.0],
            0.05,
            EsdEstimator::Classic,
            Some(2),
        )
        .unwrap();
        assert_eq!(
            r.anomalies.iter().map(|a| a.index).collect::<Vec<_>>(),
            vec![5]
        );
    }

    #[test]
    fn explicit_max_outliers_at_the_iteration_cap_is_accepted() {
        // n / 2 = 1001, so the cap, not the sample size, is the binding bound.
        let v: Vec<f64> = (0..2002).map(|i| (i % 7) as f64).collect();
        let r = detect_anomalies_esd(&v, 0.05, EsdEstimator::Classic, Some(ESD_MAX_ITERATIONS))
            .unwrap();
        assert_eq!(r.threshold, ESD_MAX_ITERATIONS as f64);
    }

    #[test]
    fn explicit_max_outliers_must_stay_below_half_the_sample() {
        let v = [1.0, 1.1, 0.9, 1.05, 1.0, 1.2, 0.95, 1.0, 1.1, 10.0];
        assert!(matches!(
            detect_anomalies_esd(&v, 0.05, EsdEstimator::Classic, Some(5)),
            Err(TimeSeriesAnalysisError::InvalidParameter { ref name, .. }) if name == "max_outliers"
        ));
        assert!(detect_anomalies_esd(&v, 0.05, EsdEstimator::Classic, Some(4)).is_ok());
    }

    #[test]
    fn iteration_cap_rejection_names_max_outliers() {
        let v: Vec<f64> = (0..5000).map(|i| (i % 7) as f64).collect();
        assert!(matches!(
            detect_anomalies_esd(&v, 0.05, EsdEstimator::Classic, Some(ESD_MAX_ITERATIONS + 1)),
            Err(TimeSeriesAnalysisError::InvalidParameter { ref name, .. }) if name == "max_outliers"
        ));
    }

    /// One rule for the bound, shared with anything that needs to predict ESD's cost.
    #[test]
    fn effective_max_outliers_is_the_one_rule() {
        // An explicit bound is taken as given; validating it is the caller's job.
        assert_eq!(effective_max_outliers(5000, Some(7)), 7);
        assert_eq!(effective_max_outliers(4, Some(1_000)), 1_000);
        // Otherwise n / 2, capped.
        assert_eq!(effective_max_outliers(0, None), 0);
        assert_eq!(effective_max_outliers(10, None), 5);
        assert_eq!(effective_max_outliers(199, None), 99);
        assert_eq!(effective_max_outliers(200, None), ESD_DEFAULT_MAX_OUTLIERS);
        assert_eq!(effective_max_outliers(201, None), ESD_DEFAULT_MAX_OUTLIERS);
        assert_eq!(
            effective_max_outliers(1_000_000, None),
            ESD_DEFAULT_MAX_OUTLIERS
        );
    }
}
