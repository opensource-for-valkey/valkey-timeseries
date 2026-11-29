//! `correlation_over_time(a range-vector, b range-vector [, method string [, on string]])`
//!
//! The correlation coefficient between each `a` series and the `b` series it
//! pairs with, over the samples both windows hold at the same timestamps. The
//! counterpart of the experimental Prometheus function proposed in
//! prometheus/prometheus#20572.
//!
//! * `method`: `"pearson"` (the default, also chosen by `""`), `"spearman"`
//!   (Pearson's r over average ranks, so ties share a rank) or `"kendall"`
//!   (tau-b, which corrects for ties).
//! * `on`: the pairing key, as the binary-operator `on()` clause: `""` (the
//!   default) pairs on every label but `__name__`; `"job,instance"` (optionally
//!   in parentheses) on exactly those labels; `"()"` on none, so every `a`
//!   series pairs with the one `b` series.
//!
//! Each answer carries its `a` series' labels, and drops `__name__` as every
//! range-vector function does. Several `a` series may pair with one `b` series;
//! a key that more than one `b` series carries is ambiguous, so its `a` series
//! are left out rather than paired with an arbitrary one.
//!
//! Prometheus has a warning channel and answers an unknown `method` or a
//! malformed `on` with an empty result plus a warning. This engine has none, and
//! an empty answer to a typo is indistinguishable from "no data", so both are
//! argument errors here. An ambiguous key is skipped silently, where Prometheus
//! also warns.
use crate::common::Sample;
use crate::common::constants::METRIC_NAME_LABEL;
use crate::common::math::kahan_avg;
use crate::common::threads::{IntoParRayon, request_par_threads};
use crate::labels::{InternedLabel, SeriesFingerprint, fingerprint_labels};
use crate::promql::deadline::SERIES_WORK;
use crate::promql::functions::utils::{
    expect_min_arg_count, expect_range_vector, expect_string, max_arity_error,
};
use crate::promql::functions::{PromQLArg, PromQLFunction};
use crate::promql::hashers::FingerprintHashMap;
use crate::promql::{
    EvalContext, EvalResult, EvalSample, EvalSamples, EvaluationError, ExprResult,
};
use orx_parallel::{Par, ParResult};
use promql_parser::parser::Function;
use promql_parser::parser::value::ValueType;
use std::cmp::Ordering;

const NAME: &str = "correlation_over_time";

/// The parser-side declaration: two range vectors, then up to two optional
/// strings (`method`, `on`).
pub(super) fn parser_function() -> Function {
    Function::new(
        NAME,
        vec![ValueType::Matrix, ValueType::Matrix, ValueType::String],
        2,
        ValueType::Vector,
        true,
    )
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum CorrelationMethod {
    Pearson,
    Spearman,
    Kendall,
}

impl CorrelationMethod {
    fn parse(method: &str) -> EvalResult<Self> {
        match method {
            "" | "pearson" => Ok(Self::Pearson),
            "spearman" => Ok(Self::Spearman),
            "kendall" => Ok(Self::Kendall),
            other => Err(EvaluationError::ArgumentError(format!(
                r#"{NAME}: method must be "pearson" (the default), "spearman" or "kendall", got {other:?}"#
            ))),
        }
    }

    /// The coefficient of two equal-length, timestamp-paired value slices.
    pub(super) fn coefficient(self, x: &[f64], y: &[f64]) -> f64 {
        match self {
            Self::Pearson => pearson(x, y),
            Self::Spearman => spearman(x, y),
            Self::Kendall => kendall_tau_b(x, y),
        }
    }

    /// Deadline work for a window of `n` samples: the rank methods sort it.
    fn work(self, n: usize) -> usize {
        match self {
            Self::Pearson => n,
            Self::Spearman | Self::Kendall => n * (n.max(2).ilog2() as usize + 1),
        }
    }
}

/// A parsed `on` argument.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum OnMatching {
    /// Every label but `__name__`.
    AllButName,
    /// Exactly these labels (sorted, de-duplicated). Empty for `"()"`, which
    /// gives every series the same key.
    Labels(Vec<String>),
}

impl OnMatching {
    /// `""` → [`Self::AllButName`]; `"a,b"` or `"(a,b)"` → those labels; `"()"`
    /// → none. Unbalanced or nested parentheses and a bare list of no names
    /// (`","`) are refused.
    pub(super) fn parse(on: &str) -> EvalResult<Self> {
        let invalid = || {
            EvaluationError::ArgumentError(format!(
                r#"{NAME}: on must be "" (the default key), "()" (match all series) or a label list such as "job,instance", got {on:?}"#
            ))
        };
        let s = on.trim();
        if s.is_empty() {
            return Ok(Self::AllButName);
        }
        let parens = s.starts_with('(');
        if parens != s.ends_with(')') {
            return Err(invalid());
        }
        let inner = if parens { &s[1..s.len() - 1] } else { s };
        if inner.contains(['(', ')']) {
            return Err(invalid());
        }
        let mut names: Vec<String> = inner
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .collect();
        // Any other name is valid under the UTF-8 naming scheme this engine
        // follows (see `is_valid_label_name`).
        if names.is_empty() && !parens {
            return Err(invalid());
        }
        names.sort_unstable();
        names.dedup();
        Ok(Self::Labels(names))
    }

    fn keeps(&self, name: &str) -> bool {
        match self {
            Self::AllButName => name != METRIC_NAME_LABEL,
            Self::Labels(names) => names.binary_search_by(|n| n.as_str().cmp(name)).is_ok(),
        }
    }

    /// The pairing key of `series`: the fingerprint of the labels it keeps. A
    /// listed label the series lacks contributes nothing, as in `on()`.
    fn key(&self, series: &EvalSamples) -> SeriesFingerprint {
        fingerprint_labels(
            series
                .labels
                .iter()
                .filter(|l: &InternedLabel<'_>| self.keeps(l.name)),
        )
    }
}

#[derive(Copy, Clone, Default)]
pub(in crate::promql) struct CorrelationOverTimeFunction;

impl PromQLFunction for CorrelationOverTimeFunction {
    fn apply_args(&self, args: Vec<PromQLArg>, ctx: &EvalContext) -> EvalResult<ExprResult> {
        expect_min_arg_count(NAME, 2, args.len())?;
        if args.len() > 4 {
            return Err(max_arity_error(NAME, 4, args.len()));
        }
        let mut args = args.into_iter();
        let a = expect_range_vector(args.next().unwrap(), NAME)?;
        let b = expect_range_vector(args.next().unwrap(), NAME)?;
        // Both options are checked before any work, so a bad one fails the
        // query even when there is no data to correlate.
        let method = match args.next() {
            Some(arg) => CorrelationMethod::parse(&expect_string(arg, NAME, "method")?)?,
            None => CorrelationMethod::Pearson,
        };
        let on = match args.next() {
            Some(arg) => OnMatching::parse(&expect_string(arg, NAME, "on")?)?,
            None => OnMatching::AllButName,
        };
        Ok(ExprResult::InstantVector(correlate(
            ctx, a, &b, method, &on,
        )?))
    }
}

/// Pair each `a` series with its `b` series by `on`, and answer one sample per
/// pair whose windows both hold samples.
fn correlate(
    ctx: &EvalContext,
    a: Vec<EvalSamples>,
    b: &[EvalSamples],
    method: CorrelationMethod,
    on: &OnMatching,
) -> EvalResult<Vec<EvalSample>> {
    // `None` marks a key more than one `b` series carries.
    let mut by_key: FingerprintHashMap<Option<usize>> = FingerprintHashMap::default();
    for (idx, series) in b.iter().enumerate() {
        by_key
            .entry(on.key(series))
            .and_modify(|slot| *slot = None)
            .or_insert(Some(idx));
    }

    let pairs: Vec<(EvalSamples, &EvalSamples)> = a
        .into_iter()
        .filter_map(|series| {
            let idx = (*by_key.get(&on.key(&series))?)?;
            Some((series, &b[idx]))
        })
        .collect();

    let deadline = ctx.deadline;
    let work: usize = pairs
        .iter()
        .map(|(x, y)| x.values.len() + y.values.len())
        .sum();
    let threads = request_par_threads(pairs.len(), work);
    pairs
        .into_par_rayon()
        .num_threads(threads)
        .map(|(x, y)| -> EvalResult<Option<EvalSample>> {
            let n = x.values.len().min(y.values.len());
            deadline.checkpoint(method.work(n) + SERIES_WORK)?;
            let Some(value) = window_coefficient(&x.values, &y.values, method) else {
                return Ok(None);
            };
            Ok(Some(EvalSample {
                timestamp_ms: ctx.evaluation_ts,
                value,
                labels: x.labels,
                drop_name: x.drop_name,
            }))
        })
        .into_fallible()
        .filter_map(|sample| sample)
        .collect::<Vec<_>>()
}

/// One pair's answer at one step: none when either window is empty, as for any
/// rollup; `NaN` when fewer than two timestamps are shared or the coefficient
/// is undefined.
pub(super) fn window_coefficient(
    x: &[Sample],
    y: &[Sample],
    method: CorrelationMethod,
) -> Option<f64> {
    if x.is_empty() || y.is_empty() {
        return None;
    }
    let (x, y) = align_by_timestamp(x, y);
    Some(method.coefficient(&x, &y))
}

/// The values of `x` and `y` at the timestamps both hold. Both are in
/// timestamp order, one sample per timestamp, as every window is.
fn align_by_timestamp(x: &[Sample], y: &[Sample]) -> (Vec<f64>, Vec<f64>) {
    let cap = x.len().min(y.len());
    let mut xs = Vec::with_capacity(cap);
    let mut ys = Vec::with_capacity(cap);
    let (mut i, mut j) = (0, 0);
    while i < x.len() && j < y.len() {
        match x[i].timestamp.cmp(&y[j].timestamp) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => {
                xs.push(x[i].value);
                ys.push(y[j].value);
                i += 1;
                j += 1;
            }
        }
    }
    (xs, ys)
}

/// Pearson's r, in two passes: the deviations from the mean are summed rather
/// than the raw moments, whose `E[xy] - E[x]E[y]` cancels catastrophically on
/// large, slowly varying values. `NaN` below two pairs, for a constant input,
/// or when any value is `NaN`; clamped to `[-1, 1]` against rounding.
pub(super) fn pearson(x: &[f64], y: &[f64]) -> f64 {
    debug_assert_eq!(x.len(), y.len());
    if x.len() < 2 {
        return f64::NAN;
    }
    let mean_x = kahan_avg(x);
    let mean_y = kahan_avg(y);
    let (mut sxy, mut sxx, mut syy) = (0.0, 0.0, 0.0);
    for (&xi, &yi) in x.iter().zip(y) {
        let dx = xi - mean_x;
        let dy = yi - mean_y;
        sxy += dx * dy;
        sxx += dx * dx;
        syy += dy * dy;
    }
    // Two roots rather than one of the product, which overflows sooner.
    let den = sxx.sqrt() * syy.sqrt();
    if den == 0.0 || den.is_nan() {
        return f64::NAN;
    }
    (sxy / den).clamp(-1.0, 1.0)
}

/// Spearman's rho: Pearson's r over the values' ranks, with tied values
/// sharing their average rank. `NaN` when any value is `NaN`, which has no
/// rank.
pub(super) fn spearman(x: &[f64], y: &[f64]) -> f64 {
    if x.len() < 2 || has_nan(x) || has_nan(y) {
        return f64::NAN;
    }
    pearson(&fractional_ranks(x), &fractional_ranks(y))
}

/// The 1-based rank of each value, ties sharing the average of the ranks they
/// span. `values` holds no `NaN`; `-0` and `+0` tie, as `==` says.
pub(super) fn fractional_ranks(values: &[f64]) -> Vec<f64> {
    let mut order: Vec<usize> = (0..values.len()).collect();
    order.sort_unstable_by(|&i, &j| cmp_no_nan(values[i], values[j]));
    let mut ranks = vec![0.0; values.len()];
    let mut start = 0;
    while start < order.len() {
        let value = values[order[start]];
        let end = start
            + order[start..]
                .iter()
                .take_while(|&&idx| values[idx] == value)
                .count();
        // Ranks start..end (0-based) are start+1..=end (1-based).
        let avg = (start + 1 + end) as f64 / 2.0;
        for &idx in &order[start..end] {
            ranks[idx] = avg;
        }
        start = end;
    }
    ranks
}

/// Kendall's tau-b, in O(n log n) by Knight's algorithm rather than over all
/// n² pairs: sort by `(x, y)`, then count the discordant pairs as the
/// inversions a merge sort of `y` undoes. Pairs tied in `x` are already in `y`
/// order, so they count as no inversion. `NaN` below two pairs, when every pair
/// ties on either side, or when any value is `NaN`.
pub(super) fn kendall_tau_b(x: &[f64], y: &[f64]) -> f64 {
    debug_assert_eq!(x.len(), y.len());
    let n = x.len();
    if n < 2 || has_nan(x) || has_nan(y) {
        return f64::NAN;
    }
    let mut pairs: Vec<(f64, f64)> = x.iter().copied().zip(y.iter().copied()).collect();
    pairs.sort_unstable_by(|a, b| cmp_no_nan(a.0, b.0).then_with(|| cmp_no_nan(a.1, b.1)));

    // Pairs tied in x (n1), and tied in both (n3).
    let tied_x = tied_pairs(&pairs, |a, b| a.0 == b.0);
    let tied_xy = tied_pairs(&pairs, |a, b| a.0 == b.0 && a.1 == b.1);

    let mut ys: Vec<f64> = pairs.iter().map(|p| p.1).collect();
    let mut scratch = vec![0.0; n];
    let discordant = count_inversions(&mut ys, &mut scratch);
    // `ys` is now sorted: pairs tied in y (n2).
    let tied_y = tied_pairs(&ys, |a, b| a == b);

    let total = (n as u64 * (n as u64 - 1) / 2) as f64;
    let (n1, n2, n3, d) = (
        tied_x as f64,
        tied_y as f64,
        tied_xy as f64,
        discordant as f64,
    );
    // concordant - discordant, from the tie counts and the discordant pairs.
    let num = total - n1 - n2 + n3 - 2.0 * d;
    let den = ((total - n1) * (total - n2)).sqrt();
    if den == 0.0 {
        return f64::NAN;
    }
    (num / den).clamp(-1.0, 1.0)
}

/// The number of pairs within runs of adjacent equal items of a sorted slice.
fn tied_pairs<T>(sorted: &[T], eq: impl Fn(&T, &T) -> bool) -> u64 {
    let mut total = 0u64;
    let mut run = 1u64;
    for w in sorted.windows(2) {
        if eq(&w[0], &w[1]) {
            run += 1;
        } else {
            total += run * (run - 1) / 2;
            run = 1;
        }
    }
    total + run * (run - 1) / 2
}

/// Sort `values` (no `NaN`) by a bottom-up merge sort, returning how many
/// pairs `i < j` had `values[i] > values[j]`: equal values count as no
/// inversion.
fn count_inversions(values: &mut [f64], scratch: &mut [f64]) -> u64 {
    let n = values.len();
    let mut inversions = 0u64;
    let mut width = 1;
    while width < n {
        let mut lo = 0;
        while lo < n {
            let mid = (lo + width).min(n);
            let hi = (lo + 2 * width).min(n);
            if mid < hi {
                let (mut i, mut j, mut k) = (lo, mid, lo);
                while i < mid && j < hi {
                    if values[i] <= values[j] {
                        scratch[k] = values[i];
                        i += 1;
                    } else {
                        scratch[k] = values[j];
                        j += 1;
                        inversions += (mid - i) as u64;
                    }
                    k += 1;
                }
                scratch[k..k + (mid - i)].copy_from_slice(&values[i..mid]);
                k += mid - i;
                scratch[k..k + (hi - j)].copy_from_slice(&values[j..hi]);
                values[lo..hi].copy_from_slice(&scratch[lo..hi]);
            }
            lo = hi;
        }
        width *= 2;
    }
    inversions
}

fn has_nan(values: &[f64]) -> bool {
    values.iter().any(|v| v.is_nan())
}

/// `partial_cmp` for values known not to be `NaN`: `-0` and `+0` compare
/// equal, which `total_cmp` would not.
fn cmp_no_nan(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).unwrap_or(Ordering::Equal)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_close(got: f64, want: f64) {
        assert!((got - want).abs() < 1e-12, "got {got}, want {want}");
    }

    /// The O(n²) tau-b definition, the reference the fast path must match.
    fn kendall_naive(x: &[f64], y: &[f64]) -> f64 {
        let n = x.len();
        let (mut c, mut d, mut tx, mut ty) = (0.0, 0.0, 0.0, 0.0);
        for i in 0..n {
            for j in i + 1..n {
                let (dx, dy) = (x[i] - x[j], y[i] - y[j]);
                match (dx == 0.0, dy == 0.0) {
                    (true, true) => {
                        tx += 1.0;
                        ty += 1.0;
                    }
                    (true, false) => tx += 1.0,
                    (false, true) => ty += 1.0,
                    _ if (dx > 0.0) == (dy > 0.0) => c += 1.0,
                    _ => d += 1.0,
                }
            }
        }
        let total = (n * (n - 1) / 2) as f64;
        let den = ((total - tx) * (total - ty)).sqrt();
        if den == 0.0 { f64::NAN } else { (c - d) / den }
    }

    #[test]
    fn pearson_cases() {
        assert_close(pearson(&[1.0, 2.0, 3.0, 4.0], &[2.0, 4.0, 6.0, 8.0]), 1.0);
        assert_close(pearson(&[1.0, 2.0, 3.0, 4.0], &[8.0, 6.0, 4.0, 2.0]), -1.0);
        assert!(pearson(&[1.0], &[2.0]).is_nan());
        assert!(pearson(&[5.0, 5.0, 5.0], &[1.0, 2.0, 3.0]).is_nan());
        assert!(pearson(&[1.0, 2.0, 3.0], &[7.0, 7.0, 7.0]).is_nan());
        assert!(pearson(&[1.0, f64::NAN, 3.0], &[1.0, 2.0, 3.0]).is_nan());
        // Large magnitude, small spread: the raw-moments form loses it all.
        assert_close(
            pearson(
                &[1e9, 1e9 + 1.0, 1e9 + 2.0, 1e9 + 3.0],
                &[1.0, 2.0, 3.0, 4.0],
            ),
            1.0,
        );
        // Huge deviations: each sum of squares fits, their product would not.
        let r = pearson(&[-1e100, 1e100], &[-1e100, 1e100]);
        assert_close(r, 1.0);
    }

    #[test]
    fn fractional_ranks_average_ties() {
        assert_eq!(
            fractional_ranks(&[10.0, 20.0, 30.0, 40.0]),
            [1.0, 2.0, 3.0, 4.0]
        );
        assert_eq!(
            fractional_ranks(&[40.0, 30.0, 20.0, 10.0]),
            [4.0, 3.0, 2.0, 1.0]
        );
        assert_eq!(
            fractional_ranks(&[10.0, 20.0, 20.0, 30.0]),
            [1.0, 2.5, 2.5, 4.0]
        );
        assert_eq!(fractional_ranks(&[7.0; 4]), [2.5; 4]);
        assert_eq!(fractional_ranks(&[0.0, -0.0]), [1.5, 1.5]);
    }

    #[test]
    fn spearman_is_invariant_under_monotone_maps() {
        let x = [1.0, 2.0, 3.0, 4.0, 5.0];
        let y = x.map(f64::exp);
        assert_close(spearman(&x, &y), 1.0);
        assert!(pearson(&x, &y) < 1.0);
        assert!(spearman(&x, &[1.0, f64::NAN, 3.0, 4.0, 5.0]).is_nan());
    }

    #[test]
    fn kendall_cases() {
        let x = [1.0, 2.0, 3.0, 4.0];
        assert_close(kendall_tau_b(&x, &[10.0, 20.0, 30.0, 40.0]), 1.0);
        assert_close(kendall_tau_b(&x, &[40.0, 30.0, 20.0, 10.0]), -1.0);
        assert!(kendall_tau_b(&x, &[5.0; 4]).is_nan());
        assert!(kendall_tau_b(&x[..1], &[1.0]).is_nan());
        assert!(kendall_tau_b(&x, &[1.0, f64::NAN, 3.0, 4.0]).is_nan());
    }

    /// The merge-sort tau-b agrees with the pairwise definition, ties and all.
    #[test]
    fn kendall_matches_the_naive_definition() {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = move |levels: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % levels) as f64
        };
        for n in [2, 3, 5, 17, 64, 200] {
            for levels in [2, 4, 1000] {
                let x: Vec<f64> = (0..n).map(|_| next(levels)).collect();
                let y: Vec<f64> = (0..n).map(|_| next(levels)).collect();
                let (fast, naive) = (kendall_tau_b(&x, &y), kendall_naive(&x, &y));
                if naive.is_nan() {
                    assert!(fast.is_nan(), "n={n} levels={levels}: {fast}");
                } else {
                    assert!((fast - naive).abs() < 1e-12, "n={n}: {fast} vs {naive}");
                }
            }
        }
    }

    #[test]
    fn align_keeps_shared_timestamps() {
        let s = |t, v| Sample {
            timestamp: t,
            value: v,
        };
        let (x, y) = align_by_timestamp(
            &[s(1, 1.0), s(2, 2.0), s(4, 4.0)],
            &[s(2, 20.0), s(3, 30.0), s(4, 40.0)],
        );
        assert_eq!(x, [2.0, 4.0]);
        assert_eq!(y, [20.0, 40.0]);

        // Disjoint windows: both have samples, so the answer is NaN, not none.
        let got = window_coefficient(&[s(1, 1.0)], &[s(2, 2.0)], CorrelationMethod::Pearson);
        assert!(got.is_some_and(f64::is_nan));
        assert_eq!(
            window_coefficient(&[], &[s(2, 2.0)], CorrelationMethod::Pearson),
            None
        );
    }

    #[test]
    fn method_parse() {
        use CorrelationMethod::*;
        assert_eq!(CorrelationMethod::parse("").unwrap(), Pearson);
        assert_eq!(CorrelationMethod::parse("pearson").unwrap(), Pearson);
        assert_eq!(CorrelationMethod::parse("spearman").unwrap(), Spearman);
        assert_eq!(CorrelationMethod::parse("kendall").unwrap(), Kendall);
        for bad in ["kendal", "Pearson", "0"] {
            assert!(CorrelationMethod::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn on_parse() {
        let labels =
            |names: &[&str]| OnMatching::Labels(names.iter().map(|s| s.to_string()).collect());
        assert_eq!(OnMatching::parse("").unwrap(), OnMatching::AllButName);
        assert_eq!(OnMatching::parse("   ").unwrap(), OnMatching::AllButName);
        assert_eq!(OnMatching::parse("job").unwrap(), labels(&["job"]));
        assert_eq!(
            OnMatching::parse("job,instance").unwrap(),
            labels(&["instance", "job"])
        );
        assert_eq!(
            OnMatching::parse(" (job , instance, job) ").unwrap(),
            labels(&["instance", "job"])
        );
        assert_eq!(OnMatching::parse("()").unwrap(), labels(&[]));
        assert_eq!(OnMatching::parse("( )").unwrap(), labels(&[]));
        for bad in ["(job", "job)", "(a)(b)", ","] {
            assert!(OnMatching::parse(bad).is_err(), "{bad:?}");
        }
    }
}
