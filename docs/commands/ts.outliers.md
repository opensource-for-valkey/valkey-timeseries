# TS.OUTLIERS

Detect outliers in a time series.

The series analyzed is exactly what [`TS.RANGE`](ts.range.md) returns for the same key, range and
[range options](#range-options), oldest first: the raw samples by default, or buckets when `AGGREGATION` is given.

## Syntax

```
TS.OUTLIERS key fromTimestamp toTimestamp
  [LATEST]
  [FILTER_BY_TS ts...]
  [FILTER_BY_VALUE min max]
  [COUNT count]
  [[ALIGN align] AGGREGATION aggregator bucketDuration [BUCKETTIMESTAMP bt] [EMPTY]]
  [METHOD method [method-options]]
  [OUTPUT <FULL | SIMPLE | CLEANED>]
  [DIRECTION <POSITIVE | NEGATIVE | BOTH>]
  [SEASONALITY period1 [period2 [period3 [period4]]]]
```

The options may be given in any order.

[Examples](#examples)

## Required arguments

<details open>
<summary><code>key</code></summary>

Key name for the time series.
</details>

<details open>
<summary><code>fromTimestamp</code></summary>

Start timestamp for the range query (inclusive).

Use `-` to denote the earliest timestamp in the series. Accepts the same forms as
[`TS.RANGE`](ts.range.md#required-arguments), including an offset from the current time such as `-2h`.
</details>

<details open>
<summary><code>toTimestamp</code></summary>

End timestamp for the range query (inclusive).

Use `+` to denote the latest timestamp in the series. Accepts the same forms as
[`TS.RANGE`](ts.range.md#required-arguments), including an offset from `fromTimestamp` such as `+30m`.
As there, after `-` the offset counts from timestamp 0, not from the first sample: `- +1h` is the first hour of 1970.
</details>

## Range options

`LATEST`, `FILTER_BY_TS`, `FILTER_BY_VALUE`, `COUNT`, `ALIGN`, `AGGREGATION`, `BUCKETTIMESTAMP` and `EMPTY` take the
same arguments and mean the same as in [`TS.RANGE`](ts.range.md#optional-arguments): detection runs over the reply
`TS.RANGE` would give. What that means here:

* `AGGREGATION` takes a **single** aggregator. A list such as `avg,max` is refused with
  `TSDB: TS.OUTLIERS takes a single aggregator`. Each bucket is one sample of the analyzed series: its `timestamp` is
  the one `BUCKETTIMESTAMP` selects and its `value` is the bucket's value.
* Bucketing puts an irregular series on a regular grid, which is what `SEASONALITY` periods assume: with
  `AGGREGATION avg 3600000`, `SEASONALITY 24` is a daily period whatever the sampling.
* With `EMPTY`, buckets without samples are part of the series, valued as the
  [`TS.RANGE` aggregator tables](ts.range.md#supported-aggregators) give. `count`, `sum`, `countif` and `sumif`
  report them as `0`, so a gap in the data is analyzed as a dip, usually what an alerting query wants. Aggregators
  that report `NaN` for an empty bucket (`avg`, `min`, `max`, ...) leave those buckets out of the analysis, like any
  other non-finite value: they appear in `FULL` output with a `nan` score.
* `COUNT` keeps the **first** `count` samples or buckets, as in `TS.RANGE`. To analyze the latest stretch of a
  series, bound the range by time instead: `-6h +` is the last six hours.
* `LATEST` on a compaction appends its still-open bucket, which is partial. On a `sum` or `count` compaction it is
  smaller than a closed bucket and can be flagged for that reason alone.
* Detection always runs oldest first; there is no reverse form.

## Optional arguments

<details open>
<summary><code>OUTPUT</code></summary>

Controls the output format. One of:

* `SIMPLE` (default) - Returns only the detected outliers
* `FULL` - Returns all samples with scores, plus anomaly metadata
* `CLEANED` - Returns only normal samples (excluding outliers)

</details>

<details open>
<summary><code>DIRECTION</code></summary>

Filter anomalies by direction. One of:

* `BOTH` (default) - Detect outliers in both directions
* `POSITIVE` - Detect only positive outliers (spikes above normal)
* `NEGATIVE` - Detect only negative outliers (dips below normal)

</details>

<details open>
<summary><code>SEASONALITY</code></summary>

Adjust for seasonal patterns before outliers detection. If specified, the method will decompose the time series to
remove
seasonal components based on the provided periods and perform detection on the residuals.

```
SEASONALITY [AUTO | period1 ...]
```

* `AUTO` - Automatically detects up to four seasonal periods, strongest first, using periodograms. Suitable for data
  with unknown or complex seasonal patterns.
* For a single period: Uses STL (Seasonal-Trend decomposition using LOESS)
* For multiple periods: Uses MSTL (Multiple Seasonal-Trend decomposition using LOESS)
* Periods count samples of the analyzed series: buckets when `AGGREGATION` is given.
* Periods must be unique integers ≥ 2 and ≤ half the number of finite samples analyzed.
* Requires at least `2 × max(period)` data points
* Non-finite samples are removed before decomposition, so a gap shifts every later sample's phase. Fill gaps upstream
  if phase matters, or bucket with `AGGREGATION ... EMPTY` and an aggregator that reports `0` for an empty bucket
  (`count`, `sum`).

**Caveat:** on a series that is flat apart from a spike, the decomposition leaves numeric noise in the residuals, so the
robust methods (those built on the median, the MAD or quartiles) can flag many samples. Prefer running such a series
without `SEASONALITY`.

**Example:** `SEASONALITY 24 168` adjusts for daily (24 hours) and weekly (168 hours) patterns in hourly data, or in
any data bucketed with `AGGREGATION avg 3600000`.
</details>

<details open>
<summary><code>METHOD</code></summary>

Specifies the outlier detection algorithm. Optional: without it the command runs `METHOD ZSCORE THRESHOLD 3.0`. The
following methods are supported:

#### CUSUM

Cumulative Sum statistical process control method.

```
METHOD CUSUM
```

Detects shifts in the mean by accumulating deviations from the target. No additional options.

The target and the standard deviation are fitted on the first `min(n/2, 100)` samples (`n` counts the finite samples in
the range); everything after is tested against that baseline. A constant head fits a zero standard deviation and so
gives zero-width limits: every later sample that differs from it is reported.

Every sample while an arm stays above `h` is reported; a sustained shift reports the whole shifted tail. An arm also
decays by `k = 0.5` sigma per sample once the series is back on target, so a lone spike of `s` sigma keeps flagging for
about `2 × (s − 5)` of the samples after it (`h` is 5 sigma; roughly `2s` for a large spike): one spike on a flat or
very regular series can report a long trailing run. CUSUM is a change detector, not a point-outlier detector.

---

#### ESD

Generalized Extreme Studentized Deviate test (Rosner, 1983), in its robust "hybrid" form: each test statistic is
studentized against the median and a normal-consistent MAD rather than Rosner's mean and sample standard deviation.

```
METHOD ESD [ALPHA alpha] [MAX_OUTLIERS max]
```

**Options:**

* `ALPHA` - Significance level for the test, in the range `(0, 1)`. Default: `0.05`. Lower values are more conservative
  and report fewer outliers.
* `MAX_OUTLIERS` - Upper bound on how many outliers to search for. Must be a positive integer, less than half the
  number of finite samples in the range, and at most `1000`. Default: `min(n/2, 100)`, where `n` is the number of
  finite samples in the range; pass a larger value explicitly if you expect more than 100 outliers.

Unlike the fence-based methods, ESD does not take a threshold. It works down from the most extreme observation,
re-testing after each removal, and compares each test statistic against a critical value derived from `ALPHA` and the
remaining sample size. The number of outliers is therefore an output of the test rather than a consequence of a
threshold you picked — which makes ESD the method to reach for when you do not know how deviant "too deviant" is.

The median and MAD barely move as outliers are removed, whereas the mean and standard deviation are inflated by the
very outliers under test, which costs the test power against them (the masking effect). Results therefore differ
from Rosner's published procedure: on Rosner's own 54-value data set it reports his three outliers and also the next
most extreme values at each end.

When more than half the samples in the range share a single value, the MAD is zero. ESD then uses the mean
absolute deviation from the median, scaled by `1.253314`, as its scale, so a lone spike on a flat series is still
reported. A perfectly constant series has nothing to report.

ESD reports no `method_info` in `FULL` output — it fits no fences or control limits.

---

#### EWMA

Exponentially Weighted Moving Average.

```
METHOD EWMA [ALPHA alpha]
```

**Options:**

* `ALPHA` - Smoothing factor, in the range `(0, 1]`. Default: `0.3`. Higher values give more weight to recent observations.

The target and sigma are fitted on the first `min(n/2, 100)` samples (`n` counts the finite samples in the range);
everything after is tested against that baseline. A constant head fits a zero sigma and so gives zero-width limits:
every later sample that differs from it is reported.

---

#### IQR

Interquartile Range method.

```
METHOD IQR [THRESHOLD k]
```

**Options:**

* `THRESHOLD` - IQR multiplier for fence boundaries. Default: `1.5`. Values beyond `Q1 - k×IQR` or `Q3 + k×IQR` are
  outliers.

Q1 and Q3 are the 25th and 75th percentiles, linearly interpolated between neighbouring samples (Hyndman and Fan
type 7, the default of R and NumPy).

---

#### ZSCORE

Standard Z-score method.

```
METHOD ZSCORE [THRESHOLD threshold]
```

**Options:**

* `THRESHOLD` - Number of standard deviations from mean. Default: `3.0`. Values beyond `mean ± threshold × σ` are
  outliers.

---

#### MODIFIED-ZSCORE

Modified Z-score using Median Absolute Deviation (MAD).

```
METHOD MODIFIED-ZSCORE [THRESHOLD threshold]
```

**Options:**

* `THRESHOLD` - Modified Z-score threshold. Default: `3.5`. More robust to outliers than standard Z-score.

Uses `0.6745 × (value - median) / MAD` for scoring. When more than half the samples equal the median (so the MAD is
`0`, as in a flat series with a single spike), the mean absolute deviation, scaled by `1.253314`, is used in place of
`MAD / 0.6745`. A perfectly constant series has nothing to flag.

---

#### SMOOTHED-ZSCORE

Smoothed Z-score with adaptive filtering.

```
METHOD SMOOTHED-ZSCORE [THRESHOLD threshold] [LAG lag] [INFLUENCE influence]
```

**Options:**

* `THRESHOLD` - Z-score threshold. Default: `3.5`
* `LAG` - Window size for moving average. Must be a positive integer. Default: `10`
* `INFLUENCE` - Weight of anomalies in calculations (0-1). Default: `0.5`. Lower values reduce the anomaly's impact on
  subsequent detection; `0` freezes the baseline against flagged samples, which suits stationary data but flags most of
  a series whose level drifts.

The first `LAG` samples only seed the moving window and are never flagged. Requires at least `LAG + 1` finite samples;
a shorter series is an error rather than an empty result.

---

#### MAD

Median Absolute Deviation.

```
METHOD MAD [ESTIMATOR estimator] [THRESHOLD k]
```

**Options:**

* `ESTIMATOR` - MAD calculation method: `SIMPLE`, `HARRELL-DAVIS`, or `INVARIANT`. Default: `INVARIANT`
* `THRESHOLD` - MAD multiplier. Default: `3.0`

---

#### DOUBLE-MAD

Double MAD for asymmetric distributions.

```
METHOD DOUBLE-MAD [ESTIMATOR estimator] [THRESHOLD k]
```

**Options:**

* `ESTIMATOR` - MAD calculation method: `SIMPLE`, `HARRELL-DAVIS`, or `INVARIANT`. Default: `INVARIANT`
* `THRESHOLD` - MAD multiplier. Default: `3.0`

Separately analyzes values above and below the median for better handling of skewed data.

---

#### RCF

Random Cut Forest algorithm (AWS implementation).

```
METHOD RCF [NUM_TREES trees]
           [SAMPLE_SIZE size] 
           [THRESHOLD|CONTAMINATION threshold]
           [SHINGLE_SIZE shingle]
           [OUTPUT_AFTER warmup]
           [DECAY decay]
```

**Options:**

* `NUM_TREES` - Number of trees in forest. Default: `100`. Must be an integer from `1` to `512`.
* `SAMPLE_SIZE` - Sample size per tree. Default: `256`. Must be an integer from `3` to `4096`.
* `THRESHOLD` - Anomaly score threshold in standard deviations above the mean of the forest scores. Default: `3.0`
* `CONTAMINATION` - The amount of contamination in the data set, i.e., the proportion of outliers in the data set. From above `0` up to `0.5`.
* `SHINGLE_SIZE` - Sliding window size. Default: `1`. Must be an integer from `1` to `128` and no larger than the number of *finite* samples in the query range: `NaN` and infinite samples are left out of the analysis, so they do not count. Use values > 1 for contextual anomalies.
* `OUTPUT_AFTER` - Warmup period (samples). Must be a positive integer. Default: `1 + SAMPLE_SIZE / 4` (`65` for the default sample size). Values below that default can flag the forest's learning curve, including on flat data.
* `DECAY` - Time decay factor, from `0` to `1`. Default: `0.1 / SAMPLE_SIZE`. Controls how quickly old data is forgotten.

`THRESHOLD` and `CONTAMINATION` are alternative ways to set the cutoff for anomaly scores; if both are given, the later one applies. `THRESHOLD`
places the cutoff a number of standard deviations above the mean of the forest scores, while `CONTAMINATION` places it
at the quantile that leaves the expected proportion of anomalies above it. When neither is given, `THRESHOLD 3.0`
applies.

The first `OUTPUT_AFTER` samples are the warmup: the forest has not learned the data yet, so those samples are scored
but never flagged. The forest scores `0.0` through the warmup, and with `SHINGLE_SIZE` above `1` for `SHINGLE_SIZE - 1`
samples more while the shingle fills; those zero scores take no part in fitting the cutoff in either mode.

The forest is built with a fixed random seed, so the same query over the same data always returns the same scores.

</details>

## Return value

Returns anomaly information based on the `OUTPUT` format:

#### SIMPLE format

**Array reply:** Each anomaly as `[timestamp, value, signal, score]`. The signal comes before the score here, the
reverse of the `samples` tuples in the `FULL` format.

* `timestamp` - Sample timestamp (integer)
* `value` - Sample value (float)
* `signal` - Anomaly direction: `1` (positive) or `-1` (negative)
* `score` - Anomaly score (0.0-1.0, higher = stronger anomaly). A sample scores exactly `0.5` at the method's detection
  boundary, so every score reported here is above `0.5`. See [Anomaly scores](#anomaly-scores).

#### FULL format

**Map reply** with keys:

* `method` - Detection method name (string)
* `direction` - Detection direction: `positive`, `negative`, or `both` (string)
* `samples` - Array of sample tuples: `[[timestamp, value, score, signal], ...]`. The score comes before the signal
  here, the reverse of the `SIMPLE` format's `[timestamp, value, signal, score]`.
    * `timestamp` - Sample timestamp (integer)
    * `value` - Original sample value, or the bucket's value when aggregated (double)
    * `score` - Calculated anomaly score (0.0-1.0). `score > 0.5` for the samples the method flagged, `score <= 0.5` for
      the rest. See [Anomaly scores](#anomaly-scores).
    * `signal` - Deviation direction (`-1`, `0`, `1`)
* `parameters` - A map of the parameters used for the detection method.
* `seasonality` - (optional) A map describing the seasonality parameters used.
* `aggregation` - (only with `AGGREGATION`) A map describing how the series was bucketed:
    * `aggregator` - The aggregator's name (string). An inline condition such as `countif>5` is not repeated here.
    * `bucket_duration` - Bucket size in milliseconds (integer)
    * `bucket_timestamp` - `start`, `mid` or `end`: which timestamp reports each bucket (string)
    * `empty` - Whether empty buckets are reported (boolean)
    * `align` - The timestamp buckets are aligned to, with `ALIGN start` or `end` resolved (integer)
* `method_info` - Algorithm-specific metadata (map, if available):
    * For the fence-based methods (ZSCORE, MODIFIED-ZSCORE, MAD, DOUBLE-MAD, IQR): `lower_fence`, `upper_fence`, and
      `center_line` where the method defines one
    * For SPC methods (CUSUM, EWMA): `control_limits`, `center_line`. EWMA reports the steady-state limits; the first
      few positions use tighter limits that converge to these.
    * Omitted for ESD, RCF, and SMOOTHED-ZSCORE, which fit no fences or control limits

#### CLEANED format

**Array reply:** Cleaned samples (or buckets) only, as `[[timestamp, value], ...]`

## Anomaly scores

Every method reports `score` on one scale, whatever `METHOD` and `THRESHOLD` were requested:

> **A sample scores exactly `0.5` at the method's detection boundary.**
> `score > 0.5` means the sample was flagged; `score <= 0.5` means it was not.

The boundary belongs to the not-flagged side: a sample sitting *exactly* on the fence scores `0.5` and is not reported
as an anomaly.

This makes `score > 0.5` a valid anomaly test without knowing which method produced the number or what threshold it was
given, and makes scores comparable across methods. `0.0` and `1.0` are asymptotic — a score approaches `1.0` as evidence
grows, but only degenerate input reaches it exactly. Non-finite samples are never scored at all; see
[Notes](#notes).

When a method's fitted scale collapses (it is zero, or so small relative to the center that it is lost to rounding),
all of `MAD`, `DOUBLE-MAD`, `IQR`, `ZSCORE`, `MODIFIED-ZSCORE`, `CUSUM`, and `EWMA` treat the limits as zero-width: any
departure from the center scores `1.0` and is flagged. The test is relative to the center, so a series gets the same
verdict whatever unit it is stored in. `ZSCORE`, `MODIFIED-ZSCORE`, `CUSUM`, and `EWMA` do not count departures that
are only floating-point rounding error; `MAD`, `DOUBLE-MAD`, and `IQR` make no such allowance. A collapsed `CUSUM` or
`EWMA` has no sigma to accumulate or smooth in, so it tests each sample on its own departure: a lone spike flags that
sample and not the clean samples after it.

The `THRESHOLD` echoed back in `parameters` stays on the **method's own** scale — standard deviations for `ZSCORE`, `k`
for `MAD`, the decision interval for `CUSUM`, a fraction for `CONTAMINATION`. It is not on the score scale, and under
this contract it is not needed as one: the score-scale boundary is always `0.5`.

**With `SEASONALITY`**, detection runs on the seasonally adjusted residuals. Only the reported `value` is restored to the
original observation — `score` stays in the adjusted domain, because it describes the residual, which is what was
actually tested. Scores are comparable across methods only when computed over the same domain.

## Complexity

N is the number of samples analyzed: the samples in the range, or the buckets when `AGGREGATION` is given. Reading the
range adds O(M), where M is the number of samples stored in it, as for `TS.RANGE`.

* Fence-based methods: O(N log N)
* ESD: O(N log N + MAX_OUTLIERS × log N): it sorts the range once and removes each outlier from an end. When values
  are closer together than the median's precision (for example 0 and 1 beside a median of 1e16), rounding can tie
  them on their deviation and the outlier to remove may sit inside the range; ESD then tracks removals in a tree, at
  O(N log N + MAX_OUTLIERS × log² N).
* RCF: O(N × NUM_TREES × log(SAMPLE_SIZE))
* Multi-period `SEASONALITY`: O(N²)

## Examples

<details open>
<summary><b>Detect outliers using Modified Z-score</b></summary>

Detect outliers in temperature sensor data with the default threshold:

```valkey-cli
127.0.0.1:6379> TS.OUTLIERS temperature:sensor1 - + METHOD MODIFIED-ZSCORE
1) 1) (integer) 1609459200000
   2) "45.7"
   3) (integer) 1
   4) "0.87"
2) 1) (integer) 1609545600000
   2) "-5.2"
   3) (integer) -1
   4) "0.92"
```

</details>

<details open>
<summary><b>Detect with daily seasonality adjustment</b></summary>

Analyze sales data with 24-hour seasonality:

```valkey-cli
127.0.0.1:6379> TS.OUTLIERS sales:daily 1640000000000 1650000000000 SEASONALITY 24 METHOD ZSCORE THRESHOLD 3.0
1) 1) (integer) 1641234567000
   2) "1547.8"
   3) (integer) 1
   4) "0.93"
```

</details>

<details open>
<summary><b>Detect only positive spikes with full output</b></summary>

Get detailed analysis with metadata for API request spikes:

```valkey-cli
127.0.0.1:6379> TS.OUTLIERS requests:api - + OUTPUT FULL DIRECTION POSITIVE METHOD IQR THRESHOLD 1.5
1) "method"
2) "iqr"
3) "direction"
4) "positive"
5) "samples"
6) 1) 1) (integer) 1609459200000
      2) "125.4"
      3) "0.15"
      4) (integer) 0
   2) 1) (integer) 1609462800000
      2) "135.2"
      3) "0.18"
      4) (integer) 1
   ...
7) "parameters"
8) 1) "threshold"
    2) "1.5"
9) "method_info"
10) 1) "lower_fence"
    2) "-50.3"
    3) "upper_fence"
    4) "250.7"
    5) "center_line"
    6) "100.2"
```

</details>

<details open>
<summary><b>Multiple seasonality with trend adjustment</b></summary>

Handle both daily and weekly patterns in hourly traffic data:

```valkey-cli
127.0.0.1:6379> TS.OUTLIERS traffic:hourly - + SEASONALITY 24 168 METHOD MODIFIED-ZSCORE THRESHOLD 3.5
1) 1) (integer) 1641234567000
   2) "8547.2"
   3) (integer) 1
   4) "0.89"
```

</details>

<details open>
<summary><b>Get cleaned data (anomalies removed)</b></summary>

Extract normal operating data with anomalies removed:

```valkey-cli
127.0.0.1:6379> TS.OUTLIERS cpu:usage - + OUTPUT CLEANED DIRECTION BOTH METHOD EWMA ALPHA 0.3
1) 1) (integer) 1609459200000
   2) "45.2"
2) 1) (integer) 1609462800000
   2) "47.8"
...
```

</details>

<details open>
<summary><b>Detect an unknown number of outliers with ESD</b></summary>

Find latency spikes without choosing a threshold — the test decides how many outliers there are:

```valkey-cli
127.0.0.1:6379> TS.OUTLIERS latency:p99 - + METHOD ESD
1) 1) (integer) 1609603200000
   2) "812.4"
   3) (integer) 1
   4) "0.9936787608707793"
2) 1) (integer) 1609606800000
   2) "655.1"
   3) (integer) 1
   4) "0.9919286813470485"
```

Tighten the significance level and cap the search to report only the most extreme few:

```valkey-cli
127.0.0.1:6379> TS.OUTLIERS latency:p99 - + METHOD ESD ALPHA 0.01 MAX_OUTLIERS 5 OUTPUT FULL
1) "method"
2) "esd"
3) "direction"
4) "both"
5) "samples"
6)  1) 1) (integer) 1609459200000
       2) "98"
       3) "0.28670901283740885"
       4) (integer) 0
    ...
7) "parameters"
8) 1) "alpha"
   2) "0.01"
   3) "max_outliers"
   4) (integer) 5
```

Note the absence of a `method_info` key: ESD fits no fences or control limits.

</details>

<details open>
<summary><b>Random Cut Forest for contextual anomalies</b></summary>

Detect pattern-based anomalies using a sliding window:

```valkey-cli
127.0.0.1:6379> TS.OUTLIERS metrics:response_time - + METHOD RCF NUM_TREES 150 SHINGLE_SIZE 8 THRESHOLD 3.0
1) 1) (integer) 1641234567000
   2) "2547.3"
   3) (integer) 1
   4) "0.88"
```

</details>

<details open>
<summary><b>Detect over hourly buckets of an irregular series</b></summary>

Average a week of irregular readings into hourly buckets, then adjust for the daily cycle. Each reported timestamp
is a bucket's start, and each value the bucket's average:

```valkey-cli
127.0.0.1:6379> TS.OUTLIERS cpu:usage -7d + AGGREGATION avg 3600000 SEASONALITY 24 METHOD MODIFIED-ZSCORE
1) 1) (integer) 1641236400000
   2) "93.4"
   3) (integer) 1
   4) "0.91"
```

</details>

<details open>
<summary><b>Find gaps in a feed</b></summary>

Count samples in five-second buckets, with `EMPTY` so that a bucket without samples reports `0`. A feed that normally
delivers five samples a bucket shows its outage as negative outliers:

```valkey-cli
127.0.0.1:6379> TS.OUTLIERS feed:ticks - + AGGREGATION count 5000 EMPTY METHOD IQR DIRECTION NEGATIVE
1) 1) (integer) 1000100000
   2) "0"
   3) (integer) -1
   4) "1"
2) 1) (integer) 1000105000
   2) "0"
   3) (integer) -1
   4) "1"
```

</details>

## Notes

* **Minimum data requirements:**
    * At least 3 data points required for analysis (not counting NaN or infinite values)
    * For `SEASONALITY`: requires at least `2 × max(period)` samples
    * For `SMOOTHED-ZSCORE`: requires at least `LAG + 1` finite samples
* **Seasonality constraints:**
    * Maximum 4 periods allowed
    * Periods must be unique integers ≥ 2 and ≤ half the number of finite samples analyzed
    * Automatically sorted in ascending order
* **Score normalization:**
    * All anomaly scores normalized to [0.0, 1.0] range
    * Higher scores indicate stronger anomalies
    * `0.5` is the detection boundary for every method — see [Anomaly scores](#anomaly-scores)
    * With `SEASONALITY`, scores describe the seasonally adjusted residual, not the original value
* **NaN and infinite values:**
    * Left out of the analysis: they are neither scored nor flagged, and do not affect how the other samples are
      scored. In `FULL` output they appear with a `nan` score and a `0` signal. This includes the empty buckets
      `EMPTY` reports as `NaN`.
* **Timestamp preservation:**
    * Output timestamps are the ones `TS.RANGE` reports: the samples' own, or each bucket's as `BUCKETTIMESTAMP`
      selects
* **Expensive detections run in the background:**
    * Where a detection runs depends on its estimated cost, which the samples read, the samples analyzed, the method,
      its options and `SEASONALITY` all raise. The lightest methods with no seasonality stay on the main thread up to about 5,000
      samples. With default options `esd` leaves it from about 500 samples and `rcf` from about 7, or from the fewest
      samples detection accepts when `NUM_TREES` and `SAMPLE_SIZE` are large, since building the forest is part of
      the cost; two-period seasonality leaves it from about 150. Past that point the detection runs on the analysis lane, a small pool of
      worker threads (`ts-num-threads`, clamped to 2–8), so the server keeps serving other clients meanwhile.
    * Reading counts on its own: a range of about 150,000 stored samples leaves the main thread however few buckets
      `AGGREGATION` turns it into. A compressed chunk decodes from its start, so `COUNT` is charged for the samples
      before the range in the chunk it starts in, and `FILTER_BY_TS` for every sample of each chunk holding a listed
      timestamp. `EMPTY`'s search past the range for data its fill may reach counts too, when it decodes more than
      about 32,000 samples (see below).
    * A detection sent to the lane copies the compressed chunks of its range and decodes, filters and buckets them on
      the lane. The main thread pays for the copy and, with `LATEST`, for reading the compaction's open bucket. With
      `EMPTY` it also looks past the range for the data the fill may reach; that usually stops at the first sample it
      reads, but a `FILTER_BY_VALUE` that little outside the range passes can keep it reading, so after about 32,000
      decoded samples it copies every chunk of the series instead and the lane finishes the search. With
      `FILTER_BY_TS`, the main thread copies the chunks holding a listed timestamp, found from their bounds alone, and
      the lane looks the samples up, buckets and fills them.
    * The copy is not capped: `ts-outliers-max-samples` limits the analyzed series, not the stored samples read, so
      a long range in coarse buckets is accepted. Its cost grows with the compressed size of what is copied, the
      range or, past the fill budget, the whole series: compressed data takes about 1–3 bytes per sample, so
      100 million samples cost roughly 5–20 ms on the main thread and 100–300 MB of memory until the lane is done
      with them. `TS.RANGE` with the same options decodes all of it on the main thread instead.
    * The lane queues up to 256 detections. When it is full the command is refused at once with
      `TSDB: outlier detection: too many queued jobs (limit 256)`; retry later.
    * The stored sample count here comes from chunk lengths, so a narrow range inside a large chunk can use the lane. When
      the lane is full such a range runs on the main thread if it is cheap enough, found by decoding up to about
      131,000 samples at no more than the ends of the range; a range that needs more than that is refused.
    * Inside `MULTI`, a Lua script or a module call the client cannot be blocked, so the detection runs inline on
      the main thread instead, whatever its cost.
* **Sample limit:**
    * The config `ts-outliers-max-samples` (default 1,000,000, minimum 1,000, changeable at runtime with
      `CONFIG SET ts.ts-outliers-max-samples <n>`) limits the samples one request may analyze: the series after its
      range options, so buckets rather than the samples read for them when `AGGREGATION` is given. A longer series is
      refused with `TSDB: outlier detection: range holds more than the limit of M samples`. The limit also applies
      inside `MULTI`, a Lua script or a module call.
    * The limit is exact. Without `AGGREGATION`, `FILTER_BY_VALUE` or `FILTER_BY_TS`, a request is refused before the
      range is read, and a narrow range inside a large chunk counts only the samples it covers: when the lengths of
      the chunks in the range cannot settle it, up to the two chunks at the ends of the range are decoded. With any of
      them, the read stops and refuses as soon as the analyzed series passes the limit.
    * The limit is read once, when the request arrives. Lowering it does not cancel a detection already admitted.
* **Performance tips:**
    * Bucket a long or dense range with `AGGREGATION`: detection then runs over the buckets, not every sample
    * Use `DIRECTION` to filter results when only interested in one type of anomaly
    * Single seasonality periods are faster than multiple
    * RCF is more computationally expensive but better for complex patterns
    * ESD re-tests the sample after each removal. `MAX_OUTLIERS` defaults to `min(n/2, 100)` and is capped at
      `1000`. Use a lower bound if you only care about the few most extreme samples.

## See also

TS.RANGE | TS.MRANGE
