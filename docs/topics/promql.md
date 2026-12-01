# PromQL

Valkey TimeSeries provides a Prometheus-compatible query language for data stored in
time series, so applications can filter, transform, aggregate, and compare multiple 
labeled series without first copying the data into a separate Prometheus-compatible store.
For PromQL language concepts and selector syntax, see the [Prometheus querying
basics](https://prometheus.io/docs/prometheus/latest/querying/basics/) reference.

The PromQL interface is exposed through two read-only commands:

| Command | Use |
| --- | --- |
| [`TS.QUERY`](../commands/ts.query.md) | Evaluate an expression at one point in time. |
| [`TS.QUERYRANGE`](../commands/ts.queryrange.md) | Evaluate an expression repeatedly over a start/end range at a fixed step. |

## Data model

Each time series is selected as a Prometheus-style metric. Its metric name is represented
by the `__name__` label, and labels attached when the series is created are available for
matching and grouping:

```text
http_requests_total{service="api", region="us-east"}
```

Selectors support exact, negative, regular-expression, and negative regular-expression
matchers (`=`, `!=`, `=~`, and `!~`). A selector may be combined with arithmetic,
comparisons, logical set operators, aggregations, and functions.

Examples:

```text
http_requests_total{service="api"}
rate(http_requests_total{service="api"}[5m])
sum by (region) (rate(http_requests_total[5m]))
cpu_usage{host=~"web-[0-9]+"} > 0.8
```

### Series identity

PromQL identifies a series by its label set, `__name__` included. **No two keys a PromQL
query reads may carry the same labels.** The `TS.*` commands keep series apart by key
(`TS.MRANGE` returns every matching key), but PromQL has no key to tell them apart by.

Two keys can still end up with the same labels. [`TS.CREATE`](../commands/ts.create.md)
refuses a second key whose labels include `__name__` and equal another key's, but it checks
only the node it runs on, and only when `__name__` is present. So two keys with identical
labels can exist when they live on different shards of a cluster, or when their labels have
no `__name__` (as `{job="api", host="a"}`). A query whose selector matches two such keys fails
with:

```text
TSDB: more than one series has the labels <labels>; PromQL identifies a series by its label set
```

This holds on a single node and in a cluster, wherever the two keys live, with one
exception. When a cluster pushes an aggregation down to the shards (any aggregation operator
but `quantile` can be, as in `sum by (job) (rate(x[5m]))`), the coordinator receives each
shard's partial result per group, not its series. Each shard still refuses two such keys of
its own, but two on different shards are aggregated as two separate series rather than
refused. Detecting them would take every shard sending an identifier for every series it
aggregated, which costs more than the push-down saves. Give every key a distinct label set
(for example, a label naming its source) so that PromQL never has to choose between them.

## Query types

### Instant queries

`TS.QUERY` returns a scalar, vector, matrix, or string result depending on the
expression. The default evaluation time is now; `TIME` can select an explicit timestamp
or a duration relative to now.

```text
TS.QUERY sum(rate(http_requests_total[5m])) TIME 1672531200000
```

The response is a map with `resultType` and `result` fields. Vector and matrix elements
contain a `metric` label map and one or more timestamp/value pairs. Scalar results contain
one timestamp/value pair.

### Range queries

`TS.QUERYRANGE` evaluates the expression at every point on an inclusive `START`/`END`
grid. `STEP` is required and accepts duration strings such as `15s`, `1m`, and `1h`.

```text
TS.QUERYRANGE "rate(http_requests_total[5m])" \
  STEP 1m START -1h END *
```

The result is a matrix: each returned series has its labels and its samples for the
evaluation grid.

`TIME`, `START` and `END` read a bare integer's unit from its magnitude, so Unix seconds
(as in the Prometheus HTTP API), milliseconds, microseconds and nanoseconds all name the
same instant: `1672531200` and `1672531200000` are both 2023-01-01. Below 2^32 an integer
is seconds. A decimal number is always seconds.

Both commands accept `LOOKBACK_DELTA`, `TIMEOUT`, and `HASHTAG` overrides. See the command
pages for the complete timestamp and argument rules.

### Restricting a query to part of a cluster

`HASHTAG hash_tag,...` restricts the fan-out to the shards owning the given hash tags,
exactly as it does for `TS.MRANGE`, `TS.MGET`, and the metadata commands. Tags are
comma-separated, and several tags select the union of their owning shards. A braced tag
such as `{tenant-a}` is equivalent to the bare tag `tenant-a`. Repeating the clause
replaces the scope rather than widening it — the last occurrence wins.

```text
TS.QUERY sum(rate(http_requests_total[5m])) TIME 1672531200000 HASHTAG tenant-a,tenant-b

TS.QUERYRANGE "rate(http_requests_total[5m])" \
  STEP 1m START -1h END * HASHTAG tenant-a
```

The scope applies to every selector in the expression, including the ones inside
subqueries and the ones read by aggregation and rollup push-down, so the whole expression
is evaluated over one shard set.

> **Warning:** `HASHTAG` scopes *shards*, not series. It is neither a label filter nor a
> key-name filter, and it adds no predicate to the PromQL expression. Once a shard is
> selected, every series on it that the expression matches is in scope — including series
> whose key names carry a different hash tag.
>
> Supplying a tag is an explicit request to evaluate over part of the cluster. Series on
> unselected shards are absent from the expression, so aggregations and binary operators
> are computed from the selected shards only: the first example above is the sum over two
> shards, not the cluster-wide sum. An unknown tag still names a valid slot; its shard is
> queried and may contribute nothing.

On a standalone server the option is accepted and validated but does not restrict the
query, so a query's answer never depends on whether a local key happens to contain
braces. Expressions with no selectors, such as `1 + 2`, perform no fan-out and are
unaffected either way.

## Language and function coverage

The evaluator supports scalar, instant-vector, and range-vector expressions, including:

- Arithmetic: `+`, `-`, `*`, `/`, `%`, and `^`; comparisons: `==`, `!=`, `<`, `<=`, `>`,
  and `>=`, including boolean comparisons.
- Vector matching and label modifiers such as `on`, `ignoring`, `group_left`, and
  `group_right` where applicable.
- Set operators: `and`, `or`, and `unless`.
- Aggregations: `sum`, `avg`, `min`, `max`, `count`, `group`, `stddev`, `stdvar`,
  `topk`, `bottomk`, `count_values`, `quantile`, `limitk`, and `limit_ratio`, with
  grouping modifiers such as `by` and `without`.
- Time modifiers: range selectors, subqueries, `offset`, `@`, `start()`, `end()`, and
  `step()`.
- Rollups and range functions: `rate`, `irate`, `increase`, `delta`, `idelta`, `deriv`,
  `changes`, `resets`, `predict_linear`, `avg_over_time`, `count_over_time`,
  `first_over_time`, `last_over_time`, `max_over_time`, `min_over_time`,
  `present_over_time`, `quantile_over_time`, `stddev_over_time`, `stdvar_over_time`,
  `sum_over_time`, `integral`, `correlation_over_time`, `time_to_threshold`,
  `zscore_over_time`, `modified_zscore_over_time` and `ewma_over_time` (experimental),
  `share_gt_over_time`, `share_le_over_time` and `count_gt_over_time` (experimental, from
  MetricsQL), and timestamp-of-extrema functions.
- Math and date functions, including trigonometric, logarithmic, rounding, clamping,
  calendar, `time()`, and `timestamp()` functions.
- Label and ordering helpers: `label_join`, `label_replace`, `sort`, `sort_desc`,
  `sort_by_label`, and `sort_by_label_desc`.
- Special functions: `absent`, `scalar`, and `vector`.
- Cross-series scores: `zscore` and `modified_zscore` (experimental).
- Classic histogram functions: `histogram_quantile`, `histogram_quantiles`,
  `histogram_fraction`, `histogram_avg`, `histogram_stddev`, and `histogram_stdvar`. See
  [Classic histogram functions](#classic-histogram-functions).

The supported function registry is maintained in
[`src/promql/functions/function_list.rs`](../../src/promql/functions/function_list.rs).
PromQL behavior should be treated as the module’s implemented subset rather than a
guarantee that every function or sample type supported by an external Prometheus release
is available.

### Experimental functions from Prometheus

**`integral(v range-vector, strategy=2 scalar)`** — the time integral of each series over
the window, in value-seconds. Use it on gauges, typically ones holding a rate per second.
It is available only when `ts-promql-enable-experimental-functions` is on.

`strategy` chooses the rule applied to each adjacent pair of samples: `0` uses the earlier
sample (left-point), `1` the later sample (right-point), and `2` their mean (trapezoidal,
the default).

- Each pair is weighted by its real interval, and integration runs across gaps with no
  staleness cutoff.
- A `NaN` sample counts as `0`. A window with one sample, or with only `NaN` samples, answers
  `0`. A window with no samples gives no result.
- Any other `strategy` answers as trapezoidal, without the warning Prometheus adds.
- The result drops `__name__`, and in cluster mode a literal `strategy` is pushed down to the
  shards.

```
# Total cost over the last week, given a cost per hour.
integral(hourly_cost[7d]) / 3600

# Share of the last week a 0/1 metric was 1.
integral(service_sla_ok[7d]) / (3600 * 24 * 7)
```

**`correlation_over_time(a range-vector, b range-vector, method="pearson" string, on="" string)`**
— the correlation coefficient between each `a` series and the `b` series it pairs with, over
the samples both windows hold at the same timestamps. It follows the experimental function
proposed in [prometheus/prometheus#20572](https://github.com/prometheus/prometheus/pull/20572)
and is available only when `ts-promql-enable-experimental-functions` is on.

| `method`     | Coefficient                                    |
|--------------|------------------------------------------------|
| `"pearson"`  | Pearson product-moment (the default; also `""`) |
| `"spearman"` | Spearman rank, tied values sharing their average rank |
| `"kendall"`  | Kendall tau-b, which corrects for ties         |

`on` sets the pairing key, like the binary-operator `on()` clause: `""` (the default) pairs on
every label but `__name__`; a list such as `"job,instance"` (parentheses optional) pairs on
exactly those labels; and `"()"` pairs on none, so every `a` series pairs with the one `b`
series. `on` is positional, so give `method` too (`""` for the default).

- Only samples at timestamps present in both windows are paired. If either window is empty
  there is no answer; if fewer than two timestamps are shared, the answer is `NaN`.
- The answer is `NaN` when either side is constant (for Kendall: every pair tied on a side),
  or when any paired sample is `NaN`.
- Each result keeps its `a` series' labels and drops `__name__`. An `a` series with no `b`
  partner is left out. Several `a` series may share one `b` series, but if two `b` series
  carry the same key, the pairing is ambiguous and those `a` series are left out.
- Pearson is computed in two passes (deviations from the mean), so large, slowly varying
  values don't lose precision. Kendall runs in O(n log n), not over all n² pairs.
- An unknown `method` or a malformed `on` (such as `"(job"`) fails the query. Prometheus
  returns an empty result with a warning instead. It also warns on an ambiguous pairing,
  which this engine skips silently.
- It is evaluated on the coordinator: in cluster mode the shards return both windows' raw
  samples.

```
# Error-rate and latency series that moved together over the last hour.
correlation_over_time(
  rate(http_request_errors_total[1m])[1h:1m],
  rate(http_request_duration_seconds_sum[1m])[1h:1m],
  "pearson", "job,instance"
) > 0.8

# The five services whose error rate tracked p99 latency most closely.
topk(5,
  correlation_over_time(
    sum by (service) (rate(http_request_errors_total[1m]))[6h:1m],
    histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket[1m])))[6h:1m],
    "spearman", "()"
  )
)
```

**`time_to_threshold(v range-vector, threshold scalar)`** — the number of seconds from the
evaluation time until a linear-regression extrapolation of each series reaches `threshold`:
the inverse of `predict_linear`, which answers "what value at now + t" where this answers
"at what t does the value cross the threshold". It is exactly
`(threshold - predict_linear(v, 0)) / deriv(v)`. It follows the experimental function
proposed in [prometheus/prometheus#20575](https://github.com/prometheus/prometheus/pull/20575)
and is available only when `ts-promql-enable-experimental-functions` is on.

- A positive answer is in the future; a negative one means the fitted line had already
  crossed `threshold` before the evaluation time.
- A zero slope never crosses, so the answer is `NaN`, even when the flat value equals
  `threshold`. A very small non-zero slope gives a very large ETA, as the linear model says.
- A window with fewer than two samples gives no result; a `NaN` sample makes the answer
  `NaN`. The result drops `__name__`. Use it on gauges.
- Like `predict_linear`, it is evaluated on the coordinator: it is relative to the evaluation
  time, which `@` and `offset` divorce from the window end a shard is told.

```
# Disks predicted to fill within the next 24 hours.
time_to_threshold(node_filesystem_avail_bytes[1h], 0) < 86400
```

**`ewma_over_time(v range-vector, alpha scalar)`** — the exponentially-weighted moving
average of each series' window, for a smoothing factor `alpha` in `(0, 1]`. It follows the
experimental function proposed in
[prometheus/prometheus#20573](https://github.com/prometheus/prometheus/pull/20573) and is
available only when `ts-promql-enable-experimental-functions` is on.

```
s[0] = x[0]
s[i] = alpha * x[i] + (1 - alpha) * s[i-1]
```

- A higher `alpha` follows the latest samples more closely; a lower one smooths more, and
  `alpha = 1` answers the window's last sample. Unlike `avg_over_time`, recent samples weigh
  more, so it tracks a gradual drift while damping per-sample noise. Unlike
  `double_exponential_smoothing`, it has no trend term.
- An `alpha` outside `(0, 1]`, or `NaN`, answers `NaN` for every series with samples in its
  window. Prometheus also adds a warning annotation, which this engine does not report.
- A `NaN` sample makes the answer `NaN`. The result drops `__name__`.
- It depends on one series' window alone, so it is pushed down to the shards in cluster
  mode when `alpha` is a literal.

```
# Request latency with per-scrape noise damped.
ewma_over_time(http_request_duration_seconds[30m], 0.2)
```

**`zscore(v instant-vector)`**, **`zscore_over_time(v range-vector)`**,
**`modified_zscore(v instant-vector)`**, **`modified_zscore_over_time(v range-vector)`** — how
far a value sits from its peers, in units of their spread. They follow the experimental
functions proposed in [prometheus/prometheus#20574](https://github.com/prometheus/prometheus/pull/20574),
where the median-based pair is named `robust_zscore` and `robust_zscore_over_time`; this
engine uses the name the literature gives that score, the *modified* z-score. They are
available only when `ts-promql-enable-experimental-functions` is on.

| Function                    | Score                                         | Of / against                          |
|-----------------------------|-----------------------------------------------|---------------------------------------|
| `zscore`                    | `(v - avg(v)) / stddev(v)`                    | each sample / the whole vector, per step |
| `zscore_over_time`          | `(last - avg) / stddev`                       | the window's last sample / its window |
| `modified_zscore`           | `(v - median(v)) / (1.4826 * MAD(v))`         | each sample / the whole vector, per step |
| `modified_zscore_over_time` | `(last - median) / (1.4826 * MAD)`            | the window's last sample / its window |

`MAD(v) = median(|v - median(v)|)`, and `1.4826` scales it to estimate the standard
deviation of normally distributed data. The standard deviation is the population one, as
`stddev` and `stddev_over_time` compute it. A few extreme values drag a mean and standard
deviation along with them, which can bury the very outlier being looked for; the median and
MAD barely move, so the modified score is the one to reach for when the cohort may hold
outliers.

- A zero spread answers `NaN` for every score rather than dividing by zero: a constant input,
  a single sample, or, for the modified score, a majority of equal values (which drives the
  MAD to `0`, a known limit of MAD).
- A `NaN` input makes the mean-based scores `NaN`. Every result drops `__name__`.
- The instant forms score each series against all the others, so the cohort is exactly their
  argument: filter it there (`zscore(latency{job="api"})`) to score within a group. A filter on
  the other side of a binary operation, as in `zscore(m) and m{job="api"}`, picks which scores
  answer but never narrows the cohort. They are evaluated on the coordinator.
- The `_over_time` forms depend on one series' window alone, and are pushed down to the
  shards in cluster mode.

```
# Pods whose memory sits far from the rest of their deployment.
abs(modified_zscore(container_memory_usage_mib{deployment="checkout"})) > 3

# Request latency more than three standard deviations from its own past hour.
abs(zscore_over_time(http_request_duration_seconds[1h])) > 3
```

### Functions beyond Prometheus

These have no Prometheus counterpart. They are experimental, and available only when
`ts-promql-enable-experimental-functions` is on.

**`state_duration_over_time(v range-vector, state scalar [, unit string])`** — how long
each series has been in `state`, the PromQL form of Flux's
[`stateDuration()`](https://docs.influxdata.com/influxdb/v2/query-data/flux/monitor-states/).
For each window it measures the run of consecutive samples equal to `state` that ends at
the window's last sample, from the run's first sample to its last. It returns `0` when only
the last sample is in `state`.

A series whose last sample is not in `state` is left out of the result, as PromQL does
whenever a function has no answer. Flux writes `-1` there instead. So `count(...)` counts the
series currently in `state`, `sum`/`avg`/`max` see only real durations, and a range query has
a gap wherever the series was out of `state`. To list the series that have samples but are
not in `state`, use `present_over_time(x[w]) unless state_duration_over_time(x[w], s)`.

- `unit` is an optional duration string such as `"1s"` (the default), `"500ms"`, `"1m"`,
  `"1h"`, or `"1h30m"`. The result is divided by it without rounding, so a 90 s run with
  `"1m"` gives `1.5`. A unit suffix is required (`"60"` is rejected), and so is a unit
  greater than zero.
- A `NaN` sample never equals `state`, so it ends the run. `state` itself must not be `NaN`.
- The answer can never be longer than the range: `state_duration_over_time(x[5m], 1)` can't
  report more than 5 minutes. To alert on "in `state` for more than *T*", use a range of at
  least *T* plus one sample interval.
- Each window is measured separately. A run that started before the window is measured from
  the window's first sample, and time between the last sample and the evaluation time is
  not counted.
- The result drops `__name__`, as other range-vector functions do.
- In cluster mode it is pushed down to the shards like the other rollups (see
  [overview](../overview.md)); the answer is the same either way.

```
# Seconds each "up" series has been in state 1, over the last hour.
state_duration_over_time(up[1h], 1)

# Server down for more than 30 minutes, measured in minutes.
state_duration_over_time(up[2h], 1, "1m") > 30

# Minutes memory utilization has been above 90% over the last 2 hours.
state_duration_over_time(
  (node_memory_utilization_ratio > bool 0.90)[2h], 1, "1m"
)
```

**`state_count_over_time(v range-vector, state scalar)`** — how many consecutive samples
each series has been in `state`, the PromQL form of Flux's
[`stateCount()`](https://docs.influxdata.com/influxdb/v2/query-data/flux/monitor-states/).
For each window it counts the run of samples equal to `state` that ends at the window's last
sample: `1` when only the last sample is in `state`.

A series whose last sample is not in `state` answers **`0`**. That differs from
`state_duration_over_time`, which leaves such a series out, and from Flux, which writes
`-1`. For a duration, `0` already means "entered the state at the last sample"; for a count
it means nothing else, so it can say "not in state". As a result:

- `count(state_count_over_time(...))` counts every series with data. To count the series in
  `state`, use `count(state_count_over_time(...) > 0)`.
- `avg` includes the zeros. `sum` and `max` are unaffected.
- A range query has no gaps: the count falls to `0` while a series is out of `state`.
- A window with no samples still gives no result, so "no data" stays distinct from `0`.

The other rules match `state_duration_over_time`: a `NaN` sample ends the run, `state` must
not be `NaN`, each window is counted on its own (so the answer can't exceed the number of
samples the range holds), the result drops `__name__`, and in cluster mode it is pushed down
to the shards. There is no `unit` argument.

```
# Series that have reported state 1 for at least the last five samples.
state_count_over_time(up[10m], 1) >= 5

# How many series are in state 0 right now.
count(state_count_over_time(up[5m], 0) > 0)
```

**`range_over_time(v range-vector)`** — the spread of each series' samples in the window,
`max_over_time(v) - min_over_time(v)`, from VictoriaMetrics' MetricsQL. It reads the window
once rather than twice, and gives the same answer as the two-function form:

- A `NaN` sample is skipped when a real value is in the window, as in `min_over_time` and
  `max_over_time`. A window of only `NaN` samples answers `NaN`.
- Infinities subtract as IEEE 754 says: a window holding `-Inf` and `+Inf` answers `+Inf`,
  and a window of only `+Inf` answers `NaN`.
- A window with one sample, or with all samples equal, answers `0`. A window with no samples
  gives no result.
- The result drops `__name__`, and in cluster mode it is pushed down to the shards.

```
# How far each temperature sensor swung over the last hour.
range_over_time(temperature_celsius[1h])

# Series whose value moved by more than 10 in the last 5 minutes.
range_over_time(queue_depth[5m]) > 10
```

**`share_gt_over_time(v range-vector, gt scalar)`**,
**`share_le_over_time(v range-vector, le scalar)`**,
**`count_gt_over_time(v range-vector, gt scalar)`** — how many of each series' samples in
the window are past a threshold, from VictoriaMetrics' MetricsQL:

- `share_gt_over_time` answers the share, from `0` to `1`, of samples greater than `gt`. It
  suits SLIs: `share_gt_over_time(up[24h], 0)` is the fraction of the last day each target
  was up.
- `share_le_over_time` answers the share of samples less than or equal to `le`.
- `count_gt_over_time` answers the number of samples greater than `gt`.

They share these rules:

- `gt` is strict and `le` inclusive, so a sample equal to the threshold counts for
  `share_le_over_time` alone. Without `NaN` samples, `share_gt_over_time(v, x)` and
  `share_le_over_time(v, x)` add up to `1`.
- A `NaN` sample counts towards the window's samples but satisfies neither comparison. A
  `NaN` threshold answers `0` for every series with samples.
- A window with no samples gives no result, so "no data" stays distinct from `0`.
- The threshold may be any scalar expression, evaluated at each step.
- The result drops `__name__`. MetricsQL's `keep_metric_names` modifier is not supported.
- In cluster mode they are pushed down to the shards when the threshold is a literal.

```
# Availability of each target over the last day, as a percentage.
share_gt_over_time(up[24h], 0) * 100

# Paths that answered in over 500 ms for more than 5% of the last hour's samples.
share_gt_over_time(http_request_duration_seconds[1h], 0.5) > 0.05

# How often memory stayed at or under 100 MB over the last day.
share_le_over_time(process_resident_memory_bytes[24h], 100e6)

# Scrapes in the last 10 minutes where the queue held more than 1000 items.
count_gt_over_time(queue_depth[10m], 1000)
```

### Classic histogram functions

These functions read classic histograms: float series that share their labels apart from
`le`. VictoriaMetrics `vmrange` buckets are converted to `le` buckets first. A series whose
`le` does not parse as a float is not a bucket. Each result drops `le` and the metric name.

The function's semantics also decide what makes one histogram. The Prometheus functions keep
the metric name in the grouping, so `a_bucket` and `b_bucket` with otherwise equal labels are
two histograms and, once their names are dropped, a duplicate label set error. The
VictoriaMetrics functions group without the name, so the same series are buckets of one
histogram. That gives no error when a selector matches unrelated histograms: their buckets
are combined, so select one histogram unless combining them is what you mean.

| Function | Result | Semantics follow |
|----------|--------|------------------|
| `histogram_quantile(phi, buckets)` | Estimated `phi` quantile | Prometheus |
| `histogram_quantiles(buckets, "label", phi1, ..., phiN)` | One series per `phi`, labelled `label="<phi>"` | Prometheus (experimental) |
| `histogram_fraction(lower, upper, buckets)` | Estimated fraction of observations in the range | Prometheus |
| `histogram_avg(buckets)` | Estimated mean of observations | VictoriaMetrics |
| `histogram_stddev(buckets)` | Estimated standard deviation | VictoriaMetrics |
| `histogram_stdvar(buckets)` | Estimated variance | VictoriaMetrics |

`histogram_quantiles` takes one to ten quantiles and needs
`ts-promql-enable-experimental-functions`. Its label holds the quantile as an OpenMetrics
float (`0.0`, `0.25`, `1.0`, `1e-05`) and replaces any label of that name in the input. A
repeated quantile, or a label that was all that told two histograms apart, is a duplicate
label set error. VictoriaMetrics' label-first argument order is not accepted.

`histogram_avg`, `histogram_stddev` and `histogram_stdvar` place every
observation at the midpoint of its bucket, with the lowest bucket starting at 0. Observations
in the `+Inf` bucket have no midpoint and are left out of these estimates, which do not need a
`+Inf` bucket to exist. Unlike VictoriaMetrics, buckets with the same bound are merged and a
count below an earlier one is lifted to it first, so a dip does not weigh negatively. Increases
are all kept, however small: `histogram_quantile`'s tolerance for floating-point noise does not
apply.

With no observations in a finite bucket, the result is NaN.

`histogram_count` and `histogram_sum` are not supported: Prometheus defines them for native
histograms only, and VictoriaMetrics has neither. For a classic histogram, read its `_count`
and `_sum` series.

## Support, conformance, and deviations from Prometheus

Valkey TimeSeries follows the PromQL expression model and aims to match Prometheus
semantics for the float-sample query surface. The reference documentation for that
surface is the current Prometheus documentation for [querying
basics](https://prometheus.io/docs/prometheus/latest/querying/basics/),
[operators](https://prometheus.io/docs/prometheus/latest/querying/operators/), and
[functions](https://prometheus.io/docs/prometheus/latest/querying/functions/).
Compatibility applies to expressions evaluated by `TS.QUERY` and `TS.QUERYRANGE`; it does
not imply that Valkey TimeSeries implements the Prometheus server HTTP API, rule engine,
scraping, remote read/write, or every function in the current Prometheus release.

### Supported PromQL surface

The implemented language includes Prometheus-style metric and label selectors, the four
label matcher operators, scalar/instant-vector/range-vector expressions, arithmetic and
comparison operators, vector matching, set operators, aggregations, range selectors,
subqueries, `offset`, `@`, `start()`, `end()`, and `step()`. The function list above is
the authoritative list for this build; it includes math, date, label, sorting, rollup,
rate, and classic-histogram helpers.

`TS.QUERY` may return scalar, vector, matrix, or string results according to the
expression. `TS.QUERYRANGE` evaluates a scalar or instant-vector expression at each step,
as in Prometheus range queries. Lookback behavior defaults to five minutes and can be
overridden with the command option or module configuration.

### Conformance and test status

PromQL behavior is checked with Prometheus-style conformance fixtures under
[`src/promql/promqltest/`](../../src/promql/promqltest/), covering selectors, literals,
operators, vector matching, aggregations, functions, time modifiers, subqueries, and
query limits. These tests are adapted to the module’s float-sample data model and result
protocol; they are not a claim of passing the complete upstream Prometheus test corpus.
Run them with:

```bash
cargo test --features enable-system-alloc -- promql_tests
```

When upgrading Prometheus or adding a function, compare the relevant upstream reference
page with the registry and add focused conformance fixtures. A query that is not in the
registry is unsupported and returns an error; it should not be assumed to become
available merely because it appears in the Prometheus documentation.

### Known deviations and limitations

The following differences are intentional or are limitations of the current implementation:

- **Float samples are the storage boundary.** Valkey TimeSeries stores numeric float
  samples. Prometheus native histogram samples, histogram bucket-layout reconciliation,
  and native-histogram-specific operators and functions are not supported as a native
  sample type. The `histogram_*` functions operate on classic histogram data represented
  by float series and labels such as `le`; they do not add native histogram storage.
- **`histogram_avg`, `_stddev` and `_stdvar` read classic buckets.**
  Prometheus defines them for native histograms only and returns nothing for float
  samples. See [Classic histogram functions](#classic-histogram-functions).
- **The function set can lag the current Prometheus release.** Functions absent from
  [`function_list.rs`](../../src/promql/functions/function_list.rs) are unsupported.
  Prometheus may add functions or change experimental-function status independently of a
  Valkey TimeSeries release. The module also exposes a small number of functions whose
  availability is controlled by its own `ts-promql-enable-experimental-functions` setting.
- **Warnings and info annotations are not part of the public result contract.** Prometheus
  can attach annotations when it ignores samples, repairs histogram input, or encounters
  other special cases. Valkey TimeSeries may return the applicable value or omit an
  element without exposing the corresponding Prometheus annotation to the caller.
- **Range-query root types follow Prometheus.** Both Prometheus and Valkey TimeSeries
  accept scalar and instant-vector roots for range queries and reject range-vector roots.
  `TS.QUERYRANGE` also rejects string roots; strings remain available as instant-query
  results where the expression produces one.
- **An unmatched duplicate on the "one" side is not an error.** In one-to-one vector
  matching, Prometheus rejects a match key that repeats on the right-hand side even when
  nothing on the left matches it. Valkey TimeSeries reports a repeated key only when it
  is matched, because filter push-down usually never reads the unmatched series; the
  stricter rule would make the same query fail or succeed depending on the data and the
  push-down settings. A comparison over an ambiguous *matched* key errors as in
  Prometheus, even where the comparison would have filtered the pair out.
- **`__name__` is dropped late, as in Prometheus' `promql-delayed-name-removal` mode.** A
  function or operator that drops the metric name marks it to be dropped, and it is removed
  only when the result leaves the query or an aggregation groups it, rather than at once as
  default Prometheus does. Results differ from default Prometheus in a few corner cases. For
  example, `sum by (__name__) (rate(m[5m]))` over two metrics is an error here (the names are
  still there to group by, then dropped, leaving two series with the same labels), and
  `histogram_quantile` over buckets of two metrics with otherwise equal labels computes two
  histograms whose results then have the same labels, which is an error, where default
  Prometheus merges the buckets into one. Prometheus with that feature flag enabled
  answers as Valkey TimeSeries does.
- **There are no staleness markers.** Prometheus writes a marker when a scrape target goes
  away or a series stops being exported, and a series disappears from query results at that
  marker. Valkey TimeSeries stores only the samples it is sent, so a series that stops
  receiving samples stays visible until its last sample is older than the lookback
  (`LOOKBACK_DELTA`, `ts-promql-lookback-delta`, 5m by default). `absent()`, an alert on a
  series' disappearance, or a dashboard panel that should go empty notices up to one lookback
  later than in Prometheus. A shorter `LOOKBACK_DELTA` narrows the gap, at the cost of series
  sampled less often than the lookback dropping out between samples. A sample whose value is
  Prometheus' stale-marker NaN is an ordinary NaN here.
- **`label_replace` and `label_join` cap the labels they write.** A value they build may
  be at most 16 KiB, and a write may not grow a series' labels (names and values together)
  past 64 KiB; either refuses the query with an `execution error`. Prometheus has no such
  limit. Without it, nesting these functions doubles or multiplies a value at each level,
  and a short query could exhaust the server's memory. Stored series whose labels are
  already larger can still be rewritten, as long as the write does not make them larger.
- **Operational behavior is different.** Query limits, timeouts, cluster fan-out,
  ordering, and the `HASHTAG` scope are Valkey TimeSeries behavior. They can affect which
  series are read or returned without changing the PromQL grammar.

For applications that require exact Prometheus behavior, especially native histograms,
annotation handling, or newly introduced functions, validate queries against the
specific Valkey TimeSeries release and use the module’s conformance tests as the support
contract.

## Execution model

Queries read the module’s label index to discover matching series, then evaluate the
expression against the underlying chunks. Range queries evaluate their step grid in
parallel and enforce response-size limits while results are materialized. The evaluator
also performs optional constant folding and filter push-down when query optimization is
enabled.

In cluster mode, matching data is read on the shards that own the series. Selector,
rollup, and supported aggregation work is sent through the module’s PromQL fan-out
protocol, and the coordinator merges the shard responses. In a range query every vector
selector is read over the whole step grid in one request, and the shard ships one point
per series per step rather than the raw span; decomposable aggregations can be partially
reduced on shards; operations that require the complete value set, such as `quantile`,
remain coordinator-side. Grid push-down is controlled separately by
`ts-fanout-rollup-pushdown`.

By default the coordinator contacts every shard, preferring replicas when the client is
allowed to read from them. A `HASHTAG` clause narrows that shard set without changing the
replica/primary policy; see [Restricting a query to part of a
cluster](#restricting-a-query-to-part-of-a-cluster).

A query does not answer from a partial view of the cluster. Any shard that fails or times
out fails the whole query. So does a change of slot ownership while the query reads, such as
an atomic slot migration completing on a shard after its request arrived, or on the
coordinator after it routed the query. That query fails with `A multi-shard command failed
because the cluster topology has changed` and can be retried as it is: the next attempt is
routed by the new map. Without this, a shard reading in several lock holds could answer for a
slot whose keys were removed part-way, and the result would silently miss that slot's series.

That guard covers atomic slot migration only. Resharding that moves keys one batch at a time
with `MIGRATE` is not detected: a query running meanwhile can miss a moving series or count
it twice, and still succeed. See [Consistency during
resharding](../overview.md#consistency-during-resharding).

## Query optimization

The PromQL optimizer can rewrite an expression before execution to reduce evaluation
work and the amount of data read from the index. It is disabled by default and can be
enabled with:

```text
CONFIG SET ts-promql-optimize-queries yes
```

When enabled, the optimizer applies semantics-preserving rewrites such as:

- Folding constant expressions and simplifying repeated or redundant boolean/set
  expressions.
- Rewriting identical vector expressions, for example `metric + metric` to
  `metric * 2`, so the selector only needs to be evaluated once.
- Propagating common label filters through binary expressions, aggregations, supported
  functions, and subqueries so selectors can reject non-matching series earlier.
- Converting an equality matcher on `__name__` into the selector’s metric-name field,
  allowing the index to use the metric name directly.

The optimizer runs before selector execution and makes several passes until the
expression stops changing. It does not change the query’s result type or the meaning of
`HASHTAG`; `HASHTAG` still limits the shards searched, while optimizer filters limit the
series selected within those shards.

Optimization is a performance choice, not a requirement for PromQL support. It can
improve broad or repeated-selector queries, but optimized expressions can use more
temporary memory and can be slower for small or already selective queries. If a query
shows unexpected performance or behavior, compare it with
`ts-promql-optimize-queries` disabled. Grid push-down is a separate control:
`ts-fanout-rollup-pushdown` governs where supported work is performed after the query is
planned.

### Filter push-down across binary operations

Independently of the optimizer, a binary operation such as
`kube_pod_created{namespace="prod"} * on(uid) group_left kube_pod_info` narrows the
wider operand by the label values the other operand's series actually carry, so the
`kube_pod_info` read covers the `prod` namespace rather than every pod. Two mechanisms
do this, and they differ in where the label values come from:

- **Instant queries** evaluate one operand first and derive the filters from its result
  before reading the other. This is always on.
- **Range queries** read every selector over the whole step grid before anything is
  evaluated, so the filters are derived before planning from the series index instead:
  for each selector under such an operation, the engine asks which labels every one of
  its series carries (in a cluster, one `label-profile` fan-out per distinct selector,
  no samples read) and adds them to the other operand's selectors only where they
  provably exclude series. Only the series with a sample in the span the selector reads
  — after `offset`, `@`, lookback or range, and any enclosing subquery — count, so a
  series that stopped reporting before the query (a rolled-out pod, a retired region)
  does not widen the filters. Operands whose series carry the same values — `cpu - cpu
  offset 5m` — are left untouched. `or`, fill modifiers and label-less aggregations
  are never narrowed. An operand whose selector matches no series at all makes the
  operation's result empty (for every operator but `or`, and for `unless` only on the
  left), so the other operand is not read either. This is governed by
  `ts-promql-derived-filter-pushdown`
  (default `yes`); the static optimizer's `ts-promql-optimize-queries` pushes only the
  matchers written in the query, and blindly. With both on, a range query gets the
  optimizer's other rewrites but leaves the push-down to the derived pass, which pushes
  the written matchers too, but only where they exclude series.

Both are exact: a filter only ever removes series that could not have matched at any
step. A selector matching more than 50 000 series (or the query's
`ts-promql-max-series-per-selector`, whichever is lower) is left as written, as is one
matching more than four times that many series in total, counting those that stopped
reporting before the query, and a label with more than 60 distinct values. Either pass
also stops after a fixed amount of work on one query — a long chain of binary operations
whose operands each bring new labels is the case that reaches it — and keeps the filters
it pushed until then.

## Configuration and safeguards

PromQL settings are regular module configuration values and can be inspected with
`CONFIG GET` or changed with `CONFIG SET`. A change applies to queries that start after it;
a query already running keeps the values it started with.
`ts-promql-max-concurrent-queries` is the exception: it sizes the worker pool and is fixed
at startup.

| Setting | Default | Purpose |
| --- | ---: | --- |
| `ts-promql-max-concurrent-queries` | 8 | Evaluations running at once; further queries wait for a free worker. Each worker has its own pool of `ts-num-threads` threads for its evaluation's parallel work, built on its first query, so one query's work never waits behind another's. Immutable after startup. |
| `ts-promql-max-queued-queries` | 128 | Queries that may wait for a worker; further ones are refused on arrival with an error. `0` means unbounded. |
| `ts-promql-query-cache-max-entries` | 1024 | Parsed queries kept for reuse by later queries with the same text. `0` disables the cache. |
| `ts-promql-query-cache-max-bytes` | 67108864 (64 MiB) | Estimated memory the parsed-query cache may hold. One query may take at most a sixteenth of it. `0` disables the cache. |
| `ts-promql-max-query-len` | 4096 bytes | Maximum query string length, from 1 KiB to 128 KiB. A long label alternation (`instance=~"a\|b\|…"`) parses in milliseconds; each regex is still bounded by the module's regex size limit, which a few thousand alternatives reach. Independently of the length, a query may chain at most 500 operators at one nesting level (inside one pair of brackets): the parser takes time quadratic in such a chain, so a longer one is refused before parsing. |
| `ts-promql-max-response-series` | 1000 | Maximum series in the query's result; `0` means unlimited. Only the result is checked: `sum(x)` over more series than this is one series. |
| `ts-promql-max-series-per-selector` | 100000 | Maximum series one selector read may return, summed over every shard in a cluster, so the same query is accepted or refused on one node or many, with or without push-down; `0` means unlimited. A read stops as soon as it passes the limit, without opening the rest of the matched series. A series counts if it has a sample in the read's window. |
| `ts-promql-max-points-per-timeseries` | 0 | Maximum points a range query generates per series (its steps), at most 1000000; `0` leaves only that built-in ceiling. Checked before anything is read. The raw samples a read examines are not counted: `rate(x[1d])` on 1 s data reads 86,400 a window whatever this is; `ts-promql-max-samples-per-query` bounds those. |
| `ts-promql-max-samples-per-query` | 50000000 | Maximum samples one query may load across all its reads (Prometheus' `--query.max-samples`); `0` means unlimited. The count is a running total: samples stay counted after the query drops them, so it bounds the query's work, not its memory at any one moment. A range query's per-step grid counts too: a series costs the larger of its raw samples and the steps it fills, so one sample under a long lookback costs a point per step. In a cluster each shard applies its own value to what it reads. Also caps the points one [subquery grid](#subquery-grids) may hold. |
| `ts-promql-max-samples-in-flight` | 200000000 | Maximum of the running totals counted under `ts-promql-max-samples-per-query` by all running queries, and by the shard reads this node serves for other nodes' queries, added together; each is released when its query or read ends. A query that would pass it is refused. Like those totals, it counts samples already dropped, so it is a proxy for memory rather than a measure of it. The points [subquery grids](#subquery-grids) hold count too, while they are held; a query's grids may take at most half the room everything else leaves, and a grid without it is not built. So do a finished query's result points until its reply is written (a query whose result would pass the limit is refused then), and each outer step's subquery result while it is held, which are counted for other queries but never refuse their own. `0` means unlimited. |
| `ts-promql-max-memory-percent` | 90 | Refuse new queries, and stop running ones at their next check, while used memory is at or past this percentage of `maxmemory`. `0` disables it; it has no effect without `maxmemory`, which leaves `ts-promql-max-samples-in-flight` as the only bound on what all PromQL work holds together. |
| `ts-promql-max-reply-bytes` | 268435456 (256 MiB) | Maximum estimated size of a query's reply, checked before any of it is written. `0` means unlimited. |
| `ts-promql-max-subquery-steps` | 20000000 | Maximum subquery steps one query may evaluate in all: each subquery's steps, multiplied by every subquery around it and by the query's own steps, summed. Checked before anything runs. `0` means unlimited. |
| `ts-promql-lookback-delta` | 5m | Default sample lookback interval; at least 1 ms. A query's `LOOKBACK_DELTA 0` selects it. |
| `ts-promql-max-lookback` | 1h | Longest `LOOKBACK_DELTA` a query may request; longer ones are refused. The default lookback and, for a range query, its `STEP` are always allowed. `0` means unlimited. |
| `ts-promql-max-query-duration` | 30s | Maximum wall-clock query duration. |
| `ts-promql-set-lookback-to-step` | no | Use the range query step as the lookback interval; `LOOKBACK_DELTA` is then ignored. |
| `ts-promql-optimize-queries` | no | Enable query rewrites and selector push-down. |
| `ts-promql-derived-filter-pushdown` | yes | Narrow a range query's binary-operation operands by the label values the index holds for the other operand. |
| `ts-promql-enable-experimental-functions` | no | Allow functions marked experimental by the parser (as Prometheus' `--enable-feature=promql-experimental-functions`). |

The per-query `LOOKBACK_DELTA` and `TIMEOUT` options override their corresponding
defaults. Limits are particularly important for broad selectors and long range queries,
which can otherwise materialize many series and points.

Whatever the configuration, no step grid may have more than 1,000,000 steps: a range
query's own grid, a subquery's grid (`m[30d:1m]` is 43,200 steps), and a grid another
node asks this one to evaluate. A query that needs more is rejected with an error before
anything is read. Prometheus caps only the outer grid, at 11,000 points. Likewise, no
[subquery grid](#subquery-grids) holds more than 10,000,000 points; a subquery whose grid
would is not refused, but evaluated per step.

Nesting multiplies those grids: every step of an outer subquery evaluates the whole inner
one. `ts-promql-max-subquery-steps` bounds the product, summed over every subquery and
multiplied by the query's own steps, before anything runs. Its default of 20 million admits a
1,000-point range query over a 7-day subquery at a 1-minute step (about 10 million). It
counts steps, not what each costs, and a subquery over an expression that reads nothing is
invisible to the sample limits, so the deadline remains the bound on the rest: it is checked
at every step and subquery step, and inside aggregations and range functions every few
thousand series.

The query text is parsed by the query worker, not by the command itself: the command checks
only that the query is present and within `ts-promql-max-query-len`, so a slow-to-parse query
never holds up other clients. Syntax, regex and nesting-depth errors are therefore reported
after admission. A query refused because the queue is full, or one sent inside MULTI or a
script, gets that error even if its text is also malformed.

A query that is admitted to the queue keeps its `TIMEOUT` budget while it waits: one that
expires before a worker takes it is answered with a timeout error without being parsed or
evaluated.
Refusing on arrival once the backlog reaches `ts-promql-max-queued-queries` reports an
overrun immediately instead of after every waiting query has timed out.

A query whose client disconnects is abandoned: skipped if it is still queued, and stopped at
its next deadline check if it is running, so its worker is free again within a step or two.
On a single node that includes a read in progress, which stops at its next lock hold. In a
cluster, a fan-out already sent to the shards runs out its time budget, which is never
longer than what was left of the query's `TIMEOUT` when it was sent. Each shard stops its
share at that budget too: a request that waited it out in the shard's queue is dropped
unrun, and a read past it stops before its next batch.

`INFO ts_promql` shows the pool's state as `ts_promql_queries_running`,
`ts_promql_queries_queued`, the counters `ts_promql_queries_rejected_total` and
`ts_promql_queries_cancelled_total`, the queries abandoned because their client disconnected.
Every other query a worker takes up ends in `ts_promql_queries_succeeded_total` or
`ts_promql_queries_failed_total`; a refusal for memory on arrival counts as failed too. A failure
is also counted under its reason when it has one of these: `ts_promql_queries_invalid_total`
(the text did not parse, or was refused before evaluation), `_timeout_total`,
`_samples_limit_total` (`ts-promql-max-samples-per-query`), `_series_limit_total`
(`ts-promql-max-response-series` or `ts-promql-max-series-per-selector`), `_reply_limit_total`
(`ts-promql-max-reply-bytes`) and `_overloaded_total` (`ts-promql-max-memory-percent` or
`ts-promql-max-samples-in-flight`). The rest of the failures are errors in the query itself.
Queue wait, parse time and evaluation time are histograms in the `promql` section of
[`TS._DEBUG METRICS`](../commands/ts._debug.md#promql).
`ts_promql_samples_in_flight` is what running queries, and the shard reads
this node serves for other nodes, have charged against `ts-promql-max-samples-in-flight`: their
running totals, which include samples already dropped, not the samples resident now.

A worker keeps each query it parses, keyed by the exact query text, from the second time that
text is seen, and reuses it for later queries with the same text from either command, skipping the regex check, the parse and the
regex compiles the parser does. Only the parsed expression is kept, never data or results:
every query still reads current data with its own time range, database, `HASHTAG` scope and
permissions, and still goes through the optional rewrites, so nothing a write, a deletion or a
configuration change does needs to clear it. Queries that fail to parse are not kept, and a
text seen only once is remembered only as a hash, so one-off queries cost no more than without
the cache and cannot push out the queries that repeat. The cache
is bounded by `ts-promql-query-cache-max-entries` and `ts-promql-query-cache-max-bytes`,
evicting the least recently used queries; lowering either trims it at once, and `0` empties
and disables it. Its size is an estimate of the memory the parsed queries hold, compiled regex
programs included, not an exact figure. `INFO ts_promql` reports it as `ts_promql_query_cache_entries`
and `ts_promql_query_cache_bytes` (and `_bytes_human`), with the counters
`ts_promql_query_cache_hits_total`, `ts_promql_query_cache_misses_total` and
`ts_promql_query_cache_evictions_total`. Text that differs only in spacing is a different entry.

The per-query limits bound each query alone. Three limits bound what all of them take
together, and each refuses rather than waits, since a query that waited mid-evaluation would
hold what it had already loaded: the samples in flight, memory use against `maxmemory`, and
the reply's size. A refusal for load names the limit and starts with
`PromQL query refused while the node is overloaded`; retrying later can succeed.

### Subquery grids

In a range query, a subquery whose windows overlap from one outer step to the next has its
inner expression evaluated once over all of them, into a *subquery grid*, and each outer step
reads its window from that grid instead of evaluating the inner expression again. A grid is
optional work: it never changes a query's answer, and never makes a query fail that would
succeed without it. A subquery is evaluated per step instead, with the same answer and more
work, when:

- its outer step is wider than its range, so the windows leave gaps (never attempted);
- fewer than two outer windows read each step of the grid, so it would save no work (never
  attempted);
- its first few steps hold about a new series per point, as when labels change at every step,
  and fewer than eight windows read each step: each point then costs a series of its own, more
  than sharing it saves;
- its grid would hold more points than `ts-promql-max-samples-per-query`, or than the
  built-in ceiling of 10,000,000 points, whichever is lower;
- the grid's points, with the query's other grids, would take more than half the
  `ts-promql-max-samples-in-flight` room that everything else leaves; or
- evaluating the grid fails with an error that would not end the query.

The two limits are checked while the grid is built, so a grid over either is abandoned after
at most one batch of 64 inner steps past it; the churn check runs after a first batch of 8. A grid's points are not charged to `ts-promql-max-samples-per-query`; they are
reserved against `ts-promql-max-samples-in-flight` while the grid is held, and given back when
it is dropped, at the latest when the query ends. Other queries see that reservation in full;
the query holding it does not, so its own reads are never refused for it. A reservation is
checked only when it is made and cannot know what will be read after it, so a query's grids may
take at most half the room left by other queries and its own reads: the rest stays for work that
must run. Reads that follow can still carry the total past the limit by up to what the query's
grids hold, and other queries are refused meanwhile.

Memory: a grid point takes 20 bytes (a timestamp, a value, and its position among its step's
series, which keeps tied values in the order evaluating each step gives them), plus, per series,
its labels and a few dozen bytes of index. A grid at the 10,000,000-point ceiling is therefore
about 200 MB, and a query holds one grid per distinct subquery, nested ones included, for as
long as it runs. Each counts toward `ts-promql-max-samples-in-flight`, which is what bounds
their sum across queries: at its default of 200,000,000, grids alone could hold about 4 GB,
less whatever the running queries' reads have charged. Lower it, or
`ts-promql-max-samples-per-query`, to bound grid memory more tightly.

`INFO ts_promql` counts grids built as `ts_promql_subquery_grids_built_total` and grids
abandoned as `ts_promql_subquery_grids_declined_total`; a climbing declined count is
subqueries running slower than they could. Each decline is also logged at debug level with
its reason.

## Testing and compatibility

PromQL unit and conformance-style tests live under
[`src/promql/promqltest/`](../../src/promql/promqltest/). The test fixtures cover selectors,
operators, vector matching, aggregations, functions, time modifiers, subqueries, and
limits. Run the PromQL tests with:

```bash
cargo test --features enable-system-alloc -- promql_tests
```

For command-level usage, see [`TS.QUERY`](../commands/ts.query.md) and
[`TS.QUERYRANGE`](../commands/ts.queryrange.md). For label selector syntax shared with
other time-series commands, see [filter syntax](filter-syntax.md).
