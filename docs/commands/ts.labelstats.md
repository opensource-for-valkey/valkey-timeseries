# TS.LABELSTATS

Returns label cardinality statistics about the timeseries data.

## Syntax

```
TS.LABELSTATS [LABEL <label-name>] [LIMIT <n>] [HASHTAG <hash_tag,...> | LOCAL] [FILTER selector [selector ...]]
```

## Description

`TS.LABELSTATS` provides insights into the cardinality and label distribution
of the time-series data stored in the database.

It returns the following statistics:

- Total number of indexed series
- Number of distinct labels and label=value pairs in the index
- Top-K cardinalities for:
  - a specific label’s values (optional `LABEL`)
  - labels by usage
  - label=value pairs by usage

With `FILTER`, every one of those statistics is computed over the matching series alone
instead of over the whole index.

## Optional Arguments

- `LABEL <label-name>`  
  When provided, `TS.LABELSTATS` also returns the top-`LIMIT` values for this label, sorted by series count (
  cardinality), in a `seriesCountByFocusLabelValue` section. Without `LABEL` that section is
  absent from the reply.  
  Example: `LABEL region` returns the most common `region` values.

- `LIMIT <n>`  
  Limits the number of items returned in each top-N section. Higher values may increase runtime.
  Every section is ordered by count, highest first; equal counts are ordered by ascending name,
  and a limit that falls inside a run of equal counts keeps the smallest names. In cluster mode
  the limit is applied after the shards' counts are summed, so the sections are exact; each
  shard therefore sends every label-value pair it counts, whatever the limit, and a
  high-cardinality label costs about one value per series. A `FILTER` narrows what is counted.

- `HASHTAG <hash_tag,...>`
  In cluster mode, restricts fan-out to the nodes owning the comma-separated hash tags. It has no effect on standalone
  servers and only selects cluster nodes; it does not filter labels or series keys.

- `LOCAL`
  In cluster mode, reports on the series held by the node that receives the command, without fanning out. Mutually
  exclusive with `HASHTAG`; no effect on standalone servers. `HASHTAG` and `LOCAL` are the only options that may follow
  the `FILTER` list.

- `FILTER <selector> [selector ...]`  
  Restricts the report to the series matching every listed selector. See
  [filter syntax](../topics/filter-syntax.md). Because the list is variadic it consumes the rest
  of the argument list, so `FILTER` must be the last option given; `LABEL` and `LIMIT` have to
  precede it. At least one selector must follow `FILTER`, and the list must contain at least one
  positive matcher — a list of only negative matchers such as `region!=us` is rejected with
  `TSDB: please provide at least one matcher`.

  Labels carried only by non-matching series are excluded entirely: they contribute to neither
  `totalLabels`, `totalLabelValuePairs`, nor any of the top-K sections. When nothing matches,
  every count is zero and every section is empty.

## Notes

- In cluster mode, each shard checks the caller's metadata permissions under the module lock,
  then releases it before planning selectors and scanning the postings. Cardinality counts and
  distinct-label totals come from the same scan, which gives the postings lock back between
  batches.
- Writes can affect later batches, so a cluster report is not a point-in-time snapshot of a
  shard. A standalone report retains the module lock for the whole read.

## Return

A map containing the following fields.

### `totalSeries`

Total number of indexed series.

### `totalLabels`

Number of distinct label names in the index.

### `totalLabelValuePairs`

Number of distinct `label=value` pairs in the index.

### `seriesCountByMetricName`

Top-K highest cardinality metrics:

- `name`: the metric name
- `count`: cardinality (series count) having `LABEL=<name>`

- This answers "which metrics have the most series?"

### `labelValueCountByLabelName`

Top-K label names by total usage, each item containing:

- `name`: label name
- `count`: sum of cardinalities across that label’s `label=value` postings

This answers "which labels appear most across series?"

### `seriesCountByFocusLabelValue`

Present only when `LABEL` is given. Top-K values of that label, each item containing:

- `name`: the label value
- `count`: number of series carrying that value

Empty when no series carries the label. `LABEL ""` is still a request for this section, and
focuses on the metric name (`__name__`).

### `seriesCountByLabelValuePair`

Top-N label=value pairs by series count, each item containing:

- `name`: `label=value`
- `count`: number of series having that exact label=value

This answers "which exact label=value pairs are most common?"


## Examples

### Basic usage

```text
TS.LABELSTATS
```

```aiignore
valkey> TS.LABELSTATS LABEL http_requests LIMIT 10
 1) totalSeries
 2) (integer) 1247
 3) totalLabels
 4) (integer) 8
 5) totalLabelValuePairs
 6) (integer) 156
 7) seriesCountByMetricName
 8)  1) 1) "api_latency"
        2) (integer) 523
     2) 1) "api_errors"
        2) (integer) 312
     3) 1) "cpu_usage"
        2) (integer) 289
     4) 1) "memory_usage"
        2) (integer) 123
 9) labelValueCountByLabelName
10)  1) 1) "__name__"
        2) (integer) 1247
     2) 1) "instance"
        2) (integer) 1247
     3) 1) "status"
        2) (integer) 1247
     4) 1) "method"
        2) (integer) 1247
     5) 1) "endpoint"
        2) (integer) 1089
     6) 1) "region"
        2) (integer) 892
     7) 1) "service"
        2) (integer) 456
     8) 1) "env"
        2) (integer) 312
11) seriesCountByFocusLabelValue
12) (empty array)
13) seriesCountByLabelValuePair
14)  1) 1) "status=200"
        2) (integer) 856
     2) 1) "method=GET"
        2) (integer) 789
     3) 1) "__name__=api_latency"
        2) (integer) 523
     4) 1) "method=POST"
        2) (integer) 458
     5) 1) "service=api"
        2) (integer) 456
     6) 1) "region=us-east-1"
        2) (integer) 431
     7) 1) "__name__=api_errors"
        2) (integer) 312
     8) 1) "env=prod"
        2) (integer) 312
     9) 1) "__name__=cpu_usage"
        2) (integer) 289
    10) 1) "region=eu-west-1"
        2) (integer) 289
```

Use this to inspect overall index health and growth trends (series count, label counts).

Note the shape of the reply here. `seriesCountByFocusLabelValue` is empty because no series in
this database carries a label *named* `http_requests` — it is a metric name, and metric names are
reported under `seriesCountByMetricName` (or by focusing on the `__name__` label). See
[Top values for a specific label](#top-values-for-a-specific-label) for a focus label that
resolves. The other sections stop short of `LIMIT 10` only where fewer items exist: there are 4
metric names and 8 label names in total, but 156 label=value pairs, so only that last section is
actually truncated.

### Top values for a specific label

```text
TS.LABELSTATS LABEL region LIMIT 10
```

Returns the 10 most common `region` values and their series counts, plus the global sections.

### Small limit for quick inspection

```text
TS.LABELSTATS LIMIT 5
```

Useful in production when you want a quick snapshot with minimal overhead.

### Restricting the report to a subset of series

```text
TS.LABELSTATS LABEL status LIMIT 5 FILTER region=us-east-1
```

Reports the same sections, but counting only the series labelled `region=us-east-1`. Selectors
are AND-ed, so several can be combined:

```text
TS.LABELSTATS FILTER region=us-east-1 env=prod
```

This answers "which labels drive cardinality inside this slice of the index?" — for example,
narrowing to a single tenant or metric family before hunting for a high-cardinality label.

### Complexity

Roughly proportional to the number of postings entries (label=value pairs).  
Using a larger `LIMIT` does not change the full scan cost, but increases output and heap operations for top-N tracking.
