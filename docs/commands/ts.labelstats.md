# TS.LABELSTATS

Returns label cardinality statistics about the timeseries data.

## Syntax

```
TS.LABELSTATS [TOTALS | [LABEL <label-name>] [LIMIT <n>]] [HASHTAG <hash_tag,...> | LOCAL] [FILTER selector [selector ...]]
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
  Limits the number of items returned in each top-N section: between `1` and `1000`, and `10` when omitted.
  Higher values may increase runtime.
  Every section is ordered by count, highest first; equal counts are ordered by ascending name,
  and a limit that falls inside a run of equal counts keeps the smallest names. In cluster mode
  the limit is applied after the shards' counts are summed, so the sections are exact; each
  shard therefore sends every label-value pair it counts, whatever the limit, and a
  high-cardinality label costs about one value per series. A `FILTER` narrows what is counted.

- `TOTALS`
  Returns only `totalSeries`, `totalLabels` and `totalLabelValuePairs`, plus `approximate`, without the ranked
  sections. Cannot be combined with `LABEL` or `LIMIT` (`TSDB: TOTALS cannot be combined with LABEL or LIMIT`). Like
  `LABEL` and `LIMIT`, it must precede `FILTER`: a bare `totals` in the filter list selects the metric named `totals`.
  On a standalone server, and with `LOCAL`, all three totals are exact.

  In cluster mode each shard sends its series count, its label names, its exact pair count and a fixed-size
  [CPC sketch](https://datasketches.apache.org/docs/CPC/CpcSketches.html) of its `label=value` pairs, instead of every
  pair with its counts. The sketch is at most about 1.3 KiB however many pairs the shard holds; the label names come
  on top. `totalSeries` and `totalLabels` stay exact. `totalLabelValuePairs` is the merged sketch's estimate, kept
  between the largest shard's exact count and the sum of all shards' counts. Its typical error is about 1 %.
  `approximate` is true when those two bounds differ, that is when pairs could be shared between shards.

  A caller without read access to every key gets `totalSeries` and `approximate` only from `TOTALS` without `FILTER`,
  instead of an error. `totalLabels` and `totalLabelValuePairs` are left out: a caller who can write one key could
  otherwise add a probe label and watch whether the totals grow, and so learn which label names and values exist in
  keys it cannot read. With `FILTER`, `TOTALS` takes the same all-keys gate as the full report. In a cluster, the
  node that receives the command decides between the full totals and the series count, from its own ACL rules. Every
  shard then applies its own rules: when the receiving node grants every key but a shard does not, that shard refuses
  its share of the full totals and the command fails with a permission error. Database (`db=`) rules apply in both
  modes, so a shard that denies the caller the database fails the command even when the receiving node chose the
  series count only.

- `HASHTAG <hash_tag,...>`
  In cluster mode, restricts fan-out to the nodes owning the comma-separated hash tags. It has no effect on standalone
  servers and only selects cluster nodes; it does not filter labels or series keys.

- `LOCAL`
  In cluster mode, reports on the series held by the node that receives the command, without fanning out. Mutually
  exclusive with `HASHTAG`; no effect on standalone servers. `HASHTAG` and `LOCAL` are the only options that may
  follow the `FILTER` list.

- `FILTER <selector> [selector ...]`  
  Restricts the report to the series matching every listed selector. See
  [filter syntax](../topics/filter-syntax.md). The list is variadic and ends only at `HASHTAG`,
  `LOCAL` or the end of the arguments, so `TOTALS`, `LABEL` and `LIMIT` have to precede `FILTER`: after it, `totals`
  is read as a selector for the metric of that name. At least one selector must follow `FILTER`, and the list must contain at least one
  positive matcher — a list of only negative matchers such as `region!=us` is rejected with
  `TSDB: please provide at least one matcher`.

  Labels carried only by non-matching series are excluded entirely: they contribute to neither
  `totalLabels`, `totalLabelValuePairs`, nor any of the top-K sections. When nothing matches,
  every count is zero and every section is empty.

## Notes

- In cluster mode, each shard checks the caller's metadata permissions under the module lock
  (for `TOTALS` without `FILTER`, a caller the receiving node does not grant that access gets
  the series count only; a shard that refuses a caller the receiving node granted fails the command,
  and a shard's database (`db=`) rules apply in both cases),
  then releases it before planning selectors and scanning the postings. Cardinality counts and
  distinct-label totals come from the same scan, which gives the postings lock back between
  batches. A large merge of the shards' counts runs on a background worker of the receiving node.
- On a standalone server, and with `LOCAL`, a large report runs on a background worker in the
  same way. The cutoff is about 8,000 distinct `label=value` pairs in the database, or about
  2,000 with `FILTER`, however few series it matches. A large `LIMIT` lowers it: with
  `LIMIT 1000`, about 480 pairs. Smaller reports run on the main thread, as do all of them inside
  `MULTI`, a script or a module call, or when the workers' queue is full.
- Writes can affect later batches, so a report from a cluster or a background worker is not a
  point-in-time snapshot. Issue the command inside `MULTI` on a standalone server, or with
  `LOCAL`, for one that is.

## Return

A map containing the following fields. Each item of a ranked section is a one-entry map from the
`name` to its `count`, which RESP2 shows as the pair `name`, `count`.

### `totalSeries`

Total number of indexed series.

### `totalLabels`

Number of distinct label names in the index.

### `totalLabelValuePairs`

Number of distinct `label=value` pairs in the index.

### `approximate`

Only with `TOTALS`. True (`1` in RESP2) when `totalLabelValuePairs` is a cluster estimate that the shards' exact
counts could not pin; false on a standalone server, with `LOCAL`, and when only one shard holds matching series.

For a caller without read access to every key on the node that receives the command, unfiltered `TOTALS` reply with
`totalSeries` and `approximate` only. Each shard's database (`db=`) rules still apply, and a shard that denies the
database fails the command.

### `seriesCountByMetricName`

Top-K highest cardinality metrics:

- `name`: the metric name
- `count`: cardinality (series count) having `__name__=<name>`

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

### Totals only

```text
valkey> TS.LABELSTATS TOTALS
1# "totalSeries" => (integer) 1247
2# "totalLabels" => (integer) 8
3# "totalLabelValuePairs" => (integer) 2981
4# "approximate" => (true)
```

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
