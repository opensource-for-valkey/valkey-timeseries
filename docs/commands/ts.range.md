# TS.RANGE

Query a time series for raw samples or aggregated data over a specified time range.

### Syntax

```bash
TS.RANGE key fromTimestamp toTimestamp
  [LATEST]
  [FILTER_BY_TS timestamp ...]
  [FILTER_BY_VALUE min max]
  [COUNT count]
  [[ALIGN align] AGGREGATION aggregatorop value[,aggregatorop value...] bucketDuration [BUCKETTIMESTAMP bt] [EMPTY]]
```

---

## Required Arguments

<details open><summary><code>key</code></summary>
the time series key to query.
</details>
<details open><summary><code>fromTimestamp</code></summary>
the start of the time range to query, inclusive. Accepts:
- Numeric timestamp in milliseconds
- `-` for the earliest timestamp in the series
- `*` for the current time
- An offset from the current time: a sign and a duration, e.g. `-2h` for two hours ago
</details>
<details open><summary><code>toTimestamp</code></summary>
the end of the time range to query, inclusive. Accepts:
  - Numeric timestamp in milliseconds
  - `+` for the latest timestamp in the series
  - `*` for the current time
  - An offset from `fromTimestamp`, not from the current time: a sign and a duration, e.g. `+30m`
    for 30 minutes after the start. `-6h +3h` is the three hours that began six hours ago. A
    negative offset ends before the start, so the range is empty. After `-` the offset counts from timestamp 0, not from the first sample, so `- +1h` is the first hour of 1970.
</details>

## Optional Arguments

<details open><summary><code>LATEST</code></summary>
When querying a compaction, return the latest bucket value even if the bucket is not yet closed. This is in addition to the regular range results. On a series that is not a compaction destination, `LATEST` has no effect.
</details>
<details open><summary><code>FILTER_BY_TS timestamp ...</code></summary>
Include only samples at the specified timestamp(s). Multiple timestamps can be provided, up to 128. Each is an absolute
timestamp (milliseconds, `*`, or RFC3339); the relative offsets accepted by `fromTimestamp`/`toTimestamp` are not. Applied before aggregation.
</details>
<details open><summary><code>FILTER_BY_VALUE min max</code></summary>
Include only samples with values in `[min, max]`. Both bounds are inclusive. Applied before aggregation.
</details>
<details open><summary><code>COUNT count</code></summary>
Limit output to the first `count` samples or buckets. When used with aggregation, limits bucket
count (not samples per bucket). `count` must be a positive integer.
</details>
<details open><summary><code>AGGREGATION aggregatorop value[,aggregatorop value...] bucketDuration</code></summary>
Aggregate raw samples into fixed-size time buckets. See [Aggregators](#supported-aggregators) for supported aggregation functions.

`aggregator` may be a comma-separated list of up to 16 distinct aggregators (e.g. `avg,max,count`).
All aggregators share the bucket parameters (`bucketDuration`, `ALIGN`, `BUCKETTIMESTAMP`, `EMPTY`).
Each bucket then produces one row containing the bucket timestamp followed by one value per
aggregator, in the order specified. With a single aggregator the output shape is unchanged
(`[timestamp, value]`).

A [filtered aggregator](#filtered-aggregators) (`countif`, `sumif`, `all`, `any`, `none`, `share`)
**requires** an inline condition — `aggregatorop value`, e.g. `countif>5` — with no separator
since `aggregator` and its condition form a single argument token; omitting it is an error. `count`
and `sum` optionally accept the same inline form to filter which samples they count/sum. Any other
aggregator (`avg`, `max`, ...) does not accept a condition at all; attaching one is an error.
Different elements in the same list can use different conditions, e.g. `AGGREGATION
countif>5,sumif<=2,avg 60000` counts samples over 5, sums samples at or under 2, and averages
everything — three independent conditions in a single clause.
</details>
<details open><summary><code>ALIGN align</code></summary> 
Control bucket alignment:
  - `start` (or `-`) — Align buckets to range start; requires an explicit `fromTimestamp` (not `-`)
  - `end` (or `+`) — Align buckets to range end; requires an explicit `toTimestamp` (not `+`)
  - Numeric timestamp — Align all buckets to a specific timestamp
  - If omitted, buckets are aligned to timestamp `0`.

`ALIGN` may also follow the bucket duration, alongside `BUCKETTIMESTAMP` and `EMPTY`.
</details>
<details open><summary><code>BUCKETTIMESTAMP bt</code></summary>
(Optional) Which timestamp to return for each bucket:

- `start` or `-` (default) — Bucket start time
- `end` or `+` — Bucket end time
- `mid` or `~` — Bucket midpoint

</details>
### Aggregation

- **`AGGREGATION aggregator[op value][,aggregator[op value]...] bucketDuration`** — Aggregate raw samples into fixed-size time buckets
  - **`aggregator`** — Aggregation function(s) to apply (see [Aggregators](#supported-aggregators)); a
    comma-separated list produces one output column per aggregator, in the order specified
  - **`op value`** — Inline comparison condition for a filtered aggregator, e.g. `countif>5`.
    `op` is one of `>`, `<`, `>=`, `<=`, `==`, `!=`; `value` is the number to compare against.
    Only samples satisfying the condition are included in that aggregator's computation.
  - **`bucketDuration`** — Bucket size in milliseconds, or a duration string such as `5m` (must be positive)
---

## Supported Aggregators

### Simple Aggregators

| Aggregator | Description                    | Empty Bucket Value |
|------------|--------------------------------|--------------------|
| `avg`      | Arithmetic mean                | `NaN`              |
| `sum`      | Sum of all values              | `0`                |
| `count`    | Number of non-NaN samples      | `0`                |
| `countall` | Number of samples, NaN included | `0`               |
| `countnan` | Number of NaN samples          | `0`                |
| `min`      | Minimum value                  | `NaN`              |
| `max`      | Maximum value                  | `NaN`              |
| `range`    | Difference between max and min | `NaN`              |
| `first`    | Earliest sample value          | `NaN`              |
| `last`     | Latest sample value            | Value of the previous non-empty bucket |
| `twa`      | Time-weighted mean of interpolated samples | See below |

### Time-weighted average

`twa` joins real samples with straight lines, clips those lines to the bucket
and query interval, and divides their area by the time they cover. Neighbors
outside the query may contribute; `FILTER_BY_TS` and `FILTER_BY_VALUE` apply to
those neighbors too. A zero-duration interval returns its interpolated or actual
sample value.

To find its neighbors, `twa` reads past NaNs and samples that `FILTER_BY_VALUE`
rejects, up to the series' edge. An empty bucket reads up to two real samples on
each side. So a short window or an empty bucket next to a long run of NaNs or
rejected samples reads that run. With `FILTER_BY_TS`, `twa` reads only the listed
timestamps.

NaNs inside a populated bucket are skipped. A NaN that arrives from a preceding
NaN-only bucket, or the raw NaN that closes the bucket, stops interpolation on
that side. These rules follow time order in both directions: `TS.REVRANGE`
returns the `TS.RANGE` rows newest first, with the same values (DIV-0073).

With `EMPTY`, gap buckets use the nearest real samples independently of that
carry. Two sides interpolate. At a series edge, two real samples establish a
constant extension of half their spacing, rounded down; a bucket overlapping
that extension reports the edge value. Without enough support it reports NaN.
NaN-only buckets use this same calculation when another column, such as
`countnan`, causes their row to be emitted.

### Statistical Aggregators

| Aggregator | Description                   | Empty Bucket Value     |
|------------|-------------------------------|------------------------|
| `std.p`    | Population standard deviation | `NaN`                  |
| `std.s`    | Sample standard deviation     | `NaN` (if < 2 samples) |
| `var.p`    | Population variance           | `NaN`                  |
| `var.s`    | Sample variance               | `NaN` (if < 2 samples) |

### Counter/Rate Aggregators

| Aggregator | Description                                      | Notes                                                                 |
|------------|--------------------------------------------------|-----------------------------------------------------------------------|
| `increase` | Total increase for monotonic counters            | Handles resets                                                        |
| `rate`     | Rate of change per second over the bucket window | `increase` divided by the bucket duration in seconds                  |
| `irate`    | Instantaneous rate from the bucket's last sample and the one before it, which may be in an earlier bucket | `NaN` when there is no earlier sample, the time delta is not positive, or the counter reset |

The last sample of each bucket is the starting point of the next, across empty buckets too, so the delta between
two buckets counts in the later one and the per-bucket `increase` values add up to the counter's whole increase. A
drop in value is a counter reset and adds nothing. The first bucket in the queried range has no earlier sample: when it
holds only one sample, all three report `NaN`. Compaction rules (`TS.CREATERULE`) carry the same way.

### Filtered Aggregators

> These require an inline `op value` condition, e.g. `countif>5`; omitting it is an error.

| Aggregator | Description                                           | Empty Bucket Value |
|------------|-------------------------------------------------------|--------------------|
| `countif`  | Count of samples matching condition                   | `0`                |
| `sumif`    | Sum of samples matching condition                     | `0`                |
| `share`    | Fraction of samples matching condition (`[0.0, 1.0]`) | `NaN`              |
| `all`      | `1.0` if all samples match, `0.0` otherwise           | `NaN`              |
| `any`      | `1.0` if any sample matches, `0.0` otherwise          | `NaN`              |
| `none`     | `1.0` if no samples match, `0.0` otherwise            | `NaN`              |

`NaN` samples never match a condition and are not counted: `share!=5` over `[NaN, 10, NaN, 20]` is
`1.0`, not `0.5`, and a bucket holding only `NaN` gives these aggregators no value.

`count` and `sum` also accept an *optional* inline condition (`count>5`, `sum<=2`) to count or
sum only matching samples; without one they operate over every sample in the bucket as usual.

---

## Return Value

**Without aggregation:**  
Array of `[timestamp, value]` pairs

**With aggregation:**  
Array of `[bucketTimestamp, aggregatedValue]` pairs; with a list of aggregators, each row is
`[bucketTimestamp, value1, value2, ...]`, one value per aggregator in the order specified

---

## Examples

### Basic Query

Get all samples in a time range:

```
TS.RANGE temperature 1609459200000 1609545600000
```

### Latest Open Bucket

On a compaction series, return every stored bucket plus the still-open latest bucket:

```
TS.RANGE temperature:hourly - + LATEST
```

### Value Filtering

Get samples where value is between 20 and 30:

```
TS.RANGE temperature 1609459200000 1609545600000 FILTER_BY_VALUE 20 30
```

### Specific Timestamps

Get samples at exact timestamps:

```
TS.RANGE sensor:001 - + FILTER_BY_TS 1609459200000 1609459260000 1609459320000
```

### Hourly Average

Compute average per hour:

```
TS.RANGE requests 1609459200000 1609545600000 AGGREGATION avg 3600000
```

### Multiple Aggregations in One Pass

Compute the average, maximum, and sample count per minute in a single scan. Each returned row is
`[bucketTimestamp, avg, max, count]`, with values in the order the aggregators were specified:

```
TS.RANGE temp:tlv - + AGGREGATION avg,max,count 60000
1) 1) (integer) 1652419200000
   2) (double) 22.4
   3) (double) 31.0
   4) (double) 12
2) ...
```

### 5-Minute Sums with Empty Buckets

```
TS.RANGE bytes 1609459200000 1609470000000 
  ALIGN start 
  AGGREGATION sum 300000 
  BUCKETTIMESTAMP mid 
  EMPTY
```

### Limited Results

Get first 100 aggregated buckets:

```
TS.RANGE metrics 1609459200000 1609545600000 
  AGGREGATION avg 60000 
  COUNT 100
```

### Conditional Aggregation

Count samples over 90 and sum samples at or under 10, per hour, in one scan:

```
TS.RANGE cpu:utilization 1609459200000 1609545600000 AGGREGATION countif>90,sumif<=10 3600000
```

---

## Behavior Notes

- **Timestamp Inclusivity:** Both `fromTimestamp` and `toTimestamp` are inclusive
- **Empty Buckets:** Omitted by default; use `EMPTY` to include them. The buckets reported are
  those the query window and the series' own data extent have in common, so an empty bucket
  appears wherever data exists on both sides of it — including past the last sample inside the
  window, when the series continues beyond it — and no bucket is reported before the series'
  first sample or after its last, however wide the window is. `FILTER_BY_TS`/`FILTER_BY_VALUE`
  narrow that extent to the samples they keep.
- **Filtered Aggregators:** Condition filters are applied within each bucket after timestamp/value filters
- **Reverse Queries:** `TS.REVRANGE` returns the same buckets newest first; `first`/`last` keep
  their chronological meaning
- **Bucket Boundaries:** Computed based on alignment and `bucketDuration`
- **Special Values:** Use `-inf`/`+inf` for unbounded value ranges

---

## Common Errors

- **Wrong arity** — Missing required arguments
- **TSDB: Unknown aggregation type** — Unrecognized aggregator name
- **TSDB: missing condition for aggregator** — A filtered aggregator (`countif`, `sumif`, `all`, `any`, `none`, `share`) was given without an inline `(op value)` condition
- **TSDB: aggregation type does not support a filter condition** — An inline condition was attached to an aggregator that doesn't accept one (anything but `countif`, `sumif`, `all`, `any`, `none`, `share`, `count`, `sum`)
- **TSDB: duplicate aggregation '...'** / **TSDB: too many aggregations (max 16)** — The aggregator list repeats an aggregator or names more than 16
- **TSDB: unknown BUCKETTIMESTAMP parameter** — Invalid bucket timestamp option
- **TSDB: unknown ALIGN parameter** — Invalid alignment parameter
- **TSDB: ALIGN parameter can only be used with AGGREGATION** — `ALIGN` not followed by `AGGREGATION`
- **TSDB: start alignment can only be used with explicit start timestamp** (and the `end` counterpart) — `ALIGN start` with `-`, or `ALIGN end` with `+`
- **TSDB: bucketDuration must be greater than zero** — Zero or negative bucket duration
- **TSDB: Couldn't parse AGGREGATION** — Missing or unparseable aggregator list or bucket duration
- **TSDB: Invalid COUNT value** — `COUNT` below 1
- **TSDB: the key does not exist** — The key is missing

---

## See Also

- `TS.REVRANGE` — Same query in reverse order
- `TS.MRANGE` — Query multiple time series at once
- `TS.GET` — Get the latest sample only
- `TS.ADD` — Add samples to a time series

