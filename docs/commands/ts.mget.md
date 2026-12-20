# TS.MGET

Get the last sample (or latest compacted sample) matching one or more label filters.

## Syntax

```
TS.MGET
    [LATEST]
    [WITHLABELS | SELECTED_LABELS label...]
    [HASHTAG hash_tag,... | LOCAL]
    FILTER selector...
```

## Required Arguments

### FILTER selector...

One or more [series selectors](../topics/filter-syntax.md) to match time series. At least one selector is required.
`FILTER` may be given only once (`TSDB: FILTER specified more than once`); list every selector after it.

**Example:**

```
FILTER sensor_id=12 region=us-west
```

## Optional Arguments

### LATEST

When a matched series is a compaction (the destination of a `TS.CREATERULE` rule), report its latest, still-open
bucket, computed from the source series, instead of its last stored sample. Series that are not compactions are
unaffected.

**Default:** Returns the last stored sample of each series.

### WITHLABELS

Return all label name-value pairs for each matched series.

**Note:** Cannot be used with `SELECTED_LABELS`.

### SELECTED_LABELS label...

Return only the specified label name-value pairs for each matched series. Multiple labels can be specified.

**Example:**
```
SELECTED_LABELS sensor_id region
```

**Note:** Cannot be used with `WITHLABELS`.

### HASHTAG hash_tag,...

In cluster mode, restricts the fan-out to the nodes owning one or more of the comma-separated
hash tags. It only selects cluster nodes: it does not filter series by their labels or key
names, and has no effect on a standalone server.

### LOCAL

In cluster mode, answers from the series held by the node that receives the command, without
fanning out to the other shards. `LOCAL` and `HASHTAG` are mutually exclusive. It has no effect
on a standalone server.

`HASHTAG` and `LOCAL` may also follow the `FILTER` list, which ends at them.

## Return Value

Returns an array where each element represents a matched series:

```
1) 1) "series:key"              # Series key
   2) 1) 1) "label1"            # Labels (if WITHLABELS or SELECTED_LABELS)
         2) "value1"
      2) 1) "label2"
         2) "value2"
   3) 1) (integer) 1609459200000  # Timestamp
      2) "42.5"                    # Value
```

- If no labels are requested, element 2 is empty. A `SELECTED_LABELS` label the series does not have is reported
  with a null value
- If the series has no samples, element 3 is empty
- Series are returned in no guaranteed order
- In RESP3 the reply is a map keyed by series key; each value is `[labels, sample]`, where `labels` is a map of label
  name to value

## Complexity

O(n) where n is the number of time series that match the filter(s).

## Examples

### Get last samples with all labels

```bash
127.0.0.1:6379> TS.MGET WITHLABELS FILTER sensor_id=12
1) 1) "temperature:sensor:12"
   2) 1) 1) "sensor_id"
         2) "12"
      2) 1) "metric_type"
         2) "temperature"
      3) 1) "location"
         2) "warehouse"
   3) 1) (integer) 1609459200000
      2) "23.5"
```

### Get last samples with selected labels

```bash
127.0.0.1:6379> TS.MGET SELECTED_LABELS sensor_id location FILTER metric_type=temperature
1) 1) "temperature:sensor:12"
   2) 1) 1) "sensor_id"
         2) "12"
      2) 1) "location"
         2) "warehouse"
   3) 1) (integer) 1609459200000
      2) "23.5"
2) 1) "temperature:sensor:13"
   2) 1) 1) "sensor_id"
         2) "13"
      2) 1) "location"
         2) "office"
   3) 1) (integer) 1609459201000
      2) "21.8"
```

### Get latest compacted samples

```bash
127.0.0.1:6379> TS.MGET LATEST FILTER metric_type=temperature region=us-west
1) 1) "temperature:sensor:west:1"
   2) (empty array)
   3) 1) (integer) 1609459200000
      2) "23.5"
```

### Multiple filter selectors

```bash
127.0.0.1:6379> TS.MGET FILTER sensor_id=12 region=us-west
1) 1) "temperature:sensor:12"
   2) (empty array)
   3) 1) (integer) 1609459200000
      2) "23.5"
```

## Notes

- All filter selectors must match for a series to be included (logical AND)
- Label names and values are **case-sensitive**; command keywords are case-insensitive
- Returns only series that exist and match the filters
- For clustered deployments, the command fans out to all shards automatically, unless `HASHTAG` or `LOCAL` narrows it
- On a standalone server, a large read runs on a bounded pool of background workers, so other clients are served
  while it runs. A read is large when its matching series, times two plus the labels it replies per series, exceed
  1,024: more than 512 series without labels, 256 with two `SELECTED_LABELS`, or 85 with `WITHLABELS` (counted as ten
  labels). Filters other than `=` and `!=` on non-empty values are sized by the number of series in the database
- A background read is not a snapshot: it can observe changes made while it runs. The series it visits are fixed when it
  is planned, and a series renamed meanwhile to a key already read makes that key appear twice. Inside `MULTI` or a
  script the read runs on the main thread and reflects a single instant. A read that finds the workers' queue full also
  runs on the main thread; it is not refused
- `LATEST` matters when the filter matches compaction series: without it, a compaction reports its last closed
  bucket rather than the bucket still being filled

## See Also

- [TS.GET](ts.get.md) - Get the last sample from a single series
- [TS.MRANGE](ts.mrange.md) - Query multiple series over a time range
- [Filter syntax](../topics/filter-syntax.md) - Label filter syntax