# TS.ALTER

Update the configuration and labels of an existing time series. `TS.ALTER`
does not create a series and does not change its storage encoding.

## Syntax

```
TS.ALTER key
  [RETENTION duration]
  [CHUNK_SIZE chunkSize]
  [DUPLICATE_POLICY policy]
  [IGNORE ignoreMaxTimediff ignoreMaxValDiff]
  [SIGNIFICANT_DIGITS significantDigits | DECIMAL_DIGITS <decimalDigits|none>]
  [METRIC metric | LABELS labelName labelValue ...]
```

## Arguments

- `key` — Existing time-series key to alter.
- `RETENTION duration` — Retention period in milliseconds. Duration expressions such as `1d` are also accepted; `0` disables retention.
- `CHUNK_SIZE chunkSize` — Chunk size in bytes for future storage allocation.
- `DUPLICATE_POLICY policy` — Policy for duplicate timestamps: `BLOCK`, `FIRST`, `LAST`, `MIN`, `MAX`, or `SUM`.
- `METRIC metric` — Replace the series labels with the labels parsed from a Prometheus-style metric name.
- `LABELS labelName labelValue ...` — Replace the complete label set. Provide no pairs to clear all labels.
  `LABELS` must be the last option: every argument after it is a label name or value.
  A label name must not contain `=`, and neither a name nor a value may contain a NUL byte (see [`TS.CREATE`](ts.create.md)); a rejected list leaves the labels unchanged.
- `IGNORE ignoreMaxTimediff ignoreMaxValDiff` — Ignore incoming samples within both the time and value thresholds. Applies only when the duplicate policy is `LAST`.
- `SIGNIFICANT_DIGITS significantDigits` — Round values to 1–16 significant digits.
- `DECIMAL_DIGITS decimalDigits` — Round values to 0–16 decimal places. `0` rounds to whole numbers.
  `DECIMAL_DIGITS none` switches rounding off (and is a no-op on a series without rounding).

`SIGNIFICANT_DIGITS` and `DECIMAL_DIGITS` are mutually exclusive. Options
not included in the command remain unchanged. `ON_DUPLICATE` and
`DEDUPE_INTERVAL` are not supported by `TS.ALTER`.

`ENCODING` (or a bare `COMPRESSED` / `UNCOMPRESSED`) is accepted and its value
checked as for [`TS.CREATE`](ts.create.md), but it has no effect: a series
keeps the encoding it was created with. RedisTimeSeries behaves the same way.

Changing `RETENTION` applies the new retention window immediately to existing
samples. Widening the window, or setting it to `0`, does not bring back samples
that had already expired: the series keeps exactly the samples it reported
before the change, and only samples added afterwards fill the wider window.
Changing labels updates the label index. Existing samples are not otherwise
modified.

## Return value

Returns `OK` on success.

## Errors

- `ERR wrong number of arguments` — The key is missing.
- A key-does-not-exist error — The key does not exist.
- `WRONGTYPE` — The key exists but is not a time series.
- `TSDB: Couldn't parse RETENTION` — The retention duration cannot be parsed.
- A chunk-size or rounding error — An option value is outside its valid range.
- `TSDB: Unknown DUPLICATE_POLICY` — The duplicate policy is unknown.
- A label parsing error — Labels or a metric name are malformed.
- `TSDB: error trimming expired samples` — `RETENTION` was widened or set to `0`, but the expired samples stored under the old window could not be removed because a chunk no longer decodes. Nothing is altered.

## Complexity

O(1), excluding label-index maintenance when labels are changed and the
retention trim that runs when `RETENTION` changes. That trim drops whole
expired chunks and then rewrites the boundary chunk, so it is O(C + S), where
C is the number of expired chunks and S is the number of samples in the first
surviving chunk.

## ACL categories

`@write`, `@timeseries`

## Examples

Change retention and duplicate policy:

```
TS.ALTER temperature RETENTION 7d DUPLICATE_POLICY LAST
```

Replace the labels:

```
TS.ALTER temperature LABELS sensor room1 location kitchen
```

Clear all labels and configure ignore thresholds:

```
TS.ALTER temperature IGNORE 5000 0.1 LABELS
```
