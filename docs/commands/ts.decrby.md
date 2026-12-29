# TS.DECRBY

Decrement the value of the latest sample in a time series, or create a new
series when the key does not exist.

## Syntax

```
TS.DECRBY key value
  [TIMESTAMP timestamp]
  [RETENTION duration]
  [DUPLICATE_POLICY policy]
  [ENCODING <CHIMP|GORILLA|PCO|ALP|UNCOMPRESSED|COMPRESSED>]
  [CHUNK_SIZE chunkSize]
  [IGNORE ignoreMaxTimediff ignoreMaxValDiff]
  [SIGNIFICANT_DIGITS significantDigits | DECIMAL_DIGITS <decimalDigits|none>]
  [METRIC metric | LABELS labelName labelValue ...]
```

## Required arguments

| Argument | Description |
| --- | --- |
| `key` | Key name for the time series. |
| `value` | Numeric decrement to apply to the latest sample. Negative values increment it. |

## Optional arguments

| Argument | Description | Default |
| --- | --- | --- |
| `TIMESTAMP timestamp` | Timestamp in milliseconds, or `*` for the current server time. | Current server time |
| `RETENTION duration` | Retention period in milliseconds. Duration expressions such as `1d` are also accepted. | Module configuration |
| `DUPLICATE_POLICY policy` | Policy used when creating the series: `BLOCK`, `FIRST`, `LAST`, `MIN`, `MAX`, or `SUM`. | `BLOCK` |
| `ENCODING <CHIMP\|GORILLA\|PCO\|ALP\|UNCOMPRESSED\|COMPRESSED>` | Storage encoding for a newly created series. `COMPRESSED` is an alias for `CHIMP`; see [`TS.CREATE`](ts.create.md). | Module configuration (`CHIMP`) |
| `CHUNK_SIZE chunkSize` | Chunk size in bytes for a newly created series. | `4096` |
| `METRIC metric` | Prometheus-style metric name for a newly created series. |—|
| `LABELS labelName labelValue ...` | Label name-value pairs for a newly created series. Names must not contain `=`; names and values must not contain a NUL byte. Must be the last option: every argument after it is a label name or value. |—|
| `IGNORE ignoreMaxTimediff ignoreMaxValDiff` | Ignore the update when it is within both the time and value thresholds. | No filtering |
| `SIGNIFICANT_DIGITS significantDigits` | Round values to 1–16 significant digits. | No rounding |
| `DECIMAL_DIGITS decimalDigits` | Round values to 0–16 decimal places. `0` rounds to whole numbers; `none` turns rounding off. | No rounding |

`SIGNIFICANT_DIGITS` and `DECIMAL_DIGITS` are mutually exclusive. Creation
options are used only when `TS.DECRBY` auto-creates the series; they do not
alter an existing series.

## Return value

Returns the timestamp of the sample affected by the decrement as an integer.

## Behavior

- If the key does not exist, `TS.DECRBY` creates the series and stores the negative of `value` as its first sample.
- If the key exists, the decrement is subtracted from its latest sample.
- An explicit timestamp must be equal to or greater than the latest timestamp. A timestamp equal to the latest sample updates that sample in place; a later timestamp appends a new sample with the decremented value.
- `TIMESTAMP *` and an omitted `TIMESTAMP` both use the server time at which the call runs, also inside a transaction or script. Calls that run in the same millisecond update one sample; otherwise each call appends its own. To update the latest sample in place, pass its timestamp.
- A decrement cannot be applied when the latest sample is `NaN`; `NaN` is also invalid as the decrement value.
- Retention and compaction rules are applied after a successful update.
- Keyspace notifications use the `ts.decrby` event.

## Examples

### Basic decrement

Create a series and subtract a value:

```
TS.DECRBY inventory 10
```

Decrement the latest value again:

```
TS.DECRBY inventory 5
```

If the initial value was `100`, the latest sample now has a value of `85`.

### Decrement at an explicit timestamp

```
TS.DECRBY counter 25 TIMESTAMP 1609459200000
TS.DECRBY counter 5 TIMESTAMP 1609459201000
```

The command returns the timestamp used for the updated or appended sample.

### Create a series with options

```
TS.DECRBY temperature:room1 1.5 RETENTION 86400000 LABELS sensor_id 1 location living_room
```

### Apply rounding

```
TS.DECRBY measurement 1.23456 DECIMAL_DIGITS 2
```

## Errors

- `ERR wrong number of arguments` — A required argument is missing.
- `TSDB: invalid increase/decrease value` — The decrement is not a valid number or is `NaN`.
- `TSDB: invalid timestamp` — The timestamp cannot be parsed.
- `TSDB: invalid timestamp, must be a nonnegative integer` — The timestamp is negative.
- `TSDB: missing timestamp value` — `TIMESTAMP` is the last argument.
- `TSDB: timestamp must be equal to or higher than the maximum existing timestamp` — The timestamp, or the current server time when none is given, is older than the latest sample.
- `TSDB: cannot increment/decrement NaN value` — The latest sample is `NaN`.
- `WRONGTYPE` — The key exists but is not a time series.

## Complexity

O(1) amortized time.

## ACL categories

`@write`, `@timeseries`
