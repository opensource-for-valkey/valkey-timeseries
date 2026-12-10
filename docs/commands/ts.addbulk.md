
# TS.ADDBULK

Ingest time-series samples from a JSON payload into a series.

### Syntax

```
TS.ADDBULK key data 
  [RETENTION duration] 
  [DUPLICATE_POLICY policy] 
  [ON_DUPLICATE policy_ovr] 
  [ENCODING CHIMP|GORILLA|UNCOMPRESSED|COMPRESSED] 
  [CHUNK_SIZE chunkSize] 
  [IGNORE ignoreMaxTimediff ignoreMaxValDiff] 
  [SIGNIFICANT_DIGITS significantDigits | DECIMAL_DIGITS <decimalDigits|none>]
  [METRIC metric | LABELS labelName labelValue ...] 
```

### Required arguments

<details>

  <summary><code>key</code>

key name for the time series.
  </summary>

</details>

<details>

<summary><code>data</code>

JSON payload containing sample data. Must be a single JSON object with `values` and `timestamps` arrays. Up to 1000
samples
can be ingested per command.
</summary>

</details>

### Optional arguments

<summary><code>RETENTION duration</code>

Maximum retention period in milliseconds. Samples older than this are automatically deleted. `0` means infinite
retention. Default: module configuration.
</summary>

<summary><code>DUPLICATE_POLICY policy</code>

Policy for handling duplicate timestamps:

- `BLOCK` - Refuse the duplicate (default when no policy is set, unless `ts-duplicate-policy` says otherwise)
- `FIRST` - Keep first occurrence
- `LAST` - Keep last occurrence
- `MIN` - Keep minimum value
- `MAX` - Keep maximum value
- `SUM` - Sum all values

</summary>

<summary><code>ON_DUPLICATE policy_ovr</code>

Override the duplicate policy for this command invocation only. Does not modify the series' configured policy.

</summary>

<summary><code>ENCODING CHIMP|GORILLA|UNCOMPRESSED|COMPRESSED</code>

Storage encoding:

- `CHIMP` - Chimp compression (default, unless `ts-encoding` says otherwise)
- `GORILLA` - Gorilla compression
- `UNCOMPRESSED` - Raw storage
- `COMPRESSED` - An alias for `CHIMP`

Also accepts `CHIMP`, `GORILLA`, `PCO` and `ALP`; see [`TS.CREATE`](ts.create.md).

</summary>

<summary><code>CHUNK_SIZE chunkSize</code>

Maximum size in bytes for each chunk: a multiple of 8 between 48 and 1048576. Actual memory usage may exceed this
slightly. Default: 4096 (`ts-chunk-size-bytes`).

</summary>

<summary><code>METRIC metric** | **LABELS labelName labelValue ...</code>

Series metadata for filtering and queries:

- `METRIC` - A prometheus style metric specification (e.g. http_errors_total{service="auth",region="us-east"})
- `LABELS` - Explicit label name-value pairs; names must not contain `=`, and names and values must not contain a NUL
  byte. `LABELS` must be the last option: every argument after it is a label name or value

</summary>

<summary><code>IGNORE ignoreMaxTimediff ignoreMaxValDiff</code>

Filtering thresholds for incoming samples:

- `ignoreMaxTimediff` - Maximum time difference (ms) from last sample
- `ignoreMaxValDiff` - Maximum absolute value difference from last sample

A sample within both thresholds of the latest sample is dropped. Applies only when the duplicate policy is `LAST`.

</summary>

<summary><code>SIGNIFICANT_DIGITS significantDigits | DECIMAL_DIGITS <decimalDigits|none></code>

Value precision control (mutually exclusive):

- `SIGNIFICANT_DIGITS` - Number of significant digits (1-16). Zero is rejected — "zero
  significant digits" is not a quantity. 16 is accepted but rounds nothing, being at the edge
  of a 64-bit float's precision; 15 is the largest effective value.
- `DECIMAL_DIGITS` - Number of decimal places (0-16). `0` rounds to whole numbers; omit the
  argument for no rounding, or pass `none` to switch off a rounding default configured through
  `ts-decimal-digits` / `ts-significant-digits`.

</summary>

### JSON payload format

The `data` argument expects a JSON object with the following structure:

```json
{
  "values": [
    1.0,
    2.0,
    3.0
  ],
  "timestamps": [
    1620000000000,
    1620000001000,
    1620000002000
  ]
}
```

**Required fields:**

- `values` - Array of numeric values (parsed as floats)
- `timestamps` - Array of timestamps in milliseconds: non-negative integers up to
  `9223372036854775807` (`i64::MAX`), the same range `TS.ADD` accepts

**Constraints:**

- `values` and `timestamps` arrays must have equal length
- At least one sample must be present
- A batch with any timestamp outside that range is refused as a whole; nothing is stored

### Return value

[Array reply](https://valkey.io/docs/reference/protocol-spec/#arrays) of two integers:

1. Number of successfully ingested samples
2. Total number of samples in the payload

### Behavior

- **Sorting:** Input samples are automatically sorted by timestamp before insertion
- **Retention filtering:** Samples older than the retention window are dropped before processing
- **Duplicate handling:** A sample whose timestamp is already stored is resolved by `DUPLICATE_POLICY` (or the
  `ON_DUPLICATE` override). Within one payload, timestamps must be unique: of samples sharing a timestamp, the first in
  the payload is ingested and the others are refused as duplicates, whatever the policy (`TS.MADD` folds them by the
  policy instead)
- **Chunk allocation:** New chunks are created automatically as needed
- **Series creation:** If the key doesn't exist, a new series is created with the provided options. If it exists, the
  options are still validated, but only `ON_DUPLICATE` is used
- **Ingestion count:** Only successfully inserted samples are counted; dropped or blocked samples are excluded from the
  success count
- **Keyspace events:** `ts.add` is emitted once when at least one sample was ingested, including a sample that only
  replaced the value at an existing timestamp. A payload with no sample ingested emits nothing

### Examples

#### Basic ingestion

Ingest two samples into a series:

```valkey-cli
TS.ADDBULK sensor:temp:room1 '{"values":[22.5,23.1],"timestamps":[1620000000000,1620000060000]}'
```

**Result:**

```
1) (integer) 2
2) (integer) 2
```

### Create series with custom options

```valkey-cli
TS.ADDBULK sensor:pressure:tank2 '{"values":[101.3,101.5],"timestamps":[1620000000000,1620000001000]}' RETENTION 86400000 CHUNK_SIZE 8192 DUPLICATE_POLICY LAST LABELS sensor_type pressure location tank2
```

#### Error conditions

- **WRONGTYPE:** Key exists but is not a time series
- **Wrong arity:** Incorrect number of arguments
- **TSDB: missing values:** JSON payload lacks `values` array
- **TSDB: missing timestamps:** JSON payload lacks `timestamps` array
- **TSDB: timestamps and values length mismatch:** Arrays have different lengths
- **TSDB: no timestamps or values:** Arrays are empty
- **TSDB: too many samples:** More than 1000 samples in the payload
- **TSDB: invalid value (expected number):** A value is not a JSON number
- **TSDB: invalid timestamp (expected u64):** A timestamp is not a non-negative JSON integer
- **TSDB: invalid timestamp:** A timestamp is larger than `9223372036854775807`

#### Notes

- If the key does not exist, it will be created with the provided options
- Input samples are sorted by timestamp before insertion
- Retention filtering occurs **before** chunk grouping and insertion
- The ingested count may be less than the payload count if samples are dropped due to retention, duplicates, or filters
- When the series doesn't exist and no options are provided, module-level defaults apply