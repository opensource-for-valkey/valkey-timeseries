# TS.INFO

Returns information and statistics about a time series.

```
TS.INFO key [DEBUG]
```


## Arguments

- **key**: The time series key to retrieve information for.
- **DEBUG** (optional): When provided, includes additional debugging information such as chunk details.

## Return Value

Returns a map containing the following fields, in this order:

| Field                 | Type           | Description                                                  |
|-----------------------|----------------|--------------------------------------------------------------|
| `totalSamples`        | integer        | Total number of samples in the time series                   |
| `memoryUsage`         | integer        | Approximate memory usage in bytes                            |
| `firstTimestamp`      | integer        | Timestamp of the first sample                                |
| `lastTimestamp`       | integer        | Timestamp of the most recent sample                          |
| `retentionTime`       | integer        | Retention period in milliseconds                             |
| `chunkCount`          | integer        | Number of chunks storing the time series data                |
| `chunkSize`           | integer        | Size of each chunk in bytes                                  |
| `chunkType`           | string         | Either `"compressed"` or `"uncompressed"`                    |
| `encoding`            | string         | Chunk encoding: `"chimp"`, `"gorilla"`, or `"uncompressed"`  |
| `duplicatePolicy`     | string \| null | Policy for handling duplicate timestamps, or null if not set |
| `labels`              | array \| map   | Label name-value pairs (RESP2: array of pairs; RESP3: map); empty when the series has no labels |
| `metric`              | string         | Prometheus-style metric name derived from the labels, e.g. `name{label="value"}` |
| `sourceKey`           | string \| null | Key of the source time series (for downsampled series), or null |
| `rules`               | array \| map   | Compaction rules applied to this series. RESP2: `[destKey, bucketDuration, aggregator, alignTimestamp]` per rule; RESP3: map of `destKey` to `[bucketDuration, aggregator, alignTimestamp]`. The aggregator name is uppercase (`AVG`) |
| `ignoreMaxTimeDiff`   | integer        | Maximum time difference for duplicate handling               |
| `ignoreMaxValDiff`    | float          | Maximum value difference for duplicate handling              |
| `rounding`            | array          | `["significantDigits" \| "decimalDigits", digits]`; present only if rounding is configured |
| `keySelfName` (debug only) | string    | The key name                                                 |
| `rulesState` (debug only)  | array     | Per rule: `[destKey, bucketStart, hasSamples, current, dirty]` |
| `Chunks` (debug only) | array          | Per chunk, a map of `startTimestamp`, `endTimestamp`, `samples`, `size`, `bytesPerSample` |

A key that does not exist is an error: `TSDB: the key does not exist`.

## Examples

```
TS.INFO myts
TS.INFO myts DEBUG
```

## Permissions

Requires `ACCESS` permission on the time series key.

## See Also

- `TS.CREATE` — Create a new time series
- `TS.ADD` — Add samples to a time series
- `TS.RANGE` — Query time series data