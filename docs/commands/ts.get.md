# TS.GET

Get the last sample (most recent data point) from a time series.

## Syntax

```
TS.GET key [LATEST]
```

### Required Arguments

**key**: the time series key.

## Optional Arguments

**LATEST**: retrieves the latest compacted sample of the series. If the series is a compaction,
a possibly partial bucket may be returned. On a series that is not a compaction destination,
`LATEST` has no effect. Any other third argument is an error (`TSDB: wrong 3rd argument`).
If the source rule is dirty after a failed application or load repair, the open bucket is
recomputed from retained source samples for this read. The saved rule remains dirty until the
next source write rebuilds it.

## Return Value

Returns an array containing:

- **Timestamp** (integer): Unix timestamp in milliseconds of the sample.
- **Value** (float): The numeric value of the sample.

Returns an empty array if the time series is empty. A key that does not exist is an error:
`TSDB: the key does not exist`.

## Examples

Get the last sample from a time series:

```
> TS.GET temperature:room1
1) (integer) 1609459200000
2) "22.5"
```

Get the latest compacted sample:

```
> TS.GET temperature:room1 LATEST
1) (integer) 1609459200000
2) "22.5"
```

Empty time series:

```
> TS.CREATE empty:series
OK
> TS.GET empty:series
(empty array)
```

## Complexity

O(1) – Constant time access to the last sample.
With `LATEST` on a dirty compaction rule, every read until the next source write also scans the
retained source samples in the open bucket.

## See Also

- [TS.RANGE](./ts.range.md) – Query a range of samples
- [TS.MGET](./ts.mget.md) – Get the latest sample from multiple series
- [TS.ADD](./ts.add.md) – Add a sample to a time series
