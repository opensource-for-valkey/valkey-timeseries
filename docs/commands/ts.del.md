# TS.DEL

Delete samples from a time series within an inclusive timestamp range.

## Syntax

```
TS.DEL key fromTimestamp toTimestamp
```

## Arguments

- `key` — Existing time-series key.
- `fromTimestamp` — Start of the range, inclusive, in milliseconds since the Unix epoch.
- `toTimestamp` — End of the range, inclusive, in milliseconds since the Unix epoch.

The timestamp range may use the usual range forms such as `-` and `+`, and deletes the samples
[`TS.RANGE`](ts.range.md#required-arguments) returns for the same bounds: after `-`, a relative
`toTimestamp` such as `+30m` counts from timestamp 0, not from the first sample.
Setting `fromTimestamp` equal to `toTimestamp` deletes only the sample at
that timestamp, if one exists.

## Behavior

- Deletes every sample whose timestamp is between the two boundaries, including both boundaries.
- Returns `0` when the range contains no samples; this is not an error.
- Deletion can span multiple chunks.
- If the series participates in compaction rules, affected destination series are updated to reflect the deletion.
  A delete that empties the source keeps the rollup buckets before the one that holds `fromTimestamp`.
- If the series has both compaction rules and a retention period, the range must start in a bucket the series still holds
  in full. For every rule, the bucket containing `fromTimestamp` must start at or after the oldest retained timestamp
  (the last sample's timestamp minus the retention period). Otherwise the command is refused and nothing is deleted,
  because recomputing that bucket from the remaining samples would rewrite rollup history. `-` means timestamp 0,
  so with wall-clock timestamps `TS.DEL key - +` is always refused on such a series.
  A rule whose destination was deleted, overwritten or given to another source does not count.
  Only the bucket's own samples count: a `twa` or counter bucket also reads the sample before it, and if that one has
  expired the bucket is recomputed without it, as [`TS.RANGE`](ts.range.md) over the source would.
- The time-series key itself is retained, even when all its samples are deleted.
- Keyspace notifications use the `ts.del` event.

## Return value

Returns the number of samples deleted as an integer.

## Errors

- `ERR wrong number of arguments` — The key or either timestamp is missing, or an extra argument follows them.
- A key-does-not-exist error — The key does not exist.
- `WRONGTYPE` — The key exists but is not a time series.
- `TSDB: wrong fromTimestamp` / `TSDB: wrong toTimestamp` — A timestamp cannot be parsed.
- `TSDB: When a series has compactions, deleting samples or compaction buckets beyond the series retention period is not
  possible` — The range starts in a compaction bucket that retention has already reached. See [Behavior](#behavior).
- `TSDB: error deleting range` — An internal error occurred while deleting the range.

## Complexity

O(N), where N is the number of samples removed.

## ACL categories

`@write`, `@timeseries`

## Examples

Delete a range of samples, including both endpoints:

```
TS.DEL requests:status:200 587396550 1587396550
```

Delete one sample at timestamp `1609459200000`:

```
TS.DEL requests:status:200 1609459200000 1609459200000
```
