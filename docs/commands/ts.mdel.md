# TS.MDEL

Delete samples from multiple time series matching label filters.

## Syntax

```
TS.MDEL [fromTimestamp toTimestamp] [HASHTAG hash_tag,... | LOCAL] FILTER ... [HASHTAG hash_tag,... | LOCAL]
```

## Required arguments

### FILTER

Label filters to select time series, in [filter syntax](../topics/filter-syntax.md). At least one filter is required.

## Optional arguments

### HASHTAG hash_tag,...

In cluster mode, restricts the fan-out to the primary nodes owning the specified hash tags. It has no effect on
standalone servers.

### LOCAL

In cluster mode, deletes only from the node that receives the command, without fanning out to the other shards. Send it
to a primary: a replica refuses writes. `LOCAL` and `HASHTAG` are mutually exclusive, and `LOCAL` has no effect on
standalone servers.

`HASHTAG` and `LOCAL` go after the time range, if one is given, and either before `FILTER` or after its list, which
ends at them. When they follow the list, nothing may come after them. Each may be given once: a second `HASHTAG`, on
either side of `FILTER`, is refused (`TSDB: HASHTAG specified more than once`) rather than replacing the first list.

### fromTimestamp toTimestamp

Time range for sample deletion. When specified, only samples within the range `[fromTimestamp, toTimestamp]` (inclusive)
are deleted from matching series.

When omitted, entire time series matching the filters are deleted.

**Timestamp formats:**

- Unix timestamp in milliseconds
- `-` for minimum timestamp
- `+` for maximum timestamp
- `*` for the current time, or a relative offset such as `-1h`, as in
  [`TS.MRANGE`](ts.mrange.md#fromtimestamp-totimestamp)

## Return value

Returns an integer: with a time range, the total number of samples deleted; without one, the number of series deleted.

## Complexity

O(N*M) where N is the number of matching time series and M is the number of samples in the time range (or 1 for full
series deletion).

## Examples

### Delete samples in a time range

```bash
127.0.0.1:6379> TS.MDEL 1000 2000 FILTER iot_sensors{type="temperature"}
(integer) 150
```

Deletes all temperature sensor samples between timestamps 1000 and 2000.

### Delete entire time series

```bash
127.0.0.1:6379> TS.MDEL FILTER api_latency{region="us-west",status="inactive"}
(integer) 3
```

Deletes all api latency time series that have both `region=us-west` and `status=inactive` labels.

## Notes

- The command automatically replicates to replicas and AOF
- In cluster mode, without `HASHTAG` or `LOCAL`, the operation fans out to one primary node per shard. With `HASHTAG`,
  it targets only the primary nodes that own the supplied tags. With `LOCAL`, it deletes on the receiving node only.
- Deleted samples trigger compaction on the affected series
- With a time range, a series that [`TS.DEL`](ts.del.md#behavior) would refuse, because the range starts in a compaction
  bucket older than its retention period, is skipped: nothing is deleted from it, it adds nothing to the returned count,
  and the number of skipped series is logged as a warning
- With a time range, a `ts.del` keyspace event is emitted for each modified series
- Use with caution – overly broad filters may delete more data than intended

## Related commands

- [`TS.DEL`](ts.del.md) - Delete samples from a single time series
- [`TS.RANGE`](ts.range.md) - Query time range from a single series
- [`TS.MRANGE`](ts.mrange.md) - Query time range from multiple series
- [`TS.QUERYINDEX`](ts.queryindex.md) - Find series matching label filters
