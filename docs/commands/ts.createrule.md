# TS.CREATERULE

## Syntax

```
TS.CREATERULE sourceKey destKey 
AGGREGATION aggregator[op value] bucketDuration [alignTimestamp]
```

## Description

Creates a compaction rule that automatically aggregates data from a source time series into a destination time series at
regular intervals. This is useful for downsampling high-frequency data into lower-resolution time series for long-term
storage and analysis.

For `twa`, a rule starts with the first write after its creation. It publishes a
bucket only after a later bucket arrives and only if the bucket contained a real
sample. NaNs inside a bucket are skipped; the first raw point of the following
bucket is the closing endpoint, so a NaN there supplies no closing segment.
`LATEST` exposes the unfinished integral, falling back to its incoming real
value, or zero when it has no real endpoint.

Corrections and deletions rebuild with the same calculation and refresh the
neighboring buckets whose endpoints changed. Deleting no samples is inert;
emptying the source clears the unfinished state. See
[compatibility](../../COMPATIBILITY.md) for reference mutation-cache differences.

## Arguments

- **sourceKey**: The key of the source time series to compact from.
- **destKey**: The key of the destination time series to compact into.
- **aggregator**: The aggregation function to apply. Supported values:
    - `all` — 1 if all values satisfy a condition, else 0
    - `any` — 1 if any value satisfies a condition, else 0
    - `avg` — Average value
    - `count` — Count of values
    - `countall` — Count of all values, `NaN` included
    - `countnan` — Count of `NaN` values
    - `countif` — Count of values satisfying a condition
    - `share` — Ratio of values satisfying a condition to total values
    - `none` — 1 if no values satisfy a condition, else 0
    - `first` — First value in the bucket
    - `increase` — Counter increase over the bucket, from the previous bucket's last sample (handles resets)
    - `irate` — Instantaneous rate from the bucket's last value and the one before it (handles resets)
    - `last` — Last value in the bucket
    - `twa` — Time-weighted average of straight lines between real samples
    - `sum` — Sum of values
    - `min` — Minimum value
    - `max` — Maximum value
    - `range` — Difference between max and min
    - `sumif` — Sum of values satisfying a condition
    - `std.p` — Population standard deviation
    - `std.s` — Sample standard deviation
    - `var.p` — Population variance
    - `var.s` — Sample variance
    - `rate` — `increase` per second of bucket (handles resets)
- **bucketDuration**: The duration of each aggregation bucket (e.g., `1h`, `30m`, `5000ms`).
- **op value**: Inline comparison condition attached directly to `aggregator` with no separator,
  e.g. `countif>100`. `op` is one of `==`, `!=`, `>=`, `<=`, `<`, `>`; `aggregator` and `op value`
  together form a single argument token. **Required** for `all`, `any`, `countif`, `sumif`,
  `share`, `none` — it is an error to omit it for these. **Optional** for `count` and `sum`.
  **Not accepted** by any other aggregator (`avg`, `min`, `max`, ...) — attaching one is an error.
- **alignTimestamp** (optional): Align bucket boundaries to a specific timestamp (milliseconds since epoch).

## Constraints

- **sourceKey** and **destKey** must be different.
- The destination key must not already be fed by another rule. A destination whose source key
  was deleted or overwritten, or a copy of a destination restored under another key, is no longer
  fed and accepts a new rule.
- A destination may itself be the source of further rules (`raw -> 1m -> 1h`), but a chain may
  hold at most **8 rules**, counted from the series at its top to its furthest destination. A rule
  that would make a longer chain — at either end, or by joining two chains — is refused with
  `TSDB: compaction rule would make a chain of N rules; at most 8 are allowed`. RedisTimeSeries
  does not allow chaining at all.
- A source may hold at most **8 rules**. A 9th is refused with `TSDB: the source key already
  has 8 compaction rules; at most 8 are allowed`.
- A tree of rules may hold at most **64 rules**. A tree is every rule fed, directly or through
  other rules, by the same series at the top of its chain. A rule that would make a larger tree,
  including one that joins two trees, is refused with
  `TSDB: compaction rule would make a tree of N rules; at most 64 are allowed`. A sample written
  at the top can close a bucket in every rule of its tree, so this bounds the work one write does.
- A client may also write to a destination directly. A write to the source leaves such a sample
  alone unless it sits exactly on a bucket start, where the rule publishes its own: a later
  back-fill of that bucket replaces it, or removes it when nothing in the bucket counts. In a
  chain, whether a back-fill removes it can then depend on whether the writes were sent as a batch
  or one at a time, so keep direct writes off bucket starts. `TS.DEL` on the source removes
  more: direct writes inside the buckets it recalculates, and any at or after the open bucket.
- Rules whose destination was deleted, overwritten or re-created with another source count toward
  none of these limits. RedisTimeSeries 8.12 accepted 5,000 rules on one source, the most tried.
- Circular dependencies are not allowed.

## Return Value

Returns `OK` on success.

## Errors

- `ERR wrong number of arguments` — Insufficient arguments provided.
- `TSDB: the source key and destination key should be different` — Source and destination are the same.
- `TSDB: the destination key already has a src rule` — Destination already has an incoming compaction rule or is itself
  a compaction destination.
- `TSDB: Unknown aggregation type` — Unsupported aggregation function.
- `TSDB: Couldn't parse AGGREGATION` — The `AGGREGATION` keyword is missing, or the bucket duration cannot be parsed.
- `TSDB: bucketDuration must be greater than zero` — The bucket duration is zero or negative.
- `TSDB: invalid aggregation condition` — An inline `op value` condition cannot be parsed.
- `TSDB: Couldn't parse alignTimestamp` — `alignTimestamp` cannot be parsed.
- `TSDB: circular dependency in compaction rules` — Creating this rule would form a cycle.
- `TSDB: missing condition for aggregator` — `all`/`any`/`countif`/`sumif`/`share`/`none` used without an inline `op value` condition.
- `TSDB: aggregation type does not support a filter condition` — An inline condition was attached to an aggregator that doesn't accept one.

## Permissions

Requires read and write permission on both the source and destination time series keys. Read permission is needed because the rule copies data derived from the source into the destination.

## Examples

Create a rule to downsample by minute data into hourly averages:

```
TS.CREATERULE myts:1m myts:1h AGGREGATION avg 1h
```

Create a rule that counts only samples greater than 100:

```
TS.CREATERULE temperature:raw temperature:hourly AGGREGATION countif>100 1h
```

Create a rule with bucket alignment to midnight UTC:

```
TS.CREATERULE prices:minute prices:daily AGGREGATION sum 1d 0
```

## See Also

- `TS.DELETERULE` — Remove a compaction rule
- `TS.CREATE` — Create a new time series
- `TS.ADD` — Add samples to a time series
- `TS.INFO` — Get time series metadata and rules
