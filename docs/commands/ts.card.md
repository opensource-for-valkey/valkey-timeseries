# TS.CARD

counts the number of distinct series.


```
TS.CARD
  [FILTER_BY_RANGE [NOT] rangeStart rangeEnd]
  [HASHTAG hash_tag,... | LOCAL]
  [FILTER selector...]
```
returns the number of unique time series that match a certain label set.

Without arguments, it returns the number of unique time series in the selected database. A bare
`TS.CARD` requires read permission for all keys. In cluster mode it fans out to every shard and
sums their counts, which is exact since each series lives on one shard; each shard checks the
caller's permission too. `FILTER_BY_RANGE` without a `FILTER` is refused, on standalone servers
and in cluster mode alike.

On standalone servers, counts that check each matching series (those with `FILTER_BY_RANGE`,
and any filtered count when the module cannot confirm that the caller may read all keys)
estimated to read more than 512 series run on bounded background workers, releasing the module
lock between batches. Literal equality and
inequality filters on non-empty values use their exact match count for this estimate, including
regexes the parser simplifies to those filters. Selectors requiring regular-expression, prefix,
substring or empty-value scans use the database's series count instead, and are planned on the
worker when that count exceeds the budget. Smaller requests, transactions and scripts run inline.
The workers and their queue are shared with `TS.OUTLIERS` and label-discovery reads; a full queue
returns `TSDB: series count: too many queued jobs (limit 256)`.

In cluster mode, counts that check each matching series (those with `FILTER_BY_RANGE`, and any
filtered count when the module cannot confirm that the caller may read all keys) read each shard
in batches. Background and cluster reads can observe writes between batches, so their results are not point-in-time snapshots.
The set of series a read visits is fixed when it is planned: when every filter is a literal
equality or inequality on non-empty values, that is when the command arrives, otherwise when
the read starts. A
background count that waits in the queue therefore misses series created in the meantime,
while series deleted before their batch is read are not counted.

Every matching series must be readable by the caller, even if a range excludes it; otherwise the
count fails with a permission error. The error itself shows that some matching series exists, as
it does for `TS.MGET`; to withhold that too, deny the user the command. When the module can
confirm that the caller's ACL rules grant read access to all keys (`~*`, `%R~*` or `allkeys`), a
filtered count without `FILTER_BY_RANGE` uses the index directly and stays inline on standalone
servers. Otherwise each matching key is checked, and the count is read in batches as described
above. The module cannot confirm it for any user if the `ACL` command is renamed or disabled.
Bare `TS.CARD` stays inline and requires read permission for all keys.

### Required arguments

<details open><summary><code>filter</code></summary>
Repeated series selector argument that selects the series to return. Optional.
</details>

### Optional Arguments

- rangeStart
Start timestamp, inclusive. Results will only be returned for series which have samples in the range `[rangeStart, rangeEnd]`

- rangeEnd
End timestamp, inclusive.

- HASHTAG hash_tag,...
In cluster mode, restricts fan-out to the nodes owning the comma-separated hash tags. It has no effect on standalone
servers and only selects cluster nodes; it does not filter series keys or labels.

- LOCAL
In cluster mode, counts only the series held by the node that receives the command, without fanning out:
`TS.CARD LOCAL` counts every series on that node. Mutually exclusive with `HASHTAG`; no effect on standalone servers.

#### Return

[Integer number](https://redis.io/docs/reference/protocol-spec#resp-integers) of unique time series.


#### Error

Return an error reply in the following cases:

- The caller cannot read every matching series or, without a `FILTER`, every key:
  `TSDB: current user doesn't have read permission to one or more keys that match the specified filter`.
- `FILTER_BY_RANGE` without a `FILTER`: `TSDB: TS.CARD requires at least one matcher or a date range`.
- `FILTER` with no selector, or only negative or otherwise unbounded selectors:
  `TSDB: please provide at least one matcher`.
- `LOCAL` and `HASHTAG` both given: `TSDB: LOCAL and HASHTAG are mutually exclusive`.
- An unknown argument, including `LIMIT` (a count is never capped): `TSDB: invalid argument`. After `FILTER`,
  every argument up to the next option is read as a selector.

#### Examples

```
TS.CARD HASHTAG tenant-a,tenant-b FILTER service=api
```
