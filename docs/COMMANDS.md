# Command List

Range commands support time-weighted aggregation with `AGGREGATION twa`,
including per-series TWA followed by `GROUPBY ... REDUCE sum|avg|...`.
See [TS.RANGE](commands/ts.range.md#time-weighted-average) for interpolation,
NaN carry, and empty bucket rules.
`TS.JOIN` also supports TWA after a scalar transform, or after SEMI/ANTI
projection, using neighbors from the joined timeline.
`TS.CREATERULE` supports TWA with the same resumable bucket calculation.

Standalone `TS.LABELNAMES`, `TS.LABELVALUES`, `TS.METRICNAMES` and `TS.QUERYLABELS` run on
bounded background workers when estimated work is large. `TS.QUERYINDEX` and
`TS.CARD` counts that check each matching series share these workers for reads estimated to exceed 512 series, as does `TS.MGET`,
whose limit falls as it replies more labels, and `TS.LABELSTATS` above about 8,000 distinct
label-value pairs (fewer with `FILTER` or a large `LIMIT`). Small requests, transactions and
scripts run inline, as do standalone `TS.CARD` counts without `FILTER_BY_RANGE` when the module can
confirm that the caller may read all keys (see [`TS.CARD`](commands/ts.card.md)).

`TS.LABELNAMES`, `TS.LABELVALUES` and `TS.METRICNAMES` take one `SEARCH` expression: a term, or terms combined
with `AND`, `OR`, `NOT` and parentheses.
`ALGORITHM` picks how terms match: `subsequence` (the default) or `jarowinkler` match fuzzily, while `substring`
and `substring_left` accept only values that contain a term and ignore `THRESHOLD`.
Without `SORTBY` they order results by value ascending, even with a search; `SORTBY score` ranks matches.

Ranked label-value and metric-name searches apply `LIMIT` after ranking; equal scores or
cardinalities are ordered by value ascending.

A page ordered by value or score that has more results carries `next_cursor`; `TS.LABELNAMES CURSOR c` (likewise
`TS.LABELVALUES`, `TS.METRICNAMES`) returns the next page. See
[Paging with Cursors](topics/label-discovery.md#6-paging-with-cursors).

In cluster mode, the commands that fan out take `HASHTAG tag[,tag...]` to ask only the shards owning those tags, or
`LOCAL` to answer from the receiving node alone; the two are mutually exclusive. See
[Scoping the fan-out](overview.md#scoping-the-fan-out-hashtag-and-local).

`LATEST` on `TS.GET`, `TS.MGET`, `TS.RANGE`, `TS.REVRANGE`, `TS.MRANGE`, `TS.MREVRANGE`,
`TS.NRANGE` and `TS.NREVRANGE` recomputes a dirty compaction rule's open bucket from retained source samples, including before
the first write after load. Reads leave the saved rule state unchanged, so each one repeats the
scan until the next source write.

- [`TS.ADD`](commands/ts.add.md)
- [`TS.ADDBULK`](commands/ts.addbulk.md)
- [`TS.ALTER`](commands/ts.alter.md)
- [`TS.CARD`](commands/ts.card.md)
- [`TS.CREATE`](commands/ts.create.md)
- [`TS.CREATERULE`](commands/ts.createrule.md)
- [`TS.DECRBY`](commands/ts.decrby.md)
- [`TS.DEL`](commands/ts.del.md)
- [`TS.DELETERULE`](commands/ts.deleterule.md)
- [`TS.GET`](commands/ts.get.md)
- [`TS.INCRBY`](commands/ts.incrby.md)
- [`TS.INFO`](commands/ts.info.md)
- [`TS.JOIN`](commands/ts.join.md)
- [`TS.LABELNAMES`](commands/ts.labelnames.md)
- [`TS.LABELSTATS`](commands/ts.labelstats.md)
- [`TS.LABELVALUES`](commands/ts.labelvalues.md)
- [`TS.MADD`](commands/ts.madd.md)
- [`TS.MDEL`](commands/ts.mdel.md)
- [`TS.MGET`](commands/ts.mget.md)
- [`TS.METRICNAMES`](commands/ts.metricnames.md)
- [`TS.MRANGE`](commands/ts.mrange.md)
- [`TS.MREVRANGE`](commands/ts.mrevrange.md)
- [`TS.NRANGE`](commands/ts.nrange.md)
- [`TS.NREVRANGE`](commands/ts.nrevrange.md)
- [`TS.OUTLIERS`](commands/ts.outliers.md) (ESD sorts the range once)
- [`TS.QUERYINDEX`](commands/ts.queryindex.md)
- [`TS.QUERYLABELS`](commands/ts.querylabels.md)
- [`TS.RANGE`](commands/ts.range.md)
- [`TS.READ`](commands/ts.read.md)
- [`TS.REVRANGE`](commands/ts.revrange.md)
- [`TS._DEBUG`](commands/ts._debug.md)
