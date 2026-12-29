# INFO sections

The module adds its own sections to the server's `INFO` reply. Read them to monitor the module
from a dashboard or a Prometheus exporter: they need no `debug-mode` and no permission beyond
`INFO` itself.

Module sections appear only for `INFO modules`, `INFO everything`, or `INFO <section>`; a bare
`INFO` and `INFO all` leave them out. The server prefixes each section and each field with the
module name, `ts_`.

Every figure is the connected node's own. In a cluster, read every primary (or every node) and
combine the figures as the field's scope allows: sizes and series counts add up across shards,
but term counts and database counts do not (a term or a database present on two shards would
count twice).

| Section | What it reports | Scope |
|---------|-----------------|-------|
| [`ts_index`](#ts_index) | The label index: its heap footprint, and series and term counts | Node; all databases summed, plus one line per database |
| [`ts_compaction`](#ts_compaction) | Compaction rule failures, rebuilds and skipped policy rules | Node, all databases |
| `ts_rdb` | Loads and saves of the RDB aux field carrying the index | Node |
| `ts_blocked_read` | Blocking reads (`TS.READ ... BLOCK`) | Node, all databases |
| `ts_string_interning` | The label string pool | Node, process-wide |
| `ts_task` | Maintenance tasks: retention trim, tombstone sweep, index optimizer, index memory measurement, and the pass that drops empty indexes | Node, all databases |
| `ts_asm` | Atomic slot migration (Valkey 9.0+) | Node |
| `ts_index_reconciliation` | The check of a preloaded index against the keys that loaded | Node, all databases |
| `ts_fanout` | Cluster fan-out: operations, peer requests, bytes on the cluster bus | Node |
| `ts_chunk` | Stored chunks that could not be read back | Node, all databases |

All sections but `ts_index` mirror a [`TS._DEBUG METRICS`](../commands/ts._debug.md#metrics)
section of the same name: the same counters and gauges, each prefixed `ts_`, with their units and
descriptions documented there. They leave out the duration histograms, which `INFO` has no
shape for, and they ignore `METRICS RESET`: counters only ever increase from module start. The
`clustermap` and `exec` sections of `TS._DEBUG METRICS` have no `INFO` counterpart.

Counters end in `_total`. Every byte field is followed by a field of the same name with `_human`
appended, after `_total` on a counter (`ts_index_bytes_human`,
`ts_fanout_request_sent_bytes_total_human`), rendering it as the server renders
`used_memory_human` (`1.21M`); it is for people, and a scraper should skip it.

## ts_index

The label index maps labels to series. It is module state, not part of any key, so neither
`MEMORY USAGE` nor `TS.INFO` sees it.

Measuring the index walks every database's term dictionary and series map, which takes time in
proportion to the number of terms and series. `INFO` does not walk: it reports the byte figures of
the last measurement, which a background task takes every 30 seconds off the main thread, and
reads its counts in O(1). Polling it costs the same on a large index as on a small one.

The byte figures are therefore usually up to 30 seconds old, and
`ts_index_memory_measured_timestamp_seconds` says when the last measurement of every database
finished: each database's figures come from that pass or a later one. A measurement that runs
longer than 30 seconds, on a very large index, skips the next one rather than queuing it, so the
figures can be older; the timestamp shows by how much. One database's figures can be newer than
the timestamp: `TS._DEBUG INDEXMEMORY` for a single database refreshes them without moving it,
and `TS._DEBUG INDEXMEMORY ALLDBS` moves it too. A database flushed or swapped (`SWAPDB`) since its
last measurement counts no bytes until it is measured again, and so does one created since.

| Field | Kind | Unit | Description |
|-------|------|------|-------------|
| `ts_index_bytes` | gauge | bytes | The sum of the four parts below |
| `ts_index_terms_bytes` | gauge | bytes | The term dictionary's keys, without the radix tree's node overhead |
| `ts_index_postings_bytes` | gauge | bytes | The posting lists: a short list's ids, exactly, and a bitmap estimated from its shape |
| `ts_index_id_to_key_bytes` | gauge | bytes | The series id to key map, without the tree's node overhead. A key name the entry shares with its series is counted with the series (`MEMORY USAGE`), not here |
| `ts_index_bookkeeping_bytes` | gauge | bytes | The all-series bitmap and the stale and hidden id sets |
| `ts_index_roaring_bytes` | gauge | bytes | CRoaring's whole heap, counted by its allocator: exact, process-wide, and including bitmaps queries hold while they run. Short posting lists are plain arrays, so they are not in it. Not one of the parts |
| `ts_index_terms` | gauge | terms | `label=value` pairs in the dictionary, summed over databases |
| `ts_index_series` | gauge | series | Series in the index, summed over databases, including series a slot import has not published yet |
| `ts_index_databases` | gauge | databases | Databases holding an index |
| `ts_index_memory_measured_timestamp_seconds` | gauge | seconds | Unix time the last measurement of every database finished, or 0 before the first |
| `ts_index_db<N>` | string | | One line per database holding an index: `series=<n>,terms=<n>,bytes=<n>`, three gauges a scraper parses out of the string |

The byte figures are estimates, not bounds. The two trees report their entries' bytes but not their
nodes, which reads low. Posting lists long enough to be bitmaps are estimated from their shape: a
list the index optimizer has just trimmed reads high, and one that removals have emptied reads low
until the optimizer reaches it. For CRoaring's exact heap, read `ts_index_roaring_bytes`. The counts
are current; the bytes are as last measured.

Each `ts_index_db<N>` line has the shape of the server's `# Keyspace` lines:

```
ts_index_db0:series=121197,terms=6728,bytes=12314582
ts_index_db1:series=250,terms=31,bytes=41210
```

`series` counts the series a read of that database sees, so it leaves out series hidden by a slot
import in flight; it matches `TS.CARD LOCAL` on that database (a bare `TS.CARD` in a cluster sums
every shard; both need read permission on every key). `terms` counts that database's
`label=value` pairs. It can run ahead of `TS.LABELSTATS` for a while: when a series vanishes from
the keyspace without the index hearing of it, its pairs stay in the dictionary until the
background sweep of stale ids removes them, while `TS.LABELSTATS` leaves them out at once. A
database is listed while the module holds an index for it; the module drops an empty index within
five minutes.

`bytes` is that database's share of `ts_index_bytes`, from the same measurement and with the same
caveats: it is as last measured, while the two counts are current. The lines' `bytes` add up to
`ts_index_bytes`. A database reads `bytes=0` until it is first measured, and again after a flush or
`SWAPDB` until it is measured again; `ts_index_memory_measured_timestamp_seconds` covers every
database, so a database whose `bytes` is 0 while its `series` is not has not been measured since
that time.

Across a cluster, `series` and `bytes` add up exactly over the primaries: each series lives on one
shard, and each shard measures its own index. `terms` does not: a label such as `env=prod` stored
on three shards counts three times. For the distinct terms of a database across the cluster, use
`TS.LABELSTATS`.

`TS._DEBUG INDEXMEMORY` reports a database's figures on demand, with one difference: its `series`
counts every series in the index, including those a slot import has not published yet, like
`ts_index_series`. While a slot migration is importing, it can exceed the `series` of the
database's line.

## ts_compaction

Compaction rule failures, open-bucket rebuilds and skipped policy destinations: the
[`compaction`](../commands/ts._debug.md#compaction) section of `TS._DEBUG METRICS`, with fields
`ts_compaction_failures_total`, `ts_compaction_state_rebuilds_total` and
`ts_compaction_policy_skipped_total`.

## Crash reports

When the server crashes, its crash report carries the module's sections too, except
`ts_index`: it takes locks the crashing thread may hold, so the report leaves it out rather than
risk hanging.
