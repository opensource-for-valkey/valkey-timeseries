# Valkey TimeSeries Overview

Valkey TimeSeries is a module for [Valkey](https://valkey.io) that adds a high-performance, in-memory time series data
type. It is designed to handle high-velocity ingestion and real-time querying of metric data, leveraging the speed of
memory and the
versatility of the Valkey ecosystem. The API is a superset of RedisTimeSeries, offering compatibility with existing
tools while
providing optimizations for Valkey.

## Use Cases

The module is architected for scenarios requiring low-latency storage and retrieval of time-stamped numerical data:

* **Application Monitoring:** Storage of metrics from servers, containers, or distributed applications (CPU, memory,
  latency).
* **IoT Telemetry:** Ingesting sensor data from edge devices with high throughput.
* **Real-time Analytics:** Calculation of moving averages, max/min values, and aggregating data streams for dashboards.
* **Financial Data:** Storing tick data, price history, or trading volume for rapid analysis.

## Supported Commands

The command set generally follows the `TS.<COMMAND>` pattern.

### Management

* `TS.CREATE`: Create a new time series with specific retention, encoding, and chunk size policies.
* `TS.ALTER`: Modify the configuration of an existing series.
* `TS.MDEL`: Delete samples within a time range, or entire time series, from every series matching a filter.

### Ingestion

* `TS.ADD`: Append a new sample (timestamp, value) to a series.
* `TS.MADD`: Append samples to one or more series in one command; an item that fails does not abort the rest.
* `TS.ADDBULK`: Append multiple samples to a single series in one command.
* `TS.INCRBY` / `TS.DECRBY`: Increment or decrement the value of the latest sample.
* `TS.DEL`: Delete samples within a specific time range.

### Querying

* `TS.GET`: Retrieve the last sample of a series.
* `TS.MGET`: Retrieve the last sample from multiple series matching a filter.
* `TS.RANGE` / `TS.REVRANGE`: Query a range of samples from a single series, in forward or reverse order.
* `TS.MRANGE` / `TS.MREVRANGE`: Query ranges across multiple series based on filters.
* `TS.NRANGE` / `TS.NREVRANGE`: Query a range across an explicit list of same-slot series, grouping the results by
  timestamp.
* `TS.JOIN`: Join the samples of two series over a timestamp range.
* `TS.READ`: Read samples at or after a timestamp, optionally filtered by a value condition and
  optionally blocking until enough matching samples arrive. The streaming counterpart to
  `TS.RANGE`, for tailing a series and for alerting on it.

### Compaction & Rules

* `TS.CREATERULE`: Create a downsampling rule to aggregate data from a source key to a destination key over fixed time
  buckets.
* `TS.DELETERULE`: Remove an existing compaction rule.

### Replication

On Valkey 9.2+, `ts-forkless-saves yes` lets the server save and full-sync without forking; see
[topics/forkless-saves.md](topics/forkless-saves.md) for what that changes (writes can reply
`TRYAGAIN` during a save) and why replicas should keep forkless saves off.

Series and compaction destinations are shaped by the primary. Every series creation — an
explicit `TS.CREATE` or the auto-create of a write command (`TS.ADD`, `TS.INCRBY`/`TS.DECRBY`,
`TS.ADDBULK`) — is replicated as a `TS.CREATE` carrying the primary's resolved options (retention,
encoding, chunk size, duplicate policy, `IGNORE`, rounding, labels), ahead of the write. The
destinations `ts-compaction-policy` creates for an auto-created series are replicated as explicit
`TS.CREATE` + `TS.CREATERULE` pairs, in the primary's rule order, before the write; a replica or
an AOF replay never applies the policy itself. A replica's own `ts-compaction-policy`,
`ts-retention-policy`, `ts-encoding`, chunk size and rounding defaults therefore never shape
replicated data. A policy destination key that already exists is left untouched and its rule
skipped (with a warning naming both keys), on every node alike. `ts-compatibility-mode` is
consulted by the node answering a read, so it must be set identically on every node of a
replication group.

A series without rounding is replicated with `DECIMAL_DIGITS none`, because a bare `TS.CREATE`
would otherwise take the receiving node's configured rounding default. `none` is a spelling
specific to this module, not part of the RedisTimeSeries command set; clients and `TS.ALTER` may
use it too (see `docs/commands/ts.create.md`).

Compaction is recomputed on every node from the replicated source writes, as in
RedisTimeSeries: destinations are not shipped over the replication link. A replica therefore
produces exactly its primary's destination values only while both run the same aggregation
arithmetic. When a release note says a release changes aggregation results (it will say so
explicitly), upgrade the primary and its replicas together and full-resync the replicas
afterwards (`REPLICAOF NO ONE` then `REPLICAOF <primary>` on each), or accept that rollups
written during the mixed-version window may differ in their last digits between nodes.

**Mixed versions.** The replicated stream and the AOF changed with this release: creations are
now spelled out as a resolved `TS.CREATE` (including `DECIMAL_DIGITS none`), and policy
destinations arrive as explicit `TS.CREATE` + `TS.CREATERULE` pairs. A replica or AOF loader
running an older module build cannot parse that stream — in particular, an older build rejects the
`DECIMAL_DIGITS none` token. In the other direction, an AOF tail or replication stream written by a
build from before this release replays its auto-creates without the policy rules, because the new
loader no longer applies the policy itself. Upgrade the primary and its replicas together, and
rewrite the AOF (`BGREWRITEAOF`) after upgrading so no old tail is left to replay. Persisted
series are not portable across that boundary either: an RDB file, a `DUMP` payload, or an AOF
rewrite preamble written by a build from before this release cannot be loaded by this build,
because a compaction rule's payload gained a field (`dirty`) in place without an encoding-version
bump (no release had shipped).

**Keyspace events.** A replica fires `ts.create` for every replicated creation, and
`ts.createrule:src` / `ts.createrule:dest` for the rules of policy destinations. The primary
emits none of these for an auto-create or a policy destination (only an explicit `TS.CREATE` and
`TS.CREATERULE` notify there), so event subscriptions on a replica see more creation events than
the same subscription on the primary.

**Failure recovery.** A rule application that fails (for example, an error while writing to its
destination) marks the rule `dirty`; the next write to the source rebuilds the rule's open bucket
from the source samples before applying itself. The command that hit the failure still succeeds
and replicates — its write to the source is already committed — and the failure is logged. A
closed bucket lost to the failure is not repaired. `INFO ts_compaction` reports `ts_compaction_failures_total` (applications that failed or were skipped because the destination was in use) and
`ts_compaction_state_rebuilds_total` (open-bucket rebuilds begun for dirty rules), both since module start (with
`ts_compaction_policy_skipped_total`, below), and
`TS.INFO key DEBUG` shows each rule's open-bucket state under `rulesState` (the last element of
each entry is the `dirty` flag). A non-zero failure counter is the signal that a destination may
be missing a bucket.

`LATEST` reads also rebuild a dirty rule's open bucket from retained source samples on a
temporary copy. This applies immediately after load when an off-grid bucket was marked dirty,
before any source write. Reads leave the persisted rule and rebuild counter unchanged; the next
source write still rebuilds the rule normally. Until that write, every `LATEST` read repeats
the rebuild, scanning the source samples in the open bucket, so its cost grows with the bucket
duration. A rebuilt bucket that starts at or before the destination's last stored sample (left by
a failed removal that could not retract it) is not reported: `LATEST` returns the stored samples
only. Samples already lost to retention cannot be recovered.

`ts-compaction-policy` (`agg:bucket:retention[:align][|regex];…`) takes the filtered aggregations
`all`, `any`, `countif`, `sumif`, `share` and `none` with the same inline condition as
`TS.CREATERULE` (e.g. `countif>5:1M:1h`); one without its condition is rejected at `CONFIG SET`
and at module load. `count>5`/`sum>5` run as `countif`/`sumif`. The condition is part of the
destination key (`{key}_COUNTIF_GT_5_60000`, operators spelled `EQ`/`NE`/`GT`/`GTE`/`LT`/`LTE`) and
of the destination's labels (`aggregation=countif`, `condition=>5`), and it is replicated inline
with the rule.

A new series gets its rules in the order the policies are configured. Two policies that name the
same destination (they differ only in retention) give one rule, from the first configured, as on
RedisTimeSeries. A series holds at most 8 compaction rules, so a policy with more than 8
unfiltered entries (distinct destinations) is rejected at `CONFIG SET` and at module load; when
filtered policies overlap on one key past that, the series gets the first 8 that apply and the
rest are skipped with a warning and counted in `compaction_policy_skipped_total`. A destination
holds its source's labels plus `aggregation`, `time_bucket` and, for a filtered aggregation,
`condition`; one that would hold more than 128 labels is skipped and counted the same way, since
no `TS.CREATE`, and so no replica, could create it. A destination
is the source key's own bytes plus the suffix, so binary keys keep distinct destinations. A `|regex` filter (a Valkey TimeSeries extension) matches the raw key
bytes in Unicode mode: `.` and `\w` match whole UTF-8 characters and never a byte that is not
valid UTF-8, so use a `(?-u:…)` class for those (`^a(?-u:.)*$`, `(?-u:\xff)`). In cluster mode a
destination must share its source's hash slot: give the source a hash tag (`{cpu}.load` gets
`{cpu}.load_AVG_60000`). A destination that would land in another slot is not created; the source
is created without that rule, a warning is logged (at most once a minute), and `INFO
ts_compaction` counts it in `ts_compaction_policy_skipped_total`.

### Metadata & Indexing

* `TS.INFO`: Retrieve detailed information and statistics about a specific time series.
* `TS.QUERYINDEX`: Retrieve all series keys matching a label filter, preserving binary key names.
  Cluster queries read each shard in batches and can observe intervening writes.
  Index-only queries reveal all matching keys; `FILTER_BY_RANGE` requires read access to every
  matching series.
* `TS.QUERYLABELS`: Retrieve all label names, or all values of a given label, for series matching a filter.
* `TS.CARD`: Get the cardinality of the index for a specific label filter. `FILTER_BY_RANGE`
  reads in batches in cluster mode and for large standalone reads, releasing the module lock
  between batches; later batches can observe intervening writes. Range-filtered counts require
  read access to every matching series. Filtered index-only counts have no per-key read checks;
  bare counts require read access to all keys.
* `TS.LABELNAMES`: Get all label names used in the index.
* `TS.METRICNAMES`: Get metric names in the index, optionally searched with fuzzy or substring matching.
* `TS.LABELVALUES`: Get all values for a specific label name in the index.
* `TS.LABELSTATS`: Get statistics about label usage in the index. Cluster reads release the
  module lock after checking permissions, then compute counts and distinct-label totals in
  one batched scan. Large standalone reads do the same on a background worker. Writes can
  affect later batches, so the result is then not a database snapshot.
  `TOTALS` returns only the distinct totals; in a cluster, shards send fixed-size CPC sketches
  instead of every label-value pair, so the pair total is an estimate (about 1 % error).

`TS.LABELNAMES`, `TS.LABELVALUES` and `TS.METRICNAMES` search with one `SEARCH` expression: a term, or
terms combined with `AND`, `OR`, `NOT` and parentheses, such as `"cpu AND NOT (idle OR steal)"`; see [Label and Metric Discovery](topics/label-discovery.md).
`ALGORITHM` chooses fuzzy matching (`subsequence`, the default, or `jarowinkler`) or plain substring matching
(`substring`, which scores every match alike, or `substring_left`, which scores a match by where it starts relative
to the value's length, so a prefix match scores highest).

Without `SORTBY`, results are ordered by value ascending, with or without a search, as in the Prometheus
search API; `SORTBY score` ranks matches by relevance.

Ranked label-value and metric-name searches select the best results before applying `LIMIT`.
Descending score and cardinality orderings break ties by value ascending.

Pages ordered by value or score carry a `next_cursor` while there are more results; sending it back as
`CURSOR next_cursor` returns the next page. See
[Paging with Cursors](topics/label-discovery.md#6-paging-with-cursors).

On standalone servers, `TS.LABELNAMES`, `TS.LABELVALUES`, `TS.METRICNAMES` and
`TS.QUERYLABELS` run on a bounded pool of background workers when the index size and query
options suggest substantial work, and give the server back to other clients between batches.
`TS.QUERYINDEX` and `TS.CARD FILTER_BY_RANGE` share these workers when estimated to read more than 512 series;
cheap filters use their exact match count, while expensive selectors use the database size.
`TS.MGET` does the same above 512 series, or fewer when it replies labels: 256 with two
`SELECTED_LABELS`, 85 with `WITHLABELS`. `TS.LABELSTATS` does above about 8,000 distinct
label-value pairs, or 2,000 with `FILTER`, and sooner with a large `LIMIT`.
The pool and its queue (256 jobs) are shared with `TS.OUTLIERS` and large `TS.JOIN`s, so long
outlier or join jobs can delay large reads and the reverse. Small reads, transactions and scripts run inline, as do standalone
`TS.CARD` counts without a range filter. Background reads can observe changes between batches
rather than a database snapshot. A read of series fixes which series it visits when it is
planned, on arrival for cheap filters, so one that waits in the queue misses series created in
the meantime. If the queue is full, a large read returns an error so queued
requests stay bounded, except `TS.MGET` and `TS.LABELSTATS`, which then run on the main thread.

### Anomaly Detection

* `TS.OUTLIERS`: Identify outliers in a series based on a specified algorithm and parameters; without `METHOD` it runs
  `ZSCORE THRESHOLD 3.0`. Detections run on the main thread or on a background lane according to their estimated
  cost. The config `ts-outliers-max-samples` (default 1,000,000, minimum 1,000, changeable at runtime) refuses a
  larger request before detection reads the range. ESD studentizes against the median and MAD, sorting the range once and
  finding each step's median and median absolute deviation in logarithmic time. See
  [TS.OUTLIERS](commands/ts.outliers.md).

## Indexes

Valkey TimeSeries uses a label-based indexing system separate from the key space.

* **Labels:** Every time series can be associated with a set of `field=value` labels (e.g., `region=us-east`,
  `env=prod`).
* **Secondary Indexing:** These labels form a secondary index that allows for efficient discovery of keys. Unlike
  standard Valkey keys which are accessed by the exact name, time series can be grouped and queried dynamically.
* **Cardinality:** Commands like `TS.CARD` provide insights into the cardinality of the index to help monitor memory
  usage and query efficiency.

`valkey-timeseries` maintains a per-node, per-database inverted index to map labels to series.
`INFO ts_index` reports its footprint summed over every database, and the series and term
counts and byte share of each database holding an index on lines of their own (see
[INFO sections](topics/info.md)).
The indexes themselves exist separate from the Valkey database itself. Applications don't directly modify an index,
rather
creating, altering, renaming or deleting a time series key automatically updates the index with the labels of
that key.

# Index Replication

Indexes are node-local. Each node, regardless of whether it's a primary or a replica, maintains its own index
independently. Indexes on replicas are updated by key mutations transmitted on the replication channel and thus are
subject to replication lag just like the Valkey database itself.

## Querying

Data retrieval is highly flexible, supporting filtering, aggregation, and arithmetic operations.

* **Filtering:** Queries use label matchers (e.g., `TS.MRANGE ... FILTER region=us-east metric!=cpu`) to select the
  target series.
* **Aggregation:** Raw samples can be aggregated at query time using functions such as `avg`, `sum`, `min`, `max`,
  `count`, `first`, `last`, `std.p`, `std.s`, `var.p`, and `var.s`.
* **Alignment:** Time buckets can be aligned to specific intervals to ensure consistent reporting across different
  series.

# Cluster Mode

Timeseries fully supports cluster mode and uses Valkey's cluster bus and protobuf for intra-cluster communication.

In cluster mode, Valkey distributes keys according to the hash algorithm of the keyname. This placement of data is not
affected by the presence of the timeseries module or any timeseries indexes. Since timeseries commands operate at the
index level -- not the key level -- valkey-timeseries is responsible for the distribution of data, performing
intra-cluster RPC
to execute commands as needed. Thus, the application interface to valkey-timeseries operates the same in cluster and
non-cluster mode.

Timeseries uses a simple architecture where every node maintains its own index, which only contains the series
co-resident on that node. Index update operations remain wholly local to a node and will
scale horizontally (save/restore operations also wholly node local). Vertical scaling is also effective because of the
multithreaded architecture.

Query operations are performed by one node of each shard on its local index, and the results are transparently merged to
form a full command response. Query operations are subject to increasing overhead as the cluster shard count increases,
meaning that query operations may scale sub-linearly with increasing shard count.

## Scoping the fan-out: HASHTAG and LOCAL

The commands that fan out (`TS.MGET`, `TS.MRANGE`, `TS.MREVRANGE`, `TS.MDEL`, `TS.QUERYINDEX`, `TS.CARD`,
`TS.QUERYLABELS`, `TS.LABELSTATS`, `TS.LABELNAMES`, `TS.LABELVALUES`, `TS.METRICNAMES`) take two options that narrow
which nodes answer. `HASHTAG tag[,tag...]` asks only the shards owning those hash tags' slots, so series grouped under a
hash tag can be queried without visiting every shard. `LOCAL` asks no other node: the node that receives the command
answers from its own series, as a standalone server would. The two are mutually exclusive, and neither filters series:
they only choose nodes. Both have no effect on a standalone server.

## Aggregation push-down (TS.MRANGE / TS.MREVRANGE)

Because each time series lives entirely on one shard, per-series `AGGREGATION` for `TS.MRANGE`/`TS.MREVRANGE` is
computed shard-side: shards return aggregated buckets instead of raw samples, cutting network transfer and coordinator
CPU roughly by the ratio of samples per bucket. Results are exact for every aggregator type.

`GROUPBY`/`REDUCE` queries are additionally pre-reduced shard-side when the reducer is decomposable (`sum`, `count`,
`countall`, `countnan`, `min`, `max`, `range`, `avg`, `std.p`, `std.s`, `var.p`, `var.s`, including their filtered
variants such as `countif`/`sumif` with an inline condition): each shard ships one partial-state series per (group,
shard), and the coordinator merges and finalizes them per bucket. The remaining reducers (`share`, `all`, `any`,
`none`) fall back to per-series bucket transport; `first`, `last`, `rate`, `irate` and `increase` are not accepted as
reducers. `COUNT` and reversal (`TS.MREVRANGE`) are always applied at the coordinator.

Grouped `TS.MRANGE`/`TS.MREVRANGE` results can differ in trailing floating-point digits between cluster and standalone
deployments, for example with `REDUCE std.s`: the reduction pipelines can accumulate values and combine partial states
in different orders. Bit-for-bit equality is not guaranteed; compare floating-point results with a numerical tolerance.

Multi-aggregation queries (`AGGREGATION avg,max,count …`) participate in both push-downs: per-series buckets travel as
one compressed chunk per aggregation column, and group partials carry one reducer state per column per bucket, reduced
column-wise with the same `REDUCE` type.

`COUNT` is likewise applied shard-side as a head/tail pre-filter bounding transfer to `O(count)` rows per series (or
per group partial) — most valuable for `TS.MREVRANGE … COUNT n` ("last n points") queries. The coordinator always
re-applies `COUNT` as the final authority.

Push-down is always on, with no config to turn it off: the coordinator never aggregates raw samples. `EMPTY` depends on
it, since how far a series fills depends on what it holds outside the query window, which only its shard can see. A
shard answers with exactly the work it was asked for, and the coordinator rejects a share of the wrong shape rather
than repairing it.

TWA always runs on the shard that owns the series, because its calculation needs samples outside
the query window.

Time-weighted range aggregation (`AGGREGATION twa`) integrates straight lines
between samples over each bucket's covered time. See
[TS.RANGE](commands/ts.range.md#time-weighted-average) for its NaN and gap rules.
Grouped reads calculate each source's TWA before reducing equal bucket
timestamps. Grouped reverse queries calculate forwards and reverse the reduced
rows; `REDUCE twa` is invalid because simultaneous values have no elapsed time.
Scalar JOIN results use the same TWA calculation. Matching precedes clipping:
neighbors are actual joined points, and ASOF can match a right-hand sample
outside the requested window. TWA JOIN therefore reads both retained source
timelines; ordinary JOIN reads the requested source ranges.

TWA compaction rules keep the same resumable integral between writes. Closing a
bucket supplies its first raw outside point; corrections rebuild the bucket
with the same calculation and refresh dependent neighboring buckets. Cascades receive actual rewritten
and removed destination buckets, preserving each rule's immediate-source math.
See [TS.CREATERULE](commands/ts.createrule.md) for publication and LATEST rules.
