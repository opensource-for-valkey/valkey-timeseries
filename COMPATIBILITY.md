# Valkey TimeSeries Compatibility

## Goal

The Valkey TimeSeries module aims to enable applications currently built against the RedisTimeSeries module to run against Valkey TimeSeries with little or no application-side change. Concretely, a developer who has written an application using standard RedisTimeSeries client libraries and command syntax should be able to point that application at a Valkey deployment running the Valkey TimeSeries module and have it continue to function correctly.

Compatibility is framed from the perspective of the application developer. It is not a claim about internal equivalence between the two modules; it is a claim about the contract that applications depend on — the commands they send, the responses they parse, and the query semantics they rely on.

## Non-Goals

The following are explicitly **not** goals of Valkey TimeSeries compatibility with RedisTimeSeries. Differences in these areas are expected and are not considered bugs.

**Binary, on-disk, and replication-stream format compatibility.** The serialized representation of a time series — including RDB payloads, AOF records, any internal persistence format, and the byte-level representation used on the replication stream between primary and replica nodes — is an implementation detail of Valkey TimeSeries. It is not expected to match RedisTimeSeries' format, and no tooling is provided to read or write one format from the other. In particular, a Valkey TimeSeries primary cannot replicate state to a RedisTimeSeries replica, nor the reverse; cross-module replication topologies are not supported.

**Internal and source-level parity.** Valkey TimeSeries does not attempt to match RedisTimeSeries's internal APIs, module hooks, source structure, threading model, or internal data structures (chunk layout, index structures, and so on). Code that depends on RedisTimeSeries internals — rather than on its public command surface — is out of scope.

**Performance characteristics.** Latency, memory footprint, throughput, ingestion rate, and scaling behavior are driven by Valkey TimeSeries' own implementation choices and may differ from RedisTimeSeries in either direction. Applications should not assume performance parity, and tuning guidance developed against RedisTimeSeries may not transfer.

**Error message text parity.** The exact wording of error strings returned to clients is not guaranteed to match RedisTimeSeries. The _semantic_ error conditions — that is, which operations fail and under what circumstances — are expected to align where command and query compatibility applies, but the human-readable text of error responses may differ.

**Security Architecture.** Valkey TimeSeries's security architecture is somewhat more restrictive than RedisTimeSeries. Valkey TimeSeries enforces a user's ACL keyspace restrictions on label-based, multi-series query operations; RedisTimeSeries applies these restrictions less consistently. What a user whose key permissions are narrower than the set of matching series gets depends on the command: `TS.MGET`, `TS.MRANGE`, `TS.MREVRANGE`, `TS.QUERYINDEX`, and `TS.CARD` with a `FILTER` fail with a permission error if any matching series is unreadable, where RedisTimeSeries's `TS.QUERYINDEX` lists the unreadable keys (the error does show that some matching series exists); `TS.QUERYLABELS` silently omits unreadable series, so label names/values belonging only to them never appear in the result; the label-discovery commands (`TS.LABELNAMES`, `TS.LABELVALUES`, `TS.METRICNAMES`, `TS.LABELSTATS`) and `TS.CARD` without a `FILTER` require read access to every key.

Commands that name their keys are also stricter about read-only and write-only key permissions (`%R~` and `%W~`). Valkey TimeSeries requires write permission for every command that changes a key, read permission for every command that returns its data or metadata, and both for `TS.INCRBY` and `TS.DECRBY`, whose result depends on the stored value (the server's own `INCRBY` requires both as well). RedisTimeSeries 8.12 accepts either permission for some of these commands:

| Key permission | Accepted by RedisTimeSeries, refused by Valkey TimeSeries |
| --- | --- |
| Read only (`%R~`) | `TS.ALTER`, `TS.DEL`, `TS.INCRBY`, `TS.DECRBY`, `TS.DELETERULE` |
| Write only (`%W~`) | `TS.INCRBY`, `TS.DECRBY`, `TS.GET`, `TS.INFO`, `TS.READ` |

Users granted full access to a key (`~`) are not affected.

## Expected Compatibility

This section describes the areas where Valkey TimeSeries intends to behave the same as RedisTimeSeries from an application's point of view. **Observable differences in these areas are considered bugs.** If an application written against RedisTimeSeries produces different results, fails where it previously succeeded, or succeeds where it previously failed in any of the following dimensions, that is a defect in Valkey TimeSeries and should be reported as such.

The contract applies only to features that Valkey TimeSeries actually implements. Valkey TimeSeries may not include every feature of RedisTimeSeries. An application that attempts to use a RedisTimeSeries feature Valkey TimeSeries does not support will receive an error — typically indicating that the command, option, or argument is not recognized or not implemented. That error is the intended behavior and is **not** a compatibility bug. The supported surface may also _exceed_ RedisTimeSeries: Valkey TimeSeries adds new commands and options, or accepts combinations of existing elements that RedisTimeSeries rejects (see [Extensions](#extensions) below). The authoritative source for which features are supported is the Valkey TimeSeries documentation and the release notes for the specific release of Valkey TimeSeries being deployed; those should be consulted to determine the supported surface.

### Command and argument syntax

The set of commands exposed by the module, their argument ordering, their flag and option names, and the shape of their replies are expected to match RedisTimeSeries. This includes series-management commands (e.g. `TS.CREATE`, `TS.ALTER`, `TS.DEL`), the compaction-rule commands (`TS.CREATERULE`, `TS.DELETERULE`), ingestion commands (`TS.ADD`, `TS.MADD`, `TS.INCRBY`, `TS.DECRBY`), and query commands (`TS.GET`, `TS.MGET`, `TS.RANGE`, `TS.REVRANGE`, `TS.READ`, `TS.MRANGE`, `TS.MREVRANGE`, `TS.NRANGE`, `TS.NREVRANGE`, `TS.INFO`, `TS.QUERYINDEX`, `TS.QUERYLABELS`). Applications using standard RedisTimeSeries client libraries should be able to issue these commands unmodified and receive replies they can parse with existing response handlers.

`TS.READ` carries one deliberate metadata difference from RedisTimeSeries 8.10: its key specification declares `RO` **and** `ACCESS`, where the reference declares `RO` alone. `ACCESS` is the semantically correct flag for a command that returns key data to the caller, it matches every other read command in this module, and dropping it would weaken ACL key-permission checking. The difference is not observable in the reply to any command.

The `twa` aggregator is supported by range queries, including filtered neighbors,
reverse reads, mixed columns, EMPTY interpolation, and per-series calculation
before GROUPBY/REDUCE, and by compaction rules. A reverse read returns the forward
read's rows newest first; RedisTimeSeries walks buckets backwards and can report
other values next to NaNs (DIV-0073). Large finite values stay finite where
RedisTimeSeries overflows to inf (DIV-0072). Every other aggregator
RedisTimeSeries documents is supported, alongside this module's own
[extensions](#extensions).

TWA compaction appends match the reference's streaming calculation. Corrections
and deletions rebuild using the same bucket math and refresh neighboring buckets
whose endpoints changed. A deletion removing no samples leaves the cached result
unchanged; emptying a source clears its unfinished state. RedisTimeSeries 8.12
has cache-dependent mutation anomalies, including finite values becoming NaN or
roughly `1.98e19` after a no-op deletion. These deliberate differences are pinned
per engine as DIV-0071; owner sign-off is pending for the introducing PR.

### Query language and semantics

The query surface accepted by the range and multi-series commands — including label matchers in `FILTER` (`label=value`, `label!=value`, `label=(v1,v2)`, `label!=(v1,v2)`, and presence/absence forms), the `AGGREGATION` clause and its bucketing options (`ALIGN`, `BUCKETTIMESTAMP`, `EMPTY`), `FILTER_BY_TS`, `FILTER_BY_VALUE`, `COUNT`, `WITHLABELS` / `SELECTED_LABELS`, the `GROUPBY` / `REDUCE` grouping applied by `TS.MRANGE`, and the `EXCLUDEEMPTY` flag it and `TS.MREVRANGE` accept — is expected to match RedisTimeSeries. A query that returns a given set of series and a given set of aggregated samples against RedisTimeSeries should return the same series and the same samples against Valkey TimeSeries for equivalently configured series.

Samples within a single series are always returned in timestamp order (ascending for `TS.RANGE`/`TS.MRANGE`, descending for `TS.REVRANGE`/`TS.MREVRANGE`), so that ordering is part of the contract. The order in which _distinct series_ appear in a multi-series reply, however, is not inherently defined: `TS.MRANGE`, `TS.MGET`, and `TS.QUERYINDEX` may list matching series in any order, and that order may differ between the two modules. Equivalence in those cases means the same _set_ of series, not the same sequence. Differences in the ordering of series in a multi-series reply are not considered compatibility bugs. Likewise, the order of the distinct label names/values returned by `TS.QUERYLABELS` is not defined — only the set matters.

### Data model

`TS.QUERYINDEX` preserves key names as raw bytes in both standalone and cluster replies,
including invalid UTF-8 and interior NUL bytes. Distinct byte strings remain distinct keys.

The data model — series identified by a Valkey key, each holding a sequence of (timestamp, value) samples plus a set of label name/value pairs, governed by per-series properties such as retention period, chunk size, chunk encoding (`COMPRESSED` / `UNCOMPRESSED`), duplicate-sample policy, and rounding (`DECIMAL_DIGITS` / significant digits) — is expected to match RedisTimeSeries. Compaction rules created with `TS.CREATERULE` (the aggregation type, bucket duration, and alignment) and the label semantics used to select series in queries are expected to behave the same way. Series and rules configured for RedisTimeSeries should produce equivalent behavior when created against Valkey TimeSeries.

### A note on stricter input validation

In some cases RedisTimeSeries silently accepts extraneous or malformed syntax — for example, unrecognized trailing arguments or filter fragments that do not conform to the documented grammar — and returns a successful reply. Valkey TimeSeries may be stricter: in these cases it may reject the input with an error rather than accept it. This stricter validation is an intentional choice and is **not** considered a compatibility bug, even though it falls on a surface that is otherwise expected to be compatible. Applications that have been relying (knowingly or not) on RedisTimeSeries's tolerant parsing will need to clean up the offending call sites as part of migration.

Label names are one such case: a label name may not contain `=` (DIV-0063). RedisTimeSeries stores `LABELS a=b 2`, but no filter can select that label on either engine: RedisTimeSeries returns nothing for `a=b=2`, and Valkey TimeSeries rejects that filter as malformed. Every command that applies `LABELS` (`TS.CREATE`, `TS.ALTER`, and `TS.ADD`, `TS.INCRBY`, `TS.DECRBY` when they create the series) rejects such a name with `TSDB: label name must not contain '='`. So do `TS.ADDBULK`, whether or not the series exists, and `RESTORE` of a payload that carries one. When `TS.ADD`, `TS.INCRBY` or `TS.DECRBY` writes to an existing series, its creation options, `LABELS` included, are ignored without being checked, as on RedisTimeSeries. Label *values* may contain `=`, and `METRIC` names could never contain it.

No label name or value may contain a NUL byte (DIV-0068). RedisTimeSeries stores one but cuts it at the NUL in its label index: a series labelled `a=b\0c` is matched by `a=b`, one labelled `a\0b=v` by `a=v`, a filter value is cut the same way, and a filter that names `a\0b` fails to parse. Here the label index stores `name=value` with a NUL terminator so that no key is a prefix of another, which its radix tree requires; before this rule a single `TS.CREATE` with such a label aborted the server. Every command that applies `LABELS` or `METRIC` (including a `\x00` escape in `METRIC`) rejects it with `TSDB: label name must not contain a NUL byte` or `TSDB: label value must not contain a NUL byte`, and so does `RESTORE` or a slot import of a payload that carries one. A `FILTER` holding a NUL, in a label name (as on RedisTimeSeries) or in a value (which RedisTimeSeries cuts at the NUL), is a parse error: no label can match it, and a negated matcher such as `a!=b\0c` would otherwise select every series, `TS.MDEL` included. An RDB or AOF the server wrote itself (including a replayed `TS.ALTER`) still loads such a label: it is kept, counted as tolerated, and left out of the label index, so it never blocks a valid label.

Basic `FILTER` matchers (`label=value`, `label!=value`, `label=(v1,v2)`) are another (DIV-0065). Both engines read them raw: the label is the text before the operator and the value the text after it, untrimmed, with quotes, `#`, spaces and non-ASCII text as ordinary characters. A value that contains `=`, `,`, `(` or `)` outside the list form, an empty list `()`, and an empty label name are rejected here. RedisTimeSeries accepts them with no consistent meaning: `e=x=y` is read as `e=x`, `e=p,q` and `t=()` match nothing, and `=1` matches every series. To match such a value, use the Prometheus-style form, where values are quoted strings (`{e="x=y"}`).

Some inputs have limits that RedisTimeSeries does not have, because one command could otherwise make every later write or query of a series arbitrarily expensive. A series holds at most 128 labels: `LABELS` with more pairs, or a `METRIC` with more labels counting `__name__`, is refused with `TSDB: too many labels` by every command that applies them, and nothing is created or changed. RedisTimeSeries 8.12 accepted 100,000 labels on one series, the most tried, through `TS.CREATE`, and 20,000 through `TS.ADD`, `TS.ALTER` and `TS.INCRBY`. A series may be the source of at most 8 live compaction rules (rules whose destination was deleted or now has another source do not count), a chain of rules may hold at most 8 (RedisTimeSeries does not allow a destination to be a source at all), and the tree of rules under one top series at most 64. RedisTimeSeries 8.12 accepted 5,000 rules on one source, the most tried. `ts-compaction-policy` refuses more than 8 unfiltered policies, which would apply to every series (RedisTimeSeries 8.12 accepted 1,000 and gave each new series 1,000 rules); when filtered policies overlap on one key, the series gets the first 8 that apply and the rest are skipped with a warning and counted in `compaction_policy_skipped_total`. A policy destination that would hold more than 128 labels (its source's, plus `aggregation`, `time_bucket` and, for a filtered aggregation, `condition`) is skipped and counted the same way. A refused `TS.CREATERULE` leaves both series as they were. An RDB or AOF the server wrote itself still loads a series with more labels or rules than these limits allow.

Numeric operands go the other way (DIV-0066). `FILTER_BY_VALUE` bounds and the `IGNORE` value difference are read like RedisTimeSeries reads them, including a leading zero as decimal (`010` is 10) and `0x` hex, but Valkey TimeSeries also accepts unit suffixes (`5m` = 5,000,000, `1k`, `4kb`), `_` digit separators (`1_000`) and `0b`/`0o` prefixes, which RedisTimeSeries rejects. `CHUNK_SIZE` takes the same forms, plus a sign or an integral float (`256.0`), where RedisTimeSeries takes only a plain decimal integer. The one form RedisTimeSeries accepts and Valkey TimeSeries rejects is a C99 hex float (`0x1p3`).

### A note on label ordering within returned series

When a multi-series command returns labels (via `WITHLABELS` or `SELECTED_LABELS`), the order in which the label name/value pairs appear for a given series is not guaranteed to match between RedisTimeSeries and Valkey TimeSeries. The _set_ of labels returned for each series is expected to match; the sequence in which those labels are laid out inside the reply may differ. This is **not** considered a compatibility bug.

### A note on floating-point precision

Floating-point arithmetic is inherently imprecise, and the observable result of a floating-point computation depends on the order in which individual operations are performed. Valkey TimeSeries and RedisTimeSeries do not guarantee that floating-point operations — including the arithmetic involved in aggregations and downsampling, `FILTER_BY_VALUE` comparisons, `INCRBY` / `DECRBY` accumulation, and the conversions performed when parsing floating-point values from text or formatting them back into text — are executed in the same order. Small numerical differences between the two modules on otherwise-equivalent inputs should be expected, and are **not** considered compatibility bugs. Applications that compare floating-point results for exact equality, or that depend on the exact textual representation of a floating-point value round-tripped through the module, should be reworked to tolerate small numerical differences.

This tolerance covers differences attributable to _operation ordering_ — the last few digits of a result. It is deliberately narrow, and it should not be read as a general licence for the two modules to return arbitrarily different numbers. Outside the two aggregation surfaces described below, a numeric result that differs by more than rounding is a compatibility bug and should be reported as one. Where the two modules disagree by a wide margin because RedisTimeSeries computes a quantity with a numerically unstable algorithm, that is a *value* divergence rather than a precision difference, is bounded to a named surface, and is documented explicitly under [Variance and standard-deviation aggregations](#variance-and-standard-deviation-aggregations) and [Sum and average accumulation](#sum-and-average-accumulation).

## Intentional Incompatibilities

This section describes areas where Valkey TimeSeries intentionally diverges from RedisTimeSeries. Divergences here are by design and will not be treated as defects. Where possible, each item is described in terms of _what differs_, _why_, and _what migration impact to expect_.

### Configuration

**What differs.** The module's configuration surface — including configuration parameter names, how they are set, and how they are queried — does not match RedisTimeSeries's. RedisTimeSeries takes its configurables (for example `RETENTION_POLICY`, `CHUNK_SIZE_BYTES`, `DUPLICATE_POLICY`, `ENCODING`, `NUM_THREADS`, `COMPACTION_POLICY`) as `MODULE LOAD` / `MODULE LOADEX` arguments. Valkey TimeSeries exposes its configurables through Valkey's native configuration machinery (`CONFIG GET` / `CONFIG SET`) under `ts-`-prefixed names — for example `ts-retention-policy`, `ts-chunk-size-bytes`, `ts-duplicate-policy`, `ts-encoding`, `ts-num-threads`, and `ts-compaction-policy`.

`ts-compaction-policy` reads every RedisTimeSeries policy the same way (`m` is milliseconds and `M` minutes in a policy duration) and additionally accepts compound, fractional and bare-number durations and the `ms`, `w` and `y` units, which RedisTimeSeries rejects (DIV-0067).

**Why.** Valkey TimeSeries intentionally uses Valkey's native configuration machinery so that its configurables are managed the same way as the rest of the server's configurables, rather than through a module-specific, parallel surface. Several parameters that RedisTimeSeries can only set at load time become runtime-adjustable through `CONFIG SET` (those that must be fixed at startup, such as `ts-num-threads`, remain immutable). This is a design choice about where configuration lives, not a limitation of any underlying format.

**Migration impact.** Configuration files and any automation that sets module parameters via `MODULE LOAD` / `MODULE LOADEX` arguments will need to be rewritten against the Valkey TimeSeries configuration surface, using `CONFIG GET` / `CONFIG SET` or the equivalent mechanism exposed by the managed service provider, and the parameter names need to be updated to their `ts-` equivalents. Applications that only consume configuration indirectly — through the default behavior of the module — are not affected.

### INFO metrics (global `INFO` and per-series `TS.INFO`)

**What differs.** The metrics emitted by Valkey TimeSeries — both the global module-level metrics reported by `INFO` and the per-series metrics reported by `TS.INFO` — do not match RedisTimeSeries's metric set name-for-name.

**Why.** Because Valkey TimeSeries's implementation differs from RedisTimeSeries's, some RedisTimeSeries metrics simply have no meaningful equivalent in Valkey TimeSeries (and, conversely, Valkey TimeSeries exposes metrics — for example around its indexing and cluster-fanout machinery — with no RedisTimeSeries counterpart). Matching the RedisTimeSeries metric set verbatim would foreclose Valkey TimeSeries's ability to report meaningfully on its own behavior.

**Migration impact.** Monitoring dashboards, alerting rules, and any operational tooling that scrapes RedisTimeSeries metric names will need to be re-pointed at the Valkey TimeSeries equivalents or adapted to the Valkey TimeSeries metric set. Application code that parses `TS.INFO` should be reviewed as well (see the Migration Guide). Applications that do not consume these metrics programmatically are not affected.

### Cluster and sharding behavior

**What differs.** Not the observable result. Both modules resolve label-based multi-series commands — `TS.MRANGE`, `TS.MREVRANGE`, `TS.MGET`, `TS.QUERYINDEX` — across every shard of a cluster; Redis documents these as "cross-slot (all shards)" in each of its clustered configurations, and RedisTimeSeries has coordinated the fan-out itself since v1.6 (before which it required RedisGears loaded alongside the module). An application issues one command and receives a cluster-wide result on either module. What differs is the mechanism and the failure surface it exposes:

- Valkey TimeSeries fans out over Valkey's native cluster bus. There is no separate coordinator component, no additional network port, and no module-level shared password — RedisTimeSeries required `OSS_GLOBAL_PASSWORD` on every cluster node prior to its 8.0 release, which replaced it with an internal shared-secret mechanism.
- Valkey TimeSeries bounds each fan-out with the `ts-fanout-command-timeout` configurable and returns an error when a consistent cluster-wide view cannot be established within it. This is a reply an equivalent RedisTimeSeries deployment need not produce. A fan-out to a shard with no node the coordinator can reach (every candidate flagged `fail`/`fail?`, or without a cluster-bus link) is refused at once with `TSDB: a multi-shard command failed because a shard has no reachable node: …` instead of waiting out that timeout.
- A fan-out read also probes the nodes it is waiting on, so a node that has stopped answering fails it early instead of at `ts-fanout-command-timeout`. A node that has not answered within `ts-fanout-probe-interval` (default 250 ms; `0` turns probing off, otherwise 50 ms to 5 s) is sent a liveness probe, and again that long after each reply saying it still has the request. A probe left unanswered for `ts-fanout-probe-timeout` (default 1750 ms; 100 ms to 60 s) fails the read with `TSDB: a multi-shard command failed because a shard has no reachable node: node <ip:port> did not answer a liveness probe within <timeout> ms`. A node that answers that it no longer tracks the request fails the read at once with `TSDB: a multi-shard command failed because a node lost track of its share: node <ip:port> no longer tracks the request and its answer never arrived`. Either error says nothing about whether the node ran its share. A `CONFIG SET` of either setting applies to fan-outs started after it. Probing is effective only while `ts-fanout-probe-interval` plus `ts-fanout-probe-timeout` is less than `ts-fanout-command-timeout`: 2000 ms with the defaults against the 5000 ms default command timeout, so with the defaults a command timeout of 2000 ms or less is never probed. Writes such as `TS.MDEL` are not probed and wait out the timeout as before. The cost is a false failure: a node whose main thread is held for longer than the probe timeout (heavy reads, a long Lua script, a large `DEL`, a slow `fork()` for `BGSAVE` or an AOF rewrite on a large dataset) cannot answer a probe, so it is reported unreachable although it would have answered within the command timeout. A coordinator whose own main thread stalls that long can fail its reads the same way, since a probe's expiry is measured on the coordinator. A node's probe reply also travels behind its own answer on the same cluster-bus link, so if a large answer takes longer than the probe interval plus the probe timeout to arrive (a multi-MB reply on a slow link, or a node whose busy main thread drains its link slowly), the read fails as if the node were silent. Raise `ts-fanout-probe-timeout`, or set `ts-fanout-probe-interval` to `0`, if that happens.
- Upgrade a cluster to the first build that probes with probing off. A node without probing drops a probe unanswered, which looks like silence. An upgraded node sends a probe for any read whose share an older peer takes longer than the probe interval (250 ms by default) to answer, and fails that read once the probe has gone unanswered for the probe timeout (about 2 s after the read started, with the defaults), unless the share's answer arrives first. Start each upgraded node with `ts-fanout-probe-interval 0` as a module load argument (`loadmodule /path/to/libvalkey_timeseries.so ts-fanout-probe-interval 0`), so there is no moment at which it probes an older peer. Once every node runs the new build, run `CONFIG SET ts.ts-fanout-probe-interval 250ms` on every node, and drop the argument so a restart does not turn probing off again. Downgrading is the reverse: before the first node is downgraded, run `CONFIG SET ts.ts-fanout-probe-interval 0` on every node, put the `ts-fanout-probe-interval 0` argument back on every node so a node restarted on the new build does not probe again, and wait one `ts-fanout-command-timeout` so reads that started with probing on have finished.
- ACL keyspace restrictions are enforced on the fanned-out result (see _Security Architecture_ under Non-Goals).
- Valkey TimeSeries assumes that a user's ACL rules for time-series commands, keys and databases are the same on every node of a cluster. Rules that differ between nodes are a misconfiguration: a multi-series command would see different data depending on which shard holds it. As a safeguard, on Valkey 9.1 and later each shard also checks the caller's access to the request's database (`db=`, `alldbs`, `resetdbs`) against its own rules, so an obvious mismatch (a database granted on the coordinator but on no selector of some shard) fails the command instead of returning that shard's data. The safeguard does not tie the database to the selector that grants the command or keys, so it does not catch every mismatch, and it is no substitute for identical rules. Redis has no database-level ACL rule, so this has no RedisTimeSeries counterpart.

Valkey TimeSeries reads each shard's `TS.QUERYINDEX` and `TS.QUERYLABELS` matches in batches,
releasing the module lock between batches. This is not a point-in-time snapshot of a shard:
later batches can see renames and sample writes, deleted series are skipped, and series created
after planning are not included. Large standalone `TS.QUERYINDEX`, `TS.QUERYLABELS` and `TS.MGET` reads,
and `TS.CARD` counts that check each matching series, are read the same way on background workers (see
_Standalone background reads_ below).

Requirements common to both modules are unchanged and are not part of this divergence: a compaction rule is a two-key operation whose source and destination must occupy the same hash slot (`TS.CREATERULE`, `TS.DELETERULE`, and any default compaction policy in a clustered deployment), and `TS.MADD` operates within a single slot. Hash tags remain the mechanism for both. A default compaction policy whose destination would land in another slot than its source (an untagged source key) is not applied in Valkey TimeSeries: the source is created without that rule, and the skip is logged and counted (`ts_compaction_policy_skipped_total`), rather than the destination being created where the cluster cannot reach it.

**Why.** Using the cluster bus keeps fan-out inside the machinery an operator already runs, secures, and monitors, rather than introducing a parallel transport with its own ports and credentials to distribute. The timeout is the consequence of that choice being made explicit: a scatter/gather across shards can fail partially, and reporting that as an error is preferred to returning a silently incomplete result set.

**Migration impact.** For deployments on a current RedisTimeSeries, there is generally no application-side fan-out to remove — the module was already doing it. What may exist is *workarounds*: per-shard query-and-merge logic written against a pre-1.6 deployment, or hash-tag co-location adopted solely to keep a multi-series query on one shard. Neither breaks, and both can be retired. Two things do need attention: any `OSS_GLOBAL_PASSWORD` provisioning is obsolete and should be removed from deployment automation, and callers of multi-series commands must handle the fan-out timeout error, and the liveness-probe errors above, rather than treating them as an empty result. Deployments with cluster mode disabled are unaffected by the fan-out behavior, regardless of whether they are a single node or a primary with replicas; large `TS.QUERYINDEX`, `TS.QUERYLABELS`, `TS.MGET` and `TS.CARD` reads on such a deployment have a difference of their own, described under _Standalone background reads_.

### Standalone background reads (`TS.QUERYINDEX`, `TS.QUERYLABELS`, `TS.CARD`, `TS.MGET`)

**What differs.** On a server with cluster mode disabled, a `TS.QUERYINDEX` or `TS.QUERYLABELS` read of more than 512 series, or a `TS.CARD` count that checks more than 512 series, runs on a bounded pool of background workers instead of on the main thread. So does a `TS.MGET` whose matching series, times two plus the labels it replies per series, exceed 1,024: more than 512 series without labels, 256 with two `SELECTED_LABELS`, or 85 with `WITHLABELS`, which is counted as ten labels. `TS.CARD` checks each matching series when it has `FILTER_BY_RANGE`, or when it has a `FILTER` and the module cannot confirm that the caller may read all keys (see [`TS.CARD`](docs/commands/ts.card.md)). When every selector is an `=` or `!=` match on non-empty values (or, for `TS.QUERYLABELS`, `FILTER` is omitted), the match count is exact. A `TS.QUERYLABELS` without `FILTER` from a user who may read every key opens no series: it is answered from the label index, and runs in the background when it scans more than 8,192 index entries. Other selectors (regular expressions, prefix and substring matches, empty values) are sized by how many series the database indexes. A background read releases the module lock between batches of series, which has two observable consequences:

- The reply is not a point-in-time snapshot of the database. Later batches can see renames and sample writes, deleted series are skipped, and series created after the read was planned are not included. If a series is renamed, during the read, to a key that an earlier batch already returned, that key appears twice: in a RESP3 `TS.MGET` reply, as a repeated map key, of which most clients keep only one. Access checks are unchanged: `TS.QUERYLABELS` still omits series the caller may not read, and `TS.QUERYINDEX`, `TS.CARD` and `TS.MGET` still require read access to every matching series.
- Except for `TS.MGET`, which then runs on the main thread, the command can fail when the workers' queue is full, with `TSDB: <read>: too many queued jobs (limit 256)`, where `<read>` is `series query` (`TS.QUERYINDEX`), `label query` (`TS.QUERYLABELS`) or `series count` (`TS.CARD`). The queue is shared by all these reads, `TS.MGET` included, and with `TS.OUTLIERS`, `TS.JOIN`, `TS.LABELSTATS` and the label-search extensions, so long outlier jobs or a burst of large reads can delay another large read or cause it to be refused. A read whose client disconnects ends early: it does not start, or stops at the next batch. This is a reply an equivalent RedisTimeSeries deployment need not produce.

Smaller reads, `TS.CARD` without `FILTER_BY_RANGE` when the module can confirm that the caller may read all keys, and any of these commands issued inside `MULTI`, a script, or a module call, run inline on the main thread in one lock hold, as before.

**Why.** A read that resolves or opens every matching series holds the server for as long as it runs; on a large database that stalls every other client. Moving it off the main thread, a batch at a time, keeps the server responsive. The bounded queue is the consequence of doing so without letting a burst of large reads queue without limit.

**Migration impact.** Applications that issue these commands, other than `TS.MGET`, against large standalone deployments should treat the queue-full error as transient and retry, rather than as an empty result. Applications that need the reply to reflect a single instant should issue the command inside `MULTI`, which keeps it in one lock hold. Small datasets, and filters narrow enough to match at most 512 series by equality (fewer for a `TS.MGET` that replies labels, as above), are unaffected.

### Standalone background `TS.MRANGE` (`TS.MREVRANGE`)

**What differs.** On a server with cluster mode disabled, a `TS.MRANGE` or `TS.MREVRANGE` read is answered off the main thread when answering it would hold the main thread long enough to pay for the hand-off (about 0.35 ms, estimated from the series, labels and samples it returns), or when other clients' range reads are arriving at the same time. The matching series are copied under the command, so the reply is the same point-in-time answer an inline read gives; decoding, `GROUPBY` reduction and the reply then run on a bounded pool of background workers. Meanwhile the client is blocked, which is visible to an operator:

- `CLIENT LIST` and `CLIENT INFO` show the client with `flags=b`, and `INFO clients` counts it in `blocked_clients`. Alerts and dashboards that treat `blocked_clients` as a backlog of blocking-list or stream readers will also count these reads.
- `CLIENT UNBLOCK` does not release such a client: the read has no timeout to end it early. `CLIENT KILL` does, and stops the decode.
- `INFO commandstats`, latency tracking and the slow log count the time the read spends being decoded and answered, as for an inline read. Time spent waiting for a worker is not counted, as a blocking command's wait never is.
- The workers' load is reported by `exec_mrange_queued`, `exec_mrange_running` and `exec_mrange_rejected_total` in `TS._DEBUG METRICS`. A read that finds the queue full is answered on the main thread instead, never refused.

A read inside `MULTI`, a script, or a module call is always answered inline on the main thread.

**Why.** Decoding and writing a large multi-series reply on the main thread stalls every other client for as long as it runs. Answering it in the background keeps the server responsive; the blocked state is how a module answers a client from another thread.

**Migration impact.** None for applications: the reply and its ordering are unchanged. Operators who monitor `blocked_clients` should expect it to rise during range reads, and can tell these clients apart by the command (`cmd=ts.mrange` or `cmd=ts.mrevrange`) in `CLIENT LIST`.

### Persistence and on-disk format

**What differs.** The persistence format used to store series state (across RDB, AOF, and any internal format) does not match RedisTimeSeries's.

Within Valkey TimeSeries, the module writes and reads encoding version 1. Until
the first release, formats change in place, without a version bump: RDB, DUMP
and AOF data written by an older build may fail to load or decode incorrectly.
Re-ingest it from source data instead (see the README).

In a cluster, run every node on the same build, upgrading all of them together.
Nodes exchange encoded chunks during fan-out, so a mixed-build cluster can
return wrong query results instead of an error.


**Why.** The on-disk format is an internal implementation detail and is not part of the compatibility contract. Fixing it would constrain Valkey TimeSeries's ability to evolve its storage, chunk-encoding, and recovery strategies independently of RedisTimeSeries.

**Migration impact.** RedisTimeSeries RDB files cannot be loaded directly by Valkey TimeSeries, and vice versa. RDB/DUMP migration is explicitly not on the roadmap: the formats are incompatible and no conversion tooling is planned. Migrations between the two must rebuild series from the underlying data, not by copying persisted data. Two working recipes:

- **Export / re-ingest:** for each series, read the samples with `TS.RANGE key - +` (and the metadata with `TS.INFO`), recreate the series on the target with `TS.CREATE` (labels, retention, duplicate policy, chunk settings) plus its `TS.CREATERULE` rules, then bulk-load the samples with `TS.MADD`.
- **Live dual-write:** during a cutover window, write new samples to both deployments while backfilling history with the export/re-ingest recipe, then switch reads.

The failure modes are deliberately defined and tested rather than left to chance (both modules register the same `TSDB-TYPE` type name, so a payload can *reach* the wrong module): `RESTORE` of a RedisTimeSeries `DUMP` payload into Valkey TimeSeries fails with a clean error and creates no key; starting Valkey TimeSeries on a RedisTimeSeries RDB file is refused with a clear log message; and the module's own encoding-version guard rejects any foreign `TSDB-TYPE` payload even when the server-level RDB version check would admit it (for example, an RDB produced by RedisTimeSeries on an older Redis). The reverse direction is outside this project's control; as observed against RedisTimeSeries 8.10, a Valkey TimeSeries payload is rejected there cleanly, with no key created — currently at the server's envelope check (`DUMP payload version or checksum are wrong`) rather than by the module, because the payload carries a newer RDB version than the reference accepts. The specific text is server wrapping and is not part of the compatibility contract; what is pinned is that the rejection is clean.

### Compaction rules across `DUMP`/`RESTORE`

**What differs.** A compaction rule survives `DUMP` and `RESTORE` of either or both of its series under their own keys (DIV-0061), in either compatibility mode. This covers `RESTORE ... REPLACE` in place, and the per-key `DUMP` + `RESTORE` that `MIGRATE` performs during resharding. `TS.INFO` keeps reporting the rule on both ends, and samples written to the source keep compacting into the destination. RedisTimeSeries 8.10 drops the rule on both ends: afterwards neither key reports it and the destination stops receiving output. A series restored under a *different* key behaves the same on both modules. It is not attached to the original's rule, and it can take a new `TS.CREATERULE` as a source or a destination.

**Why.** A rule names its source and destination by key, so it stays attached to the series wherever the key goes: slot migration, replication and AOF replay. Losing the rule on `RESTORE` would silently stop a rollup whenever a slot moves between nodes.

**Migration impact.** Only applications that relied on `RESTORE` detaching a series from its rule are affected. After restoring, remove any rule that should not carry over with `TS.DELETERULE`.

### Variance and standard-deviation aggregations

**What differs.** The four variance-family aggregators — `std.p`, `std.s`, `var.p`, `var.s` — can return substantially different values on the two modules for the same samples. RedisTimeSeries evaluates them with the textbook sum-of-squares identity, `E[x²] − E[x]²`; Valkey TimeSeries accumulates in a numerically stable form and returns the mathematically correct result. The identity fails in two distinct regimes, and in both the difference is categorical rather than a matter of trailing digits:

- **Overflow (DIV-0022).** When any sample magnitude exceeds `sqrt(DBL_MAX)` (≈ 1.34e154), squaring it overflows to `+Inf`, the `Inf − Inf` term yields `NaN`, and RedisTimeSeries returns `NaN` for the whole bucket. Valkey TimeSeries returns the true value. For example, `std.p` over the single sample `1.7976931348623157e308` is `NaN` on RedisTimeSeries and `0` on Valkey TimeSeries — a single sample has zero variance. The boundary is exact: `1e150` squares to a finite `1e300` and both modules agree; `1e200` overflows and they diverge.
- **Cancellation (DIV-0024 … DIV-0029).** Staying below the overflow boundary is *not* sufficient for agreement. Whenever a bucket's samples are close together relative to their magnitude, the two terms of the identity agree to within `f64` precision and the subtraction cancels, losing roughly `(mean/sd)² × DBL_EPSILON` of relative accuracy at *any* magnitude. Measured against RedisTimeSeries 8.10: samples `{100, 100.1}` disagree at ~1e-10 relative; `{100, 100.0001}` at 2.2e-4; `{12345.6789, 12345.679}` returns `NaN` on RedisTimeSeries — nine orders of magnitude below the overflow boundary. Where the cancellation is total, RedisTimeSeries returns exactly `0` for a sample set whose true deviation is not zero: two samples of `123456789.123456789` and one more than that give `0.5` on Valkey TimeSeries and `0` on RedisTimeSeries. This has been observed from magnitudes of ~1.2e8 upward.

The affected surface is bounded in three ways. Only the variance family computes a sum of squares — `avg`, `sum`, `min`, `max` and the rest do not, so a single sample at `DBL_MAX` agrees on both modules. (Read that as scoped to *this* failure mode. `sum` and `avg` have an unrelated divergence of their own, on the opposite input shape — a bucket that mixes magnitudes — described under [Sum and average accumulation](#sum-and-average-accumulation) below.) The divergence is one-directional: Valkey TimeSeries returns the correct value, so it can only ever replace a RedisTimeSeries `NaN` or a cancelled `0` with a usable number, never the reverse. And it reaches a reply by exactly two routes: an `AGGREGATION std.*|var.*` clause on the read path (`TS.RANGE`, `TS.REVRANGE`, `TS.MRANGE`, `TS.MREVRANGE`), and reading a destination series fed by a `std.*|var.*` compaction rule (which additionally exposes it through `TS.GET` and `TS.MGET`).

**Why.** Matching RedisTimeSeries here would mean deliberately implementing an unstable variance so that a knowingly wrong answer can be returned — degrading a correct result into `NaN`, into exactly `0`, or into a value wrong in its leading digits. Unlike the divergences that `ts-compatibility-mode` gates, there is no second *intended* behavior to select between: one of the two answers is simply incorrect. This is also why the divergence is **not** gated by `strict` (see [Divergences that qualify but are not yet gated](#divergences-that-qualify-but-are-not-yet-gated)) — `strict` reproduces RedisTimeSeries's resolution of genuinely ambiguous cases, not its arithmetic errors.

**Migration impact.** Applications that use `std.p` / `std.s` / `var.p` / `var.s`, either as an `AGGREGATION` argument or via a compaction rule, should expect Valkey TimeSeries to report a different deviation than RedisTimeSeries did for large-magnitude or tightly-clustered samples, and should not treat the RedisTimeSeries value as the baseline to reconcile against. Three specific dependencies need auditing. First, code that special-cases `NaN` from a variance aggregator — treating it as "no data", skipping the bucket, or alerting on it — will stop seeing `NaN` in these cases and needs to handle a real number instead. Second, thresholds, alerting rules, and anomaly detectors tuned against a deviation that RedisTimeSeries cancelled to `0` will begin to see the true non-zero deviation and may fire where they previously did not; these need to be re-tuned against Valkey TimeSeries output rather than carried over. Third, historical values already materialized into a compaction destination under RedisTimeSeries were computed with the unstable identity and are not recomputed by migration — a destination re-ingested from its source will hold corrected values, so a series spanning the cutover can show a step change at the boundary. Applications that do not use the variance family are unaffected.

### Sum and average accumulation

**What differs.** For `sum` and `avg` — as an `AGGREGATION` argument, as a `GROUPBY … REDUCE` reducer, or as the aggregation of a compaction rule — the two modules can return different values for a bucket whose samples differ widely in magnitude (DIV-0039). Valkey TimeSeries accumulates with compensated (Neumaier) summation, which carries the rounding error of each addition forward in a separate term. RedisTimeSeries adds naively, left to right: each small term is absorbed into the rounding of the running total, and once the large terms cancel against each other, what remains is that absorption error rather than the small terms themselves.

Unlike the variance family above, this needs no extreme magnitudes — only a mix of them within one bucket:

| Bucket contents | Valkey TimeSeries | RedisTimeSeries |
| --- | --- | --- |
| `1e150`, `1`, `-1e150` | `1` | `0` |
| `1e16`, `1`, `1`, `-1e16` | `2` | `0` |
| `1e6`, `0.001`, `-1e6` | `0.001` | `1.0000000474974513e-3` |

The third row is the ordinary case: a millisecond added to a counter near one million. Note also that the RedisTimeSeries result is not always `0` — total cancellation gives `0`, partial cancellation gives a non-zero value wrong in its leading digits.

Two properties bound the difference. It is confined to buckets that mix magnitudes: where the samples are within a few orders of magnitude of each other there is nothing to absorb, and the two modules agree exactly. And on inputs this ill-conditioned *neither* result is close to the exact sum — the difference is that Valkey TimeSeries's is reproducible while RedisTimeSeries's depends on the order in which the samples happen to be accumulated (four of the six orderings of the first row give `0`, two give `1`).

**Why.** Matching RedisTimeSeries would mean adopting an accumulation that is both lossier and order-dependent. There would be nothing stable to match: the value to reproduce changes with bucket iteration order and, under `GROUPBY`, with the order the reducer visits series — neither of which either module specifies. As with the variance family, this is not a choice between two intended behaviors, so it is **not** gated by `ts-compatibility-mode strict`; `strict` reproduces RedisTimeSeries's resolution of genuinely ambiguous cases, not its arithmetic error terms.

**Migration impact.** Applications summing or averaging series that mix magnitudes within a bucket — a large baseline with small increments, counters at epoch-nanosecond scale, or any series where large positive and negative values cancel — should expect Valkey TimeSeries to report the small residual that RedisTimeSeries absorbed, most visibly as a non-zero value where RedisTimeSeries returned exactly `0`. As with the variance family, values already materialized into a compaction destination under RedisTimeSeries are not recomputed, so a destination spanning the cutover can show a step change at the boundary. Series whose samples stay within a few orders of magnitude of each other are unaffected.

### Bucket durations close to the 64-bit limit

**What differs.** With a bucket duration close to `9223372036854775807`, Valkey TimeSeries puts samples in the correct bucket (DIV-0062). RedisTimeSeries accepts the same durations, but its bucket arithmetic overflows: samples at `9223372036854775805` and `9223372036854775806` with that duration come back as two rows at timestamp `0`, and samples at `1` and `2` as one row at timestamp `2`. Durations up to `2^61 + 1` were checked and agree.

**Why.** The RedisTimeSeries reply is an overflow artifact. Rejecting these durations would add an error that RedisTimeSeries does not return.

**Migration impact.** None in practice: such a duration spans about 292 million years.

### Log messages

**What differs.** The content, format, severity, and frequency of log messages emitted by Valkey TimeSeries do not match those emitted by RedisTimeSeries. Individual log strings, the events that trigger them, and the structured fields (if any) they carry should all be considered Valkey-TimeSeries-specific.

**Why.** Log output reflects the module's internal implementation, which diverges from RedisTimeSeries's. Attempting to reproduce RedisTimeSeries's log surface verbatim would constrain Valkey TimeSeries's ability to report on events and conditions meaningful to its own implementation, and would produce misleading messages for events that do not correspond to anything in RedisTimeSeries.

**Migration impact.** Log-scraping rules, alerting triggers keyed on specific log strings, log-shipping parsers, and runbooks that instruct operators to look for particular RedisTimeSeries log phrases all need to be reviewed and updated against Valkey TimeSeries's log output. Applications that do not consume logs programmatically are not affected.

## Extensions

Valkey TimeSeries extends functionality beyond what RedisTimeSeries provides. These extensions take two forms.

Valkey TimeSeries may add surfaces that RedisTimeSeries does not have at all — for example a new option on an existing command, or an entirely new command. `CONDITION op value` on `TS.READ` is one of the option forms: it restricts a read to samples whose value satisfies a comparison, so a blocked reader waits for a matching sample rather than for any sample. RedisTimeSeries has no such clause and rejects it outright, so no compatible application can be depending on it. Beyond the core RedisTimeSeries surface, Valkey TimeSeries adds commands such as anomaly and outlier detection (`TS.OUTLIERS`), joins (`TS.JOIN`), bulk ingest and deletion (`TS.ADDBULK`, `TS.MDEL`), and richer label/metric discovery (`TS.LABELNAMES`, `TS.LABELVALUES`, `TS.METRICNAMES`, `TS.LABELSTATS`). Because RedisTimeSeries has no such surface, an application written against RedisTimeSeries cannot be exercising it, so its addition cannot change the behavior of any existing application.

**New combinations of existing elements.** Valkey TimeSeries may also support combinations of already-existing commands, options, or query constructs that RedisTimeSeries recognizes individually but rejects (or does not support) when used together. Where RedisTimeSeries would have returned an error for such a combination, no compatible application can depend on it succeeding, so accepting it is additive rather than a behavioral change. (If, instead, RedisTimeSeries accepts the combination and produces a _different_ result than Valkey TimeSeries, that is not an extension — it is tracked as an intentional incompatibility or, on a compatible surface, a compatibility bug.)

In both forms, an extension is not considered an incompatibility: applications written against RedisTimeSeries do not exercise these surfaces and are unaffected. Extensions are, however, Valkey-TimeSeries-specific: applications that adopt them lose portability back to RedisTimeSeries.

Extensions are documented alongside the features they extend rather than centralized here. When an extension modifies the behavior of an existing RedisTimeSeries surface in a non-additive way, that change is tracked as an intentional incompatibility in the section above, not as an extension.

## Strict compatibility mode

A small number of divergences share a specific and uniquely dangerous shape: **both engines accept the command as valid, and both return a result, but the results differ.** An application migrating from RedisTimeSeries gets no error on such a command — it gets a different answer, silently. The `ts-compatibility-mode` configurable lets a deployment close that class.

| Value | Behavior |
| ----- | -------- |
| `extended` (default) | Valkey TimeSeries semantics. |
| `strict` | On the divergences listed below, resolve the command the way RedisTimeSeries 8.12 resolves it. |

```
CONFIG SET ts-compatibility-mode strict
CONFIG GET ts-compatibility-mode
```

It is settable at runtime and at startup (`valkey.conf` or `MODULE LOAD` arguments), and is fully reversible. It takes effect on subsequent commands only — it does not rewrite series, rules, or any stored state, so switching modes is safe in both directions.

### Scope: value divergences only

`ts-compatibility-mode` governs **only** cases where the two engines disagree about the *value* returned for a command both consider valid. In particular, it deliberately does **not** restrict Valkey TimeSeries's additive surface.

Where RedisTimeSeries rejects an input that Valkey TimeSeries accepts, no RedisTimeSeries-compatible application can be depending on that input — it would have been an error there. Such an accepted-input superset cannot silently change the behavior of a migrating application, so there is nothing for `strict` to protect against, and disabling it would only remove function. The relative range bounds (`-1h`, `*`), cascading compaction rules, complement filters, Prometheus-style bare metric-name selectors, and `CONDITION` on `TS.READ` all fall in this category and **remain available in both modes**, as do the Valkey-TimeSeries-only commands.

`EXCLUDEEMPTY` on `TS.MRANGE` / `TS.MREVRANGE` adds one more, for the same reason and with the same root cause as the bare metric-name selector. RedisTimeSeries's `FILTER` expression list does not stop at the token, so it rejects the trailing form its own documented syntax shows (`... FILTER filterExpr... [GROUPBY ...] [EXCLUDEEMPTY]`) with "failed parsing labels"; Valkey TimeSeries stops the list there, as it does for every other option token, and honors the flag. Because a bare token is a metric-name selector in this dialect, not stopping would read the documented form as `__name__="EXCLUDEEMPTY"` and answer with an empty array — a silent wrong answer where the trailing form is at least a visible error on RedisTimeSeries. Every other position, and the flag's effect, match RedisTimeSeries exactly, including its rejection of `EXCLUDEEMPTY` together with `GROUPBY ... REDUCE`.

The same reasoning excludes the reverse direction. Where Valkey TimeSeries is *stricter* than RedisTimeSeries — rejecting unknown trailing arguments, for example — a migrating application gets a visible, fixable error rather than wrong data. That is already the safe outcome, so `strict` does not relax it into RedisTimeSeries's silent-ignore behavior.

### What `strict` gates

| Divergence | `extended` (default) | `strict` |
| ---------- | -------------------- | -------- |
| A repeated option on the range family — `TS.RANGE`, `TS.REVRANGE`, `TS.MRANGE`, `TS.MREVRANGE` (e.g. `COUNT 5 COUNT 2`, or a duplicated `AGGREGATION` / `FILTER` / `FILTER_BY_TS` / `FILTER_BY_VALUE` / `GROUPBY` / `SELECTED_LABELS`) | The **last** occurrence wins. | The **first** occurrence wins, as in RedisTimeSeries. |

| A reverse, aggregated `LATEST` read of a compaction destination — `TS.REVRANGE`, or a series of `TS.MREVRANGE` without `GROUPBY` — whose range ends after the destination's last stored bucket but before its still-open one, without `EMPTY`, and without a `FILTER_BY_VALUE` unless `FILTER_BY_TS` is also given (DIV-0030/DIV-0031) | The closed buckets inside the range, as the forward query returns them. | No samples, as in RedisTimeSeries; `EXCLUDEEMPTY` then drops the series. |

Both engines accept a duplicated option and neither errors, so the only difference is which silent resolution applies — the defining shape of this class. A query builder that appends an option twice is the realistic way to reach it. The duplicate's operands are still parsed in both modes, so a malformed operand remains an error either way.

The reverse `LATEST` case is a RedisTimeSeries inconsistency rather than a second intended behavior: its own forward query, and its own reverse query without `LATEST`, both return the buckets. `extended` keeps them. `strict` reproduces the empty reply because what triggers it is decided by the stored data alone, so it can be matched exactly. RedisTimeSeries shows a different symptom with `EMPTY` (the bucket run repeated), and that one is not reproduced in either mode.

### Divergences that qualify but are not yet gated

These meet the criterion — both engines accept, values differ — but are not currently switchable, because reproducing RedisTimeSeries's result is not a local decision. Each remains a permanent, documented divergence; see `tests/compat/divergences.yml` for the full rationale.

| Divergence | Why it is not gated |
| ---------- | ------------------- |
| `TS.REVRANGE ... AGGREGATION first\|last ... EMPTY` gap fill (DIV-0016) | Matching requires either buffering every sample in range or a second pass over the reversed output — the memory trade the forward-aggregation design exists to avoid. |
| `TS.DEL` count over an already-expired range of a series without compaction rules (DIV-0021) | RedisTimeSeries counts expired samples still physically stored, which depends on its chunk-granular trim schedule. Valkey TimeSeries trims on a different schedule and drops the expired prefix before a delete, so it reports a deterministic `0`; every read path, `TS.INFO` included, agrees on both engines. |
| `TS.ALTER` widening `RETENTION` (or setting it to `0`) on a series holding samples older than its window (DIV-0064) | RedisTimeSeries shows again every expired sample still stored in a chunk that was not wholly expired, so how many come back depends on its chunk boundaries. Valkey TimeSeries drops what expired under the old window before applying the new one, so the series reports the same samples as before the `TS.ALTER`, on every node whatever its trim history. Narrowing the window agrees on both engines. |
| `std.p` / `std.s` / `var.p` / `var.s` — overflow above ~1.34e154 (DIV-0022), and cancellation on large-magnitude, small-spread samples at any magnitude (DIV-0024…DIV-0029) | RedisTimeSeries computes variance with the unstable `E[x²] − E[x]²` identity, which yields `NaN` on overflow and exactly `0` (or a value wrong in its leading digits) when the two terms cancel. Matching means adopting a numerically unstable accumulation to reproduce an arithmetic error — there is no second *intended* behavior to select between. The divergence can only turn a `NaN` or a cancelled `0` into a usable number, never the reverse. See [Variance and standard-deviation aggregations](#variance-and-standard-deviation-aggregations). |
| `sum` / `avg` over a bucket that mixes magnitudes (DIV-0039) | RedisTimeSeries accumulates naively, absorbing small terms into the rounding of large ones; Valkey TimeSeries uses compensated summation. There is no stable value to match — the RedisTimeSeries result depends on an accumulation order neither module specifies. See [Sum and average accumulation](#sum-and-average-accumulation). |
| `EMPTY` fill on a bucket grid that extends below timestamp 0 — an `ALIGN` offset that is not a multiple of the bucket duration, with data within one bucket of the epoch (DIV-0054) | RedisTimeSeries suppresses the leading and trailing empty-bucket fill in that state only, and disagrees with itself doing so: its own `TS.REVRANGE` returns the bucket its `TS.RANGE` drops, and its `TS.RANGE` returns that bucket as soon as it holds a sample. Matching means dropping in-range buckets to reproduce an inconsistency; every non-negative grid agrees exactly, boundary buckets included. |
| `TS.GET` / `TS.MGET` / `TS.INFO lastTimestamp` (without `LATEST`) on a compaction destination whose *older* bucket was back-filled (DIV-0023) | RedisTimeSeries reports a cached last-sample that back-filling does not refresh, so its reply contradicts its own `TS.RANGE`. Reproducing it needs per-destination write history that no stored data determines. Valkey TimeSeries reports the last sample the destination holds, in both modes; `TS.GET ... LATEST` agrees with RedisTimeSeries, and so does `TS.RANGE` unless the destination has `IGNORE` or `RETENTION`. Each engine applies both against the last sample it reports: with `IGNORE`, one may store a bucket the other drops; with `RETENTION`, RedisTimeSeries may still return buckets that have expired here, until the destination stores the next bucket that closes. |
| A compaction destination whose already-published bucket is back-filled so that its recomputed aggregate is `NaN` — e.g. `std.p` / `std.s` / `var.p` / `var.s` overflowing on values near `1e308` (DIV-0060) | RedisTimeSeries keeps the stale published value, so the destination contradicts its own `TS.RANGE ... AGGREGATION` over the source, which reports `NaN`. Valkey TimeSeries replaces the bucket with the recomputed `NaN`, in both modes: a destination bucket always equals a fresh computation of its source bucket. Stored source data agrees on both engines. |
| A compaction destination after a back-fill or `TS.DEL` leaves a closed source bucket holding only `NaN` (DIV-0075) | RedisTimeSeries writes the aggregator's untouched state (`NaN`, or `1` for `count` and about `1.8e308` for `min`), and keeps it, or the bucket's old value, after the source changes again. Its own `TS.RANGE ... AGGREGATION` over the source reports no row. Valkey TimeSeries holds no sample for the bucket, in both modes, until it has a number to count. A direct write to the destination exactly on the bucket's start is removed with it. |
| A compaction destination after a `TS.DEL` removes the last live sample of its source (DIV-0076) | RedisTimeSeries also removes the destination's newest bucket before the deleted range. It publishes that bucket again at the next append if it still stores the expired source samples, and loses it if a client wrote the bucket directly. Valkey TimeSeries keeps every bucket before the one that holds the start of the deleted range, in both modes, because it has dropped the expired samples and could not compute the bucket again. |
| A rule created on a source that already holds samples, before anything opens its bucket: a bucket of pre-rule samples that a back-fill or `TS.DEL` makes the newest one (DIV-0069) | RedisTimeSeries never publishes that bucket, and folds its samples into the next bucket an append opens, under the newer timestamp, or drops them. Its destination then disagrees with its own `TS.RANGE ... AGGREGATION` over the source. Valkey TimeSeries publishes the bucket when it closes, in both modes, so the destination holds every bucket older than the one holding the source's last sample. |
| The reply to a write that closes a compaction bucket the destination's `IGNORE` drops: `TS.ADD`, `TS.INCRBY` / `TS.DECRBY`, a `TS.MADD` item (DIV-0070) | RedisTimeSeries replies with the destination's last timestamp instead of the written sample's. Valkey TimeSeries replies with the written sample's timestamp, in both modes: the sample was stored, and only the rollup dropped the bucket. Stored data agrees on both engines. |
| A reverse read with a `twa` column: `TS.REVRANGE`, `TS.MREVRANGE`, `TS.NREVRANGE` (DIV-0073) | RedisTimeSeries walks the buckets backwards and steps over a NaN that its forward walk stops at, so its two directions can give one bucket two values. Valkey TimeSeries returns the forward rows newest first, in both modes. The reference's own grouped `TS.MREVRANGE` agrees. |
| `LATEST` with a `twa` column on a compaction destination that holds a direct write newer than the rule's open bucket (DIV-0074) | RedisTimeSeries reads the open bucket after the newer write, out of time order, and its bucket holding the write can be about `1e20`. Valkey TimeSeries reads only the stored samples, in both modes and both directions, as it does for a rule whose open bucket must be rebuilt. Raw `LATEST` reads and the other aggregators are unchanged. |
| `twa` over finite values whose area passes the largest double (DIV-0072) | RedisTimeSeries overflows to `inf`. Valkey TimeSeries calculates the bucket again at a smaller scale and returns the finite average, in both modes. Buckets that do not overflow are unchanged. |
| A `twa` compaction destination after a correction or deletion in its source (DIV-0071) | RedisTimeSeries keeps a mutation cache, so its result depends on the write history: a deletion that removes no sample can turn a finite bucket into `NaN` or about `1.98e19`. Valkey TimeSeries rebuilds the bucket and its neighbors from the stored source, in both modes, so the destination equals a replay of the source. |

### What `strict` never affects

The intentional incompatibilities listed above — configuration surface, `INFO` / `TS.INFO` metrics, cluster fan-out, standalone background reads, persistence format, and log messages — are unchanged in either mode, as is error message *text*, which is not part of the compatibility contract. RESP2 floating-point *formatting* (DIV-0002…DIV-0007) is likewise out of scope: the parsed values are bit-identical, so it is a formatting difference rather than a value divergence.

`ts-compatibility-mode` is orthogonal to the planned `ts-emulate-release` below: this setting selects between two behaviors that are *both intended*, while `ts-emulate-release` preserves a behavior that was *wrong* so that fixing it does not break SemVer.

## Migration Guide

This section describes the steps an application team should work through when migrating an existing RedisTimeSeries-based application to Valkey TimeSeries. The steps are ordered so that earlier steps surface blocking issues before later steps require code changes.

### 1. Verify feature coverage against the documentation

Before making any code changes, review the Valkey TimeSeries documentation and confirm that every RedisTimeSeries feature the application depends on is currently supported. Walk through the commands the application issues, the series options and compaction rules it uses, the filter and aggregation syntax it constructs, and any module-specific behavior it relies on. Anything the application uses that is not listed as supported should be resolved before proceeding to later steps. This check is cheapest to do first because it determines whether migration is viable at all.

### 2. Move configuration to Valkey's native configuration surface

RedisTimeSeries configuration is supplied as `MODULE LOAD` / `MODULE LOADEX` arguments. Valkey TimeSeries manages the same configurables through Valkey's native configuration machinery: `CONFIG GET` and `CONFIG SET` for self-hosted deployments, or whatever equivalent mechanism is exposed by a managed service provider (for example a cloud console, a provider-specific API, or parameter groups). Move any load-time RedisTimeSeries arguments to the corresponding `ts-`-prefixed Valkey configuration parameters (for example `RETENTION_POLICY` → `ts-retention-policy`, `CHUNK_SIZE_BYTES` → `ts-chunk-size-bytes`, `DUPLICATE_POLICY` → `ts-duplicate-policy`), and update any tooling that read or wrote configuration through the RedisTimeSeries surface.

### 3. Update `TS.INFO` response parsing

The response format of `TS.INFO` in Valkey TimeSeries differs from RedisTimeSeries's format. Application code that parses `TS.INFO` output — whether to drive operational logic, emit metrics, or display information in a UI — needs to be updated to parse Valkey TimeSeries's `TS.INFO` response shape. Plan to retest any code path that consumes `TS.INFO`, since silent parse mismatches can produce misleading values rather than outright errors.

### 4. Remove unsupported `INFO` and `TS.INFO` fields

Some fields that RedisTimeSeries exposes through `INFO` (module-level, global) and `TS.INFO` (per-series) have no equivalent in Valkey TimeSeries, either because the underlying metric does not apply to Valkey TimeSeries's implementation or because the format has been restructured. Dashboards, alerts, scripts, and application code that reference such fields need to have those references removed or remapped to the closest Valkey TimeSeries equivalent.

### 5. Retire cluster workarounds and handle the fan-out timeout (cluster mode only)

This step applies only to deployments running in cluster mode. Both modules perform cluster-wide fan-out for label-based multi-series commands internally, so in most cases there is no application-side fan-out to remove — see _Cluster and sharding behavior_ above. What to audit instead: per-shard query-and-merge logic written against a pre-1.6 RedisTimeSeries (which needed RedisGears loaded alongside the module to make `TS.MGET`, `TS.MRANGE`, and `TS.QUERYINDEX` cluster-aware), and hash-tag co-location adopted solely to confine a multi-series query to one shard. Both are safe to keep and no longer necessary; a single command returns the cluster-wide result on either module.

Two changes do require action. Remove any `OSS_GLOBAL_PASSWORD` provisioning from deployment automation: Valkey TimeSeries has no module-level shared password, uses no separate coordinator component and no additional network ports, so there is no new firewall or security-group configuration to perform. And make sure callers handle the timeout error a cross-shard operation may return when a consistent cluster-wide view cannot be established within `ts-fanout-command-timeout`, and the liveness-probe errors it may return sooner, rather than treating them as an empty result.

Hash tags are still required where they always were, on both modules: a compaction rule's source and destination must share a hash slot, as must the keys of a single `TS.MADD`. Deployments with cluster mode disabled do not require this step, regardless of whether they consist of a single node or a primary with one or more replicas.

### 6. Remove dependencies on error message contents and on log messages

Two related classes of dependency need to be audited out of the application and its surrounding tooling.

The first is any code path that inspects the textual content of error replies — for example, matching on specific substrings returned by a failed command, branching on the wording of a validation error, or using regular expressions against error strings to decide how to react. Error message text is not part of the compatibility contract (see _Non-Goals_ above); the semantic error condition is expected to align, but the wording may not. Rework these paths to branch on the type of operation and on structured signals (command, return code, context) rather than on error string contents.

The second is any dependency on log messages — not only on specific log text, but on the _existence_ of particular log entries at all. Code or tooling that waits for a specific log line to appear, counts occurrences of a phrase, or treats the absence of a message as a signal is relying on a surface that Valkey TimeSeries does not preserve from RedisTimeSeries. A given RedisTimeSeries log event may be absent from Valkey TimeSeries entirely, emitted at a different severity, or emitted under different conditions. Remove these dependencies and replace them, where possible, with signals drawn from commands, metrics, or application-level observability.

### 7. Audit assumptions about the ordering of series in multi-series replies

Samples within a series are always returned in timestamp order, but the order in which _distinct series_ appear in a `TS.MRANGE`, `TS.MREVRANGE`, `TS.MGET`, or `TS.QUERYINDEX` reply is undefined and is not guaranteed to match between RedisTimeSeries and Valkey TimeSeries (see _Query language and semantics_ above). This matters most when an application treats the position of a series in the reply as meaningful — for example taking "the first series returned," iterating by index, or zipping the reply against a separately ordered list. Audit the application's multi-series call sites and change any that depend on series order to key off the series' Valkey key or its labels instead of its position in the reply.

### 8. Review custom result-parsing code for label ordering

When a multi-series command returns labels (via `WITHLABELS` or `SELECTED_LABELS`), the order in which a series' label name/value pairs appear inside the reply is not guaranteed to match between RedisTimeSeries and Valkey TimeSeries (see _Query language and semantics_ above). Standard RedisTimeSeries client libraries parse these replies into name-keyed maps and are not affected. Custom or hand-rolled result-parsing code, however, may be reading labels by position — for example, "the value at index 0 is the `__name__` label" — and will break when the labels come back in a different sequence. Review any such code and change it to look up labels by name rather than by position.

### 9. Review ACL keyspace restrictions

If ACL keyspace restrictions are used, these should be reviewed, as Valkey TimeSeries is more restrictive in some cases: when the user's key permissions are narrower than the set of matching series, a label-based multi-series query that succeeded under RedisTimeSeries may fail with a permission error or return fewer labels under Valkey TimeSeries. Which outcome applies depends on the command (see _Security Architecture_ under Non-Goals).

In particular, a tool that uses `TS.QUERYINDEX` for discovery as a restricted user gets an error if its filter matches any key it cannot read, where RedisTimeSeries lists that key. Narrow the filter to series the user can read, or grant read access to the rest.

Also review users with read-only or write-only key permissions (`%R~` or `%W~`). In particular, a client that calls `TS.INCRBY` or `TS.DECRBY` needs both permissions on the key (see _Security Architecture_ under Non-Goals).

In a cluster, give each user the same ACL rules on every node, including database rules (`db=`, Valkey 9.1 and later). Valkey TimeSeries assumes they match; a multi-series command fails if a shard plainly denies the caller the selected database, but other mismatches are not detected.

### 10. Re-baseline anything that consumes `std.p` / `std.s` / `var.p` / `var.s`

This step applies only to applications that use a variance-family aggregator, either as an `AGGREGATION` argument on a read or as the aggregation of a `TS.CREATERULE` compaction rule. Valkey TimeSeries returns the mathematically correct deviation where RedisTimeSeries's sum-of-squares identity returned `NaN`, exactly `0`, or a value wrong in its leading digits (see _Variance and standard-deviation aggregations_ above). Identify the call sites and rules that use these four aggregators, then: remove any handling that treats a `NaN` from them as a sentinel for "no data"; re-tune thresholds, alerts, and anomaly detectors that were calibrated against RedisTimeSeries output, since a deviation previously reported as `0` may now be non-zero; and expect a step change at the migration boundary in any compaction destination whose history was materialized under RedisTimeSeries, because those stored bucket values are not recomputed. Note that `ts-compatibility-mode strict` does not restore the RedisTimeSeries values here — this divergence is not gated. Applications that do not use the variance family can skip this step.

### 11. Re-baseline `sum` / `avg` over series that mix magnitudes

This step applies only to applications that sum or average buckets whose samples span widely different magnitudes — a large baseline with small increments, values at epoch-nanosecond scale, or large positive and negative values that cancel. Valkey TimeSeries returns the small residual that RedisTimeSeries's naive accumulation absorbed, most visibly as a non-zero value where RedisTimeSeries returned exactly `0` (see _Sum and average accumulation_ above). Identify the read paths and compaction rules that aggregate such series, then re-tune any threshold or alert calibrated against a RedisTimeSeries value, and expect a step change at the migration boundary in a compaction destination whose history was materialized under RedisTimeSeries. As with the variance family, `ts-compatibility-mode strict` does not restore the RedisTimeSeries values. Applications whose sampled values stay within a few orders of magnitude of each other can skip this step.

### 12. Handle the queue-full error from large standalone `TS.QUERYLABELS`

On a deployment with cluster mode disabled, a `TS.QUERYINDEX`, `TS.QUERYLABELS` or `TS.CARD` that reads or checks more than 512 series runs on background workers and can be refused when their queue is full (see _Standalone background reads_ above). Make sure callers treat that error as transient and retry it, rather than treating it as an empty result. `TS.MGET` is never refused this way. Where a caller of any of these commands, `TS.MGET` included, relies on the reply reflecting a single instant, issue the command inside `MULTI`. As with any error (step 6), branch on the failed command and its context rather than on the error text.

## Compatibility Defects

Valkey TimeSeries follows the rules of [SemVer](https://semver.org), which governs the range of permitted changes in behavior from release to release. These rules would normally prohibit the ability to correct compatibility defects (bugs) in a minor or patch release. An exception to the SemVer rules is made for defects which are judged to be unusable — in other words, if the defective behavior renders the feature unusable, then the rules of SemVer do not apply, as there isn't any valid user base to protect.

Valkey TimeSeries provides an opt-in mechanism to enable the correction of compatibility bugs in minor and/or patch releases without violating the SemVer rules. A fix for a compatibility bug released in a minor or patch release selectively provides both the old (incompatible) behavior as well as the new (compatible) behavior. The selection is to be controlled by the configurable `ts-emulate-release`, set to a specific release identifier. No correction has been recorded yet, so current builds do not register `ts-emulate-release`; it is added with the first fix that needs it. For example, if a compatibility bug is fixed in release 1.2.2, then setting `ts-emulate-release` to `1.2.1` or smaller would enable the old behavior, but setting it to `1.2.2` or larger would enable the compatible behavior. The default value for `ts-emulate-release` is the current major release, which honors SemVer rules if there is no opt-in across subsequent minor and/or patch releases.

It may be judged that a compatibility defect cannot reasonably be fixed while preserving the old behavior. In this case, the fix cannot be made until the next major release and will ignore the `ts-emulate-release` mechanism. In other words, fixes made under this clause cannot be undone using the `ts-emulate-release` override.

### Sunsetting of Incompatible Behavior

When feasible, the old (non-compatible) behavior will be preserved for _at least_ one additional major release. If a bug was fixed in 1.x.x, then 2.y.y will support emulating the 1.x.x release. However, support in the 3.x or later releases is not ensured. Similar to the above clause, if retaining the parallel behavior becomes unreasonable to support, then it can be removed in the next major version (see the release notes for that release).

To ease application migration, incompatible behavior controlled by `ts-emulate-release` is tracked by `INFO` fields. These fields count the number of uses of incompatible behavior by an application.

### Known Compatibility Defect Corrections

A list of the compatibility issues that have been fixed. (No corrections have been recorded yet; the row below illustrates the format.)

| Release | INFO field | Old Behavior | New Behavior |
| ------- | ---------- | ------------ | ------------ |
| _example_ | `compatibility-<slug>` | The prior, RedisTimeSeries-incompatible behavior, retained when `ts-emulate-release` is set below this release. | The corrected behavior matching RedisTimeSeries, active when `ts-emulate-release` is set to this release or later. |
