# Migrating from RedisTimeSeries

A practical guide for application teams moving an existing RedisTimeSeries workload to
valkey-timeseries. It condenses [COMPATIBILITY.md](../../COMPATIBILITY.md), which remains
the authoritative contract — consult it when you need the full rationale for a difference
described here.

---

## The short version

Your **commands, query syntax, and data model** carry over unchanged. What does *not*
carry over is everything around the data: configuration, metrics, persisted files, log
output, and error message text. Plan for a rebuild-and-re-ingest migration, not a file
copy.

| Area | Status |
|---|---|
| Command names, arguments, options, reply shapes | Compatible — a difference is a bug |
| Query semantics (`FILTER`, `AGGREGATION`, `GROUPBY`/`REDUCE`, `FILTER_BY_*`, `WITHLABELS`) | Compatible — a difference is a bug |
| Data model (samples, labels, retention, chunk settings, duplicate policy, compaction rules) | Compatible — a difference is a bug |
| Configuration parameters | Different surface — `ts-` prefixed, via `CONFIG SET` |
| `INFO` and `TS.INFO` fields | Different metric set |
| RDB / AOF / `DUMP` payloads, replication stream | Incompatible by design — no conversion tooling |
| `std.p` / `std.s` / `var.p` / `var.s` | Numerically different — valkey-timeseries is the correct one |
| `sum` / `avg` on mixed-magnitude buckets (including `GROUPBY … REDUCE`) | Numerically different — valkey-timeseries is the stable, reproducible one |
| Error message *wording*, log messages | Not part of the contract |
| Ordering of series in multi-series replies, ordering of labels | Undefined in both — do not depend on it |
| ACL enforcement on multi-series queries, and of read-only / write-only key permissions | Stricter here |

---

## What just works

Issue the same commands with the same client libraries. `TS.CREATE`, `TS.ALTER`,
`TS.DEL`, `TS.CREATERULE`, `TS.DELETERULE`, `TS.ADD`, `TS.MADD`, `TS.INCRBY`,
`TS.DECRBY`, `TS.GET`, `TS.MGET`, `TS.RANGE`, `TS.REVRANGE`, `TS.READ`, `TS.MRANGE`,
`TS.MREVRANGE`, `TS.NRANGE`, `TS.NREVRANGE`, `TS.INFO`, `TS.QUERYINDEX`, and
`TS.QUERYLABELS` all keep their argument order, option names, and reply shapes.

`TS.READ` includes the blocking form: cursor sentinels (`-`, `+`, `$`), `BLOCK milliseconds
min_count`, and `MAX_COUNT` all behave as they do on RedisTimeSeries 8.10, down to returning a
partial snapshot at timeout and an empty array when the key is removed. In cluster mode it is an
ordinary single-key command, and a client blocked when its slot migrates is released with a
`MOVED` naming the new owner rather than left waiting. See
[`TS.READ`](../commands/ts.read.md).

Query semantics are equally in-contract: label matchers (`label=value`, `label!=value`,
`label=(v1,v2)`, presence/absence forms), `AGGREGATION` with `ALIGN` / `BUCKETTIMESTAMP` /
`EMPTY`, `FILTER_BY_TS`, `FILTER_BY_VALUE`, `COUNT`, `WITHLABELS`, `SELECTED_LABELS`,
`GROUPBY … REDUCE`, and `EXCLUDEEMPTY`. The same query over equivalently configured
series returns the same series and the same samples.

If any of the above behaves differently, that is a **defect** — report it.

---

## What you must change before cutover

### 1. Configuration moves to `CONFIG SET`

RedisTimeSeries takes configurables as `MODULE LOAD` / `MODULE LOADEX` arguments.
valkey-timeseries exposes them through Valkey's native configuration machinery under
`ts-` names, so most become runtime-adjustable:

| RedisTimeSeries | valkey-timeseries |
|---|---|
| `RETENTION_POLICY` | `ts-retention-policy` |
| `CHUNK_SIZE_BYTES` | `ts-chunk-size-bytes` |
| `DUPLICATE_POLICY` | `ts-duplicate-policy` |
| `ENCODING` | `ts-encoding` |
| `NUM_THREADS` | `ts-num-threads` (startup-only) |
| `COMPACTION_POLICY` | `ts-compaction-policy` |

Rewrite config files and any automation that set these at load time. Applications that
never touched configuration are unaffected.

### 2. `TS.INFO` parsing and `INFO` field references

The per-series `TS.INFO` response shape and the module's global `INFO` metrics differ.
Some RedisTimeSeries fields have no equivalent here; valkey-timeseries reports metrics of
its own (indexing, cluster fan-out) with no counterpart there.

Update anything that parses `TS.INFO` and retest those paths — a silent parse mismatch
produces misleading values rather than an error. Re-point dashboards, alerts, and scrapers
at the valkey-timeseries metric set.

### 3. Cluster mode: review workarounds, not fan-out

**You almost certainly have no application-side fan-out to remove.** Current
RedisTimeSeries already fans label-based multi-series commands out across the cluster
itself: Redis documents `TS.MGET`, `TS.MRANGE`, `TS.MREVRANGE`, `TS.QUERYINDEX`, and
`TS.QUERYLABELS` as "cross-slot (all shards)" in *every* clustered configuration, and exposes
`NUM_THREADS` / `ts-num-threads` as "the maximum number of per-shard threads for cross-key
queries when using cluster mode." valkey-timeseries does the same over Valkey's native
cluster bus. This step exists to clean up *workarounds*, not to replace missing function.

Look for these, and note that none of them break — they just stop being necessary:

- **Per-shard query-and-merge logic** written against an older RedisTimeSeries. Before
  v1.6 you had to load RedisGears alongside the module to make `TS.MGET`, `TS.MRANGE`, and
  `TS.QUERYINDEX` cluster-aware; applications from that era often merged shard results
  themselves.
- **Hash-tag co-location adopted purely to keep a query on one shard.** Still fine to
  keep, and still *required* for the cases below — but no longer needed just to make a
  multi-series query see all its data.

What actually changes operationally:

- **No global module password to distribute.** RedisTimeSeries before 8.0 required
  `OSS_GLOBAL_PASSWORD` on every cluster node for time series in a cluster (8.0 replaced it
  with an internal shared-secret mechanism). valkey-timeseries has no equivalent: it uses
  Valkey's cluster bus, with no coordinator component and no additional ports, so there is
  no new firewall or security-group configuration.
- **Handle the fan-out timeout.** A cross-shard operation returns an error when a
  consistent cluster-wide view cannot be established within `ts-fanout-command-timeout`.
  Make sure callers handle it rather than treating it as an empty result. The error names
  the nodes that did not answer.
- **A shard with no reachable node fails at once.** When every node that could serve a
  shard is flagged `fail`/`fail?` (or has no cluster-bus link), a cross-shard operation is
  refused before anything is sent — `TSDB: a multi-shard command failed because a shard has
  no reachable node: node <ip:port> <reason>` — rather than waiting out the timeout. A client
  without `READONLY` is served by primaries only, so a failed primary refuses its reads until
  a failover replaces it; a `READONLY` client is served by a healthy replica meanwhile.
  `TS.MDEL` refused this way deletes nothing on any shard. A link that drops while the
  request is being sent returns the same error at once; a `TS.MDEL` then deletes only on the
  shards it was already sent to, not on the coordinator's own shard or the rest.
- **A node that stops answering fails a read early.** A cross-shard read probes the nodes it
  is waiting on: a node that has not answered within `ts-fanout-probe-interval` (250 ms by
  default; `0` turns probing off, otherwise 50 ms to 5 s) is sent a liveness probe, and the read
  fails if the probe goes unanswered for `ts-fanout-probe-timeout` (1750 ms by default; 100 ms to
  60 s): `TSDB: a multi-shard command failed because a shard has no reachable node: node
  <ip:port> did not answer a liveness probe within <timeout> ms`. A node that answers that it no
  longer tracks the request fails the read at once: `TSDB: a multi-shard command failed because
  a node lost track of its share: node <ip:port> no longer tracks the request and its answer
  never arrived`. Handle both as you handle the timeout, and do not read either as proof that the
  node did or did not run its share. Probing is effective only while the two settings sum to
  less than `ts-fanout-command-timeout` (2000 ms with the defaults against the 5000 ms default
  command timeout, so with the defaults a command timeout of 2000 ms or less is never probed), a
  `CONFIG SET` of either applies to reads started after it, and writes such as `TS.MDEL` are not
  probed. The cost is a false failure: a node whose main thread is held for longer than the
  probe timeout (heavy reads, a long Lua script, a large `DEL`, a slow `fork()` for `BGSAVE` or an
  AOF rewrite on a large dataset) cannot answer, so it is reported unreachable although it would
  have answered within the command timeout. A coordinator whose own main thread stalls that long
  can fail its reads the same way, since a probe's expiry is measured on the coordinator. A
  node's probe reply also travels behind its own answer on the same cluster-bus link, so if a large
  answer takes longer than the probe interval plus the probe timeout to arrive (a multi-MB reply
  on a slow link, or a node whose busy main thread drains its link slowly), the read fails as if
  the node were silent. Raise `ts-fanout-probe-timeout`, or set `ts-fanout-probe-interval` to `0`,
  if that happens.
- **Upgrade a cluster to the first build that probes with probing off.** A node without probing
  drops a probe unanswered, which looks like silence. An upgraded node sends a probe for any read
  whose share an older peer takes longer than the probe interval (250 ms by default) to answer,
  and fails that read once the probe has gone unanswered for the probe timeout (about 2 s after
  the read started, with the defaults), unless the share's answer arrives first. Start each
  upgraded node with `ts-fanout-probe-interval 0` as a module load argument (`loadmodule
  /path/to/libvalkey_timeseries.so ts-fanout-probe-interval 0`), so there is no moment at which
  it probes an older peer. Once every node runs the new build, run `CONFIG SET
  ts.ts-fanout-probe-interval 250ms` on every node, and drop the argument so a restart does not
  turn probing off again. Downgrading is the reverse: before the first node is downgraded, run
  `CONFIG SET ts.ts-fanout-probe-interval 0` on every node, put the `ts-fanout-probe-interval 0`
  argument back on every node so a node restarted on the new build does not probe again, and wait
  one `ts-fanout-command-timeout` so reads that started with probing on have finished.

What stays the same in both engines, and still needs hash tags:

- Compaction rules are a two-key operation — source and destination must live in the same
  slot. This applies to `TS.CREATERULE` / `TS.DELETERULE` and to any default compaction
  policy in a clustered deployment.
- `TS.MADD` operates within a single slot.
- On RedisTimeSeries, an `MRANGE` cannot be part of a `MULTI`/`EXEC` transaction on a
  cluster.

Deployments with cluster mode disabled skip this step entirely.

### 4. Stop depending on error text and log messages

Error *wording* is not part of the contract — the semantic error conditions align, the
strings may not. Branch on the operation and structured signals, not on substrings or
regexes over error replies.

Log output is valkey-timeseries-specific in content, format, severity, and frequency. A
given RedisTimeSeries log event may be absent here, emitted at a different level, or
emitted under different conditions. Anything that waits for a log line, counts a phrase,
or treats an absent message as a signal needs replacing with command-, metric-, or
application-level observability.

### 5. Stop depending on reply ordering

Samples within a series are always in timestamp order — ascending for
`TS.RANGE`/`TS.MRANGE`, descending for `TS.REVRANGE`/`TS.MREVRANGE`. That much is
contractual.

The order of *distinct series* in a `TS.MRANGE`, `TS.MREVRANGE`, `TS.MGET`, or
`TS.QUERYINDEX` reply is not. Neither is the order of label name/value pairs within a
series under `WITHLABELS` / `SELECTED_LABELS`. Key off the series' Valkey key or its
labels, and look labels up by name — never by position. Standard client libraries already
parse labels into name-keyed maps and are unaffected; hand-rolled parsers that read "index
0 is `__name__`" will break.

### 6. Review ACL keyspace restrictions

valkey-timeseries enforces the calling user's ACL keyspace restrictions on label-based
multi-series operations; RedisTimeSeries applies these less consistently. What a user whose
key permissions are narrower than the set of matching series gets depends on the command:

- `TS.MGET`, `TS.MRANGE`, `TS.MREVRANGE`, `TS.QUERYINDEX`, and `TS.CARD` with a `FILTER` fail
  with a permission error if any matching series is unreadable. RedisTimeSeries's
  `TS.QUERYINDEX` lists the unreadable keys instead, so a discovery tool that runs as a
  restricted user needs a narrower filter or more read access here.
- `TS.QUERYLABELS` silently omits unreadable series, so labels belonging only to them never
  appear.
- The label-discovery commands (`TS.LABELNAMES`, `TS.LABELVALUES`, `TS.METRICNAMES`,
  `TS.LABELSTATS`) require read access to every key (`TS.LABELSTATS TOTALS` without
  `FILTER` answers such a user with the series count only).
  `TS.CARD` without a `FILTER` requires the same.

A query that succeeded there may therefore fail, or return fewer labels, here.

Read-only (`%R~`) and write-only (`%W~`) key permissions are also enforced more strictly. In
particular, `TS.INCRBY` and `TS.DECRBY` need both permissions on the key, where
RedisTimeSeries accepts either. `COMPATIBILITY.md` lists the affected commands.

### 7. Clean up sloppy syntax

Where RedisTimeSeries silently accepted extraneous or malformed input — unrecognized
trailing arguments, filter fragments outside the documented grammar — valkey-timeseries
may reject it with an error. This is deliberate, and it is the safe direction: you get a
visible, fixable error instead of wrong data. Fix the offending call sites.

Some inputs also have limits RedisTimeSeries lacks: a label name may not contain `=`, no
label name or value may contain a NUL byte, a series holds at most 128 labels, and a series
may be the source of at most 8 live compaction rules. `COMPATIBILITY.md` gives the full set.

### 8. Handle the queue-full error on large standalone reads

With cluster mode disabled, a `TS.QUERYINDEX`, `TS.QUERYLABELS`, or `TS.CARD` that reads or
checks more than 512 series runs on background workers and can be refused when their
queue is full. Treat that error as transient and retry it, rather than as an empty result.
`TS.MGET` is never refused this way. These background reads are not point-in-time
snapshots; issue the command inside `MULTI` where the reply must reflect a single instant.

---

## Moving the data

**There is no file-level migration path, and none is planned.** RDB files and `DUMP`
payloads do not cross between the modules, and a valkey-timeseries primary cannot
replicate to a RedisTimeSeries replica (or the reverse). Rebuild series from the
underlying data using one of:

- **Export / re-ingest** — for each series read samples with `TS.RANGE key - +` and
  metadata with `TS.INFO`, recreate it on the target with `TS.CREATE` (labels, retention,
  duplicate policy, chunk settings) plus its `TS.CREATERULE` rules, then bulk-load with
  `TS.MADD`.
- **Live dual-write** — during a cutover window write new samples to both deployments
  while backfilling history with the recipe above, then switch reads.

The failure modes are defined and tested rather than left to chance: `RESTORE` of a
RedisTimeSeries `DUMP` payload fails cleanly and creates no key, and starting
valkey-timeseries on a RedisTimeSeries RDB file is refused with a clear log message. In
the other direction a valkey-timeseries payload is likewise rejected cleanly. What is
guaranteed is that the rejection is clean and creates nothing — not the specific message.

---

## Numbers that will legitimately change

Two aggregation surfaces return **different values** from RedisTimeSeries because
RedisTimeSeries computes them with a numerically unstable method. The two are not
equivalent claims, and the distinction matters when you decide what to trust:

- **Variance family** — valkey-timeseries returns the *mathematically correct* result
  where RedisTimeSeries returns `NaN`, exactly `0`, or a value wrong in its leading
  digits. Its value is the one to reconcile against.
- **`sum` / `avg` on mixed-magnitude buckets** — valkey-timeseries's result is the *more
  stable and reproducible* one, not necessarily the exact sum. On inputs this
  ill-conditioned neither engine lands close to the true total; the difference is that
  compensated summation gives the same answer every time, while RedisTimeSeries's depends
  on the accumulation order neither module specifies.

Neither is gated by `strict` mode: there is no second *intended* behavior to select, only
an unstable computation to reproduce.

### `std.p` / `std.s` / `var.p` / `var.s`

RedisTimeSeries uses the textbook `E[x²] − E[x]²` identity, which fails two ways:

- **Overflow** — a sample above ~1.34e154 squares to `+Inf`, and the bucket returns `NaN`.
  `std.p` of a single `1.7976931348623157e308` sample: `NaN` there, `0` here (one sample has zero
  variance).
- **Cancellation** — samples clustered tightly relative to their magnitude lose accuracy
  at *any* magnitude. `{100, 100.0001}` disagrees at 2.2e-4 relative;
  `{12345.6789, 12345.679}` returns `NaN` there. Where cancellation is total,
  RedisTimeSeries returns exactly `0` for a non-zero deviation — observed from ~1.2e8
  upward.

Reachable two ways: an `AGGREGATION std.*|var.*` clause on a read, or reading a
destination fed by a `std.*|var.*` compaction rule (which also exposes it through `TS.GET`
and `TS.MGET`).

### `sum` / `avg` over buckets that mix magnitudes

valkey-timeseries uses compensated (Neumaier) summation; RedisTimeSeries adds naively,
absorbing small terms into the rounding of large ones. No extreme values needed — only a
mix within one bucket:

| Bucket contents | valkey-timeseries | RedisTimeSeries |
|---|---|---|
| `1e150`, `1`, `-1e150` | `1` | `0` |
| `1e16`, `1`, `1`, `-1e16` | `2` | `0` |
| `1e6`, `0.001`, `-1e6` | `0.001` | `1.0000000474974513e-3` |

The third row is the ordinary case — a millisecond added to a counter near one million.
Note that the RedisTimeSeries result is not always `0`: total cancellation gives `0`,
partial cancellation gives a non-zero value wrong in its leading digits.

Reachable three ways — this is a wider surface than the variance family:

- an `AGGREGATION sum|avg` clause on a read,
- a **`GROUPBY … REDUCE sum|avg`** reducer on `TS.MRANGE` / `TS.MREVRANGE`, where the
  reducer combines values across series,
- the aggregation of a `sum`/`avg` compaction rule (also surfacing through `TS.GET` and
  `TS.MGET` on the destination).

Buckets whose samples sit within a few orders of magnitude of each other agree exactly.
Under `GROUPBY`, note that the result also depends on the order in which the reducer
visits series — which neither module specifies, so RedisTimeSeries has no stable value to
match even against itself.

### What to do about both

1. Remove handling that treats `NaN` from a variance aggregator as "no data" — you will
   get a real number now.
2. Re-tune thresholds, alerts, and anomaly detectors calibrated against RedisTimeSeries
   output; a deviation previously reported as `0` may now be non-zero, and firing behavior
   changes with it.
3. Expect a **step change at the migration boundary** in any compaction destination whose
   history was materialized under RedisTimeSeries — stored bucket values are not
   recomputed.
4. Inventory your `GROUPBY … REDUCE sum|avg` call sites alongside the plain aggregation
   ones; a reducer that combines series at different magnitudes hits the same difference
   and is easy to miss when auditing only `AGGREGATION` clauses.

Applications not using the variance family, and those whose sampled values stay within a
few orders of magnitude of each other, can skip this entirely.

### Ordinary floating-point noise

Separately from the above, small differences in the last digits are expected anywhere
floating-point arithmetic is involved (aggregation, `FILTER_BY_VALUE`, `INCRBY`
accumulation, text parsing/formatting) and are **not** bugs. Do not compare results for
exact equality. A numeric difference *larger* than rounding, outside the two surfaces
above, **is** a bug.

---

## Strict compatibility mode

A few divergences have a uniquely dangerous shape: both engines accept the command, both
return a result, and the results differ — no error to alert you. `ts-compatibility-mode`
closes that class.

```
CONFIG SET ts-compatibility-mode strict
CONFIG GET ts-compatibility-mode
```

| Value | Behavior |
|---|---|
| `extended` (default) | valkey-timeseries semantics |
| `strict` | Resolve the gated cases the way RedisTimeSeries 8.12 resolves them |

Settable at runtime and at startup, fully reversible, and applies only to subsequent
commands — it rewrites no stored state, so switching either direction is safe.

**What it gates:**

| Case | `extended` | `strict` |
|---|---|---|
| A repeated option on the range family (e.g. `COUNT 5 COUNT 2`, duplicated `AGGREGATION` / `FILTER` / `GROUPBY` / …) | **Last** occurrence wins | **First** occurrence wins |
| `TS.REVRANGE` / `TS.MREVRANGE` (without `GROUPBY`) with `LATEST` and `AGGREGATION` on a compaction destination, the range ending after its last stored bucket but before its open one, without `EMPTY`, and without `FILTER_BY_VALUE` unless `FILTER_BY_TS` is also given | The in-range closed buckets | No samples, as RedisTimeSeries replies (`EXCLUDEEMPTY` then drops the series) |

**What it does not gate:** the numeric divergences above; the last sample reported for a
compaction destination whose *older* bucket was back-filled (DIV-0023). Without `LATEST`,
`TS.GET`, `TS.MGET`, and `TS.INFO lastTimestamp` report the last sample the destination
holds in both modes, whereas RedisTimeSeries reports a cached last-sample that
back-filling does not refresh, so its reply contradicts its own `TS.RANGE`. `TS.GET … LATEST`
agrees on both engines, and so does `TS.RANGE` unless the destination has `IGNORE` or
`RETENTION`. Each engine applies both against the last sample it reports: with `IGNORE`, one
may store a bucket the other drops; with `RETENTION`, RedisTimeSeries may still return
buckets that have expired here, until the destination stores the next bucket that closes.
Also not gated: anything where
valkey-timeseries accepts input RedisTimeSeries rejects (relative range bounds like `-1h`
and `*`, cascading compaction rules, complement filters, bare metric-name selectors, and
the valkey-timeseries-only commands all stay available in both modes); anything where
valkey-timeseries is *stricter*; and the intentional incompatibilities — configuration,
metrics, persistence, logs, error text. RESP2 float *formatting* is also out of scope: the
parsed values are bit-identical.

---

## Extensions

valkey-timeseries adds surfaces RedisTimeSeries does not have: anomaly and outlier
detection (`TS.OUTLIERS`), joins (`TS.JOIN`), bulk ingest and deletion (`TS.ADDBULK`,
`TS.MDEL`), richer discovery (`TS.LABELNAMES`, `TS.LABELVALUES`, `TS.METRICNAMES`,
`TS.LABELSTATS`), and new options such as `CONDITION` on `TS.READ`. It also accepts some
combinations of existing options that RedisTimeSeries rejects.

Neither form can affect a migrating application — it cannot have been using a surface that
returned an error. Adopting them does, however, cost you portability back to
RedisTimeSeries.

---

## Migration checklist

| # | Step | Skippable when |
|---|---|---|
| 1 | Confirm every feature you use is supported in your target release | never — do this first |
| 2 | Move `MODULE LOAD` config to `ts-` parameters via `CONFIG SET` | you never set module config |
| 3 | Update `TS.INFO` response parsing, and retest those paths | you don't parse `TS.INFO` |
| 4 | Remap or drop unsupported `INFO` / `TS.INFO` field references | you don't scrape them |
| 5 | Review cluster workarounds; handle the fan-out timeout | cluster mode disabled |
| 6 | Remove dependencies on error text and log messages | you don't inspect either |
| 7 | Audit assumptions about series order in multi-series replies | you key off keys/labels already |
| 8 | Review custom parsers for label ordering | you use a standard client library |
| 9 | Review ACL keyspace restrictions | you don't use ACL key patterns |
| 10 | Re-baseline consumers of `std.*` / `var.*` | you don't use the variance family |
| 11 | Re-baseline `sum` / `avg` over mixed-magnitude buckets — reads, `GROUPBY … REDUCE` reducers, and compaction rules | your values stay within a few orders of magnitude |
| 12 | Retry the queue-full error from large standalone `TS.QUERYINDEX` / `TS.QUERYLABELS` / `TS.CARD` reads | cluster mode enabled, or no read matches more than 512 series |

---

## Reporting problems

A behavior difference on a **compatible** surface — command syntax, query semantics, data
model — is a defect worth reporting: an application that produces different results, fails
where it succeeded, or succeeds where it failed. Not defects: anything in the
[Intentional Incompatibilities](../../COMPATIBILITY.md#intentional-incompatibilities)
section of `COMPATIBILITY.md`, stricter input validation, reply/label ordering, error
wording, and last-digit floating-point noise.

Where a compatibility bug is fixed in a minor or patch release, the old behavior is to stay
available through `ts-emulate-release` (set it to a release identifier below the fix to
keep the old behavior), with `INFO` fields counting uses of emulated incompatible behavior
so you can find call sites that still depend on it. No such fix has been recorded yet, so
current builds do not register `ts-emulate-release`.

Full contract and rationale: [COMPATIBILITY.md](../../COMPATIBILITY.md).
