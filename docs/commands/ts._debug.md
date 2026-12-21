# TS._DEBUG

Internal diagnostic and introspection tool for the valkey-timeseries module.

> **Note:** `TS._DEBUG` is intended for operators and developers. Its subcommands, output formats, and behavior may
> change between versions without notice. Do not rely on this command in production application logic.

## Enabling

`TS._DEBUG` is disabled by default. Every subcommand is rejected until the `debug-mode`
configuration parameter is enabled:

```
TS._DEBUG HELP
(error) TSDB: TS._DEBUG is disabled. Set the 'ts.debug-mode' configuration parameter to yes to enable it
```

Enable it at runtime:

```
CONFIG SET ts.debug-mode yes
```

or at startup, as a module load argument (unprefixed there — the `ts.` prefix applies only to
`CONFIG GET`/`CONFIG SET`):

```
loadmodule /path/to/libvalkey_timeseries.so debug-mode yes
```

The setting takes effect immediately and can be turned back off with `CONFIG SET ts.debug-mode no`.

## Syntax

````aiignore
TS._DEBUG <subcommand> [arguments]
````

## Subcommands

| Subcommand        | Description                                             |
|-------------------|---------------------------------------------------------|
| `HELP`            | Display available subcommands and brief descriptions    |
| `METRICS`         | Report this node's module metrics, or reset them        |
| `STRINGPOOLSTATS` | Report statistics for the global string interning pool  |
| `INDEXMEMORY`     | `TS._DEBUG INDEXMEMORY [ALLDBS] [LOCAL \| PRIMARY \| CLUSTER \| HASHTAG hash_tag,...]`. Report the label index's heap footprint for the selected database, or summed over every database with `ALLDBS` (fields as in `INFO ts_index`, without its per-database `ts_index_db<N>` lines; `series` counts every series in the index, including those a slot import has not published yet, as `ts_index_series` does; each `*Bytes` field is followed by a `*BytesHuman` string such as `1.21M`). `postingsBytes` is an approximation from each bitmap's shape, not a measurement: it reads high on lists the optimizer has just shrunk, reads low after removals until the optimizer compacts the lists they emptied, and does not count allocator size classes or the extra tree levels ids from several epochs add. For the exact figure, `INFO ts_index` reports `ts_index_roaring_bytes`, the process-wide heap of all posting bitmaps, including those queries hold while running. With a node target other than `LOCAL`, the bytes and `series` are summed over the nodes asked, which is exact since each series lives on one shard; `databases` counts each database once, however many shards hold it; `nodes` is how many nodes were summed (`1` locally); and the term count is reported as `shardTerms`, summed over shards, so a term stored on several shards (`env=prod`) counts once per shard. Distinct terms across the cluster come from `TS.LABELSTATS` |
| `INFLIGHT`        | List this node's fan-out requests still waiting on peers |
| `PEER_REQUESTS`   | Count, or list with `VERBOSE`, the fan-out requests this node is serving for peers (cluster mode only) |
| `QUERYINDEX`      | Query this node's local index only, without cluster fan-out |
| `REFRESH_CLUSTERMAP` | Rebuild this node's cluster map from `CLUSTER NODES` now and report a map of `outcome` (`changed`, `unchanged` or `superseded`), `consistent`, `shards` and `fingerprint` (a string). Cluster mode only; a failed rebuild keeps the previous map and errors |
| `LIST_CONFIGS`    | List module configuration parameters and current values |
| `PANIC_NEXT_ANALYSIS_JOB` | Make the next background analysis job (`TS.OUTLIERS` on a large range) panic, to test that its client still gets an error reply |
| `FAIL_NEXT_COMPACTION` | Make the next compaction rule application fail, to test dirty-rule recovery. Replies `OK` |

### Reply protocol

Replies made of named fields are RESP3 maps. A RESP2 client gets the same pairs as a flat array
of alternating keys and values, in the same order. Over RESP2, doubles arrive as bulk strings.

Field names are camelCase, like `TS.INFO`'s. Sizes are in bytes, and a percentage (0–100) ends in
`Pct`; any other unit is named at the end of the field (`ageMs`). Metric names in `METRICS` are not
field names but [OpenMetrics](https://prometheus.io/docs/practices/naming/) identifiers,
snake_case with a unit suffix (`_seconds`, `_bytes`) and `_total` on counters. They are the same
everywhere a metric appears, including the `name` field of a `VERBOSE` entry. The `_human`
entries beside byte metrics are display strings, not metrics.

### Cluster scope

Every subcommand reports, or acts on, the node you are connected to. `METRICS`, `METRICS RESET`,
`STRINGPOOLSTATS` and `INDEXMEMORY` also take one node target, which fans the request out and
combines the answers as each subcommand describes:

| Target | Nodes asked |
|--------|-------------|
| `LOCAL` | The connected node only, as with no target |
| `PRIMARY` | Every shard primary |
| `CLUSTER` | What the subcommand needs for a whole-cluster figure: every node, replicas included, for `METRICS`; every shard primary for `STRINGPOOLSTATS`; one node per shard, a replica where there is one, for `INDEXMEMORY` |
| `HASHTAG hash_tag,...` | The primaries of the shards owning these hash tags |

Every node asked must have `debug-mode` enabled, or the command fails. On a standalone server
every target but `LOCAL` is an error (`TSDB: CLUSTER requires cluster mode`, naming the target),
so a given request always gets the same reply layout.

---

### TS._DEBUG HELP

Displays the available `TS._DEBUG` subcommands and their descriptions.

### Syntax

```bash
TS._DEBUG HELP
```

### Return Value

A map from each command synopsis to its description.

### Example

```
TS._DEBUG HELP
```

```
 1) "TS._DEBUG METRICS [section ...] [VERBOSE] [LOCAL|PRIMARY|CLUSTER|HASHTAG <tags>]"
 2) "Show this node's module metrics, optionally for the named sections only (VERBOSE adds kind and description); CLUSTER sums counters and histograms over every node and lists gauges per node (PRIMARY over shard primaries; HASHTAG over the primaries of the shards owning those tags)"
 3) "TS._DEBUG METRICS RESET [LOCAL|PRIMARY|CLUSTER|HASHTAG <tags>]"
 4) "Start this node's metric counters and histograms over (gauges are left alone), or every node's with CLUSTER (PRIMARY: shard primaries; HASHTAG: the primaries of the shards owning those tags)"
 ...
```

---

### TS._DEBUG METRICS

Reports module metrics: events that happen inside a command or in background work, which the
server's own `INFO commandstats` / `latencystats` cannot see. Counters are collected whether or
not `debug-mode` is on; only reading them needs it.

Each node counts what happens on it, and `METRICS` reports the connected node's metrics. With
`CLUSTER` the command fans out to every node, replicas included, and combines their metrics:
counters and histograms are summed, and each gauge's value becomes a map with one value per node
(summing refresh intervals or queue depths across nodes would hide which node they describe).
Every node must have `debug-mode` enabled, or a `CLUSTER` request fails.

A node whose build lacks a section, such as an older build during a rolling upgrade, reports
nothing for it and the request still succeeds, so the combined values leave that node out. Its
`INFO` may still carry the counters: an older build's `INFO ts_compaction` does.

The cluster view counts itself: the fan-out that collects it is an operation on the coordinator,
like any other. A reply is not an atomic snapshot, on one node or across nodes: two values may
straddle an update.

The `INFO ts_<section>` mirrors described under each section below also go into the server's crash
report. `ts_index` does not: it reads the label index under locks the
crashing thread may hold, so the crash report leaves it out rather than risk hanging. For the
same reason a crash report never initializes anything: the module builds its metrics when it
loads, so the mirrored sections appear in every crash report except one raised while the module
is still loading.

### Syntax

```bash
TS._DEBUG METRICS [section ...] [VERBOSE] [LOCAL | PRIMARY | CLUSTER | HASHTAG hash_tag,...]
TS._DEBUG METRICS RESET [LOCAL | PRIMARY | CLUSTER | HASHTAG hash_tag,...]
```

### Arguments

| Argument  | Required | Description                                                                                   |
|-----------|----------|-----------------------------------------------------------------------------------------------|
| `section` | No       | Report only these sections (case-insensitive, repeatable). An unknown name is an error that lists the valid ones |
| `VERBOSE` | No       | Report each metric's section, kind and description alongside its value                         |
| `RESET`   | No       | Start the counters and histograms of the nodes the target selects (the connected node by default) over from zero. Gauges are left alone. Takes no other argument but a node target |
| `LOCAL`   | No       | Report (or reset) the connected node only. The default |
| `PRIMARY` | No       | Report (or reset) every shard primary, replicas left out. These are the nodes an `INFO` reader that polls only primaries sees, so the two can be compared |
| `CLUSTER` | No       | Report (or reset) every node, replicas included, instead of the connected one |
| `HASHTAG hash_tag,...` | No | Report (or reset) the primaries of the shards owning these comma-separated hash tags |

At most one node target may be given. Every target but `LOCAL` combines the nodes' metrics as
`CLUSTER` does below, and is an error on a standalone server.

### Return Value

**Without `VERBOSE`:** a map from metric name to value, in a fixed order
(by section, then by name within a section). Counters are integers; gauges are integers, or doubles when
the unit is fractional (seconds). A counter or gauge whose unit is bytes is followed by a
`<name>_human` entry, a string rendering it as `INFO` renders `used_memory_human` (`925B`, `1.21K`,
`3.50M`). A `_human` entry is a display field for people, not a metric: its value is a string, and
its name is the metric's with `_human` appended, after `_total` on a counter
(`fanout_request_sent_bytes_total_human`). A scraper should skip it. A histogram's value is a map:

| Field     | Type    | Description                                                                         |
|-----------|---------|-------------------------------------------------------------------------------------|
| `count`   | integer | Number of observations                                                              |
| `sum`     | double  | Sum of the observations, in the metric's unit                                       |
| `buckets` | array   | `[le, count]` pairs for the finite bounds; `le` is a double, `count` is cumulative (observations `<= le`) |

The `+Inf` bucket is not listed: its count is `count`.

**With `CLUSTER`** the layout is the same, except that a gauge's value is a
map from node address (`host:port`) to value, one entry per node, sorted by address (a byte
gauge's `_human` entry is the same map of renderings).
Counters and histogram counts are summed over the nodes. A histogram whose buckets differ from the others' (a node on another version) is still summed, onto the union of both sets of bounds:
at a bound a node lacks, it counts what it counted at its own next bound down. Duration histograms are in seconds,
with 24 bounds at powers of two from 1 µs (`0.000001`) to 2²³ µs (about 8.4 s).

**With `VERBOSE`:** an array with one map of 5 fields per metric:
`name`, `section`, `kind` (`counter`, `gauge` or `histogram`), `value`, `description`. A byte
metric's map has a sixth, `valueHuman`, after `value`; there is no separate `_human` entry.

**`RESET`:** `OK`.

### Metrics

Names follow OpenMetrics conventions: counters end in `_total`, and a unit suffix names the
unit (durations are in seconds). The `_human` display entries are not metrics and are the one
exception.

`RESET` does not change the values underneath, which only ever increase (as a Prometheus-style
scraper expects). It records them as a baseline, and `METRICS` reports counters and histograms
relative to it.

Metrics are grouped in sections; each name starts with its section.

#### `asm`

Atomic slot migration (Valkey 9.0+). One task, with the same lifecycle names as the tasks in
[`task`](#task), prefixed `asm_` instead of `task_`:

| Task | Node | Trigger |
|------|------|---------|
| `optimize` | Importing | Compact the posting lists a completed slot import grew |

So `asm_optimize_started_total`, `asm_optimize_completed_total`,
`asm_optimize_skipped_inflight_total`, `asm_optimize_spawn_failures_total`,
`asm_optimize_forkless_deferrals_total`, `asm_optimize_running`,
`asm_optimize_duration_seconds` and `asm_optimize_last_completed_timestamp_seconds`. The task only
compacts: imported series are indexed as they arrive, hidden from reads, and published on the main
thread when the import completes. One runs at a time. An import that completes during a run counts
in `asm_optimize_skipped_inflight_total` and folds into one more pass per db, so `started` can stay
well below the number of imports. If its thread cannot start, the next completed import retries,
and the periodic optimizer gets there regardless.

| Work counter | Description |
|--------------|-------------|
| `asm_keys_published_total` | Series hidden during a slot import and published when it completed |

The exporting node has no task of its own: the server deletes the exported keys, and the type's
`unlink` callback retires them from the index like any other deletion.

The same metrics are in `INFO ts_asm`, each prefixed `ts_`, without the `debug-mode` gate, except
the duration histograms. `INFO` counts since module start: `METRICS RESET` doesn't move it.

#### `chunk`

Stored chunks that could not be read back. A compressed chunk is decoded on every read, and a
decode error ends that read with the samples decoded so far, under an OK reply. Loading rejects a
chunk whose stream disagrees with its header, so on a healthy node this stays at zero; a non-zero
value means in-memory corruption or a codec bug. The first error, and at most one per minute after
it, is also logged at `warning` level.

| Name | Kind | Description |
|------|------|-------------|
| `chunk_decode_errors_total` | counter | Reads that stopped at an undecodable sample; the reply was truncated |

The same metric is in `INFO ts_chunk` as `ts_chunk_decode_errors_total`, without the
`debug-mode` gate. `INFO` counts since module start: `METRICS RESET` doesn't move it.

#### `clustermap`

The cluster map fan-outs choose their targets from. Empty-handed on a standalone server: the
counters stay at zero, `refresh_interval_seconds` at 0 and `age_seconds` at -1.

| Name | Kind | Description |
|------|------|-------------|
| `clustermap_refreshes_total` | counter | Rebuilds from `CLUSTER NODES`, whatever their outcome |
| `clustermap_refreshes_changed_total` | counter | Rebuilds that published a new map |
| `clustermap_refreshes_unchanged_total` | counter | Rebuilds that found the topology unchanged (expiry extended) |
| `clustermap_refresh_failures_total` | counter | Rebuilds that failed, leaving the previous map in place |
| `clustermap_forced_refreshes_total` | counter | Rebuilds forced by a peer request carrying a different fingerprint |
| `clustermap_stale_marks_total` | counter | Times a peer's cluster-map mismatch error marked this node's map stale |
| `clustermap_refresh_interval_seconds` | gauge | Current adaptive refresh interval (doubles while the topology is stable, up to 5 s) |
| `clustermap_age_seconds` | gauge | Time since the map was last built or confirmed unchanged |

#### `compaction`

Compaction rules. A rule application that fails leaves the rule `dirty`: the next sample rebuilds
its open bucket from the source, but a closed bucket lost to the failure is not repaired.

| Name | Kind | Description |
|------|------|-------------|
| `compaction_failures_total` | counter | Rule applications that returned an error, and rules skipped because their destination was in use; the destination may be missing a bucket its source should have produced |
| `compaction_policy_skipped_total` | counter | `ts-compaction-policy` destinations not created because, in cluster mode, they would hash to another slot than their source, because the source already held 8 rules, or because they would hold more than 128 labels |
| `compaction_state_rebuilds_total` | counter | Writes that found a rule `dirty` and began rebuilding its open bucket from the source; counted whether or not the rebuild then succeeds |

The same metrics are in `INFO ts_compaction`, each prefixed `ts_`
(`ts_compaction_failures_total`), without the `debug-mode` gate. `INFO` counts since module
start: `METRICS RESET` doesn't move it.

#### `exec`

| Name | Kind | Description |
|------|------|-------------|
| `exec_fanout_queued` | gauge | Jobs waiting for a worker on the `ts-fanout-request` lane (peer requests and local fan-out shares) |
| `exec_fanout_running` | gauge | Jobs a worker is running on the `ts-fanout-request` lane |
| `exec_fanout_rejected_total` | counter | Jobs refused because the `ts-fanout-request` queue was full (answered as busy) |
| `exec_fanout_reply_queued` | gauge | Fan-out replies waiting for a worker on the `ts-fanout-reply` lane |
| `exec_fanout_reply_running` | gauge | Fan-out replies a worker is building on the `ts-fanout-reply` lane |
| `exec_fanout_reply_rejected_total` | counter | Fan-out replies the full `ts-fanout-reply` queue refused, built on the main thread instead |
| `exec_analysis_queued` | gauge | Jobs waiting for a worker on the `ts-analysis` lane |
| `exec_analysis_running` | gauge | Jobs a worker is running on the `ts-analysis` lane |
| `exec_analysis_rejected_total` | counter | Jobs refused because the `ts-analysis` queue was full |
| `exec_mrange_queued` | gauge | Standalone `TS.MRANGE` reads waiting for a worker on the `ts-mrange` lane |
| `exec_mrange_running` | gauge | Standalone `TS.MRANGE` reads a worker is decoding and answering on the `ts-mrange` lane |
| `exec_mrange_rejected_total` | counter | Standalone `TS.MRANGE` reads the full `ts-mrange` queue refused, answered on the main thread instead |

#### `fanout`

Counted on the node where the event happens: operations, timeouts and shard errors on the
coordinator; `served_*` and `rejected_*` on the peer answering it; message and byte counts on
the sender. A fan-out whose only target is the coordinator itself is an operation (and
`local_only`) but sends nothing.

A cancellable fan-out (a read) is also probed: a target that has not answered within
`ts-fanout-probe-interval` is sent a liveness probe, and again that long after each reply saying
it still has the request. The read fails when a probe goes unanswered for
`ts-fanout-probe-timeout`, or when the target says it no longer tracks the request (see
[Configuration Parameters](#configuration-parameters)). `TS.MDEL` is not cancellable and is never
probed; `TS._DEBUG METRICS RESET` is cancellable, so it is. The `fanout_probe*` metrics count
probes and their replies. Probes and probe replies are not counted in any of the on-the-wire
message or byte counters below (`fanout_requests_sent_total`, `fanout_responses_sent_total`,
`fanout_error_responses_sent_total` and their `*_sent_bytes_total` counterparts).

As coordinator:

| Name | Kind | Description |
|------|------|-------------|
| `fanout_operations_total` | counter | Fan-out operations started, one per command that fans out |
| `fanout_targets_total` | counter | Targets of those operations, the local node included |
| `fanout_local_only_total` | counter | Operations whose only target was this node (no RPC) |
| `fanout_duration_seconds` | histogram | Time from the start of an operation to its result |
| `fanout_inflight` | gauge | RPCs with remote shares outstanding (see `TS._DEBUG INFLIGHT`) |
| `fanout_errors_total` | counter | Shard errors of every kind, the local share included: the sum of the `fanout_errors_<kind>_total` counters |
| `fanout_errors_<kind>_total` | counter | Shard errors by kind, the local share included. Kinds: `invalid_message`, `node_unreachable`, `timeout`, `unknown_message_type`, `permissions`, `key_permissions`, `serialization`, `bad_request_id`, `internal`, `cluster_map_mismatch`, `unsupported_features`, `invalid_db`, `busy`, `database_swapped`, `answer_lost`, `forkless_save`, `custom` |
| `fanout_aborts_total` | counter | Operations ended early by an error returned as it is: a cluster-map mismatch, a permission denial, a busy shard, a forkless save's refusal, a node that stopped answering probes or lost track of its share |
| `fanout_generic_error_replies_total` | counter | Operations answered with the generic "Internal error in fanout operation" reply after a shard failed with another kind |
| `fanout_client_timeouts_total` | counter | Blocked clients answered with the timeout error |
| `fanout_client_disconnects_total` | counter | Operations ended early because their client disconnected: the local share stops, the remote shares are sent cancels (reads only; a write runs to the end) |
| `fanout_rpc_timeouts_total` | counter | RPCs whose command timeout passed with remote shares outstanding (an RPC ended by a failed probe is not counted) |
| `fanout_cancels_sent_total` | counter | Cancel messages the cluster bus accepted, sent to shares still outstanding when an RPC reached its command deadline, when a fan-out was aborted (a probe failure, say) or when it completed early |
| `fanout_cancel_send_failures_total` | counter | Cancel messages the cluster bus refused to send; the share is left to run out its own time budget |
| `fanout_probes_sent_total` | counter | Liveness probes the cluster bus accepted, for targets of this node's fan-outs |
| `fanout_probe_replies_received_total` | counter | Well-formed probe replies received, stale ones included (not those refused for unsupported envelope features) |
| `fanout_probe_replies_stale_total` | counter | Probe replies dropped because no probe they could answer was outstanding: the request is gone, the sender is not one of its remote targets, has answered, or has no probe in flight |
| `fanout_probe_replies_malformed_total` | counter | Probe replies dropped unread because their envelope or one-byte payload did not parse |
| `fanout_probe_failures_silent_total` | counter | RPCs aborted because a target left a liveness probe unanswered for `ts-fanout-probe-timeout`; the shard error is a `node_unreachable` |
| `fanout_probe_failures_unknown_total` | counter | RPCs aborted because a target answered a probe saying it no longer tracks the request and its answer never arrived; the shard error is an `answer_lost` |
| `fanout_probe_send_failures_total` | counter | RPCs aborted because the cluster bus refused to send a liveness probe; the shard error is a `node_unreachable` |
| `fanout_timer_stop_failures_total` | counter | Request timers that could not be stopped though the RPC believed one armed: a broken invariant, logged when it happens, so it should stay 0 |
| `fanout_early_completions_total` | counter | Fanout RPCs abandoned with remote shares outstanding because the fanout had already completed: a share's error, or the client disconnected |
| `fanout_setup_failures_total` | counter | Operations that failed before any remote request was sent, including those refused because a shard had no reachable node (also counted in `fanout_errors_node_unreachable_total`) |
| `fanout_blocking_denied_total` | counter | Commands refused because the client could not be blocked (MULTI, a script, a module call) |
| `fanout_send_failures_total` | counter | Requests the cluster bus refused to send, for want of a link to the node; each fails its operation at once |
| `fanout_local_share_busy_total` | counter | Local shares refused because the fan-out lane's queue was full |
| `fanout_local_share_expired_total` | counter | Local shares that waited in the queue past the deadline |
| `fanout_reply_expired_total` | counter | Replies the `ts-fanout-reply` lane did not build because the client's deadline had passed (left to the main thread, which skips a client already timed out) |
| `fanout_reply_disconnected_total` | counter | Replies not built because the client had disconnected: when the operation completed (whether or not the disconnect ended it), or while the reply waited on the `ts-fanout-reply` lane |
| `fanout_error_decode_failures_total` | counter | Error responses from peers that could not be decoded |
| `fanout_ignored_unknown_request_total` | counter | Peer answers dropped because their request is no longer in flight (it timed out, say) |
| `fanout_ignored_unknown_sender_total` | counter | Peer answers dropped because their sender is not a remote target of the request |
| `fanout_ignored_duplicate_total` | counter | Peer answers dropped because their sender had already answered |
| `fanout_ignored_after_completion_total` | counter | Shard answers dropped because the operation had already completed (after an abort, say) |

One timed-out fan-out usually counts once in both `client_timeouts` and `rpc_timeouts` (whichever
deadline reaches the client first wins), so don't add them. Local-only fan-outs have no RPC, so
only `client_timeouts` can count them.

As a peer serving a coordinator:

| Name | Kind | Description |
|------|------|-------------|
| `fanout_serving` | gauge | Requests being served, queued or running, writes included (see `TS._DEBUG PEER_REQUESTS`) |
| `fanout_served_ok_total` | counter | Requests served successfully |
| `fanout_served_errors_total` | counter | Requests whose handler failed (answered with an error response), not counting reads abandoned at their time budget |
| `fanout_reply_send_failures_total` | counter | Successful answers the cluster bus refused to send back |
| `fanout_rejected_parse_total` | counter | Requests that could not be parsed |
| `fanout_rejected_unsupported_features_total` | counter | Fan-out requests, probes and probe replies demanding envelope features this node lacks (a probe reply is counted on the coordinator that receives it) |
| `fanout_rejected_no_handler_total` | counter | Requests for an operation this node has no handler for |
| `fanout_rejected_busy_total` | counter | Requests refused because the fan-out lane's queue was full |
| `fanout_cancels_received_total` | counter | Cancel messages received from requesters that stopped waiting |
| `fanout_probes_answered_total` | counter | Liveness probes from requesters that this node answered, with a reply the cluster bus accepted |
| `fanout_dropped_expired_total` | counter | Requests dropped unrun because they were cancelled or waited in the queue past their time budget (no reply is sent: the requester has already given up) |
| `fanout_abandoned_expired_total` | counter | Requests whose read was cancelled or ran past its time budget and stopped part-way (no reply is sent: the requester has already given up) |
| `fanout_answers_discarded_total` | counter | Requests whose read finished after a cancel, so the answer was discarded instead of sent |
| `fanout_rejected_cluster_map_mismatch_total` | counter | Requests rejected because the sender's cluster map disagrees with this node's |

On the wire (counted by the sender):

| Name | Kind | Description |
|------|------|-------------|
| `fanout_requests_sent_total` | counter | Requests sent to peers, one per peer |
| `fanout_request_sent_bytes_total` | counter | Payload bytes of those requests |
| `fanout_responses_sent_total` | counter | Responses sent back to coordinators |
| `fanout_response_sent_bytes_total` | counter | Payload bytes of those responses |
| `fanout_error_responses_sent_total` | counter | Error responses sent back to coordinators |
| `fanout_error_response_sent_bytes_total` | counter | Payload bytes of those error responses |

The byte counts are the payloads this node handed to the cluster bus: the bus's own framing is
not included, and a fan-out's local share never crosses the bus.

#### `index_reconciliation`

The background pass (`ts-index-sweep`) that runs after an RDB load whose index was preloaded from
the aux field: it checks the index against the keys that actually loaded, marks dangling ids
stale and re-indexes anything the preload missed. It is a single task, so its names carry no task
identity; otherwise they mean what the [`task`](#task) lifecycle names mean.

| Name | Kind | Description |
|------|------|-------------|
| `index_reconciliation_started_total` | counter | Passes that entered the task body |
| `index_reconciliation_completed_total` | counter | Passes that returned without a panic or shutdown abort |
| `index_reconciliation_skipped_inflight_total` | counter | Always 0: passes are not single-flight |
| `index_reconciliation_spawn_failures_total` | counter | Threads that could not be started; these do not count as started passes |
| `index_reconciliation_forkless_deferrals_total` | counter | Times the repair scan found a forkless save running and waited (it checks every 100 ms) |
| `index_reconciliation_running` | gauge | Passes executing now |
| `index_reconciliation_duration_seconds` | histogram | Pass time, including the keyspace sweep when the digest check does not skip it |
| `index_reconciliation_last_completed_timestamp_seconds` | gauge | Unix timestamp of the most recent completed pass, or zero before any |

The same metrics, except the duration histogram, are in `INFO ts_index_reconciliation`, each
prefixed `ts_`, without the `debug-mode` gate.

#### `rdb`

The RDB aux field that carries the postings index, counted once per RDB that has one (not per
series), and what the series loader repaired or tolerated. A save is counted wherever the server writes the RDB: `SAVE`, `BGSAVE`, a replica's full
sync, an AOF rewrite's RDB preamble, `DEBUG RELOAD`. The fork child of a background save shares
these counters with the server, so its saves are counted on the node that forked it.

| Name | Kind | Description |
|------|------|-------------|
| `rdb_loads_total` | counter | Loads of an RDB carrying the aux field, failed ones included |
| `rdb_load_failures_total` | counter | Loads whose aux field was unreadable, of a foreign encoding version, or rejected by the parser; the index is rebuilt from the keys instead |
| `rdb_saves_total` | counter | Saves with an aux field to write, failed ones included |
| `rdb_save_failures_total` | counter | Saves that left the aux field out because the index was locked at fork time, or whose write failed |
| `rdb_save_forkless_skips_total` | counter | Forkless saves (Valkey 9.2+), which leave the aux field out; the loader indexes each key as it loads. Not part of `rdb_saves_total` |
| `rdb_forkless_create_refusals_total` | counter | Writes refused with `TRYAGAIN` because they would create a series (`TS.ADD`, `TS.INCRBY`/`TS.DECRBY`, `TS.ADDBULK` on a missing key) while a forkless save runs and a replica waits for a full sync |
| `rdb_forkless_expedites_total` | counter | Calls asking a running forkless save to capture the series a write touches without declaring them (compaction destinations, `TS.MDEL` matches), one per hash slot |
| `rdb_forkless_retries_total` | counter | Writes refused with `TRYAGAIN` because a forkless save had not yet captured every series they would write. Inside `MULTI`, a script or another module's call, every such write is refused while the save runs |
| `rdb_forkless_replicated_unguarded_total` | counter | Writes from the primary that touched series their command doesn't name (compaction destinations, renamed series' partners) while this node ran a forkless save. Applied without coordinating with the save, so this node's snapshot can miss a series, and a series the save holds misses the write (see the forkless-saves topic); set `forkless-policy` to `require-fork` on replicas |
| `rdb_load_repairs_total` | counter | Rules a loaded series broke and was repaired for, one per rule per series: empty chunks dropped, chunks out of order (but disjoint) sorted, an oversized chunk split, a chunk budget, `CHUNK_SIZE`, retention or rounding digits clamped, rounding to zero significant digits dropped, an `IGNORE` time window clamped or an `IGNORE` with an unparseable value window reset, a stray chunk encoding re-encoded or the series' encoding taken from its chunks, compaction state without an open bucket cleared or a bucket off its grid marked for rebuild |
| `rdb_load_tolerated_total` | counter | Rules a series loaded from the server's own RDB, AOF or full sync still breaks, one per rule per series: negative timestamps, overlapping chunks, a chunk of another encoding kept because its stream does not decode fully. `RESTORE` and slot imports refuse these instead |

The two series counters move per series, on any load including `RESTORE`; a rate-limited warning
names the key and the rules. On the server's own data a repair means some writer stored state it
should not have, and a tolerated rule means the series still holds it.

Successful loads are `rdb_loads_total - rdb_load_failures_total`, and likewise for saves. Neither
load counter moves when `ts-index-persist` is off and the payload is discarded, and neither
save counter moves for a save with nothing to write (persistence off, or no series) or for a
forkless save, which `rdb_save_forkless_skips_total` counts instead. A failed load
of a foreign encoding fails the whole RDB load; every other failure falls back to rebuilding the
index from the keys.

The same metrics are in `INFO ts_rdb`, each prefixed `ts_` (`ts_rdb_loads_total`), without
the `debug-mode` gate. `INFO` counts since module start: `METRICS RESET` doesn't move it.

#### `blocked_read`

Blocking reads (`TS.READ ... BLOCK`), counted on the node serving the client. A read without
`BLOCK` counts nothing.

| Name | Kind | Description |
|------|------|-------------|
| `blocked_read_blocked_total` | counter | Reads the server blocked on a key |
| `blocked_read_served_without_block_total` | counter | `BLOCK` reads served at once because enough qualifying samples already existed |
| `blocked_read_block_refused_total` | counter | `BLOCK` reads that had to wait but could not: a context that forbids blocking (`MULTI`, a script), a wait limit too large to schedule (`ERR timeout is out of range`), or the server declining to block the client |
| `blocked_read_block_timeouts_total` | counter | Blocked reads released by the timeout callback: a deadline, or `CLIENT UNBLOCK ... TIMEOUT` |
| `blocked_read_spurious_wakeups_total` | counter | Wakeups after which a blocked read re-checked its key and stayed blocked (a write that left it below `min_count`, or a condition no new sample met) |
| `blocked_read_unblocked_by_delete_total` | counter | Blocked reads released with an empty reply because their key was deleted |
| `blocked_read_blocked_clients` | gauge | Blocked reads the server still holds state for |

A blocked read ends in a reply from a wakeup, a timeout, a deletion, an error,
`CLIENT UNBLOCK ... ERROR`, or a disconnect. Timeouts and deletions have counters of their own; the
rest don't, so `blocked_read_blocked_total` is not the sum of the others. `blocked_read_blocked_clients` is moved
by the server's free callback, which runs once per block however it ended, so it returns to 0 in
all of those cases. It can differ from the `blocked_clients` of `INFO clients`, which counts every
blocked client of any command.

The same metrics are in `INFO ts_blocked_read`, each prefixed `ts_` (`ts_blocked_read_blocked_total`), without the
`debug-mode` gate. `INFO` counts since module start: `METRICS RESET` doesn't move it.

#### `string_interning`

The pool of label strings every series shares. Both are O(1) reads; `STRINGPOOLSTATS` has the
distribution and the savings figure, which cost a walk of the pool.

| Name | Kind | Description |
|------|------|-------------|
| `string_interning_bytes` | gauge | Heap held by the pool |
| `string_interning_strings` | gauge | Distinct strings in the pool |

`string_interning_bytes` is the pool total, which the `MEMORY USAGE` of the series holding those
labels already divides among themselves: adding it to the sum of every key's `MEMORY USAGE`
counts it twice.

The same metrics are in `INFO ts_string_interning`, each prefixed `ts_`
(`ts_string_interning_bytes`, with its `ts_string_interning_bytes_human` rendering), without the
`debug-mode` gate.

#### `task`

Maintenance work on this node. Select it with `TS._DEBUG METRICS task` or
`TS._DEBUG METRICS task VERBOSE`. Task identities are fixed:

| Task | Trigger |
|------|---------|
| `retention_trim` | Periodic retention trimming (10 s) |
| `tombstone_sweep` | Periodic stale-ID (tombstone) cleanup (20 s) |
| `optimize_index` | Periodic postings optimization (60 s) |
| `measure_index_memory` | Periodic measurement of every database's label index for `INFO ts_index` (30 s) |

Periodic intervals (and the 300 s empty-database cleanup) are elapsed time, independent of `hz` and
`dynamic-hz`: the server cron frequency only bounds how late a run starts, by at most one cron
period. The first cron tick after startup runs every periodic task. Time spent loading (startup,
replica full sync, `DEBUG RELOAD`) does not count toward an interval, so tasks resume on their own
schedule after a load.

Each task exposes the following names, with `<task>` replaced by its identity:

| Name | Kind | Description |
|------|------|-------------|
| `task_<task>_started_total` | counter | Runs that entered the task body |
| `task_<task>_completed_total` | counter | Runs that returned without a panic or shutdown abort; recoverable per-item errors can still occur |
| `task_<task>_skipped_inflight_total` | counter | Attempts skipped because another run holds the single-flight guard |
| `task_<task>_spawn_failures_total` | counter | Threads that could not be started; these do not count as started runs |
| `task_<task>_forkless_deferrals_total` | counter | Batches put off because a forkless save was running; a run that waits counts each retry |
| `task_<task>_running` | gauge | Task bodies executing, including time waiting for locks |
| `task_<task>_duration_seconds` | histogram | Execution time including lock waits, panics and shutdown aborts |
| `task_<task>_last_completed_timestamp_seconds` | gauge | Unix timestamp of the most recent normal completion, or zero before any completion |

The periodic tasks skip an attempt while their previous run remains in flight; the full stale-ID
sweep, which runs on its caller's thread, shares that guard. Tasks that open series for writing
(`retention_trim`, and the repair scan behind `index_reconciliation`) hold off while a forkless
save runs: retention trim ends its run and resumes from the same place next tick, and the repair
scan waits for the save to end. The generic fields are present for
every task; fields that cannot apply (such as spawn failures for the full sweep) remain zero.
A normal run can find nothing to do. Completion timestamps therefore show that a task is alive;
work and pass counters show its progress. Timestamps and running gauges survive `METRICS RESET`.

| Work counter | Description |
|--------------|-------------|
| `task_retention_trim_series_processed_total` | Series attempted by background retention trimming |
| `task_retention_trim_samples_deleted_total` | Samples physically removed by background retention trimming |
| `task_retention_trim_errors_total` | Series trim failures or failures to select a database |
| `task_tombstones_retired_total` | Tombstoned IDs retired at the end of a complete postings pass, across all cleanup paths; excludes IDs revoked or marked again during the pass |
| `task_tombstone_passes_completed_total` | Completed postings passes that retired a stale-ID snapshot for one database, across all cleanup paths |
| `task_optimize_index_passes_completed_total` | Periodic optimizer passes completed for one existing database; excludes full optimizations requested by migration |
| `task_trim_unused_dbs_passes_total` | Empty database index cleanup passes run by cron |
| `task_trim_unused_dbs_removed_total` | Empty database indexes removed by cron |

Empty database index cleanup (every 300 s, inline on the main thread) is not one of the tasks
above. It is a short pass, so it reports only `task_trim_unused_dbs_passes_total` and
`task_trim_unused_dbs_removed_total`. It has no running gauge: `METRICS` and `INFO` run on the
main thread too, so neither could ever see a pass in progress.

`task_optimize_index_last_pass_completed_timestamp_seconds` is a gauge holding the Unix timestamp of
the last completed database pass, or zero before any pass. A task invocation can process only
part of a database; its completion does not imply a complete pass. These pass metrics do not
claim that every database has been visited.

The same metrics are in `INFO ts_task`, each prefixed `ts_` (`ts_task_retention_trim_started_total`),
without the `debug-mode` gate, except the `task_<task>_duration_seconds` histograms, which INFO
has no shape for. `INFO` counts since module start: `METRICS RESET` doesn't move it.

### Examples

```
TS._DEBUG METRICS exec
```

```
1) "exec_analysis_queued"
2) (integer) 0
3) "exec_analysis_rejected_total"
4) (integer) 0
5) "exec_analysis_running"
6) (integer) 0
7) "exec_fanout_queued"
8) (integer) 0
9) "exec_fanout_rejected_total"
10) (integer) 0
11) "exec_fanout_reply_queued"
12) (integer) 0
13) "exec_fanout_reply_rejected_total"
14) (integer) 0
15) "exec_fanout_reply_running"
16) (integer) 0
17) "exec_fanout_running"
18) (integer) 0
19) "exec_mrange_queued"
20) (integer) 0
21) "exec_mrange_rejected_total"
22) (integer) 0
23) "exec_mrange_running"
24) (integer) 0
```

Start a clean window, then read one section with descriptions:

```
TS._DEBUG METRICS RESET
TS._DEBUG METRICS exec VERBOSE
```

---

### TS._DEBUG INFLIGHT

Lists the fan-out requests this node is coordinating that still wait on remote shards, oldest
first. The tool for "a fan-out is hung": which command, how long, how many peers have yet to
answer.

### Syntax

```bash
TS._DEBUG INFLIGHT
```

### Return Value

An array with one map of 6 fields per request:

| Field           | Type    | Description                                                             |
|-----------------|---------|-------------------------------------------------------------------------|
| `id`            | string  | The request id (a string: ids span the full unsigned 64-bit range)      |
| `command`       | string  | The fan-out operation, such as `cmd:mrange`                             |
| `db`            | integer | The database the request was issued in, which the peers select to serve it |
| `ageMs`         | integer | Milliseconds since the request was sent                                 |
| `remoteTargets` | integer | Peers the request was sent to                                           |
| `outstanding`   | integer | Peers that have not answered yet                                        |

Node-local: a request is in flight only on the node coordinating it. A fan-out whose only target
is this node never appears (it has no remote request), and a request leaves the list as soon as
its timeout fires or a probe fails it. On a standalone server the list is always empty.

---

### TS._DEBUG PEER_REQUESTS

Reports the fan-out requests this node is serving for its peers: the serving side of
`INFLIGHT`. The tool for "a peer is slow to answer": which requests are waiting for a worker,
which are running, and for how long.

### Syntax

```bash
TS._DEBUG PEER_REQUESTS [VERBOSE]
```

### Return Value

Without `VERBOSE`, an integer: the number of requests queued or running, the same value as the
`fanout_serving` gauge. With `VERBOSE`, an array with one map of 8 fields per request, oldest
first:

| Field         | Type    | Description                                                                 |
|---------------|---------|-----------------------------------------------------------------------------|
| `sender`      | string  | The node id of the requester                                                |
| `id`          | string  | The request id (a string: ids span the full unsigned 64-bit range); unique per sender only |
| `command`     | string  | The fan-out operation, such as `cmd:mrange` or `cmd:mdel`                   |
| `db`          | integer | The database the requester issued it in, which this node selects to serve it |
| `ageMs`       | integer | Milliseconds since the request arrived                                      |
| `state`       | string  | `queued` while it waits for a fan-out worker, `running` once one has it     |
| `cancellable` | boolean | Whether the requester may cancel it: reads may be, writes such as `cmd:mdel` never are |
| `cancelled`   | boolean | Whether the requester has cancelled it; a cancelled request stops at its next check and is not answered |

Reads and writes are both counted. A request leaves as soon as it has been answered or dropped,
so a node that is not serving anything reports `0` and an empty list. Node-local, and refused
outside cluster mode.

---

### TS._DEBUG STRINGPOOLSTATS

Returns memory usage and efficiency statistics for the global string interning pool. The pool deduplicates repeated
label names and values across all time series.

The command reports the pool of the node you are connected to. With `CLUSTER` or `PRIMARY` it fans out to one
primary per shard, and with `HASHTAG` to the primaries of the shards owning those tags, and sums their pools; every primary must have `debug-mode` enabled, or the
command fails. See **With `CLUSTER`** below for how the sums read.

### Syntax

```bash
TS._DEBUG STRINGPOOLSTATS [k] [LOCAL | PRIMARY | CLUSTER | HASHTAG hash_tag,...]
```

### Arguments

| Argument | Type    | Required | Description                                                                             |
|----------|---------|----------|-----------------------------------------------------------------------------------------|
| `k`      | integer | No       | If provided and greater than `0`, include top-K entries ranked by ref count and by size |
| `CLUSTER` | keyword | No      | Sum every shard primary's pool instead of reporting this node's. An error on a standalone server |
| `LOCAL`, `PRIMARY`, `HASHTAG hash_tag,...` | keyword | No | The other node targets (see [Cluster scope](#cluster-scope)); `PRIMARY` is the same as `CLUSTER` here. At most one target |

### Return Value

Without `k` (or `k = 0`), returns an array of 4 elements:

| Index | Name            | Description                                                               |
|-------|-----------------|---------------------------------------------------------------------------|
| 0     | `GlobalStats`   | Aggregate statistics across all interned strings (see **BucketStats**)    |
| 1     | `ByRefcount`    | Array of `[refCount, BucketStats]` pairs, grouped by external ref count   |
| 2     | `BySize`        | Array of `[size, BucketStats]` pairs, grouped by string byte length       |
| 3     | `MemorySavings` | Estimated bytes and percentage saved by interning (see **MemorySavings**) |

When `k > 0`, two additional elements are appended:

| Index | Name         | Description                                                            |
|-------|--------------|------------------------------------------------------------------------|
| 4     | `TopKByRef`  | Top-K interned strings by external reference count (see **TopKEntry**) |
| 5     | `TopKBySize` | Top-K interned strings by allocated byte size (see **TopKEntry**)      |

#### BucketStats fields

Each `BucketStats` entry is a map of 6 fields:

| Field          | Type    | Description                                              |
|----------------|---------|----------------------------------------------------------|
| `count`        | integer | Number of distinct interned strings in this bucket       |
| `bytes`        | integer | Total logical byte length of strings in this bucket      |
| `avgSize`      | float   | Average logical byte length per string                   |
| `allocated`    | integer | Total allocated memory (including Arc overhead) in bytes |
| `avgAllocated` | float   | Average allocated memory per string                      |
| `utilizationPct` | integer | Ratio of used bytes to allocated bytes, as a percentage |

#### MemorySavings fields

A map of 9 fields:

| Field                    | Type    | Description                                                                    |
|--------------------------|---------|--------------------------------------------------------------------------------|
| `memorySavedBytes`       | integer | Bytes saved by sharing interned strings across multiple references             |
| `memorySavedBytesHuman`  | string  | `memorySavedBytes` in human-readable form, e.g. `1.21M`                         |
| `memorySavedPct`         | float   | `memorySavedBytes` as a share of the pool's cost without interning             |
| `holders`                | integer | Live references to interned strings, one per outstanding slot                  |
| `holderSlotBytes`        | integer | Bytes those references spend on slots (8 bytes each), with or without interning |
| `holderSlotBytesHuman`   | string  | `holderSlotBytes` in human-readable form                                       |
| `totalStorageBytes`      | integer | What interned strings cost in total: pool `allocated` plus `holderSlotBytes`   |
| `totalStorageBytesHuman` | string  | `totalStorageBytes` in human-readable form                                     |
| `storageSavedPct`        | float   | `memorySavedBytes` as a share of `totalStorageBytes` without interning         |

The two percentages answer different questions and the gap between them is often wide.

`memorySavedPct` counts only heap allocations on both sides of the ratio, so it reports how
well the pool is deduplicating. On a label set worth interning it reads near 100% and stays
there no matter what the labels cost the server.

`storageSavedPct` adds the slot that every reference occupies to both sides. That slot exists
whether or not the bytes behind it are shared, so it cancels out of the saving but belongs in
the total — which makes this the figure to quote for how much memory interning saves overall.
It is the lower of the two, by a margin that grows as the pool deduplicates better. Measured on
a 121k-series Kubernetes-shaped label set, `memorySavedPct` reads 99.2% and `storageSavedPct`
82.1%.

For capacity planning, `storageSavedPct` is still a slight over-statement of what a series
saves: the pool cannot see the per-series container holding those slots, and it counts
short-lived references alongside stored ones. `TS.INFO`'s `memoryUsage` already amortizes the
pool across the series that share it.

#### TopKEntry fields

Each `TopKEntry` is a map of 4 fields:

| Field       | Type    | Description                                                        |
|-------------|---------|--------------------------------------------------------------------|
| `value`     | string  | The interned string value                                          |
| `refCount`  | integer | Number of external references (excluding the pool's own reference) |
| `bytes`     | integer | Logical byte length of the string                                  |
| `allocated` | integer | Total allocated memory for this string (Arc overhead + data)       |

#### With `CLUSTER`

Each node has its own pool, and replicas are left out because they mirror their primary's
labels. The reply has the same shape as on a single node, with these meanings:

- Counts, bytes and allocations are summed, so a string held by three primaries counts three
  times. `allocated` and `totalStorageBytes` are what the cluster spends on interned strings.
- `ByRefcount` buckets are keyed by each node's *local* reference count.
- `memorySavedPct` and `storageSavedPct` are recomputed from the summed byte counts.
- Top-K lists merge each primary's own top K by value, adding up `refCount` and `allocated`.
  `TopKBySize` is exact. `TopKByRef` is approximate: a string just below the cut on every node
  can be missing, and a listed string's `refCount` omits the nodes where it fell below the cut.

### Examples

Basic statistics (no top-K):

```
TS._DEBUG STRINGPOOLSTATS
```

Statistics with top 10 strings by ref count and size:

```aiignore
TS._DEBUG STRINGPOOLSTATS 10
```

The same, summed over the cluster's shard primaries:

```aiignore
TS._DEBUG STRINGPOOLSTATS 10 CLUSTER
```

---

### TS._DEBUG LIST_CONFIGS

Lists the module's configuration parameters. In compact mode (default), returns only parameter names. In verbose mode,
returns detailed metadata and the current runtime value for each parameter.

### Syntax

```bash
TS._DEBUG LIST_CONFIGS [VERBOSE]
```

### Arguments

| Argument  | Required | Description                                                                  |
|-----------|----------|------------------------------------------------------------------------------|
| `VERBOSE` | No       | When present, includes metadata and current values for each config parameter |

### Return Value

**Without `VERBOSE`:** A flat array of configuration parameter name strings.

**With `VERBOSE`:** An array with one map of 8 fields per parameter:

| Field     | Type   | Description                                                     |
|-----------|--------|-----------------------------------------------------------------|
| `name`    | string | Configuration parameter name                                    |
| `type`    | string | Value type: `integer`, `float`, `boolean`, `string`, `duration`, or `enum` |
| `default` | varies | Default value for the parameter                                 |
| `min`     | varies | Minimum allowed value, or `"none"` if unbounded                 |
| `max`     | varies | Maximum allowed value, or `"none"` if unbounded                 |
| `value`   | varies | Current runtime value                                           |
| `description` | string | What the parameter controls                                 |
| `mutable` | string | `yes` if `CONFIG SET` can change it at runtime, else `no`          |

### Configuration Parameters

| Parameter                      | Type     | Default         | Description                                                                             |
|--------------------------------|----------|-----------------|-----------------------------------------------------------------------------------------|
| `ts-chunk-size-bytes`          | integer  | 4096            | Maximum memory per time series chunk, in bytes                                          |
| `ts-encoding`                  | enum     | `compressed`    | Default chunk encoding: `CHIMP`, `GORILLA` or `UNCOMPRESSED` (`COMPRESSED` = `CHIMP`)   |
| `ts-duplicate-policy`          | enum     | `block`         | Policy for handling duplicate timestamps: `BLOCK`, `FIRST`, `LAST`, `MIN`, `MAX`, `SUM` |
| `ts-retention-policy`          | duration | `0` (no expiry) | Default retention period (milliseconds)                                                 |
| `ts-compaction-policy`         | string   | empty (none)    | Default compaction rules applied to all new time series. Filtered aggregations (`all`, `any`, `countif`, `sumif`, `share`, `none`) need an inline condition, e.g. `countif>5:1M:1h` |
| `ts-compatibility-mode`        | enum     | `extended`      | Which side of a value divergence from RedisTimeSeries to take: `EXTENDED` or `STRICT`   |
| `ts-decimal-digits`            | integer  | `none`          | Round sample values to N decimal places; `none` disables rounding                       |
| `ts-significant-digits`        | integer  | `none`          | Round sample values to N significant digits; `none` disables rounding                   |
| `ts-ignore-max-time-diff`      | duration | `0ms`           | Max time delta (ms) for which a duplicate sample is silently ignored                    |
| `ts-ignore-max-val-diff`     | float    | 0.0             | Max value delta for which a duplicate sample is silently ignored                        |
| `ts-num-threads`               | integer  | 4               | Number of worker threads for parallel query processing (1–16; startup only)             |
| `ts-fanout-command-timeout`    | duration | 5000 ms         | Timeout (ms) for fanout (cluster scatter/gather) commands                               |
| `ts-fanout-probe-interval`     | duration | 250 ms          | How often (ms) a coordinator probes the nodes still owing a fanout answer (0 = off; otherwise 50-5000) |
| `ts-fanout-probe-timeout`      | duration | 1750 ms         | How long (ms) a probed node may stay silent before the fanout fails (100-60000)         |
| `ts-cluster-map-expiration-ms` | duration | 750 ms          | How long (ms) cluster slot-map entries are cached; `0` disables caching                 |
| `ts-outliers-max-samples`      | integer  | 1000000         | Most samples one `TS.OUTLIERS` request may read (minimum 1000) |
| `ts-index-persist`             | boolean  | `yes`           | Persist the postings index as an RDB aux field instead of rebuilding it on load         |
| `debug-mode`                   | boolean  | `no`            | Enable the `TS._DEBUG` command surface                                                   |

The probe settings are read when a fan-out starts: a `CONFIG SET` applies to fan-outs started after
it. A fan-out is probed only if it is cancellable (a read, not `TS.MDEL`) and
`ts-fanout-probe-interval + ts-fanout-probe-timeout` is less than `ts-fanout-command-timeout`,
which is 2000 ms against 5000 ms with the defaults: with the defaults, a command timeout of 2000 ms
or less is never probed.

Probing trades a late failure for a possible false one. A node whose main thread is held for longer
than `ts-fanout-probe-timeout` (heavy reads, a long Lua script, a large `DEL`, a slow `fork()` for
`BGSAVE` or an AOF rewrite on a large dataset) cannot answer a probe and is reported unreachable,
although it would have answered within the command timeout. A coordinator whose own main thread
stalls that long can fail its reads the same way, since a probe's expiry is measured on the
coordinator. A node's probe reply also travels behind its own answer on the same cluster-bus link,
so if a large answer takes longer than `ts-fanout-probe-interval + ts-fanout-probe-timeout` to
arrive (a multi-MB reply on a slow link, or a node whose busy main thread drains its link slowly),
the read fails as if the node were silent. Raising `ts-fanout-probe-timeout`, or setting
`ts-fanout-probe-interval` to `0`, avoids both.

### Examples

List all config parameter names:

```valkey-cli
TS._DEBUG LIST_CONFIGS
```

```valkey-cli
1) "ts-chunk-size-bytes"
2) "ts-encoding"
3) "ts-duplicate-policy" ...
```

List configs with full metadata and current values:

```valkey-cli
TS._DEBUG LIST_CONFIGS VERBOSE
```
