# Forkless saves

Valkey 9.2 can save an RDB and stream a full sync to a replica without forking. With
`forkless-policy prefer-forkless`, a background thread writes the keys out while commands keep
running, so there is no copy-on-write memory spike and no fork pause. The server does this only
if every loaded module declares that it supports it. Valkey TimeSeries declares it only when you
ask it to.

## Enabling

Set `ts-forkless-saves` when the module loads (it can't be changed later):

```text
loadmodule /path/to/libvalkey_timeseries.so ts-forkless-saves yes
```

or `ts.ts-forkless-saves yes` in `valkey.conf`. The server also needs
`forkless-infrastructure-enabled yes` and `forkless-policy prefer-forkless`. Without the module
setting, every save falls back to a fork, and the server counts it in
`forkless_fallbacks_module` (`INFO debug`).

**On replicas:** load the module with `ts-forkless-saves yes` too. Otherwise the replica doesn't
advertise inline replication, and the primary forks to feed its full sync
(`forkless_fallbacks_missing_inband_repl` in the primary's `INFO debug`). But set the replica's
own `forkless-policy` to `require-fork`. See [Replicas](#replicas) for why.

On servers before 9.2 the setting has no effect.

## What changes for clients

A forkless save captures each key as of the moment the save started (for a disk save), or as of
the moment it reaches the key (for a full sync). The server coordinates this with the keys a
write command names. A time series write can also write series it doesn't name:

- the compaction destinations of `TS.ADD`, `TS.MADD`, `TS.INCRBY`/`TS.DECRBY`, `TS.ADDBULK` and
  `TS.DEL` (and their destinations, down the chain);
- the series `TS.MDEL` matches;
- the source or destinations of a series renamed with `RENAME`.

While a forkless save is running, such a write first asks the save to capture those series. If
the save hasn't finished with them yet, the command replies

```text
-TRYAGAIN TSDB: a forkless save has not yet captured the series this command writes; retry
```

and writes nothing. The series are now queued for the save, so an immediate retry usually
succeeds. Cluster clients already retry `TRYAGAIN`. Writes to series without compaction rules
never get it.

Inside `MULTI`/`EXEC`, a Lua script or another module's call, such a write replies `TRYAGAIN`
for as long as the save runs. The rest of the transaction still runs.

In cluster mode, a shard running a forkless save refuses its part of a `TS.MDEL` for as long as
the save runs, and the whole command replies `TRYAGAIN`. The other shards may already have
deleted their matches by then. Retrying is safe: a retry deletes what is left, and its count
covers only that.

`RENAME` is never refused. During a save, the renamed series' partners are relinked once the
save has captured them, usually within milliseconds. Compaction and `LATEST` follow the new name
in the meantime.

Retention trimming and the post-load index repair pause while a forkless save runs. A forkless
save also writes the RDB without the persisted postings index, so the next load rebuilds the
index from the series (slower on very large datasets; see `ts-index-persist`).

## Replicas

Set `forkless-policy` to `require-fork` on every replica. The module can't make a replica's own
forkless save (a `BGSAVE` on the replica, or a full sync it feeds to a sub-replica) safe, and
the replica's live data, not only its snapshot, can come to differ from its primary's.

A replica can't refuse or delay what its primary sends, so it applies the writes without
coordinating with its own save. Some of them reach series their command doesn't name:
compaction destinations, and the partners of a renamed series. For each such series:

- **If the save hasn't captured it yet**, the write is applied, and the snapshot can leave the
  series out.
- **If the save holds it at that moment**, the write can't be applied:
  - A compaction rule skips the bucket it was writing. The replica's destination misses that
    bucket for good, while the primary's has it. Each skip is counted in
    `ts_compaction_failures_total`.
  - A renamed series' partner keeps naming the old key. The replica loses that compaction rule
    and logs a warning naming the partner.

Writes applied this way are counted in `rdb_forkless_replicated_unguarded_total`, and the
module logs a warning when a forkless save starts on a replica.

## Metrics

In `INFO ts_rdb` (and `TS._DEBUG METRICS rdb`):

| Name | Meaning |
|------|---------|
| `ts_rdb_save_forkless_skips_total` | Forkless saves, which leave the postings index out of the RDB |
| `ts_rdb_forkless_expedites_total` | Requests that the save capture the series a write touches, one per hash slot |
| `ts_rdb_forkless_retries_total` | Writes refused with `TRYAGAIN` |
| `ts_rdb_forkless_replicated_unguarded_total` | Writes from the primary applied during this node's own forkless save without coordinating with it |

Retention trimming and the index repair count their pauses in
`task_retention_trim_forkless_deferrals_total` and `index_reconciliation_forkless_deferrals_total`.
