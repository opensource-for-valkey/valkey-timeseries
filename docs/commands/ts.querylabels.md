# TS.QUERYLABELS

Returns the distinct label names, or the distinct values of a single label, across the time
series matching a filter list.

```
TS.QUERYLABELS <LABELS | VALUES label> [HASHTAG hash_tag,... | LOCAL]
  [FILTER selector [selector ...] [HASHTAG hash_tag,... | LOCAL]]
```

`LABELS` returns the distinct label names carried by the matching series. `VALUES label`
returns the distinct values those series assign to `label`. The `FILTER` clause chooses which
series match; when it is omitted, every indexed series in the current database matches.

Each name or value appears at most once. The order of the reply is not part of the contract.

Unlike [`TS.QUERYINDEX`](ts.queryindex.md), which fails if any matching series is unreadable,
`TS.QUERYLABELS` silently omits series the caller may not read, so names and values belonging
only to unreadable series never appear in the result.

### Required arguments

<details open><summary><code>LABELS | VALUES label</code></summary>
The subtype, which must come first. `LABELS` selects distinct label names. `VALUES` selects
the distinct values of the single label name given as the next argument.
</details>

### Optional arguments

<details open><summary><code>HASHTAG hash_tag,...</code></summary>
In cluster mode, restricts fan-out to the nodes owning the comma-separated hash tags. It goes
before `FILTER` or after its selector list, which ends at it. It has no effect on a standalone
server and does not filter label names, values or series keys.
</details>

<details open><summary><code>LOCAL</code></summary>
In cluster mode, answers from the series held by the node that receives the command, without
fanning out. It goes where `HASHTAG` may, and is mutually exclusive with it. It has no effect
on a standalone server.
</details>

<details open><summary><code>selector</code></summary>
Repeated series selector that restricts which series are considered. See
[filter syntax](../topics/filter-syntax.md). At least one selector must follow `FILTER`.
</details>

#### Return

An [array](https://redis.io/docs/reference/protocol-spec#resp-arrays) of bulk strings under
RESP2, or a [set](https://redis.io/docs/latest/develop/reference/protocol-spec/#sets) under
RESP3. Empty when nothing matches.

#### Error

Returns an error reply in the following cases:

- No argument is given — wrong number of arguments.
- The subtype is neither `LABELS` nor `VALUES` —
  `TSDB: unknown subtype, must be one of LABELS|VALUES`.
- `VALUES` is given without a label name — wrong number of arguments.
- A token other than `HASHTAG`, `LOCAL` or `FILTER` follows the subtype, or a token other than
  `FILTER` follows `HASHTAG` / `LOCAL` there — `TSDB: unknown argument, expected FILTER`.
- Anything follows a `HASHTAG` / `LOCAL` given after the selector list — `TSDB: invalid argument`.
- `LOCAL` and `HASHTAG` are both given — `TSDB: LOCAL and HASHTAG are mutually exclusive`.
- `FILTER` is given with no selectors —
  `TSDB: FILTER given with no filter expressions`.
- A selector is malformed — a series-selector parsing error describing the problem.
- Every selector is negative (for example only `label!=value`), so the list is unbounded —
  `TSDB: please provide at least one matcher`.

#### Notes

- Without `FILTER`, a caller who may read every key is answered from the label index, and no
  series is opened. The cost then follows the number of label names and values rather than the
  number of series. On a standalone server, a scan of more than 8,192 index entries runs on the
  background workers described below: `LABELS` is sized by the whole index, `VALUES` by the
  values of its label. A caller who may read only some keys has each series checked instead, as
  with `FILTER`.
- An answer from the index can include the labels of a key that has expired but that the server
  has not deleted yet. With `FILTER`, or for a caller who may read only some keys, such a key is
  left out.
- On a standalone server, any other read of more than 512 series runs on a bounded pool of background
  workers, shared with `TS.OUTLIERS`, and gives the server back to other clients between
  batches of series. When every selector is an `=` or `!=` match on non-empty values, the
  series it matches are counted exactly, so a narrow filter on a large database is read
  inline. Other selectors (regular expressions, prefix and substring matches, empty values) are
  sized by how many series the database indexes. Any call inside `MULTI`, a script or a module
  call is read inline. Unreadable series are omitted either way.
- A background read is not a snapshot: it can observe changes made while it runs. The set of
  series it visits is fixed when it is planned: when every selector is an `=` or `!=` match on
  non-empty values, that is when the command arrives, otherwise when the read starts. A read that waits in the queue therefore
  misses series created in the meantime, while series deleted before their batch is read are
  omitted. When the workers' queue is full, the command fails with
  `TSDB: label query: too many queued jobs (limit 256)`.
- In cluster mode, each shard reads its share in batches in the same way.

#### Examples

Given four series labelled by `city`, `vehicle_id`, and `metric`:

```
TS.CREATE fleet:nyc:101:speed LABELS city nyc vehicle_id 101 metric speed
TS.CREATE fleet:nyc:101:fuel  LABELS city nyc vehicle_id 101 metric fuel
TS.CREATE fleet:lax:202:speed LABELS city lax vehicle_id 202 metric speed
TS.CREATE fleet:lax:202:fuel  LABELS city lax vehicle_id 202 metric fuel
```

All label names across every indexed series:

```
127.0.0.1:6379> TS.QUERYLABELS LABELS
1) "city"
2) "metric"
3) "vehicle_id"
```

All values of `city`:

```
127.0.0.1:6379> TS.QUERYLABELS VALUES city
1) "lax"
2) "nyc"
```

All values of `metric`, restricted to the NYC fleet:

```
127.0.0.1:6379> TS.QUERYLABELS VALUES metric FILTER city=nyc
1) "fuel"
2) "speed"
```

#### See also

[`TS.QUERYINDEX`](ts.queryindex.md) | [`TS.LABELNAMES`](ts.labelnames.md) |
[`TS.LABELVALUES`](ts.labelvalues.md)
