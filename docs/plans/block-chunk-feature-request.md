# Feature Request: Block chunk storage enabling whole-column (block) encodings

**Type:** Feature Request · **Area:** storage / encodings
**Status:** implemented on branch `fastalp-encoder`; this document records the
motivation and the case for the work.

---

## Summary

Add a new chunk shape — a *block chunk* — that stores samples as two
independently compressed columns (timestamps, values) and compresses whole
columns at once, through pluggable codecs. The immediate consumers are two
block encodings, **PCO** (pcodec) and **ALP** (SIGMOD 2024), which are
impossible to host on the current chunk shape. Without this, every encoding the
module can store is permanently capped at what a one-sample window can see.

## Problem: streaming encodings only examine the previous value

Every compressed encoding the module ships today — Gorilla and Chimp — is
*streaming*. Each sample compresses against exactly one thing: the sample
before it. Timestamps encode delta-of-delta through buckets sized for recently
observed deltas; values encode as XOR with the previous value inside a
leading/trailing-zero window. Chimp's ELF erasure mitigates this but does not
escape it: it is still per-value and still previous-value-only.

A one-sample window is a hard ceiling on what the codec can exploit:

- **No column-global structure.** The codec never sees the distribution of the
  whole chunk, so it cannot use global minima/maxima for bit-packing,
  frame-of-reference deltas, dictionaries, or repetition that is not adjacent.
  A shape that repeats every other sample costs nearly full price, because
  from sample *i* the codec can only see sample *i − 1*.
- **Quality depends on ordering, not distribution.** A single outlier (a
  mantissa flip, a one-off timestamp gap) forces a full re-baseline, and every
  sample after it pays until the window recovers. The same data in a different
  order compresses differently — a property of the algorithm, not the data.
- **Per-sample metadata is pure overhead.** Every ELF marker and control bit is
  paid once per value. A block codec pays comparable structure once per block
  and amortizes it across hundreds of samples.

Block encodings have none of these limits: they see the whole column at once.
Delta → frame-of-reference → variable bit-packing per miniblock, pcodec's
adaptive column modeling, and ALP's decimal decomposition with exception
storage are all operations that do not exist in a one-sample window. The
streaming chunk contract — sample in, bit out — cannot host any of them, so
adding block encodings means adding the chunk shape they require.

## Proposed feature

A `BlockChunk` with two tiers: the encoded columns, and a buffer of writes not
yet folded into them. The shape is generic over a **value codec** and a
**timestamp codec** behind a common trait contract (`DoubleCodec` /
`TimestampCodec`), each with a mandatory `id()` written into and validated from
the serialized envelope.

### The second tier is a delta overlay, not just an append buffer

Calling it an append buffer undersells it. Buffer entries are `DeltaOp::Update`
or `DeltaOp::Tombstone`, so the tier absorbs three kinds of write without
touching the encoded columns:

- **Appends** past the block's last timestamp, the common case.
- **Interior deletes**, staged as tombstones. A read skips the sample
  underneath rather than paying for a rebuild.
- **Out-of-order writes** that land inside the block's range, where the
  duplicate policy can settle the collision without reading the value
  underneath.

`shadowed_count` tracks buffer entries standing on top of an encoded sample —
a tombstone hides one and an update replaces it, so either way the pair reads
as a single sample. Keeping that count correct is what keeps `len()` equal to
the number of samples `iter()` yields, and it is the invariant most of the
chunk's edit paths exist to maintain.

### Two bounds on how long a write stays uncompressed, not one

A pending write sits uncompressed and is charged against the same byte budget
as the encoded columns, so deferral costs chunk capacity. Two independent
bounds cap it, and a write folds in at whichever it reaches first:

- **A sample count** (`APPEND_BUFFER_SIZE`, a const generic), which binds at
  large budgets.
- **A byte share** of the chunk budget (`DoubleCodec::max_append_buffer_bytes`,
  defaulting to a quarter), which binds at small ones.

The split is deliberate, and the two codecs resolve it in opposite directions
because their rebuild costs differ by roughly 5×. PCO buffers 64 entries at a
half share: letting the share govern instead was measured at 512 entries and
costs `bursty_q2` 43% of its ratio at 4 KiB, which the ratio leader should not
pay. ALP buffers 512 at the trait's quarter share: the same change costs it
under 3% and buys a 7.8× cheaper write. See the sweep in
`docs/plans/alp-encoder-plan.md`.

### The two codecs that ship

- **PCO** — pcodec value column + `DeltaForCodec` timestamps.
- **ALP** — `fastalp` value column, framed in 1024-value vectors so the
  crate's per-block parameters stay bounded, + `DeltaForCodec` timestamps.

Both register as new `ChunkEncoding` discriminants (4 and 5) and protobuf
`CompressionType` values, so they persist through RDB and survive a module
reload.

## Why this is worth doing

Measured on the branch against the 28-scenario baseline matrix (regenerated
after the append-buffer sweep; see `docs/plans/alp-encoder-plan.md`):

| Encoding | Geomean ratio | Worst case (of best) |
|---|---|---|
| PCO | **5.41** | 0.88 |
| ALP | 5.00 | 0.64 |
| Chimp (default) | 3.35 | 0.05 |
| Gorilla | 3.03 | 0.10 |

- Both block codecs beat both streaming codecs on ratio **and** have a
  dramatically shallower worst case: Chimp's floor is 0.05 of the best
  available ratio and Gorilla's 0.10, where ALP's is 0.64 and PCO's 0.88.
- The gains come from exactly the structures a one-sample window cannot see:
  constant columns at 0.024 B/sample (665×), quantized decimals 1.8–3.3×
  better than Chimp.
- ALP is additionally the fastest encoding on bulk encode and all three read
  paths in 36/36 latency scenarios (median 3.0× Chimp bulk encode, 2.9× the
  better streaming codec on a full scan).
- The infrastructure cost is paid once: any future block codec is a
  `DoubleCodec` implementation, not a new chunk.

## Trade-offs

The first two are inherent to the shape and are why block encodings are a
per-series choice rather than the default. The last three are the costs a
reviewer should weigh before adopting one on a write-heavy series.

- **Append penalty, and it is budget-dependent.** Buffered writes plus a
  whole-column re-encode on flush. Which of the two buffer bounds binds decides
  the cost, so the chunk budget has to be quoted with the figure: at the
  shipped 4 KiB chunk size the byte share binds and ALP is ~8.9× Chimp's median
  per-sample append, while at a 1 MiB budget the count binds instead and ALP is
  0.51× Chimp — the cheapest appender of any encoding here. PCO, whose count is
  deliberately low, stays at ~22× Chimp at every budget.
- **Write amplification.** Every flush re-encodes the whole block, bounded by
  the two buffer bounds above and the chunk budget.
- **Retention forces a rebuild of the head chunk on every window advance.**
  Retention is applied eagerly per write, and `TimeSeries::trim` removes the
  expired prefix from the boundary chunk with `remove_range(0, min_ts - 1)`.
  A `BlockChunk` rebuilds unconditionally when the removal window covers the
  block's first timestamp — deferring it would leave `first_timestamp()`
  reporting a sample reads no longer yield. So a PCO or ALP series with a
  retention policy re-encodes its head block on every write that advances the
  window. This is not covered by the append figures above and not measured by
  the compression baseline, which sets no retention.
- **Out-of-order writes bypass the buffer under most duplicate policies.**
  Only `KeepLast` on a non-NaN value settles a collision without reading the
  sample underneath. Under every other policy — including the default,
  `Block` — a write landing inside the block's timestamp range takes
  `plan_rebuild`: both columns decoded in full, both materialized as `Vec`s of
  every sample, and both re-encoded unless the policy rejects the write. A
  series taking sustained out-of-order traffic on a block encoding pays that
  per write. This is the chunk's worst write path and it is reachable from the
  default configuration; "Follow-up" below proposes removing it.
- **`fastalp` is a young crate with a decoder that trusts its callers.** It has
  raw-pointer decode paths, `unreachable_unchecked`, and `MaybeUninit` stack
  buffers; the header and length checks exist, but the unpack kernels have
  none. Untrusted bytes reach it through `RESTORE` and RDB load. Mitigated by
  frame validation before any decode, corrupt-input proptests (truncation, bit
  flips, arbitrary bytes, a plausible header over garbage), ASAN in CI, and
  the malformed-`RESTORE` integration tests; the version is pinned exactly
  (`=0.1.42`) and every bump needs a diff read. It also has one maintainer — if
  it goes quiet the fallback is to vendor the ~15 source files under
  `third_party/` (Apache-2.0 permits it, keep the NOTICE) rather than rewrite.
- **Complexity.** A two-tier chunk with a merge iterator, a shadowing
  invariant, and a validated serialization envelope is more machinery than a
  bitstream.

## Non-goals

- **The default encoding is unchanged.** Chimp stays, because a default serves
  single-sample ingest at the default chunk size, and that is the one axis both
  block codecs lose on there. (ALP overtakes every encoding on append at large
  budgets, but a default has to be right at the shipped 4 KiB.) Note
  that this is a default, not a constraint: `ts-encoding` accepts any encoding
  name, so an operator can make PCO or ALP module-wide — inheriting the append
  and retention costs above on every series that does not override it.
- **No change to the cluster fan-out policy.** `samples_to_chunk` still picks
  Chimp above 16 samples and uncompressed below, and it is the only producer
  feeding `serialize_chunk`, so a block chunk never crosses the wire. The
  protobuf `CompressionType` enum does gain `COMPRESSION_TYPE_PCO = 4` and
  `COMPRESSION_TYPE_ALP = 5`, because the mapping from `ChunkEncoding` has to
  be total — but nothing emits them, so a mixed-version cluster is unaffected.
- **No change to the RedisTimeSeries-compatible surface.** `TS.INFO` still
  reports `chunkType` as `compressed` or `uncompressed`; RDB and AOF byte
  formats remain module-internal.

## What does change on the command surface

Stated plainly, because the previous section is easy to over-read:

- `TS.CREATE ... ENCODING pco` and `ENCODING alp` are new accepted values, and
  `TS.INFO` reports them in the module's own `encoding` field.
- Both are **additive extensions, not divergences**, by the criterion in
  `CompatibilityMode`: RedisTimeSeries errors on this input rather than
  accepting it and returning something different, so they stay available in
  both `extended` and `strict` compatibility modes and are correctly ungated.

## Compatibility and operational notes

- **Downgrade is not supported.** A module build predating this work rejects
  chunk encodings 4 and 5 at RDB load with `INVALID_CHUNK_ENCODING`, which
  fails the keyspace load rather than the individual key. Adopting a block
  encoding on a series is a one-way door until the reading build is upgraded.
- **The envelope is codec-id-tagged but not versioned.** A load validates that
  the persisted `id()` matches the codec it is about to hand the bytes to and
  rejects a mismatch, which covers a swapped or corrupt envelope. It does not
  cover a *revision* of a codec's payload layout under the same id — that
  would misdecode silently. The convention, therefore: any breaking change to
  the PCO or ALP byte layout takes a new id (`"ALP2"`), not a new meaning for
  the old one. The removed `entropack-alp` codec is the precedent — it also
  wrote `"ALP"`, but under discriminant 4, which now means PCO, so an old dev
  RDB fails at the PCO codec-id check rather than reaching this decoder.

## Follow-up: resolve collisions without rebuilding the block

Not required to land the chunk shape, but it removes the trade-off above rather
than documenting it, and the machinery it needs is already here.

### What the rebuild is actually paying for

`add_with_policy` routes to `plan_rebuild` whenever the write lands inside the
block's timestamp range and the policy is not `KeepLast`-on-a-non-NaN. That
conflates three questions, and answers all of them the most expensive way:

1. **Is there a sample at this timestamp at all?** `is_in_compressed_range`
   only tests `first <= ts <= last`, so an out-of-order write into a *gap*
   inside that range takes the full rebuild to discover there was nothing to
   resolve against. It should have been a plain buffered insert.
2. **Does the policy need the stored value?** `Block` never does. Both branches
   of `duplicate_value` return `raise_block_error()` — for `Block`, existence
   *is* the answer, and existence is a timestamp-column question.
3. **Does answering it require re-encoding?** No. The buffer is a delta
   overlay: a resolved value can be written as a `DeltaOp::Update` shadowing
   the block's sample, which is exactly what `merge_into_buffer` already does
   for `KeepLast`. Re-encoding on the spot is the work the buffer exists to
   defer.

### Proposed shape: resolve, then buffer

Replace the single-sample rebuild with three tiers, chosen by what the policy
actually needs:

**Tier A — existence only (`Block`).** Walk the timestamp column, stopping at
the first timestamp `>= ts`; `compressed_contains` already does this. Present →
return `TsdbError::DuplicateSample`, chunk untouched. Absent → `buffer_write`.
No value decode, no allocation, no encode.

**Tier B — the stored value is needed (`KeepFirst`, `Min`, `Max`, `Sum`, and
`KeepLast` on NaN).** Walk both columns in lockstep, stopping at `ts`. Absent →
`buffer_write`. Present with `old` → `policy.duplicate_value(ts, old, new)?`;
propagate an error without mutating; otherwise buffer `Update(resolved)` at
`ts`, incrementing `shadowed_count` only if the slot was newly inserted. Still
no encode.

**Tier C — the block is not consulted (`KeepLast` on a non-NaN, or a timestamp
outside the block's range).** Unchanged.

One refinement inside Tier B: skip the buffer write entirely when
`resolved.to_bits() == old.to_bits()`, since the chunk already reads that value
there. Bit comparison rather than `==`, for the reason `DeltaOp`'s `PartialEq`
gives. This makes `KeepFirst` on an existing sample a true no-op — no buffer
slot consumed, no flush pressure brought forward — which is what it means. It
also collapses the `KeepLast`-on-NaN carve-out for free: `duplicate_value`
resolves that case back to `old`, so Tier B recognizes it as a no-op instead of
needing a special case.

### The batch path

`needs_block_values` sends a whole batch to `merge_into_block` on the same
reasoning, and generalizes the same way: a `merge_resolving_against_block` that
walks both columns once and feeds the resolved values into `insert_sample` — in
other words `merge_pending`, supplied with block values instead of assuming it
never needs them.

Whether the full rebuild is still worth keeping for large batches is a real
question, not a rhetorical one: a batch that shadows most of the block leaves
the buffer holding a large fraction of the chunk uncompressed, and `data_size`
charges every pending write its full 24 bytes. The honest first answer is to
keep the rebuild path but stop *routing by policy* — route by size, and let
`flush_if_needed` and `flush_if_buffer_is_costly` fold the resolutions in when
they get expensive, since those bounds already exist to make exactly this
judgment.

### Why the shadowing is sound

Nothing new is required of the format or the invariants. `MergeSortIterator`
already prefers a buffer `Update` over the block sample at the same timestamp;
`shadowed_count` already keeps `len()` equal to what `iter()` yields;
`last_value_opt` already breaks ties toward the buffer; `validate_loaded_state`
already tolerates an `Update` at any timestamp, constraining only tombstones to
the block's range; and serialization already persists updates. The change moves
writes between existing tiers rather than adding a state.

### Expected effect, and the risk

The gap-insert case goes from a full decode plus a full re-encode to an
amortized buffered insert. `Block` on a genuine duplicate goes from decoding
both columns and materializing two block-sized `Vec`s to a partial scan of the
smaller one.

The risk is the mirror of the gain: more writes land in the buffer, so
`data_size` rises sooner and the chunk seals earlier, trading ratio for speed.
That is the same trade the append-buffer sweep measured, and it should be
measured the same way — except that **the baseline matrix has no out-of-order
workload shape today**, so there is nothing to measure against. Adding one is a
prerequisite for this change, not a follow-up to it.

### Tests, with the instruments that already exist

`PagedDoubleCodec` counts decoded values and `CountingTimestampCodec` counts
decoded timestamps, which is precisely what these assertions need:

- `Block` on a duplicate inside the block → `DuplicateSample`, **zero** values
  decoded, digest unchanged.
- `Block` into a gap inside the block's range → sample buffered, zero values
  decoded, `encoded_values` byte-identical.
- `KeepFirst` on an existing sample → chunk unchanged *and* buffer length
  unchanged, covering the bitwise-equal skip.
- `Min` / `Max` / `Sum` on an existing sample → correct resolved value,
  `encoded_values` unchanged, `len()` unchanged, `shadowed_count` incremented
  by one.
- A mixed sequence, then `len()` against `iter().count()` and an RDB
  save/load round trip, since more reachable states now carry shadowing
  updates.
- `bulk_merge_sorts_input_and_applies_duplicate_policy` must keep passing
  unmodified: it asserts resolved values, not which tier stores them, which is
  the right contract for this change to preserve.

## Acceptance criteria

1. `BlockChunk` satisfies the existing `Chunk` contract: append, range read,
   removal, `split`, `optimize`, RDB save/load, and wire
   serialize/deserialize.
2. The block-specific edit paths hold their invariant: `upsert_sample` under
   every duplicate policy and `merge_samples` on batched input both leave
   `len()` equal to the number of samples `iter()` yields, with tombstones and
   shadowed entries counted once.
3. Adversarial floats (NaN payloads, ±inf, −0.0, subnormals, extremes)
   round-trip bit-exactly through both block codecs.
4. Corrupt input is rejected rather than misdecoded, at both layers and for
   every codec: the envelope on codec-id mismatch or structural corruption,
   and each column codec (`PcoCodec`, `AlpCodec`, `DeltaForCodec`) on
   truncation, bit flips, and arbitrary bytes. Coverage is property-based, not
   a single truncation case per codec.
5. PCO and ALP pass the integration matrix — create, save, restore, malformed
   restore — and the compatibility suite gains a case asserting that
   `ENCODING pco` is accepted here and rejected by the reference server, so
   the additive extension is pinned as an extension rather than drifting into
   an untested divergence.
6. `tools/compression_report.sh --check` passes against a regenerated
   baseline, the latency and scan benches cover the block path, and the append
   penalties in Trade-offs are pinned by a latency baseline check so a
   regression is caught the way a ratio regression is.
