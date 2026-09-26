# Plan: append to block chunks in place

Status: **proposed**. Prototype measured 2026-09-25 on branch `investigate/block-append`
(worktree off `b33716c37`, uncommitted). Its patch and result CSVs are saved under
`target/bench-reports/block-append-investigation/`.

## Outcome of the prototype

A flush that only appends past the end of the block does not need to re-encode the block.
Re-encoding only the last partial ALP vector and the last partial timestamp miniblock, and
starting that ALP encode from the encoder state a rebuild would hold at that point, gives:

| Filled chunk, median of 36 scenarios | ALP append before | after | speedup (range) | after, vs Gorilla / Chimp |
|---|---:|---:|---:|---:|
| 4 KiB | 522 ns/sample | 116 ns/sample | 4.5× (1.3–74×) | 8.2× / 5.8× |
| 64 KiB | 422 ns/sample | 24 ns/sample | 18.5× (4.6–30×) | 1.7× / 0.9× |

Capacity is unchanged: the same number of samples fit in all 36 scenarios at both budgets,
and every length, byte count and ratio in `tools/compression_report.sh` matches the
committed baseline. All 269 chunk unit tests pass. In 384 test fills (32 datasets × both
block codecs × 1/4/16/64 KiB) every chunk reads back bit-identically to the rebuild path.

PCO gets no equivalent win; see [PCO](#pco-out-of-scope).

## Goal

Make single-sample appends to an ALP chunk cost about what a streaming codec's do, without
changing what ends up stored. Concretely:

- Chunk contents, capacity and compression ratio identical to today's rebuild path.
- Filled 64 KiB ALP append within 2× Gorilla; filled 4 KiB append several times cheaper
  than today.
- No new on-disk format, no RDB version change.

## Why appends are expensive today

`BlockChunk` buffers writes and, when the buffer fills, `flush` → `recompress_with` →
`plan_rebuild` + `encode_rebuild`: both columns are decoded in full, merged with the buffer,
and encoded again in full. The buffer flushes at whichever bound it reaches first:

| Codec | Entry cap | Byte share | Flushes every … appends |
|---|---:|---|---|
| ALP | 512 (`ALP_APPEND_BUFFER_SIZE`) | budget / 4 | 11 at 1 KiB, 43 at 4 KiB, 171 at 16 KiB, 512 from ~48 KiB |
| PCO | 64 (`PCO_APPEND_BUFFER_SIZE`) | budget / 2 | 22 at 1 KiB, 43 at 2 KiB, 64 from 4 KiB |

A chunk at its budget also folds once at least `budget / 16` bytes are buffered
(`flush_if_buffer_is_costly`), which adds about 30% more flushes near the end of a fill.

Every flush re-encodes every sample the chunk already holds, so per-sample cost grows with
chunk length and a fill is quadratic. Instrumenting the flush path showed each appended
sample being re-encoded ~10 times on `drift` and ~128 times on `drift_q2` (PCO: up to 470),
with 25–85% of ALP's flush time spent decoding the block before re-encoding it. The shapes
the block codecs compress best append worst, because those chunks hold the most samples.
See `docs/topics/encodings.md`, "Append cost of the block codecs".

## Design

### 1. An in-place extension hook on both codec traits

```rust
/// Truncate to `keep`, append `tail`, overwrite the start with `header`.
pub struct AppendPatch { pub header: Vec<u8>, pub keep: usize, pub tail: Vec<u8> }

trait TimestampCodec {
    fn append_patch(&self, encoded: &[u8], last: i64, timestamps: &[i64])
        -> Option<Result<AppendPatch, CodecError>> { None }
}
trait DoubleCodec {
    fn append_patch(&self, encoded: &[u8], values: &[f64])
        -> Option<Result<AppendPatch, CodecError>> { None }
}
```

A patch is prepared without touching the column, so the chunk can prepare both and apply
neither if either fails. `None` means the codec cannot extend in place; the default keeps
every existing codec on the rebuild path.

`AppendPatch::apply` must reserve the same ~3% headroom (`n/32`, at least 64 B) that
`encoded_size_estimate` gives a rebuild. Without it the column `Vec` doubles and
reintroduces the tail-chunk heap slack fixed on 2026-09-19. The prototype hit this exactly,
and `a_rebuild_never_doubles_a_column_under_the_production_codecs` caught it.

### 2. The fast path in `BlockChunk`

`recompress_with` first tries `try_append_in_place(pending)`, which applies only when:

- the block is non-empty (`block_horizon()` is `Some`),
- `shadowed_count == 0`,
- every pending entry is `DeltaOp::Update`, and
- the first pending timestamp is after the block's last timestamp.

It then asks both codecs for patches, applies both, and advances `compressed_len`,
`compressed_last_timestamp` and `compressed_last_value`. Anything else — an out-of-order
write, an upsert, a tombstone, a codec returning `None` or an error — falls through to the
existing rebuild unchanged. `merge_samples`, `remove_range`, `set_data` and the seal fold
keep their current paths, apart from the seal fold getting the fast path when it too is a
pure append.

### 3. `DeltaForCodec::append_patch` (byte-identical by construction)

Miniblocks are cut from gap 0 in fixed runs of 128 and carry no state between them, so:

1. Walk the miniblock headers (no payload decode) to the last miniblock.
2. If it is full, the tail is just the new gaps, starting from `last`.
3. If it is partial, unpack its `r < 128` residuals, add back its minimum, and recover its
   start timestamp as `last − Σ gaps`. Nothing before it is decoded.
4. Re-encode that miniblock plus the new gaps with the loop factored out of `compress`
   (`write_miniblocks`), and patch the count in the header.

The output is exactly what `compress` would write for the whole column. This half needs
nothing from fastalp and is independently useful, though on its own it saves little: the
value column dominates.

### 4. `AlpCodec::append_patch` with an encoder-state snapshot

Every vector but the last holds exactly 1024 values and is an independent fastalp block,
so full vectors are kept as they are. The last partial vector is decoded (≤ 1023 values,
~0.1–0.5 µs), the new values are appended, and the result is re-encoded as one or more
vectors. Walking to the last vector reads only the length prefixes.

The one subtlety is **which encoder state the tail is encoded from.** `compress` runs one
`fastalp::Encoder` across the whole column, and its cached decisions (parameters, scheme,
repeat and delta choices, the RD and dictionary caches) carry from each vector into the
next. That is also what makes a warm encode cheap: a 43-value encode costs 6–9 µs from a
fresh encoder on full-precision data and 60–260 ns with a warm cache.

Three ways of choosing the starting state were measured:

| Tail encoder starts from | Capacity vs rebuild | Verdict |
|---|---|---|
| A fresh encoder | −7% to +22% per workload (51 of 384 fills changed) | changes what is stored |
| The cache the previous *tail* encode left | catastrophic on some shapes: `deriv` at 1 KiB holds 133 samples instead of 12,293; `cached_params` alone costs `bursty_q2` 67%, `cached_use_delta` costs `counter` 59% | rejected |
| **The state a rebuild holds after the last full vector** | identical in 384/384 fills | **chosen** |

The chosen scheme keeps a snapshot of the encoder as it stood right after encoding the
column's last full vector:

- `compress` takes the snapshot when it finishes the last full vector.
- `append_patch` starts from a clone of it, or from a fresh encoder when the column has no
  full vector yet. It replaces the snapshot whenever the append completes a new vector.
- If full vectors exist but there is no snapshot — after an RDB load, a chunk clone, or
  `deserialize` — `append_patch` returns `None` and the flush rebuilds once, which
  re-creates it.

By induction every vector is encoded from the same state a rebuild would use, so the bytes
match the rebuild wherever fastalp itself is deterministic (see [Risks](#risks-and-open-questions)).
The snapshot only ever affects which bytes are chosen, never whether they decode: every
vector is self-describing.

### 5. What the snapshot needs from fastalp

The prototype stores a whole `Encoder<f64>` clone. That is not shippable, for two reasons:

- **Size.** The clone carries the encoder's working buffers (encoded values, exceptions,
  RD parts, dictionary indices, scratch), kilobytes per chunk. Only the open tail chunk of
  each series needs one, but at a million series that is gigabytes. Held inline in
  `AlpCodec`, it also grew every `TimeSeriesChunk` variant by ~850 B, including Gorilla and
  Chimp.
- **Access.** `cached_rd` and `cached_dict` are `pub(crate)`, and `CachedScheme` and
  `CachedTargetBw` live in a private module, so a chunk cannot hold them by type.

The clean fix is a small upstream API: a `Clone` cache snapshot with no buffers, e.g.
`Encoder::cache(&self) -> EncoderCache` and `Encoder::restore_cache(&mut self, &EncoderCache)`.
Parameters, scheme and flags are a few bytes; the RD dictionary is at most a few dozen; a
cached dictionary candidate is the only part that could be larger. fastalp is Apache-2.0,
so if upstream declines, a patched fork is a legitimate fallback. The snapshot should be
counted in `heap_size` / `GetSize` and dropped when the chunk is sealed, since only the open
tail chunk appends.

## PCO: out of scope

The same in-place trick does not carry over to PCO's value column. `simple_compress`
encodes the whole column as one pcodec chunk with one set of bins, so there is no
independent tail to re-encode. The one format that would give it one — cutting the column
into fixed-size pcodec chunks, which the existing `StreamState` reader already walks — was
measured and is a poor trade:

| Value column cut into segments of | 1024 | 2048 | 4096 |
|---|---:|---:|---:|
| `drift_q2` (9,745 samples at 4 KiB) | +25% bytes | +12% | +6% |
| `discrete` (13,832) | +19% | +9% | +4% |
| `bursty_q2` (7,435) | +13% | +6.5% | +29% |
| `drift`, `noisy` (64 KiB) | +0.7–0.9% | +0.4–0.5% | +0.2–0.3% |

The cost falls on the quantized and discrete shapes PCO is chosen for, while the raw-float
shapes that segment cheaply fill only 600–700 samples at 4 KiB — one segment, so nothing is
saved. PCO stays a write-once / backfill encoding. The only route to cheap PCO appends that
remains is a two-tier tail: append into a streaming format and transcode to PCO when the
chunk seals. That has its own capacity-accounting problem and is not part of this plan.

One side finding is worth a separate look: `counter` compresses **25–36% smaller** when
segmented. A whole-column pcodec encode fits a trending series poorly.

## Work plan

### Phase 1: `DeltaForCodec` in-place append

- Factor `write_miniblocks` out of `compress`; add `unpack` for one miniblock's payload.
- Add `AppendPatch`, the two trait hooks, and `try_append_in_place` with the headroom rule.
  With only the timestamp codec implementing the hook, the fast path never fires, so land
  the codec method and its tests first and the chunk wiring in Phase 3.
- Tests: a proptest that `compress(a ++ b)` equals `compress(a)` patched by
  `append_patch(b)` for random splits, lengths across the 128 boundary, negative and
  wrapping gaps; and a corrupt-input test (truncated miniblock, bad width) that expects an
  error, not a panic.

### Phase 2: the fastalp cache snapshot

- Propose the `EncoderCache` API upstream, with a determinism report alongside (below).
- If it is not accepted in reasonable time, carry a minimal patch as a fork or
  `[patch.crates-io]` entry and record why in `alp_codec.rs`.

### Phase 3: `AlpCodec` in-place append and the chunk fast path

- Implement `append_patch` and the snapshot lifecycle from design §4, holding the snapshot
  so that `AlpCodec`'s `PartialEq`, `Hash` and `Clone` ignore it and a clone starts without
  one.
- Wire `try_append_in_place` into `recompress_with`, including the seal fold.
- Tests:
  - The fill-both-ways equivalence check from the prototype (`append_probe equiv`) as a
    unit test over `DatasetRegistry`: identical samples and chunk lengths against the
    rebuild path, and identical encoded bytes on the deterministic workloads.
  - Existing heap-slack guard, plus one for a column extended in place across a vector
    boundary.
  - RDB round-trip, then append: the first flush rebuilds and later ones go in place.
  - Out-of-order write, upsert and tombstone arriving mid-fill all take the rebuild path
    and read back correctly.
  - Proptest over random interleavings of appends and in-range writes, checked against a
    `BTreeMap` model.

### Phase 4: measurement

- `tools/compression_report.sh --check`: must pass with **no** change to `len`,
  `data_size`, ratio or capacity; `size` / `sealed_size` may move only by the snapshot's
  footprint.
- Filled-chunk latency at 4 KiB and 64 KiB (commands below), before and after, same
  machine, interleaved.
- The batched merge path (`TS.ADDBULK`, `TS.MADD`), which this plan does not change but
  has never been measured on the block codecs.
- A server-level `TS.ADD` A/B on an ALP series (`tools/server_bench`), to see what share of
  the command the codec now is.
- Per-series memory (`MEMORY USAGE`) with and without the snapshot.

### Phase 5: documentation

`docs/topics/encodings.md` currently says no chunk size makes ALP a cheap appender. With
this change that is no longer true at 64 KiB, where ALP would append at Chimp's cost. The
ALP section, the operational-concern table, "On the Default" and the append-cost appendix
all need revising from the Phase 4 numbers. The compression report pages and the
Compression vs Latency page should be re-cut at the same time.

## Risks and open questions

- **fastalp is not deterministic on every input.** Encoding the same values twice with two
  fresh encoders gives different bytes (same size) for the `uniform` and `periodic`
  workloads, probably from hash ordering in its RD dictionary. Correctness is unaffected
  (decoding is exact and `DEBUG DIGEST` hashes decoded samples), but byte-for-byte tests
  must skip those workloads, and a primary and its replica can store different bytes for
  the same series. Worth reporting upstream with the Phase 2 request.
- **Small budgets on full-precision data stay expensive.** At 1–4 KiB a `drift` or `noisy`
  chunk is a single partial vector, so every flush still re-encodes the whole chunk from a
  fresh encoder: ~140 ns and ~230 ns per sample at 4 KiB. The remaining levers are fewer
  flushes (the byte share and the seal-fold floor) or the two-tier tail.
- **The snapshot is one more piece of chunk state.** It is not persisted and must never be
  required for correctness; every path that lacks it has to fall back to the rebuild. The
  tests in Phase 3 are what hold that line.
- **Memory accounting.** Even a compact snapshot adds bytes to every open ALP tail chunk;
  Phase 4 has to confirm the number before this ships.
- **Seeding shortcuts are a trap.** Reusing encoder decisions from a previous tail looks
  like a cheaper alternative to the snapshot, and it is faster, but it silently changes
  what is stored and was measured losing up to 99% of capacity on one shape. Any future
  "cheaper setup" idea should be checked with the equivalence test before being measured
  for speed.

## Methodology

Timings are wall-clock medians on an Apple M2 in release profile. Filled-chunk runs use a
dataset longer than any chunk, so appends stop at `is_full()`:

```sh
target/release/latency_report --workloads all --ts-models all --samples 40000 \
    --chunk-size 4096 --iterations 10 --warmup 1
target/release/latency_report --workloads all --ts-models all --samples 40000 \
    --chunk-size 65536 --iterations 5 --warmup 1
```

The prototype adds `tools/append_probe.rs`, with these modes:

| Mode | What it reports |
|---|---|
| `append_probe <encs> <workloads> <budgets> <iters> [off\|fresh]` | ns/sample to fill a chunk, flushes by trigger (entry cap, byte share, at-budget fold), samples re-encoded per append, and time split between decode+merge and encode. `off` disables the fast path; `fresh` encodes tails from a fresh encoder instead of the snapshot |
| `append_probe equiv` | fills every dataset both ways and compares samples, lengths and serialized bytes |
| `append_probe alpcost` / `alpsetup` / `alpdet` | fastalp encode cost against vector length; fresh vs reset vs warm encoders; determinism |
| `append_probe pcoseg` | PCO value-column bytes when cut into fixed segments |

The flush counters in the prototype (`block_chunk::probe`) are investigation scaffolding
and should not be merged.
