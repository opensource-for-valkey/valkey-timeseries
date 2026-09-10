# Plan: `alp` block encoder on top of `fastalp`

Status: **implemented 2026-09-10**. Phases 0-5 complete; only the append-buffer sweep is outstanding.
Branch: `fastalp-encoder`.

## Outcome (2026-09-10)

The fitness gate passed, with a different headline than expected. Final figures come from
regenerated `compression_report` and `latency_report` runs, not from the throwaway spike.

**Ratio**: ALP is *not* smaller than PCO. Geomean 5.03 across the 28 baseline scenarios
against PCO's 5.41, Chimp's 3.35 and Gorilla's 3.03. It wins 7/28 outright, is within 5%
in 15/28, and its floor is 0.64 — against Chimp's 0.05 and Gorilla's 0.10. Second place on
ratio, but a different class from the streaming pair.

**Latency**: this is where it earns its place. Across 36 workload × timestamp-model
scenarios it is the fastest compressed encoding on **bulk encode and all three read paths,
36/36 each** — median 3.0× Chimp on bulk encode, 2.9× the better streaming codec on a full
scan, 1.5× PCO. It is the *slowest but one* on per-sample append, 4.8× Chimp's median,
which is five times better than PCO's 22× but still an order of magnitude off the
streaming pair.

So the shipped position is: **fastest reads and fastest bulk encode, near-PCO ratio, and a
real per-sample append penalty.** Good for batch-written or read-bound series; not a
default, and not for high-rate single-sample ingest.

Where it beats PCO on size at 4 KiB: `counter` (0.714 vs 0.812 B/sample), `noisy_q2`
(1.903 vs 2.066), `periodic_q2` (1.248 vs 1.352). Where it loses: `bursty_q2` at 1.6× PCO,
and `constant` at 0.037 vs 0.024 B/sample (both effectively free).

### Incidental finding: the compression baseline was 10 days stale

Regenerating it moved PCO on nearly every row, and none of that is caused by ALP. PCO
improved 10-15% on 19 rows, and its `constant` ratio fell from 5,793× to 665×. The old
figure was impossible: it implied a 65,536-sample chunk in 181 bytes, when `DeltaForCodec`
alone needs ~1 KB for 65,536 regular timestamps (512 miniblocks × ~2-4 bytes each). The
new 1,577 bytes is consistent with that. The block-accounting fixes committed 2026-09-06
to 2026-09-09 corrected an under-report, and the baseline had not been regenerated since
2026-08-31 (`eaa5789d`), so `tools/compression_report.sh --check` would have been failing
on this branch before this work. The stale figures had also propagated into
`docs/topics/encodings.md`; they are corrected there now.

Resolved open questions:

- **Forced delta mode**: measured, and rejected. `compress_delta_into` helps only
  `periodic` (87.6% of automatic) and badly hurts `discrete` (314%). The crate's automatic
  per-block choice stands.
- **Should ALP be the default?** No. It beats Chimp on ratio, bulk encode and every read
  path, but loses on per-sample append by 4.8×, and appends are what a default does most.
- **Append buffer share**: left at the trait default (a quarter), not the half the removed
  `entropack-alp` codec needed. That codec's half was compensating for padding every vector
  to 1024 values, which `fastalp` does not do. A sweep is still owed (Phase 4).
- **Codec id**: `"ALP"`, no collision. See the risk note at the end.

## Goal

Add a fifth chunk encoding, `ALP`, as a `BlockChunk` whose value column is compressed by
the [`fastalp`](https://crates.io/crates/fastalp) crate (pure-Rust ALP, SIGMOD 2024) and
whose timestamp column uses the existing `DeltaForCodec`. It slots in beside `PCO` as a
second block codec: same buffer/flush machinery, same serialization envelope, a different
value compressor. The pitch is PCO-class ratios on decimal-quantized data with an encoder
that is orders of magnitude cheaper, which is exactly the gap the encodings guide leaves
open today ("PCO: slowest encoder by far ... not for live ingest").

## History worth knowing

An `ALP` encoding already existed on this branch and was removed in `eaa5789d`
(2026-08-31, "remove AlpChunk and AlpCodec implementations"). It was built on the
`entropack-alp` git crate. Two lessons carry over:

- That crate padded every vector to 1024 values, so a rebuild cost hundreds of microseconds
  regardless of block length, and the append-buffer share had to be raised to half the
  budget to hide it. `fastalp` carries u8/u16/u32 counts and does not pad, so the share
  should be re-measured from the default quarter, not inherited.
- The old `ChunkEncoding::Alp` held discriminant **4**, which was then reassigned to `Pco`
  when ALP was removed. The new ALP must take **5** in both `ChunkEncoding` and the
  protobuf `CompressionType`. Nothing shipped with ALP=4, so no migration is needed, but
  do not "restore" the old number.

The removed files (`git show eaa5789d^:src/series/chunks/alp/...`, the ALP section of
`docs/topics/encodings.md`, and `test_save_restore_alp_encoding` in
`tests/test_ts_save_and_restore.py`) are a useful starting point for prose and test
shape, but the codec itself is a rewrite: the wire format and the crate API are different.

## Dependency assessment (`fastalp` 0.1.42)

| Item | Finding |
|---|---|
| License | Apache-2.0 in the manifest and on crates.io. Compatible. The repo has no LICENSE file; the manifest field is what crates.io publishes. Note it, do not block on it. |
| Deps | `fearless_simd` 0.7 (MSRV 1.89) and `thiserror` 2. Nothing else. |
| Toolchain | Edition 2024, builds clean on our 1.96 toolchain (`cargo check` verified locally). |
| Maturity | 0.1.x, single maintainer, active (last commit 2026-09-09). Pin an exact version: `fastalp = "=0.1.42"`. |
| Unsafe | Heavy: raw-pointer decode paths, `unreachable_unchecked`, `MaybeUninit` stack buffers. Header/length checks exist (`UnexpectedEof`, `CorruptedData`, `BufferTooSmall`), but the unpack kernels have none and trust their callers. Untrusted bytes reach this decoder via `RESTORE` and RDB load, so corrupt-input fuzzing is a gate, not a nicety. |
| Format | One self-describing block per `compress` call: 1-byte descriptor, 0/1/2/4-byte count, 2-byte params, then payload. Chooses among FOR-ALP, Delta-ALP, dictionary, ALP-RD and RAW fallback per block. **The exception ceiling is an absolute 128 per block**, not a percentage. |

That last row drives the design below.

## Design

### Module layout

```
src/series/chunks/alp/
  mod.rs          pub use alp_chunk::*; pub use alp_codec::*;
  alp_codec.rs    AlpCodec: DoubleCodec, envelope, iterator, unit tests
  alp_chunk.rs    pub type AlpChunk = BlockChunk<AlpCodec, ALP_APPEND_BUFFER_SIZE, DeltaForCodec>;
```

Mirrors `src/series/chunks/pco/`. `AlpCodec` is a unit struct deriving
`Clone, Debug, Default, PartialEq, Eq, Hash, GetSize`, with `id() == "ALP"`.

### Value column format: vectors of 1024, framed

Do **not** hand the whole column to `fastalp` as one block. Split it into vectors of
`fastalp::CHUNK_SIZE` (1024) values, compress each with the same `Encoder<f64>` so its
parameter cache carries across vectors, and frame them:

```
u32 LE   total value count
repeat:
  uvarint  byte length of this vector's fastalp block
  bytes    fastalp block (count is 1024 for every vector but the last)
```

Why frame rather than use the crate's native u32 count:

- **Exception ceiling.** 128 exceptions is 12.5% of 1024 but 0.2% of a 64 KiB chunk's
  column. A long column with 129 NaN/inf/non-decimal values anywhere in it falls back to
  RAW at 8 B/sample. Per-vector blocks keep the ceiling local, as the ALP paper intends.
- **Locality of parameters.** One `(exp, fac, bit_width)` for a 100k-value column pays the
  widest outlier's width everywhere. Per-vector parameters are why ALP works.
- **Lazy reads.** The byte length lets the iterator skip to the next vector without
  decoding, so a `get_range` on the head of a block decodes one vector, the same
  page-at-a-time property the `DoubleCodec::iter` docs ask for and PCO already has.
- **Cheap upfront validation.** `iter` walks the frame: every uvarint must land inside the
  buffer, every non-final vector must report 1024 via `fastalp::count`, and the counts must
  sum to the header. That satisfies the trait's "reject bytes `compress` could not have
  produced" without decoding anything.

At the 4 KiB default a column rarely exceeds two vectors, so the framing costs a few bytes;
at 64 KiB and above it is what keeps the ratio honest.

### `DoubleCodec` implementation

- `compress`: empty input writes zero bytes (matches PCO and the block layer's
  "never flushed costs nothing" convention). Otherwise one `Encoder::<f64>::with_capacity(1024)`
  per call, `compress_into` per vector into a scratch `Vec<u8>`, then frame. Report
  `BlockMetadata { total_count, compressed_size }`.
- `iter`: validate the frame, return `AlpIter<'a>` holding the remaining bytes, a
  `Vec<f64>` page buffer (capacity 1024) and a cursor. Decode a vector with
  `decompress_into_slice` on demand. A decode failure after construction is a corrupt
  payload that slipped past frame validation; log once and end the iterator, which is the
  behaviour `block_iter` in `timeseries_chunk.rs` already documents for PCO.
- `decompress`: iterate into `dst_data`; a short destination returns
  `CodecError::LengthMismatch` with the real count, an oversized one is fine. Same
  contract PCO's tests pin.
- `max_append_buffer_bytes`: start at the default (quarter). Re-measure in Phase 4; the
  half that the old codec needed was compensating for padding `fastalp` does not do.
- `ALP_APPEND_BUFFER_SIZE`: start at 64 like PCO, measure against 128.

Errors from `fastalp::Error` map to `CodecError::ProviderError(err.to_string())`, except
`BufferTooSmall`, which becomes `LengthMismatch`.

### What stays untouched

`BlockChunk`, `DeltaForCodec`, the serialization envelope, merge, tombstones, RDB. The
codec id check in `block_chunk/serialization.rs` is what guards against a payload written
by a different value codec being misread; nothing more is needed there.

## Work plan

### Phase 0: fitness spike (half a day, no wiring)

Before touching the enum, prove the crate earns its place.

1. Add `fastalp = "=0.1.42"` to `Cargo.toml`.
2. Write `AlpCodec` with the framing above and its unit tests (Phase 1 list) in
   `src/series/chunks/alp/`, exposed only within the crate.
3. Throwaway harness (scratch, not committed): run the `tools/compression_report.rs`
   workloads through `BlockChunk<AlpCodec, 64>` and `PcoChunk` at 4k and 64k, print ratio
   and bulk-encode time side by side.
4. Corrupt-input fuzz: a proptest that takes a valid encoded column, applies random
   truncation and byte flips, and asserts `iter`/`decompress` return `Err` or a value
   sequence, never panic. Run it under `ASAN_BUILD=true` via `./build.sh` (the unit tests
   run inside that pass) and, if practical, `cargo +nightly miri test` on just this module.

Go/no-go: ALP should match PCO within ~10% on the quantized shapes (`*_q2`, `constant*`,
`counter`, `discrete`) and beat it by a wide margin on bulk encode. If the fuzz finds a
crash in the crate, stop and file it upstream; do not wrap the decoder in `catch_unwind`
(UB is not a panic).

### Phase 1: codec and chunk (committed)

Files: `src/series/chunks/alp/{mod.rs,alp_codec.rs,alp_chunk.rs}`, `src/series/chunks/mod.rs`
(`mod alp; pub use alp::*;`), `Cargo.toml`.

Unit tests in `alp_codec.rs`, modelled on `pco_codec.rs`:

- bit-exact round trip of `-0.0`, `0.0`, NaN with payload, ±inf, `MIN_POSITIVE`,
  subnormal `from_bits(1)`, `MAX`, `MIN`;
- round trip at vector boundaries: lengths 1, 1023, 1024, 1025, 2048, 2049, 5000;
- a column with >128 special values spread across vectors still compresses (does not fall
  to RAW everywhere), which is the framing's whole justification;
- `iter` rejects: empty-but-nonzero header, truncated frame, uvarint overrunning the
  buffer, non-final vector with count != 1024, count sum mismatch, garbage bytes;
- `decompress` short destination errors, oversized succeeds, empty input writes nothing;
- proptest round trip against `RawDoubleCodec` (arbitrary `f64` bit patterns, lengths
  0..5000);
- a `BlockChunk<AlpCodec, 4>` smoke test through `ChunkOps` (append across flushes, delete,
  upsert, serialize/deserialize), since `test_codecs.rs` only covers the raw codecs.

### Phase 2: wiring (the 8-arm checklist)

Every place PCO was threaded through when it was added; `git show 3504b56b` and the
removal commit `eaa5789d` are the exhaustive lists. In order:

1. `src/series/chunks/chunk.rs`: `ChunkEncoding::Alp = 5`, `name()` = `"alp"`,
   `TryFrom<u8>` arm, `parse_encoding` entry `"alp"`; the discriminant test that enumerates
   invalid values (`[0, 5, 6, 255]` becomes `[0, 6, 255]`).
2. `src/series/chunks/timeseries_chunk.rs`: `Alp(AlpChunk)` variant and arms in `new`,
   `get_encoding`, `iter` (via `block_iter`), `range_iter`, `split`, `save_rdb`,
   `load_rdb`, `serialize`, `deserialize`, `debug_digest`.
3. `proto/v1/common.proto`: `COMPRESSION_TYPE_ALP = 5;` then
   `VALKEY_TS_PROTO_REGEN=1 cargo build` and commit the regenerated
   `proto/v1/generated/valkey_timeseries.fanout.v1.rs`. Run `buf lint` locally if
   available; CI runs it either way.
4. `src/commands/fanout_codec/conversions.rs`: `Alp <=> Alp` in the `map_enum!` block;
   `src/commands/fanout_codec/proptest_roundtrip.rs` and `chunks.rs` encoding lists.
5. `src/config.rs`: nothing functional (the string round-trips through
   `ChunkEncoding::try_from`), but fix the stale `ts-encoding` description
   `"Default chunk encoding: GORILLA or UNCOMPRESSED"` to list all five.
6. `src/commands/ts_create.rs` doc comment: `ENCODING <gorilla|chimp|pco|alp|uncompressed|compressed>`.
7. Encoding rosters that must stay exhaustive: `src/series/chunks/proptest_roundtrip.rs`,
   `src/series/chunks/timeseries_chunk_tests.rs` (`CHUNK_TYPES`, and the block-vs-XOR
   expectation at the duplicate-merge test near line 434 becomes `Pco | Alp => (1, 3)`),
   `src/series/time_series_tests.rs`, `src/tests/chunk_utils.rs` if it lists encodings,
   `benches/{encode,decode,query_scan}.rs`, `tools/{compression_report,latency_report,wire_report}.rs`
   (array types are `[ChunkEncoding; 4]`, bump to 5).
8. `AGENTS.md`: "implements four encodings" and the block-infrastructure paragraph.

Do not touch the wire-encoding policy in `samples_to_chunk*`; ALP is a storage choice,
and the fan-out tiers were settled by measurement.

### Phase 3: integration tests (Python)

- `tests/test_ts_encoding.py`: add `("ALP", "alp", "compressed")` to `cases`.
- `tests/test_ts_create.py`: ALP accepted by `ENCODING`, reported by `TS.INFO`.
- `tests/test_ts_save_and_restore.py`: restore `test_save_restore_alp_encoding` and the
  ALP row in the parametrised round-trip.
- `tests/test_ts_config.py`: `CONFIG SET ts-encoding ALP` then `TS.CREATE` without
  `ENCODING` yields `encoding == alp`.
- `tests/test_ts_restore_malformed.py`: add an ALP-encoded key to the garbage/truncated/
  corrupt `RESTORE` cases so the fuzzing from Phase 0 has a server-level twin.
- `tests/compat/test_compat_create.py`: add `"ALP"` to `test_unknown_encoding_rejected`'s
  parametrisation, following the existing `"PCO"` entry (the reference server rejects it).
  Leave `fuzz_strategies.ENCODINGS` alone; the fuzzer only speaks RTS vocabulary.

Run with `TEST_PATTERN="encoding or save_and_restore or restore_malformed or ts_create" SERVER_VERSION=unstable ./build.sh`,
then the full parallel suite, then one `ASAN_BUILD=true` pass.

### Phase 4: measurement and tuning

- `tools/compression_report.sh --save-baseline` to add the `alp,...` rows to
  `benches/baselines/compression_baseline.csv` (the checker skips rows with no baseline,
  so `--check` keeps passing in the meantime).
- `tools/latency_report.sh` and `cargo bench --features enable-system-alloc --bench encode`
  for append and bulk-encode numbers against PCO and Chimp.
- Sweep `ALP_APPEND_BUFFER_SIZE` in {64, 128} and `max_append_buffer_bytes` in
  {quarter, half} at 4k and 64k; pick on the same samples-per-chunk vs append-latency
  trade the `flush_if_buffer_is_costly` doc comment describes, and record the numbers in
  the codec's doc comment the way `PcoCodec::compression_level` does.
- Decide, with numbers, whether `compress_delta_into` (forced delta) ever beats the
  crate's automatic choice on our workloads. Default expectation: leave it automatic.

### Phase 5: documentation

`docs/topics/encodings.md`: overview table row (discriminant 5), a "### 5. ALP (block
codec)" section in the shape of the PCO one (algorithm, framing, strengths, weaknesses,
when to use), ALP columns in the rubric tables and the appendix, the `ts-encoding`
value list in Configuration, and the ALP paper plus `fastalp` in References. The
selection-rubric claim to make, if Phase 4 supports it, is: "quantized data, still being
written: ALP; quantized data, write-once: PCO or ALP; full-entropy floats: unchanged".

## Risks and open questions

- **Unsafe decoder on untrusted input.** Mitigated by frame validation before any decode,
  the Phase 0 fuzz, ASAN in CI, and the malformed-`RESTORE` tests. Residual risk lives in
  the crate; pin the version and read the diff on every bump.
- **Young crate, one maintainer.** If it goes quiet, the fallback is to vendor the ~15
  source files under `third_party/` (Apache-2.0 permits it, keep the NOTICE) rather than
  rewrite. The framing means our on-disk format depends only on the block format staying
  stable, which the crate exposes as public constants.
- **Codec id "ALP" reuse.** The removed codec also wrote `"ALP"`, but under discriminant 4,
  which now means PCO, so an old dev RDB fails at the PCO codec-id check rather than
  reaching this decoder. No collision. If that feels too subtle, `"ALP2"` costs one byte.
- **Default encoding.** Stays Chimp. Whether ALP should become the default for anything is
  a separate decision after Phase 4 numbers exist.
- **f32.** The crate supports it; we have no f32 column, so ignore it.
