# Chunk Encoding Guide

This document describes the five time-series chunk encodings covered here,
their algorithms, performance characteristics, and a selection rubric for
choosing the right encoding based on your data.

Compression figures (sizes, ratios, winners) come from the committed baseline,
`benches/baselines/compression_baseline.csv`, which reflects the current Chimp
grammar. Latency figures come from `latency_report` runs that include the Chimp
grammar change and the Gorilla changes (see
[Latency summary](#latency-summary) for how they were taken). For the Gorilla
changes and their fixed-sample A/B results, see
[the Gorilla evaluation](../benchmarks/gorilla-evaluation.md); for the Chimp
encoder changes, measured the same way, see
[the Chimp evaluation](../benchmarks/chimp-evaluation.md).

**Persistence.** RDB, DUMP and rewritten AOF payloads use module encoding
version **1**. Until the first release, the chunk grammars change in place,
**without a version bump**: the Chimp grammar and Gorilla's timestamp buckets
and XOR windows described below are the current ones, and data written by older
builds is not supported.

---

## Overview

| Encoding | Discriminant | Origin | Compression | Best For |
|---|---|---|---|---|
| **Uncompressed** | 1 | — | None (16 B/sample) | High-throughput ingest, heavy backfill, very short series |
| **Gorilla** | 2 | Facebook Gorilla (2015) | XOR + delta-of-delta | Repetitive data (constants, flags, discrete sets, integer counters); cheapest compressed append |
| **Chimp** | 3 (default) | Chimp + ELF| ELF erasure + Chimp XOR | Decimal-quantized data, unknown workloads; fastest streaming reader under irregular arrival |
| **PCO** | 4 | pcodec (lossless, adaptive) | Block-compressed columns (pcodec + delta) | Highest ratio; write-once / backfill; storage-bound |
| **ALP** | 5 | ALP (SIGMOD 2024), `fastalp` crate | Block-compressed columns (framed ALP vectors + delta) | **Fastest reads**; near-PCO ratio; batch-written or read-bound decimal data |

Three of the five are *streaming* encodings: each sample compresses against the
one before it, and a chunk is a single bitstream. **PCO** and **ALP** are the
exceptions — *block* codecs that buffer appends and re-encode whole columns on
flush (see [PCO](#4-pco-block-codec) and [ALP](#5-alp-block-codec)). That
re-encode makes single-sample appends to a full block-codec chunk roughly
30–450× as expensive as Gorilla's (medians at 4 KiB and 64 KiB), and a larger
chunk size does not fix it; see
[Append cost of the block codecs](#append-cost-of-the-block-codecs).

The default encoding is **Chimp**, but it can be changed at runtime via the
`ts-encoding` Valkey config parameter (`CHIMP`, `GORILLA`, `PCO`, `ALP`, or
`UNCOMPRESSED`). The alias `COMPRESSED` maps to the current default (Chimp).

The default chunk size is **4,096 bytes** (configurable via `ts-chunk-size-bytes`,
range 48 B – 1 MiB, must be a multiple of 8).

---

## Encoding Details

### 1. Uncompressed

**Algorithm:** None. Each sample is stored as a raw 16-byte pair
(`i64` timestamp + `f64` value) in a flat `Vec<Sample>`.

**Key constants:**
- 16 bytes/sample always — constant, not amortized
- Capacity is `chunk_size / 16` samples (`max_elements`), so a 4 KiB chunk holds
  256 and a 64 KiB chunk holds 4,096. 
- Binary search for timestamp lookups

**Strengths:**
- Zero CPU overhead for encode and decode — the only encoding whose cost does
  not scale with value entropy
- O(log n) random access via binary search
- No compression artifacts or precision loss
- Predictable memory footprint, and the only encoding that reports an *exact*
  rather than amortized `bytes per sample`
- Mutations are a `Vec` insert. Both compressed encodings must decode and
  re-encode the entire chunk on an out-of-order upsert, so this is the only
  encoding where backfill is cheap

**Weaknesses:**
- About 3× larger than the typical compressed representation (geomean ratio
  3.20; see [Compression summary](#compression-summary))
- Fits 2–64× fewer samples per chunk than a compressed encoding, so a
  fixed chunk budget covers a much shorter time span

**When to use:**
- Data that is entirely random (cryptographic, high-entropy sensor noise) where
  no compressor finds a pattern
- Workloads where ingest throughput is the only bottleneck and storage is
  abundant
- Short-lived series where compression overhead isn't amortized
- Debugging or benchmarking — uncompressed serves as the baseline for all
  compression comparisons

---

### 2. Gorilla

The Gorilla evaluation and its measured tradeoffs are recorded in
[the benchmark report](../benchmarks/gorilla-evaluation.md).

**Algorithm:** Two-stage compression based on the Facebook Gorilla paper
(Pelkonen et al., 2015).

**Timestamp encoding — delta-of-delta:**
1. Sample 0: full 64-bit timestamp as varint
2. Sample 1: delta from previous as uvarint
3. Samples 2+: delta-of-delta through the Prometheus varbit buckets, sized for the deltas seen in
   practice. Regular intervals cost **1 bit** (`0`); everything else costs
   prefix + payload:

   | dod range | total bits |
   |---|---|
   | `0` | 1 |
   | ±15 | 7 |
   | ±255 | 12 |
   | ±4,095 | 17 |
   | ±65,535 | 22 |
   | ±8,388,607 | 30 |
   | ±2,147,483,647 | 39 |
   | ±3.6e16 | 64 |
   | anything else | 72 |

**Value encoding — XOR with leading/trailing zero optimization:**
1. Sample 0: raw 64-bit IEEE 754 value
2. Compute `xor = current ^ previous`
3. If `xor == 0` (unchanged): **1 bit** — the cheapest repeat of any encoding here
4. If the XOR fits a previous 32–57-bit window, keep that window to avoid
   frequent header changes on noisy values, unless an extended window can remove
   leading-zero padding. For compact windows (at most 31 bits) and wide windows
   (58–64 bits), compare the total costs of reuse and a fresh window, preferring
   reuse on a tie. Reuse costs 2 bits plus the old width; an ordinary fresh window
   costs 13 bits plus the new width.
5. A fresh ordinary window uses 2 control bits, a 5-bit leading count and a
   6-bit significant width (zero represents width 64).
6. For more than 36 leading zeros, a fresh extended window can pay off: the
   otherwise-invalid `(leading=31, width>33)` headers encode an extended
   leading count, followed by a 5-bit significant width. A zero width code
   represents leading=63. Its total cost is 18 bits plus the payload; subsequent
   reuses still cost only 2 bits plus the width. Ordinary windows keep their
   original header size. This targets large absolute counters and very small
   mantissa changes without adding a bit to every window.

A repeated value therefore costs **2 bits total** per sample (1 for the
delta-of-delta, 1 for the XOR), which is what produces the 64× ratio on
constant series.

**Key characteristics:**
- Sequential/causal: each point compresses using only the previous point

**Strengths:**
- The faster compressed encoder: Chimp takes 1.22–1.34× Gorilla's bulk-encode
  time and 1.25–1.38× its append time (1,000–10,000 samples per chunk)
- Unbeatable on repetition: constants (0.25 B/sample, 64×), discrete sets
  (12×) and counters (9×) are all Gorilla wins, by 1.06–2.00× over Chimp
- Delta-of-delta timestamps collapse regular intervals to 1 bit
- Mature, well-understood algorithm with predictable behavior

**Weaknesses:**
- Slower to read than Chimp: Chimp decodes in 0.82–0.83× Gorilla's time and
  scans in 0.81–0.83× of it
- No special handling for decimal precision — floating-point noise in the low
  mantissa bits consumes bits. This is the single largest compression gap
  against Chimp (up to 4.24×) and it fires on most agent-reported telemetry
- Lower geometric-mean ratio (3.16 vs 3.59) and a deeper worst case: in its
  weakest scenario Gorilla achieves only 0.24 of the best available ratio,
  against Chimp's 0.50

**When to use:**
- Write-heavy ingest where encode cost dominates
- Series dominated by repetition: constants, flags, discrete/enumerated values,
  integer counters
- Values that are integral or full-entropy `f64` — anything where there is no
  fixed decimal precision for ELF to exploit
- Data with regular or near-regular, strictly ascending timestamps

---

### 3. Chimp (ELF-on-Chimp, Default)

**Algorithm:** A two-layer codec combining ELF (Erasing-based Lossless
Floating-point) erasure with Chimp XOR compression. Both layers started as ports
of the published algorithms; the grammar has since been changed in place in
several places, noted below (no encoding version bump; see **Persistence** at the
top of this page). The source of truth is `src/series/chunks/chimp/`
(`compressor.rs` for the ELF layer and timestamps, `encoder.rs` for Chimp), and
golden streams in `src/series/chunks/chimp/fixtures/` pin the current grammar.

```
Sample (timestamp, f64 value)
          │
          ▼
┌──────────────────────┐
│   ELF Erasing Layer  │  ← Erases recoverable low mantissa bits
└──────────┬───────────┘
           │ (possibly erased u64 + case marker)
           ▼
┌──────────────────────┐
│   Chimp XOR Codec    │  ← Compresses the bit pattern
└──────────┬───────────┘
           │
           ▼
      BitStream
```

Each sample is written as `[timestamp][ELF marker][Chimp value]` into one bit
stream. The stream has no terminator: the chunk stores its sample count, and the
decoder reads exactly that many samples, so no bit pattern (NaN included) is
reserved as a sentinel.

**Layer 1 — ELF erasure:**

ELF clears the low mantissa bits a value does not need for its decimal places,
when the decoder can provably put them back. In practice, values like `3.14`
(stored as `3.140000000000000124...`) lose most of their spurious low bits,
because the original precision is known to be 2 decimal places; those bits were
IEEE 754 representation artifacts, not information.

Every value carries a 1-, 2- or 6-bit case marker ahead of its Chimp value:

| Marker | Meaning | Value is |
|---|---|---|
| `0` | Same decimal places as the last `11` header (or a repeat, see below) | erased to `alpha` places |
| `10` | Raw | the bit pattern verbatim |
| `11` + `alpha` (4 bits) | New decimal-place count, `alpha` in 0..=15 | erased to `alpha` places |

The header carries `alpha`, the number of decimal places, and the decoder
recovers an erased `v'` as

```
v = copysign(ceil(|v'| · 10^alpha) / 10^alpha, v')
```

which needs no scale position or digit count from the value itself. The encoder
erases only when that recovery returns the original value bit for bit, when the
erasure clears more than 4 bits, and when the erased value is not already the
bit pattern Chimp holds (that pairing spells a repeat). Anything else is stored
raw, so the layer is lossless.

How the encoder picks `alpha` (policy, not format; the decoder only reads the
header):

- **Values on a 1/16 grid skip ELF.** A normal double that is a multiple of
  1/16, which includes every integer, has no erasable bits, so it goes straight
  to the raw marker without a digit count. So do zero, the infinities and NaN.
  Counters, enums and other integral series pay the 2-bit raw marker and nothing
  else.
- **The previous `alpha` is tried first.** Quantized data keeps one precision,
  so the encoder first tries to erase to the last header's `alpha` and, if that
  recovers exactly, writes marker `0` without counting digits. This also keeps a
  value with fewer places (`100.2` after `100.23`) under marker `0`. The hint is
  skipped after a raw value, and every 16th sample counts digits regardless, so
  a series whose precision drops is re-measured within 16 samples.
- **Otherwise the decimal places are counted** (at most 15 significant digits
  and 15 decimal places; more is stored raw).

**Layer 2 — Chimp XOR compression:**

Chimp compresses the XOR of each (possibly erased) bit pattern with the previous
one under a 2-bit flag. The first value is 64 raw bits.

| Flag | Fields | Bits | Meaning |
|---|---|---:|---|
| `00` | — | 2 | XOR is zero: the value repeats. The stored window is kept |
| `01` | lz code (3), width (6), payload | 11 + width | New window with trailing zeros: leading zeros rounded down to a bucket, `width = 64 − lz − tz` (the decoder reads 0 as 64; the encoder never writes it) |
| `01` | `111`, ext (6), width (6), payload | 17 + width | Extended window: an `ext` field of 41..=63 names an exact leading count `32 + (ext − 41)`, 32..=54 |
| `10` | payload | 2 + width | Reuse the stored window: the same leading **and** trailing zeros |
| `11` | lz code (3), payload | 5 + (64 − lz) | New window with no trailing zeros |

The leading-zero code names one of eight buckets: 0, 8, 12, 16, 18, 20, 22, 24.
An XOR's leading-zero count rounds down to a bucket, and the difference is
carried as payload padding. The encoder writes `01` when the XOR has more than
6 trailing zeros and `11` otherwise. The extended `01` form is chosen by cost
instead, whatever the trailing zeros: whenever it and its payload are strictly
shorter than that header and its payload.

What the grammar change altered from the published Chimp:

- **`10` reuses the whole window.** The stored window is the last header's
  `(leading, trailing)` pair, and `10` writes the XOR's bits between them. The
  encoder takes it whenever the XOR fits (at least as many leading and trailing
  zeros) and `2 + width` is no more than the fresh header plus its payload would
  cost. A repeat leaves the window as it was.
- **Extended leading zeros.** Under the top bucket (24), width fields of 41..=63
  can never be a real window, so they escape to an exact leading count of
  32..=54 followed by a second 6-bit width. Large, slowly changing values (a
  counter far above zero, for example) then stop paying up to 30 bits of padding
  per window. The encoder rounds the count down to `32 + 3k` (headroom for later
  XORs to reuse the window) and uses the escape only when it is strictly cheaper
  than an ordinary header.

**Repeated values** bypass ELF entirely and are written as ELF marker `0` plus
Chimp's `00` flag — **3 value bits**, or 4 bits per sample with a regular
timestamp. That is double Gorilla's 2, and it is the whole reason Gorilla wins
the constant and discrete workloads.

Reserving that pairing for repeats is not free: a *distinct* value can erase
onto the bit pattern Chimp already holds, and the encoder must push those onto
the raw path so they cannot be read back as a repeat.

**Timestamp encoding:** The first timestamp is a varint. Every later one is the
zig-zagged delta-of-delta `d` behind a unary prefix:

| Prefix | `d` range | Total bits |
|---|---|---:|
| `0` | 0 | 1 |
| `10` | −64..63 | 9 |
| `110` | −256..255 | 12 |
| `1110` | −2,048..2,047 | 16 |
| `11110` | −32,768..32,767 | 21 |
| `111110` | −2^31..2^31−1 | 38 |
| `111111` | anything else | 70 |

The grammar change added the 16-bit tier (21 bits) between the 12- and 32-bit ones, so a
delta-of-delta beyond ±2,048 but within ±32,768 (milliseconds, for millisecond
timestamps) no longer takes the 32-bit escape, which was 37 bits before; the two
escapes each cost one bit more than they did (38 and 70, from 37 and 69). Because the delta-of-delta is zigzagged and signed,
**descending timestamps round-trip**, where Gorilla's encoder refuses them.

**Key characteristics:**
- Two-layer design: ELF erasure runs first, Chimp compresses the result

**Strengths:**
- **Dramatically better on quantized data.** Values recorded to a fixed number
  of decimal places (e.g., `12.34`, `99.9`, `0.001`) compress 2.6–4.2× better
  than Gorilla because ELF erases the spurious low mantissa bits
- The faster reader: decode in 0.82–0.83× Gorilla's time, full-range reads in
  0.84–0.85× and scans in 0.81–0.83× (1,000–10,000 samples per chunk)
- 2-bit fixed-width control flags enable efficient branch prediction
- **The best streaming choice when the workload is unknown.** Between the two
  XOR codecs, the higher geometric-mean ratio (3.59 vs Gorilla's 3.16), more
  scenarios within 5% of best (24/28 vs 18/28), and the shallower floor (0.50
  of best in its worst scenario, against Gorilla's 0.24). The block codecs
  ([PCO](#4-pco-block-codec), [ALP](#5-alp-block-codec)) can beat both on ratio,
  but neither takes single-sample appends cheaply, so Chimp stays the default
- Accepts every `f64` including NaN and ±inf: NaNs bypass ELF erasure and are
  stored as raw bit patterns, so payload bits such as a Prometheus stale marker
  survive the round trip unchanged

**Weaknesses:**
- Slower to encode: 1.22–1.34× Gorilla's bulk-encode time and 1.25–1.38× its
  append time. Before the encoder changes it was 1.6–1.9×; skipping the ELF
  search for integers and short binary fractions, and trying the previous
  decimal-place count first, closed most of that gap
- Repetition costs double: 4 bits per sample against Gorilla's 2, which loses
  the constant workload by 2.00× and discrete by 1.35×
- On unquantized floating-point data with random low mantissa bits, Chimp is a
  near-tie with Gorilla — ELF finds nothing to erase and the rounded
  leading-zero encoding is slightly less precise (Gorilla leads `noisy` by up to
  1.04×)

**When to use:**
- **Data recorded with fixed decimal precision** — currency, percentages,
  sensor readings at known resolution. This is the highest-value rule in this
  document; see [Quantization matters](#quantization-matters)
- Any series whose shape you do not know in advance
- Metrics scraped from systems that round to 2–4 decimal digits

---

### 4. PCO (block codec)

**Algorithm:** PCO (pronounced `"pico"`) stores each chunk as two independently compressed columns —
values via pcodec's adaptive lossless compressor and timestamps via
`DeltaForCodec` (per-miniblock first-order deltas with variable-width packing). It is a
**block codec**: appends are buffered uncompressed (up to `PCO_APPEND_BUFFER_SIZE` = 64 samples,
and up to half the per-chunk budget) and only folded into the columns when a flush re-encodes the
block. A chunk is written column-by-column on rebuild, not sample-by-sample.

**Values — pcodec:** pcodec (mwlon/pcodec, the `pco` crate) picks a lossless numerical encoding per column: it bin-searches the value distribution, then applies a delta / gamma / ANS scheme tuned to the observed shape. Decode is **page-oriented**: a range query touching the head of a block pays only for the batches it reads.

**Key characteristics:**
- Block codec: pending writes sit uncompressed until a flush rebuilds both
  columns; every rebuild re-encodes the whole block
- Fully lossless: every `f64` including NaN, ±inf and −0.0 round-trips bit-exactly
- Timestamps: chunked into miniblocks, then `Delta` -> `FOR` -> Variable BitPacking per-miniblock

**Strengths:**
- **Highest compression ratio in this document.** Geomean ratio 5.61 across the
  28 baseline scenarios, against ALP's 5.01, Chimp's 3.35 and Gorilla's 3.03;
  wins 22/28 scenarios and never falls below 0.88 of the best available ratio
- **Excellent on repetition and quantization.** A constant column costs
  0.024 B/sample (a 665× ratio, 10.4× better than Gorilla), discrete sets
  compress 4.4× and integer counters 2.2× better than Gorilla, and 2-decimal
  quantized values 1.9–3.5× better than Chimp — ELF-class gains without ELF's
  per-value markers
- Robust worst case: even where it loses, it trails the best encoding by at most
  12%, versus Chimp's 0.50 and Gorilla's 0.32 among the streaming pair
- **Second-fastest full reader**, behind ALP: 1.14× faster on a full decode than
  whichever streaming codec suits the shape (26/36 scenarios), and 1.55× slower
  than ALP — see [Read latency detail](#read-latency-detail). Its lead over the
  streaming pair was ~2× before their decoders were inlined; it is now small
- Lazy page decode: readers that want few samples pay for few batches

**Example — hourly Ethereum closing prices:** On 77,458 timestamped closes from
2017-08-17 through 2026-06-23, encoded in 4 KiB chunks (the default
chunk budget), PCO wrote 154,451 bytes: 1.994 B/sample, an **8.02×** ratio and
**87.54%** space saving versus the 1,239,328-byte uncompressed representation.
For the same data, Chimp wrote 236,475 bytes (5.24×; 80.92% saved) and Gorilla
528,187 bytes (2.35×; 57.38% saved).

**Weaknesses:**
- **Slowest encoder by far**, on both paths. The value column's search is the
  most expensive bulk encode of the five encodings (56 ns/sample, 4.7× Gorilla
  and 5× ALP). Its single-sample append is worse again: 1.4 µs/sample on a full
  4 KiB chunk (100× Gorilla) and 6.0 µs on a full 64 KiB chunk (450×) — see
  [Append cost of the block codecs](#append-cost-of-the-block-codecs)
- **Not streaming.** Recent appends are held uncompressed at 16 B/sample until a
  flush, and each flush pays a full column re-encode — the wrong shape for a
  series that is still actively written
- **Slowest on narrow reads.** A 10% mid-chunk scan costs 1.21× Gorilla's,
  because the page holding the range is decoded whole; it is slower than the
  better streaming codec in 35/36 scenarios
- On full-entropy `f64` (drift, noisy) PCO's lead is narrow — 2.88 against
  Gorilla's 2.68 ratio on drift, 2.28 against 2.23 on noisy — so its advantage
  is concentrated in repetitive and quantized shapes
- Like the other compressed codecs, an out-of-order upsert re-encodes the block

**When to use:**
- Storage-bound, write-once read-many shapes: backfill, archived series,
  downsampled history. PCO is the smallest encoding here, and that is now its
  distinguishing claim — **ALP** reads faster and encodes far faster, so reach
  for PCO when the last ~11% of bytes is what matters
- Series dominated by repetition or fixed decimal precision — constants,
  counters, discrete sets, rounded telemetry — where its margin over ALP is
  widest (`bursty_q2` 1.6×, `constant` 1.5×)
- Not for live ingest, and not rescued by larger chunks: a bigger chunk holds
  more samples, so each flush re-encodes more and the per-sample append cost
  rises (1.4 µs at 4 KiB, 6.0 µs at 64 KiB). Prefer **Chimp** (or Gorilla)
  while a series is actively written; consider PCO once it settles

---

### 5. ALP (block codec)

**Algorithm:** ALP (Adaptive Lossless floating-Point, Afroozeh/Kuffó/Boncz,
SIGMOD 2024 Best Artifact) reads a double as a decimal rather than as a
mantissa. Multiply by a power of ten; if the result is an integer, store that
integer. A measurement reported to two decimal places becomes a small integer
and packs into a handful of bits, and the projection is checked by inverting it,
so the encoding is bit-exact by construction. Values that do not survive the
round trip — full-mantissa noise, NaN, ±inf, −0.0 — are recorded as
*exceptions* carrying their original IEEE 754 bits.

Like [PCO](#4-pco-block-codec) it is a **block codec** built on the same
`BlockChunk` machinery: appends are buffered and folded into the columns on
flush. Two bounds decide when: a quarter of the chunk budget, and
`ALP_APPEND_BUFFER_SIZE` = 512 entries. Which one binds depends on the budget —
the share at 4 KiB (~43 entries), the count from ~48 KiB up. Either way every
flush re-encodes the whole block, so append cost depends on how many samples
the chunk already holds as well as on the budget; see
[Append cost of the block codecs](#append-cost-of-the-block-codecs).
Timestamps use the same `DeltaForCodec` as PCO.

**Values — framed ALP vectors.** The value column is *not* one ALP block. It is
chunked into vectors of 1,024 values, each independently encoded by the
[`fastalp`](https://crates.io/crates/fastalp) crate, each preceded by its byte
length:

```text
u32 LE          total value count
per vector:
  uvarint       byte length of the encoded vector
  bytes         one self-describing fastalp block
```

The framing is critical, and three separate properties demand it:

- **The exception ceiling is absolute** — 128 per block, not a percentage. That
  is an eighth of a full vector but a rounding error against a long column, so
  without framing one patch of noise anywhere in a 64 KiB chunk would drop the
  *whole* column to raw bytes.
- **The encoding parameters are per-block.** One exponent and one bit width for
  a whole column means every sample pays for the widest outlier in it.
- **Decoding is all-or-nothing within a block.** The byte lengths are what let a
  reader skip to the vector it wants, which is where the read advantage below
  comes from.

Per vector, `fastalp` chooses among plain ALP with a frame of reference,
first-order-delta ALP, a small dictionary, the high/low bit split for real
doubles (ALP-RD), and a raw fallback.

**Key characteristics:**
- Block codec: pending writes sit uncompressed until a flush rebuilds both columns
- Fully lossless: every `f64` including NaN payloads, ±inf and −0.0 round-trips bit-exactly
- Decodes one 1,024-value vector at a time, so a partial read costs a partial decode

**Strengths:**
- **Second-best ratio overall, and far closer to PCO than to the streaming
  pair.** Geomean 5.01 across the 28 baseline scenarios, against PCO's 5.61,
  Chimp's 3.35 and Gorilla's 3.03. It wins 5/28 scenarios outright and lands
  within 5% of the best in 11/28
- **A shallow worst case.** Its floor is **0.62** of the best encoding in the
  same scenario — against Chimp's 0.05 and Gorilla's 0.10. Only PCO's 0.88 is
  better, so ALP is the second-safest choice when the workload is unknown
- **Crushing on quantized and low-cardinality data, against the streaming
  codecs.** At 4 KiB it is 1.65–3.3× smaller than Chimp on every `_q2` shape and
  on counters, and 6.5× smaller on discrete sets
- **Beats PCO outright on a few shapes**: `counter` (0.714 vs 0.812
  B/sample), and by about 1% on `noisy_q2` (1.903 vs 1.930) and `periodic_q2`
  (1.248 vs 1.259)
- **The fastest reader of any compressed encoding.** It has the fastest full
  decode and `get_range` in 36/36 scenarios and the fastest 10% scan in 34/36. A
  full decode is 1.85× cheaper than whichever streaming codec suits the shape
  (1.27–2.44×) and 1.55× cheaper than PCO's
- **Cheap bulk encode.** Loading a whole chunk at once costs ~8 ns/sample: 1.8×
  cheaper than Chimp and 5× cheaper than PCO. Gorilla, at ~10 ns, is faster in
  14 of 36 scenarios

**Weaknesses:**
- **Single-sample appends are expensive at every chunk size.** Median over the
  36 scenarios with the chunk filled: 522 ns/sample at 4 KiB (34× Gorilla, 20×
  Chimp) and 422 ns at 64 KiB (29× Gorilla). It is worst on the shapes ALP
  compresses best, because those chunks hold the most samples and every flush
  re-encodes all of them: 557 ns on quantized, counter and discrete data at
  4 KiB against 265 ns on raw floats, and 1.6 µs on `drift_q2`. Raising
  `CHUNK_SIZE` does not fix this; see
  [Append cost of the block codecs](#append-cost-of-the-block-codecs)
- **Still larger than PCO**, by ~11% on geomean ratio and ~12% on mean
  bytes/sample at 64 KiB. Per-vector parameters and per-vector headers are a
  fixed tax that PCO's whole-column model does not pay, and it grows with the
  chunk budget
- **`bursty_q2` is its worst shape** — 0.889 vs PCO's 0.551 B/sample at 4 KiB,
  a 1.6× loss. A burst widens the bit width of the vector containing it, and
  pcodec's adaptive binning handles that multi-modal distribution better
- **Constant columns**: 434× vs PCO's 665×. Both are effectively free
  (0.037 vs 0.024 B/sample), but the per-vector headers mean ALP never collapses
  a long constant column quite as far. It is still 6.8× better than Gorilla here
- Like the other compressed codecs, an out-of-order upsert re-encodes
- The underlying crate decodes with raw pointers and unchecked indexing. The
  framing validates the whole layout before any decode, and both the codec's
  proptests and `tests/test_ts_restore_malformed.py` drive corrupt payloads
  through it, but this is the one encoding whose safety rests on a young
  third-party crate

**When to use:**
- **Read-bound workloads that are not written one sample at a time.** This is
  its strongest claim: it is the fastest full reader here in every measured
  scenario, and it gives up ~11% of geomean ratio to PCO to get there
- **Decimal-quantized data written in batches** — agent-reported percentages,
  temperatures, latencies, currency, loaded by backfill or restore rather than
  one sample at a time. A whole-chunk load is where ALP is cheapest. The batched
  merge path behind `TS.ADDBULK` and `TS.MADD` has not been measured here, so
  treat it as unproven until it is
- Counters and low-cardinality discrete sets, where it beats PCO on ratio too
- **Not for single-sample ingest, at any chunk size** — a full 4 KiB chunk
  appends at 20× Chimp's cost and a full 64 KiB chunk at 16×. Prefer **Chimp**
  (or **Gorilla**, if the values are not quantized)
- Not for `bursty` shapes, and not where the last few percent of storage matters
  more than latency — prefer **PCO** there

---

## Selection Rubric

### Rule 0: quantization dominates everything else

Before consulting any table below, answer one question: **are the values
reported to a fixed, small number of decimal places?** Percentages,
temperatures, currency, latencies in milliseconds — anything emitted by a
collection agent that rounds — all qualify.

If yes, **PCO** wins on ratio — 1.9–3.5× over Chimp on 2-decimal quantized
values — but only for workloads that can afford its block buffering and slowest
encode (backfill, write-once). **ALP** is the middle option: within 12% of PCO
on three of the four quantized shapes (`bursty_q2` is the exception, at 1.6×),
ahead of it on counters, and far cheaper on bulk encode and every read — but it
is a block codec too, so it is for data arriving in *batches*, not one sample at
a time.

For a series taking single-sample writes, both block codecs are out at every
chunk size — quantized data is exactly where their append cost is worst, because
their chunks hold the most samples — and the answer is **Chimp**: on quantized
values it is worth 1.95–3.08× over Gorilla, which is larger than every other
effect in this document combined. No other single property of the data comes
close to mattering as much.

If no, continue.

### By Data Type

Winners below are the measured winner in `compression_baseline.csv` at 4 KiB
with regular timestamps, not estimates. "Margin" is over the runner-up.

| Data Pattern | Real-World Examples | Best Encoding | Margin | Why |
|---|---|---|---|---|
| **Quantized decimals** | Agent-reported CPU %, temperatures, latency at 2 decimal places | **PCO** | **1.9–3.5× over Chimp** (ALP 1.65–3.1×) | pcodec's adaptive delta collapses rounded values; no per-value markers |
| **Constant / rarely changing** | Config values, feature flags, idle gauges, thermostat setpoints | **PCO** | **10.4× over Gorilla** (ALP 6.8×) | The value column shrinks to almost nothing; what remains is the timestamp column, which both block codecs share |
| **Discrete / low-cardinality** | HTTP status codes, enum values, small integer sets | **PCO** | **4.4× over Gorilla**, 1.13× over ALP | Few distinct values → tiny alphabet, near-free deltas |
| **Monotonic integer counters** | `http_requests_total`, `bytes_sent`, queue depths | **ALP** | 1.14× over PCO, **2.5× over Gorilla** | Integral deltas encode almost for free, and ALP's per-vector frame of reference edges out pcodec's binning |
| **Periodic / seasonal** | Daily traffic patterns, hourly cron job metrics | **PCO** | 1.04× over Chimp | Narrow; among the streaming codecs Chimp leads Gorilla by 1.18× |
| **Bursty / spikey** | Error rates, alert counts, intermittent metrics | **PCO** | 1.08× over Chimp | Among the streaming codecs Chimp leads by 1.08×: quiet stretches erase well, bursts fall back to raw |
| **Smooth floating-point gauges** | Full-precision drift, computed averages | **PCO** | 1.07× over Gorilla | Gorilla and Chimp tie (2.68 vs 2.66); decide on encode/decode cost instead |
| **High-entropy / noisy** | Wide-spread sensor noise, ML model outputs | **PCO** | 1.02× over Gorilla | Effectively a four-way tie (2.15–2.28×) — and still compresses: do *not* reach for Uncompressed here |
| **Genuinely random bits** | Cryptographic values, hash outputs | **Uncompressed** | — | No pattern exists; avoid paying encode cost for nothing |

PCO's wins here are **ratio-only** (4 KiB, regular timestamps): it pays for them
with the slowest encode and block buffering, so they apply to write-once /
backfill shapes, not live streams. On the four raw-float shapes its margin is
2–8%, too small to matter against its encode cost, and the choice between the
streaming pair is the real one. Those two are far more alike than having two of
them suggests: 24 of 28 measured scenarios put Chimp within 5% of the best
*streaming* ratio, and 16 of 28 do the same for Gorilla.

### By Operational Concern

| Concern | Recommendation |
|---|---|
| **Maximize ingest throughput** | **Uncompressed** — ~4 ns per appended sample against Gorilla's ~15, and a bulk load that is a memcpy |
| **Minimize storage, shape known** | Per the data-type table above |
| **Minimize storage, shape unknown** | **PCO** — best geomean (5.61) and shallowest worst case (0.88 of best), for write-once/backfill; **ALP** if reads matter more than the last ~11% of bytes (geomean 5.01, floor 0.62 — both far ahead of the streaming pair). Neither suits a series written one sample at a time |
| **Minimize storage, write-once / backfill** | **PCO** — highest ratio by far; the price is the slowest encode |
| **Minimize decode / scan latency** | **ALP** — fastest full decode and `get_range` in 36/36 scenarios and fastest 10% scan in 34/36; 1.85× the better streaming codec and 1.55× PCO on a full decode. Among the streaming codecs the winner depends on cadence: **Gorilla** at fixed intervals, **Chimp** under jitter or irregular arrival |
| **Minimize encode latency** | Depends on the path. **Bulk**: **ALP** or **Gorilla** (~8 vs ~10 ns/sample; ALP faster in 22/36), both well ahead of Chimp (19) and PCO (56). **Per-sample append**: **Gorilla**, then Chimp, at every chunk size; the block codecs are 30–450× Gorilla once their chunks fill |
| **Batch-written quantized decimals** (backfill, restore) | **ALP** — block-codec ratio, a cheap whole-chunk load, and the fastest reads. The `TS.ADDBULK` / `TS.MADD` merge path is unmeasured |
| **Single-sample ingest (`TS.ADD`)** | **Gorilla**, or **Chimp** if values are quantized — at every chunk size. A full ALP chunk appends at 16–20× Chimp's cost and a full PCO chunk at 66–320× |
| **Predictable memory** | **Uncompressed** — exactly 16 B/sample, `chunk_size / 16` samples |
| **Best balance (default)** | **Chimp** — the shipped default; see [On the default](#on-the-default) |

### Timestamp regularity

Irregular arrival costs every compressed encoding some ratio and **never flips
the overall winner** (PCO leads `drift` and `noisy` at every cadence), so it is
not a selection criterion on size. It can flip the streaming pair on raw floats —
Gorilla edges Chimp on regular `drift`, Chimp leads once arrival jitters — and it
does change what you should expect:

| Timestamp model | Gorilla | Chimp | PCO | ALP |
|---|---|---|---|---|
| Regular (fixed interval) | 2.68 | 2.66 | 2.88 | 2.48 |
| Jitter (±50 ms) | 1.98 | 2.27 | 2.48 | 2.14 |
| Irregular (exponential gaps) | 1.76 | 1.96 | 2.23 | 1.95 |

(`drift` workload, 4 KiB chunks.) Going from regular to irregular arrival costs
Gorilla the most ratio (34% on `drift`, 27% on `noisy`), Chimp 23–26%, and the
two block codecs the least (18–23%), since their shared `DeltaForCodec`
timestamp column degrades more gently than a per-sample delta-of-delta. Budget
for roughly a 20–35% ratio loss. PCO leads on full-entropy `drift` at every
cadence, but narrowly — its big wins are in repetitive and quantized shapes.

### Quantization Matters

The single biggest factor in choosing Gorilla vs Chimp is whether your values
have a known decimal precision. IEEE 754 `f64` representation introduces
spurious low bits that no XOR-based compressor can exploit — but ELF can erase
them.

**Example:** The value `12.34` is stored as `12.339999999999999857...` in IEEE
754. Gorilla sees random-looking low bits in the XOR delta and encodes them all
(~5–6 bytes). Chimp recognizes that the original had 2 decimal significant
digits, erases the spurious bits, and encodes only the meaningful ones (~1.5
bytes).

This effect is visible in the benchmark data for `_q2` (2-decimal quantized)
workloads:

| Workload | Gorilla (B/sample) | Chimp (B/sample) | PCO (B/sample) | ALP (B/sample) | Chimp over Gorilla | PCO over Chimp | ALP over Chimp |
|---|---|---|---|---|---|---|---|
| `drift_q2` | 4.29 | 1.47 | 0.42 | 0.47 | **2.9×** | **3.5×** | **3.1×** |
| `noisy_q2` | 7.14 | 3.66 | 1.93 | 1.90 | **2.0×** | **1.9×** | **1.9×** |
| `bursty_q2` | 4.14 | 1.47 | 0.55 | 0.89 | **2.8×** | **2.7×** | **1.65×** |
| `periodic_q2` | 8.34 | 2.71 | 1.26 | 1.25 | **3.1×** | **2.2×** | **2.2×** |

If your data source rounds to a known precision, **Chimp** is the clear winner
among the streaming codecs; **PCO** and **ALP** compress quantized values
further (1.9–3.5× and 1.65–3.1× over Chimp) if the workload can afford a block
codec's buffering and its append cost, which is at its worst on exactly these
shapes.
If your data is raw `f64` with full mantissa entropy (e.g., ML model outputs,
scientific measurements), the two are a near-tie — Gorilla leads the `noisy`
workload by only 1.04× — so choose on encode/decode cost rather than size.

Note the asymmetry in risk: choosing Chimp for data that turns out to be
unquantized costs about 4%, while choosing Gorilla for data that turns out to be
quantized costs up to 208%.

---

## On the Default

The shipped default is **Chimp** (`DEFAULT_CHUNK_ENCODING` in
`src/config.rs`), and the `COMPRESSED` alias resolves to it.

The measurements support that choice for an unknown workload, *among the two
streaming XOR codecs*. Chimp wins 19 of 28 scenarios to Gorilla's 9, has the
higher geometric-mean ratio (3.35 vs 3.03), lands within 5% of the best streaming
ratio more often (24/28 vs 16/28), and has a shallower floor (0.50 vs 0.32) — the
number that bounds how badly a blind default can go wrong. It is also the cheaper
reader on all three read paths *once timestamps are irregular* (12/12 workloads
each under jitter and irregular arrival); on a fixed
interval Gorilla reads faster (see
[Timestamp regularity flips Gorilla vs. Chimp](#timestamp-regularity-flips-gorilla-vs-chimp)),
so the read argument for the default is weaker than the ratio argument.

Measured alongside them, both block codecs beat the streaming pair on ratio —
PCO at geomean 5.61, 22/28 scenarios won and floor 0.88, ALP at 5.01, 5/28 and
0.62 — and neither is the default today, for the same reason.

**PCO is not a default candidate.** Its encode is the slowest of the five
encodings by a wide margin, and its block buffering means a live,
still-being-written series holds its newest samples uncompressed and pays a
column re-encode on every flush. A full 4 KiB PCO chunk appends at 1.4 µs per
sample, 66× Chimp, and a full 64 KiB chunk at 6.0 µs. Its read advantage over the
streaming pair is now small (1.14× on a full decode), so there is little on the
other side of the scale. PCO is a per-series choice for storage-bound,
write-once shapes (see [PCO](#4-pco-block-codec)).

**ALP is closer, and still not it.** It keeps most of PCO's ratio (5.01 against
5.61, and 1.50× Chimp's 3.35), has a floor an order of magnitude shallower than
Chimp's (0.62 vs 0.05), is the fastest full reader here in 36/36 scenarios, and
bulk-loads as cheaply as Gorilla. On most axes a default is judged by, it beats
the incumbent.

The exception is the one a default exercises most: single-sample appends. A full
4 KiB ALP chunk appends at **522 ns per sample, 20× Chimp**, and it is worst on
quantized data, the shape ALP is otherwise best at. An earlier revision of this
document said a larger `ts-chunk-size` would fix that, because a 1 MiB chunk
holding 1,000 samples appended more cheaply than Gorilla. That chunk flushes
only once. A chunk that actually fills keeps paying: 422 ns per sample at
64 KiB, 16× Chimp. No chunk size makes ALP a cheap appender, so Chimp stays.

What would change the answer is the append path itself: folding a flush into
the existing block instead of re-encoding it, or a cheaper per-flush setup. Until
then ALP is the per-series choice when writes arrive in batches or reads
dominate. See [ALP](#5-alp-block-codec) and
[Append cost of the block codecs](#append-cost-of-the-block-codecs).

The cost of the current default is **encode speed**: Chimp is 1.6× slower on
bulk encode and 1.5× slower on append than Gorilla. If ingest is your binding
constraint, or your series are dominated by repetition (constants, flags,
discrete sets, integer counters), set `ts-encoding GORILLA` — Gorilla's wins are
real, but narrow in scope.

If you are choosing per-series with `TS.CREATE ... ENCODING`, keep the default
unless the data-type table above points elsewhere.

---

## Configuration

| Parameter | Valkey Config | Default | Accepted values |
|---|---|---|---|
| Encoding | `ts-encoding` | `compressed` (an alias for `CHIMP`) | `UNCOMPRESSED`, `GORILLA`, `CHIMP`, `PCO`, `ALP`, `COMPRESSED` |
| Chunk size | `ts-chunk-size-bytes` | `4096` (4 KiB) | 48 B – 1 MiB, multiple of 8 |
| Duplicate policy | `ts-duplicate-policy` | `BLOCK` | `BLOCK`, `FIRST`, `LAST`, `MIN`, `MAX`, `SUM` |

Per-series override: `TS.CREATE` accepts `ENCODING` and `CHUNK_SIZE` arguments
to override the global defaults for individual time-series keys. `TS.ALTER`
can change `CHUNK_SIZE`, which applies to chunks created afterwards; it
validates `ENCODING` but ignores it, so a series keeps the encoding it was
created with.

---

## Appendix: Measurements and Methodology

Every figure in this document comes from the report tools in `tools/`,
documented in `AGENTS.md` under Benchmarks. Neither is a criterion bench.

```sh
tools/compression_report.sh --check                                   # 160 rows
tools/latency_report.sh --workloads all --ts-models all --samples 1000 \
    --iterations 500 --warmup 50                                      # 180 rows, 1 MiB budget

# Append cost with the chunk filled, at the default and a large budget. The
# dataset is longer than any chunk, so append stops at is_full(); the bulk and
# read columns of these runs cover all 40,000 samples and are not used.
target/release/latency_report --workloads all --ts-models all --samples 40000 \
    --chunk-size 4096 --iterations 10 --warmup 1
target/release/latency_report --workloads all --ts-models all --samples 40000 \
    --chunk-size 65536 --iterations 5 --warmup 1
```

The 1 MiB run's append column is **not** a production figure for the block
codecs: 1,000 samples in a 1 MiB chunk flush once or not at all, so it hides the
re-encode cost that dominates a real chunk. It is kept for comparison with
earlier revisions; use the filled runs for append cost.

The compression matrix carries two arms. 140 rows are the 28 in-order scenarios
across five encodings; the remaining 20 are the **out-of-order arm**, marked by
an `_ooo` suffix on the `ts_model` column, which replays the same samples with
10% of them arriving up to 32 positions late. Every figure in this document is
from the in-order arm unless it says otherwise.

Outputs land in `target/bench-reports/{compression,latency}.{csv,md}`.
The compression baseline is committed at
`benches/baselines/compression_baseline.csv`; `--check` fails the run on a
regression against it.

**Size and ratio figures are deterministic and reproduce exactly.** Timings are
wall-clock medians, machine- and load-dependent: **compare rows within one run,
never absolute numbers across machines.** The timings here were taken on an
Apple M2 in release profile with `--features enable-system-alloc,test-utils`.

> **Regenerated 2026-09-25** at `b33716c37` (`fastalp` 0.1.48). The compression
> baseline was re-cut for the `fastalp` bump, which moved 14 ALP rows and nothing
> else: `bursty_q2` gained 7.5% samples per 4 KiB chunk, which lifts ALP's floor
> from 0.58 to 0.62 and its geomean from 5.00 to 5.01. The data-type, `_q2` and
> timestamp-regularity tables are refreshed from that baseline; the last two had
> still shown pre-retune PCO figures.
>
> **Every latency figure was re-measured**, and the picture moved. Gorilla and
> Chimp decode roughly twice as fast as in the 2026-09-10 run, after their codec
> functions were inlined, so ALP's read lead over the streaming pair fell from
> ~3× to ~1.85× and PCO's from ~2× to ~1.14×; Gorilla now bulk-encodes faster
> than ALP in 14/36 scenarios. Uncompressed append roughly doubled (1.9 → 4.0
> ns/sample), which has not been investigated and is why this revision quotes
> nanoseconds instead of multiples of Uncompressed.
>
> The earlier conclusion that ALP appends more cheaply than either streaming
> codec on a large chunk was wrong. It came from the 1 MiB / 1,000-sample run,
> in which the chunk barely flushes. The filled-chunk runs above replace it; see
> [Append cost of the block codecs](#append-cost-of-the-block-codecs).
>
> **Regenerated 2026-09-10**, when ALP was added. Both the compression baseline
> (140 rows, up from 112) and the latency tables below were re-run from scratch,
> so every figure in this document comes from one pair of runs on one machine.
>
> Re-measured again on the same date after the append-buffer sweep, which raised
> `ALP_APPEND_BUFFER_SIZE` to 512 and made the buffer's reservation budget-aware.
> That moved six ALP rows at 64 KiB by 1.5-2.8% and nothing else; PCO, Chimp and
> Gorilla are bit-identical across the two runs.
>
> **Regenerated a third time after the `seal_flush_floor` retune**, and this one
> moved PCO materially. A chunk at its budget folds its append buffer in before
> sealing, but only above a floor — otherwise a full chunk re-encodes every few
> writes. That floor used to be a quarter of the *codec's buffer share*, which
> handed the most generous floor to whichever codec buffered most; PCO takes a
> half share where ALP takes a quarter, so PCO was sealing over twice as much
> unreclaimed buffer as ALP. Measuring it against the chunk budget instead
> (`budget / 16`, which is what ALP already had) lifted 19 PCO rows by 5–11% and
> moved its geomean **5.41 → 5.61**. ALP, Chimp and Gorilla are unchanged to
> four decimal places.
>
> That retune also flipped three winners in the workload table below —
> `periodic`, `noisy` and `drift` at 4 KiB now go to PCO — and lifted PCO from
> 17/28 scenarios won to 22/28. ALP's floor read 0.58 rather than 0.64 only
> because the encoding it is measured against got better; its own bytes did not
> change.
>
> The latency tables were re-run alongside it. Absolute timings shifted a few
> percent against the earlier run, as wall-clock medians on a shared machine do;
> the one change attributable to the retune is PCO's 4 KiB append, 606× → 675×,
> which is the boundary folds the lower floor buys the ratio with.
>
> Two of the pre-existing figures moved materially in the first re-run, and
> neither is caused by ALP. PCO's ratio improved 10–15% across most scenarios, and its
> `constant` ratio fell from a reported 5,793× to 665×. The old figure was an
> artifact: it implied a 65,536-sample chunk occupying 181 bytes, which the
> timestamp column alone cannot fit in — `DeltaForCodec` needs ~1 KB for 65,536
> regular timestamps, and the new 1,577-byte measurement is consistent with
> that. The block-accounting fixes committed between 2026-09-06 and 2026-09-09
> corrected an under-report; the baseline had simply not been regenerated since
> 2026-08-31.

### Compression summary

28 scenarios = workload × timestamp model × chunk size (1k / 4k / 64k).
Ratio is `(len * 16) / data_size`; higher is better.

| Encoding | Geomean ratio | Scenarios won | Within 5% of best | Worst case vs. best |
|---|---:|---:|---:|---:|
| **PCO** | **5.61** | **22/28** | **27/28** | **0.88** |
| ALP | 5.01 | 5/28 | 11/28 | 0.62 |
| Chimp | 3.35 | 0/28 | 4/28 | 0.05 |
| Gorilla | 3.03 | 1/28 | 3/28 | 0.10 |

"Worst case vs. best" is the floor: the lowest ratio the encoding achieves as a
fraction of the best encoding in that same scenario. It is the number that
matters when the workload is unknown, because it bounds how badly the choice can
go wrong. "Scenarios won", "Within 5% of best" and the floor are computed among
the four compressed encodings (Uncompressed is the baseline). Gorilla's and
Chimp's floors are set by the `constant` workload, where PCO's 665× and ALP's
434× swamp their 63.7× and 31.9× — the two block codecs are simply a different
class on that shape. Among the streaming pair alone the floors are 0.32 for
Gorilla and 0.50 for Chimp.

### Latency summary

Nanoseconds per sample, medians across all 36 workload × timestamp-model
scenarios, on an Apple M2. Lower is better. Bulk encode and the read columns come
from the 1,000-sample, 1 MiB run and do not depend on the budget; the two
"filled" append columns come from the runs where the chunk is appended to until
it is full.

| Encoding | Encode bulk | Append, 1 MiB × 1,000 | Append, filled 4 KiB | Append, filled 64 KiB | Decode iter | `get_range` |
|---|---:|---:|---:|---:|---:|---:|
| Uncompressed | 0.29 | 4.0 | 4.4 | 3.9 | 1.9 | 0.21 |
| Gorilla | 10.5 | **14.6** | **14.8** | **15.6** | 13.0 | 13.8 |
| Chimp | 18.8 | 21.7 | 22.7 | 25.4 | 12.1 | 13.2 |
| PCO | 55.7 | 762 | 1,376 | 5,982 | 9.6 | 10.9 |
| ALP | **8.2** | 18.0 | 522 | 422 | **6.4** | **7.4** |

**ALP is the fastest compressed reader** — full decode and `get_range` in 36/36
scenarios, the 10% scan in 34/36 — and **ties Gorilla on bulk encode** (faster
in 22/36; 1.8× cheaper than Chimp, 5× cheaper than PCO). **Gorilla is the
cheapest compressed appender at every budget**, and Chimp costs ~1.5× Gorilla on
both encode paths.

The 1 MiB append column is the one earlier revisions of this document reported,
and it is misleading for the block codecs: at 1,000 samples an ALP chunk flushes
once, so ALP looks almost as cheap as Gorilla. Filled chunks are 30–450× Gorilla;
the next section explains why.

`get_range` costs slightly more than a full `decode_iter` for every compressed
encoding, because it decodes and then copies into a `Vec`. Only Uncompressed gets
a cheap range: 0.21 µs to memcpy the backing slice against 1.9 µs to iterate it,
the one place where the raw layout wins by an order of magnitude rather than
losing.

### Append cost of the block codecs

PCO and ALP hold new samples in an append buffer and, when it fills, re-encode
**the whole block** — every sample already in the chunk, plus the buffer. The
buffer flushes at whichever bound it reaches first:

| Codec | Entry cap | Byte share | Flushes every … appends |
|---|---:|---|---|
| ALP | 512 | budget / 4 | 11 at 1 KiB, 43 at 4 KiB, 171 at 16 KiB, 512 from ~48 KiB |
| PCO | 64 | budget / 2 | 22 at 1 KiB, 43 at 2 KiB, 64 from 4 KiB |

Each flush costs roughly (samples already held) × (re-encode cost per sample),
plus a fixed setup. So the per-sample append cost grows with the number of
samples the chunk holds, and filling a chunk costs time quadratic in its length.
Gorilla, Chimp and Uncompressed append in place and stay flat.

On `drift`, in a 1 MiB chunk (so the entry caps bind), by samples held:

| Samples held | 250 | 500 | 1k | 2k | 4k | 8k | 16k |
|---|---:|---:|---:|---:|---:|---:|---:|
| Gorilla | 10.3 | 9.8 | 9.5 | 9.8 | 9.3 | 9.3 | 9.1 |
| Chimp | 17.8 | 20.0 | 22.0 | 22.6 | 25.1 | 24.8 | 26.2 |
| ALP | 9.7 | 11.1 | 17.4 | 32.9 | 62.0 | 111 | 213 |
| PCO | 282 | 653 | 988 | 1,297 | 2,330 | 3,533 | 5,422 |

(ns per appended sample.) With the chunk filled to its budget instead, on `drift`
and its quantized twin `drift_q2` (samples held in parentheses):

| Budget | Gorilla | Chimp | ALP `drift` | PCO `drift` | ALP `drift_q2` | PCO `drift_q2` |
|---|---:|---:|---:|---:|---:|---:|
| 1 KiB | 10.9 | 18.1 | 395 (158) | 1,697 (179) | 1,940 (1,994) | 5,607 (2,188) |
| 4 KiB | 9.7 | 21.0 | 199 (635) | 1,265 (737) | 1,608 (8,693) | 4,668 (9,745) |
| 16 KiB | 9.2 | 23.6 | 148 (2,480) | 1,899 (3,011) | 1,596 (34,859) | ≥ 10,306 † |
| 64 KiB | 9.0 | 26.4 | 166 (9,985) | 4,417 (12,349) | ≥ 468 † | ≥ 10,228 † |

(Gorilla and Chimp columns are `drift`; on `drift_q2` they are 10–11 and
13–16 ns.) † the chunk was not full after 40,000 samples, so the true figure is
higher.

Three things follow:

- **No budget makes a filled block chunk a cheap appender.** Raising the budget
  makes ALP flush less often but re-encode more each time; its per-sample cost
  falls from 395 ns at 1 KiB to ~150 ns at 16–64 KiB on `drift` and then stops
  falling. PCO's entry cap binds from 4 KiB up, so larger chunks only cost it
  more.
- **The shapes the block codecs compress best append worst.** A quantized chunk
  holds over ten times the samples, so each flush re-encodes over ten times as
  much: ALP on `drift_q2` pays 1.6–1.9 µs per sample at every budget up to 16 KiB. Across all 36
  scenarios at 4 KiB, ALP's median is 557 ns on quantized, counter and discrete
  data against 265 ns on raw floats.
- **Batched appends do not pay this per sample.** Encoding a whole chunk at once
  costs ALP ~8 ns/sample and PCO ~56, and that is the rate a batch gets: `TS.ADDBULK`
  and `TS.MADD` appending more samples than the append buffer holds (64 for PCO; 43
  for ALP at 4 KiB, 512 at 64 KiB) fold the run into the tail chunk in a few
  whole-block encodes instead of one rebuild per buffer-full. Filling a chunk that
  way is 5–60× faster than single adds on the float shapes here and hundreds of
  times faster on constant and counter data (`cargo bench --bench chunk_fill --
  block_chunk_fill`). A batch still re-encodes the tail chunk about once, so its
  cost follows what that chunk holds: 1,000-sample `TS.ADDBULK` commands on a
  one-decimal gauge at a one-second cadence ran at p99 1.3 ms (PCO, 4 KiB), 6.4 ms
  (PCO, 64 KiB), 1.1 ms (ALP, 4 KiB) and 3.4 ms (ALP, 64 KiB) as the client saw
  them, 4–15× below the same commands going through the per-sample path. A batch
  the buffer can hold waits in it and pays the `TS.ADD` cost above. A batch landing
  inside existing data goes through a separate merge path, which these runs do not
  exercise.

What `TS.ADD` pays per sample for its tail chunk is therefore Gorilla ~15 ns,
Chimp ~23, ALP ~520 and PCO ~1,400 at the default 4 KiB (all-scenario medians).
An earlier server-level A/B put Gorilla's codec at about 1% of `TS.ADD`; that
share does not carry over to the block codecs.

### Read latency detail

The three read paths as absolute medians over the same 36 scenarios (µs per
1,000-sample chunk), plus ALP's speedup over whichever streaming codec was faster
in each scenario:

| Read path | What it measures | Gorilla | Chimp | PCO | ALP | ALP vs. best streaming |
|---|---|---:|---:|---:|---:|---:|
| `decode_iter` | full scan via `chunk.iter()` | 13.0 µs | 12.1 µs | 9.6 µs | **6.4 µs** | **1.85×** (1.27–2.44×) |
| `get_range` | full-range materialization to a `Vec` | 13.8 µs | 13.2 µs | 10.9 µs | **7.4 µs** | **1.67×** (1.05–2.13×) |
| scan mid 10% | `range_iter` over the middle 10% of the span | 5.2 µs | 5.3 µs | 6.3 µs | **3.9 µs** | **1.31×** (0.95–1.58×) |

**ALP is the fastest reader on every path** — 36/36 scenarios on `decode_iter`
and `get_range`, 34/36 on the 10% scan — and ahead of PCO on all three: 1.55× on
`decode_iter`, 1.48× on `get_range` and 1.59× on the scan (medians). PCO's lead
over the streaming pair is now small on full reads (1.14× on `decode_iter`,
faster in 26/36) and gone on the narrow scan, where it is slower than the better
streaming codec in 35/36. These figures were ~2× higher for Gorilla and Chimp in
the 2026-09-10 run; inlining their decoders closed most of the gap.

The narrow scan is where a block codec's advantage is structurally weakest — a
page-oriented decode has to materialize a whole page to serve a slice of one.
ALP holds up better on it than PCO does, because its pages are a fixed 1,024
values rather than pcodec's larger internal batches, so a small range touches
less. The streaming codecs pay for the scan differently: they must decode from
the start of the chunk to reach the middle, so a 10% scan costs them ~40% of a
full decode.

Read cost is linear in sample count, so these numbers transfer to other chunk
budgets.

#### Timestamp regularity flips Gorilla vs. Chimp

Aggregating across timestamp models hides a clean inversion in the read columns.
Median `decode_iter` over the 12 workloads, split by cadence:

| Timestamp model | Gorilla | Chimp | PCO | ALP | Faster streaming codec |
|---|---:|---:|---:|---:|---|
| Regular (fixed interval) | **9.9 µs** | 11.5 µs | 8.7 µs | 5.4 µs | **Gorilla**, in 11/12 workloads |
| Jitter (±50 ms) | 13.8 µs | **12.1 µs** | 10.0 µs | 6.7 µs | **Chimp**, in 12/12 workloads |
| Irregular (exponential gaps) | 14.8 µs | **13.0 µs** | 9.7 µs | 6.4 µs | **Chimp**, in 12/12 workloads |

Gorilla's delta-of-delta timestamp path is near-free at a fixed interval — one
bit per sample, one branch to decode — and slows by ~40–50% the moment arrival
jitters, because every sample then falls through to a wider varbit bucket.
Chimp's timestamp path is flatter (+5–13%), so it reads at roughly the same speed
regardless of cadence and only pulls ahead once cadence is irregular. The split
holds on `get_range` too (Gorilla faster in 11/12 regular workloads) and mostly
on the 10% scan (9/12). Both block codecs are close to
cadence-insensitive, since they share the same `DeltaForCodec` timestamp column.

**If your series arrives on a fixed interval, Gorilla — not Chimp — is the
faster streaming reader.** A blended "Chimp decodes faster" figure is an artifact
of averaging the two irregular models against the one regular one; it does not
hold for the regular cadence that most collection agents actually produce.

### Workload detail (4 KiB chunks, regular timestamps)

Samples fitting in one chunk; higher is better.

| Workload | Uncompressed | Gorilla | Chimp | PCO | ALP | Winner |
|---|---:|---:|---:|---:|---:|---|
| `constant` / `constant_int` | 256 | 16318 | 8159 | **65536†** | 65536† | PCO 1.53× over ALP |
| `discrete` | 256 | 3142 | 1887 | **13832** | 12310 | PCO 1.13× over ALP |
| `counter` | 256 | 2318 | 1730 | 5975 | **5741** | ALP 1.14× over PCO |
| `periodic_q2` | 256 | 491 | 1514 | 3261 | **3286** | ALP 1.01× over PCO |
| `drift_q2` | 256 | 957 | 2782 | **9745** | 8693 | PCO 1.12× over ALP |
| `bursty_q2` | 256 | 989 | 2788 | **7435** | 4616 | PCO 1.61× over ALP |
| `noisy_q2` | 256 | 574 | 1118 | 2128 | **2155** | ALP 1.01× over PCO |
| `periodic` | 256 | 488 | 576 | **597** | 565 | PCO 1.04× over Chimp |
| `bursty` | 256 | 629 | 682 | **737** | 622 | PCO 1.08× over Chimp |
| `noisy` | 256 | 572 | 552 | **586** | 570 | PCO 1.02× over Gorilla |
| `drift` | 256 | 686 | 682 | **737** | 635 | PCO 1.07× over Gorilla |

Sample counts are the encoded-samples-per-chunk each encoding reached; the
winner column ranks by ratio, which is why it can differ from the largest count.

† `constant` fills the whole 65,536-sample dataset before either block codec
fills a 4 KiB chunk, so the baseline caps the sample count there and the true
samples-per-chunk is higher for both.

Workload shapes are defined in `src/tests/generators/workload.rs`. The `_q2`
variants are the same shapes rounded to 2 decimal places — "the precision most
collection agents report at".

---

## References

- **Gorilla:** Pelkonen, T., et al. "Gorilla: A Fast, Scalable, In-Memory Time
  Series Database." *PVLDB*, 2015.
- **Chimp:** Liakos, P., et al. "Chimp: Efficient Lossless Floating Point
  Compression for Time Series Databases." *PVLDB*, 2022.
- **ELF:** Li, R., et al. "ELF: Erasing-based Lossless Floating-Point
  Compression." *PVLDB*, 2023.
- **PCO:** pcodec, a fast lossless compressor for numerical sequences
  (https://github.com/mwlon/pcodec), vendored as the `pco` crate.
- **ALP:** Afroozeh, A., Kuffo, L., Boncz, P. "ALP: Adaptive Lossless
  Floating-Point Compression." *ACM SIGMOD*, 2024
  ([DOI: 10.1145/3626717](https://dl.acm.org/doi/10.1145/3626717)); SIGMOD 2024
  Best Artifact. Implemented here over the pure-Rust
  [`fastalp`](https://crates.io/crates/fastalp) crate, which supplies the block
  format; the per-vector framing around it is ours (`src/series/chunks/alp/`).
