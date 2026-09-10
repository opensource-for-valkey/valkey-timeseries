# Chunk Encoding Guide

This document describes the five time-series chunk encodings covered here,
their algorithms, performance characteristics, and a selection rubric for
choosing the right encoding based on your data.

---

## Overview

| Encoding | Discriminant | Origin | Compression | Best For |
|---|---|---|---|---|
| **Uncompressed** | 1 | — | None (16 B/sample) | High-throughput ingest, heavy backfill, very short series |
| **Gorilla** | 2 | Facebook Gorilla (2015) | XOR + delta-of-delta | Repetitive data (constants, flags, discrete sets, integer counters); fastest encode |
| **Chimp** | 3 (default) | Chimp + ELF| ELF erasure + Chimp XOR | Decimal-quantized data, unknown workloads; fastest streaming reader under irregular arrival |
| **PCO** | 4 | pcodec (lossless, adaptive) | Block-compressed columns (pcodec + delta) | Highest ratio; write-once / backfill; storage-bound |
| **ALP** | 5 | ALP (SIGMOD 2024), `fastalp` crate | Block-compressed columns (framed ALP vectors + delta) | **Fastest reads and fastest bulk encode**; near-PCO ratio; batch-written or read-bound decimal data |

Three of the five are *streaming* encodings: each sample compresses against the
one before it, and a chunk is a single bitstream. **PCO** and **ALP** are the
exceptions — *block* codecs that buffer appends and re-encode whole columns on
flush (see [PCO](#4-pco-block-codec) and [ALP](#5-alp-block-codec)).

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
   | ±3 | 7 |
   | ±31 | 12 |
   | ±255 | 17 |
   | ±2,047 | 22 |
   | ±131,071 | 30 |
   | ±16,777,215 | 39 |
   | ±3.6e16 | 64 |
   | anything else | 72 |

**Value encoding — XOR with leading/trailing zero optimization:**
1. Sample 0: raw 64-bit IEEE 754 value
2. Compute `xor = current ^ previous`
3. If `xor == 0` (unchanged): **1 bit** — the cheapest repeat of any encoding here
4. If the non-zero window fits within the previous leading/trailing zero bounds:
   2 control bits + the significant bits
5. Otherwise: 2 control bits + new leading zeros (5 bits) + significant count
   (6 bits) + the significant bits

A repeated value therefore costs **2 bits total** per sample (1 for the
delta-of-delta, 1 for the XOR), which is what produces the 64× ratio on
constant series.

**Key characteristics:**
- Sequential/causal: each point compresses using only the previous point

**Strengths:**
- The fastest compressed encoder — 1.6× faster bulk encode and 1.5× faster
  append than Chimp
- Unbeatable on repetition: constants (0.25 B/sample, 64×), discrete sets
  (12×) and counters (9×) are all Gorilla wins, by 1.34–2.00× over Chimp
- Delta-of-delta timestamps collapse regular intervals to 1 bit
- Mature, well-understood algorithm with predictable behavior

**Weaknesses:**
- Slower to decode than Chimp *when timestamps are irregular* (~27% on the
  jitter and irregular models); at a fixed interval Gorilla is the faster
  reader of the two, in 12/12 workloads. See
  [Timestamp regularity flips Gorilla vs. Chimp](#timestamp-regularity-flips-gorilla-vs-chimp)
- No special handling for decimal precision — floating-point noise in the low
  mantissa bits consumes bits. This is the single largest compression gap
  against Chimp (up to 3.08×) and it fires on most agent-reported telemetry
- Lowest geometric-mean ratio of the four compressed codecs (3.03 vs Chimp's
  3.35, ALP's 5.00 and PCO's 5.61), and a deep worst case: in its weakest scenario Gorilla
  achieves only 0.32 of the best streaming ratio, against Chimp's 0.50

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
Floating-point) erasure with Chimp XOR compression.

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

**Layer 1 — ELF Erasure:**

For each value, ELF determines whether low mantissa bits can be safely erased. For each 
value it computes the decimal significant-digit count, erases the low mantissa bits that 
carry no decimal information, and emits a 1- or 6-bit case marker so the decoder can reverse them.
Erasure only fires when it's provably reversible.

In practice, this means values like `3.14` (stored as `3.140000000000000124...`)
can erase most of the spurious low bits because the original precision is known
to be 2 decimal places. The erased bits were never real information — they were
IEEE 754 representation artifacts.

**Layer 2 — Chimp XOR Compression:**

Chimp compresses the (possibly erased) bit pattern using a 2-bit flag scheme:

| Flag | Meaning |
|---|---|
| `00` | XOR is zero (value unchanged) — 2 bits |
| `01` | New window with ≥6 trailing zeros — 2 + 3 + 6 + sig bits |
| `10` | Same leading zeros as last — 2 + sig bits |
| `11` | New leading zero count — 2 + 3 + sig bits |

Chimp uses **rounded** 3-bit leading-zero buckets (vs Gorilla's exact 5-bit
count) and a 2-bit fixed-width flag (vs Gorilla's variable-length control
bits). This makes Chimp's decode cost flatter than Gorilla's — faster under
jitter or irregular arrival, slower at a fixed interval — and its encode
~1.6× slower.

**Repeated values** bypass ELF entirely and are written as ELF case `0` plus
Chimp's `xor == 0` flag — **3 value bits**, or 4 bits per sample once the
delta-of-delta bit is counted. That is double Gorilla's 2, and it is the whole
reason Gorilla wins the constant and discrete workloads.

**Timestamp encoding:** Delta-of-delta with zigzag encoding and adaptive prefix
lengths — 1 bit for a regular interval, then 9/12/16-bit forms, then a 37- or
69-bit escape.

**Key characteristics:**
- Two-layer design: ELF erasure runs first, Chimp compresses the result

**Strengths:**
- **Dramatically better on quantized data.** Values recorded to a fixed number
  of decimal places (e.g., `12.34`, `99.9`, `0.001`) compress 2–3× better than
  Gorilla because ELF erases the spurious low mantissa bits
- Cadence-insensitive reads: ~24% faster decode and scan than Gorilla under
  jitter or irregular arrival, though ~23% slower at a fixed interval
- 2-bit fixed-width control flags enable efficient branch prediction
- **The best streaming choice when the workload is unknown.** Among the two
  streaming XOR codecs, the higher geometric-mean ratio (3.35 vs Gorilla's
  3.03), more scenarios won (19/28 vs 9/28), more scenarios within 5% of best
  (24/28 vs 16/28), and the shallower floor (0.50 of best, against Gorilla's
  0.32). PCO beats both outright on ratio — see [PCO](#4-pco-block-codec) —
  but Chimp stays the cheapest streaming reader and the sensible default

**Weaknesses:**
- ~1.6× slower bulk encode and ~1.5× slower append than Gorilla (ELF analysis
  on top of Chimp encoding)
- Repetition costs double: 4 bits per sample against Gorilla's 2, which loses
  the constant workload by 2.00× and discrete by 1.67×
- On unquantized floating-point data with random low mantissa bits, Chimp is a
  near-tie with Gorilla — ELF finds nothing to erase and the rounded
  leading-zero encoding is slightly less precise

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
`DeltaForCodec` (per-miniblock first-order deltas with variable-width packing). It is the 
only **block codec** here: appends are buffered uncompressed (up to `PCO_APPEND_BUFFER_SIZE` = 64 samples, 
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
  28 baseline scenarios, against ALP's 5.00, Chimp's 3.35 and Gorilla's 3.03;
  wins 22/28 scenarios and never falls below 0.88 of the best available ratio
- **Excellent on repetition and quantization.** A constant column costs
  0.024 B/sample (a 665× ratio, 10.4× better than Gorilla), discrete sets
  compress 4.4× and integer counters 2.2× better than Gorilla, and 2-decimal
  quantized values 1.9–3.5× better than Chimp — ELF-class gains without ELF's
  per-value markers
- Robust worst case: even where it loses, it trails the best encoding by at most
  12%, versus Chimp's 0.50 and Gorilla's 0.32 among the streaming pair
- **Second-fastest reader**, behind ALP. Roughly 2× faster on a full scan than
  whichever streaming codec suits the shape, but 1.5× slower than ALP on the
  same path — see [Read latency detail](#read-latency-detail)
- Lazy page decode: readers that want few samples pay for few batches

**Example — hourly Ethereum closing prices:** On 77,458 timestamped closes from
2017-08-17 through 2026-06-23, encoded in 4 KiB chunks (the default
chunk budget), PCO wrote 154,451 bytes: 1.994 B/sample, an **8.02×** ratio and
**87.54%** space saving versus the 1,239,328-byte uncompressed representation.
For the same data, Chimp wrote 236,475 bytes (5.24×; 80.92% saved) and Gorilla
528,187 bytes (2.35×; 57.38% saved).

**Weaknesses:**
- **Slowest encoder by far**, on both paths. The value column's search is the
  most expensive bulk encode of the five encodings (205× Uncompressed, against
  ALP's 27×), and its append is 215× — the worst in the set by a factor of five
- **Not streaming.** Recent appends are held uncompressed at 16 B/sample until a
  flush, and each flush pays a full column re-encode — the wrong shape for a
  series that is still actively written
- On full-entropy `f64` (drift, noisy) PCO's lead is narrow — 2.72 against
  Gorilla's 2.68 ratio on drift — so its advantage is concentrated in repetitive
  and quantized shapes
- Like the other compressed codecs, an out-of-order upsert re-encodes the block

**When to use:**
- Storage-bound, write-once read-many shapes: backfill, archived series,
  downsampled history. PCO is the smallest encoding here, and that is now its
  distinguishing claim — **ALP** reads faster and encodes far faster, so reach
  for PCO when the last few percent of bytes is what matters
- Series dominated by repetition or fixed decimal precision — constants,
  counters, discrete sets, rounded telemetry — where its margin over ALP is
  widest (`bursty_q2` 1.6×, `constant` 1.5×)
- Large chunks where the per-rebuild and buffer cost is amortized
- Not for live ingest: prefer **Chimp** (or Gorilla) while a series is actively
  written, or **ALP** if its values are quantized; consider PCO once it settles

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
the share at 4 KiB (~43 entries), the count at 64 KiB and above — and that is
what makes ALP's append cost budget-dependent in a way its other costs are not.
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
  pair.** Geomean 5.00 across the 28 baseline scenarios, against PCO's 5.61,
  Chimp's 3.35 and Gorilla's 3.03. It wins 5/28 scenarios outright and lands
  within 5% of the best in 11/28
- **A shallow worst case.** Its floor is **0.58** of the best encoding in the
  same scenario — against Chimp's 0.05 and Gorilla's 0.10. Only PCO's 0.88 is
  better, so ALP is the second-safest choice when the workload is unknown
- **Crushing on quantized and low-cardinality data, against the streaming
  codecs.** At 4 KiB it is 1.9–3.3× smaller than Chimp on every `_q2` shape and
  on counters, and 6.5× smaller on discrete sets
- **Beats PCO outright on several shapes**: `counter` (0.714 vs 0.812
  B/sample), `noisy_q2` (1.903 vs 2.066), `periodic_q2` (1.248 vs 1.352)
- **Fastest bulk encode and fastest reads of any compressed encoding — 36/36
  scenarios on each of the four paths, at every chunk budget.** Bulk encode is
  3.3× cheaper than Chimp's median and 5.6× cheaper than PCO's; a full scan is
  3.0× cheaper than whichever streaming codec suits the shape and 1.5× cheaper
  than PCO's
- **On a large chunk it is the cheapest appender here, streaming codecs
  included** — 4.81× Uncompressed at 1 MiB, against Gorilla's 6.23× and Chimp's
  9.46×, and 42× cheaper than PCO. That is the entry-count bound doing its work;
  see the budget caveat below

**Weaknesses:**
- **Still larger than PCO**, by ~7% on geomean ratio and ~9% on mean
  bytes/sample at 64 KiB. Per-vector parameters and per-vector headers are a
  fixed tax that PCO's whole-column model does not pay, and it grows with the
  chunk budget
- **`bursty_q2` is its worst shape** — 0.956 vs PCO's 0.612 B/sample at 4 KiB,
  a 1.6× loss. A burst widens the bit width of the vector containing it, and
  pcodec's adaptive binning handles that multi-modal distribution better
- **Constant columns**: 434× vs PCO's 665×. Both are effectively free
  (0.037 vs 0.024 B/sample), but the per-vector headers mean ALP never collapses
  a long constant column quite as far. It is still 6.8× better than Gorilla here
- **On a small chunk its append path is expensive**, and this is the real cost
  of choosing it at the default chunk size. At 4 KiB the byte share cuts the
  buffer off at ~43 entries, so appends run at 173× Uncompressed — 8.9× Chimp
  and 12.9× Gorilla — because every flush re-encodes the whole block. The same
  encoding at 1 MiB appends at 4.81×, cheaper than either streaming codec, so
  this is a property of the budget rather than of the format. **If you are
  appending single samples to an ALP series, raise `CHUNK_SIZE`.** Like the
  other compressed codecs, an out-of-order upsert re-encodes
- The underlying crate decodes with raw pointers and unchecked indexing. The
  framing validates the whole layout before any decode, and both the codec's
  proptests and `tests/test_ts_restore_malformed.py` drive corrupt payloads
  through it, but this is the one encoding whose safety rests on a young
  third-party crate

**When to use:**
- **Read-bound workloads of any shape.** This is its strongest claim: it is the
  fastest reader here on every path in every measured scenario, and it gives up
  only 7% of geomean ratio to PCO to get there
- **Decimal-quantized data written in batches** — agent-reported percentages,
  temperatures, latencies, currency, arriving via `TS.ADDBULK` or backfill
  rather than one sample at a time. Bulk encode is where ALP is cheapest and
  the append penalty never applies
- Counters and low-cardinality discrete sets, where it beats PCO on ratio too
- **Not for high-rate single-sample ingest at the default chunk size** — its
  append is 8.9× Chimp's at 4 KiB. Either raise `CHUNK_SIZE` until the entry
  count binds instead of the byte share, or prefer **Chimp** (or **Gorilla**, if
  the values are not quantized)
- Not for `bursty` shapes, and not where the last few percent of storage matters
  more than latency — prefer **PCO** there

---

## Selection Rubric

### Rule 0: quantization dominates everything else

Before consulting any table below, answer one question: **are the values
reported to a fixed, small number of decimal places?** Percentages,
temperatures, currency, latencies in milliseconds — anything emitted by a
collection agent that rounds — all qualify.

If yes, **PCO** wins on ratio — 1.5–2.9× over Chimp on 2-decimal quantized
values — but only for workloads that can afford its block buffering and slowest
encode (backfill, write-once). **ALP** is the middle option: within 10% of PCO
on these shapes, ahead of it on counters and low-cardinality sets, and far
cheaper on bulk encode and every read — but it is a block codec too, so it is
for data arriving in *batches*, not one sample at a time.

For a series taking high-rate single-sample writes, both block codecs are out
and the answer is **Chimp**: on quantized values it is worth 1.95–3.08× over
Gorilla, which is larger than every other effect in this document combined. No
other single property of the data comes close to mattering as much.

If no, continue.

### By Data Type

Winners below are the measured winner in `compression_baseline.csv` at 4 KiB
with regular timestamps, not estimates. "Margin" is over the runner-up.

| Data Pattern | Real-World Examples | Best Encoding | Margin | Why |
|---|---|---|---|---|
| **Quantized decimals** | Agent-reported CPU %, temperatures, latency at 2 decimal places | **PCO** | **1.8–3.3× over Chimp** (ALP 1.5–3.1×) | pcodec's adaptive delta collapses rounded values; no per-value markers |
| **Constant / rarely changing** | Config values, feature flags, idle gauges, thermostat setpoints | **PCO** | **10.4× over Gorilla** (ALP 6.8×) | The value column shrinks to almost nothing; what remains is the timestamp column, which both block codecs share |
| **Discrete / low-cardinality** | HTTP status codes, enum values, small integer sets | **PCO** | **4.1× over Gorilla**, ALP within 5% | Few distinct values → tiny alphabet, near-free deltas |
| **Monotonic integer counters** | `http_requests_total`, `bytes_sent`, queue depths | **ALP** | 1.14× over PCO, **3.3× over Chimp** | Integral deltas encode almost for free, and ALP's per-vector frame of reference edges out pcodec's binning |
| **Periodic / seasonal** | Daily traffic patterns, hourly cron job metrics | **Chimp** | 1.13× | Sine/sawtooth values retain enough decimal structure for ELF; PCO ties it |
| **Bursty / spikey** | Error rates, alert counts, intermittent metrics | **Chimp** | 1.08× | Quiet stretches erase well; bursts fall back to raw |
| **Smooth floating-point gauges** | Full-precision drift, computed averages | **Gorilla** | ~1.01× | Near-exact tie (2.68 vs 2.66, PCO 2.46); decide on encode/decode cost instead |
| **High-entropy / noisy** | Wide-spread sensor noise, ML model outputs | **Gorilla** | ~1.04× | Still compresses **2.15×** — do *not* reach for Uncompressed here |
| **Genuinely random bits** | Cryptographic values, hash outputs | **Uncompressed** | — | No pattern exists; avoid paying encode cost for nothing |

PCO's wins here are **ratio-only** (4 KiB, regular timestamps): it pays for them
with the slowest encode and block buffering, so they apply to write-once /
backfill shapes, not live streams. Where PCO does not win outright, the two
streaming encodings are far more alike than having two of them suggests: 24 of
28 measured scenarios put Chimp within 5% of the best *streaming* ratio, and 16
of 28 do the same for Gorilla.

### By Operational Concern

| Concern | Recommendation |
|---|---|
| **Maximize ingest throughput** | **Uncompressed** — ~97× cheaper bulk encode than Gorilla, ~154× than Chimp |
| **Minimize storage, shape known** | Per the data-type table above |
| **Minimize storage, shape unknown** | **PCO** — best geomean (5.61) and shallowest worst case (0.88 of best), for write-once/backfill; **ALP** if the series is still being written (geomean 5.00, floor 0.58 — both far ahead of the streaming pair) |
| **Minimize storage, write-once / backfill** | **PCO** — highest ratio by far; the price is the slowest encode |
| **Minimize decode / scan latency** | **ALP** — fastest on all three read paths in 36/36 scenarios; 3.1× the better streaming codec and 1.6× PCO on a full scan. Among the streaming codecs the winner depends on cadence: **Gorilla** at fixed intervals, **Chimp** under jitter or irregular arrival |
| **Minimize encode latency** | Depends on the path *and the chunk size*. **Bulk**: **ALP**, fastest of all five in 36/36 (3.3× Chimp, 5.6× PCO). **Per-sample append at 4 KiB**: **Gorilla**, then Chimp; both block codecs are far behind (ALP 8.9× Chimp, PCO 31×). **Per-sample append at 1 MiB**: **ALP**, ahead of Gorilla and Chimp both |
| **Batch-written quantized decimals** (`TS.ADDBULK`, backfill) | **ALP** — block-codec ratio, the cheapest bulk encode of any compressed encoding, and the fastest reads |
| **High-rate single-sample ingest** | **Gorilla**, or **Chimp** if values are quantized — at the default 4 KiB chunk both block codecs pay 8.9–31× Chimp per append. With `CHUNK_SIZE` at 64 KiB or above, **ALP** overtakes both |
| **Predictable memory** | **Uncompressed** — exactly 16 B/sample, `chunk_size / 16` samples |
| **Best balance (default)** | **Chimp** — the shipped default; see [On the default](#on-the-default) |

### Timestamp regularity

Irregular arrival costs both compressed encodings roughly the same and **never
flips the winner**, so it is not a selection criterion — but it does change what
you should expect:

| Timestamp model | Gorilla | Chimp | PCO | ALP |
|---|---|---|---|---|
| Regular (fixed interval) | 2.68 | 2.66 | 2.72 | 2.48 |
| Jitter (±50 ms) | 1.98 | 2.27 | 2.39 | 2.13 |
| Irregular (exponential gaps) | 1.76 | 1.96 | 2.09 | 1.95 |

(`drift` workload, 4 KiB chunks.) Chimp degrades slightly more gracefully;
budget for roughly a 30% ratio loss going from regular to irregular arrival.
On full-entropy `drift`, PCO trails both streaming codecs at regular cadence and
only ties Chimp on irregular arrival — its advantage lives in repetitive and
quantized shapes, not in raw `f64` noise.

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

| Workload | Gorilla (B/sample) | Chimp (B/sample) | PCO (B/sample) | Chimp over Gorilla | PCO over Chimp |
|---|---|---|---|---|---|
| `drift_q2` | 4.29 | 1.47 | 0.50 | **2.9×** | **2.9×** |
| `noisy_q2` | 7.14 | 3.66 | 2.39 | **2.0×** | **1.5×** |
| `bursty_q2` | 4.14 | 1.47 | 0.70 | **2.8×** | **2.1×** |
| `periodic_q2` | 8.34 | 2.71 | 1.54 | **3.1×** | **1.8×** |

If your data source rounds to a known precision, **Chimp** is the clear winner
among the streaming codecs; **PCO** compresses quantized values further
(1.5–2.9× over Chimp) if the workload can afford its block buffering and slower
encode.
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
reader on all three read paths *once timestamps are irregular*; on a fixed
interval Gorilla reads faster (see
[Timestamp regularity flips Gorilla vs. Chimp](#timestamp-regularity-flips-gorilla-vs-chimp)),
so the read argument for the default is weaker than the ratio argument.

Measured alongside them, both block codecs beat the streaming pair on ratio —
PCO at geomean 5.61, 22/28 scenarios won and floor 0.88, ALP at 5.00, 5/28 and
0.58 — and neither is the default today. The reasons differ, and only one of
them is settled.

**PCO is not a default candidate.** Its encode is the slowest of the five
encodings by a wide margin, and its block buffering means a live,
still-being-written series holds its newest samples uncompressed and pays a
column re-encode on every flush. PCO also reads about 2× faster than either
streaming codec, so the default gives up read speed as well as ratio — but a
default has to serve live ingest, and a 238× append cost disqualifies it. PCO is
a per-series choice for storage-bound or read-bound, write-once shapes (see
[PCO](#4-pco-block-codec)).

**ALP is closer, and still not it — because of the default chunk size.** It
keeps most of PCO's ratio (5.00 against 5.61, and 1.49× Chimp's 3.35), has a
floor an order of magnitude shallower than Chimp's (0.58 vs 0.05), and is the
fastest encoding here on bulk encode and on all three read paths in 36/36
scenarios. On every axis a default is usually judged by, it beats the incumbent.

The exception is the one a default exercises most: single-sample appends. And
that cost is not fixed — it depends on which of ALP's two buffer bounds binds. At
the shipped 4 KiB chunk size the byte share binds and appends run at **8.9×
Chimp**; at 1 MiB the entry count binds and they run at **0.51× Chimp**, cheaper
than Gorilla. A default has to be right at the default chunk size, and there ALP
is not. Chimp stays.

That also says what would change the answer: a larger default `ts-chunk-size`.
At 64 KiB and above ALP is the faster encoding on every path measured here, and
the reason to keep chunks small is unrelated to encoding choice. Until then, ALP
is the per-series choice whenever writes arrive in batches, reads dominate, or
the series is configured with large chunks. See [ALP](#5-alp-block-codec).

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
can change `CHUNK_SIZE`; it validates `ENCODING` but ignores it, so a series
keeps the encoding it was created with.

---

## Appendix: Measurements and Methodology

Every figure in this document comes from the report tools in `tools/`,
documented in `AGENTS.md` under Benchmarks. Neither is a criterion bench.

```sh
tools/compression_report.sh --check                                   # 160 rows
tools/latency_report.sh --workloads all --ts-models all --samples 1000 # 180 rows
```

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
> 17/28 scenarios won to 22/28. ALP's floor reads 0.58 rather than 0.64 only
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
| ALP | 5.00 | 5/28 | 11/28 | 0.58 |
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

1,000 samples, medians across all 36 workload × timestamp-model scenarios,
expressed as a multiple of Uncompressed. Lower is better.

**The chunk budget matters here, and only for the append column.** These figures
are taken at the tool's 1 MiB default; the 4 KiB column that follows is the same
measurement at the shipped default chunk size. Every other column is within 3%
between the two, so one table serves for all of them.

| Encoding | Encode bulk | Encode append @1 MiB | Encode append @4 KiB | Decode iter | `get_range` | Scan mid 10% |
|---|---:|---:|---:|---:|---:|---:|
| Uncompressed | 1.00× | 1.00× | 1.00× | 1.00× | 1.00× | 1.00× |
| Gorilla | 96.6× | 6.65× | **13.4×** | 14.0× | 117× | 55.0× |
| Chimp | 154× | 9.96× | 19.8× | 10.8× | 90.2× | 41.8× |
| PCO | 251× | 238× | 675× | 5.14× | 46.9× | 27.9× |
| ALP | **30.2×** | **4.52×** | 170× | **3.32×** | **30.8×** | **16.2×** |

**ALP is the fastest compressed encoding on bulk encode and on all three read
paths — 36/36 scenarios each**, at either budget. Its bulk encode is 5.1× cheaper
than Chimp's and 8.3× cheaper than PCO's; its full scan is 3.1× cheaper than the
better streaming codec and 1.6× cheaper than PCO's.

The append column is where the two block codecs separate, and where the budget
decides. Both buffer appends uncompressed and re-encode whole columns on flush,
and how long a write is deferred is bounded twice: by a share of the byte budget
and by an entry count. On a small chunk the byte share binds, so a 4 KiB ALP
chunk defers ~43 writes and appends at 170× Uncompressed — 8.6× Chimp. On a large
one the entry count binds at 512, so a 1 MiB ALP chunk appends at 4.52×, which is
*faster than Gorilla*. PCO holds its count at 64 for ratio reasons (see
[PCO](#4-pco-block-codec)) and stays the worst appender at every budget.

So there is no single answer to "how expensive is an ALP append": at the default
chunk size it is several times a streaming codec, and at a large one it is
cheaper than either. Sizing chunks up is the lever.

Note that `get_range` and the 10% scan cost *more* than a full `decode_iter` for
every compressed encoding, because both decode and then copy into a `Vec`. Only
Uncompressed gets a cheap range: 0.21 µs to memcpy the backing slice against
1.9 µs to iterate it, the one place where the raw layout wins by an order of
magnitude rather than losing.

### Read latency detail

The three read paths as absolute medians over the same 36 scenarios, plus ALP's
speedup over whichever streaming codec was faster in each scenario:

| Read path | What it measures | Gorilla | Chimp | PCO | ALP | ALP vs. best streaming |
|---|---|---:|---:|---:|---:|---:|
| `decode_iter` | full scan via `chunk.iter()` | 28.0 µs | 21.6 µs | 10.3 µs | **6.6 µs** | **3.05×** (1.67–4.71×) |
| `get_range` | full-range materialization to a `Vec` | 29.2 µs | 22.5 µs | 11.7 µs | **7.7 µs** | **2.65×** (1.40–4.41×) |
| scan mid 10% | `range_iter` over the middle 10% of the span | 13.7 µs | 10.4 µs | 7.0 µs | **4.0 µs** | **2.33×** (1.22–3.71×) |

**ALP is the fastest reader in 36/36 scenarios on all three paths**, and it is
also ahead of PCO on all three: 1.59× on `decode_iter`, 1.51× on `get_range` and
1.65× on the 10% scan (medians). Both block codecs beat both streaming codecs
everywhere here. Unlike the append column, these are insensitive to the chunk
budget — the same medians hold to within 3% at 4 KiB.

The narrow scan is where a block codec's advantage is structurally weakest — a
page-oriented decode has to materialize a whole page to serve a slice of one —
which is why it is the path where PCO's lead over the streaming pair is
narrowest. ALP holds up better on it than PCO does, because its pages are a
fixed 1,024 values rather than pcodec's larger internal batches, so a small
range touches less.

Read cost is linear in sample count, so these numbers transfer to other chunk
budgets.

#### Timestamp regularity flips Gorilla vs. Chimp

Aggregating across timestamp models hides a clean inversion in the read columns.
Median `decode_iter` over the 12 workloads, split by cadence:

| Timestamp model | Gorilla | Chimp | PCO | ALP | Faster streaming codec |
|---|---:|---:|---:|---:|---|
| Regular (fixed interval) | **16.0 µs** | 19.6 µs | 9.5 µs | 5.6 µs | **Gorilla**, in 11/12 workloads |
| Jitter (±50 ms) | 28.4 µs | **21.6 µs** | 10.8 µs | 7.1 µs | **Chimp**, in 11/12 workloads |
| Irregular (exponential gaps) | 31.5 µs | **23.8 µs** | 10.6 µs | 6.8 µs | **Chimp**, in 12/12 workloads |

Gorilla's delta-of-delta timestamp path is near-free at a fixed interval — one
bit per sample, one branch to decode — and degrades sharply the moment arrival
jitters, because every sample then falls through to a wider varbit bucket.
Chimp's timestamp path is flatter, so it reads at roughly the same speed
regardless of cadence and only pulls ahead once cadence is irregular. Both block
codecs are close to cadence-insensitive, since they share the same
`DeltaForCodec` timestamp column.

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
| `bursty_q2` | 256 | 989 | 2788 | **7435** | 4292 | PCO 1.73× over ALP |
| `noisy_q2` | 256 | 574 | 1118 | 2128 | **2155** | ALP 1.01× over PCO |
| `periodic` | 256 | 488 | 576 | **597** | 565 | PCO 1.04× over Chimp |
| `bursty` | 256 | 629 | 682 | **737** | 639 | PCO 1.08× over Chimp |
| `noisy` | 256 | 572 | 552 | **586** | 570 | PCO 1.02× over Gorilla |
| `drift` | 256 | 686 | 682 | **737** | 638 | PCO 1.07× over Gorilla |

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
