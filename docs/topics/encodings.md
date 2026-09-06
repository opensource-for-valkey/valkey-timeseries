# Chunk Encoding Guide

This document describes the four time-series chunk encodings covered here,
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
| **Gorilla** | 2 | Facebook Gorilla (2015) | XOR + delta-of-delta | Repetitive data (constants, flags, discrete sets, integer counters); fastest encode |
| **Chimp** | 3 (default) | Chimp + ELF| ELF erasure + Chimp XOR | Decimal-quantized data, unknown workloads; fastest decode |
| **PCO** | 4 | pcodec (lossless, adaptive) | Block-compressed columns (pcodec + delta) | Highest ratio; write-once / backfill; storage-bound |

Three of the four are *streaming* encodings: each sample compresses against the
one before it, and a chunk is a single bitstream. **PCO** is the exception — a
*block* codec that buffers appends and re-encodes whole columns on flush (see
[PCO](#4-pco-block-codec)).

The default encoding is **Chimp**, but it can be changed at runtime via the
`ts-encoding` Valkey config parameter (`CHIMP`, `GORILLA`, `PCO`, or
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
  against Chimp (up to 3.08×) and it fires on most agent-reported telemetry
- Lowest geometric-mean ratio of the three compressed codecs (3.03 vs Chimp's
  3.35 and PCO's 5.88), and a deep worst case: in its weakest scenario Gorilla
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
- **The best streaming choice when the workload is unknown.** Among the two
  streaming XOR codecs, the higher geometric-mean ratio (3.35 vs Gorilla's
  3.03), more scenarios won (19/28 vs 9/28), more scenarios within 5% of best
  (24/28 vs 16/28), and the shallower floor (0.50 of best, against Gorilla's
  0.32). PCO beats both outright on ratio — see [PCO](#4-pco-block-codec) —
  but Chimp stays the cheapest streaming reader and the sensible default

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
- **Highest compression ratio in this document.** Geomean ratio 5.88 across the
  28 baseline scenarios, against Chimp's 3.35 and Gorilla's 3.03; wins 15/28
  scenarios and never falls below 0.82 of the best available ratio
- **Crushing on repetition and quantization.** A constant column collapses to a
  header (~0.003 B/sample, a 5,793× ratio), discrete sets compress 3.8× and
  integer counters 2.2× better than Gorilla, and 2-decimal quantized values
  1.5–2.9× better than Chimp — ELF-class gains without ELF's per-value markers
- Robust worst case: even where it loses, it trails the best encoding by at most
  18%, versus Chimp's 0.50 and Gorilla's 0.32 among the streaming pair
- Lazy page decode: readers that want few samples pay for few batches

**Example — hourly Ethereum closing prices:** On 77,458 timestamped closes from
2017-08-17 through 2026-06-23, encoded in 4 KiB chunks (the default
chunk budget), PCO wrote 154,451 bytes: 1.994 B/sample, an **8.02×** ratio and
**87.54%** space saving versus the 1,239,328-byte uncompressed representation.
For the same data, Chimp wrote 236,475 bytes (5.24×; 80.92% saved) and Gorilla
528,187 bytes (2.35×; 57.38% saved).

**Weaknesses:**
- **Slowest encoder by far.** The value
  column's search is the most expensive bulk encode of the four encodings
- **Not streaming.** Recent appends are held uncompressed at 16 B/sample until a
  flush, and each flush pays a full column re-encode — the wrong shape for a
  series that is still actively written
- On full-entropy `f64` (drift, noisy) PCO is a near-tie with, or slightly
  behind, Gorilla (2.46 vs 2.68 ratio on drift) — its advantage is concentrated
  in repetitive and quantized shapes
- Like the other compressed codecs, an out-of-order upsert re-encodes the block

**When to use:**
- Storage-bound workloads and write-once read-many shapes: backfill, archived
  series, downsampled history
- Series dominated by repetition or fixed decimal precision — constants,
  counters, discrete sets, rounded telemetry
- Large chunks where the per-rebuild and buffer cost is amortized
- Not for live ingest: prefer **Chimp** (or Gorilla) while a series is actively
  written, and consider PCO once it settles

---

## Selection Rubric

### Rule 0: quantization dominates everything else

Before consulting any table below, answer one question: **are the values
reported to a fixed, small number of decimal places?** Percentages,
temperatures, currency, latencies in milliseconds — anything emitted by a
collection agent that rounds — all qualify.

If yes, **PCO** wins on ratio — 1.5–2.9× over Chimp on 2-decimal quantized
values — but only for workloads that can afford its block buffering and slowest
encode (backfill, write-once). For a live, still-being-written series, choose
**Chimp**: it is worth 1.95–3.08× over Gorilla, which is larger than
every other effect in this document combined. No other single property of the
data comes close to mattering as much.

If no, continue.

### By Data Type

Winners below are the measured winner in `compression_baseline.csv` at 4 KiB
with regular timestamps, not estimates. "Margin" is over the runner-up.

| Data Pattern | Real-World Examples | Best Encoding | Margin | Why |
|---|---|---|---|---|
| **Quantized decimals** | Agent-reported CPU %, temperatures, latency at 2 decimal places | **PCO** | **1.5–2.9× over Chimp** | pcodec's adaptive delta collapses rounded values; no per-value markers |
| **Constant / rarely changing** | Config values, feature flags, idle gauges, thermostat setpoints | **PCO** | **91× over Gorilla** | A constant column shrinks to a header (~0.003 B/sample); Gorilla pays 2 bits/sample |
| **Discrete / low-cardinality** | HTTP status codes, enum values, small integer sets | **PCO** | **3.8× over Gorilla** | Few distinct values → tiny alphabet, near-free deltas |
| **Monotonic integer counters** | `http_requests_total`, `bytes_sent`, queue depths | **PCO** | **2.2× over Gorilla** | Integral deltas encode almost for free |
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
| **Maximize ingest throughput** | **Uncompressed** — roughly 50–70× cheaper bulk encode than either compressed encoding |
| **Minimize storage, shape known** | Per the data-type table above |
| **Minimize storage, shape unknown** | **PCO** — best geomean (5.88) and shallowest worst case (0.82 of best), for write-once/backfill; **Chimp** if the series is still being written |
| **Minimize storage, write-once / backfill** | **PCO** — highest ratio by far; the price is the slowest encode |
| **Minimize decode / scan latency** | **Chimp** — ~18% faster decode, ~21% faster scan than Gorilla |
| **Minimize encode latency** | **Gorilla** — 1.67× faster bulk, 1.74× faster append than Chimp |
| **Predictable memory** | **Uncompressed** — exactly 16 B/sample, `chunk_size / 16` samples |
| **Best balance (default)** | **Chimp** — the shipped default; see [On the default](#on-the-default) |

### Timestamp regularity

Irregular arrival costs both compressed encodings roughly the same and flips
the winner only where the two were within 1% at a regular cadence, so it is not
a selection criterion — but it does change what you should expect:

| Timestamp model | Gorilla | Chimp | PCO |
|---|---|---|---|
| Regular (fixed interval) | 2.68 | 2.65 | 2.46 |
| Jitter (±50 ms) | 1.98 | 2.27 | 2.15 |
| Irregular (exponential gaps) | 1.76 | 1.96 | 1.98 |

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
quantized costs up to 324%.

---

## On the Default

The shipped default is **Chimp** (`DEFAULT_CHUNK_ENCODING` in
`src/config.rs`), and the `COMPRESSED` alias resolves to it.

The measurements support that choice for an unknown workload, *among the two
streaming XOR codecs*. Chimp wins 19 of 28 scenarios to Gorilla's 9, has the
higher geometric-mean ratio (3.35 vs 3.03), lands within 5% of the best streaming
ratio more often (24/28 vs 16/28), and has a shallower floor (0.50 vs 0.32) — the
number that bounds how badly a blind default can go wrong. It is also the cheaper
reader on all three read paths.

Measured alongside them, PCO beats both on ratio — geomean 5.88, 15/28 scenarios
won, floor 0.82 — but it is not a default candidate. Its encode is the slowest
of the four encodings by a wide margin, and its block buffering means a live,
still-being-written series holds its newest samples uncompressed and pays a
column re-encode on every flush. A default must serve streaming ingest at
Chimp's read speed; PCO is a per-series choice for storage-bound, write-once
shapes (see [PCO](#4-pco-block-codec)).

The cost of that default is **encode speed**: Chimp takes 1.22–1.34× Gorilla's
bulk-encode time and 1.25–1.38× its append time. If ingest is your binding
constraint, or your series are dominated by repetition (constants, flags,
discrete sets, integer counters), set `ts-encoding GORILLA` — Gorilla's wins are
real, but narrow in scope.

If you are choosing per-series with `TS.CREATE ... ENCODING`, keep the default
unless the data-type table above points elsewhere.

---

## Configuration

| Parameter | Valkey Config | Default | Accepted values |
|---|---|---|---|
| Encoding | `ts-encoding` | `compressed` (an alias for `CHIMP`) | `UNCOMPRESSED`, `GORILLA`, `CHIMP`, `PCO`, `COMPRESSED` |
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
tools/compression_report.sh --check                                   # 112 rows
tools/latency_report.sh --workloads all --ts-models all --samples 1000 \
  --iterations 500 --warmup 50                                        # 108 rows
```

Outputs land in `target/bench-reports/{compression,latency}.{csv,md}`.
The compression baseline is committed at
`benches/baselines/compression_baseline.csv`; `--check` fails the run on a
regression against it.

**Size and ratio figures are deterministic and reproduce exactly.** Timings are
wall-clock medians, machine- and load-dependent: **compare rows within one run,
never absolute numbers across machines.** The timings here were taken on an
Apple M2 in release profile with `--features enable-system-alloc,test-utils`.

### Compression summary

28 scenarios = workload × timestamp model × chunk size (1k / 4k / 64k).
Ratio is `(len * 16) / data_size`; higher is better.

| Encoding | Geomean ratio | Scenarios won | Within 5% of best | Worst case vs. best |
|---|---:|---:|---:|---:|
| **PCO** | **5.88** | **15/28** | **17/28** | **0.82** |
| Chimp | 3.35 | 9/28 | 14/28 | 0.01 |
| Gorilla | 3.03 | 4/28 | 8/28 | 0.01 |

"Worst case vs. best" is the floor: the lowest ratio the encoding achieves as a
fraction of the best encoding in that same scenario. It is the number that
matters when the workload is unknown, because it bounds how badly the choice can
go wrong. "Scenarios won", "Within 5% of best" and the floor are computed among
the three compressed encodings (Uncompressed is the baseline). Gorilla's and
Chimp's floor of 0.01 is set by the `constant` workload, where PCO's 5,793×
ratio swamps their 63.7× — exclude that degenerate shape and their floors rise
to 0.12 and 0.16.

### Latency summary

Measured on 2026-11-08, with the Chimp grammar change, the Chimp encoder changes
and the Gorilla changes in place. Every workload and timestamp model was run at
1,000 and 10,000 samples per chunk, 500 iterations after 50 warmups. Five passes
alternated with a build of the code before those changes, and each cell is the
fastest of its five medians.

Median time per operation across the 36 workload × timestamp cells, in
microseconds. Lower is better.

| Encoding | Samples | Encode bulk | Encode append | Decode iter | `get_range` | Scan mid 10% |
|---|---:|---:|---:|---:|---:|---:|
| Uncompressed | 1,000 | 0.21 | 1.83 | 0.88 | 0.21 | 0.04 |
| Gorilla | 1,000 | **10.3** | **10.9** | 11.3 | 11.6 | 4.98 |
| Chimp | 1,000 | 11.8 | 13.0 | **10.0** | **10.8** | **4.23** |
| Uncompressed | 10,000 | 2.02 | 17.7 | 8.79 | 2.04 | 0.04 |
| Gorilla | 10,000 | **120** | **127** | 150 | 156 | 70.9 |
| Chimp | 10,000 | 143 | 153 | **112** | **120** | **53.5** |

Chimp's time divided by Gorilla's. Each figure is the median of the per-cell ratios
(Chimp and Gorilla on the same workload and timestamp model), so it differs from
dividing the column medians above: at 1,000 samples those give 1.15× for bulk encode
and 0.88× for decode.

| Samples | Encode bulk | Encode append | Decode iter | `get_range` | Scan mid 10% |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 1.22× | 1.25× | 0.82× | 0.85× | 0.83× |
| 10,000 | 1.34× | 1.38× | 0.83× | 0.84× | 0.81× |

Read this as: compression costs one to two orders of magnitude on encode against
a raw `Vec`, Gorilla is the cheaper encoder, and Chimp is the cheaper reader on
all three read paths. PCO is absent here: it is a block codec — appends buffer
uncompressed and decode is page-oriented — so the whole-chunk paths this table
measures don't apply the same way; its (much higher) encode cost is covered in
[PCO](#4-pco-block-codec). Uncompressed times under a microsecond are a few
ticks of the 42 ns timer, so ratios against them are not meaningful.

Against the code before these changes, Chimp encode is 28–34 % faster and its
reads 10–15 % faster; Gorilla encode is 6–11 % faster and its reads 2–7 % faster.

### Workload detail (4 KiB chunks, regular timestamps)

Samples fitting in one chunk; higher is better.

| Workload | Uncompressed | Gorilla | Chimp | PCO | Winner |
|---|---:|---:|---:|---:|---|
| `constant` / `constant_int` | 256 | 16318 | 8159 | **65536†** | PCO (91× by ratio) |
| `discrete` | 256 | 3142 | 1887 | **11910** | PCO 3.79× |
| `counter` | 256 | 2318 | 1730 | **5633** | PCO 2.43× |
| `periodic_q2` | 256 | 491 | 1514 | **2664** | PCO 1.76× |
| `drift_q2` | 256 | 957 | 2782 | **8212** | PCO 2.95× |
| `bursty_q2` | 256 | 989 | 2788 | **5847** | PCO 2.10× |
| `noisy_q2` | 256 | 574 | 1118 | **1719** | PCO 1.54× |
| `periodic` | 256 | 488 | **576** | 512 | Chimp 1.13× |
| `bursty` | 256 | 629 | **682** | 632 | Chimp 1.08× |
| `noisy` | 256 | **572** | 552 | 510 | Gorilla 1.04× |
| `drift` | 256 | **686** | 682 | 632 | Gorilla 1.01× |

† `constant` fills the whole 65,536-sample dataset in only 181 bytes, so the
baseline caps the sample count there; the true samples-per-chunk is far higher.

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
