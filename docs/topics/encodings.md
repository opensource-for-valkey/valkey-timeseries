# Chunk Encoding Guide

This document describes the four time-series chunk encodings covered here,
their algorithms, performance characteristics, and a selection rubric for
choosing the right encoding based on your data.

---

## Overview

| Encoding | Discriminant | Origin | Compression | Best For |
|---|---|---|---|---|
| **Uncompressed** | 1 | — | None (16 B/sample) | High-throughput ingest, heavy backfill, very short series |
| **Gorilla** | 2 | Facebook Gorilla (2015) | XOR + delta-of-delta | Repetitive data (constants, flags, discrete sets, integer counters); fastest encode |
| **Chimp** | 3 (default) | Chimp + ELF| ELF erasure + Chimp XOR | Decimal-quantized data, unknown workloads; fastest streaming reader under irregular arrival |
| **PCO** | 4 | pcodec (lossless, adaptive) | Block-compressed columns (pcodec + delta) | Highest ratio **and fastest reads**; write-once / backfill; storage- or read-bound |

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
- The fastest compressed encoder — 1.67× faster bulk encode and 1.74× faster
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
~1.67× slower.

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
- Cadence-insensitive reads: ~27% faster decode and scan than Gorilla under
  jitter or irregular arrival, though ~17% slower at a fixed interval
- 2-bit fixed-width control flags enable efficient branch prediction
- **The best streaming choice when the workload is unknown.** Among the two
  streaming XOR codecs, the higher geometric-mean ratio (3.35 vs Gorilla's
  3.03), more scenarios won (19/28 vs 9/28), more scenarios within 5% of best
  (24/28 vs 16/28), and the shallower floor (0.50 of best, against Gorilla's
  0.32). PCO beats both outright on ratio — see [PCO](#4-pco-block-codec) —
  but Chimp stays the cheapest streaming reader and the sensible default

**Weaknesses:**
- ~1.67× slower bulk encode and ~1.74× slower append than Gorilla (ELF analysis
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
- **Highest compression ratio in this document.** Geomean ratio 5.88 across the
  28 baseline scenarios, against Chimp's 3.35 and Gorilla's 3.03; wins 15/28
  scenarios and never falls below 0.82 of the best available ratio
- **Crushing on repetition and quantization.** A constant column collapses to a
  header (~0.003 B/sample, a 5,793× ratio), discrete sets compress 3.8× and
  integer counters 2.2× better than Gorilla, and 2-decimal quantized values
  1.5–2.9× better than Chimp — ELF-class gains without ELF's per-value markers
- Robust worst case: even where it loses, it trails the best encoding by at most
  18%, versus Chimp's 0.50 and Gorilla's 0.32 among the streaming pair
- **Fastest reader of the four compressed-or-not paths that matter.** ~1.9×
  faster full scan and ~1.7× faster `get_range` than whichever streaming
  codec is faster for the shape, and fastest in 36/36 measured scenarios —
  see [Read latency detail](#read-latency-detail)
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
- Storage-bound **or read-bound** workloads, and write-once read-many shapes:
  backfill, archived series, downsampled history. PCO is both the smallest
  and the fastest to scan; only its append path is expensive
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
| **Maximize ingest throughput** | **Uncompressed** — ~110× cheaper bulk encode than Gorilla, ~185× than Chimp |
| **Minimize storage, shape known** | Per the data-type table above |
| **Minimize storage, shape unknown** | **PCO** — best geomean (5.88) and shallowest worst case (0.82 of best), for write-once/backfill; **Chimp** if the series is still being written |
| **Minimize storage, write-once / backfill** | **PCO** — highest ratio by far; the price is the slowest encode |
| **Minimize decode / scan latency** | **PCO** — ~1.9× faster full scan than the better streaming codec, and fastest in 36/36 scenarios. Among the streaming codecs the winner depends on cadence: **Gorilla** at fixed intervals, **Chimp** under jitter or irregular arrival |
| **Minimize encode latency** | **Gorilla** — 1.67× faster bulk, 1.74× faster append than Chimp |
| **Predictable memory** | **Uncompressed** — exactly 16 B/sample, `chunk_size / 16` samples |
| **Best balance (default)** | **Chimp** — the shipped default; see [On the default](#on-the-default) |

### Timestamp regularity

Irregular arrival costs both compressed encodings roughly the same and **never
flips the winner**, so it is not a selection criterion — but it does change what
you should expect:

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

Measured alongside them, PCO beats both on ratio — geomean 5.88, 15/28 scenarios
won, floor 0.82 — but it is not a default candidate. Its encode is the slowest
of the four encodings by a wide margin, and its block buffering means a live,
still-being-written series holds its newest samples uncompressed and pays a
column re-encode on every flush. PCO also reads about 2× faster than either
streaming codec, so the default gives up read speed as well as ratio — but a
default has to serve live ingest, and a 210× append cost disqualifies it. PCO is
a per-series choice for storage-bound or read-bound, write-once shapes (see
[PCO](#4-pco-block-codec)).

The cost of that default is **encode speed**: Chimp is 1.67× slower on bulk
encode and 1.74× slower on append than Gorilla. If ingest is your binding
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
tools/latency_report.sh --workloads all --ts-models all --samples 1000 # 144 rows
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

1,000 samples, medians across all 36 workload × timestamp-model scenarios,
expressed as a multiple of Uncompressed. Lower is better.

| Encoding | Encode bulk | Encode append | Decode iter | `get_range` | Scan mid 10% |
|---|---:|---:|---:|---:|---:|
| Uncompressed | 1.00× | 1.00× | 1.00× | 1.00× | 1.00× |
| Gorilla | **80.2×** | **6.09×** | 14.4× | 113× | 51.4× |
| Chimp | 130× | 9.60× | 11.0× | 90.0× | 39.7× |
| PCO | 212× | 210× | **5.02×** | **50.1×** | **21.9×** |

Read this as: compression costs one to two orders of magnitude on encode against
a raw `Vec`, Gorilla is the cheapest encoder — and **PCO is the fastest reader by
a wide margin**, at roughly half the cost of the better streaming codec on every
read path. PCO pays for that with the worst append path in the set (210× against
Gorilla's 6×): it is a block codec, so appends buffer uncompressed and a flush
re-encodes whole columns. That trade — cheapest reads, most expensive appends —
is exactly why PCO belongs on write-once / backfill series rather than live ones.

Note that `get_range` and the 10% scan cost *more* than a full `decode_iter` for
every compressed encoding, because both decode and then copy into a `Vec`. Only
Uncompressed gets a cheap range: 0.21 µs to memcpy the backing slice against
1.9 µs to iterate it, the one place where the raw layout wins by an order of
magnitude rather than losing.

### Read latency detail

The three read paths as absolute medians over the same 36 scenarios, plus PCO's
speedup over whichever streaming codec was faster in each scenario:

| Read path | What it measures | Gorilla | Chimp | PCO | PCO vs. best streaming |
|---|---|---:|---:|---:|---:|
| `decode_iter` | full scan via `chunk.iter()` | 28.2 µs | 21.2 µs | **10.0 µs** | **1.89×** (1.21–2.47×) |
| `get_range` | full-range materialization to a `Vec` | 29.5 µs | 22.1 µs | **11.4 µs** | **1.74×** (1.11–2.33×) |
| scan mid 10% | `range_iter` over the middle 10% of the span | 13.6 µs | 10.2 µs | **5.6 µs** | **1.55×** (0.90–2.12×) |

PCO is the fastest reader in **36/36** scenarios on `decode_iter` and
`get_range`, and 31/36 on the 10% scan. The narrow scan is the only path where it
can lose, and the reason is structural: a page-oriented decode has to materialize
a whole page to serve a slice of one, so the smaller the sub-range the less its
bulk advantage pays off.

Read cost is linear in sample count, so these numbers transfer to other chunk
budgets. At 10,000 samples (`drift`, regular timestamps) the ordering is
unchanged and the gap widens: PCO 68 µs, Gorilla 158 µs, Chimp 184 µs on
`decode_iter`.

#### Timestamp regularity flips Gorilla vs. Chimp

Aggregating across timestamp models hides a clean inversion in the read columns.
Median `decode_iter` over the 12 workloads, split by cadence:

| Timestamp model | Gorilla | Chimp | PCO | Faster streaming codec |
|---|---:|---:|---:|---|
| Regular (fixed interval) | **15.3 µs** | 18.0 µs | 8.9 µs | **Gorilla**, in 12/12 workloads |
| Jitter (±50 ms) | 28.6 µs | **20.9 µs** | 10.3 µs | **Chimp**, in 11/12 workloads |
| Irregular (exponential gaps) | 30.9 µs | **22.4 µs** | 10.0 µs | **Chimp**, in 12/12 workloads |

Gorilla's delta-of-delta timestamp path is near-free at a fixed interval — one
bit per sample, one branch to decode — and degrades sharply the moment arrival
jitters, because every sample then falls through to a wider varbit bucket.
Chimp's timestamp path is flatter, so it reads at roughly the same speed
regardless of cadence and only pulls ahead once cadence is irregular. PCO is
essentially cadence-insensitive.

**If your series arrives on a fixed interval, Gorilla — not Chimp — is the
faster streaming reader.** A blended "Chimp decodes faster" figure is an artifact
of averaging the two irregular models against the one regular one; it does not
hold for the regular cadence that most collection agents actually produce.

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
