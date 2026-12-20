# Chunk Encoding Guide

This document describes the three time-series chunk encodings available in
valkey-timeseries, their algorithms, performance characteristics, and a selection
rubric for choosing the right encoding based on your data.

Compression figures (sizes, ratios, winners) come from the committed baseline,
`benches/baselines/compression_baseline.csv`, which reflects the current Chimp
grammar. Latency figures come from `latency_report` runs of the current codecs
(see [Latency summary](#latency-summary) for how they were taken). For the Gorilla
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
| **Gorilla** | 2 | Facebook Gorilla (2015) | XOR + delta-of-delta | Repetitive data (constants, flags, discrete sets) |
| **Chimp** | 3 (default) | Chimp (2022) | Chimp XOR + delta-of-delta | Unknown workloads, full-precision gauges; the faster compressed reader |

The default encoding is **Chimp**, but it can be changed at runtime via the
`ts-encoding` Valkey config parameter (`CHIMP`, `GORILLA`, or `UNCOMPRESSED`).
The alias `COMPRESSED` maps to the current default (Chimp).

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
- Unbeatable on repetition: constants (0.25 B/sample, 64×), discrete sets
  (12×) and counters are Gorilla's best shapes; it wins constants by 1.50× and
  discrete sets by 1.17× over Chimp
- Delta-of-delta timestamps collapse regular intervals to 1 bit
- Mature, well-understood algorithm with predictable behavior
- Encodes at about Chimp's speed: 5–8% faster at 10,000 samples per chunk, 2–5%
  slower at 1,000

**Weaknesses:**
- Slower to read: Chimp decodes in 0.76–0.82× Gorilla's time and scans in
  0.77–0.80× of it
- No special handling for decimal precision — floating-point noise in the low
  mantissa bits consumes bits
- Wins only 6 of 28 measured scenarios against Chimp's 22

**When to use:**
- Series dominated by repetition: constants, flags, discrete/enumerated values
- Data with regular or near-regular, strictly ascending timestamps

---

### 3. Chimp (Default)

**Algorithm:** Chimp XOR compression of each value's bit pattern, with
delta-of-delta timestamps, in one bit stream. The codec started as a port of
the published algorithm, and the grammar has since been changed in place in
several places, noted below (no encoding version bump; see **Persistence** at the
top of this page). The source of truth is `src/series/chunks/chimp/`
(`compressor.rs` for the sample layout, `encoder.rs` for Chimp,
`src/series/chunks/stream/timestamps.rs` for the timestamp grammar). The golden
streams in `src/series/chunks/chimp/fixtures/` pin the current grammar.

Until 2026-12-14 an ELF erasing layer sat in front of Chimp and cleared the low
mantissa bits of decimal-quantized values. It was removed: it was a port of code
published without a license.

Each sample is written as `[timestamp][Chimp value]` into one bit stream. The
stream has no terminator: the chunk stores its sample count, and the decoder
reads exactly that many samples, so no bit pattern (NaN included) is reserved
as a sentinel.

**Value encoding:**

Chimp compresses the XOR of each bit pattern with the previous one under a
2-bit flag. The first value is 64 raw bits.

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

**Repeated values** are Chimp's `00` flag: **2 value bits**, or 3 bits per sample
with a regular timestamp. That is 1.5× Gorilla's 2, and it is why Gorilla wins
the constant and discrete workloads.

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
- One layer: every value goes to Chimp by its bit pattern

**Strengths:**
- **The best choice when the workload is unknown.** Highest geometric-mean ratio
  of the two general-purpose encodings (3.20 vs Gorilla's 3.16), the most
  scenario wins (22 of 28 against Gorilla), and 25 of 28 scenarios within 5% of
  the better of the two
- The faster reader: decode in 0.76–0.82× Gorilla's time, full-range reads in
  0.80–0.86× and scans in 0.77–0.80× (1,000–10,000 samples per chunk)
- 2-bit fixed-width control flags enable efficient branch prediction
- Accepts every `f64` including NaN and ±inf, stored by bit pattern, so payload
  bits such as a Prometheus stale marker survive the round trip unchanged

**Weaknesses:**
- Nothing exploits decimal precision. On 2-decimal data it is only 3–10% smaller
  than Gorilla
- Repetition costs 1.5×: 3 bits per sample against Gorilla's 2, which loses the
  constant workload by 1.50× and discrete by 1.17×
- Slightly slower to encode than Gorilla in long chunks: 1.05× its bulk-encode
  time and 1.08× its append time at 10,000 samples (0.95× and 0.98× at 1,000)

**When to use:**
- Any series whose shape you do not know in advance
- Full-precision gauges: computed averages, rates, model outputs

---

## Selection Rubric

### Rule 0: does the series mostly repeat itself?

Before consulting any table below, answer one question: **do most samples repeat
the previous value, or move within a small set of values?** Config values,
feature flags, status codes and idle gauges all qualify.

If yes, choose **Gorilla** and stop. It holds 1.50× as many samples per chunk as
Chimp on constants and 1.17× on discrete sets, the largest differences between
the two in this document.

If no, continue.

### By Data Type

Winners below are the measured winner in `compression_baseline.csv` at 4 KiB
with regular timestamps, not estimates. "Margin" is over the runner-up.

| Data Pattern | Real-World Examples | Best Encoding | Margin | Why |
|---|---|---|---|---|
| **Quantized decimals** | Agent-reported CPU %, temperatures, latency at 2 decimal places | **Chimp** | 1.03–1.11× | Both XOR codecs carry the IEEE 754 artifacts; see [Quantization matters](#quantization-matters) |
| **Constant / rarely changing** | Config values, feature flags, idle gauges, thermostat setpoints | **Gorilla** | **1.50×** | 2 bits per repeated sample vs 3; 64× compression |
| **Discrete / low-cardinality** | HTTP status codes, enum values, small integer sets | **Gorilla** | **1.17×** | Many XOR repeats; 12× compression |
| **Monotonic integer counters** | `http_requests_total`, `bytes_sent`, queue depths | **Chimp** | 1.09× | Whole-window reuse and exact leading-zero counts suit large, slowly changing values |
| **Periodic / seasonal** | Daily traffic patterns, hourly cron job metrics | **Chimp** | 1.06× | Full-precision values |
| **Bursty / spikey** | Error rates, alert counts, intermittent metrics | **Chimp** | 1.14× | Full-precision values |
| **Smooth floating-point gauges** | Full-precision drift, computed averages | **Chimp** | 1.04× | Full-precision values |
| **High-entropy / noisy** | Wide-spread sensor noise, ML model outputs | **either compressed encoding** | ~1.00× | Still compresses **2.2×** — do *not* reach for Uncompressed here |
| **Genuinely random bits** | Cryptographic values, hash outputs | **Uncompressed** | — | No pattern exists; avoid paying encode cost for nothing |

Outside the constant and discrete shapes, the two compressed encodings are
close: 25 of 28 measured scenarios put Chimp within 5% of the better of the two,
and 15 of 28 do the same for Gorilla.

### By Operational Concern

| Concern | Recommendation |
|---|---|
| **Maximize ingest throughput** | **Uncompressed** — roughly 40–60× cheaper bulk encode than either compressed encoding |
| **Minimize storage, shape known** | Per the data-type table above |
| **Minimize storage, shape unknown** | **Chimp** — higher geomean (3.20 vs 3.16) and 22 of 28 wins over Gorilla |
| **Minimize decode / scan latency** | **Chimp** — decodes in 0.76–0.82× and scans in 0.77–0.80× Gorilla's time |
| **Minimize encode latency** | **Uncompressed**. The compressed encodings are close: Chimp takes 0.95–1.05× Gorilla's bulk-encode and 0.98–1.08× its append time, depending on chunk length and workload |
| **Predictable memory** | **Uncompressed** — exactly 16 B/sample, `chunk_size / 16` samples |
| **Best balance (default)** | **Chimp** — the shipped default; see [On the default](#on-the-default) |

### Timestamp regularity

Irregular arrival costs both compressed encodings roughly the same and flips
the winner only where the two were within 1% at a regular cadence, so it is not
a selection criterion — but it does change what you should expect:

| Timestamp model | Gorilla | Chimp |
|---|---|---|
| Regular (fixed interval) | 2.68 | 2.79 |
| Jitter (±50 ms) | 2.09 | 2.36 |
| Irregular (exponential gaps) | 1.91 | 2.10 |

(`drift` workload, 4 KiB chunks.) Chimp degrades slightly more gracefully on
`drift`; on `noisy` the two lose about the same. Budget for roughly a 20–30%
ratio loss going from regular to irregular arrival.

### Quantization Matters

IEEE 754 `f64` representation gives decimal values spurious low bits that no
XOR-based compressor can exploit, so rounding values to a fixed number of decimal
places saves less than it might seem to.

**Example:** The value `12.34` is stored as `12.339999999999999857...` in IEEE
754. Gorilla and Chimp both see random-looking low bits in the XOR delta and
encode them (about 4–7 bytes per sample in the data below).

Benchmark data for the `_q2` (2-decimal quantized) workloads, in bytes per
sample with timestamps included:

| Workload | Gorilla | Chimp | Chimp vs Gorilla |
|---|---:|---:|---|
| `drift_q2` | 4.30 | 3.87 | 10% smaller |
| `noisy_q2` | 7.13 | 6.95 | 3% smaller |
| `bursty_q2` | 4.14 | 3.74 | 10% smaller |
| `periodic_q2` | 7.19 | 6.71 | 7% smaller |

With the ELF layer, Chimp stored these workloads 2.6–4.2× smaller than Gorilla.

---

## On the Default

The shipped default is **Chimp** (`DEFAULT_CHUNK_ENCODING` in
`src/config.rs`), and the `COMPRESSED` alias resolves to it.

The measurements support that choice for an unknown workload. Against Gorilla,
Chimp wins 22 of 28 scenarios, has the higher geometric-mean ratio (3.20 vs 3.16)
and lands within 5% of the better of the two in 25 of 28. It is also the cheaper
reader on all three read paths, and encodes at about Gorilla's speed.

The margins are small, and Gorilla has the shallower floor: its worst scenario
reaches 0.88 of Chimp's ratio, while Chimp reaches 0.67 of Gorilla's on constant
series.

If your series are dominated by repetition (constants, flags, discrete sets),
set `ts-encoding GORILLA`. Ingest speed alone is not a reason to: the two encode
at similar speeds, and which is faster depends on the workload (see
[Latency summary](#latency-summary)).

If you are choosing per-series with `TS.CREATE ... ENCODING`, keep the default
unless the data-type table above points elsewhere.

---

## Configuration

| Parameter | Valkey Config | Default |
|---|---|---|
| Encoding | `ts-encoding` | `compressed` (an alias for `CHIMP`) |
| Chunk size | `ts-chunk-size-bytes` | `4096` (4 KiB) |
| Duplicate policy | `ts-duplicate-policy` | `BLOCK` |

Per-series override: `TS.CREATE` accepts `ENCODING` and `CHUNK_SIZE` arguments
to override the global defaults for individual time-series keys. `TS.ALTER`
can change `CHUNK_SIZE`; it validates `ENCODING` but ignores it, so a series
keeps the encoding it was created with.

---

## Appendix: Measurements and Methodology

Every figure in this document comes from the report tools in `tools/`,
documented in `AGENTS.md` under Benchmarks. Neither is a criterion bench.

```sh
tools/compression_report.sh --check                                   #  84 rows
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
Ratio is `(len * 16) / data_size`; higher is better. Wins and "within 5%" are
counted between the two compressed encodings.

| Encoding | Geomean ratio | Scenarios won | Within 5% of best | Worst case vs. best |
|---|---:|---:|---:|---:|
| Chimp | **3.20** | **22/28** | **25/28** | 0.67 |
| Gorilla | 3.16 | 6/28 | 15/28 | **0.88** |

"Worst case vs. best" is the floor: the lowest ratio the encoding achieves as a
fraction of the best encoding in that same scenario. It is the number that
matters when the workload is unknown, because it bounds how badly the choice can
go wrong.

### Latency summary

Measured on 2026-12-15 with the current codecs. Every workload and timestamp
model was run at 1,000 and 10,000 samples per chunk, 500 iterations after 50
warmups. Each cell is the fastest of five passes' medians.

Median time per operation across the 36 workload × timestamp cells, in
microseconds. Lower is better.

| Encoding | Samples | Encode bulk | Encode append | Decode iter | `get_range` | Scan mid 10% |
|---|---:|---:|---:|---:|---:|---:|
| Uncompressed | 1,000 | 0.21 | 1.79 | 0.88 | 0.25 | <0.05 |
| Gorilla | 1,000 | 9.96 | 10.6 | 9.44 | 11.6 | 4.85 |
| Chimp | 1,000 | **8.69** | **9.81** | **7.65** | **9.79** | **4.00** |
| Uncompressed | 10,000 | 2.04 | 18.2 | 8.83 | 2.29 | <0.05 |
| Gorilla | 10,000 | 127 | 133 | 139 | 156 | 70.1 |
| Chimp | 10,000 | **102** | **112** | **102** | **119** | **53.1** |

Chimp's time divided by Gorilla's. Each figure is the median of the per-cell ratios
(Chimp and Gorilla on the same workload and timestamp model), so it differs from
dividing the column medians above, and is the fairer comparison: at 10,000 samples
the column medians give 0.80× for bulk encode, but Chimp is slower in 19 of the 36
cells.

| Samples | Encode bulk | Encode append | Decode iter | `get_range` | Scan mid 10% |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 0.95× | 0.98× | 0.76× | 0.80× | 0.77× |
| 10,000 | 1.05× | 1.08× | 0.82× | 0.86× | 0.80× |

Encode depends on the workload. At 10,000 samples, Chimp's append takes 0.88–0.96×
Gorilla's time on counters, constants and discrete sets, and 1.05–1.24× on the
others.

Read this as: either compressed encoding costs far more to encode than a raw
`Vec`, the two encode at similar speeds, and Chimp is the cheaper reader on all
three read paths. Uncompressed times under a microsecond are a few ticks of the
42 ns timer, so ratios against them are not precise.

### Workload detail (4 KiB chunks, regular timestamps)

Samples fitting in one chunk; higher is better.

| Workload | Uncompressed | Gorilla | Chimp | Winner |
|---|---:|---:|---:|---|
| `constant` / `constant_int` | 256 | **16246** | 10831 | Gorilla 1.50× |
| `discrete` | 256 | **3128** | 2665 | Gorilla 1.17× |
| `bursty` | 256 | 626 | **711** | Chimp 1.14× |
| `drift_q2` | 256 | 949 | **1055** | Chimp 1.11× |
| `bursty_q2` | 256 | 986 | **1091** | Chimp 1.11× |
| `counter` | 256 | 2321 | **2527** | Chimp 1.09× |
| `periodic_q2` | 256 | 568 | **608** | Chimp 1.07× |
| `periodic` | 256 | 563 | **596** | Chimp 1.06× |
| `drift` | 256 | 683 | **713** | Chimp 1.04× |
| `noisy_q2` | 256 | 572 | **587** | Chimp 1.03× |
| `noisy` | 256 | **570** | 568 | tie (1.00×) |

Workload shapes are defined in `src/tests/generators/workload.rs`. The `_q2`
variants are the same shapes rounded to 2 decimal places — "the precision most
collection agents report at".

---

## References

- **Gorilla:** Pelkonen, T., et al. "Gorilla: A Fast, Scalable, In-Memory Time
  Series Database." *PVLDB*, 2015.
- **Chimp:** Liakos, P., et al. "Chimp: Efficient Lossless Floating Point
  Compression for Time Series Databases." *PVLDB*, 2022.
- Implementation credits in source: `src/series/chunks/gorilla/` (ported from
  SINTEF/rusty-chunkenc), `src/series/chunks/chimp/` (ported from
  gr.aueb.delorean.chimp).
