Provenance: generated at commit `7cf6c3ec0` on 2026-12-14 by `target/release/compression_report`
(rustc 1.96.0, arm64), using a temporary switch in `write_value` that was not committed.
The CSV columns match `tools/compression_report.sh` output.

# ELF layer contribution to Chimp compression

These runs measure what the ELF erasing layer adds to the Chimp codec. Each file comes from the
same report binary in a different mode. In all three files, the Gorilla and uncompressed rows
are identical, so only the Chimp rows differ between them.

| File | Mode |
|---|---|
| `elf-chimp.csv` | The shipped codec: ELF + Chimp. Chimp ratios are within 0.3 % of `benches/baselines/compression_baseline.csv`. |
| `elf-raw-path.csv` | ELF never erases: every distinct value takes the raw case (`10` marker). Repeats keep their 1-bit marker. |
| `plain-chimp.csv` | ELF removed: every value goes straight to the Chimp encoder with no ELF marker. |

## Reproducing

The switch was an environment variable, `CHIMP_ELF_EXPERIMENT`, read once in `compressor.rs`:

- `write_value`, after the repeat check:
  - `raw`: return `self.write_raw::<R>(v_long)`.
  - `plain`: return `self.chimp.add_value_prefixed_r::<R>(&mut self.writer, 0, 0, v_long)`.
- `write_repeat`:
  - `plain`: use `add_repeat_prefixed_r::<R>(&mut self.writer, 0, 0)` (no ELF marker).

The plain-Chimp stream cannot be decoded. The report only counts encoded bytes, so this does
not affect the sizes, but it means these runs contain no encode or decode timings.

## Result

Bytes per sample at a 4K chunk size, including timestamps. Each value is the geometric mean
over the timestamp models.

| Workload | ELF + Chimp | Plain Chimp | Plain / ELF | Gorilla |
|---|---:|---:|---:|---:|
| drift_q2 | 1.012 | 3.867 | 3.82× | 4.299 |
| bursty_q2 | 1.006 | 3.738 | 3.72× | 4.137 |
| periodic_q2 | 2.024 | 6.714 | 3.32× | 7.190 |
| noisy_q2 | 2.747 | 6.951 | 2.53× | 7.135 |
| drift | 6.919 | 6.665 | 0.96× | 7.264 |
| noisy | 8.365 | 8.117 | 0.97× | 8.137 |
| periodic | 7.111 | 6.849 | 0.96× | 7.243 |
| bursty | 5.990 | 5.736 | 0.96× | 6.514 |
| counter | 1.864 | 1.614 | 0.87× | 1.757 |
| discrete | 1.756 | 1.530 | 0.87× | 1.304 |
| constant | 0.502 | 0.377 | 0.75× | 0.251 |
| constant_int | 0.502 | 0.377 | 0.75× | 0.251 |

ELF only pays on the decimal-quantized (`_q2`) workloads, where it is 2.5–3.8× smaller.
Without it, those workloads compress about as well as Gorilla. On every other workload ELF
never erases, but it still writes a 1–2 bit marker per sample. Plain Chimp is 3–25 % smaller
there, and it beats Gorilla on counters. On the non-quantized workloads, the `elf-raw-path.csv`
rows are within 0.2 % of `elf-chimp.csv`, which confirms that ELF erases almost nothing there.

The `_q2` datasets are synthetic values rounded to two decimal places. How common such data
is in real deployments decides what dropping ELF would cost.
