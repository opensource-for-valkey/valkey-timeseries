use std::collections::HashMap;
use std::env;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use get_size2::GetSize;
use valkey_timeseries::series::chunks::{ChunkEncoding, ChunkOps};
use valkey_timeseries::tests::chunk_utils::{
    CHUNK_SIZE_1K, CHUNK_SIZE_4K, CHUNK_SIZE_64K, WriteMode, build_chunk_until_full_with,
    chunk_size_id, encoded_size, filled_prefix_len_with, parse_chunk_size,
};
use valkey_timeseries::tests::generators::{
    ArrivalOrder, DATASET_SAMPLES, DatasetKey, DatasetRegistry, TimestampModel, ValueWorkload,
    dataset_matrix_keys,
};

// -------- Report structures --------

/// Marks a figure the generator truncated: the dataset ran out before the chunk
/// reported full, so the encoding would really hold more.
const DATASET_LIMITED_MARK: &str = "\u{2020}";

#[derive(Debug, Clone)]
struct RowKey {
    encoding: ChunkEncoding,
    dataset: DatasetKey,
    chunk_size: usize,
}

impl RowKey {
    fn id(&self) -> String {
        format!(
            "{}/{}/{}/{}",
            self.encoding.name(),
            self.dataset.workload.id(),
            // Arrival order rides in this column; see `DatasetKey::cadence_id`.
            self.dataset.cadence_id(),
            chunk_size_id(self.chunk_size)
        )
    }

    fn workload(&self) -> ValueWorkload {
        self.dataset.workload
    }
}

#[derive(Debug, Clone, Default)]
struct RowVals {
    len: usize,
    data_size: usize,
    /// Heap footprint of the chunk as it stands when it fills: what the one live tail
    /// chunk of a series holds, reserved-but-unused capacity included.
    size: usize,
    /// Heap footprint after the chunk is sealed the way the series seals a chunk that
    /// stops being the append target (`seal_chunk` → `optimize`): pending writes folded
    /// in and every buffer shrunk to what it holds. This is what every chunk but the tail
    /// costs, so it is the figure to quote for a series' memory; `size` less this is the
    /// transient the live chunk carries.
    sealed_size: usize,
    bytes_per_sample: f64,
    /// The dataset ran out before the chunk reported full, so `len` and
    /// `bytes_per_sample` understate what this encoding really holds at this
    /// budget. Highly compressible workloads hit this first.
    dataset_limited: bool,
}

impl RowVals {
    fn ratio(&self) -> f64 {
        if self.data_size == 0 {
            return f64::INFINITY;
        }
        (self.len as f64 * 16.0) / self.data_size as f64
    }
}

/// The chunk sizes measured for a dataset key.
///
/// By default only the wide-spread workloads get the full sweep, keeping the
/// baseline matrix small; `--chunk-sizes` overrides that and measures every
/// dataset at every listed size.
fn encode_matrix_chunk_sizes(key: &DatasetKey, override_sizes: Option<&[usize]>) -> Vec<usize> {
    if let Some(sizes) = override_sizes {
        return sizes.to_vec();
    }
    match key.workload {
        ValueWorkload::Drift | ValueWorkload::Noisy => {
            vec![CHUNK_SIZE_1K, CHUNK_SIZE_4K, CHUNK_SIZE_64K]
        }
        _ => vec![CHUNK_SIZE_4K],
    }
}

fn encodings() -> [ChunkEncoding; 5] {
    [
        ChunkEncoding::Uncompressed,
        ChunkEncoding::Gorilla,
        ChunkEncoding::Chimp,
        ChunkEncoding::Pco,
        ChunkEncoding::Alp,
    ]
}

// -------- Baseline checking --------

fn load_baseline(path: &Path) -> HashMap<String, f64> {
    let mut map = HashMap::new();
    if !path.exists() {
        return map;
    }
    let Ok(text) = fs::read_to_string(path) else {
        return map;
    };
    let mut lines = text.lines();
    // The column is found by name so that a column added elsewhere in the row, as
    // `sealed_size` was, does not shift the ratio out from under an older baseline.
    let Some(ratio_col) = lines
        .next()
        .and_then(|header| header.split(',').position(|name| name == "ratio"))
    else {
        return map;
    };
    for line in lines {
        let cols: Vec<&str> = line.split(',').collect();
        if cols.len() <= ratio_col.max(3) {
            continue;
        }
        let id = format!("{}/{}/{}/{}", cols[0], cols[1], cols[2], cols[3]);
        if let Ok(r) = cols[ratio_col].parse::<f64>() {
            map.insert(id, r);
        }
    }
    map
}

// -------- Output writers --------

fn ensure_dir(p: &Path) -> std::io::Result<()> {
    if let Some(parent) = p.parent() {
        fs::create_dir_all(parent)?;
    }
    Ok(())
}

fn write_csv(
    path: &Path,
    rows: &[(RowKey, RowVals)],
    capacity4k: &HashMap<(String, ValueWorkload, ArrivalOrder), usize>,
) -> std::io::Result<()> {
    ensure_dir(path)?;
    let file = File::create(path)?;
    let mut w = BufWriter::new(file);
    writeln!(
        w,
        "encoding,workload,ts_model,chunk_size,len,data_size,size,sealed_size,bytes_per_sample,ratio,capacity_4k,dataset_limited"
    )?;
    for (k, v) in rows {
        let cap_key = (
            k.encoding.name().to_string(),
            k.workload(),
            k.dataset.arrival,
        );
        let cap = capacity4k.get(&cap_key).cloned().unwrap_or_default();
        writeln!(
            w,
            "{},{},{},{},{},{},{},{},{:.6},{:.6},{},{}",
            k.encoding.name(),
            k.workload().id(),
            k.dataset.cadence_id(),
            chunk_size_id(k.chunk_size),
            v.len,
            v.data_size,
            v.size,
            v.sealed_size,
            v.bytes_per_sample,
            v.ratio(),
            cap,
            v.dataset_limited
        )?;
    }
    Ok(())
}

fn write_markdown(path: &Path, rows: &[(RowKey, RowVals)]) -> std::io::Result<()> {
    ensure_dir(path)?;
    let file = File::create(path)?;
    let mut w = BufWriter::new(file);
    writeln!(
        w,
        "| encoding | workload | ts_model | chunk | samples/chunk | data_size | size | sealed | bytes/sample | ratio |"
    )?;
    writeln!(w, "|---|---|---|---|---:|---:|---:|---:|---:|---:|")?;
    for (k, v) in rows {
        writeln!(
            w,
            "| {} | {} | {} | {} | {}{} | {} | {} | {} | {:.6} | {:.6} |",
            k.encoding.name(),
            k.workload().id(),
            k.dataset.cadence_id(),
            chunk_size_id(k.chunk_size),
            v.len,
            if v.dataset_limited {
                DATASET_LIMITED_MARK
            } else {
                ""
            },
            v.data_size,
            v.size,
            v.sealed_size,
            v.bytes_per_sample,
            v.ratio(),
        )?;
    }
    writeln!(w)?;
    writeln!(
        w,
        "{DATASET_LIMITED_MARK} the dataset ran out before the chunk filled."
    )?;
    writeln!(
        w,
        "`size` is the heap footprint of the chunk as it filled - the live tail chunk's \
         state; `sealed` is the footprint after the seal a series applies once a chunk stops \
         being the append target, which is what every other chunk costs."
    )?;
    Ok(())
}

// -------- Pivoted output (rows: workload/ts_model, columns: encoding) --------

/// The metric a pivot cell holds.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum PivotMetric {
    Ratio,
    BytesPerSample,
    Capacity,
}

impl PivotMetric {
    fn parse(s: &str) -> Option<Self> {
        match s {
            "ratio" => Some(Self::Ratio),
            "bytes-per-sample" | "bps" => Some(Self::BytesPerSample),
            "capacity" | "len" | "samples-per-chunk" | "spc" => Some(Self::Capacity),
            _ => None,
        }
    }

    fn id(self) -> &'static str {
        match self {
            Self::Ratio => "ratio",
            Self::BytesPerSample => "bytes-per-sample",
            Self::Capacity => "samples-per-chunk",
        }
    }

    fn title(self) -> &'static str {
        match self {
            Self::Ratio => "Compression ratio (16 bytes/sample ÷ actual; higher is better)",
            Self::BytesPerSample => "Bytes per sample (lower is better)",
            Self::Capacity => "Samples held per chunk (higher is better)",
        }
    }

    fn value(self, v: &RowVals) -> f64 {
        match self {
            Self::Ratio => v.ratio(),
            Self::BytesPerSample => v.bytes_per_sample,
            Self::Capacity => v.len as f64,
        }
    }

    /// Whether a larger value is the better result — drives which cell is bolded.
    fn higher_is_better(self) -> bool {
        !matches!(self, Self::BytesPerSample)
    }

    fn format(self, value: f64) -> String {
        match self {
            Self::Capacity => format!("{}", value as usize),
            _ => format!("{value:.2}"),
        }
    }
}

/// Ordering index of a workload / timestamp model, so pivot rows come out in
/// declaration order rather than alphabetically.
fn workload_index(workload: ValueWorkload) -> usize {
    ValueWorkload::workloads()
        .iter()
        .position(|w| *w == workload)
        .unwrap_or(usize::MAX)
}

fn timestamp_model_index(model: TimestampModel) -> usize {
    TimestampModel::all()
        .iter()
        .position(|m| *m == model)
        .unwrap_or(usize::MAX)
}

/// A pivot row: one dataset key plus one cell per encoding (in `encodings()`
/// order), `None` where that combination was not measured.
type PivotRow = (DatasetKey, Vec<Option<RowVals>>);

/// One table per chunk size; within a table one row per workload/timestamp
/// model and one column per encoding.
fn pivot_tables(rows: &[(RowKey, RowVals)]) -> Vec<(usize, Vec<PivotRow>)> {
    let mut chunk_sizes: Vec<usize> = rows.iter().map(|(k, _)| k.chunk_size).collect();
    chunk_sizes.sort_unstable();
    chunk_sizes.dedup();

    chunk_sizes
        .into_iter()
        .map(|chunk_size| {
            let mut keys: Vec<DatasetKey> = rows
                .iter()
                .filter(|(k, _)| k.chunk_size == chunk_size)
                .map(|(k, _)| k.dataset)
                .collect();
            keys.sort_by_key(|k| {
                (
                    workload_index(k.workload),
                    timestamp_model_index(k.timestamp_model),
                    k.arrival.id(),
                )
            });
            keys.dedup();

            let table = keys
                .into_iter()
                .map(|key| {
                    let cells = encodings()
                        .iter()
                        .map(|encoding| {
                            rows.iter()
                                .find(|(k, _)| {
                                    k.chunk_size == chunk_size
                                        && k.dataset == key
                                        && k.encoding == *encoding
                                })
                                .map(|(_, v)| v.clone())
                        })
                        .collect();
                    (key, cells)
                })
                .collect();
            (chunk_size, table)
        })
        .collect()
}

/// Index of the best cell in a row, ignoring the `uncompressed` baseline column.
fn best_cell(metric: PivotMetric, cells: &[Option<RowVals>]) -> Option<usize> {
    cells
        .iter()
        .enumerate()
        .filter(|(idx, cell)| cell.is_some() && encodings()[*idx] != ChunkEncoding::Uncompressed)
        .max_by(|(_, a), (_, b)| {
            let a = metric.value(a.as_ref().unwrap());
            let b = metric.value(b.as_ref().unwrap());
            if metric.higher_is_better() {
                a.total_cmp(&b)
            } else {
                b.total_cmp(&a)
            }
        })
        .map(|(idx, _)| idx)
}

fn write_pivot_markdown(
    path: &Path,
    rows: &[(RowKey, RowVals)],
    metric: PivotMetric,
) -> std::io::Result<()> {
    ensure_dir(path)?;
    let file = File::create(path)?;
    let mut w = BufWriter::new(file);

    writeln!(w, "# {}", metric.title())?;
    writeln!(w)?;
    writeln!(
        w,
        "Best encoding per row is **bold**; `uncompressed` is the baseline and is excluded from that comparison."
    )?;

    for (chunk_size, table) in pivot_tables(rows) {
        writeln!(w)?;
        writeln!(w, "## chunk size {}", chunk_size_id(chunk_size))?;
        writeln!(w)?;

        let mut header = String::from("| workload | ts_model |");
        let mut sep = String::from("|---|---|");
        for encoding in encodings() {
            header.push_str(&format!(" {} |", encoding.name()));
            sep.push_str("---:|");
        }
        writeln!(w, "{header}")?;
        writeln!(w, "{sep}")?;

        for (key, cells) in table {
            let best = best_cell(metric, &cells);
            let mut line = format!("| {} | {} |", key.workload.id(), key.cadence_id());
            for (idx, cell) in cells.iter().enumerate() {
                match cell {
                    Some(v) => {
                        let text = metric.format(metric.value(v));
                        if Some(idx) == best {
                            line.push_str(&format!(" **{text}** |"));
                        } else {
                            line.push_str(&format!(" {text} |"));
                        }
                    }
                    None => line.push_str(" — |"),
                }
            }
            writeln!(w, "{line}")?;
        }
    }

    Ok(())
}

fn write_pivot_csv(
    path: &Path,
    rows: &[(RowKey, RowVals)],
    metric: PivotMetric,
) -> std::io::Result<()> {
    ensure_dir(path)?;
    let file = File::create(path)?;
    let mut w = BufWriter::new(file);

    let mut header = String::from("metric,chunk_size,workload,ts_model");
    for encoding in encodings() {
        header.push(',');
        header.push_str(encoding.name());
    }
    writeln!(w, "{header}")?;

    for (chunk_size, table) in pivot_tables(rows) {
        for (key, cells) in table {
            let mut line = format!(
                "{},{},{},{}",
                metric.id(),
                chunk_size_id(chunk_size),
                key.workload.id(),
                key.cadence_id()
            );
            for cell in &cells {
                line.push(',');
                if let Some(v) = cell {
                    line.push_str(&format!("{:.6}", metric.value(v)));
                }
            }
            writeln!(w, "{line}")?;
        }
    }

    Ok(())
}

// -------- Summary (rows: encoding x chunk size, aggregated over datasets) --------

/// One aggregated row: an encoding at one chunk budget, summarised over every
/// dataset measured at that budget.
#[derive(Debug, Clone)]
struct SummaryRow {
    encoding: ChunkEncoding,
    chunk_size: usize,
    /// Median over the datasets, which is what a mixed corpus actually sees.
    /// The mean is useless here: a single constant workload compresses three
    /// orders of magnitude harder than the rest and swamps it.
    bytes_per_sample: f64,
    ratio: f64,
    samples: f64,
    ratio_min: f64,
    ratio_max: f64,
    /// Datasets that filled the chunk, and so contributed to the medians.
    datasets: usize,
    /// Datasets excluded because the generator ran out first.
    excluded: usize,
}

/// Median of an unsorted sample, averaging the two middle values on even counts.
fn median(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len().is_multiple_of(2) {
        (values[mid - 1] + values[mid]) / 2.0
    } else {
        values[mid]
    }
}

/// Aggregate the measured rows into one row per (encoding, chunk size).
///
/// Dataset-limited rows are dropped rather than averaged in: their chunk never
/// filled, so they measure the generator's length, not the encoding.
fn summarize(rows: &[(RowKey, RowVals)]) -> Vec<SummaryRow> {
    let mut chunk_sizes: Vec<usize> = rows.iter().map(|(k, _)| k.chunk_size).collect();
    chunk_sizes.sort_unstable();
    chunk_sizes.dedup();

    let mut out = Vec::new();
    for encoding in encodings() {
        for &chunk_size in &chunk_sizes {
            let matching: Vec<&RowVals> = rows
                .iter()
                .filter(|(k, _)| k.encoding == encoding && k.chunk_size == chunk_size)
                .map(|(_, v)| v)
                .collect();
            if matching.is_empty() {
                continue;
            }
            let usable: Vec<&&RowVals> = matching.iter().filter(|v| !v.dataset_limited).collect();
            if usable.is_empty() {
                continue;
            }
            let mut bps: Vec<f64> = usable.iter().map(|v| v.bytes_per_sample).collect();
            let mut ratios: Vec<f64> = usable.iter().map(|v| v.ratio()).collect();
            let mut samples: Vec<f64> = usable.iter().map(|v| v.len as f64).collect();
            out.push(SummaryRow {
                encoding,
                chunk_size,
                bytes_per_sample: median(&mut bps),
                ratio: median(&mut ratios),
                samples: median(&mut samples),
                ratio_min: ratios.iter().copied().fold(f64::INFINITY, f64::min),
                ratio_max: ratios.iter().copied().fold(f64::NEG_INFINITY, f64::max),
                datasets: usable.len(),
                excluded: matching.len() - usable.len(),
            });
        }
    }
    out
}

fn summary_table(rows: &[SummaryRow]) -> String {
    let mut out = String::new();
    out.push_str(
        "| encoding | chunk | bytes/sample | ratio | samples/chunk | ratio range | datasets |\n",
    );
    out.push_str("|---|---|---:|---:|---:|---:|---:|\n");
    for r in rows {
        let excluded = if r.excluded > 0 {
            format!(" ({} {})", r.excluded, DATASET_LIMITED_MARK)
        } else {
            String::new()
        };
        out.push_str(&format!(
            "| {} | {} | {:.2} | {:.2} | {:.0} | {:.2}–{:.2} | {}{} |\n",
            r.encoding.name(),
            chunk_size_id(r.chunk_size),
            r.bytes_per_sample,
            r.ratio,
            r.samples,
            r.ratio_min,
            r.ratio_max,
            r.datasets,
            excluded,
        ));
    }
    out
}

fn write_summary_markdown(path: &Path, rows: &[SummaryRow]) -> std::io::Result<()> {
    ensure_dir(path)?;
    let file = File::create(path)?;
    let mut w = BufWriter::new(file);
    writeln!(w, "# Compression summary")?;
    writeln!(w)?;
    writeln!(
        w,
        "Median over the datasets measured at each chunk budget. A sample is 16 bytes \
         uncompressed, so ratio is `16 / bytes-per-sample` and samples/chunk tracks \
         `chunk_size / bytes-per-sample`."
    )?;
    writeln!(w)?;
    write!(w, "{}", summary_table(rows))?;
    writeln!(w)?;
    writeln!(
        w,
        "{DATASET_LIMITED_MARK} datasets excluded from the medians because the generator ran out \
         before the chunk filled — those encodings hold more than the run could show."
    )?;
    Ok(())
}

fn write_summary_csv(path: &Path, rows: &[SummaryRow]) -> std::io::Result<()> {
    ensure_dir(path)?;
    let file = File::create(path)?;
    let mut w = BufWriter::new(file);
    writeln!(
        w,
        "encoding,chunk_size,bytes_per_sample,ratio,samples_per_chunk,ratio_min,ratio_max,datasets,dataset_limited"
    )?;
    for r in rows {
        writeln!(
            w,
            "{},{},{:.6},{:.6},{:.1},{:.6},{:.6},{},{}",
            r.encoding.name(),
            chunk_size_id(r.chunk_size),
            r.bytes_per_sample,
            r.ratio,
            r.samples,
            r.ratio_min,
            r.ratio_max,
            r.datasets,
            r.excluded,
        )?;
    }
    Ok(())
}

// -------- Main --------

fn main() {
    // Flags: --check (exit non-zero on regression beyond tolerance), --baseline <path>,
    // --by-workload [metric] (extra pivot report: rows workload/ts_model, columns encoding)
    let mut check = false;
    let mut baseline_path: Option<PathBuf> = None;
    let mut pivot_metric: Option<PivotMetric> = None;
    let mut chunk_sizes: Option<Vec<usize>> = None;
    let mut summary = false;
    let mut args = env::args().skip(1).peekable();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--check" => check = true,
            "--summary" => summary = true,
            "--baseline" => baseline_path = args.next().map(PathBuf::from),
            "--chunk-sizes" => {
                let Some(list) = args.next() else {
                    eprintln!("--chunk-sizes requires a comma-separated list, e.g. 1k,4k,8k,16k");
                    std::process::exit(1);
                };
                let parsed: Option<Vec<usize>> = list.split(',').map(parse_chunk_size).collect();
                let Some(parsed) = parsed.filter(|sizes| !sizes.is_empty()) else {
                    eprintln!("Unparseable --chunk-sizes list '{list}'");
                    std::process::exit(1);
                };
                chunk_sizes = Some(parsed);
            }
            "--by-workload" => {
                // Optional metric argument; defaults to the compression ratio.
                let metric = match args.peek().map(String::as_str) {
                    Some(next) if !next.starts_with("--") => {
                        let parsed = PivotMetric::parse(next);
                        if parsed.is_none() {
                            eprintln!(
                                "Unknown --by-workload metric '{next}' (expected ratio, bytes-per-sample, or samples-per-chunk)"
                            );
                            std::process::exit(1);
                        }
                        args.next();
                        parsed
                    }
                    _ => Some(PivotMetric::Ratio),
                };
                pivot_metric = metric;
            }
            _ => {}
        }
    }

    let baseline_path = baseline_path
        .unwrap_or_else(|| PathBuf::from("benches/baselines/compression_baseline.csv"));
    let baseline = load_baseline(&baseline_path);

    // Build datasets once
    let datasets = DatasetRegistry::with_samples(DATASET_SAMPLES);

    // Capacity@4k per (encoding, workload)
    let mut capacity4k: HashMap<(String, ValueWorkload, ArrivalOrder), usize> = HashMap::new();

    // Collect rows
    let mut rows: Vec<(RowKey, RowVals)> = Vec::new();

    for key in dataset_matrix_keys() {
        let data = datasets.dataset(key);
        // Out-of-order samples cannot be appended: the streaming encoders reject
        // a backwards timestamp rather than re-encoding around it, so the whole
        // matrix row is written through `upsert_sample` instead. Every encoding
        // sees the same path, so the comparison stays like-for-like.
        let mode = if key.arrival.is_sorted() {
            WriteMode::Append
        } else {
            WriteMode::Upsert
        };
        for encoding in encodings() {
            // capacity at 4k (only compute once per (enc, workload, arrival) triple)
            let cap_key = (encoding.name().to_string(), key.workload, key.arrival);
            capacity4k
                .entry(cap_key)
                .or_insert_with(|| filled_prefix_len_with(data, encoding, CHUNK_SIZE_4K, mode));

            for chunk_size in encode_matrix_chunk_sizes(&key, chunk_sizes.as_deref()) {
                // Reuse the chunk constructed during the prefix search instead of rebuilding it
                let (chunk, _needed) =
                    build_chunk_until_full_with(encoding, chunk_size, data, mode);

                let len = chunk.len();
                // Bytes the encoder actually wrote. `chunk.size()` is not
                // comparable across encodings — see `encoded_size`.
                let data_size = encoded_size(&chunk);
                // Total heap footprint, including unused buffer capacity.
                let footprint = chunk.get_size();
                // And the footprint once sealed, which is how the series leaves every chunk
                // but its tail. Measured on a clone so `len`, `data_size` and `is_full`
                // above describe the chunk as it filled.
                let sealed_size = {
                    let mut sealed = chunk.clone();
                    sealed
                        .optimize()
                        .expect("sealing a benchmark chunk should not fail");
                    sealed.get_size()
                };
                let bps = if len > 0 {
                    data_size as f64 / len as f64
                } else {
                    0.0
                };
                let vals = RowVals {
                    len,
                    data_size,
                    size: footprint,
                    sealed_size,
                    bytes_per_sample: bps,
                    // The loop above stops on `is_full()` or on running out of
                    // samples; only the latter leaves the chunk short.
                    dataset_limited: !chunk.is_full(),
                };
                let key_row = RowKey {
                    encoding,
                    dataset: key,
                    chunk_size,
                };
                rows.push((key_row, vals));
            }
        }
    }

    // Sort rows by id for stable output
    rows.sort_by_key(|row| row.0.id());

    // Write outputs
    let out_csv = PathBuf::from("target/bench-reports/compression.csv");
    let out_md = PathBuf::from("target/bench-reports/compression.md");
    if let Err(e) = write_csv(&out_csv, &rows, &capacity4k) {
        eprintln!("Failed to write CSV: {e}");
    }
    if let Err(e) = write_markdown(&out_md, &rows) {
        eprintln!("Failed to write Markdown: {e}");
    }

    let summary_paths = summary.then(|| {
        let summary_rows = summarize(&rows);
        let out_csv = PathBuf::from("target/bench-reports/compression_summary.csv");
        let out_md = PathBuf::from("target/bench-reports/compression_summary.md");
        if let Err(e) = write_summary_csv(&out_csv, &summary_rows) {
            eprintln!("Failed to write summary CSV: {e}");
        }
        if let Err(e) = write_summary_markdown(&out_md, &summary_rows) {
            eprintln!("Failed to write summary Markdown: {e}");
        }
        // Small enough to read in the terminal, and it is the table people want.
        print!("\n{}", summary_table(&summary_rows));
        println!();
        (out_csv, out_md)
    });

    let pivot_paths = pivot_metric.map(|metric| {
        let out_csv = PathBuf::from(format!(
            "target/bench-reports/compression_by_workload_{}.csv",
            metric.id()
        ));
        let out_md = PathBuf::from(format!(
            "target/bench-reports/compression_by_workload_{}.md",
            metric.id()
        ));
        if let Err(e) = write_pivot_csv(&out_csv, &rows, metric) {
            eprintln!("Failed to write pivot CSV: {e}");
        }
        if let Err(e) = write_pivot_markdown(&out_md, &rows, metric) {
            eprintln!("Failed to write pivot Markdown: {e}");
        }
        (out_csv, out_md)
    });

    // Check against baseline if requested
    if check && !baseline.is_empty() {
        let mut failed = false;
        let tol = 0.05; // 5% relative drop tolerable? No: fail if drop > 5%
        for (k, v) in &rows {
            let id = k.id();
            if let Some(&base_ratio) = baseline.get(&id) {
                let ratio = v.ratio();
                // Fail if ratio < base_ratio * (1 - tol)
                if ratio + f64::EPSILON < base_ratio * (1.0 - tol) {
                    eprintln!(
                        "Regression: {} ratio {:.6} < baseline {:.6} (>{:.0}% drop)",
                        id,
                        ratio,
                        base_ratio,
                        tol * 100.0
                    );
                    failed = true;
                }
            }
        }
        if failed {
            std::process::exit(1);
        }
    } else if check && baseline.is_empty() {
        eprintln!(
            "--check requested but baseline file not found: {}",
            baseline_path.display()
        );
        std::process::exit(2);
    }

    println!(
        "Compression report written to {} and {} (rows: {})",
        out_csv.display(),
        out_md.display(),
        rows.len()
    );
    if let Some((summary_csv, summary_md)) = summary_paths {
        println!(
            "Summary written to {} and {}",
            summary_csv.display(),
            summary_md.display()
        );
    }
    if let Some((pivot_csv, pivot_md)) = pivot_paths {
        println!(
            "By-workload report written to {} and {}",
            pivot_csv.display(),
            pivot_md.display()
        );
    }
}
