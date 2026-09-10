use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use std::time::Duration;
use valkey_timeseries::common::{Sample, Timestamp};
use valkey_timeseries::iterators::{TimestampFilterIterator, create_range_iterator};
use valkey_timeseries::series::chunks::{ChunkEncoding, ChunkOps, TimeSeriesChunk};
use valkey_timeseries::series::request_types::RangeOptions;
use valkey_timeseries::series::{TimeSeries, TimeSeriesOptions, TimestampRange, ValueFilter};

mod support;

use support::{
    CHUNK_SIZE_4K, CHUNK_SIZE_64K, DatasetKey, DatasetRegistry, TimestampModel, ValueWorkload,
    build_chunk, chunk_size_id,
};

/// Workloads trimmed to the scan-relevant set
const SCAN_WORKLOADS: &[ValueWorkload] = &[
    ValueWorkload::Constant,
    ValueWorkload::Drift,
    ValueWorkload::Noisy,
    ValueWorkload::Bursty,
    ValueWorkload::BurstyQuantized,
    ValueWorkload::Discrete,
];

fn encodings() -> [ChunkEncoding; 5] {
    [
        ChunkEncoding::Uncompressed,
        ChunkEncoding::Gorilla,
        ChunkEncoding::Chimp,
        ChunkEncoding::Pco,
        ChunkEncoding::Alp,
    ]
}

/// The two chunk sizes exercised in query_scan benches.
const SCAN_CHUNK_SIZES: [usize; 2] = [CHUNK_SIZE_4K, CHUNK_SIZE_64K];

/// Compute the six (label, start, end) selectivity cases for a chunk.
///
/// Cases per plan:
/// - `full`       : [first_ts, last_ts]
/// - `head_10pct` : first 10 % of the time span
/// - `mid_10pct`  : 10 % window centred at mid-chunk (stresses seek-to-offset)
/// - `tail_10pct` : last 10 % — "recent data" dashboard shape
/// - `point`      : single-timestamp hit at mid-chunk [mid, mid]
/// - `miss`       : range entirely before first_ts (early-out path)
fn selectivity_cases(
    first_ts: Timestamp,
    last_ts: Timestamp,
) -> [(&'static str, Timestamp, Timestamp); 6] {
    let span = last_ts - first_ts;
    let tenth = (span / 10).max(1);
    let mid = first_ts + span / 2;

    [
        ("full", first_ts, last_ts),
        ("head_10pct", first_ts, first_ts + tenth),
        ("mid_10pct", mid - tenth / 2, mid + tenth / 2),
        ("tail_10pct", last_ts - tenth, last_ts),
        ("point", mid, mid),
        // range before first_ts — exercises the early-out path
        ("miss", first_ts - span - 1, first_ts - 1),
    ]
}

/// `scan` group: `range_iter` latency across workloads, encodings,
/// chunk sizes, and selectivity positions.  No throughput annotation —
/// latency is the point.
fn bench_scan(c: &mut Criterion) {
    let registry = DatasetRegistry::new();
    let mut group = c.benchmark_group("scan");
    group.measurement_time(Duration::from_secs(2));

    for &workload in SCAN_WORKLOADS {
        let key = DatasetKey::new(workload, TimestampModel::Regular);
        let dataset = registry.dataset(key);

        for encoding in encodings() {
            for chunk_size in SCAN_CHUNK_SIZES {
                let chunk = build_chunk(encoding, chunk_size, dataset);
                let first_ts = chunk.first_timestamp();
                let last_ts = chunk.last_timestamp();

                for (case, start, end) in selectivity_cases(first_ts, last_ts) {
                    let bench_id = format!(
                        "{}/{}/{}/{}/{}",
                        encoding.name(),
                        workload.id(),
                        TimestampModel::Regular.id(),
                        chunk_size_id(chunk_size),
                        case,
                    );

                    group.bench_function(BenchmarkId::from_parameter(&bench_id), |b| {
                        b.iter(|| {
                            chunk.range_iter(start, end).for_each(|s| {
                                std::hint::black_box((s.timestamp, s.value));
                            });
                        });
                    });
                }
            }
        }
    }

    group.finish();
}

/// `scan_filtered` group: a value filter through the range pipeline commands use, per encoding,
/// `drift` workload only, `mid_10pct` selectivity, at both 4 KiB and 64 KiB chunk sizes.
///
/// Value filter covers ~50 % of drift samples (drift stays in [95, 105];
/// we keep the central [97, 103] band).
fn bench_filtered_scan(c: &mut Criterion) {
    let registry = DatasetRegistry::new();
    let mut group = c.benchmark_group("scan_filtered");
    group.measurement_time(Duration::from_secs(2));

    let key = DatasetKey::new(ValueWorkload::Drift, TimestampModel::Regular);
    let dataset = registry.dataset(key);
    // ~50 % selectivity on drift values (95–105 range → keep 97–103).
    let value_filter = ValueFilter {
        min: 97.0,
        max: 103.0,
    };

    for encoding in encodings() {
        for chunk_size in SCAN_CHUNK_SIZES {
            let chunk = build_chunk(encoding, chunk_size, dataset);
            let first_ts = chunk.first_timestamp();
            let last_ts = chunk.last_timestamp();
            let span = last_ts - first_ts;
            let tenth = (span / 10).max(1);
            let mid = first_ts + span / 2;
            let start = mid - tenth / 2;
            let end = mid + tenth / 2;

            let mut series = TimeSeries::with_options(TimeSeriesOptions {
                chunk_encoding: encoding,
                chunk_size: Some(chunk_size),
                ..Default::default()
            })
            .expect("valid series options");
            for sample in chunk.iter() {
                series.add(sample.timestamp, sample.value, None);
            }
            let options = RangeOptions {
                date_range: TimestampRange::from_timestamps(start, end).expect("valid range"),
                value_filter: Some(value_filter),
                ..Default::default()
            };

            let bench_id = format!(
                "{}/{}/{}/{}",
                encoding.name(),
                ValueWorkload::Drift.id(),
                chunk_size_id(chunk_size),
                "mid_10pct",
            );

            group.bench_function(BenchmarkId::from_parameter(&bench_id), |b| {
                b.iter(|| {
                    create_range_iterator(&series, &options, None, false).for_each(|s| {
                        std::hint::black_box((s.timestamp, s.value));
                    });
                });
            });
        }
    }

    group.finish();
}

/// Samples per cluster in the `range_gap` dataset.
const GAP_CLUSTER_SAMPLES: i64 = 8_000;
/// Where the second cluster starts: ~11.6 days after the first, at a 1 s cadence.
const GAP_RIGHT_START: Timestamp = 1_000_000_000;

/// `range_gap` group: `get_range` on a chunk whose samples sit in two dense clusters with a
/// long gap between them, the shape that defeats a density estimate based on time span.
///
/// - `gap`: a window inside the gap, so the result is empty.
/// - `edge`: a window straddling the start of the second cluster (100 samples).
/// - `cluster`: the whole first cluster plus most of the gap, a large partial read.
/// - `full`: the whole chunk.
///
/// Times only; the allocation bound is pinned by
/// `test_gap_window_range_read_reserves_at_most_the_cap`.
fn bench_range_gap(c: &mut Criterion) {
    let mut group = c.benchmark_group("range_gap");
    group.measurement_time(Duration::from_secs(2));

    let samples: Vec<Sample> = (0..GAP_CLUSTER_SAMPLES)
        .map(|i| (i * 1000, i))
        .chain((0..GAP_CLUSTER_SAMPLES).map(|i| (GAP_RIGHT_START + i * 1000, i)))
        .map(|(timestamp, i)| Sample::new(timestamp, 100.0 + (i % 97) as f64 * 0.25))
        .collect();
    let left_end = (GAP_CLUSTER_SAMPLES - 1) * 1000;
    let cases: [(&str, Timestamp, Timestamp); 4] = [
        ("gap", left_end + 1, GAP_RIGHT_START - 1),
        ("edge", GAP_RIGHT_START - 50_000, GAP_RIGHT_START + 99_000),
        ("cluster", 0, GAP_RIGHT_START - 1),
        ("full", Timestamp::MIN, Timestamp::MAX),
    ];

    for encoding in [ChunkEncoding::Gorilla, ChunkEncoding::Chimp] {
        let mut chunk = TimeSeriesChunk::new(encoding, CHUNK_SIZE_64K);
        chunk.set_data(&samples).expect("gap dataset should encode");

        for (case, start, end) in cases {
            let bench_id = format!("{}/two_clusters/64k/{case}", encoding.name());
            group.bench_function(BenchmarkId::from_parameter(&bench_id), |b| {
                b.iter(|| {
                    std::hint::black_box(
                        chunk
                            .get_range(start, end)
                            .expect("get_range should succeed"),
                    )
                });
            });
        }
    }

    group.finish();
}

/// `scan_next` group: the `scan` cases consumed by a `for` loop, which drives `next()` per
/// sample instead of `fold`. `Vec`'s `collect`/`extend` and every `for` loop in the command
/// path take this shape; `scan` (`for_each`) only measures the fold path.
///
/// Read with care: this bare single-chunk loop is sensitive to whole-program inlining. On
/// uncompressed chunks it measured ~55 % slower after `9ddbe9da0` with identical `next` code,
/// while the same scan through `TimeSeries::range_iter` (`series_scan`) got faster.
fn bench_scan_next(c: &mut Criterion) {
    let registry = DatasetRegistry::new();
    let mut group = c.benchmark_group("scan_next");
    group.measurement_time(Duration::from_secs(2));

    let key = DatasetKey::new(ValueWorkload::Drift, TimestampModel::Regular);
    let dataset = registry.dataset(key);
    for encoding in encodings() {
        for chunk_size in SCAN_CHUNK_SIZES {
            let chunk = build_chunk(encoding, chunk_size, dataset);
            for (case, start, end) in
                selectivity_cases(chunk.first_timestamp(), chunk.last_timestamp())
            {
                if case != "full" && case != "mid_10pct" {
                    continue;
                }
                let bench_id = format!(
                    "{}/{}/{}/{case}",
                    encoding.name(),
                    ValueWorkload::Drift.id(),
                    chunk_size_id(chunk_size),
                );
                group.bench_function(BenchmarkId::from_parameter(&bench_id), |b| {
                    b.iter(|| {
                        for s in chunk.range_iter(start, end) {
                            std::hint::black_box((s.timestamp, s.value));
                        }
                    });
                });
            }
        }
    }

    group.finish();
}

/// Samples per series in `series_scan`.
const SERIES_SCAN_SAMPLES: usize = 20_000;

/// `series_scan` group: a `for` loop over `TimeSeries::range_iter`, the forward scan behind
/// `TS.RANGE`, `TS.READ` and compaction, over a multi-chunk series per encoding and chunk size.
fn bench_series_scan(c: &mut Criterion) {
    let registry = DatasetRegistry::new();
    let mut group = c.benchmark_group("series_scan");
    group.measurement_time(Duration::from_secs(2));

    let key = DatasetKey::new(ValueWorkload::Drift, TimestampModel::Regular);
    let dataset = registry.dataset(key);
    let samples = &dataset[..SERIES_SCAN_SAMPLES.min(dataset.len())];
    let first = samples[0].timestamp;
    let last = samples[samples.len() - 1].timestamp;
    let span = last - first;
    let cases: [(&str, Timestamp, Timestamp); 2] = [
        ("full", first, last),
        (
            "mid_10pct",
            first + span * 45 / 100,
            first + span * 55 / 100,
        ),
    ];

    for encoding in encodings() {
        for chunk_size in SCAN_CHUNK_SIZES {
            let mut series = TimeSeries::with_options(TimeSeriesOptions {
                chunk_encoding: encoding,
                chunk_size: Some(chunk_size),
                ..Default::default()
            })
            .expect("valid series options");
            for s in samples {
                series.add(s.timestamp, s.value, None);
            }

            for (case, start, end) in cases {
                let bench_id = format!(
                    "{}/{}/{}/{case}",
                    encoding.name(),
                    ValueWorkload::Drift.id(),
                    chunk_size_id(chunk_size),
                );
                group.bench_function(BenchmarkId::from_parameter(&bench_id), |b| {
                    b.iter(|| {
                        for s in series.range_iter(start, end) {
                            std::hint::black_box((s.timestamp, s.value));
                        }
                    });
                });
            }
        }
    }

    group.finish();
}

/// `timestamp_filter` group: FILTER_BY_TS lookups near the end of one chunk, so a compressed reader
/// has to get past the prefix. Hits, misses and a mix, because a miss is where decoder state has
/// been lost in the past. 128 is the most a query can name.
fn bench_timestamp_filter(c: &mut Criterion) {
    const LOOKUPS: usize = 128;

    let registry = DatasetRegistry::new();
    let mut group = c.benchmark_group("timestamp_filter");
    group.measurement_time(Duration::from_secs(2));

    let key = DatasetKey::new(ValueWorkload::Drift, TimestampModel::Regular);
    let dataset = registry.dataset(key);

    for encoding in encodings() {
        for chunk_size in SCAN_CHUNK_SIZES {
            let chunk = build_chunk(encoding, chunk_size, dataset);
            let stored: Vec<Timestamp> = chunk.iter().map(|sample| sample.timestamp).collect();
            let mut series = TimeSeries::with_options(TimeSeriesOptions {
                chunk_encoding: encoding,
                chunk_size: Some(chunk_size),
                ..Default::default()
            })
            .unwrap();
            // Written in order, so a chunk this size holds them all.
            for sample in chunk.iter() {
                series.add(sample.timestamp, sample.value, None);
            }

            let tail = &stored[stored.len().saturating_sub(LOOKUPS + 1)..stored.len() - 1];
            let hits: Vec<Timestamp> = tail.to_vec();
            let misses: Vec<Timestamp> = tail.iter().map(|ts| ts + 1).collect();
            let mixed: Vec<Timestamp> = tail
                .iter()
                .enumerate()
                .map(|(i, ts)| if i % 2 == 0 { *ts } else { ts + 1 })
                .collect();

            for (case, timestamps) in [("hits", &hits), ("misses", &misses), ("mixed", &mixed)] {
                let bench_id = format!("{}/{}/{case}", encoding.name(), chunk_size_id(chunk_size));
                group.bench_function(BenchmarkId::from_parameter(&bench_id), |b| {
                    b.iter(|| {
                        TimestampFilterIterator::new(
                            &series,
                            timestamps,
                            Timestamp::MIN,
                            Timestamp::MAX,
                            false,
                        )
                        .for_each(|s| {
                            std::hint::black_box((s.timestamp, s.value));
                        });
                    });
                });
            }
        }
    }

    group.finish();
}

const SEEK_SERIES_SAMPLES: usize = 500_000;

/// `series_seek` group: a one-minute `TS.RANGE`/`TS.REVRANGE` window (`create_range_iterator`, the
/// live reply's reader) at the far end of a long series from where each direction starts, so a
/// reader that steps chunk by chunk to the window instead of seeking pays for every chunk header
/// in between. Uncompressed 4 KiB chunks hold 256 samples, so that series has ~2,000 of them.
fn bench_series_seek(c: &mut Criterion) {
    let mut group = c.benchmark_group("series_seek");
    group.measurement_time(Duration::from_secs(2));

    const STEP: Timestamp = 1_000;
    let last = (SEEK_SERIES_SAMPLES as Timestamp - 1) * STEP;
    let minute = 60 * STEP;
    let cases: [(&str, Timestamp, Timestamp, bool); 4] = [
        ("range_tail", last - minute, last, false),
        ("range_head", 0, minute, false),
        ("revrange_head", 0, minute, true),
        ("revrange_tail", last - minute, last, true),
    ];

    for encoding in [ChunkEncoding::Uncompressed, ChunkEncoding::Gorilla] {
        let mut series = TimeSeries::with_options(TimeSeriesOptions {
            chunk_encoding: encoding,
            chunk_size: Some(CHUNK_SIZE_4K),
            ..Default::default()
        })
        .expect("valid series options");
        for i in 0..SEEK_SERIES_SAMPLES {
            series.add(i as Timestamp * STEP, (i % 97) as f64, None);
        }

        for (case, start, end, is_reverse) in cases {
            let options = RangeOptions::with_range(start, end).expect("valid range");
            let bench_id = format!("{}/{case}", encoding.name());
            group.bench_function(BenchmarkId::from_parameter(&bench_id), |b| {
                b.iter(|| {
                    for s in create_range_iterator(&series, &options, None, is_reverse) {
                        std::hint::black_box((s.timestamp, s.value));
                    }
                });
            });
        }
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_series_seek,
    bench_timestamp_filter,
    bench_scan,
    bench_scan_next,
    bench_series_scan,
    bench_filtered_scan,
    bench_range_gap
);
criterion_main!(benches);
