//! Codec-only timestamp benchmarks.
//!
//! `encode.rs` and `decode.rs` measure whole chunks, where the value codec dominates and
//! the timestamp column is a rounding error. This one runs [`TimestampCodec`] on its own,
//! over the gap shapes the codecs are designed around, so a change to the bit-packing
//! shows up as itself rather than as noise on a chunk benchmark.

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use std::time::Duration;
use valkey_timeseries::series::chunks::{DeltaForCodec, PcoTimestampCodec, TimestampCodec};
use valkey_timeseries::tests::generators::{
    TimestampModel, create_rng, generate_timestamps_with_model,
};

/// Sample counts: one chunk's worth, and one large enough that per-block costs vanish.
const COUNTS: [usize; 2] = [4_096, 65_536];

const INTERVAL_MILLIS: i64 = 1_000;
const START: i64 = 1_700_000_000_000;
const SEED: u64 = 0x7515_ca11;

/// The gap shapes worth separating: they land on different bit widths.
///
/// `regular` is width 0 everywhere, `jitter` a handful of bits, `irregular` the widest,
/// and `outage` mixes a width-0 majority with the few miniblocks that absorb a gap of an
/// hour - the case per-miniblock framing exists for.
fn shapes() -> Vec<(&'static str, usize, Vec<i64>)> {
    let mut shapes = Vec::new();
    for count in COUNTS {
        for model in TimestampModel::all() {
            let mut rng = create_rng(Some(SEED));
            shapes.push((
                model.id(),
                count,
                generate_timestamps_with_model(*model, count, START, INTERVAL_MILLIS, &mut rng),
            ));
        }
        shapes.push(("outage", count, outages(count)));
    }
    shapes
}

/// A fixed cadence broken by an hour-long gap every 337 samples.
fn outages(count: usize) -> Vec<i64> {
    let mut timestamps = Vec::with_capacity(count);
    let mut timestamp = START;
    for index in 0..count {
        timestamps.push(timestamp);
        timestamp += if index % 337 == 336 {
            3_600_000
        } else {
            INTERVAL_MILLIS
        };
    }
    timestamps
}

fn encode<C: TimestampCodec>(codec: &C, timestamps: &[i64]) -> Vec<u8> {
    let mut encoded = Vec::new();
    codec
        .compress(timestamps, &mut encoded)
        .expect("compress should succeed");
    encoded
}

fn bench_id(codec: &str, shape: &str, count: usize) -> String {
    format!("{codec}/{shape}/{count}")
}

/// Encoded size per shape, reported once: the ratio half of any codec change.
fn report_sizes<C: TimestampCodec>(
    codec_name: &str,
    codec: &C,
    shapes: &[(&'static str, usize, Vec<i64>)],
) {
    eprintln!("\n{codec_name} encoded size");
    eprintln!(
        "{:<12} {:>8} {:>10} {:>10}",
        "shape", "samples", "bytes", "bits/ts"
    );
    for (shape, count, timestamps) in shapes {
        let bytes = encode(codec, timestamps).len();
        eprintln!(
            "{:<12} {:>8} {:>10} {:>10.2}",
            shape,
            count,
            bytes,
            bytes as f64 * 8.0 / *count as f64
        );
    }
    eprintln!();
}

/// Compresses into a fresh `Vec`, as a block rebuild does, so allocation counts.
fn bench_codec_compress<C: TimestampCodec>(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    codec_name: &str,
    codec: &C,
    shapes: &[(&'static str, usize, Vec<i64>)],
) {
    for (shape, count, timestamps) in shapes {
        group.throughput(Throughput::Elements(*count as u64));
        group.bench_function(
            BenchmarkId::from_parameter(bench_id(codec_name, shape, *count)),
            |b| {
                b.iter(|| {
                    let mut encoded = Vec::new();
                    codec
                        .compress(std::hint::black_box(timestamps), &mut encoded)
                        .expect("compress should succeed");
                    encoded
                })
            },
        );
    }
}

fn bench_compress(c: &mut Criterion) {
    let shapes = shapes();
    report_sizes("delta_for", &DeltaForCodec::new(), &shapes);
    report_sizes("pco", &PcoTimestampCodec, &shapes);

    let mut group = c.benchmark_group("timestamp_compress");
    group.measurement_time(Duration::from_secs(5));
    bench_codec_compress(&mut group, "delta_for", &DeltaForCodec::new(), &shapes);
    bench_codec_compress(&mut group, "pco", &PcoTimestampCodec, &shapes);
    group.finish();
}

/// Drains the iterator, which is how range queries and rebuilds read a block.
fn bench_codec_iter<C: TimestampCodec>(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    codec_name: &str,
    codec: &C,
    shapes: &[(&'static str, usize, Vec<i64>)],
) {
    for (shape, count, timestamps) in shapes {
        let encoded = encode(codec, timestamps);
        group.throughput(Throughput::Elements(*count as u64));
        group.bench_function(
            BenchmarkId::from_parameter(bench_id(codec_name, shape, *count)),
            |b| {
                b.iter(|| {
                    codec
                        .iter(std::hint::black_box(&encoded))
                        .expect("iter should succeed")
                        .for_each(|timestamp| {
                            std::hint::black_box(timestamp);
                        })
                })
            },
        );
    }
}

fn bench_iter(c: &mut Criterion) {
    let mut group = c.benchmark_group("timestamp_iter");
    group.measurement_time(Duration::from_secs(5));
    let shapes = shapes();
    bench_codec_iter(&mut group, "delta_for", &DeltaForCodec::new(), &shapes);
    bench_codec_iter(&mut group, "pco", &PcoTimestampCodec, &shapes);
    group.finish();
}

/// Materializes into a pre-allocated slice. No chunk path does this: reads and rebuilds both
/// go through `iter`.
fn bench_codec_decompress<C: TimestampCodec>(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    codec_name: &str,
    codec: &C,
    shapes: &[(&'static str, usize, Vec<i64>)],
) {
    for (shape, count, timestamps) in shapes {
        let encoded = encode(codec, timestamps);
        let mut decoded = vec![0i64; *count];
        group.throughput(Throughput::Elements(*count as u64));
        group.bench_function(
            BenchmarkId::from_parameter(bench_id(codec_name, shape, *count)),
            |b| {
                b.iter(|| {
                    codec
                        .decompress(std::hint::black_box(&encoded), &mut decoded)
                        .expect("decompress should succeed")
                })
            },
        );
    }
}

fn bench_decompress(c: &mut Criterion) {
    let mut group = c.benchmark_group("timestamp_decompress");
    group.measurement_time(Duration::from_secs(5));
    let shapes = shapes();
    bench_codec_decompress(&mut group, "delta_for", &DeltaForCodec::new(), &shapes);
    bench_codec_decompress(&mut group, "pco", &PcoTimestampCodec, &shapes);
    group.finish();
}

criterion_group!(benches, bench_compress, bench_iter, bench_decompress);
criterion_main!(benches);
