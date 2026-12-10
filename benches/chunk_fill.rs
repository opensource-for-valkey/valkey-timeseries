//! Filling one fresh chunk from a run of in-order samples until it is full: the per-chunk loop
//! of bulk ingest (`bulk_add::fill_chunks`, via `ChunkOps::append_until_full`). The input is
//! longer than a chunk holds, so every fill stops on capacity, as it does mid-batch.
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use std::hint::black_box;
use valkey_timeseries::series::chunks::{ChunkEncoding, ChunkOps, TimeSeriesChunk};

mod support;

use support::{DatasetKey, TimestampModel, ValueWorkload};

fn keys() -> [DatasetKey; 5] {
    [
        DatasetKey::new(ValueWorkload::Constant, TimestampModel::Regular),
        DatasetKey::new(ValueWorkload::Counter, TimestampModel::Regular),
        DatasetKey::new(ValueWorkload::Drift, TimestampModel::Regular),
        DatasetKey::new(ValueWorkload::Noisy, TimestampModel::Regular),
        DatasetKey::new(ValueWorkload::Noisy, TimestampModel::Irregular),
    ]
}

fn bench_chunk_fill(c: &mut Criterion) {
    let mut group = c.benchmark_group("chunk_fill");
    let registry = support::DatasetRegistry::new();

    for key in keys() {
        let dataset = registry.dataset(key);
        for encoding in [
            ChunkEncoding::Uncompressed,
            ChunkEncoding::Gorilla,
            ChunkEncoding::Chimp,
        ] {
            for chunk_size in [support::CHUNK_SIZE_4K, support::CHUNK_SIZE_64K] {
                let fits = support::filled_prefix(dataset, encoding, chunk_size).len();
                let input = &dataset[..(fits + 64).min(dataset.len())];
                let id = format!(
                    "{}/{}/{}",
                    encoding.name(),
                    key.id(),
                    support::chunk_size_id(chunk_size)
                );
                group.throughput(Throughput::Elements(fits as u64));
                group.bench_with_input(BenchmarkId::from_parameter(&id), &input, |b, input| {
                    b.iter_batched(
                        || TimeSeriesChunk::new(encoding, chunk_size),
                        |mut chunk| {
                            let (n, err) = chunk.append_until_full(input);
                            assert!(err.is_none() && n == fits);
                            black_box(chunk)
                        },
                        BatchSize::SmallInput,
                    )
                });
            }
        }
    }
    group.finish();
}

/// The block encodings (PCO, ALP), filled both ways from the same run: through
/// `append_until_full`, which folds the run in over a few whole-block encodes, and one
/// sample at a time, which buffers and rebuilds the block every buffer-full. The second is
/// what a bulk fill cost before block chunks had a path of their own, and is still what
/// `TS.ADD` pays; the gap between the two is what that path is for.
///
/// The run is the whole dataset. A column that compresses hard may not fill a chunk with
/// it, so the throughput is the samples each path stored, not a chunk's capacity.
fn bench_block_chunk_fill(c: &mut Criterion) {
    let mut group = c.benchmark_group("block_chunk_fill");
    // One sample at a time is quadratic in the chunk, so the slow cases run for seconds.
    group.sample_size(10);
    let registry = support::DatasetRegistry::new();

    for key in keys() {
        let dataset = registry.dataset(key);
        for encoding in [ChunkEncoding::Pco, ChunkEncoding::Alp] {
            for chunk_size in [support::CHUNK_SIZE_4K, support::CHUNK_SIZE_64K] {
                let stored = |fill: fn(&mut TimeSeriesChunk, &[_]) -> usize| {
                    fill(&mut TimeSeriesChunk::new(encoding, chunk_size), dataset)
                };
                for (path, fill) in [
                    ("bulk", fill_bulk as fn(&mut TimeSeriesChunk, &[_]) -> usize),
                    ("single", fill_single),
                ] {
                    let id = format!(
                        "{path}/{}/{}/{}",
                        encoding.name(),
                        key.id(),
                        support::chunk_size_id(chunk_size)
                    );
                    group.throughput(Throughput::Elements(stored(fill) as u64));
                    group.bench_with_input(
                        BenchmarkId::from_parameter(&id),
                        &dataset,
                        |b, input| {
                            b.iter_batched(
                                || TimeSeriesChunk::new(encoding, chunk_size),
                                |mut chunk| {
                                    black_box(fill(&mut chunk, input));
                                    black_box(chunk)
                                },
                                BatchSize::SmallInput,
                            )
                        },
                    );
                }
            }
        }
    }
    group.finish();
}

fn fill_bulk(chunk: &mut TimeSeriesChunk, samples: &[valkey_timeseries::common::Sample]) -> usize {
    let (stored, error) = chunk.append_until_full(samples);
    assert!(error.is_none());
    stored
}

fn fill_single(
    chunk: &mut TimeSeriesChunk,
    samples: &[valkey_timeseries::common::Sample],
) -> usize {
    for (index, sample) in samples.iter().enumerate() {
        if chunk.is_full() {
            return index;
        }
        chunk.add_sample(sample).expect("an in-order append");
    }
    samples.len()
}

criterion_group!(benches, bench_chunk_fill, bench_block_chunk_fill);
criterion_main!(benches);
