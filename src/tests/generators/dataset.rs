//! Deterministic dataset matrix shared by unit tests, criterion benchmarks and
//! the `compression_report` tool.

use crate::common::Sample;
use crate::tests::generators::rand::{DataGenerator, ValueWorkload};
use crate::tests::generators::workload::{ArrivalOrder, TimestampModel, apply_arrival_order};
use rand::SeedableRng;
use rand::prelude::StdRng;
use std::collections::HashMap;

/// Sample count used by the benchmark/report dataset matrix.
pub const DATASET_SAMPLES: usize = 64 * 1024;

/// Base seed for the dataset matrix; each dataset derives its own seed from it.
pub const DEFAULT_SEED: u64 = 0x7EA1_DA7A_5EED;

/// A value shape paired with a timestamp spacing model and an arrival order.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub struct DatasetKey {
    pub workload: ValueWorkload,
    pub timestamp_model: TimestampModel,
    pub arrival: ArrivalOrder,
}

impl DatasetKey {
    /// A key for samples that arrive in timestamp order.
    pub const fn new(workload: ValueWorkload, timestamp_model: TimestampModel) -> Self {
        Self::with_arrival(workload, timestamp_model, ArrivalOrder::InOrder)
    }

    pub const fn with_arrival(
        workload: ValueWorkload,
        timestamp_model: TimestampModel,
        arrival: ArrivalOrder,
    ) -> Self {
        Self {
            workload,
            timestamp_model,
            arrival,
        }
    }

    /// The key's identity, and through [`dataset_seed`] its seed.
    ///
    /// An in-order key spells itself exactly as it did before arrival order
    /// existed. That is deliberate and load-bearing: the id is what the seed is
    /// derived from, so any other spelling would reseed every dataset in the
    /// matrix and invalidate every row of the compression baseline for a change
    /// that only *added* rows.
    pub fn id(self) -> String {
        match self.arrival {
            ArrivalOrder::InOrder => {
                format!("{}/{}", self.workload.id(), self.timestamp_model.id())
            }
            other => format!(
                "{}/{}/{}",
                self.workload.id(),
                self.timestamp_model.id(),
                other.id()
            ),
        }
    }

    /// How the cadence column of a report names this key.
    ///
    /// Arrival order rides in the existing `ts_model` column rather than a new
    /// one, so a baseline written before this axis existed still parses and its
    /// rows still match: the report's row ids are positional over the first
    /// four columns.
    pub fn cadence_id(self) -> String {
        match self.arrival {
            ArrivalOrder::InOrder => self.timestamp_model.id().to_string(),
            ArrivalOrder::Delayed => format!("{}_ooo", self.timestamp_model.id()),
        }
    }
}

/// The standard dataset matrix: every workload at a regular cadence, plus the
/// two "interesting" workloads under jittered and irregular spacing.
///
/// In-order only. The encode benchmarks fill from these keys with plain
/// appends, which the streaming encoders require, so out-of-order keys live in
/// [`out_of_order_dataset_keys`] and reach only the reports that write through
/// `upsert_sample`.
pub fn benchmark_dataset_keys() -> Vec<DatasetKey> {
    let mut keys = Vec::with_capacity(ValueWorkload::workloads().len() + 4);
    for workload in ValueWorkload::workloads() {
        keys.push(DatasetKey::new(*workload, TimestampModel::Regular));
    }
    for workload in [ValueWorkload::Drift, ValueWorkload::Noisy] {
        keys.push(DatasetKey::new(workload, TimestampModel::Jitter));
        keys.push(DatasetKey::new(workload, TimestampModel::Irregular));
    }
    keys
}

/// The out-of-order arm of the matrix.
///
/// Deliberately small. Every key here is a second measurement of a shape the
/// matrix already carries, and its only job is to price arrival order, so it
/// buys nothing to repeat across shapes that would price it identically.
///
/// `Drift` is here because it is one of the two shapes measured at all three
/// chunk budgets, and budget is exactly what this axis interacts with: which of
/// a block chunk's two buffer bounds binds decides how long an out-of-order
/// write stays uncompressed. `Counter` is here because a monotonic counter is
/// the shape most likely to meet real late arrivals, and it is measured at the
/// shipped 4 KiB budget alone.
pub fn out_of_order_dataset_keys() -> Vec<DatasetKey> {
    [ValueWorkload::Drift, ValueWorkload::Counter]
        .into_iter()
        .map(|workload| {
            DatasetKey::with_arrival(workload, TimestampModel::Regular, ArrivalOrder::Delayed)
        })
        .collect()
}

/// Every key the dataset registry holds: the benchmark matrix and the
/// out-of-order arm.
pub fn dataset_matrix_keys() -> Vec<DatasetKey> {
    let mut keys = benchmark_dataset_keys();
    keys.extend(out_of_order_dataset_keys());
    keys
}

/// FNV-1a over a key id. Spelled out rather than using `DefaultHasher`, whose
/// output is explicitly not stable across Rust releases — these seeds have to
/// reproduce byte-for-byte on any toolchain.
fn seed_from_id(id: &str) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

    let mut hash = FNV_OFFSET;
    for byte in id.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    DEFAULT_SEED ^ hash
}

/// Seed for a dataset's samples, derived from its key rather than its position
/// in the matrix, so adding, removing or reordering entries never reseeds the
/// others (and never invalidates unrelated rows of the compression baseline).
///
/// Derived from the key's *in-order* spelling, so an out-of-order dataset draws
/// exactly the samples its in-order twin draws. That is what makes the pair an
/// A/B: the two rows hold the same timestamps and the same values, and every
/// difference the report shows between them is the arrival order.
pub fn dataset_seed(key: DatasetKey) -> u64 {
    seed_from_id(&DatasetKey::new(key.workload, key.timestamp_model).id())
}

/// Seed for the arrival-order permutation.
///
/// Kept separate from [`dataset_seed`] so that reordering draws from its own
/// stream and cannot perturb what is being reordered.
fn arrival_seed(key: DatasetKey) -> u64 {
    seed_from_id(&key.id())
}

pub fn generate_dataset(key: DatasetKey, sample_count: usize, seed: u64) -> Vec<Sample> {
    let samples = DataGenerator::dataset(key.workload, key.timestamp_model, sample_count, seed);
    if key.arrival.is_sorted() {
        return samples;
    }
    let mut rng = StdRng::seed_from_u64(arrival_seed(key));
    apply_arrival_order(key.arrival, samples, &mut rng)
}

/// Every dataset of the matrix, generated once and held for the duration of a
/// benchmark run.
pub struct DatasetRegistry {
    datasets: HashMap<DatasetKey, Vec<Sample>>,
}

impl DatasetRegistry {
    pub fn new() -> Self {
        Self::with_samples(DATASET_SAMPLES)
    }

    pub fn with_samples(sample_count: usize) -> Self {
        let mut datasets = HashMap::new();
        for key in dataset_matrix_keys() {
            datasets.insert(key, generate_dataset(key, sample_count, dataset_seed(key)));
        }
        Self { datasets }
    }

    pub fn all_keys(&self) -> impl Iterator<Item = DatasetKey> + '_ {
        self.datasets.keys().copied()
    }

    pub fn dataset(&self, key: DatasetKey) -> &[Sample] {
        self.datasets
            .get(&key)
            .map(Vec::as_slice)
            .expect("dataset key missing")
    }
}

impl Default for DatasetRegistry {
    fn default() -> Self {
        Self::new()
    }
}
