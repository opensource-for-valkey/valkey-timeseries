//! Module metrics, built on [`metered`]: one registry per [`Section`], read by `TS._DEBUG METRICS`.
//!
//! Each section is a `metered::Registry` that prefixes its metric names with the section's
//! name, and a submodule of this one: it declares the section's metrics as statics, next to one
//! `register` function that registers each with its help text and unit. Where the code
//! already keeps the value, the registry reads that state directly: a std atomic is a metered
//! counter or gauge as it stands, and an executor's own counts are read through a closure.
//! `TS._DEBUG METRICS` reports from the registries, and so does `INFO`: every section but
//! `clustermap` and `exec` is mirrored as an `INFO ts_<section>` of its own (`ts_compaction`,
//! `ts_rdb`, `ts_blocked_read`, `ts_string_interning`, `ts_task`, `ts_asm`,
//! `ts_index_reconciliation`, `ts_fanout`, `ts_chunk`), counters and gauges only, without the `METRICS RESET` baseline (see
//! `common::module_info`).
//!
//! Collection is always on: a counter is one relaxed atomic add, a histogram observation a
//! bucket search, an atomic add and a compare-and-swap on the sum. `TS._DEBUG METRICS` is gated
//! by `debug-mode`, like the rest of `TS._DEBUG`, so the history is there when an operator turns
//! it on; the `INFO` mirrors are not gated.
//!
//! Naming follows OpenMetrics, as metered renders it: a counter is registered without its
//! `_total` suffix, which its sample name gains, and a duration is a histogram in seconds.
//!
//! Metered values are monotonic, as a scraper expects. `TS._DEBUG METRICS RESET` is a view over
//! them: it records the current counters and histograms as a baseline, and [`snapshot`] reports
//! the difference. Nothing a scraper would read ever goes backwards.
//!
//! Reads are relaxed loads, and a snapshot is not atomic across metrics: two values read in one
//! snapshot may straddle an update. That is fine for diagnostics.
//!
//! Metrics are node-local. Two rules keep them honest:
//!
//! - Reading a metric must not walk the keyspace or the index, take a lock, or initialize
//!   anything lazily. A gauge is a load, or a lock-free call that is itself O(1): `INFO` reads
//!   the mirrored sections into the server's crash report, on a thread that may hold any of the
//!   module's locks, or may have faulted inside a `LazyLock`'s initializer, which waits forever
//!   if the same thread forces it again. A gauge over a lazily created structure reads it with
//!   `LazyLock::get`, reporting what an empty one would; the crash report reads the registries
//!   themselves only once built, which module init does ([`init`], [`current_if_built`]).
//! - Nothing may be counted in a forked child (`rdb_save`, the index aux save, `aof_rewrite`)
//!   through an ordinary static: the parent never sees it. Count on the receiving side instead,
//!   or in memory shared with the child, as the `rdb` save counters are (see [`rdb`]).

pub mod asm;
pub mod chunk;
pub mod clustermap;
pub mod compaction;
pub mod exec;
pub mod fanout;
pub mod index_reconciliation;
pub mod rdb;
pub mod read;
pub mod string_interning;
pub mod task;

use crate::common::sync::lock;
use metered::{
    Bucket, BucketHistogram, Buckets, HistogramData, HistogramSnapshot, MetricSampleValue,
    MetricSchema, MetricType, Registry, Scalar, Unit,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

/// At most one warning per [`WarningLimit::INTERVAL_SECS`], for an event whose counter carries
/// the rest: a corrupt chunk on a hot key, or a load repairing many series, would otherwise
/// write the same line over and over.
pub(crate) struct WarningLimit {
    /// Second of the last warning let through, counted from 1 on a monotonic clock; 0 before
    /// the first. Not the wall clock: stepping it back would hold every warning until it
    /// caught up again.
    last_secs: AtomicU64,
}

impl WarningLimit {
    pub(crate) const INTERVAL_SECS: u64 = 60;

    pub(crate) const fn new() -> Self {
        Self {
            last_secs: AtomicU64::new(0),
        }
    }

    /// Whether a warning may be written now. Concurrent callers race for the slot and only one
    /// wins it.
    pub(crate) fn due(&self) -> bool {
        static ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);
        let now = ORIGIN.elapsed().as_secs() + 1;
        let last = self.last_secs.load(Ordering::Relaxed);
        (last == 0 || now >= last + Self::INTERVAL_SECS)
            && self
                .last_secs
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
    }
}

/// Finite buckets of a duration histogram: powers of two from 1 µs to 2^23 µs (about 8.4 s).
/// Slower observations land in the implicit `+Inf` bucket.
pub const DURATION_BUCKETS: usize = 24;

/// The bounds of a duration histogram, in seconds. See [`DURATION_BUCKETS`].
pub fn duration_buckets() -> Buckets {
    Buckets::exponential_duration(Duration::from_micros(1), 2.0, DURATION_BUCKETS)
}

/// A duration histogram over [`duration_buckets`], for a `static`: built at first use.
pub const fn duration_histogram() -> LazyLock<BucketHistogram> {
    LazyLock::new(new_duration_histogram)
}

fn new_duration_histogram() -> BucketHistogram {
    BucketHistogram::new(duration_buckets())
}

/// Groups of metrics, selectable in `TS._DEBUG METRICS`. Each is one registry, and each metric's
/// name starts with its section's name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Section {
    /// Atomic slot migration: draining the keys deferred during an import, and cleaning up the
    /// index on the exporting node.
    Asm,
    /// Stored chunks that could not be read back.
    Chunk,
    /// The cluster map fanouts pick their targets from: refreshes, staleness, age.
    Clustermap,
    /// Compaction rules: applications that failed, open buckets rebuilt, policy destinations
    /// skipped.
    Compaction,
    /// Bounded executors: the lanes that run blocking, GIL-taking work off the main thread.
    Exec,
    /// Cluster fanout: operations this node coordinates, requests it serves for peers, and the
    /// messages and bytes exchanged over the cluster bus.
    Fanout,
    /// The pass that checks a postings index preloaded from the RDB against the keys that loaded.
    IndexReconciliation,
    /// The RDB aux field that carries the postings index: loads and saves, and how they went.
    Rdb,
    /// Blocking reads (`TS.READ ... BLOCK`): how many blocked, why they came back, how many
    /// are still waiting.
    Read,
    /// The pool of label strings every series shares: how many, and the heap they hold.
    StringInterning,
    /// Maintenance task lifecycle, progress and completed database passes.
    Task,
}

impl Section {
    /// Every section, in reporting order.
    pub const ALL: &'static [Section] = &[
        Section::Asm,
        Section::Chunk,
        Section::Clustermap,
        Section::Compaction,
        Section::Exec,
        Section::Fanout,
        Section::IndexReconciliation,
        Section::Rdb,
        Section::Read,
        Section::StringInterning,
        Section::Task,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Section::Asm => "asm",
            Section::Chunk => "chunk",
            Section::Clustermap => "clustermap",
            Section::Compaction => "compaction",
            Section::Exec => "exec",
            Section::Fanout => "fanout",
            Section::IndexReconciliation => "index_reconciliation",
            Section::Rdb => "rdb",
            Section::Read => "blocked_read",
            Section::StringInterning => "string_interning",
            Section::Task => "task",
        }
    }

    pub fn parse(name: &[u8]) -> Option<Section> {
        Self::ALL
            .iter()
            .copied()
            .find(|section| name.eq_ignore_ascii_case(section.as_str().as_bytes()))
    }

    /// The section a metric name belongs to: the longest section name it starts with, followed
    /// by `_`. A section name can itself contain `_` (`string_interning`), so the text before
    /// the first one is not enough.
    pub fn of_metric(name: &str) -> Option<Section> {
        Self::ALL
            .iter()
            .copied()
            .filter(|section| {
                name.strip_prefix(section.as_str())
                    .is_some_and(|rest| rest.starts_with('_'))
            })
            .max_by_key(|section| section.as_str().len())
    }
}

/// Builds a section's registry from the metrics its module declares. Order doesn't matter:
/// metered reports a registry's metrics sorted by name.
fn build_registry(section: Section) -> Registry<'static> {
    let mut registry = Registry::with_prefix(section.as_str());
    match section {
        Section::Asm => asm::register(&mut registry),
        Section::Chunk => chunk::register(&mut registry),
        Section::Clustermap => clustermap::register(&mut registry),
        Section::Compaction => compaction::register(&mut registry),
        Section::Exec => exec::register(&mut registry),
        Section::Fanout => fanout::register(&mut registry),
        Section::IndexReconciliation => index_reconciliation::register(&mut registry),
        Section::Rdb => rdb::register(&mut registry),
        Section::Read => read::register(&mut registry),
        Section::StringInterning => string_interning::register(&mut registry),
        Section::Task => task::register(&mut registry),
    }
    registry
}

/// A section's registry and its schema. Nothing registers after the registry is built, so the
/// schema is built once with it rather than on every read.
struct SectionRegistry {
    section: Section,
    registry: Registry<'static>,
    schema: MetricSchema,
}

/// Every section's registry, in [`Section::ALL`] order.
static REGISTRIES: LazyLock<Vec<SectionRegistry>> = LazyLock::new(|| {
    Section::ALL
        .iter()
        .map(|&section| {
            let registry = build_registry(section);
            let schema = registry.schema();
            SectionRegistry {
                section,
                registry,
                schema,
            }
        })
        .collect()
});

/// The kinds of metric the registries hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    Counter,
    Gauge,
    Histogram,
}

impl MetricKind {
    fn of(metric_type: MetricType) -> Option<MetricKind> {
        match metric_type {
            MetricType::Counter => Some(MetricKind::Counter),
            MetricType::Gauge => Some(MetricKind::Gauge),
            MetricType::Histogram => Some(MetricKind::Histogram),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            MetricKind::Counter => "counter",
            MetricKind::Gauge => "gauge",
            MetricKind::Histogram => "histogram",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum MetricValue {
    Counter(u64),
    Gauge(Scalar),
    Histogram(HistogramSnapshot),
}

/// One metric's value, as `TS._DEBUG METRICS` reports it.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricReading {
    /// The sample name: the family name, plus `_total` for a counter.
    pub name: String,
    pub section: Section,
    pub kind: MetricKind,
    /// Borrowed from the section's schema, so a read (`INFO` discards it) copies nothing.
    pub help: &'static str,
    /// Whether the family's declared unit is bytes.
    pub is_bytes: bool,
    pub value: MetricValue,
}

impl MetricReading {
    /// The value in bytes, for a counter or gauge declared in bytes; `None` for anything else,
    /// a histogram of bytes included (it has no single figure).
    pub fn bytes(&self) -> Option<u64> {
        if !self.is_bytes {
            return None;
        }
        match self.value {
            MetricValue::Counter(v) => Some(v),
            MetricValue::Gauge(Scalar::UInt(v)) => Some(v),
            MetricValue::Gauge(Scalar::Int(v)) => Some(u64::try_from(v).unwrap_or(0)),
            MetricValue::Gauge(Scalar::Float(v)) => Some(v as u64),
            MetricValue::Histogram(_) => None,
        }
    }
}

fn to_scalar(value: MetricSampleValue) -> Scalar {
    match value {
        MetricSampleValue::Int(v) => Scalar::Int(v),
        MetricSampleValue::UInt(v) => Scalar::UInt(v),
        MetricSampleValue::Float(v) => Scalar::Float(v),
    }
}

fn to_u64(value: MetricSampleValue) -> u64 {
    match value {
        MetricSampleValue::UInt(v) => v,
        MetricSampleValue::Int(v) => u64::try_from(v).unwrap_or(0),
        MetricSampleValue::Float(v) => v as u64,
    }
}

/// Reads one registry's metrics as metered reports them, before any baseline, sorted by family
/// name (the order of metered's schema, and of its OpenMetrics output).
fn read_registry(entry: &'static SectionRegistry) -> Vec<MetricReading> {
    let values = entry.registry.values();
    // Samples come in registration order, families by name: index the samples once rather than
    // scan them per family. The first sample of a name wins, as a scan would find it.
    let mut samples = HashMap::with_capacity(values.samples().len());
    for sample in values.samples() {
        samples.entry(sample.name.as_str()).or_insert(sample.value);
    }
    let sample_value = |name: &str| samples.get(name).copied();
    entry
        .schema
        .families()
        .iter()
        .filter_map(|family| {
            let kind = MetricKind::of(family.metric_type)?;
            let (name, value) = match kind {
                MetricKind::Counter => {
                    let name = format!("{}_total", family.name);
                    let value = to_u64(sample_value(&name)?);
                    (name, MetricValue::Counter(value))
                }
                MetricKind::Gauge => {
                    let value = to_scalar(sample_value(&family.name)?);
                    (family.name.clone(), MetricValue::Gauge(value))
                }
                MetricKind::Histogram => {
                    let histogram = values
                        .histograms()
                        .iter()
                        .find(|histogram| histogram.name == family.name)?;
                    let HistogramData::Classic(snapshot) = &histogram.data else {
                        return None;
                    };
                    (
                        family.name.clone(),
                        MetricValue::Histogram(snapshot.clone()),
                    )
                }
            };
            Some(MetricReading {
                name,
                section: entry.section,
                kind,
                help: family.help.as_ref().map_or("", |help| help.as_str()),
                is_bytes: family.unit == Some(Unit::Bytes),
                value,
            })
        })
        .collect()
}

/// What the last `TS._DEBUG METRICS RESET` read, keyed by sample name.
#[derive(Default)]
struct Baseline {
    counters: HashMap<String, u64>,
    histograms: HashMap<String, HistogramSnapshot>,
}

impl Baseline {
    fn record(&mut self, reading: MetricReading) {
        match reading.value {
            MetricValue::Counter(value) => {
                self.counters.insert(reading.name, value);
            }
            MetricValue::Histogram(snapshot) => {
                self.histograms.insert(reading.name, snapshot);
            }
            MetricValue::Gauge(_) => {}
        }
    }

    fn apply(&self, reading: &mut MetricReading) {
        match &mut reading.value {
            MetricValue::Counter(value) => {
                if let Some(base) = self.counters.get(&reading.name) {
                    *value = value.saturating_sub(*base);
                }
            }
            MetricValue::Histogram(snapshot) => {
                if let Some(base) = self.histograms.get(&reading.name) {
                    *snapshot = subtract_histogram(snapshot, base);
                }
            }
            MetricValue::Gauge(_) => {}
        }
    }
}

static BASELINE: LazyLock<Mutex<Baseline>> = LazyLock::new(Mutex::default);

/// The observations in `current` that arrived after `base` was taken. Both must come from the
/// same histogram; if their buckets differ, `current` is returned as it is.
fn subtract_histogram(current: &HistogramSnapshot, base: &HistogramSnapshot) -> HistogramSnapshot {
    if current.buckets.len() != base.buckets.len() {
        return current.clone();
    }
    let buckets = current
        .buckets
        .iter()
        .zip(&base.buckets)
        .map(|(now, then)| {
            Bucket::new(
                now.le,
                now.cumulative_count.saturating_sub(then.cumulative_count),
                now.exemplar.clone(),
            )
        })
        .collect();
    HistogramSnapshot::new(
        buckets,
        (current.sum - base.sum).max(0.0),
        current.count.saturating_sub(base.count),
    )
}

/// Reads the metrics of the given sections as metered holds them, ignoring any [`reset`]: what
/// `INFO` reports, since a scraper expects counters that never go backwards. Ordered as
/// [`snapshot`].
pub fn current(sections: &[Section]) -> Vec<MetricReading> {
    read_sections(&REGISTRIES, sections)
}

/// Builds the registries now. Called from module init, so that a crash report — which must not
/// build them itself (see [`current_if_built`]) — finds them built and carries the mirrored
/// sections from the first command on, not only after the first `INFO`. Building them forces the
/// duration histograms and registers the gauges' read closures; it runs no read and starts
/// nothing, so it needs nothing initialized first but the save counters ([`rdb::init`]).
pub fn init() {
    LazyLock::force(&REGISTRIES);
}

/// [`current`] without building the registries: `None` until they are built, which module
/// init does ([`init`]), so only a crash during that build or before it sees `None`.
///
/// For the crash report, which runs on the faulting thread: if that thread faulted while
/// building the registries, forcing them again from the crash report would wait on its own
/// initialization forever, and the report would never finish.
pub fn current_if_built(sections: &[Section]) -> Option<Vec<MetricReading>> {
    LazyLock::get(&REGISTRIES).map(|registries| read_sections(registries, sections))
}

/// Whether the registries exist yet, without building them or reading anything: the crash
/// report's check before it opens a metrics section (see [`current_if_built`]). Once built
/// they stay built, so a `true` holds for the read that follows.
pub fn registries_built() -> bool {
    LazyLock::get(&REGISTRIES).is_some()
}

fn read_sections(
    registries: &'static [SectionRegistry],
    sections: &[Section],
) -> Vec<MetricReading> {
    registries
        .iter()
        .filter(|entry| sections.is_empty() || sections.contains(&entry.section))
        .flat_map(read_registry)
        .collect()
}

/// Reads the metrics of the given sections, section by section in [`Section::ALL`] order and by
/// family name within each; every section when `sections` is empty. Counters and histograms
/// count from the last [`reset`].
pub fn snapshot(sections: &[Section]) -> Vec<MetricReading> {
    let mut readings = current(sections);
    let baseline = lock(&BASELINE);
    for reading in &mut readings {
        baseline.apply(reading);
    }
    readings
}

/// Starts counters and histograms over from zero, as [`snapshot`] reports them. The metered
/// values underneath are left alone, and so are gauges.
pub fn reset() {
    let mut baseline = Baseline::default();
    for entry in REGISTRIES.iter() {
        for reading in read_registry(entry) {
            baseline.record(reading);
        }
    }
    *lock(&BASELINE) = baseline;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    fn schemas() -> impl Iterator<Item = (Section, MetricSchema)> {
        REGISTRIES
            .iter()
            .map(|entry| (entry.section, entry.registry.schema()))
    }

    /// Reads use the schema built with the registry; it must still describe the registry.
    #[test]
    fn cached_schemas_match_their_registries() {
        let names = |schema: &MetricSchema| -> Vec<String> {
            schema.families().iter().map(|f| f.name.clone()).collect()
        };
        for entry in REGISTRIES.iter() {
            assert_eq!(
                names(&entry.schema),
                names(&entry.registry.schema()),
                "{}",
                entry.section.as_str()
            );
        }
    }

    fn reading(sections: &[Section], name: &str) -> MetricReading {
        snapshot(sections)
            .into_iter()
            .find(|reading| reading.name == name)
            .unwrap_or_else(|| panic!("{name} is not registered"))
    }

    #[test]
    fn duration_buckets_are_powers_of_two_microseconds() {
        let buckets = duration_buckets();
        assert_eq!(buckets.bounds().len(), DURATION_BUCKETS);
        for (i, &bound) in buckets.bounds().iter().enumerate() {
            let expected = (1u64 << i) as f64 / 1e6;
            assert!(
                (bound - expected).abs() <= expected * 1e-9,
                "bucket {i}: {bound} != {expected}"
            );
        }
    }

    #[test]
    fn subtracting_a_baseline_leaves_the_later_observations() {
        let all = BucketHistogram::new(duration_buckets());
        let later = BucketHistogram::new(duration_buckets());
        for micros in [1, 3, 100] {
            all.observe_duration(Duration::from_micros(micros));
        }
        let base = all.snapshot();
        for micros in [2, 100, 20_000_000] {
            all.observe_duration(Duration::from_micros(micros));
            later.observe_duration(Duration::from_micros(micros));
        }

        let since = subtract_histogram(&all.snapshot(), &base);
        let expected = later.snapshot();
        assert_eq!(since.count, expected.count);
        assert!((since.sum - expected.sum).abs() < 1e-9);
        let counts = |s: &HistogramSnapshot| -> Vec<u64> {
            s.buckets.iter().map(|b| b.cumulative_count).collect()
        };
        assert_eq!(counts(&since), counts(&expected));
    }

    #[test]
    fn mismatched_histograms_are_not_subtracted() {
        let small = BucketHistogram::new(Buckets::custom([1.0]));
        small.observe(0.5);
        let other = BucketHistogram::new(duration_buckets()).snapshot();
        assert_eq!(
            subtract_histogram(&small.snapshot(), &other),
            small.snapshot()
        );
    }

    /// The only test that resets the shared registries, so the counts it asserts are its own.
    #[test]
    fn reset_rebases_counters_and_histograms_but_not_gauges() {
        // Reconciliation only runs after an RDB load, so no other unit test moves it.
        let run = index_reconciliation::RECONCILE.start();
        let section = &[Section::IndexReconciliation];
        reset();
        assert_eq!(
            reading(section, "index_reconciliation_started_total").value,
            MetricValue::Counter(0)
        );
        assert_eq!(
            reading(section, "index_reconciliation_running").value,
            MetricValue::Gauge(Scalar::UInt(1))
        );
        drop(run);
        assert_eq!(
            reading(section, "index_reconciliation_completed_total").value,
            MetricValue::Counter(1)
        );
        assert_eq!(
            reading(section, "index_reconciliation_running").value,
            MetricValue::Gauge(Scalar::UInt(0))
        );
        let MetricValue::Histogram(task_duration) =
            reading(section, "index_reconciliation_duration_seconds").value
        else {
            panic!("not a histogram");
        };
        assert_eq!(task_duration.count, 1);
    }

    #[test]
    fn fanout_error_total_sums_every_kind() {
        let total = || match reading(&[Section::Fanout], "fanout_errors_total").value {
            MetricValue::Counter(v) => v,
            other => panic!("not a counter: {other:?}"),
        };
        let before = total();
        fanout::record_error(crate::fanout::ErrorKind::Timeout);
        fanout::record_error(crate::fanout::ErrorKind::Busy);
        // Other tests may record errors too, so this is a lower bound.
        assert!(total() >= before + 2);
        assert!(fanout::total_errors() >= total());
    }

    #[test]
    fn wire_counters_count_messages_and_bytes() {
        let wire = fanout::WireCounters::new();
        wire.record(100);
        wire.record(28);
        assert_eq!(wire.messages.load(Ordering::Relaxed), 2);
        assert_eq!(wire.bytes.load(Ordering::Relaxed), 128);
    }

    /// What the shared mapping is for: a fork child's increment reaches the parent.
    #[test]
    fn save_counters_see_a_fork_childs_increment() {
        let counters = rdb::save_counters();
        let before = counters.failure.load(Ordering::Relaxed);
        // SAFETY: the child does nothing but an atomic add and `_exit`, both safe after a fork
        // from a multithreaded process.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            counters.failure.fetch_add(1, Ordering::Relaxed);
            unsafe { libc::_exit(0) };
        }
        let mut status = 0;
        assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
        assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0);
        assert!(counters.failure.load(Ordering::Relaxed) > before);
    }

    /// `rdb_loads_total` counts every attempt, so a failed load moves it with the failure count.
    #[test]
    fn rdb_load_total_includes_failures() {
        let read = |name: &str| {
            current(&[Section::Rdb])
                .into_iter()
                .find(|r| r.name == name)
                .map(|r| match r.value {
                    MetricValue::Counter(v) => v,
                    other => panic!("{name} is not a counter: {other:?}"),
                })
                .unwrap_or_else(|| panic!("{name} not registered"))
        };
        let (loads, failures) = (read("rdb_loads_total"), read("rdb_load_failures_total"));
        rdb::LOAD_FAILURE.fetch_add(1, Ordering::Relaxed);
        assert_eq!(read("rdb_loads_total"), loads + 1);
        assert_eq!(read("rdb_load_failures_total"), failures + 1);
    }

    #[test]
    fn every_metric_maps_back_to_its_section() {
        for reading in snapshot(&[]) {
            assert_eq!(
                Section::of_metric(&reading.name),
                Some(reading.section),
                "{}",
                reading.name
            );
        }
        assert_eq!(
            Section::of_metric("string_interning_bytes"),
            Some(Section::StringInterning)
        );
        assert_eq!(Section::of_metric("string_other"), None);
        assert_eq!(Section::of_metric("read"), None);
    }

    #[test]
    fn section_names_parse_case_insensitively() {
        for &section in Section::ALL {
            assert_eq!(Section::parse(section.as_str().as_bytes()), Some(section));
            let upper = section.as_str().to_ascii_uppercase();
            assert_eq!(Section::parse(upper.as_bytes()), Some(section));
        }
        assert_eq!(Section::parse(b"nope"), None);
    }

    /// Sections come in `Section::ALL` order, each one contiguous, and metrics within a section
    /// by family name — a counter's name before metered adds `_total`.
    #[test]
    fn snapshot_orders_by_section_then_family_name() {
        let readings = snapshot(&[]);
        let sections: Vec<_> = readings.iter().map(|r| r.section).collect();
        let mut expected = sections.clone();
        expected.dedup();
        assert_eq!(expected, Section::ALL, "sections out of order or split");

        for &section in Section::ALL {
            let families: Vec<_> = readings
                .iter()
                .filter(|r| r.section == section)
                .map(|r| match r.kind {
                    MetricKind::Counter => r.name.strip_suffix("_total").unwrap().to_owned(),
                    _ => r.name.clone(),
                })
                .collect();
            let mut sorted = families.clone();
            sorted.sort();
            assert_eq!(families, sorted, "{} not sorted by name", section.as_str());
        }
    }

    #[test]
    fn snapshot_filters_by_section() {
        let exec_then_read: Vec<_> = snapshot(&[Section::Exec, Section::Read])
            .into_iter()
            .map(|r| r.name)
            .collect();
        let read = snapshot(&[Section::Read]);
        assert!(!read.is_empty());
        assert!(read.iter().all(|r| r.section == Section::Read));

        // Section order in the request doesn't reorder the reply.
        let both: Vec<_> = snapshot(&[Section::Read, Section::Exec])
            .into_iter()
            .map(|r| r.name)
            .collect();
        assert_eq!(both, exec_then_read);
    }

    #[test]
    fn duration_histograms_use_the_shared_buckets() {
        let MetricValue::Histogram(snapshot) =
            reading(&[Section::Fanout], "fanout_duration_seconds").value
        else {
            panic!("not a histogram");
        };
        // The finite bounds plus `+Inf`.
        assert_eq!(snapshot.buckets.len(), DURATION_BUCKETS + 1);
        assert!(snapshot.buckets.last().unwrap().le.is_infinite());
    }

    // --- roster ---------------------------------------------------------------------------

    #[test]
    fn registries_follow_section_order() {
        let order: Vec<_> = REGISTRIES.iter().map(|entry| entry.section).collect();
        assert_eq!(order, Section::ALL);
    }

    /// Once the registries exist, the non-forcing read sees the same families as [`current`].
    /// (Whether they exist before that depends on which tests ran first, so only the built
    /// case is pinned.)
    #[test]
    fn current_if_built_reads_the_built_registries() {
        let names = |readings: Vec<MetricReading>| -> Vec<String> {
            readings.into_iter().map(|reading| reading.name).collect()
        };
        init();
        assert!(registries_built(), "init built the registries");
        let forced = names(current(&[Section::Fanout]));
        let built = current_if_built(&[Section::Fanout]).expect("current built the registries");
        assert_eq!(names(built), forced);
    }

    /// Metered's own check: a declared unit must suffix the name, label names must be legal,
    /// and no family may be declared twice with different types.
    #[test]
    fn schemas_validate() {
        for (section, schema) in schemas() {
            if let Err(errors) = schema.validate() {
                panic!("{}: {errors:?}", section.as_str());
            }
        }
    }

    #[test]
    fn every_metric_is_a_supported_kind() {
        for (_, schema) in schemas() {
            for family in schema.families() {
                assert!(
                    MetricKind::of(family.metric_type).is_some(),
                    "{}: {:?} is not reported by TS._DEBUG METRICS",
                    family.name,
                    family.metric_type
                );
            }
        }
    }

    #[test]
    fn every_registered_metric_is_reported() {
        let reported = snapshot(&[]).len();
        let registered: usize = schemas().map(|(_, schema)| schema.families().len()).sum();
        assert_eq!(reported, registered);
    }

    #[test]
    fn names_are_unique() {
        let names: Vec<_> = snapshot(&[]).into_iter().map(|r| r.name).collect();
        for (i, name) in names.iter().enumerate() {
            assert!(!names[..i].contains(name), "duplicate metric name: {name}");
        }
    }

    #[test]
    fn names_are_snake_case_and_start_with_their_section() {
        for reading in snapshot(&[]) {
            let name = &reading.name;
            assert!(
                name.starts_with(|c: char| c.is_ascii_lowercase())
                    && name
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
                    && !name.contains("__")
                    && !name.ends_with('_'),
                "{name}: not snake_case"
            );
            let prefix = format!("{}_", reading.section.as_str());
            assert!(
                name.starts_with(&prefix),
                "{name}: expected prefix {prefix}"
            );
        }
    }

    /// Metered adds `_total` to a counter's sample name, so the registered name must not carry
    /// it already, and nothing else may end in it.
    #[test]
    fn only_counters_end_in_total() {
        for (_, schema) in schemas() {
            for family in schema.families() {
                assert!(
                    !family.name.ends_with("_total"),
                    "{}: register a counter without its _total suffix",
                    family.name
                );
            }
        }
        for reading in snapshot(&[]) {
            assert_eq!(
                reading.name.ends_with("_total"),
                reading.kind == MetricKind::Counter,
                "{}",
                reading.name
            );
        }
    }

    /// `TS._DEBUG METRICS VERBOSE` reports the help text as the description.
    #[test]
    fn every_metric_has_help() {
        for reading in snapshot(&[]) {
            assert!(
                !reading.help.trim().is_empty(),
                "{}: missing help",
                reading.name
            );
        }
    }

    /// A section with nothing in it would be accepted by `METRICS` and report nothing.
    #[test]
    fn every_section_has_a_metric() {
        for (section, schema) in schemas() {
            assert!(
                !schema.families().is_empty(),
                "section {} has no metrics",
                section.as_str()
            );
        }
    }
}
