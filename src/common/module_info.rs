//! The module's `INFO` sections: `ts_index`, `ts_compaction`, `ts_rdb`, `ts_blocked_read`,
//! `ts_string_interning`, `ts_task`, `ts_asm`, `ts_index_reconciliation`, `ts_fanout`, `ts_chunk`
//! and `ts_promql`.
//!
//! Module sections are emitted only for an explicit `INFO modules`, `INFO everything`, or
//! `INFO <section>`; bare `INFO` and `INFO all` omit them. Section selection is checked before
//! collecting data, so the index's locks are taken only when the index section is requested. A crash
//! report carries only the sections that are safe to read on a faulting thread (see
//! [`InfoSection::crash_safe`]).

use crate::common::humanize::bytes_to_human;
use crate::common::metrics::promql as outcomes;
use crate::common::metrics::{self, MetricValue, Section};
use crate::promql::engine::{admission, query_cache, query_workers};
use crate::promql::subquery_grid_counts;
use crate::series::index::{
    IndexCounts, MeasuredIndexMemory, index_counts_by_db, measured_index_memory, roaring_heap_bytes,
};
use crate::series::{COMPACTION_FAILURES, COMPACTION_POLICY_SKIPS, COMPACTION_STATE_REBUILDS};
use metered::Scalar;
use std::sync::atomic::Ordering;
use valkey_module::{
    InfoContext, InfoContextBuilderFieldBottomLevelValue as InfoValue, Status, ValkeyResult, raw,
};
use valkey_module_macros::info_command_handler;

/// `INFO ts_index`, `INFO ts_compaction`, `INFO ts_rdb`, `INFO ts_blocked_read`,
/// `INFO ts_string_interning`, `INFO ts_task`, `INFO ts_asm`, `INFO ts_index_reconciliation`,
/// `INFO ts_fanout`, `INFO ts_chunk` and `INFO ts_promql`.
///
/// The sections are declared without the module name; the server prefixes each with it, so they
/// land as `# ts_index`, `# ts_compaction`, `# ts_rdb` and so on, with every field prefixed
/// `ts_`.
///
/// Each `*_bytes` field, mirrored ones included, is followed by a `*_bytes_human` rendering of it
/// (`1.21M`), formatted as the server formats `used_memory_human`.
///
/// On a crash the server calls this from its crash report, on the faulting thread, with every
/// section selected. That thread may hold any lock the module has (an index's write lock, say),
/// and a `std` lock taken again by its holder deadlocks: the report never finishes and the
/// process hangs instead of exiting. So a crash report carries only the sections
/// [`InfoSection::crash_safe`] admits, and of those only the ones it can read without
/// initializing anything ([`InfoSection::readable_in_crash_report`]). A new section must be
/// classified in both.
#[info_command_handler]
fn module_info(ctx: &InfoContext, for_crash_report: bool) -> ValkeyResult<()> {
    for &section in SECTIONS {
        if !section.emitted(for_crash_report) {
            continue;
        }
        if for_crash_report && !section.readable_in_crash_report() {
            continue;
        }
        write_section(ctx, section.name(), || section.fields(for_crash_report))?;
    }
    Ok(())
}

/// Select the section before reading its fields. The builder defers this check until emission,
/// after its field values have already been collected. Emit directly to avoid a second header.
fn write_section(
    ctx: &InfoContext,
    name: &str,
    collect: impl FnOnce() -> Vec<(String, InfoValue)>,
) -> ValkeyResult<()> {
    if raw::add_info_section(ctx.ctx, Some(name)) != Status::Ok {
        return Ok(());
    }
    collect().into_iter().try_for_each(|(name, value)| {
        match value {
            InfoValue::String(value) => raw::add_info_field_str(ctx.ctx, &name, &value),
            InfoValue::U64(value) => raw::add_info_field_unsigned_long_long(ctx.ctx, &name, value),
            InfoValue::I64(value) => raw::add_info_field_long_long(ctx.ctx, &name, value),
            InfoValue::F64(value) => raw::add_info_field_double(ctx.ctx, &name, value),
        }
        .into()
    })
}

/// One of the module's `INFO` sections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InfoSection {
    /// `ts_index`: the postings index's memory, as last measured, and each database's series and
    /// term counts and measured bytes.
    Index,
    /// `ts_compaction`: compaction failures and state rebuilds.
    Compaction,
    /// A `TS._DEBUG METRICS` section, mirrored under its own name.
    Metrics(Section),
    /// `ts_promql`: the `TS.QUERY` / `TS.QUERYRANGE` worker pool and its caches.
    Promql,
}

/// Every section, in emission order.
const SECTIONS: &[InfoSection] = &[
    InfoSection::Index,
    InfoSection::Compaction,
    InfoSection::Metrics(Section::Rdb),
    InfoSection::Metrics(Section::Read),
    InfoSection::Metrics(Section::StringInterning),
    InfoSection::Metrics(Section::Task),
    InfoSection::Metrics(Section::Asm),
    InfoSection::Metrics(Section::IndexReconciliation),
    InfoSection::Metrics(Section::Fanout),
    InfoSection::Metrics(Section::Chunk),
    InfoSection::Promql,
];

impl InfoSection {
    const fn name(self) -> &'static str {
        match self {
            InfoSection::Index => "index",
            InfoSection::Compaction => "compaction",
            InfoSection::Metrics(section) => section.as_str(),
            InfoSection::Promql => "promql",
        }
    }

    /// Whether the section may go into a crash report: every value it reads is an atomic load,
    /// or a sum over a fixed set of them, so it takes no lock, walks no structure, and
    /// initializes nothing lazily — a `LazyLock` is a lock too, and the faulting thread may be
    /// the one running its initializer. Allocating is allowed: the server's own crash report
    /// allocates too.
    ///
    /// - `index` takes the measurement cache's mutex and each database's postings read lock:
    ///   not safe.
    /// - `compaction`, `rdb`, `blocked_read`, `chunk`: plain counters and gauges.
    /// - `task`, `asm`, `index_reconciliation`: counters and gauges, and duration histograms
    ///   that metered snapshots with atomic loads (INFO leaves them out, but reads them). The
    ///   histograms are forced when the registries are built, so reading them initializes nothing.
    /// - `string_interning`: the pool's entry count (a sum of papaya's striped counters) and an
    ///   atomic byte count, both read without creating the pool (zero before its first string).
    /// - `fanout`: counters, and two map sizes read the same way, without a guard and without
    ///   creating the maps.
    /// - `clustermap`, `exec`, and the `promql` metrics: not mirrored, so not audited; not safe
    ///   until they are.
    /// - `ts_promql` itself reads the query cache, a `LazyLock` the report would create: not
    ///   safe.
    ///
    /// The mirrored metrics are read through metered's registry, which takes no lock either, and
    /// only once it exists ([`Self::readable_in_crash_report`]).
    const fn crash_safe(self) -> bool {
        match self {
            InfoSection::Index => false,
            InfoSection::Compaction => true,
            InfoSection::Metrics(section) => match section {
                Section::Rdb
                | Section::Read
                | Section::Chunk
                | Section::Task
                | Section::Asm
                | Section::IndexReconciliation
                | Section::StringInterning
                | Section::Fanout => true,
                Section::Clustermap | Section::Exec | Section::Promql => false,
            },
            InfoSection::Promql => false,
        }
    }

    /// Whether the section is emitted: always, except a crash report skips the unsafe ones.
    const fn emitted(self, for_crash_report: bool) -> bool {
        !for_crash_report || self.crash_safe()
    }

    /// Whether a crash report can read the section right now without initializing anything.
    /// The metrics sections need the registries, which a crash report must not build. Module
    /// init builds them ([`metrics::init`]), so this is `false` only for a crash during or before
    /// that build, and the section is then left out. Once built they stay built, so a `true`
    /// holds for [`Self::fields`].
    fn readable_in_crash_report(self) -> bool {
        match self {
            InfoSection::Index | InfoSection::Compaction | InfoSection::Promql => true,
            InfoSection::Metrics(_) => metrics::registries_built(),
        }
    }

    fn fields(self, for_crash_report: bool) -> Vec<(String, InfoValue)> {
        match self {
            InfoSection::Index => index_fields(),
            InfoSection::Compaction => compaction_fields(),
            InfoSection::Metrics(section) if for_crash_report => {
                // Never builds the registries; checked built before the section was opened.
                info_fields_from(metrics::current_if_built(&[section]).unwrap_or_default())
            }
            InfoSection::Metrics(section) => info_fields(section),
            InfoSection::Promql => promql_fields(),
        }
    }
}

/// `ts_index`. Walks nothing: the byte figures are the last measurement (see
/// [`measured_index_memory`]), and the counts are O(1) per database.
fn index_fields() -> Vec<(String, InfoValue)> {
    let measured = measured_index_memory();
    let index = measured.total();
    let counts = index_counts_by_db();
    let mut fields = Vec::new();
    // `index_bytes` is the sum of the four parts. It is a gauge, so `total` stays out of its
    // name: OpenMetrics reserves that for counters.
    for (name, bytes) in [
        ("index_bytes", index.total_bytes()),
        ("index_terms_bytes", index.terms_bytes),
        ("index_postings_bytes", index.postings_bytes),
        ("index_id_to_key_bytes", index.id_to_key_bytes),
        ("index_bookkeeping_bytes", index.bookkeeping_bytes),
    ] {
        fields.push((name.to_owned(), (bytes as u64).into()));
        fields.push((format!("{name}_human"), bytes_to_human(bytes as u64).into()));
    }
    // Not one of the parts: CRoaring's whole heap, counted by its allocator. Exact and
    // process-wide, where `index_postings_bytes` is a per-db estimate from the bitmaps' shape;
    // it also holds the bitmaps queries build while they run.
    let roaring = roaring_heap_bytes() as u64;
    fields.push(("index_roaring_bytes".to_owned(), roaring.into()));
    fields.push((
        "index_roaring_bytes_human".to_owned(),
        bytes_to_human(roaring).into(),
    ));
    for (name, count) in [
        ("index_terms", counts.iter().map(|c| c.terms).sum()),
        ("index_series", counts.iter().map(|c| c.indexed).sum()),
        ("index_databases", counts.len()),
    ] {
        fields.push((name.to_owned(), (count as u64).into()));
    }
    fields.push((
        "index_memory_measured_timestamp_seconds".to_owned(),
        measured.measured_at.into(),
    ));
    fields.extend(per_db_fields(&counts, &measured));
    fields
}

/// One `index_db<N>` field per database holding an index, in the shape of the server's
/// `# Keyspace` lines: `ts_index_db0:series=121197,terms=6728,bytes=12314582`. Both counts are
/// O(1), and `bytes` is the database's `index_bytes` as last measured, 0 until its first
/// measurement, so these cost no walk. `series` leaves out series hidden by a slot import in
/// flight; the all-database `index_series` above counts them.
fn per_db_fields(
    counts: &[IndexCounts],
    measured: &MeasuredIndexMemory,
) -> Vec<(String, InfoValue)> {
    counts
        .iter()
        .map(|counts| {
            let bytes = measured
                .by_db
                .get(&counts.db)
                .map_or(0, |memory| memory.total_bytes());
            (
                format!("index_db{}", counts.db),
                format!(
                    "series={},terms={},bytes={bytes}",
                    counts.series, counts.terms
                )
                .into(),
            )
        })
        .collect()
}

fn compaction_fields() -> Vec<(String, InfoValue)> {
    vec![
        (
            "compaction_failures_total".to_owned(),
            COMPACTION_FAILURES.load(Ordering::Relaxed).into(),
        ),
        (
            "compaction_state_rebuilds_total".to_owned(),
            COMPACTION_STATE_REBUILDS.load(Ordering::Relaxed).into(),
        ),
        (
            "compaction_policy_skipped_total".to_owned(),
            COMPACTION_POLICY_SKIPS.load(Ordering::Relaxed).into(),
        ),
    ]
}

/// A metrics section's `INFO` fields: each counter and gauge under its
/// `TS._DEBUG METRICS` name, a byte metric followed by its `_human` rendering. Histograms are left
/// out (see [`info_value`]). Values are read without the `METRICS RESET` baseline, so counters only
/// ever increase, as a scraper expects.
///
/// Returning plain data keeps the conversion testable without a server.
fn info_fields(section: Section) -> Vec<(String, InfoValue)> {
    info_fields_from(metrics::current(&[section]))
}

/// [`info_fields`] for readings already taken.
fn info_fields_from(readings: Vec<metrics::MetricReading>) -> Vec<(String, InfoValue)> {
    let mut fields = Vec::new();
    for reading in readings {
        if let Some(value) = info_value(&reading.value) {
            fields.push((reading.name.clone(), value));
        }
        if let Some(bytes) = reading.bytes() {
            fields.push((
                format!("{}_human", reading.name),
                bytes_to_human(bytes).into(),
            ));
        }
    }
    fields
}

/// A metric as an INFO field. INFO has no shape for a histogram, so those are left to
/// `TS._DEBUG METRICS`.
fn info_value(value: &MetricValue) -> Option<InfoValue> {
    Some(match *value {
        MetricValue::Counter(v) => v.into(),
        MetricValue::Gauge(Scalar::Int(v)) => v.into(),
        MetricValue::Gauge(Scalar::UInt(v)) => v.into(),
        MetricValue::Gauge(Scalar::Float(v)) => InfoValue::F64(v),
        MetricValue::Histogram(_) => return None,
    })
}

/// `INFO ts_promql`: the `TS.QUERY` / `TS.QUERYRANGE` worker pool.
///
/// The gauge `promql_queries_running` is at most `ts-promql-max-concurrent-queries`, and
/// `promql_queries_queued` at most `ts-promql-max-queued-queries`. The counter
/// `promql_queries_rejected_total` counts the queries refused on arrival because the backlog was
/// full, and `promql_queries_cancelled_total` those abandoned, queued or running, because their
/// client disconnected. Every other query a worker took up ends in `promql_queries_succeeded_total`
/// or `promql_queries_failed_total`, and a failure also in the counter of its reason when it has
/// one: `invalid`, `timeout`, `samples_limit`, `series_limit`, `reply_limit`, `overloaded` (see
/// `common::metrics::promql`). `promql_samples_in_flight` is what running queries and the shard reads
/// served for them have charged against `ts-promql-max-samples-in-flight`: running totals, not
/// samples resident now. A non-zero, growing `promql_queries_queued` with
/// `promql_queries_rejected_total` climbing is the pool being overrun: either the queries are
/// too slow or there are too few workers for the load.
///
/// The `promql_query_cache_*` fields describe the parsed-query cache: the gauges `entries` and
/// `bytes` (the estimated memory charged for them), and the counters `hits_total` and
/// `misses_total` of lookups made while it was enabled and `evictions_total` that kept it within
/// its limits.
///
/// The counters `promql_subquery_grids_built_total` and
/// `promql_subquery_grids_declined_total` count the range-query subqueries whose inner
/// expression was evaluated once over all their outer steps, and those that tried and went
/// back to evaluating each outer step's window on its own: over the sample limit, without room
/// under the in-flight limit, or an error.
/// A climbing declined count is subqueries running slower than they could.
fn promql_fields() -> Vec<(String, InfoValue)> {
    let pool = query_workers::stats();
    let cache = query_cache::stats();
    let grids = subquery_grid_counts();
    let cache_bytes = cache.bytes as u64;
    vec![
        (
            "promql_queries_running".to_owned(),
            (pool.running as u64).into(),
        ),
        (
            "promql_queries_queued".to_owned(),
            (pool.queued as u64).into(),
        ),
        (
            "promql_queries_rejected_total".to_owned(),
            pool.rejected.into(),
        ),
        (
            "promql_queries_cancelled_total".to_owned(),
            query_workers::cancelled_count().into(),
        ),
        (
            "promql_queries_succeeded_total".to_owned(),
            outcomes::SUCCEEDED.load(Ordering::Relaxed).into(),
        ),
        (
            "promql_queries_failed_total".to_owned(),
            outcomes::FAILED.load(Ordering::Relaxed).into(),
        ),
        (
            "promql_queries_invalid_total".to_owned(),
            outcomes::INVALID.load(Ordering::Relaxed).into(),
        ),
        (
            "promql_queries_timeout_total".to_owned(),
            outcomes::TIMEOUTS.load(Ordering::Relaxed).into(),
        ),
        (
            "promql_queries_samples_limit_total".to_owned(),
            outcomes::SAMPLES_LIMIT.load(Ordering::Relaxed).into(),
        ),
        (
            "promql_queries_series_limit_total".to_owned(),
            outcomes::SERIES_LIMIT.load(Ordering::Relaxed).into(),
        ),
        (
            "promql_queries_reply_limit_total".to_owned(),
            outcomes::REPLY_LIMIT.load(Ordering::Relaxed).into(),
        ),
        (
            "promql_queries_overloaded_total".to_owned(),
            outcomes::OVERLOADED.load(Ordering::Relaxed).into(),
        ),
        (
            "promql_samples_in_flight".to_owned(),
            (admission::samples_in_flight() as u64).into(),
        ),
        (
            "promql_query_cache_entries".to_owned(),
            (cache.entries as u64).into(),
        ),
        ("promql_query_cache_bytes".to_owned(), cache_bytes.into()),
        (
            "promql_query_cache_bytes_human".to_owned(),
            bytes_to_human(cache_bytes).into(),
        ),
        (
            "promql_query_cache_hits_total".to_owned(),
            cache.hits.into(),
        ),
        (
            "promql_query_cache_misses_total".to_owned(),
            cache.misses.into(),
        ),
        (
            "promql_query_cache_evictions_total".to_owned(),
            cache.evictions.into(),
        ),
        (
            "promql_subquery_grids_built_total".to_owned(),
            grids.built.into(),
        ),
        (
            "promql_subquery_grids_declined_total".to_owned(),
            grids.declined.into(),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::metrics::MetricKind;

    fn mirrored() -> impl Iterator<Item = Section> {
        SECTIONS.iter().filter_map(|section| match *section {
            InfoSection::Metrics(section) => Some(section),
            _ => None,
        })
    }

    fn field_names(section: Section) -> Vec<String> {
        info_fields(section)
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    }

    /// Every counter and gauge of the section, in `METRICS` order, with a `_human` twin after each
    /// byte metric; no histogram.
    #[test]
    fn info_section_mirrors_the_metrics_section() {
        for section in mirrored() {
            let mut expected = Vec::new();
            for reading in metrics::current(&[section]) {
                if reading.kind == MetricKind::Histogram {
                    continue;
                }
                if reading.bytes().is_some() {
                    expected.push(reading.name.clone());
                    expected.push(format!("{}_human", reading.name));
                } else {
                    expected.push(reading.name);
                }
            }
            assert_eq!(field_names(section), expected, "{}", section.as_str());
        }
    }

    #[test]
    fn task_section_leaves_out_duration_histograms() {
        let names = field_names(Section::Task);
        assert!(names.contains(&"task_retention_trim_started_total".to_owned()));
        assert!(names.contains(&"task_retention_trim_last_completed_timestamp_seconds".to_owned()));
        assert!(!names.iter().any(|n| n.ends_with("_duration_seconds")));
    }

    #[test]
    fn byte_gauges_get_a_human_twin() {
        assert_eq!(
            field_names(Section::StringInterning),
            [
                "string_interning_bytes",
                "string_interning_bytes_human",
                "string_interning_strings"
            ]
        );
    }

    /// Prefixed with the section, counters ending in `_total`, the byte gauge with its twin.
    #[test]
    fn promql_fields_follow_metric_naming() {
        let names: Vec<String> = promql_fields().into_iter().map(|(name, _)| name).collect();
        assert_eq!(
            names,
            [
                "promql_queries_running",
                "promql_queries_queued",
                "promql_queries_rejected_total",
                "promql_queries_cancelled_total",
                "promql_queries_succeeded_total",
                "promql_queries_failed_total",
                "promql_queries_invalid_total",
                "promql_queries_timeout_total",
                "promql_queries_samples_limit_total",
                "promql_queries_series_limit_total",
                "promql_queries_reply_limit_total",
                "promql_queries_overloaded_total",
                "promql_samples_in_flight",
                "promql_query_cache_entries",
                "promql_query_cache_bytes",
                "promql_query_cache_bytes_human",
                "promql_query_cache_hits_total",
                "promql_query_cache_misses_total",
                "promql_query_cache_evictions_total",
                "promql_subquery_grids_built_total",
                "promql_subquery_grids_declined_total",
            ]
        );
    }

    /// A plain `INFO` emits every section; a crash report leaves out the index section, which
    /// takes locks the faulting thread may hold, and PromQL's, which may create its query cache.
    #[test]
    fn crash_report_skips_only_the_index_and_promql_sections() {
        let emitted = |for_crash_report| -> Vec<_> {
            SECTIONS
                .iter()
                .filter(|section| section.emitted(for_crash_report))
                .map(|section| section.name())
                .collect()
        };
        let all: Vec<_> = SECTIONS.iter().map(|section| section.name()).collect();
        assert_eq!(emitted(false), all);
        let crash = emitted(true);
        let expected: Vec<_> = all
            .iter()
            .copied()
            .filter(|name| !["index", "promql"].contains(name))
            .collect();
        assert_eq!(crash, expected);
    }

    #[test]
    fn per_db_fields_read_like_keyspace_lines() {
        use crate::series::index::IndexMemory;
        let counts = [
            IndexCounts {
                db: 0,
                series: 121_197,
                terms: 6728,
                indexed: 121_197,
            },
            IndexCounts {
                db: 3,
                series: 0,
                terms: 0,
                indexed: 0,
            },
        ];
        let measured = MeasuredIndexMemory {
            // Database 3 has no measurement yet; database 5 has one but no index any more.
            by_db: [
                (
                    0,
                    IndexMemory {
                        terms_bytes: 300_000,
                        postings_bytes: 9_000_000,
                        id_to_key_bytes: 3_000_000,
                        bookkeeping_bytes: 14_582,
                        ..Default::default()
                    },
                ),
                (
                    5,
                    IndexMemory {
                        terms_bytes: 1,
                        ..Default::default()
                    },
                ),
            ]
            .into(),
            measured_at: 1,
        };
        let fields: Vec<_> = per_db_fields(&counts, &measured)
            .into_iter()
            .map(|(name, value)| match value {
                InfoValue::String(value) => (name, value),
                _ => panic!("{name} is not a string"),
            })
            .collect();
        assert_eq!(
            fields,
            [
                (
                    "index_db0".to_owned(),
                    "series=121197,terms=6728,bytes=12314582".to_owned()
                ),
                (
                    "index_db3".to_owned(),
                    "series=0,terms=0,bytes=0".to_owned()
                ),
            ]
        );
    }

    #[test]
    fn section_names_are_unique() {
        let names: Vec<_> = SECTIONS.iter().map(|section| section.name()).collect();
        for (i, name) in names.iter().enumerate() {
            assert!(!names[..i].contains(name), "{name} listed twice");
        }
    }
}
