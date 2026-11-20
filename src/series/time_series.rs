use super::{SampleAddResult, SampleDuplicatePolicy, TimeSeriesOptions};
use crate::common::logging::log_warning;
use crate::common::metrics::WarningLimit;
use crate::common::rounding::RoundingStrategy;
use crate::common::threads::{
    IntoParRayon, ParMutRayon, ParRayon, on_pool_worker, request_par_threads,
};
use crate::common::time::current_time_millis;
use crate::common::{Sample, Timestamp};
use crate::config::DEFAULT_CHUNK_SIZE_BYTES;
use crate::error::{TsdbError, TsdbResult};
use crate::labels::{InternedLabel, MetricName};
use crate::series::chunks::{Chunk, ChunkEncoding, ChunkOps, TimeSeriesChunk, validate_chunk_size};
use crate::series::compaction::CompactionRule;
use crate::series::digest::{
    calc_compaction_digest, calc_duplicate_policy_digest, calc_link_digest,
    calc_metric_name_digest, calc_rounding_digest,
};
use crate::series::index::next_timeseries_id;
use crate::series::sample_merge::merge_samples;
use crate::series::series_sample_iterator::SeriesSampleIterator;
use crate::series::{DuplicatePolicy, SeriesLink};
use crate::{config, error_consts};
use get_size2::GetSize;
use orx_parallel::Par;
use orx_parallel::ParResult;
use smallvec::SmallVec;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::time::Duration;
use std::vec;
use valkey_module::digest::Digest;
use valkey_module::logging;
use valkey_module::{ValkeyError, ValkeyResult};

pub type TimeseriesId = u64;
pub type SeriesRef = u64;

/// Hand a sealed chunk's unused buffer back to the allocator.
///
/// A compressed chunk's bit stream is a `Vec` grown by doubling, so a chunk that has just
/// reached `chunk_size_bytes` holds up to twice that in allocation. Measured over a 20,000
/// sample series at `CHUNK_SIZE 4096`: 208,069 bytes of `MEMORY USAGE` against 109,537 bytes of
/// encoded data, a 1.90x overhang that lives as long as the series does. On an append-only
/// workload that is every chunk but the last.
///
/// Only call this where a chunk provably stops being the append target -- it is the definition
/// of "sealed" here, not a general-purpose compaction. It costs nothing on the other side:
/// `upsert_sample` and the out-of-order path of `merge_samples` discard the buffer and re-encode
/// into a fresh one regardless, so a later back-fill into a sealed chunk neither benefits from
/// nor pays for the shrink. An in-order `merge_samples` into a sealed chunk does append in place
/// and will regrow, but from a smaller base and still by doubling, so the cost stays amortized
/// O(1) per byte.
pub(crate) fn seal_chunk(chunk: &mut TimeSeriesChunk) {
    if let Err(e) = chunk.optimize() {
        log_warning(format!("TSDB: Error compacting a sealed chunk: {e:?}"));
    }
}

/// Logs, at most once per [`WarningLimit`] interval, a retention trim that removed more samples
/// than the series counted: the count had drifted from the chunks and was recounted.
#[cold]
fn note_sample_count_drift(counted: usize, removed: usize) {
    static WARNING: WarningLimit = WarningLimit::new();
    if WARNING.due() {
        log_warning(format!(
            "TSDB: a retention trim removed {removed} samples from a series that counted \
             {counted}; recounted from its chunks"
        ));
    }
}

/// A chunk is split only once it exceeds `max_size` by more than `max_size / SPLIT_SLACK_DIVISOR`
/// (see [`TimeSeriesChunk::should_split`]).
pub(crate) const SPLIT_SLACK_DIVISOR: usize = 4;

/// Represents a time series consisting of chunks of samples, each with a timestamp and value.
#[derive(Clone, Debug, PartialEq, GetSize)]
pub struct TimeSeries {
    /// fixed, opaque internal id used in indexing
    pub id: SeriesRef,
    /// The key this series is stored under. Runtime-only, never serialized: assigned whenever
    /// the series enters the keyspace (creation, RDB load, `RESTORE`, `TS._RESTORE`, `COPY`) and
    /// updated on `RENAME`. Empty for a series that is not stored under a key.
    pub key: Box<[u8]>,
    /// The label/value pairs
    pub labels: MetricName,
    /// Duration for which data is retained before automatic removal
    pub retention: Duration,
    /// Policy for handling duplicate samples
    pub sample_duplicates: SampleDuplicatePolicy,
    /// The chunk encoding algorithm used (Uncompressed, Gorilla, or chimp)
    pub chunk_encoding: ChunkEncoding,
    /// Optional strategy for rounding values (either by significant or decimal digits)
    pub rounding: Option<RoundingStrategy>,
    /// Target size for chunks in bytes
    pub chunk_size_bytes: usize,
    /// The time series chunks
    pub chunks: Vec<TimeSeriesChunk>,
    // meta
    /// Total number of samples in the time series
    pub total_samples: usize,
    /// The first timestamp in the time series
    pub first_timestamp: Timestamp,
    /// The last timestamp in the time series
    pub last_sample: Option<Sample>,
    /// The source series, if this is a compaction destination (see [`SeriesLink`]).
    pub src_series: Option<SeriesLink>,
    pub rules: Vec<CompactionRule>,
    /// Internal bookkeeping for current db. Simplifies event handling related to indexing.
    /// This is not part of the time series data itself, nor is it stored to rdb.
    /// `None` means the series is currently unassigned to a local db.
    pub(crate) _db: Option<i32>,
}

impl TimeSeries {
    /// Create a new empty time series.
    pub fn new() -> Self {
        TimeSeries::default()
    }

    pub fn with_options(options: TimeSeriesOptions) -> TsdbResult<Self> {
        let mut res = Self::new();
        if let Some(chunk_size) = options.chunk_size {
            validate_chunk_size(chunk_size)?;
            res.chunk_size_bytes = chunk_size;
        }

        res.chunk_encoding = options.chunk_encoding;
        res.retention = options.retention.unwrap_or_else(config::retention_period);
        res.rounding = options.rounding;
        let (max_time_delta, max_value_delta) = options.ignore.unwrap_or_default();
        res.sample_duplicates = SampleDuplicatePolicy {
            policy: options.duplicate_policy,
            max_time_delta,
            max_value_delta,
        };

        // if !options.labels.iter().any(|x| x.name == METRIC_NAME_LABEL) {
        //     return Err(TsdbError::InvalidMetric(
        //         "ERR missing metric name".to_string(),
        //     ));
        // }

        res.labels = if let Some(labels) = options.labels {
            MetricName::new(&labels)
        } else {
            MetricName::default()
        };
        res.src_series = options.src;
        res.id = next_timeseries_id();

        Ok(res)
    }

    #[cfg(test)]
    pub(crate) fn from_chunks(chunks: Vec<TimeSeriesChunk>) -> TsdbResult<Self> {
        let mut ts = TimeSeries::with_options(TimeSeriesOptions {
            ..Default::default()
        })?;
        ts.total_samples = chunks.iter().map(|c| c.len()).sum();
        ts.chunks = chunks;
        ts.update_first_last_timestamps();
        Ok(ts)
    }

    pub fn len(&self) -> usize {
        self.total_samples
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_compressed(&self) -> bool {
        self.chunk_encoding != ChunkEncoding::Uncompressed
    }

    /// Get the full metric name of the time series, including labels in Prometheus format.
    /// For example,
    ///
    /// `http_requests_total{method="POST", status="500"}`
    ///
    /// Note that for our internal purposes, we store the metric name and labels separately and
    /// assume that the labels are sorted by name.
    pub fn prometheus_metric_name(&self) -> String {
        self.labels.to_string()
    }

    pub fn label_value(&self, name: &str) -> Option<&str> {
        self.labels.get_value(name)
    }

    pub fn get_label(&self, name: &str) -> Option<InternedLabel<'_>> {
        self.labels.get_tag(name)
    }

    #[inline]
    pub(crate) fn adjust_value(&self, value: f64) -> f64 {
        self.rounding.as_ref().map_or(value, |r| r.round(value))
    }

    #[inline]
    fn make_sample(&self, ts: Timestamp, value: f64) -> Sample {
        Sample {
            value: self.adjust_value(value),
            timestamp: ts,
        }
    }

    #[inline]
    fn record_appended_sample(&mut self, sample: Sample) {
        if self.total_samples == 0 {
            self.first_timestamp = sample.timestamp;
        }
        self.last_sample = Some(sample);
        self.total_samples += 1;
    }

    pub fn add(
        &mut self,
        ts: Timestamp,
        value: f64,
        dp_override: Option<DuplicatePolicy>,
    ) -> SampleAddResult {
        self.add_reporting_insert(ts, value, dp_override).0
    }

    /// [`Self::add`], also reporting whether a sample was *inserted* — as opposed to ignored,
    /// rejected, or merged into one already stored under the duplicate policy. That is what
    /// decides whether blocked `TS.READ` readers have anything new. It is measured before the
    /// retention trim, which can drop more samples than the add inserted, so comparing
    /// `total_samples` around the whole call would miss inserts on a series with retention.
    pub fn add_reporting_insert(
        &mut self,
        ts: Timestamp,
        value: f64,
        dp_override: Option<DuplicatePolicy>,
    ) -> (SampleAddResult, bool) {
        let samples_before = self.total_samples;
        let result = self.add_deferring_retention(ts, value, dp_override);
        let inserted = self.total_samples > samples_before;
        if result.is_ok() {
            self.apply_retention();
        }
        (result, inserted)
    }

    /// [`Self::add`] without the eager retention trim.
    ///
    /// Batch writers use this so that compaction can observe the series as it was
    /// *before* this batch's trim — see [`Self::apply_retention`].
    pub(super) fn add_deferring_retention(
        &mut self,
        ts: Timestamp,
        value: f64,
        dp_override: Option<DuplicatePolicy>,
    ) -> SampleAddResult {
        let sample = self.make_sample(ts, value);

        // Retention is decided before the duplicate policy, matching RedisTimeSeries: an item
        // below the window is `TooOld` even when a sample already sits at its timestamp.
        //
        // `upsert_sample` also tests this, but only on the `ts <= first_timestamp` branch —
        // a proxy that holds solely once the trim has run. Callers that defer the trim (the
        // TS.MADD fallback for in-batch duplicates) still hold the pre-trim samples, so
        // `first_timestamp` is stale, the branch is skipped, and the stale sample answers as a
        // DUPLICATE_POLICY violation instead. `is_older_than_retention` reads the floor from
        // the last timestamp rather than the first, so it is correct either way. For an
        // append (`ts > last_ts`) it can never fire.
        if self.is_older_than_retention(ts) {
            return SampleAddResult::TooOld;
        }

        if let Some(last) = self.last_sample {
            let last_ts = last.timestamp;

            // - ts < last_ts: upsert (no validation)
            // - ts >= last_ts: validate duplicates; if ignored -> return Ignored(last_ts)
            // - ts == last_ts: if not ignored, still go to upsert
            if ts >= last_ts && !self.validate_sample(&sample, &last, dp_override).is_ok() {
                return SampleAddResult::Ignored(last_ts);
            }
            if ts <= last_ts {
                self.upsert_sample(sample, dp_override)
            } else {
                self.add_sample_internal(sample)
            }
        } else {
            self.add_sample_internal(sample)
        }
    }

    /// [`Self::add`] without the destination's `IGNORE` filter, for compaction rewriting a bucket
    /// it has already published (a back-fill, or a `TS.DEL` inside the bucket). IGNORE filters
    /// new writes, a closing bucket included; a recalculation corrects one already made, so
    /// RedisTimeSeries applies it whatever the thresholds. Filtered, the recomputed value was
    /// dropped when it landed within the thresholds of the bucket it replaced or of the one
    /// before, leaving the stale value or no bucket at all.
    pub(crate) fn add_unfiltered(
        &mut self,
        ts: Timestamp,
        value: f64,
        dp_override: Option<DuplicatePolicy>,
    ) -> SampleAddResult {
        let sample = self.make_sample(ts, value);
        if self.is_older_than_retention(ts) {
            return SampleAddResult::TooOld;
        }
        let result = match self.last_sample {
            Some(last) if ts <= last.timestamp => self.upsert_sample(sample, dp_override),
            _ => self.add_sample_internal(sample),
        };
        if result.is_ok() {
            self.apply_retention();
        }
        result
    }

    /// Apply the retention window now.
    ///
    /// Retention is applied eagerly, matching RedisTimeSeries: a new max sample
    /// advances the window, so samples that just fell outside it are dropped now
    /// rather than waiting for the background trim task. This keeps
    /// total_samples / first_timestamp (TS.INFO) consistent with what a range
    /// query returns. `trim()` is a cheap no-op when nothing expired.
    ///
    /// Callers that write a batch and then compact must defer this until after
    /// compaction: RedisTimeSeries folds a sample into its downstream bucket at
    /// write time, so trimming the source first would drop that contribution from
    /// a bucket recalculation and diverge (see `sample_merge`).
    pub(crate) fn apply_retention(&mut self) {
        if self.retention.is_zero() {
            return;
        }
        if let Err(e) = self.trim_lazily() {
            logging::log_warning(format!("TSDB: Error trimming time series: {e:?}"));
        }
    }

    /// Changes the retention window of a series that may already hold samples.
    ///
    /// The write path and the trim cron leave expired samples stored (see
    /// [`Self::trim_lazily`]) and rely on the floor to hide them, but widening the window
    /// lowers the floor. So the samples expired under the old window are dropped first:
    /// otherwise they would reappear, and how many would depend on when this node last
    /// trimmed — a primary and a replica would disagree. The floor follows the series' own
    /// last sample, so every node applying the change trims to the same point. Narrowing
    /// only raises the floor, so it skips that trim; the new window's own trim follows.
    ///
    /// If that trim fails (a boundary chunk that no longer decodes), the retention is left
    /// as it was and the error returned: applying the new window would show again the
    /// expired samples the failed trim left stored. What the trim did drop before failing
    /// was expired, so the series still reads the same.
    pub(crate) fn set_retention(&mut self, retention: Duration) -> TsdbResult {
        let lowers_floor =
            !self.retention.is_zero() && (retention.is_zero() || retention > self.retention);
        if lowers_floor {
            self.trim()?;
        }
        self.retention = retention;
        self.apply_retention();
        Ok(())
    }

    pub(crate) fn validate_sample(
        &self,
        sample: &Sample,
        last_sample: &Sample,
        on_duplicate: Option<DuplicatePolicy>,
    ) -> SampleAddResult {
        if self
            .sample_duplicates
            .is_duplicate(sample, last_sample, on_duplicate)
        {
            SampleAddResult::Ignored(last_sample.timestamp)
        } else {
            SampleAddResult::Ok(*sample)
        }
    }

    pub(super) fn add_sample_internal(&mut self, sample: Sample) -> SampleAddResult {
        let chunk = self.get_last_chunk();
        if chunk.is_full() {
            return self.handle_full_chunk(sample);
        }
        match chunk.add_sample(&sample) {
            Ok(_) => {
                self.record_appended_sample(sample);
                SampleAddResult::Ok(sample)
            }
            Err(TsdbError::CapacityFull(_)) => self.handle_full_chunk(sample),
            Err(_) => SampleAddResult::Error(error_consts::CANNOT_ADD_SAMPLE),
        }
    }

    /// (Possibly) add a new chunk and append the given sample.
    fn add_chunk_with_sample(&mut self, sample: Sample) -> TsdbResult<()> {
        // Reached only when the tail chunk is full, so the chunk we are leaving behind will
        // never be the append target again: seal it before the new one takes over.
        if let Some(sealed) = self.chunks.last_mut() {
            seal_chunk(sealed);
        }
        let mut chunk = self.create_chunk();
        chunk.add_sample(&sample)?;
        // No `shrink_to_fit` here: it would undo `push`'s doubling, so the next push would
        // reallocate and copy the whole vector again. The elements are small handles; the
        // payload slack that matters is the sealed chunk's, which `seal_chunk` returns.
        self.chunks.push(chunk);
        self.record_appended_sample(sample);

        Ok(())
    }

    /// Gives back the chunk list's capacity once it is more than twice what the list holds.
    /// Shrinking on every removal would cost a reallocation per chunk a retention series
    /// rolls over (the next append grows it straight back); at a 2x bound the waste stays
    /// within what `push`'s doubling leaves anyway.
    fn shrink_chunk_list(&mut self) {
        if self.chunks.capacity() > 2 * self.chunks.len() {
            self.chunks.shrink_to_fit();
        }
    }

    pub(super) fn append_chunk(&mut self) {
        let new_chunk = self.create_chunk();
        self.chunks.push(new_chunk);
    }

    pub(super) fn create_chunk(&mut self) -> TimeSeriesChunk {
        TimeSeriesChunk::new(self.chunk_encoding, self.chunk_size_bytes)
    }

    fn handle_full_chunk(&mut self, sample: Sample) -> SampleAddResult {
        match self.add_chunk_with_sample(sample) {
            Ok(_) => SampleAddResult::Ok(sample),
            Err(TsdbError::DuplicateSample(_)) => SampleAddResult::Duplicate,
            Err(_) => SampleAddResult::Error(error_consts::CANNOT_ADD_SAMPLE),
        }
    }

    #[inline]
    fn get_last_chunk(&mut self) -> &mut TimeSeriesChunk {
        if self.chunks.is_empty() {
            self.append_chunk();
        }
        self.chunks.last_mut().unwrap()
    }

    fn upsert_sample(
        &mut self,
        sample: Sample,
        duplicate_policy_override: Option<DuplicatePolicy>,
    ) -> SampleAddResult {
        let duplicate_policy = self
            .sample_duplicates
            .resolve_policy(duplicate_policy_override);

        let chunks_len = self.chunks.len();
        debug_assert!(chunks_len > 0, "upsert called on empty series");

        // determine the target chunk index and whether it's the last chunk
        let target_idx = if sample.timestamp <= self.first_timestamp {
            if self.is_older_than_retention(sample.timestamp) {
                return SampleAddResult::TooOld;
            }
            0
        } else {
            // On a miss the timestamp falls in a *gap* between chunks — chunks need not be
            // contiguous (a split leaves one) — and `pos` is the chunk starting after the gap:
            // the sample goes there, the same rule the bulk path uses
            // (`group_samples_by_chunk`), which keeps chunks non-overlapping. `upsert_sample` is
            // only reached for `timestamp <= last_timestamp`, so that chunk always exists; the
            // last chunk is a defensive fallback.
            let (pos, _found) = get_chunk_index(&self.chunks, sample.timestamp);
            pos.min(chunks_len - 1)
        };

        let is_last = target_idx + 1 == chunks_len;

        // obtain mutable reference to the chunk we will upsert into
        let chunk = match self.chunks.get_mut(target_idx) {
            Some(c) => c,
            None => {
                return SampleAddResult::Error("Internal error: no chunks available in upsert");
            }
        };

        // if chunk can accept the sample without splitting, do it directly
        if !chunk.should_split() {
            let (inserted, res) = chunk.upsert(sample, duplicate_policy);
            if res.is_ok() {
                self.total_samples += usize::from(inserted);
                if is_last {
                    self.update_last_sample();
                }
                self.first_timestamp = sample.timestamp.min(self.first_timestamp);
                self.split_if_grown(target_idx..target_idx + 1);
            }
            return res;
        }

        // Otherwise split the chunk and upsert into whichever half now owns the sample's
        // timestamp. `split()` keeps the lower half in `chunk` and hands back the upper half,
        // so upserting blindly into the new chunk would miss an existing sample left behind in
        // the lower half: the duplicate policy would not fire and the timestamp would end up
        // stored in both chunks, breaking the ascending-timestamp invariant.
        match chunk.split() {
            Ok(mut new_chunk) => {
                // An empty upper half (splitting a single-sample chunk) owns nothing.
                let into_new =
                    new_chunk.len() > 0 && sample.timestamp >= new_chunk.first_timestamp();
                let (inserted, res) = if into_new {
                    new_chunk.upsert(sample, duplicate_policy)
                } else {
                    chunk.upsert(sample, duplicate_policy)
                };
                // `chunk`'s borrow ends here; `self` is usable again below.

                // Re-insert the upper half even when the upsert failed: `split()` already moved
                // those samples out of `chunk`, so dropping it here would lose them. The split
                // itself only redistributes samples, so it leaves `total_samples` unchanged.
                if new_chunk.len() > 0 {
                    let insert_at = self
                        .chunks
                        .partition_point(|c| c.first_timestamp() <= new_chunk.first_timestamp());
                    self.chunks.insert(insert_at, new_chunk);
                }

                if !res.is_ok() {
                    return res;
                }

                // No retention trim here: every caller applies it after the add (see
                // `add_deferring_retention`). Splitting halves the head chunk's span, which can
                // make its expired prefix due, so a trim here could drop more samples than this
                // insert adds — hiding the insert from the count comparisons that wake
                // `TS.READ` readers, and trimming ahead of batch compaction.
                self.total_samples += usize::from(inserted);
                // The insert above shifts chunk positions, so recompute both ends rather than
                // relying on the pre-split `is_last`.
                self.update_first_last_timestamps();
                // The sample went into one of the two halves, which sit side by side.
                self.split_if_grown(target_idx..target_idx + 2);

                SampleAddResult::Ok(sample)
            }
            Err(_) => SampleAddResult::Error(error_consts::CHUNK_SPLIT),
        }
    }

    /// After an upsert into the chunks at `touched`: split as a merge would if one grew past
    /// [`TimeSeriesChunk::should_split`]. An insert into the middle of a compressed chunk re-encodes the
    /// samples after it as well, so one sample can grow a chunk by more than a sample's worth
    /// — 70 bytes on a 48-byte Gorilla budget — and the pre-insert `should_split` cannot see
    /// that coming. The sample is stored either way, so a failed split only leaves the chunk
    /// oversized and is logged, as after a merge.
    fn split_if_grown(&mut self, touched: std::ops::Range<usize>) {
        let end = touched.end.min(self.chunks.len());
        let start = touched.start.min(end);
        if !self.chunks[start..end]
            .iter()
            .any(TimeSeriesChunk::should_split)
        {
            return;
        }
        if let Err(e) = self.split_chunks_if_needed() {
            let key = crate::common::context::key_for_display(&self.key);
            logging::log_warning(format!("TSDB: failed to split chunks for key '{key}': {e}"));
        }
    }

    /// Splits until no chunk [`should_split`](TimeSeriesChunk::should_split). One merge can grow
    /// a chunk to many times its budget (a `TS.MADD` backfilling a whole batch into one chunk's
    /// span), and a single halving left it that way, so a stored chunk had no size bound at all.
    /// Each pass halves every oversized chunk's sample count, so the loop ends within
    /// `log2(len)` passes; the RDB loader's chunk-size limit relies on it. A chunk whose stream
    /// does not decode is left whole, as the load left it, and is not an error.
    pub(crate) fn split_chunks_if_needed(&mut self) -> TsdbResult<()> {
        // Almost every merge ends here with nothing to split: decide that with a scan
        // before entering a parallel section. After that, only the halves a pass produced
        // can still be oversized, so each pass reports how many are, and no pass rescans.
        let mut to_split = self.chunks.iter().filter(|c| c.should_split()).count();
        while to_split > 0 {
            to_split = self.split_oversized_chunks(to_split)?;
        }
        Ok(())
    }

    /// Halves every chunk that [`should_split`](TimeSeriesChunk::should_split), once, and
    /// returns how many of the halves still should. `to_split` is how many chunks need it,
    /// which sizes the parallel section.
    fn split_oversized_chunks(&mut self, to_split: usize) -> TsdbResult<usize> {
        let errored: AtomicBool = AtomicBool::new(false);
        let still_oversized = AtomicUsize::new(0);
        let count_oversized = |lower: &TimeSeriesChunk, upper: &TimeSeriesChunk| {
            let n = usize::from(lower.should_split()) + usize::from(upper.should_split());
            if n > 0 {
                still_oversized.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
            }
        };

        // A chunk whose split fails stays as it is, oversized, while the others are still split
        // and kept; the error only reports that one did not. A chunk whose stream does not
        // decode is not an error here: the load kept it whole on purpose (it counted it as
        // `UNSPLITTABLE_CHUNKS_KEPT`), so failing on it would fail every later merge and defrag
        // of the series and log each time.
        // A split re-encodes two half chunks (~thousands of samples), so a
        // handful of them is worth the pool; one is not.
        let note_failed_split = |err: &TsdbError| {
            if !matches!(err, TsdbError::DecodingError(_)) {
                errored.store(true, std::sync::atomic::Ordering::Relaxed);
            }
        };
        let mut new_chunks = if self.is_compressed() {
            self.chunks
                .par_mut_rayon()
                .num_threads(request_par_threads(to_split, to_split * SPLIT_WORK))
                .filter(|c| c.should_split())
                .flat_map(|chunks| {
                    match chunks.split() {
                        Ok(mut split_chunk) => {
                            // `split` re-encodes both halves from scratch, so both arrive with a
                            // doubling-grown buffer around half a chunk of data.
                            seal_chunk(chunks);
                            seal_chunk(&mut split_chunk);
                            count_oversized(chunks, &split_chunk);
                            Some(split_chunk)
                        }
                        Err(err) => {
                            note_failed_split(&err);
                            None
                        }
                    }
                })
                .collect::<Vec<_>>()
        } else {
            let mut new_chunks = Vec::with_capacity(std::cmp::max(2, self.chunks.len() / 6));
            for c in self.chunks.iter_mut().filter(|c| c.should_split()) {
                match c.split() {
                    Ok(mut split_chunk) => {
                        seal_chunk(c);
                        seal_chunk(&mut split_chunk);
                        count_oversized(c, &split_chunk);
                        new_chunks.push(split_chunk);
                    }
                    Err(err) => note_failed_split(&err),
                }
            }
            new_chunks
        };

        if !new_chunks.is_empty() {
            // Each split leaves the source chunk holding the lower half (first_timestamp
            // unchanged) and yields the upper half as a new chunk, so `self.chunks` stays
            // sorted and `new_chunks` forms a second, non-overlapping sorted run. Merge the
            // two ordered runs in O(n) instead of re-sorting the whole vector (O(n log n)).
            //
            // `new_chunks` is produced in source order by the serial path; sort defensively
            // (k = number of full chunks, tiny) so the parallel path can't violate the
            // merge precondition.
            new_chunks.sort_by_key(|chunk| chunk.first_timestamp());

            let existing = std::mem::take(&mut self.chunks);
            let mut merged = Vec::with_capacity(existing.len() + new_chunks.len());

            let mut a = existing.into_iter().peekable();
            let mut b = new_chunks.into_iter().peekable();
            loop {
                match (a.peek(), b.peek()) {
                    (Some(x), Some(y)) => {
                        if x.first_timestamp() <= y.first_timestamp() {
                            merged.push(a.next().unwrap());
                        } else {
                            merged.push(b.next().unwrap());
                        }
                    }
                    (Some(_), None) => merged.push(a.next().unwrap()),
                    (None, Some(_)) => merged.push(b.next().unwrap()),
                    (None, None) => break,
                }
            }
            self.chunks = merged;
        }

        if errored.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(TsdbError::ChunkSplitError);
        }

        Ok(still_oversized.into_inner())
    }

    pub(super) fn recalculate_total_samples(&mut self) {
        self.total_samples = self.chunks.iter().map(|c| c.len()).sum();
    }

    /// Merges a collection of samples into the time series.
    ///
    /// This function efficiently groups samples by the chunks they would belong to
    /// and applies the appropriate duplicate policy when merging. If samples are split across
    /// multiple chunks, they are processed (mostly) in parallel to optimize performance.
    ///
    /// ## Note
    ///
    /// `samples` **must** be sorted by timestamp.
    ///
    /// ### Arguments
    ///
    /// * `samples` - A slice of samples to merge into the time series
    /// * `policy_override` - Optional override for the duplicate policy to use when merging
    ///
    /// ### Returns
    ///
    /// A result containing a vector of `SampleAddResult` with the outcome for each sample.
    ///
    pub fn merge_samples(
        &mut self,
        samples: &[Sample],
        policy_override: Option<DuplicatePolicy>,
    ) -> TsdbResult<Vec<SampleAddResult>> {
        let results = self.merge_samples_deferring_retention(samples, policy_override);
        // Eager retention trim, as in `add` — a batch can advance the window too.
        self.apply_retention();
        Ok(results)
    }

    /// [`Self::merge_samples`] without the eager retention trim, for callers that
    /// compact afterwards and must do so against the pre-trim series (see
    /// [`Self::apply_retention`]).
    pub(super) fn merge_samples_deferring_retention(
        &mut self,
        samples: &[Sample],
        policy_override: Option<DuplicatePolicy>,
    ) -> Vec<SampleAddResult> {
        merge_samples(self, samples, policy_override)
    }

    /// The samples between `start_time` and `end_time` (both inclusive), oldest first.
    ///
    /// A chunk whose samples cannot be read fails the read. A decode error part-way through a
    /// chunk does not: like every range read, the chunk's samples stop there and the error is
    /// counted (`chunk_decode_errors_total`).
    pub fn get_range(&self, start_time: Timestamp, end_time: Timestamp) -> TsdbResult<Vec<Sample>> {
        let start_time = start_time.max(self.get_min_timestamp());
        if start_time > end_time {
            return Ok(Vec::new());
        }
        if self.is_empty() || !self.overlaps(start_time, end_time) {
            return Ok(Vec::new());
        }
        let Some(range) = self.get_chunk_index_bounds(start_time, end_time) else {
            return Ok(Vec::new());
        };
        let (start_index, end_index) = range;
        let chunks = &self.chunks[start_index..=end_index];
        if chunks.len() < PARALLEL_RANGE_MIN_CHUNKS || on_pool_worker() {
            // Decode on this thread when the range is small, or when the caller
            // is already a pool worker — a fan-out across series, where a
            // nested scope per series costs more than it parallelizes (and its
            // ordered merge frees a medium block per series, which the
            // allocator hands back to the OS). One presized buffer also
            // replaces a growth-by-doubling `collect` per chunk plus a
            // concatenating copy. Chunks are ordered and disjoint, so appending
            // in chunk order is already sorted.
            //
            // The estimate comes from persisted sample counts, which a corrupt RDB can make
            // absurd, so the reservation is fallible, as in the chunks' own `get_range`.
            let capacity = chunks
                .iter()
                .map(|chunk| estimate_range_len(chunk, start_time, end_time))
                .fold(0usize, usize::saturating_add);
            let mut samples = Vec::new();
            samples.try_reserve_exact(capacity).map_err(|e| {
                TsdbError::DecodingError(format!(
                    "cannot reserve {capacity} samples for a range read: {e}"
                ))
            })?;
            for chunk in chunks {
                samples.extend(chunk.range_iter(start_time, end_time));
            }
            return Ok(samples);
        }
        // In timestamp order as read: chunks are disjoint and ascending, and the pool's
        // `collect` keeps input order.
        get_range_parallel(chunks, start_time, end_time)
    }

    /// Bounds on how many samples [`Self::get_range`] returns for this range, without decoding
    /// anything: the chunks inside the range count towards both, and a chunk the range only
    /// partly covers counts towards the upper bound alone.
    pub fn sample_count_bounds(&self, start: Timestamp, end: Timestamp) -> (usize, usize) {
        let start = start.max(self.get_min_timestamp());
        if start > end || !self.overlaps(start, end) {
            return (0, 0);
        }
        let Some((start_index, end_index)) = self.get_chunk_index_bounds(start, end) else {
            return (0, 0);
        };
        self.chunks[start_index..=end_index]
            .iter()
            .fold((0, 0), |(lower, upper), chunk| {
                let inside = chunk.first_timestamp() >= start && chunk.last_timestamp() <= end;
                (
                    lower + if inside { chunk.len() } else { 0 },
                    upper + chunk.len(),
                )
            })
    }

    /// At most how many samples a read of `[start, end]` decodes before reaching `start`:
    /// compressed chunks decode from their beginning, so the chunk the range starts in, when
    /// it starts earlier. An uncompressed chunk seeks instead, so this is an upper bound.
    pub(crate) fn leading_decode_bound(&self, start: Timestamp, end: Timestamp) -> usize {
        let start = start.max(self.get_min_timestamp());
        if start > end || !self.overlaps(start, end) {
            return 0;
        }
        match self.get_chunk_index_bounds(start, end) {
            Some((first, _)) if self.chunks[first].first_timestamp() < start => {
                self.chunks[first].len()
            }
            _ => 0,
        }
    }

    /// How many samples [`Self::get_range`] returns for this range, stopping at `stop_at`.
    ///
    /// Only a chunk the range partly covers is decoded, so this reads at most the two chunks at
    /// the ends of the range. Compressed chunks decode from their start, so a narrow range can
    /// read a whole chunk to count one sample: `None` if that takes more than `max_scanned`
    /// decoded samples.
    pub fn count_samples_in_range(
        &self,
        start: Timestamp,
        end: Timestamp,
        stop_at: usize,
        max_scanned: usize,
    ) -> Option<usize> {
        let start = start.max(self.get_min_timestamp());
        if start > end || !self.overlaps(start, end) {
            return Some(0);
        }
        let Some((start_index, end_index)) = self.get_chunk_index_bounds(start, end) else {
            return Some(0);
        };
        let mut count = 0;
        let mut scanned = 0;
        for chunk in &self.chunks[start_index..=end_index] {
            if chunk.first_timestamp() >= start && chunk.last_timestamp() <= end {
                count += chunk.len();
            } else if chunk.first_timestamp() <= end && chunk.last_timestamp() >= start {
                for sample in chunk.iter() {
                    if sample.timestamp > end {
                        break;
                    }
                    if scanned == max_scanned {
                        return None;
                    }
                    scanned += 1;
                    count += usize::from(sample.timestamp >= start);
                    if count >= stop_at {
                        return Some(stop_at);
                    }
                }
            }
            if count >= stop_at {
                return Some(stop_at);
            }
        }
        Some(count)
    }

    pub fn get_sample(&self, start_time: Timestamp) -> ValkeyResult<Option<Sample>> {
        if self.is_empty() {
            return Ok(None);
        }
        let (index, found) = get_chunk_index(&self.chunks, start_time);
        if found {
            let chunk = &self.chunks[index];
            let mut samples = chunk
                .get_range(start_time, start_time)
                .map_err(|_e| ValkeyError::Str(error_consts::ERROR_FETCHING_SAMPLE))?;
            Ok(samples.pop())
        } else {
            Ok(None)
        }
    }

    /// The stored samples at `timestamps`, which must be ascending, oldest first.
    pub fn samples_by_timestamps(&self, timestamps: &[Timestamp]) -> TsdbResult<Vec<Sample>> {
        if self.is_empty() || timestamps.is_empty() {
            return Ok(vec![]);
        }
        // The compressed chunks match against the timestamps in one forward pass.
        debug_assert!(timestamps.is_sorted(), "timestamps out of order");

        struct ChunkMeta<'a> {
            chunk: &'a TimeSeriesChunk,
            timestamps: SmallVec<[Timestamp; 6]>,
        }

        // Ascending timestamps visit the chunks in order, so the groups come out in chunk
        // order, and with them the samples.
        let mut metas: Vec<ChunkMeta> = Vec::new();
        let mut last_index = None;
        for &ts in timestamps {
            let (index, found) = get_chunk_index(&self.chunks, ts);
            if !found || index >= self.chunks.len() {
                continue;
            }
            if last_index != Some(index) {
                metas.push(ChunkMeta {
                    chunk: &self.chunks[index],
                    timestamps: SmallVec::new(),
                });
                last_index = Some(index);
            }
            metas.last_mut().expect("pushed above").timestamps.push(ts);
        }

        #[inline]
        fn meta_fetch(meta: &ChunkMeta) -> TsdbResult<Vec<Sample>> {
            meta.chunk.samples_by_timestamps(&meta.timestamps)
        }

        match metas.as_slice() {
            [] => Ok(vec![]),
            [meta] => meta_fetch(meta),
            // `collect` keeps input order.
            metas => metas
                .par_rayon()
                .num_threads(request_par_threads(
                    metas.len(),
                    metas.iter().map(|m| m.chunk.len()).sum(),
                ))
                .map(meta_fetch)
                .into_fallible()
                .flat_map(|r| r)
                .collect(),
        }
    }

    pub fn iter(&self) -> SeriesSampleIterator<'_> {
        self.range_iter(self.first_timestamp, self.last_timestamp())
    }

    /// Timestamp of the earliest sample inside the retention window.
    ///
    /// `first_timestamp` is the earliest *stored* sample, which with retention can be an
    /// expired one the write path has not trimmed yet (see [`Self::trim_lazily`]).
    pub fn visible_first_timestamp(&self) -> Timestamp {
        let min_timestamp = self.get_min_timestamp();
        if self.first_timestamp >= min_timestamp {
            return self.first_timestamp;
        }
        self.range_iter(min_timestamp, self.last_timestamp())
            .next()
            .map_or(self.first_timestamp, |sample| sample.timestamp)
    }

    /// Number of samples inside the retention window; `total_samples` also counts expired
    /// samples the write path has not trimmed yet (see [`Self::trim_lazily`]).
    pub fn visible_total_samples(&self) -> usize {
        let min_timestamp = self.get_min_timestamp();
        if self.first_timestamp >= min_timestamp {
            return self.total_samples;
        }
        let expired: usize = self
            .chunks
            .iter()
            .take_while(|chunk| chunk.first_timestamp() < min_timestamp)
            .map(|chunk| {
                if chunk.last_timestamp() < min_timestamp {
                    chunk.len()
                } else {
                    chunk
                        .range_iter(chunk.first_timestamp(), min_timestamp - 1)
                        .count()
                }
            })
            .sum();
        self.total_samples.saturating_sub(expired)
    }

    pub fn range_iter(&self, start: Timestamp, end: Timestamp) -> SeriesSampleIterator<'_> {
        let start = start.max(self.get_min_timestamp());
        SeriesSampleIterator::over_chunks(&self.chunks, start, end, false)
    }

    /// Samples in the chunks `[start, end]` touches, without copying or decoding them: what
    /// [`RangeSnapshot::estimated_samples`] would report for the same window.
    pub fn estimated_range_samples(&self, start: Timestamp, end: Timestamp) -> usize {
        let start = start.max(self.get_min_timestamp());
        if start > end || !self.overlaps(start, end) {
            return 0;
        }
        self.get_chunk_index_bounds(start, end)
            .map_or(0, |(first, last)| {
                self.chunks[first..=last].iter().map(|c| c.len()).sum()
            })
    }

    /// Copy the chunks `[start, end]` touches, for decoding after this series
    /// is no longer borrowed. See [`RangeSnapshot`].
    pub fn snapshot_range(&self, start: Timestamp, end: Timestamp) -> RangeSnapshot {
        self.snapshot_range_keeping(start, end, SnapshotKeep::All)
    }

    /// [`Self::snapshot_range`], copying no more chunks than `keep` can reach: the copy
    /// runs under the lock, and a COUNT that only reads one end of the window has no use
    /// for the rest of it.
    pub fn snapshot_range_keeping(
        &self,
        start: Timestamp,
        end: Timestamp,
        keep: SnapshotKeep,
    ) -> RangeSnapshot {
        let (start, chunks) = self.range_chunks(start, end);
        RangeSnapshot {
            start,
            end,
            chunks: keep.trim(chunks, start, end).to_vec(),
            series_extent: (!self.is_empty())
                .then(|| (self.first_timestamp, self.last_timestamp())),
            series_total_samples: self.total_samples,
            floor: self.get_min_timestamp(),
            whole: false,
        }
    }

    /// The chunks holding a visible sample at any of `timestamps`, by index, ascending and
    /// each once. Reads chunk bounds only.
    fn chunks_holding(&self, timestamps: &[Timestamp]) -> Vec<usize> {
        if self.is_empty() {
            return Vec::new();
        }
        let floor = self.get_min_timestamp();
        let mut indexes: Vec<usize> = timestamps
            .iter()
            .filter(|&&ts| ts >= floor)
            .filter_map(|&ts| {
                let index = self
                    .chunks
                    .partition_point(|chunk| chunk.last_timestamp() < ts);
                let chunk = self.chunks.get(index)?;
                (!chunk.is_empty() && chunk.first_timestamp() <= ts).then_some(index)
            })
            .collect();
        indexes.sort_unstable();
        indexes.dedup();
        indexes
    }

    /// How many samples looking up `timestamps` decodes, at most: every sample of each chunk
    /// holding one of them, since a compressed chunk decodes from its start.
    pub(crate) fn named_decode_bound(&self, timestamps: &[Timestamp]) -> usize {
        self.chunks_holding(timestamps)
            .into_iter()
            .map(|index| self.chunks[index].len())
            .sum()
    }

    /// A copy of the chunks holding a visible sample at any of `timestamps`, in or out of
    /// `[start, end]`, for looking them up off the main thread
    /// ([`RangeSnapshot::named_samples`]).
    pub(crate) fn snapshot_named_chunks(
        &self,
        start: Timestamp,
        end: Timestamp,
        timestamps: &[Timestamp],
    ) -> RangeSnapshot {
        let floor = self.get_min_timestamp();
        RangeSnapshot {
            start: start.max(floor),
            end,
            chunks: self
                .chunks_holding(timestamps)
                .into_iter()
                .map(|index| self.chunks[index].clone())
                .collect(),
            series_extent: (!self.is_empty())
                .then(|| (self.first_timestamp, self.last_timestamp())),
            series_total_samples: self.total_samples,
            floor,
            whole: false,
        }
    }

    /// [`Self::snapshot_range`] that also copies every visible chunk outside the window, for
    /// a reader that looks past it ([`RangeSnapshot::whole_series_samples`]). Reads of the
    /// window seek to it, so the extra chunks cost them nothing.
    pub(crate) fn snapshot_range_with_history(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> RangeSnapshot {
        let floor = self.get_min_timestamp();
        let chunks = if self.is_empty() {
            Vec::new()
        } else {
            match self.get_chunk_index_bounds(floor, self.last_timestamp()) {
                Some((first, last)) => self.chunks[first..=last].to_vec(),
                None => Vec::new(),
            }
        };
        RangeSnapshot {
            start: start.max(floor),
            end,
            chunks,
            series_extent: (!self.is_empty())
                .then(|| (self.first_timestamp, self.last_timestamp())),
            series_total_samples: self.total_samples,
            floor,
            whole: true,
        }
    }

    /// What [`Self::snapshot_range`] would copy for `[start, end]`, in
    /// [`RangeSnapshot::copied_bytes`], without copying it: a chunk-index
    /// search, so a batched read can size a lock hold before taking the copy.
    pub fn range_copy_bytes(&self, start: Timestamp, end: Timestamp) -> usize {
        chunk_copy_bytes(self.range_chunks(start, end).1)
    }

    /// The chunks overlapping `[start, end]`, and `start` clamped to the
    /// retention floor, as `range_iter` clamps it.
    fn range_chunks(&self, start: Timestamp, end: Timestamp) -> (Timestamp, &[TimeSeriesChunk]) {
        let start = start.max(self.get_min_timestamp());
        if start > end || self.is_empty() || !self.overlaps(start, end) {
            return (start, &[]);
        }
        let chunks = match self.get_chunk_index_bounds(start, end) {
            Some((first, last)) => &self.chunks[first..=last],
            None => &[],
        };
        (start, chunks)
    }

    /// Return the latest visible sample in the inclusive range `[start, end]`.
    ///
    /// Instant PromQL selectors need one sample, not a materialized lookback
    /// range. Walk chunks from newest to oldest so the common case returns the
    /// cached last sample from the newest matching chunk without decoding older
    /// chunks or allocating a range result.
    pub fn last_sample_in_range(&self, start: Timestamp, end: Timestamp) -> Option<Sample> {
        let start = start.max(self.get_min_timestamp());
        if start > end {
            return None;
        }

        // The series head decides the answer whenever it is not past `end`: it is the newest
        // sample there is, so either it lands in the window or the window is entirely ahead of
        // the series and nothing matches. That covers the dominant instant-selector shape
        // (`end` at or after now) without touching a chunk at all.
        if let Some(last) = self.last_sample
            && last.timestamp <= end
        {
            return (last.timestamp >= start).then_some(last);
        }

        for chunk in self.chunks.iter().rev() {
            if chunk.first_timestamp() > end {
                continue;
            }
            if chunk.last_timestamp() < start {
                break;
            }
            if chunk.last_timestamp() <= end {
                return chunk.last_sample();
            }
            if let Some(sample) = chunk.range_iter(start, end).last() {
                return Some(sample);
            }
        }

        None
    }

    /// Iterate the samples physically stored in `[start, end]`, **without** clamping `start`
    /// to the current retention window the way [`Self::range_iter`] does.
    ///
    /// Compaction recalculation needs the clamp to be explicit rather than implicit. Every write
    /// runs the retention trim only after compaction, and a batch is applied as one sorted run,
    /// so this series' *current* window is not the one that was in force when a given item would
    /// have been applied sequentially. `handle_mixed_batch_compaction` therefore reconstructs
    /// the floor per back-filled item and clamps `start` itself. Query paths keep
    /// [`Self::range_iter`] — an untrimmed but expired sample must stay invisible to reads.
    pub(super) fn stored_range_iter(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> SeriesSampleIterator<'_> {
        SeriesSampleIterator::new(self, start, end, false)
    }

    /// The last non-NaN sample stored in `[min_ts, before)`: the baseline a counter rule carries
    /// into the bucket that starts at `before`.
    pub(super) fn last_value_before(&self, before: Timestamp, min_ts: Timestamp) -> Option<Sample> {
        if before <= min_ts {
            return None;
        }
        SeriesSampleIterator::new(self, min_ts, before - 1, true).find(|s| !s.value.is_nan())
    }

    /// The first non-NaN sample stored after `after`.
    pub(super) fn first_value_after(&self, after: Timestamp) -> Option<Sample> {
        let start = after.checked_add(1)?;
        SeriesSampleIterator::new(self, start, Timestamp::MAX, false).find(|s| !s.value.is_nan())
    }

    pub fn overlaps(&self, start_ts: Timestamp, end_ts: Timestamp) -> bool {
        !self.is_empty() && self.last_timestamp() >= start_ts && self.first_timestamp <= end_ts
    }

    /// Whether the span reads can see — from the retention floor to the last sample — meets
    /// `[start_ts, end_ts]`. [`Self::overlaps`] with its start clamped to retention, so an
    /// expired sample the write path has not trimmed yet does not count.
    ///
    /// O(1) and decodes nothing, unlike [`Self::has_samples_in_range`], which it bounds from
    /// above: it differs only where the window falls in a gap between visible samples,
    /// including the stretch from the retention floor to the first one while an expired
    /// prefix is still stored.
    pub fn overlaps_retained(&self, start_ts: Timestamp, end_ts: Timestamp) -> bool {
        !self.is_empty()
            && self.last_timestamp() >= start_ts
            && self.first_timestamp.max(self.get_min_timestamp()) <= end_ts
    }

    pub fn is_older_than_retention(&self, timestamp: Timestamp) -> bool {
        if self.retention.is_zero() {
            return false;
        }
        let min_ts = self.get_min_timestamp();
        timestamp < min_ts
    }

    /// Remove chunks that lie *entirely* outside the retention window, i.e. whose
    /// newest sample is older than `min_timestamp`. The boundary is strict: a
    /// sample at exactly `min_timestamp` is retained (a series with retention R
    /// keeps `timestamp >= lastTimestamp - R`), so a chunk whose last sample is
    /// `min_timestamp` is kept and trimmed partially by the caller.
    pub(super) fn remove_expired_chunks(&mut self, min_timestamp: Timestamp) -> usize {
        // Chunks are ordered and disjoint, so the expired ones are a prefix. The lazy write
        // path lands here on every append while the head chunk holds an untrimmed expired
        // prefix, so this must not walk the whole chunk list.
        let expired = self
            .chunks
            .iter()
            .take_while(|chunk| chunk.last_timestamp() < min_timestamp)
            .count();
        if expired == 0 {
            return 0;
        }
        let deleted_count = self.chunks.drain(..expired).map(|chunk| chunk.len()).sum();
        self.shrink_chunk_list();
        deleted_count
    }

    /// Physically removes every sample older than the retention window.
    ///
    /// Exact, and for a compressed head chunk expensive: dropping a prefix re-encodes the
    /// whole chunk. The write path uses [`Self::trim_lazily`]; this is for the places that
    /// need the prefix gone — defrag, the trim cron, and deletes (see [`Self::remove_range`]).
    pub(super) fn trim(&mut self) -> TsdbResult<usize> {
        self.trim_expired(true)
    }

    /// Whether a stored sample is older than the retention floor: what [`Self::trim`] would drop.
    /// The write path trims lazily and the floor follows the last sample, so a series can hold
    /// such samples until the background trim reaches it.
    pub(crate) fn has_expired_samples(&self) -> bool {
        !self.retention.is_zero()
            && !self.is_empty()
            && self.first_timestamp < self.get_min_timestamp()
    }

    /// Removes expired samples on the write path.
    ///
    /// Whole expired chunks go at once. A compressed head chunk that is only partly expired
    /// is re-encoded only once a quarter of its time span has expired: re-encoding it on
    /// every append (in steady state one sample expires per append) cost the whole chunk per
    /// TS.ADD — ~37 µs for Chimp against ~80 ns without retention. Deferring it amortizes the
    /// re-encode over many appends, at the price of keeping some expired samples in the head
    /// chunk. Those are invisible: reads clamp to [`Self::get_min_timestamp`], and TS.INFO
    /// reports [`Self::visible_first_timestamp`] and [`Self::visible_total_samples`]. So with
    /// retention, `first_timestamp` and `total_samples` describe what is *stored*, not what is
    /// live.
    pub(super) fn trim_lazily(&mut self) -> TsdbResult<usize> {
        self.trim_expired(false)
    }

    fn trim_expired(&mut self, force: bool) -> TsdbResult<usize> {
        let min_timestamp = self.get_min_timestamp();
        if self.first_timestamp >= min_timestamp {
            return Ok(0);
        }

        let mut deleted_count = self.remove_expired_chunks(min_timestamp);

        // Handle the boundary chunk: drop only samples strictly older than the
        // retention window. `remove_range` is inclusive, so the upper bound is
        // `min_timestamp - 1` — the sample at `min_timestamp` itself is retained.
        // A failed `remove_range` leaves the chunk as it was.
        let mut result = Ok(());
        if let Some(chunk) = self.chunks.first_mut()
            && chunk.first_timestamp() < min_timestamp
            && (force || head_trim_due(chunk, min_timestamp))
        {
            match chunk.remove_range(0, min_timestamp - 1) {
                Ok(count) => deleted_count += count,
                Err(_) => result = Err(TsdbError::RemoveRangeError),
            }
        }

        // The whole chunks dropped above are gone even when the boundary trim failed, so
        // the bookkeeping has to follow either way. A count below what was removed has drifted
        // from the chunks; recount rather than wrap (debug builds would panic on the main
        // thread, release builds report ~`usize::MAX` samples).
        match self.total_samples.checked_sub(deleted_count) {
            Some(remaining) => self.total_samples = remaining,
            None => {
                let counted = self.total_samples;
                self.recalculate_total_samples();
                note_sample_count_drift(counted, deleted_count);
            }
        }

        if deleted_count > 0 {
            // Update first_timestamp and last_timestamp
            self.update_first_last_timestamps();
        }

        result.map(|()| deleted_count)
    }

    pub fn remove_range(&mut self, start_ts: Timestamp, end_ts: Timestamp) -> TsdbResult<usize> {
        if start_ts > end_ts {
            return Ok(0);
        }

        // With retention, drop the untrimmed expired prefix first (see `trim_lazily`). The
        // retention floor follows the last sample, so a delete that removes the live tail
        // would otherwise pull the floor back and resurrect it. Expired samples are not part
        // of the series, so they are neither deleted nor counted here.
        let start_ts = if self.retention.is_zero() {
            start_ts
        } else {
            self.trim()?;
            start_ts.max(self.get_min_timestamp())
        };
        if start_ts > end_ts {
            return Ok(0);
        }

        fn remove_internal(
            chunk: &mut TimeSeriesChunk,
            start_ts: Timestamp,
            end_ts: Timestamp,
        ) -> TsdbResult<usize> {
            // Should we delete the entire chunk?
            if chunk.is_contained_by_range(start_ts, end_ts) {
                let count = chunk.len();
                chunk.clear();
                Ok(count)
            } else {
                // handle partial deletion
                chunk.remove_range(start_ts, end_ts)
            }
        }

        let Some((start_index, end_index)) = self.get_chunk_index_bounds(start_ts, end_ts) else {
            return Ok(0);
        };

        let is_compressed = self.is_compressed();

        let mut chunks = self.chunks.as_mut_slice();
        chunks = &mut chunks[start_index..=end_index];

        let removed = match (is_compressed, chunks) {
            (_, []) => Ok(0),
            (false, many) => many.iter_mut().try_fold(0, |deleted, chunk| {
                Ok(deleted + remove_internal(chunk, start_ts, end_ts)?)
            }),
            (true, [one]) => remove_internal(one, start_ts, end_ts),
            (true, many) => {
                let threads = request_par_threads(many.len(), many.iter().map(|c| c.len()).sum());
                many.into_par_rayon()
                    .num_threads(threads)
                    .map(|chunk| remove_internal(chunk, start_ts, end_ts))
                    .into_fallible()
                    .sum()
            }
        };

        // Remove empty chunks, also when a chunk failed: the ones before it may have been
        // cleared, and an empty chunk left in place misdirects the binary chunk search.
        let saved_len = self.chunks.len();
        self.chunks.retain(|chunk| !chunk.is_empty());
        if self.chunks.len() < saved_len {
            self.shrink_chunk_list();
        }

        // Update metadata. After a failure the chunks that succeeded have still lost their
        // samples, but how many is unknown, so count what is left.
        match removed {
            Ok(deleted) => {
                self.total_samples = self.total_samples.saturating_sub(deleted);
                self.update_first_last_timestamps();
                Ok(deleted)
            }
            Err(e) => {
                self.total_samples = self.chunks.iter().map(|c| c.len()).sum();
                self.update_first_last_timestamps();
                Err(e)
            }
        }
    }

    /// Checks if the time series has at least one sample in the given time range.
    ///
    /// ## Arguments
    ///
    /// * `start_time` - Start timestamp (inclusive)
    /// * `end_time` - End timestamp (inclusive)
    ///
    /// ## Returns
    ///
    /// `true` if at least one sample exists in the given range, `false` otherwise
    pub fn has_samples_in_range(&self, start_time: Timestamp, end_time: Timestamp) -> bool {
        // Check if the time series could possibly have samples in the range
        if !self.overlaps(start_time, end_time) {
            return false;
        }

        // Find the actual min timestamp accounting for retention
        let min_timestamp = self.get_min_timestamp().max(start_time);

        // Get chunk index bounds for the range
        let Some((start_index, end_index)) = self.get_chunk_index_bounds(min_timestamp, end_time)
        else {
            return false;
        };

        // Check if any chunk in the range has samples within the time range
        let chunks = &self.chunks[start_index..=end_index];

        // Do NOT use parallel iteration here. This method can be called from within
        // another parallel iterator (e.g., in `filter_series_by_date_range`),
        // and nested parallelism can lead to deadlocks if the pool it runs on is
        // exhausted. A sequential check is safer and the performance
        // impact is minimal for a single series's chunks.
        chunks
            .iter()
            .any(|c| c.has_samples_in_range(min_timestamp, end_time))
    }

    pub fn increment_sample_value(
        &mut self,
        timestamp: Option<Timestamp>,
        delta: f64,
    ) -> ValkeyResult<SampleAddResult> {
        if delta.is_nan() {
            return Err(ValkeyError::Str(error_consts::INVALID_INCREMENT_VALUE));
        }
        // if we have at least one sample, increment the last one
        let (timestamp, last_ts, value) = if let Some(sample) = self.last_sample {
            if sample.value.is_nan() {
                return Err(ValkeyError::Str(
                    error_consts::CANNOT_INCREMENT_DECREMENT_NAN,
                ));
            }
            let last_ts = sample.timestamp;
            let ts = timestamp.unwrap_or(last_ts);
            let value = sample.value + delta;
            (ts, last_ts, value)
        } else {
            let ts = timestamp.unwrap_or_else(current_time_millis);
            (ts, ts, delta)
        };

        if timestamp < last_ts {
            return Err(ValkeyError::Str(
                "TSDB: timestamp must be equal to or higher than the maximum existing timestamp",
            ));
        }

        // todo: should we add a flag to skip adjust_value()?
        Ok(self.add(timestamp, value, Some(DuplicatePolicy::KeepLast)))
    }

    pub(super) fn update_first_last_timestamps(&mut self) {
        if let Some(first_chunk) = self.chunks.first() {
            self.first_timestamp = first_chunk.first_timestamp();
        } else {
            self.first_timestamp = 0;
        }

        if let Some(last_chunk) = self.chunks.last() {
            self.last_sample = last_chunk.last_sample();
        } else {
            self.last_sample = None;
        }
    }

    pub fn data_size(&self) -> usize {
        self.chunks.iter().map(|x| x.size()).sum()
    }

    pub fn memory_usage(&self) -> usize {
        size_of::<Self>() + self.get_heap_size()
    }

    /// The number of heap allocations dropping this series will release.
    ///
    /// This is the `free_effort` the server compares against its `LAZYFREE_THRESHOLD` (64) to
    /// decide between freeing the value inline and handing it to a background thread. Leaving
    /// the callback unregistered means the server assumes 1, so a series of any size was always
    /// freed synchronously on the main thread -- `UNLINK` and every `lazyfree-lazy-*` setting
    /// were inert for this type. The same figure also decides whether active defrag handles the
    /// value inline or defers it to the incremental `defragLater` queue.
    ///
    /// Counting allocations, not bytes, is what the server's own estimators do (a quicklist
    /// reports its node count, a stream its macro nodes): the cost being modelled is the number
    /// of `free` calls, not the volume.
    pub(crate) fn free_effort(&self) -> usize {
        // The chunk vector, plus one buffer per chunk -- a bit stream for the compressed
        // encodings, a sample vector for the uncompressed one.
        let chunks = 1 + self.chunks.len();
        // The label vector, plus one interned string per label. Shared pairs survive the drop,
        // so this is an upper bound; labels are a rounding error next to chunks either way.
        let labels = 1 + self.labels.len();
        let rules = 1 + self.rules.len();
        chunks + labels + rules
    }

    /// Returns the minimum timestamp of the time series, considering the retention period.
    pub(crate) fn get_min_timestamp(&self) -> Timestamp {
        if self.retention.is_zero() {
            self.first_timestamp
        } else {
            self.last_sample.map_or(0, |last| {
                last.timestamp
                    .saturating_sub(self.retention.as_millis() as i64)
                    .max(0)
            })
        }
    }

    pub(super) fn update_last_sample(&mut self) {
        if let Some(last_chunk) = self.chunks.last() {
            self.last_sample = last_chunk.last_sample();
        } else {
            self.last_sample = None;
        }
    }

    pub(crate) fn last_timestamp(&self) -> Timestamp {
        if let Some(last_sample) = self.last_sample {
            last_sample.timestamp
        } else {
            0
        }
    }

    pub fn chunk_containing_timestamp(&self, ts: Timestamp) -> Option<&TimeSeriesChunk> {
        let (index, found) = get_chunk_index(&self.chunks, ts);
        if found { self.chunks.get(index) } else { None }
    }

    /// Finds the start and end chunk indices (inclusive) for a date range.
    ///
    /// # Parameters
    ///
    /// * `start`: The lower bound of the range to search for.
    /// * `end`: The upper bound of the range to search for.
    ///
    /// # Returns
    ///
    /// Returns `Option<(usize, usize)>`:
    /// * `Some((start_idx, end_idx))` if valid indices are found within the range.
    /// * `None` if the series is empty, if all samples are less than `start`,
    ///   or if `start` and `end` are equal and greater than the sample at the found index.
    ///
    /// Used to get an inclusive bound for series chunks (all chunks containing samples in the range [start_index...=end_index])
    pub(crate) fn get_chunk_index_bounds(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> Option<(usize, usize)> {
        if self.is_empty() || start > end {
            return None;
        }

        let len = self.chunks.len();

        let start_idx = find_start_chunk_index(&self.chunks, start);
        if start_idx >= len {
            return None;
        }

        let right = &self.chunks[start_idx..];
        let (idx, _found) = find_last_ge_index(right, end);
        // Clamped because every caller slices `chunks[start_idx..=end_idx]`. Past
        // `LINEAR_SCAN_MAX` chunks `find_last_ge_index` binary-searches, and a binary search
        // for a timestamp beyond the last chunk returns the insertion point - one past the
        // end - where the linear scan it replaces returns the last chunk. `TS.RANGE ... +`
        // over a series with more than 16 chunks is exactly that query.
        let end_idx = (start_idx + idx).min(len - 1);

        // imagine this scenario:
        // chunk start timestamps = [10, 20, 30, 40]
        // start = 25, end = 25
        // we have a situation where start_index == end_index (2), yet samples[2] is greater than end,
        if start_idx == end_idx && self.chunks[start_idx].first_timestamp() > end {
            return None;
        }

        Some((start_idx, end_idx))
    }

    pub fn optimize(&mut self) {
        // todo: merge chunks if possible
        let threads =
            request_par_threads(self.chunks.len(), self.chunks.iter().map(|c| c.len()).sum());
        self.chunks
            .par_mut_rayon()
            .num_threads(threads)
            .for_each(seal_chunk);
    }

    #[cfg(test)]
    pub(crate) fn update_state_from_chunks(&mut self) {
        self.update_first_last_timestamps();
        self.total_samples = self.chunks.iter().map(|x| x.len()).sum();
    }

    pub fn is_compaction(&self) -> bool {
        self.src_series.is_some()
    }

    pub(crate) fn debug_digest(&self, digest: &mut Digest) {
        // hash labels
        calc_metric_name_digest(&self.labels, digest);
        let retention_msecs = self.retention.as_millis() as i64;
        digest.add_long_long(retention_msecs);

        // Handle sample_duplicates
        calc_duplicate_policy_digest(&self.sample_duplicates, digest);

        digest.add_string_buffer(self.chunk_encoding.name().as_bytes());

        if let Some(rounding) = &self.rounding {
            calc_rounding_digest(rounding, digest);
        } else {
            digest.add_string_buffer(b"none");
        }
        digest.add_long_long(self.chunk_size_bytes as i64);

        // Hash the samples inside the retention window, not the chunks: the stored layout is
        // not a function of the data set. How many expired samples the head chunk still holds
        // depends on when a trim last ran (see `trim_lazily`), and the trim cron runs
        // independently on a primary and its replicas. Even without retention, an RDB load
        // normalizes an overfull chunk's capacity, so a lossless DUMP/RESTORE or full sync
        // would otherwise change the digest.
        for sample in self.iter() {
            digest.add_long_long(sample.timestamp);
            digest.add_string_buffer(sample.value.to_le_bytes().as_ref());
        }

        digest.add_long_long(self.visible_total_samples() as i64);
        digest.add_long_long(self.visible_first_timestamp());
        if let Some(sample) = &self.last_sample {
            digest.add_long_long(sample.timestamp);
            digest.add_string_buffer(sample.value.to_le_bytes().as_ref());
        } else {
            digest.add_long_long(-1); // indicate no last sample
        }

        calc_link_digest(self.src_series.as_ref(), digest);
        // add rules
        digest.add_long_long(self.rules.len() as i64);
        for rule in self.rules.iter() {
            calc_compaction_digest(rule, digest);
        }
        // The sequence is ended by the caller, the type's `digest` callback.
    }
}

impl Default for TimeSeries {
    fn default() -> Self {
        Self {
            id: 0,
            key: Box::default(),
            labels: Default::default(),
            retention: Default::default(),
            sample_duplicates: Default::default(),
            chunk_encoding: Default::default(),
            chunk_size_bytes: DEFAULT_CHUNK_SIZE_BYTES,
            chunks: vec![],
            total_samples: 0,
            first_timestamp: 0,
            rounding: None,
            last_sample: None,
            src_series: None,
            rules: vec![],
            _db: None,
        }
    }
}

fn binary_search_chunks_by_timestamp(chunks: &[TimeSeriesChunk], ts: Timestamp) -> (usize, bool) {
    match chunks.binary_search_by(|probe| {
        if ts < probe.first_timestamp() {
            std::cmp::Ordering::Greater
        } else if ts > probe.last_timestamp() {
            std::cmp::Ordering::Less
        } else {
            std::cmp::Ordering::Equal
        }
    }) {
        Ok(pos) => (pos, true),
        Err(pos) => (pos, false),
    }
}

/// Whether a partly expired head chunk is due for a physical trim on the write path (see
/// [`TimeSeries::trim_lazily`]): always for an uncompressed chunk, whose prefix removal is a
/// cheap move, and for a compressed one once a quarter of its time span has expired.
fn head_trim_due(chunk: &TimeSeriesChunk, min_timestamp: Timestamp) -> bool {
    if !chunk.is_compressed() {
        return true;
    }
    let first = chunk.first_timestamp() as i128;
    let expired = min_timestamp as i128 - first;
    let span = chunk.last_timestamp() as i128 - first;
    expired * 4 >= span
}

const LINEAR_SCAN_MAX: usize = 16;

/// Find the index of the first chunk in which the timestamp belongs. Assumes !chunks.is_empty()
pub(super) fn find_start_chunk_index(arr: &[TimeSeriesChunk], ts: Timestamp) -> usize {
    match arr {
        [] => 0,
        [first, ..] if ts <= first.first_timestamp() => 0,
        // The first chunk whose range reaches `ts`, as the binary search below finds it.
        // Testing `ts >= first_timestamp` instead matched chunk 0 every time (the arm above
        // has already established `ts > chunks[0].first_timestamp()`), so ranged reads of a
        // short series decoded every chunk from the start.
        _ if arr.len() <= LINEAR_SCAN_MAX => arr
            .iter()
            .position(|x| x.last_timestamp() >= ts)
            .unwrap_or(arr.len()),
        _ => {
            let (pos, _) = binary_search_chunks_by_timestamp(arr, ts);
            pos
        }
    }
}

/// The chunk holding `timestamp` in its range, as `(index, true)`; on a miss, `(index, false)`
/// where `index` is the insertion point: the first chunk starting after `timestamp`, or
/// `chunks.len()` when every chunk ends before it. Both branches agree on that, as the binary
/// search's `Err` does.
fn get_chunk_index(chunks: &[TimeSeriesChunk], timestamp: Timestamp) -> (usize, bool) {
    match chunks {
        [] => (0, false),
        _ if chunks.len() <= LINEAR_SCAN_MAX => {
            // Chunks are ordered and disjoint, so the first one that has not ended before
            // `timestamp` either holds it or starts after it.
            match chunks.iter().position(|c| timestamp <= c.last_timestamp()) {
                Some(i) => (i, timestamp >= chunks[i].first_timestamp()),
                None => (chunks.len(), false),
            }
        }
        _ => binary_search_chunks_by_timestamp(chunks, timestamp),
    }
}

pub(super) fn find_last_ge_index(chunks: &[TimeSeriesChunk], ts: Timestamp) -> (usize, bool) {
    match chunks {
        [] => (0, false),
        _ if chunks.len() <= LINEAR_SCAN_MAX => chunks
            .iter()
            .rposition(|x| ts >= x.first_timestamp())
            .map_or((0, false), |idx| {
                let chunk = &chunks[idx];
                // `ts >= first_timestamp` here, so "not in range" means `ts` is past the
                // chunk's last timestamp. The chunk is still the last one whose first
                // timestamp is <= ts, so it must be included in any inclusive end bound.
                (idx, chunk.is_timestamp_in_range(ts))
            }),
        _ => binary_search_chunks_by_timestamp(chunks, ts),
    }
}

/// Below this many chunks, `get_range` decodes on the calling thread even
/// when it is free to fan out.
const PARALLEL_RANGE_MIN_CHUNKS: usize = 4;

/// See [`RangeSnapshot::copied_bytes`].
fn chunk_copy_bytes(chunks: &[TimeSeriesChunk]) -> usize {
    chunks
        .iter()
        .map(|chunk| size_of::<TimeSeriesChunk>() + chunk.size())
        .sum()
}

/// How many of `chunk`'s samples `[start, end]` is likely to cover, from the
/// fraction of the chunk's time span it overlaps. Sizes the buffer a range read
/// decodes into: exact for a fully covered chunk, and a proportional guess for
/// a boundary chunk, where `chunk.len()` would over-reserve for every series a
/// narrow window touches.
fn estimate_range_len(chunk: &TimeSeriesChunk, start: Timestamp, end: Timestamp) -> usize {
    let len = chunk.len();
    let (first, last) = (chunk.first_timestamp(), chunk.last_timestamp());
    if start <= first && end >= last {
        return len;
    }
    let span = (last - first).max(1) as f64;
    let overlap = (end.min(last) - start.max(first)).max(0) as f64;
    // Round up, and keep a floor: an exact or tiny estimate that lands one
    // short forces a doubling of the whole buffer.
    ((len as f64 * overlap / span).ceil() as usize)
        .saturating_add(8)
        .min(len)
}

/// Sample-equivalents a chunk split is worth in the dispatch decision: both
/// halves are re-encoded, so it is roughly one chunk's worth of samples.
const SPLIT_WORK: usize = 2048;

fn get_range_parallel(
    chunks: &[TimeSeriesChunk],
    start: Timestamp,
    end: Timestamp,
) -> TsdbResult<Vec<Sample>> {
    match chunks {
        [] => Ok(vec![]),
        [chunk] => chunk.get_range(start, end),
        _ => chunks
            .into_par_rayon()
            .num_threads(request_par_threads(
                chunks.len(),
                chunks.iter().map(|c| c.len()).sum(),
            ))
            .map(|chunk| chunk.get_range(start, end))
            .into_fallible()
            .flat_map(|x| x)
            .collect(),
    }
}

/// The compressed chunks a range read needs, copied out of a series so they
/// can be decoded after the series — and whatever guards it — are released.
///
/// A chunk is a few KB of compressed bytes; its decoded samples are several
/// times that. Copying chunks on the main thread and decoding elsewhere turns
/// main-thread time proportional to the decode into time proportional to the
/// memcpy. Only the chunks overlapping the range are copied.
pub struct RangeSnapshot {
    /// Already clamped to the series' retention floor, as a live range read would.
    start: Timestamp,
    end: Timestamp,
    chunks: Vec<TimeSeriesChunk>,
    /// The series' first and last stored timestamps when it was copied; `None` for an
    /// empty series.
    series_extent: Option<(Timestamp, Timestamp)>,
    /// Samples the series stored when it was copied.
    series_total_samples: usize,
    /// The series' retention floor when it was copied: nothing older is visible.
    floor: Timestamp,
    /// Whether every visible chunk was copied, not just the window's.
    whole: bool,
}

impl RangeSnapshot {
    /// Whether no chunk overlaps the range: the series has nothing in it to decode.
    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    /// What taking this snapshot copied: each chunk's encoded bytes plus its
    /// own struct, a stand-in for the allocation the copy made for it.
    pub fn copied_bytes(&self) -> usize {
        chunk_copy_bytes(&self.chunks)
    }

    /// A lower bound on the samples [`Self::get_range`] yields, without
    /// decoding: those of the chunks lying wholly inside `[start, end]`. A
    /// boundary chunk counts nothing, since any of its samples may fall
    /// outside, so a read can be refused on this count but never wrongly.
    pub fn min_samples(&self) -> usize {
        self.chunks
            .iter()
            .filter(|c| c.first_timestamp() >= self.start && c.last_timestamp() <= self.end)
            .map(|c| c.len())
            .sum()
    }

    /// The decoded samples in `[start, end]`, ascending. Equivalent to
    /// [`TimeSeries::get_range`] over the same range at snapshot time.
    pub fn get_range(&self) -> Vec<Sample> {
        let capacity = self
            .chunks
            .iter()
            .map(|chunk| estimate_range_len(chunk, self.start, self.end))
            .sum();
        let mut samples = Vec::with_capacity(capacity);
        samples.extend(self.range_iter());
        samples
    }

    /// The samples in `[start, end]`, ascending, decoded on demand. Equivalent
    /// to [`TimeSeries::range_iter`] over the same range at snapshot time.
    pub fn range_iter(&self) -> impl Iterator<Item = Sample> + '_ {
        self.chunks
            .iter()
            .flat_map(|chunk| chunk.range_iter(self.start, self.end))
    }

    /// The copied samples at any of `timestamps` that were visible, in or out of the window,
    /// ascending: what looking them up in the series finds, when the copy holds every chunk
    /// they fall in ([`TimeSeries::snapshot_named_chunks`]).
    pub(crate) fn named_samples(&self, timestamps: &[Timestamp]) -> Vec<Sample> {
        let mut timestamps = timestamps.to_vec();
        timestamps.sort_unstable();
        timestamps.dedup();
        let mut samples = Vec::new();
        for chunk in &self.chunks {
            samples.extend(chunk.iter().filter(|sample| {
                sample.timestamp >= self.floor
                    && timestamps.binary_search(&sample.timestamp).is_ok()
            }));
        }
        samples
    }

    /// Samples in the copied chunks — an upper bound on the range's samples,
    /// since the edge chunks may reach past it.
    pub fn estimated_samples(&self) -> usize {
        self.chunks.iter().map(|c| c.len()).sum()
    }

    /// The samples in `[start, end]`, decoded on demand, descending when
    /// `is_reverse`. The same iterator type a live range read uses, so the
    /// aggregation pipeline built over it compiles to the same loop.
    pub fn sample_iter(&self, is_reverse: bool) -> SeriesSampleIterator<'_> {
        SeriesSampleIterator::over_chunks(&self.chunks, self.start, self.end, is_reverse)
    }

    /// The samples in `[start, end]`, ascending, decoded in one go as
    /// [`TimeSeries::get_range`] decodes them, and failing as it does on a chunk that cannot
    /// be read.
    pub(crate) fn read_range(&self) -> TsdbResult<Vec<Sample>> {
        if self.start > self.end {
            return Ok(Vec::new());
        }
        get_range_parallel(&self.chunks, self.start, self.end)
    }

    /// [`Self::sample_iter`], ascending, reading nothing older than `floor`.
    pub(crate) fn sample_iter_from(&self, floor: Option<Timestamp>) -> SeriesSampleIterator<'_> {
        let start = self.start.max(floor.unwrap_or(Timestamp::MIN));
        SeriesSampleIterator::over_chunks(&self.chunks, start, self.end, false)
    }

    /// The window's samples older than `floor`, newest first.
    pub(crate) fn samples_before(&self, floor: Timestamp) -> SeriesSampleIterator<'_> {
        SeriesSampleIterator::over_chunks(
            &self.chunks,
            self.start,
            floor.saturating_sub(1).min(self.end),
            true,
        )
    }

    /// The visible samples in `[from, to]`, in or out of the window, descending when
    /// `is_reverse`. `None` unless every visible chunk was copied
    /// ([`TimeSeries::snapshot_range_with_history`]).
    pub(crate) fn whole_series_samples(
        &self,
        from: Timestamp,
        to: Timestamp,
        is_reverse: bool,
    ) -> Option<SeriesSampleIterator<'_>> {
        self.whole.then(|| {
            SeriesSampleIterator::over_chunks(&self.chunks, from.max(self.floor), to, is_reverse)
        })
    }

    /// Whether every visible chunk was copied, not just the window's.
    pub(crate) fn holds_whole_series(&self) -> bool {
        self.whole
    }

    /// The window's lower bound, clamped to the retention floor.
    pub(crate) fn start(&self) -> Timestamp {
        self.start
    }

    /// The series' last stored timestamp when it was copied; `None` for an empty series.
    pub(crate) fn series_last_timestamp(&self) -> Option<Timestamp> {
        self.series_extent.map(|(_, last)| last)
    }

    /// The series' first and last stored timestamps when it was copied.
    pub(crate) fn series_extent(&self) -> Option<(Timestamp, Timestamp)> {
        self.series_extent
    }

    /// Samples the series stored when it was copied, in and out of the window.
    pub(crate) fn series_total_samples(&self) -> usize {
        self.series_total_samples
    }

    #[cfg(test)]
    pub(crate) fn chunk_count(&self) -> usize {
        self.chunks.len()
    }
}

/// How much of a window a [`RangeSnapshot`] has to hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotKeep {
    /// Every chunk the window touches.
    All,
    /// Only the reader's first this-many stored samples of the window will be used.
    Oldest(usize),
    /// Only the last this-many.
    Newest(usize),
}

impl SnapshotKeep {
    /// The chunks of `chunks` (those `[start, end]` touches, in order) that hold the kept
    /// samples. Only a chunk lying wholly inside the window is counted, at its full length:
    /// an edge chunk may hold samples outside it, so it is kept and counted for nothing.
    fn trim(
        self,
        chunks: &[TimeSeriesChunk],
        start: Timestamp,
        end: Timestamp,
    ) -> &[TimeSeriesChunk] {
        let inside = |c: &TimeSeriesChunk| {
            if !c.is_empty() && c.first_timestamp() >= start && c.last_timestamp() <= end {
                c.len()
            } else {
                0
            }
        };
        match self {
            SnapshotKeep::All => chunks,
            SnapshotKeep::Oldest(count) => {
                let mut have = 0usize;
                for (i, chunk) in chunks.iter().enumerate() {
                    have = have.saturating_add(inside(chunk));
                    if have >= count {
                        return &chunks[..=i];
                    }
                }
                chunks
            }
            SnapshotKeep::Newest(count) => {
                let mut have = 0usize;
                for (i, chunk) in chunks.iter().enumerate().rev() {
                    have = have.saturating_add(inside(chunk));
                    if have >= count {
                        return &chunks[i..];
                    }
                }
                chunks
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_one_entry() {
        let mut ts = TimeSeries::new();
        assert!(ts.add(100, 200.0, None).is_ok());

        assert_eq!(ts.get_last_chunk().len(), 1);
        let last_block = ts.get_last_chunk();
        let samples = last_block.get_range(0, 1000).unwrap();

        let data_point = samples.first().unwrap();
        assert_eq!(data_point.timestamp, 100);
        assert_eq!(data_point.value, 200.0);
        assert_eq!(ts.total_samples, 1);
        assert_eq!(ts.first_timestamp, 100);
        assert_eq!(ts.last_timestamp(), 100);
    }

    #[test]
    fn test_get_chunk_index_bounds_rejects_inverted_range() {
        use crate::series::chunks::{TimeSeriesChunk, UncompressedChunk};

        fn s(timestamp: Timestamp, value: f64) -> Sample {
            Sample { timestamp, value }
        }

        let c1 = TimeSeriesChunk::Uncompressed(UncompressedChunk::from_vec(vec![
            s(10, 1.0),
            s(20, 2.0),
        ]));
        let c2 = TimeSeriesChunk::Uncompressed(UncompressedChunk::from_vec(vec![
            s(30, 3.0),
            s(40, 4.0),
        ]));
        let ts = TimeSeries::from_chunks(vec![c1, c2]).unwrap();

        assert!(ts.get_chunk_index_bounds(40, 20).is_none());
        assert!(!ts.has_samples_in_range(40, 20));
    }

    fn three_chunk_series() -> TimeSeries {
        use crate::series::chunks::{TimeSeriesChunk, UncompressedChunk};

        let chunk = |timestamps: [Timestamp; 2]| {
            TimeSeriesChunk::Uncompressed(UncompressedChunk::from_vec(
                timestamps.map(|t| Sample::new(t, t as f64)).to_vec(),
            ))
        };
        TimeSeries::from_chunks(vec![chunk([10, 20]), chunk([30, 40]), chunk([50, 60])]).unwrap()
    }

    #[test]
    fn snapshot_min_samples_counts_only_wholly_covered_chunks() {
        let ts = three_chunk_series();

        // Every chunk overlaps, only the middle one lies inside.
        let snapshot = ts.snapshot_range(15, 55);
        assert_eq!(snapshot.min_samples(), 2);
        assert_eq!(snapshot.get_range().len(), 4);

        // Exact when the window covers every chunk it touches.
        assert_eq!(ts.snapshot_range(10, 60).min_samples(), 6);
        assert_eq!(ts.snapshot_range(0, 100).min_samples(), 6);
    }

    #[test]
    fn snapshot_min_samples_never_exceeds_the_decoded_count() {
        let ts = three_chunk_series();
        for start in (0..=70).step_by(5) {
            for end in (start..=70).step_by(5) {
                let snapshot = ts.snapshot_range(start, end);
                assert!(
                    snapshot.min_samples() <= snapshot.get_range().len(),
                    "[{start}, {end}]"
                );
            }
        }
    }

    #[test]
    fn range_copy_bytes_matches_what_the_snapshot_copies() {
        let ts = three_chunk_series();
        for (start, end) in [(15, 55), (10, 60), (31, 39), (21, 29), (61, 70), (40, 20)] {
            assert_eq!(
                ts.range_copy_bytes(start, end),
                ts.snapshot_range(start, end).copied_bytes(),
                "[{start}, {end}]"
            );
        }
        assert_eq!(ts.range_copy_bytes(61, 70), 0);
        assert!(ts.range_copy_bytes(15, 55) > ts.range_copy_bytes(31, 39));
    }

    #[test]
    fn last_sample_in_range_reads_only_the_latest_matching_chunk() {
        use crate::series::chunks::{TimeSeriesChunk, UncompressedChunk};

        fn sample(timestamp: Timestamp) -> Sample {
            Sample::new(timestamp, timestamp as f64)
        }

        let ts = TimeSeries::from_chunks(vec![
            TimeSeriesChunk::Uncompressed(UncompressedChunk::from_vec(vec![
                sample(10),
                sample(20),
            ])),
            TimeSeriesChunk::Uncompressed(UncompressedChunk::from_vec(vec![
                sample(30),
                sample(40),
            ])),
        ])
        .unwrap();

        assert_eq!(ts.last_sample_in_range(0, 35), Some(sample(30)));
        assert_eq!(ts.last_sample_in_range(21, 29), None);
        assert_eq!(ts.last_sample_in_range(0, 5), None);
    }

    #[test]
    fn last_sample_in_range_uses_the_cached_head() {
        use crate::series::chunks::{TimeSeriesChunk, UncompressedChunk};

        fn sample(timestamp: Timestamp) -> Sample {
            Sample::new(timestamp, timestamp as f64)
        }

        let ts = TimeSeries::from_chunks(vec![
            TimeSeriesChunk::Uncompressed(UncompressedChunk::from_vec(vec![
                sample(10),
                sample(20),
            ])),
            TimeSeriesChunk::Uncompressed(UncompressedChunk::from_vec(vec![
                sample(30),
                sample(40),
            ])),
        ])
        .unwrap();

        // `end` at or beyond the head returns the head itself.
        assert_eq!(ts.last_sample_in_range(0, 40), Some(sample(40)));
        assert_eq!(ts.last_sample_in_range(0, 1_000), Some(sample(40)));
        assert_eq!(ts.last_sample_in_range(40, 1_000), Some(sample(40)));
        // A window entirely ahead of the head matches nothing.
        assert_eq!(ts.last_sample_in_range(41, 1_000), None);
        // An empty series has no head to short-circuit on.
        let empty = TimeSeries::from_chunks(vec![]).unwrap();
        assert_eq!(empty.last_sample_in_range(0, 1_000), None);
    }

    #[test]
    fn test_find_start_chunk_index_linear_scan_agrees_with_binary_search() {
        use crate::series::chunks::{TimeSeriesChunk, UncompressedChunk};

        // Chunks covering [0,9], [20,29], [40,49], [60,69].
        let chunks: Vec<TimeSeriesChunk> = (0..4)
            .map(|c| {
                let samples: Vec<Sample> = (0..10)
                    .map(|i| Sample {
                        timestamp: c * 20 + i,
                        value: i as f64,
                    })
                    .collect();
                TimeSeriesChunk::Uncompressed(UncompressedChunk::new(1024, &samples))
            })
            .collect();
        assert!(chunks.len() <= LINEAR_SCAN_MAX);

        for ts in -5..80 {
            let expected = if ts <= chunks[0].first_timestamp() {
                0
            } else {
                binary_search_chunks_by_timestamp(&chunks, ts).0
            };
            assert_eq!(find_start_chunk_index(&chunks, ts), expected, "ts={ts}");
        }
        assert_eq!(find_start_chunk_index(&chunks, 45), 2);
        assert_eq!(find_start_chunk_index(&chunks, 35), 2);
        assert_eq!(find_start_chunk_index(&chunks, 70), 4);
    }

    /// `get_chunk_index` reports a miss as the insertion point in both branches, which is what
    /// lets `upsert_sample` route a gap sample without a second scan.
    #[test]
    fn test_get_chunk_index_linear_scan_agrees_with_binary_search() {
        use crate::series::chunks::{TimeSeriesChunk, UncompressedChunk};

        // Chunks covering [0,9], [20,29], [40,49], [60,69].
        let chunks: Vec<TimeSeriesChunk> = (0..4)
            .map(|c| {
                let samples: Vec<Sample> = (0..10)
                    .map(|i| Sample {
                        timestamp: c * 20 + i,
                        value: i as f64,
                    })
                    .collect();
                TimeSeriesChunk::Uncompressed(UncompressedChunk::new(1024, &samples))
            })
            .collect();
        assert!(chunks.len() <= LINEAR_SCAN_MAX);

        for ts in -5..80 {
            assert_eq!(
                get_chunk_index(&chunks, ts),
                binary_search_chunks_by_timestamp(&chunks, ts),
                "ts={ts}"
            );
        }
        assert_eq!(get_chunk_index(&chunks, 45), (2, true));
        assert_eq!(get_chunk_index(&chunks, 35), (2, false));
        assert_eq!(get_chunk_index(&chunks, -1), (0, false));
        assert_eq!(get_chunk_index(&chunks, 70), (4, false));
    }

    /// A back-fill into the gap a split leaves goes into the chunk after the gap, at every chunk
    /// count, including past the linear-scan limit.
    #[test]
    fn test_upsert_into_a_gap_lands_in_the_next_chunk() {
        use crate::series::chunks::{TimeSeriesChunk, UncompressedChunk};

        for chunk_count in [3, LINEAR_SCAN_MAX as i64 + 4] {
            // Chunks covering [0,9], [100,109], ...
            let chunks: Vec<TimeSeriesChunk> = (0..chunk_count)
                .map(|c| {
                    let samples: Vec<Sample> = (0..10)
                        .map(|i| Sample {
                            timestamp: c * 100 + i,
                            value: i as f64,
                        })
                        .collect();
                    TimeSeriesChunk::Uncompressed(UncompressedChunk::new(4096, &samples))
                })
                .collect();
            let mut series = TimeSeries::from_chunks(chunks).unwrap();

            assert!(series.add(150, 1.0, None).is_ok());
            assert_eq!(series.chunks.len(), chunk_count as usize);
            assert_eq!(
                series.chunks[2].first_timestamp(),
                150,
                "{chunk_count} chunks"
            );
            assert_eq!(
                series.chunks[1].last_timestamp(),
                109,
                "{chunk_count} chunks"
            );
            assert_eq!(series.total_samples, chunk_count as usize * 10 + 1);
        }
    }
}
