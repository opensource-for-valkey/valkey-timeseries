use crate::aggregators::{
    AggregationHandler, Aggregator, EmptyFillBounds, PartialReducer, PartialRowReducer,
    PartialSampleReducer, PartialState, bucket_start_for,
};
use crate::common::constants::{REDUCER_KEY, SOURCE_KEY};
use crate::common::context::key_for_display;
use crate::common::threads::{
    IntoParRayon, IterIntoParRayon, ParCollectionRayon, request_par_threads,
};
use crate::common::{MultiSample, Sample, Timestamp};
use crate::error_consts;
use crate::iterators::{
    KWayMerge, RowReducer, SampleReducer, TailIter, create_range_iterator,
    create_range_iterator_for_reply, create_range_iterator_from_base,
    create_range_iterator_from_snapshot, create_range_tail_iterator,
    create_range_tail_iterator_from_snapshot, create_row_iterator, create_row_iterator_for_reply,
    create_row_iterator_from_base, create_row_iterator_from_snapshot, create_row_tail_iterator,
    create_row_tail_iterator_from_snapshot, get_range_latest_sample, range_empty_fill_bounds,
    range_tail_empty_fill_bounds, rts_reverse_latest_empties_series,
};
use crate::labels::Label;
use crate::series::chunks::{TimeSeriesChunk, UncompressedChunk, samples_to_chunk_lossless};
use crate::series::index::series_by_selectors;
use crate::series::request_types::{
    MRangeOptions, MRangeSeriesResult, RangeGroupingOptions, RangeOptions, ReplyLabels,
    SeriesResultData,
};
use crate::series::{RangeSnapshot, SeriesGuard, SnapshotKeep, TimeSeries};
use ahash::AHashMap;
use orx_parallel::Par;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString};

struct MRangeSeriesMeta<'a> {
    series: &'a TimeSeries,
    /// The series key, verbatim. Binary, not `String` — see `MRangeSeriesResult::key`.
    source_key: Vec<u8>,
    latest: Option<Sample>,
    group_label_value: Option<String>,
    /// RTS answers this series with no samples ([`rts_empties`]); never set under GROUPBY.
    rts_empty: bool,
}

/// One member series of a GROUPBY group, wherever its samples are read from: the live
/// series under the lock ([`MRangeSeriesMeta`]), or a copy of its chunks once the lock is
/// released ([`SnapshotSeries`]). The reduce is written once, over this.
trait GroupMember: Send + Sync {
    fn source_key(&self) -> &[u8];
    /// The GROUPBY label's value, taken once when the members are grouped.
    fn take_group_label_value(&mut self) -> Option<String>;
    /// LATEST's still-open bucket, if the query asked for it.
    fn latest(&self) -> Option<Sample>;
    /// The series' first and last stored timestamps; `None` when it holds no samples.
    fn extent(&self) -> Option<(Timestamp, Timestamp)>;
    /// Samples the series stores.
    fn total_samples(&self) -> usize;
    /// Rough number of samples to decode for `[start, end]`; only feeds dispatch decisions.
    fn estimated_samples(&self, start: Timestamp, end: Timestamp) -> usize;
    /// The member's own single-column pipeline over `range`, ascending. `range` carries no
    /// COUNT: that applies to the reduced stream.
    fn samples<'a>(&'a self, range: &RangeOptions) -> Box<dyn Iterator<Item = Sample> + 'a>;
    /// [`Self::samples`] for multi-aggregation rows.
    fn rows<'a>(&'a self, range: &RangeOptions) -> Box<dyn Iterator<Item = MultiSample> + 'a>;
}

impl GroupMember for MRangeSeriesMeta<'_> {
    fn source_key(&self) -> &[u8] {
        &self.source_key
    }

    fn take_group_label_value(&mut self) -> Option<String> {
        self.group_label_value.take()
    }

    fn latest(&self) -> Option<Sample> {
        self.latest
    }

    fn extent(&self) -> Option<(Timestamp, Timestamp)> {
        (!self.series.is_empty())
            .then(|| (self.series.first_timestamp, self.series.last_timestamp()))
    }

    fn total_samples(&self) -> usize {
        self.series.total_samples
    }

    fn estimated_samples(&self, start: Timestamp, end: Timestamp) -> usize {
        self.series.estimate_window(start, end).decoded
    }

    fn samples<'a>(&'a self, range: &RangeOptions) -> Box<dyn Iterator<Item = Sample> + 'a> {
        create_range_iterator(self.series, range, self.latest, false)
    }

    fn rows<'a>(&'a self, range: &RangeOptions) -> Box<dyn Iterator<Item = MultiSample> + 'a> {
        create_row_iterator(self.series, range, self.latest, false)
    }
}

impl GroupMember for SnapshotSeries {
    fn source_key(&self) -> &[u8] {
        &self.key
    }

    fn take_group_label_value(&mut self) -> Option<String> {
        self.group_label_value.take()
    }

    fn latest(&self) -> Option<Sample> {
        self.latest
    }

    fn extent(&self) -> Option<(Timestamp, Timestamp)> {
        self.snapshot.series_extent()
    }

    fn total_samples(&self) -> usize {
        self.snapshot.series_total_samples()
    }

    fn estimated_samples(&self, _start: Timestamp, _end: Timestamp) -> usize {
        self.snapshot.estimated_samples()
    }

    fn samples<'a>(&'a self, range: &RangeOptions) -> Box<dyn Iterator<Item = Sample> + 'a> {
        create_range_iterator_from_snapshot(
            &self.snapshot,
            range,
            self.latest,
            false,
            self.empty_fill,
        )
    }

    fn rows<'a>(&'a self, range: &RangeOptions) -> Box<dyn Iterator<Item = MultiSample> + 'a> {
        create_row_iterator_from_snapshot(
            &self.snapshot,
            range,
            self.latest,
            self.empty_fill,
            false,
        )
    }
}

/// Head/tail pre-filter a shard applies for COUNT. Tail is used for reverse queries: shards stream
/// ascending, so the last `n` items are the first `n` in requested order.
/// The coordinator always re-applies COUNT, so this only bounds transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SampleLimit {
    Head(usize),
    Tail(usize),
}

impl SampleLimit {
    pub(crate) fn apply<'a, I>(self, iter: I) -> Box<dyn Iterator<Item = I::Item> + 'a>
    where
        I: Iterator + 'a,
    {
        match self {
            SampleLimit::Head(n) => Box::new(iter.take(n)),
            SampleLimit::Tail(n) => Box::new(TailIter::new(iter, n)),
        }
    }
}

/// One (group, shard) partial series produced by GROUPBY/REDUCE push-down:
/// the shard's local members of the group, pre-reduced per bucket timestamp
/// into mergeable partial states.
pub(crate) struct GroupPartialsResult {
    pub group_label_value: String,
    pub source_keys: Vec<Vec<u8>>,
    /// Ascending; `states` holds `column_count` entries per timestamp.
    pub timestamps: Vec<Timestamp>,
    /// Row-major: bucket i, column j at `states[i * column_count + j]`.
    pub states: Vec<PartialState>,
    /// 1 unless the query is multi-aggregation (then one state per column).
    pub column_count: usize,
}

/// The grouping and its partial reducer for an `apply_group_reduce` request. Needs no lock.
pub(crate) fn group_partial_reducer(
    options: &MRangeOptions,
) -> ValkeyResult<(RangeGroupingOptions, PartialReducer)> {
    let Some(grouping) = options.grouping.clone() else {
        return Err(ValkeyError::Str(
            "TSDB: internal error: group reduce requested without grouping",
        ));
    };

    let Some(reducer) = PartialReducer::for_config(&grouping.aggregation) else {
        // The coordinator only sets apply_group_reduce for decomposable
        // reducers; reject rather than silently produce wrong results.
        return Err(ValkeyError::String(format!(
            "TSDB: internal error: REDUCE {} does not support partial reduce",
            grouping.aggregation.aggregation_name()
        )));
    };
    Ok((grouping, reducer))
}

/// Shard-side handler for `apply_group_reduce`: per-series bucket aggregation
/// (when `AGGREGATION` is present), then a per-group k-way merge and partial
/// reduce. The caller must have stripped `count` and `is_reverse`.
pub(crate) fn process_mrange_group_partials(
    ctx: &Context,
    options: MRangeOptions,
    limit: Option<SampleLimit>,
    expired: &(dyn Fn() -> bool + Sync),
) -> ValkeyResult<Vec<GroupPartialsResult>> {
    // ACL is enforced per matched key in `series_by_selectors` below, as on every other
    // TS.MRANGE path: requiring read access to *all* keys here refused a GROUPBY over keys the
    // caller may read, but only for the reducers that push down to the shards.
    if options.filters.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }

    let (grouping, reducer) = group_partial_reducer(&options)?;

    let series_guards = series_by_selectors(ctx, &options.filters, None)?;

    let mut series_metas: Vec<MRangeSeriesMeta> = series_guards
        .iter()
        .map(|(guard, key)| MRangeSeriesMeta {
            series: guard,
            source_key: key.as_slice().to_vec(),
            rts_empty: false,
            group_label_value: None,
            latest: get_latest(&options.range, ctx, guard),
        })
        .collect();

    collect_group_label_values(&mut series_metas, &grouping);
    let grouped = group_series_by_label(series_metas, &grouping, false);

    // Multi-aggregation reduces column-wise: N states per bucket, one per
    // aggregation column, all with the same REDUCE type.
    let multi_columns = options
        .range
        .aggregation
        .as_ref()
        .filter(|a| a.is_multi())
        .map(|a| a.aggregations.len());

    let deadline = ReadDeadline::new(expired);
    let threads = request_par_threads(
        grouped.len(),
        grouped
            .values()
            .map(|g| estimated_work(&g.series, &options.range))
            .sum(),
    );
    let reduce_group =
        |(label_value, group_data): (String, GroupedSeriesData<MRangeSeriesMeta<'_>>)| {
            if deadline.passed() {
                return GroupPartialsResult {
                    group_label_value: label_value,
                    source_keys: Vec::new(),
                    timestamps: Vec::new(),
                    states: Vec::new(),
                    column_count: 1,
                };
            }
            let mut source_keys: Vec<Vec<u8>> = group_data
                .series
                .iter()
                .map(|m| m.source_key.clone())
                .collect();
            source_keys.sort();

            // Per-series pipeline (aggregation included when present),
            // ascending; the group reducer runs once, across series.
            let (timestamps, states, column_count) = if let Some(columns) = multi_columns {
                let iterators = group_data
                    .series
                    .iter()
                    .map(|meta| {
                        create_row_iterator(meta.series, &options.range, meta.latest, false)
                    })
                    .collect();
                let (timestamps, states) = reduce_group_rows(iterators, &reducer, columns, limit);
                (timestamps, states, columns)
            } else {
                let iterators = group_data
                    .series
                    .iter()
                    .map(|meta| {
                        create_range_iterator(meta.series, &options.range, meta.latest, false)
                    })
                    .collect();
                let (timestamps, states) = reduce_group_samples(iterators, &reducer, limit);
                (timestamps, states, 1)
            };

            GroupPartialsResult {
                group_label_value: label_value,
                source_keys,
                timestamps,
                states,
                column_count,
            }
        };
    let results: Vec<GroupPartialsResult> = if threads == 1 {
        grouped.into_iter().map(reduce_group).collect()
    } else {
        grouped
            .into_iter()
            .iter_into_par_rayon()
            .num_threads(threads)
            .map(reduce_group)
            .collect()
    };
    deadline.finish(results)
}

/// One group's partials from its members' ascending sample streams: merged by timestamp,
/// then each bucket reduced to a mergeable state. `limit` is the COUNT push-down.
fn reduce_group_samples<'a, I>(
    iterators: Vec<I>,
    reducer: &PartialReducer,
    limit: Option<SampleLimit>,
) -> (Vec<Timestamp>, Vec<PartialState>)
where
    I: Iterator<Item = Sample> + 'a,
{
    let rows = PartialSampleReducer::new(KWayMerge::new(iterators), reducer.clone());
    match limit {
        Some(limit) => limit.apply(rows).unzip(),
        None => rows.unzip(),
    }
}

/// [`reduce_group_samples`] for multi-aggregation rows: `columns` states per bucket, one per
/// aggregation column, flattened row-major.
fn reduce_group_rows<'a, I>(
    iterators: Vec<I>,
    reducer: &PartialReducer,
    columns: usize,
    limit: Option<SampleLimit>,
) -> (Vec<Timestamp>, Vec<PartialState>)
where
    I: Iterator<Item = MultiSample> + 'a,
{
    let rows = PartialRowReducer::new(KWayMerge::new(iterators), reducer.clone(), columns);
    let (timestamps, buckets): (Vec<Timestamp>, Vec<_>) = match limit {
        Some(limit) => limit.apply(rows).unzip(),
        None => rows.unzip(),
    };
    (timestamps, buckets.into_iter().flatten().collect())
}

/// Who a node's TS.MRANGE results are for, which decides how they are shaped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MRangeScope {
    /// The client itself: grouped and sorted here, uncompressed.
    Client,
    /// A coordinator on another node: per-series results, compressed for the wire.
    RemoteShard,
    /// This node's own coordinator. Shaped like [`Self::RemoteShard`], but the results
    /// never leave the process, so compressing them would only cost an encode here
    /// and a decode in the coordinator.
    LocalShard,
}

impl MRangeScope {
    fn is_shard(self) -> bool {
        self != MRangeScope::Client
    }

    /// Whether per-series samples go through the wire encoding
    /// ([`samples_to_chunk_lossless`]).
    pub(crate) fn compress(self) -> bool {
        self == MRangeScope::RemoteShard
    }
}

/// `expired` says whether a shard's requester has stopped waiting: the decode, which runs under
/// the lock, stops between series once it has.
pub(crate) fn process_mrange_query(
    ctx: &Context,
    options: MRangeOptions,
    scope: MRangeScope,
    limit: Option<SampleLimit>,
    expired: &(dyn Fn() -> bool + Sync),
) -> ValkeyResult<Vec<MRangeSeriesResult>> {
    if options.filters.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }

    // ACL is enforced per matched key inside `series_by_selectors`: the query
    // fails closed if the filter matches any series the caller cannot read.
    // (An all-keys gate here would wrongly reject users who only have access to
    // the keys they actually match, and is inconsistent with TS.MGET.)
    let series_guards = series_by_selectors(ctx, &options.filters, None)?;

    let series_metas: Vec<MRangeSeriesMeta> = series_guards
        .iter()
        .map(|(guard, key)| MRangeSeriesMeta {
            series: guard,
            source_key: key.as_slice().to_vec(),
            rts_empty: rts_empties(ctx, guard, &options),
            group_label_value: None,
            latest: {
                // This is done upfront to enable parallel series processing below
                // (Context cannot be shared across threads)
                get_latest(&options.range, ctx, guard)
            },
        })
        .collect();

    process_mrange(series_metas, options, scope, limit, expired)
}

fn process_mrange(
    metas: Vec<MRangeSeriesMeta>,
    options: MRangeOptions,
    scope: MRangeScope,
    limit: Option<SampleLimit>,
    expired: &(dyn Fn() -> bool + Sync),
) -> ValkeyResult<Vec<MRangeSeriesResult>> {
    let is_clustered = scope.is_shard();
    let mut options = options;
    let mut metas = metas;

    if let Some(grouping) = &options.grouping {
        collect_group_label_values(&mut metas, grouping);
        // `is_clustered` here means that we are being called from a remote node. Since grouping
        // is cross-series, it can only be done when all results are available in the caller node.
        // However, we need to tag each series with the grouping label value (done above), so we can
        // group them by the grouping label when they are returned to the client.
        //
        // We remove grouping from the options here. The full request options are available in the done
        // handler, so we can use them to group the series.
        if is_clustered {
            // A series without the label belongs to no group, so it is not sent at all:
            // on the wire a missing value and an empty one look the same, and the
            // coordinator would group it under the empty value.
            metas.retain(|meta| meta.group_label_value.is_some());
            options.grouping = None;
            // The coordinator labels a group from its key, reducer and sources only, so a
            // member's own labels would be built and shipped just to be dropped.
            options.with_labels = false;
            options.selected_labels = Arc::default();
        }
    }
    let is_grouped = options.grouping.is_some();
    let exclude_empty = options.exclude_empty;

    if is_clustered {
        // Shard side: a series lives entirely on one shard, so its emptiness is
        // already decided here and dropping it now only saves transfer. The
        // coordinator re-applies EXCLUDEEMPTY regardless, so a peer that ignores
        // the request flag still yields the same reply.
        let deadline = ReadDeadline::new(expired);
        let items = handle_non_grouped(metas, options, scope, limit, &deadline);
        let mut items = deadline.finish(items)?;
        if exclude_empty {
            items.retain(|item| !item.data.is_empty());
        }
        return Ok(items);
    }

    let mut items = if is_grouped {
        handle_grouping(metas, options, &ReadDeadline::new(&|| false))?
    } else {
        handle_non_grouped(
            metas,
            options,
            MRangeScope::Client,
            None,
            &ReadDeadline::new(&|| false),
        )
    };

    // EXCLUDEEMPTY is rejected together with GROUPBY at parse time, so this only
    // ever trims per-series results.
    if exclude_empty {
        items.retain(|item| !item.data.is_empty());
    }

    sort_mrange_results(&mut items, is_grouped);

    Ok(items)
}

/// The destination's still-open bucket, when `LATEST` asks for it.
///
/// Delegates to the single-key helper rather than re-deriving the rule. A local copy here
/// checked only that the bucket's timestamp fell inside the requested range, and so was
/// missing two conditions the shared version carries: the retention clamp, and the
/// `end_ts > last_timestamp()` guard that keeps an open bucket hidden unless the query
/// reaches past the last *stored* sample. Without them TS.MRANGE reported an open bucket
/// that TS.RANGE — and the reference — both omit, so the engine disagreed with itself
/// (found by the Tier C fuzzer). Keeping one implementation is what stops that recurring.
fn get_latest(options: &RangeOptions, ctx: &Context, series: &TimeSeries) -> Option<Sample> {
    get_range_latest_sample(ctx, series, options)
        .filter(|s| options.value_filter.is_none_or(|vf| vf.is_match(s.value)))
}

/// [`rts_reverse_latest_empties_series`] for one series of `options`. GROUPBY reads are not
/// affected on RTS: a group's members are read ascending whatever the reply's order.
fn rts_empties(ctx: &Context, series: &TimeSeries, options: &MRangeOptions) -> bool {
    options.grouping.is_none()
        && rts_reverse_latest_empties_series(
            ctx,
            series,
            &options.range,
            options.is_reverse || options.reply_reverse,
        )
}

fn create_iter<'a>(
    series: &'a TimeSeries,
    options: &MRangeOptions,
    latest: Option<Sample>,
) -> Box<dyn Iterator<Item = Sample> + 'a> {
    create_range_iterator_for_reply(
        series,
        &options.range,
        latest,
        options.is_reverse,
        options.is_reverse || options.reply_reverse,
    )
}

/// Stops a shard's decode once its requester has given up. Decoding runs on a pool, so each
/// series or group asks before starting, what it returns is discarded, and [`Self::finish`]
/// turns the whole read into the error. A read that got to the end is answered however late:
/// only a read with work left is abandoned.
struct ReadDeadline<'a> {
    expired: &'a (dyn Fn() -> bool + Sync),
    abandoned: AtomicBool,
}

impl<'a> ReadDeadline<'a> {
    fn new(expired: &'a (dyn Fn() -> bool + Sync)) -> Self {
        Self {
            expired,
            abandoned: AtomicBool::new(false),
        }
    }

    fn passed(&self) -> bool {
        if self.abandoned.load(Ordering::Relaxed) {
            return true;
        }
        let passed = (self.expired)();
        if passed {
            self.abandoned.store(true, Ordering::Relaxed);
        }
        passed
    }

    fn finish<T>(&self, results: T) -> ValkeyResult<T> {
        if self.abandoned.load(Ordering::Relaxed) {
            return Err(ValkeyError::Str(error_consts::FANOUT_REQUESTER_GAVE_UP));
        }
        Ok(results)
    }
}

/// Most sample-equivalents charged per series on top of its samples, for deciding whether a
/// request's decode is worth dispatching to the pool: iterator setup, chunk lookup, result
/// and the label set's reference. See [`decode_work`].
const PER_SERIES_WORK: usize = 32;

/// Work of decoding `samples` samples of one series, in the units of [`request_par_threads`].
///
/// The charge per series is capped at its samples, because handing a series to the pool costs
/// about what its fixed work does: a loop decodes 1,024 one-sample series in 121 µs and the
/// pool in 173 µs. From there the pool starts to win at about 110 series of 16 samples and 16
/// of 100 (M2, pool of 4, 2026-12-19).
fn decode_work(samples: usize) -> usize {
    samples + samples.min(PER_SERIES_WORK)
}

/// Work estimate for a set of series over the request's range.
fn estimated_work<M: GroupMember>(metas: &[M], options: &RangeOptions) -> usize {
    let (start, end) = options.get_timestamp_range();
    metas
        .iter()
        .map(|m| decode_work(m.estimated_samples(start, end)))
        .sum()
}

/// `work` for a decode whose samples are also wire-encoded when `compress`: encoding a
/// sample costs about what decoding it does, so the same series are worth the pool at
/// half the size.
fn work_with_encoding(work: usize, compress: bool) -> usize {
    if compress {
        work.saturating_mul(2)
    } else {
        work
    }
}

pub(crate) fn sort_mrange_results(results: &mut [MRangeSeriesResult], is_grouped: bool) {
    if is_grouped {
        results.sort_by(|a, b| a.group_label_value.cmp(&b.group_label_value));
    } else {
        results.sort_by(|a, b| a.key.cmp(&b.key));
    }
}

fn handle_non_grouped(
    metas: Vec<MRangeSeriesMeta>,
    options: MRangeOptions,
    scope: MRangeScope,
    limit: Option<SampleLimit>,
    deadline: &ReadDeadline<'_>,
) -> Vec<MRangeSeriesResult> {
    let compress = scope.compress();
    // A shard ships its series in time order; only a reverse `twa` read reaches it reversed.
    let descending = scope.is_shard() && options.is_reverse;
    let is_multi = options
        .range
        .aggregation
        .as_ref()
        .is_some_and(|a| a.is_multi());

    let work = work_with_encoding(estimated_work(&metas, &options.range), compress);
    let threads = request_par_threads(metas.len(), work);
    let answer_one = |meta: MRangeSeriesMeta<'_>| {
        if deadline.passed() {
            return MRangeSeriesResult::default();
        }
        // Multi-aggregation yields rows, which chunks cannot store. Under
        // aggregation push-down a shard produces these rows too; they ship
        // as per-column chunks (SeriesRangeResponse.columns), so the
        // clustered path is valid here.
        let data = if meta.rts_empty {
            empty_result_data(is_multi)
        } else if is_multi {
            let reply_reverse = options.is_reverse || options.reply_reverse;
            let iter = match limit {
                Some(SampleLimit::Tail(count)) => create_row_tail_iterator(
                    meta.series,
                    &options.range,
                    meta.latest,
                    count,
                    reply_reverse,
                ),
                limit => {
                    let iter = create_row_iterator_for_reply(
                        meta.series,
                        &options.range,
                        meta.latest,
                        options.is_reverse,
                        reply_reverse,
                    );
                    match limit {
                        Some(limit) => limit.apply(iter),
                        None => iter,
                    }
                }
            };
            SeriesResultData::Rows(collect_ascending(iter, descending))
        } else {
            let iter = match limit {
                Some(SampleLimit::Tail(count)) => create_range_tail_iterator(
                    meta.series,
                    &options.range,
                    meta.latest,
                    count,
                    options.is_reverse || options.reply_reverse,
                ),
                limit => {
                    let iter = create_iter(meta.series, &options, meta.latest);
                    match limit {
                        Some(limit) => limit.apply(iter),
                        None => iter,
                    }
                }
            };
            let samples = collect_ascending(iter, descending);
            // Only a response that crosses the network is worth compressing —
            // and only once it holds enough samples to pay for the chunk
            // header (see `samples_to_chunk`).
            if compress {
                SeriesResultData::Chunk(samples_to_chunk_lossless(samples))
            } else {
                let chunk = UncompressedChunk::from_vec(samples);
                SeriesResultData::Chunk(TimeSeriesChunk::Uncompressed(chunk))
            }
        };

        let labels = reply_labels(meta.series, &options);

        MRangeSeriesResult {
            group_label_value: meta.group_label_value,
            key: meta.source_key,
            labels,
            sources: Vec::new(),
            data,
        }
    };
    if threads == 1 {
        metas.into_iter().map(answer_one).collect()
    } else {
        metas
            .into_par_rayon()
            .num_threads(threads)
            .map(answer_one)
            .collect()
    }
}

/// A series' reply with no samples, in the shape its query yields.
fn empty_result_data(is_multi: bool) -> SeriesResultData {
    if is_multi {
        SeriesResultData::Rows(Vec::new())
    } else {
        SeriesResultData::Chunk(TimeSeriesChunk::Uncompressed(UncompressedChunk::default()))
    }
}

/// GROUPBY/REDUCE over `metas`. `deadline` is asked before each member series is bucketed and
/// before each group is merged; once it has passed, the rest is skipped and the caller's
/// [`ReadDeadline::finish`] turns the read into an error.
fn handle_grouping<M: GroupMember>(
    metas: Vec<M>,
    options: MRangeOptions,
    deadline: &ReadDeadline,
) -> ValkeyResult<Vec<MRangeSeriesResult>> {
    // Callers only reach this function after confirming `options.grouping.is_some()`
    // (see `process_mrange`); a `None` here would mean that invariant broke.
    let Some(grouping) = &options.grouping else {
        debug_assert!(false, "handle_grouping called without grouping options");
        return Err(ValkeyError::Str(error_consts::INTERNAL_ERROR));
    };

    let grouped_series_map = group_series_by_label(metas, grouping, options.with_labels);

    if grouped_series_map.is_empty() {
        return Ok(vec![]);
    }

    let mut options = options;
    let count = options.range.count;
    options.range.count = None;

    let total_work: usize = grouped_series_map
        .values()
        .map(|g| estimated_work(&g.series, &options.range))
        .sum();
    let threads = request_par_threads(grouped_series_map.len(), total_work);

    let is_multi = options
        .range
        .aggregation
        .as_ref()
        .is_some_and(|a| a.is_multi());

    // Aggregated single-column GROUPBY: decode and bucket every member series of every
    // group in parallel over *series* (not groups, so one big group still uses the pool),
    // then fold each group's rows into its bucket table in series order — the same order
    // this function's k-way merge yields, so the reduce is bit-identical to that fallback
    // for the same member order. This does not promise bit-identical cluster replies:
    // the fanout coordinator uses a separate reduction pipeline. Groups the grid cannot
    // serve fall through to the merge below.
    let (dense, mut merged) =
        plan_dense_groups(grouped_series_map, &options, count, DENSE_STAGING_MAX_ROWS);

    let mut items: Vec<MRangeSeriesResult> = Vec::with_capacity(dense.len() + merged.len());
    if !dense.is_empty() {
        let grouping = options
            .grouping
            .as_ref()
            .expect("Grouping options should be present");
        let template = grouping.aggregation.create_aggregator();
        let series_refs: Vec<&M> = dense.iter().flat_map(|(_, g, _)| g.series.iter()).collect();
        let series_threads = request_par_threads(series_refs.len(), total_work);
        let bucket_rows = |meta: &&M| {
            if deadline.passed() {
                return Vec::new();
            }
            series_bucket_rows(*meta, &options.range)
        };
        let mut rows: Vec<Vec<Sample>> = if series_threads == 1 {
            series_refs.iter().map(bucket_rows).collect()
        } else {
            series_refs
                .par_rayon()
                .num_threads(series_threads)
                .map(bucket_rows)
                .collect()
        };
        let mut rows = rows.drain(..);
        for (label_value, group_data, grid) in dense {
            let group_rows: Vec<Vec<Sample>> =
                rows.by_ref().take(group_data.series.len()).collect();
            match fold_group_rows(&grid, &template, &group_rows) {
                Some(samples) => {
                    let samples = collect_samples(samples.into_iter(), options.is_reverse, count);
                    items.push(grouped_result(label_value, group_data, grouping, samples));
                }
                None => merged.push((label_value, group_data)),
            }
        }
    }

    let reduce_merged = |(label_value, group_data): MergedGroup<_>| {
        if deadline.passed() {
            return MRangeSeriesResult::default();
        }
        let grouping = options
            .grouping
            .as_ref()
            .expect("Grouping options should be present");
        let data = if is_multi {
            let rows = get_grouped_rows(&group_data.series, &options, grouping, count);
            SeriesResultData::Rows(rows)
        } else {
            let samples = get_grouped_samples(&group_data.series, &options, grouping, count);
            // Grouping only runs on the node answering the client
            // (`process_mrange` returns early when clustered), so these
            // samples never cross the network and compressing them would
            // only be undone by the reply serializer.
            SeriesResultData::Chunk(TimeSeriesChunk::Uncompressed(UncompressedChunk::from_vec(
                samples,
            )))
        };
        let labels = group_data.labels.into();
        let key = format!("{}={}", grouping.group_label, label_value).into_bytes();
        MRangeSeriesResult {
            key,
            group_label_value: Some(label_value),
            labels,
            sources: group_data.source_keys,
            data,
        }
    };
    // `threads` was sized for every group, but the dense table may have served most of
    // them (or all, leaving nothing here): one group or none is not worth the pool.
    if threads == 1 || merged.len() < 2 {
        items.extend(merged.into_iter().map(reduce_merged));
    } else {
        let merged_items: Vec<MRangeSeriesResult> = merged
            .into_iter()
            .iter_into_par_rayon()
            .num_threads(threads)
            .map(reduce_merged)
            .collect();
        items.extend(merged_items);
    }

    Ok(items)
}

/// One reduced group as a result row, its samples as an uncompressed chunk (grouping only
/// runs on the node answering the client, so they never cross the network).
fn grouped_result<M>(
    label_value: String,
    group_data: GroupedSeriesData<M>,
    grouping: &RangeGroupingOptions,
    samples: Vec<Sample>,
) -> MRangeSeriesResult {
    MRangeSeriesResult {
        key: format!("{}={}", grouping.group_label, label_value).into_bytes(),
        group_label_value: Some(label_value),
        labels: group_data.labels.into(),
        sources: group_data.source_keys,
        data: SeriesResultData::Chunk(TimeSeriesChunk::Uncompressed(UncompressedChunk::from_vec(
            samples,
        ))),
    }
}

/// The bucket grid an aggregated GROUPBY reduces on: every member series is bucketed with
/// the same `ALIGN` and bucket duration, so a row's timestamp identifies its bucket and the
/// group's reduce is a fold into a table indexed by bucket, not a merge of sorted streams.
struct BucketGrid {
    /// True start of the bucket the query window opens in; slot 0.
    origin: Timestamp,
    align: Timestamp,
    duration: u64,
    slots: usize,
}

/// More buckets than this and the table is not worth its memory against the merge
/// (a `-`/`+` window over a sparse series with a one-millisecond bucket is legal).
const DENSE_GROUP_MAX_SLOTS: usize = 1 << 20;

/// Bucket rows the dense path may stage at once across every group (64 MiB of
/// samples). The slot cap bounds one group's table, not series × buckets; groups
/// past this budget take the streaming merge instead.
const DENSE_STAGING_MAX_ROWS: usize = 4 << 20;

type DenseGroup<M> = (String, GroupedSeriesData<M>, BucketGrid);
type MergedGroup<M> = (String, GroupedSeriesData<M>);

/// Splits groups between the bucket table and the merge. A group takes the merge when
/// the grid cannot serve it, when an ascending `COUNT` asks for fewer buckets than the
/// grid spans (the merge stops after `count` buckets; the table decodes all of them),
/// or when staging its rows would exceed `budget` rows across the dense groups.
fn plan_dense_groups<M: GroupMember>(
    groups: impl IntoIterator<Item = MergedGroup<M>>,
    options: &MRangeOptions,
    count: Option<usize>,
    budget: usize,
) -> (Vec<DenseGroup<M>>, Vec<MergedGroup<M>>) {
    let is_multi = options
        .range
        .aggregation
        .as_ref()
        .is_some_and(|a| a.is_multi());
    let mut dense = Vec::new();
    let mut merged = Vec::new();
    let mut staged = 0usize;
    for (label_value, group_data) in groups {
        let grid = (!is_multi)
            .then(|| BucketGrid::for_query(&options.range, &group_data.series))
            .flatten()
            .filter(|grid| options.is_reverse || count.is_none_or(|c| c >= grid.slots))
            .filter(|grid| {
                let rows: usize = group_data
                    .series
                    .iter()
                    .map(|meta| estimated_bucket_rows(meta, &options.range, grid))
                    .sum();
                let fits = rows <= budget.saturating_sub(staged);
                if fits {
                    staged += rows;
                }
                fits
            });
        match grid {
            Some(grid) => dense.push((label_value, group_data, grid)),
            None => merged.push((label_value, group_data)),
        }
    }
    (dense, merged)
}

/// Upper bound on the rows [`series_bucket_rows`] yields for `meta`: the buckets its own
/// extent spans inside the window, and without `EMPTY` no more than one per sample.
fn estimated_bucket_rows<M: GroupMember>(
    meta: &M,
    range: &RangeOptions,
    grid: &BucketGrid,
) -> usize {
    let (mut first, mut last) = meta.extent().unwrap_or((Timestamp::MAX, Timestamp::MIN));
    if let Some(latest) = meta.latest() {
        first = first.min(latest.timestamp);
        last = last.max(latest.timestamp);
    }
    let (start, end) = range.get_timestamp_range();
    let (start, end) = (start.max(first), end.min(last));
    if start > end {
        return 0;
    }
    let buckets = ((end - start) as u64 / grid.duration) as usize + 2;
    let report_empty = range.aggregation.as_ref().is_some_and(|a| a.report_empty);
    let rows = if report_empty {
        buckets
    } else {
        buckets.min(meta.total_samples() + usize::from(meta.latest().is_some()))
    };
    rows.min(grid.slots)
}

impl BucketGrid {
    /// `None` when the query does not aggregate, when a bucket could start before 0 (the
    /// reported timestamp is clamped there, which folds distinct buckets onto one
    /// timestamp — the merge already treats those as one, but a table cannot address them),
    /// or when the window spans more buckets than the cap.
    fn for_query<M: GroupMember>(range: &RangeOptions, members: &[M]) -> Option<Self> {
        let agg = range.aggregation.as_ref()?;
        let (start, end) = range.get_timestamp_range();
        // The grid is aligned on the query window, as every member's own iterator aligns it;
        // the table only needs to span the data, so an open `-`/`+` window is clipped to the
        // group's extent (a chained LATEST sample can lie past a series' last stored one).
        let align = agg.alignment.get_aligned_timestamp(start, end);
        let duration = agg.bucket_duration;
        if duration == 0 || members.is_empty() {
            return None;
        }
        let mut data_start = Timestamp::MAX;
        let mut data_end = Timestamp::MIN;
        for meta in members {
            // A compaction destination with no closed bucket yet stores nothing but can still
            // report an open LATEST bucket, so its LATEST counts toward the extent even with
            // no stored one; skipping it left that bucket off the grid, failing the fold and
            // sending the group back through the merge to be decoded again.
            if let Some(latest) = meta.latest() {
                data_start = data_start.min(latest.timestamp);
                data_end = data_end.max(latest.timestamp);
            }
            if let Some((first, last)) = meta.extent() {
                data_start = data_start.min(first);
                data_end = data_end.max(last);
            }
        }
        if data_start > data_end {
            return None;
        }
        let start = start.max(data_start);
        let end = end.min(data_end);
        if start > end {
            return None;
        }
        let origin = bucket_start_for(start, align, duration);
        if origin < 0 {
            return None;
        }
        let last = bucket_start_for(end, align, duration);
        // One slot past the last bucket: BUCKETTIMESTAMP `end` reports a bucket at its
        // upper edge, which `bucket_start_for` maps to the bucket after it.
        let slots = ((last - origin) as u64 / duration) as usize + 2;
        (slots <= DENSE_GROUP_MAX_SLOTS).then_some(Self {
            origin,
            align,
            duration,
            slots,
        })
    }

    /// Slot of a reported bucket timestamp, or `None` for one the grid cannot hold.
    #[inline]
    fn slot(&self, ts: Timestamp) -> Option<usize> {
        let start = bucket_start_for(ts, self.align, self.duration);
        if start < self.origin {
            return None;
        }
        let slot = ((start - self.origin) as u64 / self.duration) as usize;
        (slot < self.slots).then_some(slot)
    }

    /// The timestamp a slot reports: the first row that landed in it decides, so the
    /// table reproduces the merge's output exactly (including `BUCKETTIMESTAMP` mid/end
    /// and a clamped edge) rather than re-deriving it from the slot index.
    fn empty_table(&self, template: &Aggregator) -> DenseGroupTable {
        DenseGroupTable {
            slots: vec![None; self.slots],
            template: template.clone(),
        }
    }
}

/// One reduced bucket in the making: the reducer's state plus whether it accepted
/// anything — the same pair `SampleReducer` keeps per timestamp group.
#[derive(Clone)]
struct DenseSlot {
    timestamp: Timestamp,
    aggregator: Aggregator,
    has_samples: bool,
}

struct DenseGroupTable {
    slots: Vec<Option<DenseSlot>>,
    template: Aggregator,
}

impl DenseGroupTable {
    /// Folds one series' rows in. Rows arrive ascending per series and series are folded in
    /// group order, so each slot sees its contributions in exactly the order the k-way merge
    /// in `get_grouped_samples` would have yielded them (timestamp, then series) — the reduce
    /// is bit-identical for the same member order. This guarantee is local to this pipeline.
    /// Returns `false` for a row the grid cannot address; the caller then falls back.
    fn fold(&mut self, grid: &BucketGrid, rows: impl Iterator<Item = Sample>) -> bool {
        for row in rows {
            let Some(slot) = grid.slot(row.timestamp) else {
                return false;
            };
            let entry = self.slots[slot].get_or_insert_with(|| DenseSlot {
                timestamp: row.timestamp,
                aggregator: self.template.clone(),
                has_samples: false,
            });
            if entry.timestamp != row.timestamp {
                // Two reported timestamps in one bucket: not a grid the table can serve.
                return false;
            }
            if entry.aggregator.update(row.timestamp, row.value) {
                entry.has_samples = true;
            }
        }
        true
    }

    fn into_samples(self) -> Vec<Sample> {
        self.slots
            .into_iter()
            .flatten()
            .map(|mut slot| {
                let value = if slot.has_samples {
                    AggregationHandler::finalize(&mut slot.aggregator)
                } else {
                    slot.aggregator.empty_group_value()
                };
                Sample {
                    timestamp: slot.timestamp,
                    value,
                }
            })
            .collect()
    }
}

/// The bucket rows of one member series, ascending — what the merge would have pulled from
/// its iterator, materialised so the decode can run on any thread while the fold keeps
/// series order.
fn series_bucket_rows<M: GroupMember>(meta: &M, range: &RangeOptions) -> Vec<Sample> {
    meta.samples(range).collect()
}

/// Folds one group's per-series rows into a table; `None` when a row falls outside the grid
/// (the caller then runs the merge for that group).
fn fold_group_rows(
    grid: &BucketGrid,
    template: &Aggregator,
    rows_per_series: &[Vec<Sample>],
) -> Option<Vec<Sample>> {
    let mut table = grid.empty_table(template);
    for rows in rows_per_series {
        if !table.fold(grid, rows.iter().copied()) {
            return None;
        }
    }
    Some(table.into_samples())
}

/// The k-way merge reduce. `handle_grouping` has already tried the bucket table for
/// every group it could serve, so this never retries it.
fn get_grouped_samples<M: GroupMember>(
    series_metas: &[M],
    options: &MRangeOptions,
    grouping_options: &RangeGroupingOptions,
    count: Option<usize>,
) -> Vec<Sample> {
    // This function gets the raw samples from all series in the group, then applies the grouping
    // reducer across the samples.
    // todo: choose approach based on data size and available memory?
    let is_reverse = options.is_reverse;

    // todo(perf): with sufficient memory, we could parallel load all samples into memory first,
    // and construct the KWayMerge from those. In low memory, we could use the code
    // below which iterates sequentially
    //
    // Per-series iterators must not apply the group reducer: reduction happens once,
    // across series, in the SampleReducer below.
    //
    // They also run ascending (`false`), like `get_grouped_rows` and the shard-side path:
    // the k-way merge below yields its sources' order, and `collect_samples` reverses the
    // *reduced* stream. Feeding it descending sources made the merge's output order depend
    // on it buffering every iterator, which stopped holding once the merge was corrected.
    let iterators = series_metas
        .iter()
        .map(|meta| meta.samples(&options.range))
        .collect::<Vec<_>>();

    let multi_iter = KWayMerge::new(iterators);
    let aggregator = grouping_options.aggregation.create_aggregator();
    let reducer = SampleReducer::new(multi_iter, aggregator);

    collect_samples(reducer, is_reverse, count)
}

/// Multi-aggregation twin of `get_grouped_samples`: per-series row pipeline
/// (bucket aggregation, ascending), k-way merge by bucket timestamp, then a
/// column-wise reduce across the group's series.
fn get_grouped_rows<M: GroupMember>(
    series_metas: &[M],
    options: &MRangeOptions,
    grouping_options: &RangeGroupingOptions,
    count: Option<usize>,
) -> Vec<MultiSample> {
    let columns = options
        .range
        .aggregation
        .as_ref()
        .map(|a| a.aggregations.len())
        .expect("multi-aggregation grouping requires aggregation options");

    // Per-series pipelines run ascending; reversal and COUNT apply to the
    // reduced rows below.
    let iterators = series_metas
        .iter()
        .map(|meta| meta.rows(&options.range))
        .collect::<Vec<_>>();

    let multi_iter = KWayMerge::new(iterators);
    let aggregator = grouping_options.aggregation.create_aggregator();
    let reducer = RowReducer::new(multi_iter, aggregator, columns);

    collect_rows(reducer, options.is_reverse, count)
}

/// Apply reversal and COUNT to reduced rows. COUNT limits rows in the
/// requested order, so for reverse queries it applies after reversal
/// (returning the latest buckets).
pub(crate) fn collect_rows<I: Iterator<Item = MultiSample>>(
    iter: I,
    is_reverse: bool,
    count: Option<usize>,
) -> Vec<MultiSample> {
    if !is_reverse {
        return match count {
            Some(count) => iter.take(count).collect(),
            None => iter.collect(),
        };
    }
    // Reverse: only the last `count` rows can be returned, so hold no more than that.
    let mut rows: Vec<MultiSample> = match count {
        Some(count) => TailIter::new(iter, count).collect(),
        None => iter.collect(),
    };
    rows.reverse();
    rows
}

/// Apply reversal and COUNT to reduced samples. Like [`collect_rows`], COUNT limits samples in
/// the *requested* order, so a reverse query must reverse before truncating: taking from the
/// (ascending) iterator first would keep the oldest N and then merely reverse those, returning
/// the wrong window entirely rather than just the wrong order.
pub(crate) fn collect_samples<I: Iterator<Item = Sample>>(
    iter: I,
    is_reverse: bool,
    count: Option<usize>,
) -> Vec<Sample> {
    if !is_reverse {
        // Ascending: the requested order matches the iterator, so COUNT can stop it early.
        return match count {
            Some(count) => iter.take(count).collect(),
            None => iter.collect(),
        };
    }

    // Only the last `count` samples can be returned, so hold no more than that.
    let mut samples: Vec<Sample> = match count {
        Some(count) => TailIter::new(iter, count).collect(),
        None => iter.collect(),
    };
    samples.reverse();
    samples
}

/// The labels the reply shows of `series`, shared with it.
fn reply_labels(series: &TimeSeries, options: &MRangeOptions) -> ReplyLabels {
    if !options.with_labels && options.selected_labels.is_empty() {
        return ReplyLabels::default();
    }
    ReplyLabels::Series {
        labels: series.labels.clone(),
        selected: options.selected_labels.clone(),
    }
}

pub(crate) fn build_mrange_grouped_labels(
    group_label_name: &str,
    group_label_value: &str,
    reducer_name_str: &str,
    source_identifiers: &[Vec<u8>],
) -> Vec<Label> {
    // The `__source__` label is a label *value*, and labels are UTF-8 strings throughout the
    // module, so a source key holding a non-UTF-8 byte cannot round-trip here. This is the one
    // place a key name is rendered lossily; the reply's own key field stays raw bytes.
    let sources = source_identifiers
        .iter()
        .map(|key| key_for_display(key))
        .collect::<Vec<_>>()
        .join(",");
    vec![
        Label {
            name: group_label_name.into(),
            value: group_label_value.to_string(),
        },
        Label {
            name: REDUCER_KEY.into(),
            value: reducer_name_str.into(),
        },
        Label {
            name: SOURCE_KEY.into(),
            value: sources,
        },
    ]
}

fn collect_group_label_values(metas: &mut Vec<MRangeSeriesMeta>, grouping: &RangeGroupingOptions) {
    for meta in metas.iter_mut() {
        meta.group_label_value = meta
            .series
            .label_value(&grouping.group_label)
            .map(|s| s.to_string());
    }
}

struct GroupedSeriesData<M> {
    series: Vec<M>,
    labels: Vec<Label>,
    source_keys: Vec<Vec<u8>>,
}

fn group_series_by_label<M: GroupMember>(
    metas: Vec<M>,
    grouping: &RangeGroupingOptions,
    with_labels: bool,
) -> AHashMap<String, GroupedSeriesData<M>> {
    let mut grouped: AHashMap<String, GroupedSeriesData<M>> = AHashMap::new();
    let group_by_label_name = &grouping.group_label;
    let reducer_name = grouping.aggregation.aggregation_name();

    for mut meta in metas.into_iter() {
        if let Some(label_value_str) = meta.take_group_label_value() {
            let entry = grouped
                .entry(label_value_str)
                .or_insert_with(|| GroupedSeriesData {
                    series: Vec::new(),
                    labels: Vec::new(),
                    source_keys: Vec::new(),
                });
            entry.source_keys.push(meta.source_key().to_vec());
            entry.series.push(meta);
        }
    }

    for (label_value_str, group_data) in grouped.iter_mut() {
        group_data.source_keys.sort();
        if with_labels {
            group_data.labels = build_mrange_grouped_labels(
                group_by_label_name,
                label_value_str,
                reducer_name,
                &group_data.source_keys,
            );
        }
    }

    grouped
}

// -------- deferred (off-main-thread) MRANGE --------

/// One matched series with everything the deferred decode needs, gathered on
/// the main thread while the series guard is held: the copied chunks, the
/// `LATEST` sample, the EMPTY fill bounds (both need the live series), the
/// reply key and labels.
pub struct SnapshotSeries {
    pub key: Vec<u8>,
    pub labels: ReplyLabels,
    pub snapshot: RangeSnapshot,
    pub latest: Option<Sample>,
    pub empty_fill: EmptyFillBounds,
    /// The GROUPBY label's value, collected for the coordinator on a shard.
    pub group_label_value: Option<String>,
    /// RTS answers this series with no samples ([`rts_empties`]); never set under GROUPBY.
    pub rts_empty: bool,
}

/// Collects `iter`, reversing it when `descending`: a shard reads descending TWA newest first,
/// and the wire carries ascending samples.
fn collect_ascending<T>(iter: impl Iterator<Item = T>, descending: bool) -> Vec<T> {
    let mut items: Vec<T> = iter.collect();
    if descending {
        items.reverse();
    }
    items
}

/// Whether a snapshot can stand in for the series: `FILTER_BY_TS` needs the
/// series-backed base reader.
fn snapshot_supports(range: &RangeOptions) -> bool {
    // A snapshot holds the query window only; TWA reads neighbors outside it.
    range.timestamp_filter.is_none() && !range.reads_neighbors()
}

/// Whether a TS.MRANGE, or a shard's share of a clustered one, can be answered from snapshots.
/// GROUPBY included: standalone, the reduce runs over the snapshots as it does over the live
/// series ([`GroupMember`]); on a shard, each series is only tagged with its group and the
/// coordinator reduces.
pub(crate) fn is_snapshot_answerable(options: &MRangeOptions) -> bool {
    snapshot_supports(&options.range)
}

/// Main-thread time, in nanoseconds, from which a TS.MRANGE is deferred when no other client
/// is competing for the main thread. Deferring costs the caller a block/unblock round trip,
/// about 40 µs, so a shorter read is answered inline: nobody is known to be waiting, and the
/// caller would pay for it. Requests that do compete are deferred by the contention check
/// whatever their size.
const DEFER_MIN_HOLD_NS: usize = 350_000;

/// What an inline answer costs the main thread, for [`estimated_hold_ns`]. Rough figures from
/// timing the stages of 32 to 128 series of 1 and 120 samples (2026-12-19, Linux container on
/// an M2). They only place the cutoff, so being off by half does not matter; being off by ten
/// does, as charging every series alike was: it deferred 32 one-sample series, 25 µs of
/// work, and kept a 30,000-sample reply of 3 ms on the main thread.
///
/// Finding and opening a series, and its part of the reply besides labels and samples.
const HOLD_NS_PER_SERIES: usize = 700;
/// One label replied, name and value.
const HOLD_NS_PER_LABEL: usize = 80;
/// One sample decoded, and aggregated if the read does that.
const HOLD_NS_PER_SAMPLE_READ: usize = 15;
/// One value replied with its timestamp. Nearly all of it is the server's own reply calls.
const HOLD_NS_PER_VALUE_SHOWN: usize = 100;

/// Estimated time the main thread would spend answering `options` for `series` inline.
///
/// A GROUPBY is charged as if its members were replied one by one. Its reply is smaller, but
/// how much smaller is not known until the groups are built, and reducing has a cost too.
fn estimated_hold_ns(series: &TimeSeries, options: &MRangeOptions) -> usize {
    let range = &options.range;
    let (start, end) = range.get_timestamp_range();
    let count = range.count.unwrap_or(usize::MAX);
    let window = series.estimate_window(start, end);
    let samples = window.inside;
    // Decoded on the way to the window, whatever is then read of it.
    let passed_over = window.decoded - samples;
    let (read, shown) = match &range.aggregation {
        // COUNT stops the decode too, unless samples are passed over looking for a match.
        None if range.value_filter.is_none() => (samples.min(count), samples.min(count)),
        None => (samples, samples.min(count)),
        Some(_) if samples == 0 => (0, 0),
        Some(aggregation) => {
            let first = start.max(series.first_timestamp);
            let span = end
                .min(series.last_timestamp())
                .saturating_sub(first)
                .max(0) as u64;
            let buckets = (span / aggregation.bucket_duration.max(1)) as usize + 1;
            let rows = if aggregation.report_empty {
                buckets
            } else {
                buckets.min(samples)
            };
            let columns = aggregation.aggregations.len();
            (samples, rows.min(count).saturating_mul(columns))
        }
    };
    let labels = if options.with_labels {
        series.labels.len()
    } else {
        options.selected_labels.len()
    };
    (HOLD_NS_PER_SERIES + HOLD_NS_PER_LABEL * labels)
        .saturating_add(
            read.saturating_add(passed_over)
                .saturating_mul(HOLD_NS_PER_SAMPLE_READ),
        )
        .saturating_add(shown.saturating_mul(HOLD_NS_PER_VALUE_SHOWN))
}

/// Whether a lone read of `series` would hold the main thread for [`DEFER_MIN_HOLD_NS`].
fn worth_deferring<'a>(
    series: impl Iterator<Item = &'a TimeSeries>,
    options: &MRangeOptions,
) -> bool {
    let mut hold = 0usize;
    for series in series {
        hold = hold.saturating_add(estimated_hold_ns(series, options));
        if hold >= DEFER_MIN_HOLD_NS {
            return true;
        }
    }
    false
}

/// A non-clustered, non-grouped TS.MRANGE after its single key lookup: either
/// answered on the main thread, or snapshotted for decode off it.
pub(crate) enum LocalMRange<R> {
    Answered(Vec<MRangeSeriesResult>),
    Deferred(R, Vec<SnapshotSeries>),
}

/// Resolves and ACL-checks the series once, then defers when the request is
/// `contended` or long enough ([`worth_deferring`]), and `reserve` yields a
/// worker slot —
/// copying out what the decode needs while the guards are held. Otherwise it
/// answers inline, exactly as [`process_mrange_query`] would. `options` must
/// satisfy [`is_snapshot_answerable`].
pub(crate) fn local_mrange_query<R>(
    ctx: &Context,
    options: &MRangeOptions,
    contended: bool,
    reserve: impl FnOnce() -> Option<R>,
) -> ValkeyResult<LocalMRange<R>> {
    if options.filters.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }
    let series_guards = series_by_selectors(ctx, &options.filters, None)?;
    let slot =
        if contended || worth_deferring(series_guards.iter().map(|(guard, _)| &**guard), options) {
            reserve()
        } else {
            None
        };
    let Some(slot) = slot else {
        let metas = series_guards
            .iter()
            .map(|(guard, key)| MRangeSeriesMeta {
                series: guard,
                source_key: key.as_slice().to_vec(),
                rts_empty: rts_empties(ctx, guard, options),
                group_label_value: None,
                latest: get_latest(&options.range, ctx, guard),
            })
            .collect();
        return process_mrange(metas, options.clone(), MRangeScope::Client, None, &|| false)
            .map(LocalMRange::Answered);
    };
    let snapshots = match group_member_options(options) {
        Some(member_options) => snapshot_series(ctx, &series_guards, &member_options, None),
        None => snapshot_series(ctx, &series_guards, options, None),
    };
    Ok(LocalMRange::Deferred(slot, snapshots))
}

/// For a grouped query, the options each member is snapshotted with. A group is aggregated
/// per series before it is reduced, ascending and unlimited whatever the reply's order:
/// direction and COUNT apply to the reduced stream, and EMPTY must be told so. Members'
/// own labels are never reported, so they are not kept either.
fn group_member_options(options: &MRangeOptions) -> Option<MRangeOptions> {
    options.grouping.as_ref()?;
    let mut member = options.clone();
    member.is_reverse = false;
    member.reply_reverse = false;
    member.range.count = None;
    member.with_labels = false;
    member.selected_labels = Arc::default();
    Some(member)
}

/// How much of the window a series' snapshot must hold. A raw, unfiltered read emits every
/// stored sample of the window, so a COUNT reaches a known number of them from one end and
/// the chunks past those need not be copied under the lock. Aggregation and
/// `FILTER_BY_VALUE` break that count, and keep the whole window.
fn snapshot_keep(options: &MRangeOptions, limit: Option<SampleLimit>) -> SnapshotKeep {
    let range = &options.range;
    if range.aggregation.is_some() || range.value_filter.is_some() {
        return SnapshotKeep::All;
    }
    match (limit, range.count) {
        (Some(SampleLimit::Head(count)), _) => SnapshotKeep::Oldest(count),
        (Some(SampleLimit::Tail(count)), _) => SnapshotKeep::Newest(count),
        (None, Some(count)) if options.is_reverse => SnapshotKeep::Newest(count),
        (None, Some(count)) => SnapshotKeep::Oldest(count),
        (None, None) => SnapshotKeep::All,
    }
}

/// Copies out of each guarded series what the decode needs; the caller holds
/// the guards, so this runs under the lock. `limit` is the COUNT push-down the decode
/// will apply ([`decode_shard_snapshots`]); pass `None` when the decode limits something
/// other than one series' own stream, as a group reduce does.
fn snapshot_series(
    ctx: &Context,
    guards: &[(SeriesGuard, ValkeyString)],
    options: &MRangeOptions,
    limit: Option<SampleLimit>,
) -> Vec<SnapshotSeries> {
    guards
        .iter()
        .filter(|(guard, _)| takes_part(guard, options))
        .map(|(guard, key)| {
            let latest = get_latest(&options.range, ctx, guard);
            let mut snapshot = snapshot_one(guard, key.as_slice().to_vec(), latest, options, limit);
            snapshot.rts_empty = rts_empties(ctx, guard, options);
            snapshot
        })
        .collect()
}

/// Whether `series` contributes to the answer at all. Under GROUPBY a series without the
/// label belongs to no group, so it is neither copied nor, on a shard, sent: on the wire a
/// missing value and an empty one look the same, and the coordinator would group it
/// under the empty value.
fn takes_part(series: &TimeSeries, options: &MRangeOptions) -> bool {
    options
        .grouping
        .as_ref()
        .is_none_or(|grouping| series.label_value(&grouping.group_label).is_some())
}

/// One series' [`SnapshotSeries`]: everything [`decode_snapshot`] needs of it for `options`
/// and `limit`.
fn snapshot_one(
    series: &TimeSeries,
    key: Vec<u8>,
    latest: Option<Sample>,
    options: &MRangeOptions,
    limit: Option<SampleLimit>,
) -> SnapshotSeries {
    let (start, end) = options.range.get_timestamp_range();
    let reply_reverse = options.is_reverse || options.reply_reverse;
    SnapshotSeries {
        key,
        labels: reply_labels(series, options),
        snapshot: series.snapshot_range_keeping(start, end, snapshot_keep(options, limit)),
        latest,
        empty_fill: match limit {
            // As the live tail read tells EMPTY: only the last `count` rows are used.
            Some(SampleLimit::Tail(count)) => {
                range_tail_empty_fill_bounds(series, &options.range, count, reply_reverse)
            }
            _ => range_empty_fill_bounds(series, &options.range, options.is_reverse, reply_reverse),
        },
        rts_empty: false,
        group_label_value: options
            .grouping
            .as_ref()
            .and_then(|g| series.label_value(&g.group_label))
            .map(|v| v.to_string()),
    }
}

/// A shard's share of a clustered TS.MRANGE, under the lock: resolve and
/// ACL-check the series, then snapshot them. [`decode_shard_snapshots`] does
/// the rest once the lock is released, so the shard's main thread waits only
/// for the copy, not the decode. `options` must satisfy
/// [`is_snapshot_answerable`], and `limit` must be the one the decode is given.
pub(crate) fn snapshot_shard_mrange(
    ctx: &Context,
    options: &MRangeOptions,
    limit: Option<SampleLimit>,
) -> ValkeyResult<Vec<SnapshotSeries>> {
    if options.filters.is_empty() {
        return Err(ValkeyError::Str(error_consts::MISSING_FILTER));
    }
    let series_guards = series_by_selectors(ctx, &options.filters, None)?;
    // Under GROUPBY the coordinator labels a group from its key, reducer and sources only;
    // a member's own labels would be kept just to be dropped.
    if options.grouping.is_some() && (options.with_labels || !options.selected_labels.is_empty()) {
        let mut members = options.clone();
        members.with_labels = false;
        members.selected_labels = Arc::default();
        return Ok(snapshot_series(ctx, &series_guards, &members, limit));
    }
    Ok(snapshot_series(ctx, &series_guards, options, limit))
}

/// Decodes a shard's snapshots as `process_mrange` does for a clustered
/// request: per-series results with their group tags, wire-encoded when
/// `compress`, the COUNT push-down `limit` applied, EXCLUDEEMPTY applied, unsorted.
pub(crate) fn decode_shard_snapshots(
    series: Vec<SnapshotSeries>,
    options: &MRangeOptions,
    limit: Option<SampleLimit>,
    compress: bool,
    expired: &(dyn Fn() -> bool + Sync),
) -> ValkeyResult<Vec<MRangeSeriesResult>> {
    let work = series
        .iter()
        .map(|s| decode_work(s.snapshot.estimated_samples()))
        .sum();
    let threads = request_par_threads(series.len(), work_with_encoding(work, compress));
    // The decode runs after the lock is released, so it is where a requester that
    // has given up stops this share, as `handle_non_grouped` does under the lock.
    let deadline = ReadDeadline::new(expired);
    let decode_one = |s: SnapshotSeries| {
        if deadline.passed() {
            return MRangeSeriesResult::default();
        }
        decode_snapshot(s, options, limit, compress)
    };
    let items: Vec<MRangeSeriesResult> = if threads == 1 {
        series.into_iter().map(decode_one).collect()
    } else {
        series
            .into_par_rayon()
            .num_threads(threads)
            .map(decode_one)
            .collect()
    };
    let mut items = deadline.finish(items)?;
    if options.exclude_empty {
        items.retain(|item| !item.data.is_empty());
    }
    Ok(items)
}

/// A shard's share of a pushed-down GROUPBY, under the lock: resolve and ACL-check the series
/// (per matched key, in `snapshot_shard_mrange`), then snapshot them with their group labels.
/// [`decode_group_partials`] does the rest once the lock is released. `options` must
/// carry the grouping and no `FILTER_BY_TS`.
pub(crate) fn snapshot_shard_group_partials(
    ctx: &Context,
    options: &MRangeOptions,
    limit: Option<SampleLimit>,
) -> ValkeyResult<Vec<SnapshotSeries>> {
    snapshot_shard_mrange(ctx, options, group_member_limit(options, limit))
}

/// What of a group member's own window a group COUNT of `limit` needs copied. COUNT applies
/// to the group's reduced stream, but on a raw read each of the group's last `count`
/// timestamps is among the last `count` samples of every member holding it (and likewise
/// for the first): a member's sample there has fewer than `count` group timestamps after it,
/// so fewer than `count` samples of its own. Aggregation and `FILTER_BY_VALUE` break that
/// count, so those members keep their whole window.
fn group_member_limit(options: &MRangeOptions, limit: Option<SampleLimit>) -> Option<SampleLimit> {
    let range = &options.range;
    limit.filter(|_| range.aggregation.is_none() && range.value_filter.is_none())
}

/// [`process_mrange_group_partials`] over snapshots: group by the captured label (series
/// without it take no part), run each member's ascending pipeline, and reduce each group's
/// buckets to partial states. Runs without the lock.
pub(crate) fn decode_group_partials(
    series: Vec<SnapshotSeries>,
    options: &MRangeOptions,
    reducer: &PartialReducer,
    limit: Option<SampleLimit>,
    expired: &(dyn Fn() -> bool + Sync),
) -> ValkeyResult<Vec<GroupPartialsResult>> {
    let mut grouped: AHashMap<String, Vec<SnapshotSeries>> = AHashMap::new();
    for mut s in series {
        if let Some(label_value) = s.group_label_value.take() {
            grouped.entry(label_value).or_default().push(s);
        }
    }

    // Multi-aggregation reduces column-wise: N states per bucket, one per
    // aggregation column, all with the same REDUCE type.
    let multi_columns = options
        .range
        .aggregation
        .as_ref()
        .filter(|a| a.is_multi())
        .map(|a| a.aggregations.len());

    let work = grouped
        .values()
        .flatten()
        .map(|s| decode_work(s.snapshot.estimated_samples()))
        .sum();
    let threads = request_par_threads(grouped.len(), work);
    // As in `process_mrange_group_partials`: a requester that has given up stops the
    // reduce between groups, and the share answers with the error.
    let deadline = ReadDeadline::new(expired);
    let reduce_group = |(label_value, members): (String, Vec<SnapshotSeries>)| {
        if deadline.passed() {
            return GroupPartialsResult {
                group_label_value: label_value,
                source_keys: Vec::new(),
                timestamps: Vec::new(),
                states: Vec::new(),
                column_count: 1,
            };
        }
        let mut source_keys: Vec<Vec<u8>> = members.iter().map(|s| s.key.clone()).collect();
        source_keys.sort();

        // The live path's base reader over the copied chunks, unboxed, so each
        // member's aggregation inlines the decode as it does on the live path.
        let (timestamps, states, column_count) = if let Some(columns) = multi_columns {
            let iterators = members
                .iter()
                .map(|s| {
                    create_row_iterator_from_base(
                        s.snapshot.sample_iter(false),
                        &options.range,
                        s.latest,
                        s.empty_fill,
                        false,
                    )
                })
                .collect();
            let (timestamps, states) = reduce_group_rows(iterators, reducer, columns, limit);
            (timestamps, states, columns)
        } else {
            let iterators = members
                .iter()
                .map(|s| {
                    create_range_iterator_from_base(
                        s.snapshot.sample_iter(false),
                        &options.range,
                        s.latest,
                        false,
                        s.empty_fill,
                    )
                })
                .collect();
            let (timestamps, states) = reduce_group_samples(iterators, reducer, limit);
            (timestamps, states, 1)
        };

        GroupPartialsResult {
            group_label_value: label_value,
            source_keys,
            timestamps,
            states,
            column_count,
        }
    };
    let results: Vec<GroupPartialsResult> = if threads == 1 {
        grouped.into_iter().map(reduce_group).collect()
    } else {
        grouped
            .into_iter()
            .iter_into_par_rayon()
            .num_threads(threads)
            .map(reduce_group)
            .collect()
    };
    deadline.finish(results)
}

/// One snapshot through the pipeline `handle_non_grouped` runs over a live
/// series. Grouping never applies here: a standalone deferred request has none,
/// and a shard leaves the reduce to the coordinator. `limit` must be the one the
/// snapshot was taken with ([`snapshot_series`]).
fn decode_snapshot(
    s: SnapshotSeries,
    options: &MRangeOptions,
    limit: Option<SampleLimit>,
    compress: bool,
) -> MRangeSeriesResult {
    if s.rts_empty {
        let is_multi = options
            .range
            .aggregation
            .as_ref()
            .is_some_and(|a| a.is_multi());
        return MRangeSeriesResult {
            group_label_value: s.group_label_value,
            key: s.key,
            labels: s.labels,
            sources: Vec::new(),
            data: empty_result_data(is_multi),
        };
    }
    // Multi-aggregation yields rows, aggregated ascending and reversed at the end, as
    // `create_row_iterator` does on the live series. Rows ship as per-column chunks, so
    // `compress` does not apply.
    if options
        .range
        .aggregation
        .as_ref()
        .is_some_and(|a| a.is_multi())
    {
        let rows = match limit {
            // The newest rows, read from the end of the window as the live path reads them.
            Some(SampleLimit::Tail(count)) => create_row_tail_iterator_from_snapshot(
                &s.snapshot,
                &options.range,
                s.latest,
                count,
                s.empty_fill,
            )
            .collect(),
            limit => {
                let iter = create_row_iterator_from_snapshot(
                    &s.snapshot,
                    &options.range,
                    s.latest,
                    s.empty_fill,
                    options.is_reverse,
                );
                match limit {
                    Some(limit) => limit.apply(iter).collect(),
                    None => iter.collect(),
                }
            }
        };
        return MRangeSeriesResult {
            group_label_value: s.group_label_value,
            key: s.key,
            labels: s.labels,
            sources: Vec::new(),
            data: SeriesResultData::Rows(rows),
        };
    }
    // The live path's reader over the copied chunks: decoded lazily, so COUNT stops the
    // decode, descending for a non-aggregated reverse query, and from the end of the
    // window for a newest-first COUNT.
    let samples: Vec<Sample> = match limit {
        Some(SampleLimit::Tail(count)) => create_range_tail_iterator_from_snapshot(
            &s.snapshot,
            &options.range,
            s.latest,
            count,
            s.empty_fill,
        )
        .collect(),
        limit => {
            let iter = create_range_iterator_from_snapshot(
                &s.snapshot,
                &options.range,
                s.latest,
                options.is_reverse,
                s.empty_fill,
            );
            match limit {
                Some(limit) => limit.apply(iter).collect(),
                None => iter.collect(),
            }
        }
    };
    let data = if compress {
        SeriesResultData::Chunk(samples_to_chunk_lossless(samples))
    } else {
        SeriesResultData::Chunk(TimeSeriesChunk::Uncompressed(UncompressedChunk::from_vec(
            samples,
        )))
    };
    MRangeSeriesResult {
        group_label_value: s.group_label_value,
        key: s.key,
        labels: s.labels,
        sources: Vec::new(),
        data,
    }
}

/// The off-thread half of a deferred standalone read: decode every snapshot through the same
/// pipeline `handle_non_grouped` uses, apply EXCLUDEEMPTY, sort by key. For GROUPBY, reduce
/// the groups as `handle_grouping` does and sort by group; the snapshots must then have been
/// taken with [`group_member_options`]. Fails only once `expired` reports the client gone,
/// with the work left skipped.
pub(crate) fn decode_snapshot_series(
    series: Vec<SnapshotSeries>,
    options: &MRangeOptions,
    expired: &(dyn Fn() -> bool + Sync),
) -> ValkeyResult<Vec<MRangeSeriesResult>> {
    if options.grouping.is_some() {
        // The live path's reduce, with snapshots for members.
        let deadline = ReadDeadline::new(expired);
        let items = handle_grouping(series, options.clone(), &deadline)?;
        let mut items = deadline.finish(items)?;
        sort_mrange_results(&mut items, true);
        return Ok(items);
    }
    // The shard decode with nothing pushed down: COUNT and the direction are in `options`,
    // and the samples go straight to the reply.
    let mut items = decode_shard_snapshots(series, options, None, false, expired)?;
    sort_mrange_results(&mut items, false);
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregators::AggregationType;
    use crate::series::TimeSeries;
    use crate::series::request_types::{AggregationOptions, AggregatorConfig};

    fn make_series(samples: &[(i64, f64)]) -> TimeSeries {
        let mut series = TimeSeries::default();
        for &(ts, value) in samples {
            let _ = series.add(ts, value, None);
        }
        series
    }

    fn meta<'a>(series: &'a TimeSeries, key: &str, group: Option<&str>) -> MRangeSeriesMeta<'a> {
        MRangeSeriesMeta {
            series,
            source_key: key.into(),
            latest: None,
            rts_empty: false,
            group_label_value: group.map(String::from),
        }
    }

    fn multi_options(bucket_duration: u64) -> MRangeOptions {
        MRangeOptions {
            range: RangeOptions {
                date_range: crate::series::TimestampRange::from_timestamps(0, 1000).unwrap(),
                aggregation: Some(AggregationOptions {
                    aggregations: smallvec::smallvec![
                        AggregationType::Avg.into(),
                        AggregationType::Max.into(),
                    ],
                    bucket_duration,
                    timestamp_output: Default::default(),
                    alignment: Default::default(),
                    report_empty: false,
                }),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn keys_of(results: &[MRangeSeriesResult]) -> Vec<&str> {
        // Keys are bytes; every key these tests build is ASCII, so the unwrap doubles as an
        // assertion that nothing mangled them on the way through.
        let mut keys: Vec<&str> = results
            .iter()
            .map(|r| std::str::from_utf8(&r.key).expect("test keys are ASCII"))
            .collect();
        keys.sort();
        keys
    }

    #[test]
    fn grouped_twa_calculates_forward_then_reverses_reduced_buckets() {
        let a = make_series(&[
            (2, 2.0),
            (8, f64::NAN),
            (12, 12.0),
            (18, 18.0),
            (22, f64::NAN),
            (28, 28.0),
        ]);
        let b = make_series(&[(0, 0.0), (9, 9.0), (11, f64::NAN), (19, 19.0), (30, 30.0)]);
        let members = [meta(&a, "a", None), meta(&b, "b", None)];
        let grouping = RangeGroupingOptions {
            group_label: "fleet".into(),
            aggregation: AggregationType::Sum.into(),
        };
        let mut options = multi_options(10);
        options.range.date_range = crate::series::TimestampRange::from_timestamps(0, 30).unwrap();
        let aggregation = options.range.aggregation.as_mut().unwrap();
        aggregation.aggregations = smallvec::smallvec![AggregationType::Twa.into()];
        aggregation.report_empty = true;
        let expected = vec![
            Sample::new(0, 10.5),
            Sample::new(10, 29.0),
            Sample::new(20, 49.0),
            Sample::new(30, 30.0),
        ];
        assert_eq!(
            get_grouped_samples(&members, &options, &grouping, None),
            expected
        );
        options.is_reverse = true;
        assert_eq!(
            get_grouped_samples(&members, &options, &grouping, Some(2)),
            expected.into_iter().rev().take(2).collect::<Vec<_>>()
        );
    }

    #[test]
    fn grouped_twa_and_ordinary_columns_reduce_independently() {
        let a = make_series(&[(0, 0.0), (10, 10.0), (20, 20.0), (30, 30.0)]);
        let b = make_series(&[(0, 0.0), (10, 20.0), (20, 40.0), (30, 60.0)]);
        let members = [meta(&a, "a", None), meta(&b, "b", None)];
        let grouping = RangeGroupingOptions {
            group_label: "fleet".into(),
            aggregation: AggregationType::Sum.into(),
        };
        let mut options = multi_options(10);
        options.range.date_range = crate::series::TimestampRange::from_timestamps(0, 30).unwrap();
        options.range.aggregation.as_mut().unwrap().aggregations =
            smallvec::smallvec![AggregationType::Twa.into(), AggregationType::Avg.into()];
        options.is_reverse = true;
        let rows = get_grouped_rows(&members, &options, &grouping, Some(2));
        assert_eq!(rows[0].timestamp, 30);
        assert_eq!(rows[0].values.as_slice(), &[90.0, 90.0]);
        assert_eq!(rows[1].timestamp, 20);
        assert_eq!(rows[1].values.as_slice(), &[75.0, 60.0]);
    }

    /// EXCLUDEEMPTY drops exactly the series that report nothing, and it judges
    /// the *reported* payload rather than the stored series: a series whose only
    /// in-range sample is NaN still reports and is kept, while one emptied by
    /// FILTER_BY_VALUE is dropped just like one with no samples in the range.
    fn one_series() -> TimeSeries {
        let mut series = TimeSeries::new();
        series.add(100, 1.0, None);
        series
    }

    /// A shard's decode stops once its requester's deadline has passed, and says so instead of
    /// answering with what it skipped.
    #[test]
    fn a_shard_decode_past_its_deadline_is_abandoned() {
        let series = one_series();
        let options = MRangeOptions {
            range: RangeOptions::with_range(0, 500).unwrap(),
            ..Default::default()
        };

        let result = process_mrange(
            vec![meta(&series, "s", None)],
            options,
            MRangeScope::RemoteShard,
            None,
            &|| true,
        );

        match result {
            Err(ValkeyError::Str(msg)) => assert_eq!(msg, error_consts::FANOUT_REQUESTER_GAVE_UP),
            Err(other) => panic!("expected the requester-gave-up error, got {other:?}"),
            Ok(_) => panic!("expected the requester-gave-up error, got results"),
        }
    }

    #[test]
    fn a_shard_decode_within_its_deadline_is_answered() {
        let series = one_series();
        let options = MRangeOptions {
            range: RangeOptions::with_range(0, 500).unwrap(),
            ..Default::default()
        };

        let results = process_mrange(
            vec![meta(&series, "s", None)],
            options,
            MRangeScope::RemoteShard,
            None,
            &|| false,
        )
        .unwrap();

        assert_eq!(keys_of(&results), vec!["s"]);
    }

    /// Time running out after the last series is not abandonment: the read is done.
    #[test]
    fn a_finished_read_is_answered_however_late() {
        let deadline = ReadDeadline::new(&|| true);
        assert!(deadline.finish(()).is_ok(), "nothing was skipped");
        assert!(deadline.passed());
        assert!(deadline.finish(()).is_err());

        let none = ReadDeadline::new(&|| false);
        assert!(!none.passed());
        assert!(none.finish(()).is_ok());
    }

    #[test]
    fn test_exclude_empty_drops_series_with_no_reported_samples() {
        let in_range = make_series(&[(100, 100.0), (400, 400.0)]);
        let out_of_range = make_series(&[(2000, 2000.0)]);
        let nan_only = make_series(&[(150, f64::NAN)]);

        let metas = || {
            vec![
                meta(&in_range, "s", None),
                meta(&out_of_range, "u", None),
                meta(&nan_only, "n", None),
            ]
        };

        let mut options = MRangeOptions {
            range: RangeOptions::with_range(0, 500).unwrap(),
            ..Default::default()
        };

        // Default: every matched series is reported, empty payload included.
        let results = process_mrange(metas(), options.clone(), MRangeScope::Client, None, &|| {
            false
        })
        .unwrap();
        assert_eq!(keys_of(&results), vec!["n", "s", "u"]);

        options.exclude_empty = true;
        let results = process_mrange(metas(), options.clone(), MRangeScope::Client, None, &|| {
            false
        })
        .unwrap();
        assert_eq!(
            keys_of(&results),
            vec!["n", "s"],
            "only `u` reports nothing"
        );

        // Shard side (clustered): same decision, made before the payload ships.
        let results = process_mrange(
            metas(),
            options.clone(),
            MRangeScope::RemoteShard,
            None,
            &|| false,
        )
        .unwrap();
        assert_eq!(keys_of(&results), vec!["n", "s"]);

        // A value filter that removes every sample makes a series empty too.
        options.range.value_filter = Some(crate::series::ValueFilter::new(0.0, 200.0).unwrap());
        let results =
            process_mrange(metas(), options, MRangeScope::Client, None, &|| false).unwrap();
        assert_eq!(
            keys_of(&results),
            vec!["s"],
            "NaN fails the value filter, leaving `n` with nothing to report"
        );
    }

    /// Under AGGREGATION, emptiness is decided on the buckets: a series with no
    /// in-range samples produces none and is dropped, and MREVRANGE ordering
    /// does not change which series survive.
    #[test]
    fn test_exclude_empty_with_aggregation_and_reverse() {
        let in_range = make_series(&[(100, 100.0), (400, 400.0)]);
        let out_of_range = make_series(&[(2000, 2000.0)]);

        let mut options = multi_options(100);
        options.range.date_range = crate::series::TimestampRange::from_timestamps(0, 500).unwrap();
        options.exclude_empty = true;

        for is_reverse in [false, true] {
            options.is_reverse = is_reverse;
            let metas = vec![meta(&in_range, "s", None), meta(&out_of_range, "u", None)];
            let results =
                process_mrange(metas, options.clone(), MRangeScope::Client, None, &|| false)
                    .unwrap();
            assert_eq!(keys_of(&results), vec!["s"], "reverse={is_reverse}");
            assert_eq!(rows_of(&results[0]).len(), 2);
        }
    }

    fn rows_of(result: &MRangeSeriesResult) -> &[MultiSample] {
        match &result.data {
            SeriesResultData::Rows(rows) => rows,
            SeriesResultData::Chunk(_) => panic!("expected multi-aggregation rows"),
        }
    }

    /// Non-grouped local MRANGE with a multi-aggregation clause stores rows.
    #[test]
    fn test_local_non_grouped_multi() {
        let s1 = make_series(&[(0, 1.0), (10, 3.0), (110, 5.0)]);
        let s2 = make_series(&[(0, 8.0), (20, 12.0)]);

        let options = multi_options(100);
        let metas = vec![meta(&s1, "a", None), meta(&s2, "b", None)];

        let mut results = handle_non_grouped(
            metas,
            options,
            MRangeScope::Client,
            None,
            &ReadDeadline::new(&|| false),
        );
        sort_mrange_results(&mut results, false);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].key, b"a");
        let rows = rows_of(&results[0]);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].timestamp, 0);
        assert_eq!(rows[0].values.as_slice(), &[2.0, 3.0]); // avg, max of {1, 3}
        assert_eq!(rows[1].values.as_slice(), &[5.0, 5.0]);

        let rows = rows_of(&results[1]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values.as_slice(), &[10.0, 12.0]);
    }

    /// Grouped local MRANGE: column-wise reduce across the group's series,
    /// with reverse ordering and COUNT applied to the reduced rows.
    #[test]
    fn test_local_grouped_multi_column_reduce() {
        let s1 = make_series(&[(0, 1.0), (10, 3.0), (110, 5.0)]);
        let s2 = make_series(&[(0, 8.0), (20, 12.0), (250, 7.0)]);

        let mut options = multi_options(100);
        options.grouping = Some(RangeGroupingOptions {
            aggregation: AggregatorConfig::new(AggregationType::Sum, None).unwrap(),
            group_label: "region".into(),
        });

        let metas = vec![meta(&s1, "a", Some("us")), meta(&s2, "b", Some("us"))];
        let results =
            handle_grouping(metas, options.clone(), &ReadDeadline::new(&|| false)).unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].key, b"region=us");
        let rows = rows_of(&results[0]);
        // ts 0: avg 2+10=12, max 3+12=15; ts 100: a only; ts 200: b only
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].values.as_slice(), &[12.0, 15.0]);
        assert_eq!(rows[1].values.as_slice(), &[5.0, 5.0]);
        assert_eq!(rows[2].values.as_slice(), &[7.0, 7.0]);

        // reverse + COUNT operate on reduced rows (latest buckets first)
        options.is_reverse = true;
        options.range.count = Some(2);
        let metas = vec![meta(&s1, "a", Some("us")), meta(&s2, "b", Some("us"))];
        let results = handle_grouping(metas, options, &ReadDeadline::new(&|| false)).unwrap();
        let rows = rows_of(&results[0]);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].timestamp, 200);
        assert_eq!(rows[1].timestamp, 100);
    }

    fn grouped_sum_options(bucket_duration: u64) -> MRangeOptions {
        MRangeOptions {
            range: RangeOptions {
                date_range: crate::series::TimestampRange::from_timestamps(0, 1000).unwrap(),
                aggregation: Some(AggregationOptions {
                    aggregations: smallvec::smallvec![AggregationType::Sum.into()],
                    bucket_duration,
                    timestamp_output: Default::default(),
                    alignment: Default::default(),
                    report_empty: false,
                }),
                ..Default::default()
            },
            grouping: Some(RangeGroupingOptions {
                aggregation: AggregatorConfig::new(AggregationType::Sum, None).unwrap(),
                group_label: "region".into(),
            }),
            ..Default::default()
        }
    }

    fn group<'a>(
        name: &str,
        members: Vec<MRangeSeriesMeta<'a>>,
    ) -> MergedGroup<MRangeSeriesMeta<'a>> {
        let group = GroupedSeriesData {
            series: members,
            labels: Vec::new(),
            source_keys: Vec::new(),
        };
        (name.to_string(), group)
    }

    fn planned_names(planned: &[MergedGroup<MRangeSeriesMeta>]) -> Vec<String> {
        planned.iter().map(|(name, _)| name.clone()).collect()
    }

    #[test]
    fn test_dense_plan_leaves_small_ascending_count_to_merge() {
        // 10 buckets of 100 ms over [0, 900]
        let s = make_series(&(0..10).map(|i| (i * 100, 1.0)).collect::<Vec<_>>());
        let options = grouped_sum_options(100);
        let plan = |options: &MRangeOptions, count| {
            let (dense, merged) = plan_dense_groups(
                [group("us", vec![meta(&s, "a", None)])],
                options,
                count,
                usize::MAX,
            );
            (dense.len(), merged.len())
        };

        assert_eq!(plan(&options, None), (1, 0));
        // Ascending COUNT 1 only needs the first bucket: stream it.
        assert_eq!(plan(&options, Some(1)), (0, 1));
        // A COUNT covering the whole grid gains nothing from streaming.
        assert_eq!(plan(&options, Some(1000)), (1, 0));
        // Reverse COUNT drains the merge anyway, so the table stays.
        let mut reverse = options.clone();
        reverse.is_reverse = true;
        assert_eq!(plan(&reverse, Some(1)), (1, 0));
    }

    /// A member with no stored samples still reports LATEST's open bucket, so the grid must
    /// reach it: otherwise the fold fails and the group is decoded a second time by the merge.
    #[test]
    fn test_grid_spans_the_latest_of_an_empty_member() {
        let stored = make_series(&(0..4).map(|i| (i * 100, 1.0)).collect::<Vec<_>>());
        let empty = TimeSeries::default();
        let options = grouped_sum_options(100);
        let members = vec![
            meta(&stored, "a", None),
            MRangeSeriesMeta {
                latest: Some(Sample::new(900, 2.0)),
                ..meta(&empty, "b", None)
            },
        ];
        let grid = BucketGrid::for_query(&options.range, &members).expect("a grid");
        assert!(grid.slot(900).is_some(), "LATEST's bucket is off the grid");
        assert!(grid.slot(0).is_some());
    }

    #[test]
    fn test_dense_plan_respects_staging_budget() {
        // 10 samples, one per bucket: 10 staged rows per series.
        let samples: Vec<(i64, f64)> = (0..10).map(|i| (i * 100, 1.0)).collect();
        let (s1, s2, s3) = (
            make_series(&samples),
            make_series(&samples),
            make_series(&samples),
        );
        let options = grouped_sum_options(100);
        let groups = || {
            vec![
                group("a", vec![meta(&s1, "k1", None), meta(&s2, "k2", None)]),
                group("b", vec![meta(&s3, "k3", None)]),
            ]
        };

        let (dense, merged) = plan_dense_groups(groups(), &options, None, usize::MAX);
        assert_eq!((dense.len(), merged.len()), (2, 0));

        // Room for group "a" (20 rows) but not "a" + "b" (30).
        let (dense, merged) = plan_dense_groups(groups(), &options, None, 25);
        assert_eq!(
            dense.iter().map(|(n, _, _)| n.as_str()).collect::<Vec<_>>(),
            ["a"]
        );
        assert_eq!(planned_names(&merged), ["b"]);

        // A later, smaller group still fits after a larger one is turned away.
        let (dense, merged) = plan_dense_groups(groups(), &options, None, 15);
        assert_eq!(
            dense.iter().map(|(n, _, _)| n.as_str()).collect::<Vec<_>>(),
            ["b"]
        );
        assert_eq!(planned_names(&merged), ["a"]);
    }

    #[test]
    fn test_grouped_ascending_count_matches_full_prefix() {
        let s1 = make_series(&[(0, 1.0), (10, 3.0), (110, 5.0), (220, 2.0)]);
        let s2 = make_series(&[(0, 8.0), (120, 12.0), (250, 7.0)]);
        let metas = || vec![meta(&s1, "a", Some("us")), meta(&s2, "b", Some("us"))];
        let samples = |options: MRangeOptions| {
            let results = handle_grouping(metas(), options, &ReadDeadline::new(&|| false)).unwrap();
            assert_eq!(results.len(), 1);
            match &results[0].data {
                SeriesResultData::Chunk(chunk) => {
                    crate::series::chunks::ChunkOps::iter(chunk).collect::<Vec<Sample>>()
                }
                SeriesResultData::Rows(_) => panic!("expected single-aggregation samples"),
            }
        };

        let full = samples(grouped_sum_options(100));
        assert_eq!(
            full.iter()
                .map(|s| (s.timestamp, s.value))
                .collect::<Vec<_>>(),
            [(0, 12.0), (100, 17.0), (200, 9.0)]
        );
        let mut counted = grouped_sum_options(100);
        counted.range.count = Some(2);
        assert_eq!(samples(counted), full[..2]);
    }

    fn samples_of(result: &MRangeSeriesResult) -> Vec<Sample> {
        match &result.data {
            SeriesResultData::Chunk(chunk) => {
                crate::series::chunks::ChunkOps::iter(chunk).collect()
            }
            SeriesResultData::Rows(_) => panic!("expected samples"),
        }
    }

    /// A result's samples or rows, rendered for comparison (rows hold floats, NaN included).
    fn data_of(result: &MRangeSeriesResult) -> String {
        match &result.data {
            SeriesResultData::Chunk(_) => format!("{:?}", samples_of(result)),
            SeriesResultData::Rows(rows) => format!("{rows:?}"),
        }
    }

    /// Multi-aggregation options for the snapshot equivalence tests: two columns, EMPTY on.
    fn multi_aggregation() -> AggregationOptions {
        AggregationOptions {
            aggregations: smallvec::smallvec![
                AggregationType::Min.into(),
                AggregationType::Last.into()
            ],
            bucket_duration: 250,
            timestamp_output: Default::default(),
            alignment: Default::default(),
            report_empty: true,
        }
    }

    /// A series spread over many small chunks, so reverse decoding crosses chunk edges.
    fn multi_chunk_series(offset: f64) -> TimeSeries {
        let mut series = TimeSeries::new();
        series.chunk_size_bytes = 64;
        for i in 0..300i64 {
            let _ = series.add(i * 10, offset + (i % 17) as f64, None);
        }
        assert!(series.chunks.len() > 4, "fixture must span several chunks");
        series
    }

    /// Readings separated by NaN-only buckets and gaps (250 ms buckets). A NaN-only bucket
    /// right before a reading is where EMPTY's `last` answers differently for a forward
    /// reply (the value held so far) and a reverse one (the next bucket's value).
    fn nan_gap_series() -> TimeSeries {
        let mut series = TimeSeries::new();
        for (ts, value) in [
            (100, 1.0),
            (300, f64::NAN),
            (600, 5.0),
            (1300, f64::NAN),
            (1350, f64::NAN),
            (1600, 9.0),
            (2200, 3.0),
        ] {
            let _ = series.add(ts, value, None);
        }
        series
    }

    #[test]
    fn test_snapshot_sample_iter_matches_live_series() {
        use crate::series::SeriesSampleIterator;
        let series = multi_chunk_series(0.0);
        for (start, end) in [
            (0, 2990),
            (155, 2405),
            (1000, 1000),
            (3000, 4000),
            (500, 100),
        ] {
            let snapshot = series.snapshot_range(start, end);
            for is_reverse in [false, true] {
                let live: Vec<Sample> =
                    SeriesSampleIterator::new(&series, start, end, is_reverse).collect();
                assert_eq!(
                    snapshot.sample_iter(is_reverse).collect::<Vec<_>>(),
                    live,
                    "{start}..{end} reverse={is_reverse}"
                );
            }
        }
    }

    /// TS.OUTLIERS decodes a lane-bound read from a copy: it must return what the live read
    /// would.
    #[test]
    fn test_snapshot_read_range_matches_live_get_range() {
        let series = multi_chunk_series(0.0);
        for (start, end) in [
            (0, 2990),
            (155, 2405),
            (1000, 1000),
            (3000, 4000),
            (500, 100),
        ] {
            assert_eq!(
                series.snapshot_range(start, end).read_range().unwrap(),
                series.get_range(start, end).unwrap(),
                "[{start}, {end}]"
            );
        }
    }

    #[test]
    fn test_snapshot_decode_matches_live_path() {
        let (s1, s2) = (multi_chunk_series(0.0), multi_chunk_series(100.0));
        let aggregation = |report_empty| AggregationOptions {
            aggregations: smallvec::smallvec![AggregationType::Sum.into()],
            bucket_duration: 250,
            timestamp_output: Default::default(),
            alignment: Default::default(),
            report_empty,
        };
        for is_reverse in [false, true] {
            for count in [None, Some(1), Some(7), Some(1000)] {
                for agg in [
                    None,
                    Some(aggregation(false)),
                    Some(aggregation(true)),
                    Some(multi_aggregation()),
                ] {
                    let options = MRangeOptions {
                        range: RangeOptions {
                            date_range: crate::series::TimestampRange::from_timestamps(95, 2405)
                                .unwrap(),
                            count,
                            aggregation: agg.clone(),
                            ..Default::default()
                        },
                        is_reverse,
                        ..Default::default()
                    };
                    let snapshots = [(&s1, "a"), (&s2, "b")]
                        .into_iter()
                        .map(|(series, key)| {
                            let (start, end) = options.range.get_timestamp_range();
                            SnapshotSeries {
                                key: key.into(),
                                labels: Default::default(),
                                snapshot: series.snapshot_range(start, end),
                                latest: None,
                                empty_fill: range_empty_fill_bounds(
                                    series,
                                    &options.range,
                                    options.is_reverse,
                                    options.is_reverse,
                                ),
                                rts_empty: false,
                                group_label_value: None,
                            }
                        })
                        .collect();
                    let deferred = decode_snapshot_series(snapshots, &options, &|| false).unwrap();
                    let metas = vec![meta(&s1, "a", None), meta(&s2, "b", None)];
                    let mut live = handle_non_grouped(
                        metas,
                        options.clone(),
                        MRangeScope::Client,
                        None,
                        &ReadDeadline::new(&|| false),
                    );
                    sort_mrange_results(&mut live, false);

                    let case = format!("reverse={is_reverse} count={count:?} agg={agg:?}");
                    assert_eq!(keys_of(&deferred), keys_of(&live), "{case}");
                    for (d, l) in deferred.iter().zip(&live) {
                        assert_eq!(data_of(d), data_of(l), "{case}");
                    }
                }
            }
        }
    }

    /// A shard's snapshot decode gives the coordinator what the live clustered
    /// path gives it: same series, group tags, samples and EXCLUDEEMPTY, under
    /// each COUNT push-down limit.
    #[test]
    fn test_shard_snapshot_decode_matches_live_path() {
        let (s1, s2) = (multi_chunk_series(0.0), multi_chunk_series(100.0));
        let empty = TimeSeries::default();
        let gappy = nan_gap_series();
        // `last` under EMPTY carries values across gaps, and which way depends on the
        // reply's order, which a shard learns from `reply_reverse`.
        let aggregation = |aggregation: AggregationType| AggregationOptions {
            aggregations: smallvec::smallvec![aggregation.into()],
            bucket_duration: 250,
            timestamp_output: Default::default(),
            alignment: Default::default(),
            report_empty: true,
        };
        let aggs = [
            None,
            Some(aggregation(AggregationType::Max)),
            Some(aggregation(AggregationType::Last)),
            Some(multi_aggregation()),
        ];
        for limit in [None, Some(SampleLimit::Head(5)), Some(SampleLimit::Tail(5))] {
            for agg in &aggs {
                for exclude_empty in [false, true] {
                    for reply_reverse in [false, true] {
                        let options = MRangeOptions {
                            range: RangeOptions {
                                date_range: crate::series::TimestampRange::from_timestamps(
                                    95, 2405,
                                )
                                .unwrap(),
                                aggregation: agg.clone(),
                                ..Default::default()
                            },
                            exclude_empty,
                            reply_reverse,
                            ..Default::default()
                        };
                        let fixtures = [
                            (&s1, "a", "g1"),
                            (&s2, "b", "g2"),
                            (&empty, "c", "g1"),
                            (&gappy, "d", "g2"),
                        ];
                        let (start, end) = options.range.get_timestamp_range();
                        let snapshots = || {
                            fixtures
                                .iter()
                                .map(|(series, key, group)| SnapshotSeries {
                                    key: (*key).into(),
                                    labels: Default::default(),
                                    snapshot: series.snapshot_range(start, end),
                                    latest: None,
                                    empty_fill: range_empty_fill_bounds(
                                        series,
                                        &options.range,
                                        options.is_reverse,
                                        options.is_reverse || options.reply_reverse,
                                    ),
                                    rts_empty: false,
                                    group_label_value: Some((*group).into()),
                                })
                                .collect()
                        };
                        let mut shard =
                            decode_shard_snapshots(snapshots(), &options, limit, true, &|| false)
                                .unwrap();
                        // The local share skips the wire encoding: same samples, never compressed.
                        let mut local =
                            decode_shard_snapshots(snapshots(), &options, limit, false, &|| false)
                                .unwrap();
                        assert!(local.iter().all(|r| matches!(
                            r.data,
                            SeriesResultData::Chunk(TimeSeriesChunk::Uncompressed(_))
                                | SeriesResultData::Rows(_)
                        )));
                        let metas = fixtures
                            .iter()
                            .map(|(series, key, group)| meta(series, key, Some(group)))
                            .collect();
                        let mut live = handle_non_grouped(
                            metas,
                            options.clone(),
                            MRangeScope::RemoteShard,
                            limit,
                            &ReadDeadline::new(&|| false),
                        );
                        if exclude_empty {
                            live.retain(|item| !item.data.is_empty());
                        }
                        sort_mrange_results(&mut shard, false);
                        sort_mrange_results(&mut local, false);
                        sort_mrange_results(&mut live, false);

                        let case = format!(
                            "limit={limit:?} agg={agg:?} exclude_empty={exclude_empty} \
                             reply_reverse={reply_reverse}"
                        );
                        assert_eq!(keys_of(&shard), keys_of(&live), "{case}");
                        assert_eq!(keys_of(&local), keys_of(&live), "{case}");
                        for ((d, u), l) in shard.iter().zip(&local).zip(&live) {
                            assert_eq!(d.group_label_value, l.group_label_value, "{case}");
                            assert_eq!(u.group_label_value, l.group_label_value, "{case}");
                            assert_eq!(data_of(d), data_of(l), "{case}");
                            assert_eq!(data_of(u), data_of(l), "{case}");
                        }
                    }
                }
            }
        }
    }

    /// A shard whose requester gave up stops its snapshot decode and answers with the
    /// error, as the live path does under the lock.
    #[test]
    fn test_shard_snapshot_decode_stops_once_expired() {
        let s1 = multi_chunk_series(0.0);
        let options = MRangeOptions {
            range: RangeOptions {
                date_range: crate::series::TimestampRange::from_timestamps(95, 2405).unwrap(),
                ..Default::default()
            },
            ..Default::default()
        };
        let (start, end) = options.range.get_timestamp_range();
        let snapshots = vec![SnapshotSeries {
            key: b"a".to_vec(),
            labels: Default::default(),
            snapshot: s1.snapshot_range(start, end),
            latest: None,
            empty_fill: Default::default(),
            rts_empty: false,
            group_label_value: None,
        }];
        let result = decode_shard_snapshots(snapshots, &options, None, true, &|| true);
        assert!(result.is_err());
    }

    /// The coordinator's own share skips the wire encoding: the same per-series
    /// samples as a remote shard sends, never compressed.
    #[test]
    fn test_local_shard_scope_skips_wire_compression() {
        let (s1, s2) = (multi_chunk_series(0.0), multi_chunk_series(100.0));
        let options = MRangeOptions {
            range: RangeOptions {
                date_range: crate::series::TimestampRange::from_timestamps(95, 2405).unwrap(),
                ..Default::default()
            },
            ..Default::default()
        };
        let run = |scope| {
            let metas = vec![meta(&s1, "a", None), meta(&s2, "b", None)];
            let mut results =
                process_mrange(metas, options.clone(), scope, None, &|| false).unwrap();
            sort_mrange_results(&mut results, false);
            results
        };
        let (remote, local) = (run(MRangeScope::RemoteShard), run(MRangeScope::LocalShard));
        assert!(remote.iter().all(|r| matches!(
            r.data,
            SeriesResultData::Chunk(ref c) if !matches!(c, TimeSeriesChunk::Uncompressed(_))
        )));
        assert!(local.iter().all(|r| matches!(
            r.data,
            SeriesResultData::Chunk(TimeSeriesChunk::Uncompressed(_))
        )));
        assert_eq!(keys_of(&local), keys_of(&remote));
        for (l, r) in local.iter().zip(&remote) {
            assert_eq!(samples_of(l), samples_of(r));
        }
    }

    /// The row pipeline over a snapshot's chunks matches the one over the live series:
    /// multi-aggregation, EMPTY, a value filter, COUNT, both directions.
    #[test]
    fn test_row_iterator_from_snapshot_matches_live_series() {
        use crate::iterators::create_row_iterator_from_base;
        for series in [multi_chunk_series(0.0), nan_gap_series()] {
            for report_empty in [false, true] {
                for value_filter in [
                    None,
                    Some(crate::series::ValueFilter::new(3.0, 12.0).unwrap()),
                ] {
                    for count in [None, Some(4)] {
                        for is_reverse in [false, true] {
                            let range = RangeOptions {
                                date_range: crate::series::TimestampRange::from_timestamps(
                                    95, 2405,
                                )
                                .unwrap(),
                                count,
                                value_filter,
                                aggregation: Some(AggregationOptions {
                                    aggregations: smallvec::smallvec![
                                        AggregationType::Min.into(),
                                        AggregationType::Last.into(),
                                    ],
                                    bucket_duration: 250,
                                    timestamp_output: Default::default(),
                                    alignment: Default::default(),
                                    report_empty,
                                }),
                                ..Default::default()
                            };
                            let live: Vec<MultiSample> =
                                create_row_iterator(&series, &range, None, is_reverse).collect();
                            let (start, end) = range.get_timestamp_range();
                            let snapshot = series.snapshot_range(start, end);
                            let copied: Vec<MultiSample> = create_row_iterator_from_base(
                                snapshot.sample_iter(false),
                                &range,
                                None,
                                range_empty_fill_bounds(&series, &range, is_reverse, is_reverse),
                                is_reverse,
                            )
                            .collect();
                            assert_eq!(
                                copied, live,
                                "empty={report_empty} filter={value_filter:?} count={count:?} reverse={is_reverse}"
                            );
                        }
                    }
                }
            }
        }
    }

    /// GROUPBY partials reduced from snapshots match the live per-member pipelines fed to the
    /// same reducers: grouping (unlabelled series excluded), source keys, timestamps and
    /// states, for single, multi and no aggregation, under each COUNT push-down limit.
    #[test]
    fn test_group_partials_from_snapshots_match_live_pipelines() {
        let series = [
            (multi_chunk_series(0.0), "a", Some("g1")),
            (multi_chunk_series(100.0), "b", Some("g2")),
            (multi_chunk_series(7.0), "c", Some("g1")),
            (TimeSeries::default(), "d", Some("g1")),
            (multi_chunk_series(50.0), "e", None),
        ];
        let aggregation = |aggregations: &[AggregationType], report_empty| AggregationOptions {
            aggregations: aggregations.iter().map(|a| (*a).into()).collect(),
            bucket_duration: 250,
            timestamp_output: Default::default(),
            alignment: Default::default(),
            report_empty,
        };
        let aggregations = [
            None,
            Some(aggregation(&[AggregationType::Avg], false)),
            Some(aggregation(&[AggregationType::Avg], true)),
            Some(aggregation(
                &[AggregationType::Min, AggregationType::Last],
                true,
            )),
        ];
        // The decomposable reducers: the coordinator never pushes down first/last.
        let reducers = [
            AggregationType::Sum,
            AggregationType::Avg,
            AggregationType::Min,
            AggregationType::Max,
            AggregationType::Count,
            AggregationType::StdS,
        ];
        for reduce in reducers {
            for agg in &aggregations {
                for value_filter in [
                    None,
                    Some(crate::series::ValueFilter::new(3.0, 112.0).unwrap()),
                ] {
                    for limit in [None, Some(SampleLimit::Head(3)), Some(SampleLimit::Tail(3))] {
                        let options = MRangeOptions {
                            range: RangeOptions {
                                date_range: crate::series::TimestampRange::from_timestamps(
                                    95, 2405,
                                )
                                .unwrap(),
                                aggregation: agg.clone(),
                                value_filter,
                                ..Default::default()
                            },
                            grouping: Some(RangeGroupingOptions {
                                aggregation: AggregatorConfig::new(reduce, None).unwrap(),
                                group_label: "grp".into(),
                            }),
                            ..Default::default()
                        };
                        let case = format!(
                            "reduce={reduce:?} agg={agg:?} filter={value_filter:?} limit={limit:?}"
                        );
                        let (_, reducer) = group_partial_reducer(&options).unwrap();
                        let (start, end) = options.range.get_timestamp_range();

                        let snapshots = series
                            .iter()
                            .map(|(s, key, group)| SnapshotSeries {
                                key: (*key).into(),
                                labels: Default::default(),
                                snapshot: s.snapshot_range(start, end),
                                latest: None,
                                empty_fill: range_empty_fill_bounds(
                                    s,
                                    &options.range,
                                    false,
                                    false,
                                ),
                                rts_empty: false,
                                group_label_value: group.map(String::from),
                            })
                            .collect();
                        let mut copied =
                            decode_group_partials(snapshots, &options, &reducer, limit, &|| false)
                                .unwrap();
                        copied.sort_by(|a, b| a.group_label_value.cmp(&b.group_label_value));

                        let mut groups: Vec<(&str, Vec<(&TimeSeries, &str)>)> = Vec::new();
                        for (s, key, group) in &series {
                            let Some(group) = group else { continue };
                            match groups.iter_mut().find(|(g, _)| g == group) {
                                Some((_, members)) => members.push((s, key)),
                                None => groups.push((group, vec![(s, key)])),
                            }
                        }
                        groups.sort_by_key(|(g, _)| *g);
                        assert_eq!(copied.len(), groups.len(), "{case}");

                        for (got, (group, members)) in copied.iter().zip(&groups) {
                            let (timestamps, states) = match agg.as_ref().filter(|a| a.is_multi()) {
                                Some(a) => reduce_group_rows(
                                    members
                                        .iter()
                                        .map(|(s, _)| {
                                            create_row_iterator(s, &options.range, None, false)
                                        })
                                        .collect(),
                                    &reducer,
                                    a.aggregations.len(),
                                    limit,
                                ),
                                None => reduce_group_samples(
                                    members
                                        .iter()
                                        .map(|(s, _)| {
                                            create_range_iterator(s, &options.range, None, false)
                                        })
                                        .collect(),
                                    &reducer,
                                    limit,
                                ),
                            };
                            let mut keys: Vec<Vec<u8>> =
                                members.iter().map(|(_, k)| k.as_bytes().to_vec()).collect();
                            keys.sort();
                            assert_eq!(got.group_label_value, *group, "{case}");
                            assert_eq!(got.source_keys, keys, "{case}");
                            assert_eq!(got.timestamps, timestamps, "{case}");
                            // Debug renderings, so NaN states (empty buckets) compare equal.
                            assert_eq!(
                                format!("{:?}", got.states),
                                format!("{states:?}"),
                                "{case}"
                            );
                        }
                    }
                }
            }
        }
    }

    /// A series on its own timestamp grid over many small chunks.
    fn stepped_series(first: i64, step: i64, count: i64, offset: f64) -> TimeSeries {
        let mut series = TimeSeries::new();
        series.chunk_size_bytes = crate::series::chunks::MIN_CHUNK_SIZE;
        for i in 0..count {
            let _ = series.add(first + i * step, offset + (i % 13) as f64, None);
        }
        assert!(series.chunks.len() > 4, "fixture must span several chunks");
        series
    }

    /// Group partials under a COUNT are the same from members snapshotted with
    /// `group_member_limit` as from their live pipelines: members on different grids and of
    /// different lengths, raw and aggregated, filtered, with LATEST, in both directions.
    #[test]
    fn test_group_partials_from_count_bounded_snapshots_match_live_pipelines() {
        let members = [
            (stepped_series(0, 10, 300, 0.0), "a"),
            (stepped_series(5, 15, 180, 100.0), "b"),
            (stepped_series(0, 10, 200, 7.0), "c"),
            (TimeSeries::default(), "d"),
        ];
        let filters = [
            None,
            Some(crate::series::ValueFilter::new(3.0, 108.0).unwrap()),
        ];
        let limits = [
            SampleLimit::Head(1),
            SampleLimit::Head(9),
            SampleLimit::Tail(1),
            SampleLimit::Tail(9),
            SampleLimit::Tail(40),
            SampleLimit::Tail(10_000),
        ];
        for reduce in [AggregationType::Sum, AggregationType::Count] {
            for agg in limit_test_aggregations() {
                for value_filter in filters {
                    for (from, to) in [(95, 2405), (0, 5000), (1500, 1600)] {
                        for with_latest in [false, true] {
                            let options = MRangeOptions {
                                range: RangeOptions {
                                    date_range: crate::series::TimestampRange::from_timestamps(
                                        from, to,
                                    )
                                    .unwrap(),
                                    aggregation: agg.clone(),
                                    value_filter,
                                    ..Default::default()
                                },
                                grouping: Some(RangeGroupingOptions {
                                    aggregation: AggregatorConfig::new(reduce, None).unwrap(),
                                    group_label: "grp".into(),
                                }),
                                ..Default::default()
                            };
                            let (_, reducer) = group_partial_reducer(&options).unwrap();
                            let latest = |s: &TimeSeries| {
                                (with_latest && !s.is_empty() && to >= 3000).then_some(Sample {
                                    timestamp: 3000,
                                    value: 4.0,
                                })
                            };
                            for limit in limits {
                                let case = format!(
                                    "reduce={reduce:?} limit={limit:?} agg={agg:?} \
                                     filter={value_filter:?} window={from}..{to} \
                                     latest={with_latest}"
                                );
                                let snapshots = members
                                    .iter()
                                    .map(|(s, key)| {
                                        let mut snapshot = snapshot_one(
                                            s,
                                            (*key).into(),
                                            latest(s),
                                            &options,
                                            group_member_limit(&options, Some(limit)),
                                        );
                                        snapshot.group_label_value = Some("g".into());
                                        snapshot
                                    })
                                    .collect();
                                let got = decode_group_partials(
                                    snapshots,
                                    &options,
                                    &reducer,
                                    Some(limit),
                                    &|| false,
                                )
                                .unwrap();
                                assert_eq!(got.len(), 1, "{case}");

                                let (timestamps, states) =
                                    match agg.as_ref().filter(|a| a.is_multi()) {
                                        Some(a) => reduce_group_rows(
                                            members
                                                .iter()
                                                .map(|(s, _)| {
                                                    create_row_iterator(
                                                        s,
                                                        &options.range,
                                                        latest(s),
                                                        false,
                                                    )
                                                })
                                                .collect(),
                                            &reducer,
                                            a.aggregations.len(),
                                            Some(limit),
                                        ),
                                        None => reduce_group_samples(
                                            members
                                                .iter()
                                                .map(|(s, _)| {
                                                    create_range_iterator(
                                                        s,
                                                        &options.range,
                                                        latest(s),
                                                        false,
                                                    )
                                                })
                                                .collect(),
                                            &reducer,
                                            Some(limit),
                                        ),
                                    };
                                assert_eq!(got[0].timestamps, timestamps, "{case}");
                                assert_eq!(
                                    format!("{:?}", got[0].states),
                                    format!("{states:?}"),
                                    "{case}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    /// A raw group COUNT copies only the chunks holding each member's own first or last
    /// `count` samples, as a per-series COUNT does: the group's first or last `count`
    /// timestamps all lie among them. Anything aggregated or filtered keeps the window.
    #[test]
    fn test_group_count_bounds_each_members_copy() {
        let series = stepped_series(0, 10, 300, 0.0);
        let options = |aggregation: Option<AggregationOptions>| MRangeOptions {
            range: RangeOptions {
                date_range: crate::series::TimestampRange::from_timestamps(0, 5000).unwrap(),
                aggregation,
                ..Default::default()
            },
            grouping: Some(RangeGroupingOptions {
                aggregation: AggregatorConfig::new(AggregationType::Sum, None).unwrap(),
                group_label: "grp".into(),
            }),
            ..Default::default()
        };
        let copied = |options: &MRangeOptions, limit| {
            let member = group_member_limit(options, limit);
            snapshot_one(&series, b"a".to_vec(), None, options, member)
                .snapshot
                .chunk_count()
        };

        let raw = options(None);
        let whole = copied(&raw, None);
        assert!(copied(&raw, Some(SampleLimit::Tail(3))) < whole / 4);
        assert!(copied(&raw, Some(SampleLimit::Head(3))) < whole / 4);

        let aggregated = options(Some(AggregationOptions {
            aggregations: smallvec::smallvec![AggregationType::Avg.into()],
            bucket_duration: 50,
            timestamp_output: Default::default(),
            alignment: Default::default(),
            report_empty: false,
        }));
        assert_eq!(copied(&aggregated, Some(SampleLimit::Tail(3))), whole);
    }

    /// Aggregations for the limit tests: plain, a counter (which carries a baseline across a
    /// read floor), EMPTY with `last`, and multi-column.
    fn limit_test_aggregations() -> Vec<Option<AggregationOptions>> {
        let single = |kind: AggregationType, bucket_duration, report_empty| AggregationOptions {
            aggregations: smallvec::smallvec![kind.into()],
            bucket_duration,
            timestamp_output: Default::default(),
            alignment: Default::default(),
            report_empty,
        };
        let mut multi_counter = multi_aggregation();
        multi_counter.report_empty = false;
        multi_counter.bucket_duration = 50;
        multi_counter.aggregations = smallvec::smallvec![
            AggregationType::Increase.into(),
            AggregationType::Max.into()
        ];
        vec![
            None,
            Some(single(AggregationType::Avg, 50, false)),
            Some(single(AggregationType::Increase, 50, false)),
            Some(single(AggregationType::Rate, 70, false)),
            Some(single(AggregationType::Last, 250, true)),
            Some(multi_aggregation()),
            Some(multi_counter),
        ]
    }

    /// A shard's COUNT push-down answers the same from limit-aware snapshots as from the
    /// live series: the copy keeps only the chunks the limit reaches, and a newest-first
    /// COUNT reads from the end of the window, floors and counter baselines included.
    #[test]
    fn test_shard_snapshot_limits_match_live_path() {
        let s1 = multi_chunk_series(0.0);
        let s2 = multi_chunk_series(100.0);
        let gappy = nan_gap_series();
        let empty = TimeSeries::new();
        let fixtures = [(&s1, "a"), (&s2, "b"), (&empty, "c"), (&gappy, "d")];
        let filters = [
            None,
            Some(crate::series::ValueFilter::new(3.0, 110.0).unwrap()),
        ];
        let limits = [
            SampleLimit::Head(1),
            SampleLimit::Head(7),
            SampleLimit::Head(10_000),
            SampleLimit::Tail(1),
            SampleLimit::Tail(7),
            SampleLimit::Tail(40),
            SampleLimit::Tail(10_000),
        ];
        for agg in limit_test_aggregations() {
            for value_filter in filters {
                for (from, to) in [(95, 2405), (0, 5000), (1500, 1600), (2990, 2990)] {
                    for reply_reverse in [false, true] {
                        for with_latest in [false, true] {
                            let options = MRangeOptions {
                                range: RangeOptions {
                                    date_range: crate::series::TimestampRange::from_timestamps(
                                        from, to,
                                    )
                                    .unwrap(),
                                    aggregation: agg.clone(),
                                    value_filter,
                                    ..Default::default()
                                },
                                reply_reverse,
                                ..Default::default()
                            };
                            // LATEST's open bucket lies past the last stored sample.
                            let latest = (with_latest && to >= 3000).then_some(Sample {
                                timestamp: 3000,
                                value: 4.0,
                            });
                            for limit in limits {
                                let snapshots = fixtures
                                    .iter()
                                    .map(|(series, key)| {
                                        let latest = latest.filter(|_| !series.is_empty());
                                        snapshot_one(
                                            series,
                                            (*key).into(),
                                            latest,
                                            &options,
                                            Some(limit),
                                        )
                                    })
                                    .collect();
                                let mut shard = decode_shard_snapshots(
                                    snapshots,
                                    &options,
                                    Some(limit),
                                    false,
                                    &|| false,
                                )
                                .unwrap();
                                let metas = fixtures
                                    .iter()
                                    .map(|(series, key)| MRangeSeriesMeta {
                                        series,
                                        source_key: (*key).into(),
                                        latest: latest.filter(|_| !series.is_empty()),
                                        rts_empty: false,
                                        group_label_value: None,
                                    })
                                    .collect();
                                let mut live = handle_non_grouped(
                                    metas,
                                    options.clone(),
                                    MRangeScope::Client,
                                    Some(limit),
                                    &ReadDeadline::new(&|| false),
                                );
                                sort_mrange_results(&mut shard, false);
                                sort_mrange_results(&mut live, false);
                                let case = format!(
                                    "limit={limit:?} agg={agg:?} filter={value_filter:?} \
                                     window={from}..{to} reply_reverse={reply_reverse} \
                                     latest={latest:?}"
                                );
                                assert_eq!(keys_of(&shard), keys_of(&live), "{case}");
                                for (s, l) in shard.iter().zip(&live) {
                                    assert_eq!(data_of(s), data_of(l), "{case}");
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// A deferred read whose client has gone stops and fails, grouped or not, rather than
    /// finishing or answering with whatever it got through.
    #[test]
    fn test_deferred_decode_stops_once_the_client_is_gone() {
        let (s1, s2) = (multi_chunk_series(0.0), multi_chunk_series(100.0));
        let grouping = RangeGroupingOptions {
            aggregation: AggregatorConfig::new(AggregationType::Sum, None).unwrap(),
            group_label: "g".into(),
        };
        for grouped in [false, true] {
            let options = MRangeOptions {
                range: RangeOptions {
                    date_range: crate::series::TimestampRange::from_timestamps(0, 3000).unwrap(),
                    ..Default::default()
                },
                grouping: grouped.then(|| grouping.clone()),
                ..Default::default()
            };
            let snapshots = || -> Vec<SnapshotSeries> {
                [(&s1, "a"), (&s2, "b")]
                    .into_iter()
                    .map(|(series, key)| {
                        let (start, end) = options.range.get_timestamp_range();
                        SnapshotSeries {
                            key: key.into(),
                            labels: Default::default(),
                            snapshot: series.snapshot_range(start, end),
                            latest: None,
                            empty_fill: range_empty_fill_bounds(
                                series,
                                &options.range,
                                false,
                                false,
                            ),
                            rts_empty: false,
                            group_label_value: Some("x".into()),
                        }
                    })
                    .collect()
            };

            let answered = decode_snapshot_series(snapshots(), &options, &|| false).unwrap();
            assert!(!answered.is_empty(), "grouped={grouped}");
            let err = decode_snapshot_series(snapshots(), &options, &|| true).unwrap_err();
            assert_eq!(
                err.to_string(),
                error_consts::FANOUT_REQUESTER_GAVE_UP,
                "grouped={grouped}"
            );
        }
    }

    /// The standalone deferred path, which carries COUNT and the direction in its options:
    /// same answer as the live path, from a snapshot trimmed to what COUNT reaches.
    #[test]
    fn test_deferred_snapshot_count_matches_live_path() {
        let s1 = multi_chunk_series(0.0);
        let gappy = nan_gap_series();
        let fixtures = [(&s1, "a"), (&gappy, "d")];
        for agg in limit_test_aggregations() {
            for value_filter in [
                None,
                Some(crate::series::ValueFilter::new(3.0, 110.0).unwrap()),
            ] {
                for is_reverse in [false, true] {
                    for count in [1usize, 7, 40, 10_000] {
                        let options = MRangeOptions {
                            range: RangeOptions {
                                date_range: crate::series::TimestampRange::from_timestamps(
                                    95, 2405,
                                )
                                .unwrap(),
                                aggregation: agg.clone(),
                                value_filter,
                                count: Some(count),
                                ..Default::default()
                            },
                            is_reverse,
                            ..Default::default()
                        };
                        let snapshots = fixtures
                            .iter()
                            .map(|(series, key)| {
                                snapshot_one(series, (*key).into(), None, &options, None)
                            })
                            .collect();
                        let deferred =
                            decode_snapshot_series(snapshots, &options, &|| false).unwrap();
                        let metas = fixtures
                            .iter()
                            .map(|(series, key)| meta(series, key, None))
                            .collect();
                        let live = process_mrange(
                            metas,
                            options.clone(),
                            MRangeScope::Client,
                            None,
                            &|| false,
                        )
                        .unwrap();
                        let case = format!(
                            "count={count} agg={agg:?} filter={value_filter:?} \
                             is_reverse={is_reverse}"
                        );
                        assert_eq!(keys_of(&deferred), keys_of(&live), "{case}");
                        for (d, l) in deferred.iter().zip(&live) {
                            assert_eq!(data_of(d), data_of(l), "{case}");
                        }
                    }
                }
            }
        }
    }

    /// A raw, unfiltered COUNT copies only the chunks it can reach; anything that makes the
    /// number of emitted samples unknowable keeps the whole window.
    #[test]
    fn test_snapshot_keeps_only_the_chunks_a_count_reaches() {
        let series = multi_chunk_series(0.0);
        let window = |options: &mut MRangeOptions| {
            options.range.date_range =
                crate::series::TimestampRange::from_timestamps(0, 5000).unwrap();
        };
        let chunks = |options: &MRangeOptions, limit| {
            snapshot_one(&series, b"a".to_vec(), None, options, limit)
                .snapshot
                .chunk_count()
        };
        let mut raw = MRangeOptions::default();
        window(&mut raw);
        let all = chunks(&raw, None);
        assert_eq!(all, series.chunks.len());

        for limit in [SampleLimit::Head(2), SampleLimit::Tail(2)] {
            let kept = chunks(&raw, Some(limit));
            assert!(kept < all && kept <= 2, "{limit:?} kept {kept} of {all}");
        }
        assert_eq!(chunks(&raw, Some(SampleLimit::Tail(10_000))), all);

        // A window that cuts into its edge chunks: those are kept without being counted.
        let mut inner = MRangeOptions::default();
        inner.range.date_range = crate::series::TimestampRange::from_timestamps(95, 2405).unwrap();
        let inner_all = chunks(&inner, None);
        for limit in [SampleLimit::Head(2), SampleLimit::Tail(2)] {
            let kept = chunks(&inner, Some(limit));
            assert!((2..inner_all).contains(&kept), "{limit:?} kept {kept}");
        }

        // The standalone path's own COUNT trims the same way, by direction.
        let mut counted = raw.clone();
        counted.range.count = Some(2);
        assert!(chunks(&counted, None) < all);
        counted.is_reverse = true;
        assert!(chunks(&counted, None) < all);

        let mut filtered = raw.clone();
        filtered.range.value_filter = Some(crate::series::ValueFilter::new(0.0, 1.0).unwrap());
        assert_eq!(chunks(&filtered, Some(SampleLimit::Tail(2))), all);

        let mut aggregated = raw.clone();
        aggregated.range.aggregation = limit_test_aggregations().remove(1);
        assert_eq!(chunks(&aggregated, Some(SampleLimit::Head(2))), all);
    }

    /// The pool is entered for the decode's own work, not per matched series: a handful of
    /// short series stays on the calling thread, and wire encoding halves the size at which
    /// the same series are worth dispatching.
    #[test]
    fn test_small_multi_series_decodes_stay_sequential() {
        let series: Vec<TimeSeries> = (0..64)
            .map(|_| {
                let samples: Vec<(i64, f64)> = (0..100).map(|i| (i * 10, i as f64)).collect();
                make_series(&samples)
            })
            .collect();
        let range = RangeOptions::with_range(0, 10_000).unwrap();
        let threads = |count: usize, compress: bool| {
            let metas: Vec<_> = series[..count].iter().map(|s| meta(s, "k", None)).collect();
            let work = work_with_encoding(estimated_work(&metas, &range), compress);
            request_par_threads(metas.len(), work)
        };
        assert_eq!(threads(4, false), 1);
        assert_eq!(threads(16, false), 1);
        assert_eq!(threads(16, true), 0);
        assert_eq!(threads(64, false), 0);
    }

    /// Series with nothing but a sample or two each gain nothing from the pool, even a thousand
    /// of them: handing each one over costs about what decoding it does.
    #[test]
    fn test_many_one_sample_series_decode_sequentially() {
        let one = make_series(&[(10, 1.0)]);
        let range = RangeOptions::with_range(0, 10_000).unwrap();
        let threads = |count: usize| {
            let metas: Vec<_> = (0..count).map(|_| meta(&one, "k", None)).collect();
            request_par_threads(count, estimated_work(&metas, &range))
        };
        assert_eq!(threads(128), 1);
        assert_eq!(threads(1_024), 1);
        assert_eq!(threads(4_000), 0);
    }

    /// A lone read is deferred for the time it would hold the main thread, which follows what it
    /// decodes and replies rather than how many series it matches.
    #[test]
    fn test_lone_read_defers_by_main_thread_time() {
        let read = || MRangeOptions {
            range: RangeOptions::with_range(0, 1_000_000_000).unwrap(),
            ..Default::default()
        };
        let aggregated = |bucket_duration: u64, report_empty: bool| {
            let mut options = read();
            options.range.aggregation = Some(AggregationOptions {
                aggregations: smallvec::smallvec![AggregationType::Avg.into()],
                bucket_duration,
                timestamp_output: Default::default(),
                alignment: Default::default(),
                report_empty,
            });
            options
        };
        let defers = |series: &TimeSeries, count: usize, options: &MRangeOptions| {
            worth_deferring(std::iter::repeat_n(series, count), options)
        };
        let names: Vec<String> = (0..11).map(|i| format!("l{i}")).collect();
        let pairs: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), "v")).collect();
        let one = labelled_series(&pairs);
        let many = |n: i64| {
            make_series(
                &(0..n)
                    .map(|i| (i * 1_000, (i % 97) as f64))
                    .collect::<Vec<_>>(),
            )
        };

        // One sample a series: the hand-off would cost more than it frees, until labels or
        // the number of series add up.
        let mut labelled = read();
        labelled.with_labels = true;
        let mut selected = read();
        selected.selected_labels = ["l1", "l2"].iter().map(|s| s.to_string()).collect();
        for options in [&read(), &labelled, &selected] {
            assert!(!defers(&one, 128, options));
            assert!(defers(&one, 512, options));
        }
        assert!(!defers(&one, 300, &read()));
        assert!(defers(&one, 300, &labelled));

        // Raw samples are dear to reply, so one long series is enough.
        let long = many(30_000);
        assert!(!defers(&many(1_000), 1, &read()));
        assert!(defers(&long, 1, &read()));
        // COUNT stops a raw read early, but not one that must look for matching values.
        let mut counted = read();
        counted.range.count = Some(10);
        assert!(!defers(&long, 1, &counted));
        counted.range.value_filter = Some(crate::series::ValueFilter::new(0.0, 1.0).unwrap());
        assert!(defers(&long, 1, &counted));

        // Aggregated samples cost only their decode; the buckets are what is replied.
        let dense = many(120);
        assert!(defers(&dense, 64, &read()));
        assert!(!defers(&dense, 64, &aggregated(10_000, false)));
        // Two aggregators reply two values a bucket.
        let mut two = aggregated(2_000, false);
        assert!(!defers(&dense, 36, &two));
        let columns = &mut two.range.aggregation.as_mut().unwrap().aggregations;
        columns.push(AggregationType::Max.into());
        assert!(defers(&dense, 36, &two));
        // EMPTY replies a bucket where there is no sample.
        let sparse = make_series(&[(0, 1.0), (100_000_000, 2.0)]);
        assert!(!defers(&sparse, 1, &aggregated(1_000, false)));
        assert!(defers(&sparse, 1, &aggregated(1_000, true)));

        // Samples outside the window cost nothing.
        let mut outside = read();
        outside.range = RangeOptions::with_range(900_000_000, 1_000_000_000).unwrap();
        assert!(!defers(&long, 1, &outside));
    }

    /// One sample at 0, then `n` a millisecond apart from [`DENSE_FROM`].
    fn dense_tail_series(n: i64) -> TimeSeries {
        let mut samples = vec![(0, 1.0)];
        samples.extend((0..n).map(|i| (DENSE_FROM + i, (i % 97) as f64)));
        make_series(&samples)
    }

    const DENSE_FROM: i64 = 1_000_000_000;

    /// Samples bunched at one end of a series' span are counted where they are, not spread
    /// over it: reading the dense end is a long read, reading the sparse rest is not.
    #[test]
    fn test_dense_window_of_a_sparse_series_is_a_long_read() {
        let over = |start: i64, end: i64| MRangeOptions {
            range: RangeOptions::with_range(start, end).unwrap(),
            ..Default::default()
        };
        let defers = |series: &TimeSeries, count: usize, options: &MRangeOptions| {
            worth_deferring(std::iter::repeat_n(series, count), options)
        };
        let dense = dense_tail_series(30_000);
        assert!(dense.chunks.len() > 2, "fixture must span several chunks");
        let tail = over(DENSE_FROM, DENSE_FROM + 30_000);
        assert!(defers(&dense, 32, &tail));
        assert!(defers(&dense, 1, &tail));
        assert!(!defers(&dense, 1, &over(0, DENSE_FROM / 2)));

        // The decode of such a window is worth the pool too.
        let metas: Vec<_> = (0..4).map(|_| meta(&dense, "k", None)).collect();
        assert_eq!(
            request_par_threads(metas.len(), estimated_work(&metas, &tail.range)),
            0
        );
    }

    /// A chunk is decoded from its first sample, so a window inside one costs the chunk even
    /// when it returns, or is estimated to return, next to nothing.
    #[test]
    fn test_window_inside_a_chunk_is_charged_for_decoding_it() {
        let series = dense_tail_series(1_000);
        assert_eq!(series.chunks.len(), 1, "fixture must be a single chunk");
        let last = DENSE_FROM + 999;
        let mut options = MRangeOptions {
            range: RangeOptions::with_range(last, last).unwrap(),
            ..Default::default()
        };
        let defers = |count: usize, options: &MRangeOptions| {
            worth_deferring(std::iter::repeat_n(&series, count), options)
        };
        assert!(!defers(8, &options));
        assert!(defers(64, &options));
        // COUNT does not shorten the way to the window's first sample.
        options.range.count = Some(1);
        assert!(defers(64, &options));
    }

    /// A standalone GROUPBY reduces the same from snapshots as from the live series: the
    /// bucket table and the merge, single and multi-column, EMPTY and counters, either
    /// direction, with COUNT and with LATEST.
    #[test]
    fn test_deferred_snapshot_groupby_matches_live_path() {
        let s1 = multi_chunk_series(0.0);
        let s2 = multi_chunk_series(100.0);
        let s3 = multi_chunk_series(7.5);
        let gappy = nan_gap_series();
        let empty = TimeSeries::new();
        let fixtures = [
            (&s1, "a", Some("g1")),
            (&s2, "b", Some("g2")),
            (&s3, "c", Some("g1")),
            (&gappy, "d", Some("g2")),
            (&empty, "e", Some("g3")),
            (&s2, "f", None),
        ];
        let reducers = [
            AggregationType::Sum,
            AggregationType::Max,
            AggregationType::Avg,
            AggregationType::Count,
        ];
        for agg in limit_test_aggregations() {
            for reducer in reducers {
                for (is_reverse, count) in [
                    (false, None),
                    (true, None),
                    (false, Some(3)),
                    (true, Some(3)),
                ] {
                    for (from, to) in [(95, 2405), (0, 5000)] {
                        for (with_labels, with_latest) in [(false, false), (true, true)] {
                            let options = MRangeOptions {
                                range: RangeOptions {
                                    date_range: crate::series::TimestampRange::from_timestamps(
                                        from, to,
                                    )
                                    .unwrap(),
                                    aggregation: agg.clone(),
                                    count,
                                    ..Default::default()
                                },
                                grouping: Some(RangeGroupingOptions {
                                    aggregation: AggregatorConfig::new(reducer, None).unwrap(),
                                    group_label: "region".into(),
                                }),
                                is_reverse,
                                with_labels,
                                ..Default::default()
                            };
                            let latest_of = |series: &TimeSeries| {
                                (with_latest && to >= 3000 && !series.is_empty()).then_some(
                                    Sample {
                                        timestamp: 3000,
                                        value: 4.0,
                                    },
                                )
                            };
                            let member_options = group_member_options(&options).unwrap();
                            let snapshots = fixtures
                                .iter()
                                .map(|(series, key, group)| {
                                    let mut snapshot = snapshot_one(
                                        series,
                                        (*key).into(),
                                        latest_of(series),
                                        &member_options,
                                        None,
                                    );
                                    snapshot.group_label_value = group.map(String::from);
                                    snapshot
                                })
                                .collect();
                            let deferred =
                                decode_snapshot_series(snapshots, &options, &|| false).unwrap();

                            let metas = fixtures
                                .iter()
                                .map(|(series, key, group)| MRangeSeriesMeta {
                                    series,
                                    source_key: (*key).into(),
                                    latest: latest_of(series),
                                    rts_empty: false,
                                    group_label_value: group.map(String::from),
                                })
                                .collect();
                            let mut live = handle_grouping(
                                metas,
                                options.clone(),
                                &ReadDeadline::new(&|| false),
                            )
                            .unwrap();
                            sort_mrange_results(&mut live, true);

                            let case = format!(
                                "agg={agg:?} reducer={reducer:?} reverse={is_reverse} \
                                 count={count:?} window={from}..{to} labels={with_labels}"
                            );
                            assert_eq!(keys_of(&deferred), keys_of(&live), "{case}");
                            assert!(!live.is_empty(), "{case}");
                            for (d, l) in deferred.iter().zip(&live) {
                                assert_eq!(d.group_label_value, l.group_label_value, "{case}");
                                assert_eq!(d.labels, l.labels, "{case}");
                                assert_eq!(d.sources, l.sources, "{case}");
                                assert_eq!(data_of(d), data_of(l), "{case}");
                            }
                        }
                    }
                }
            }
        }
    }

    /// Group members are snapshotted ascending, unlimited and without their own labels,
    /// whatever the reply asks for.
    #[test]
    fn test_group_members_are_snapshotted_ascending_and_unlimited() {
        let mut options = MRangeOptions {
            is_reverse: true,
            with_labels: true,
            ..Default::default()
        };
        options.range.count = Some(3);
        assert!(group_member_options(&options).is_none());

        options.grouping = Some(RangeGroupingOptions {
            aggregation: AggregatorConfig::new(AggregationType::Sum, None).unwrap(),
            group_label: "region".into(),
        });
        let member = group_member_options(&options).unwrap();
        assert!(!member.is_reverse && !member.reply_reverse && !member.with_labels);
        assert_eq!(member.range.count, None);
        assert!(member.grouping.is_some());
        assert!(is_snapshot_answerable(&options));
    }

    fn labelled_series(labels: &[(&str, &str)]) -> TimeSeries {
        let options = crate::series::TimeSeriesOptions {
            labels: Some(labels.iter().map(|(n, v)| Label::new(*n, *v)).collect()),
            ..Default::default()
        };
        let mut series = TimeSeries::with_options(options).unwrap();
        let _ = series.add(100, 1.0, None);
        series
    }

    /// A reply shares the label set of the series, on the main thread and off it, so reading a
    /// series copies no label under the module lock, and the labels outlive the series.
    #[test]
    fn test_reply_labels_are_shared_with_the_series() {
        let options = |with_labels: bool, selected: &[&str]| MRangeOptions {
            range: RangeOptions::with_range(0, 500).unwrap(),
            with_labels,
            selected_labels: selected.iter().map(|name| name.to_string()).collect(),
            ..Default::default()
        };
        let all = [("host", "h1"), ("region", "us")];
        let chosen = [("region", "us"), ("nope", ""), ("host", "h1")];
        for (options, expected) in [
            (options(true, &[]), &all[..]),
            (options(false, &["region", "nope", "host"]), &chosen[..]),
        ] {
            let series = labelled_series(&all);
            let inline = process_mrange(
                vec![meta(&series, "a", None)],
                options.clone(),
                MRangeScope::Client,
                None,
                &|| false,
            )
            .unwrap();
            let snapshot = snapshot_one(&series, "a".into(), None, &options, None);
            let deferred = decode_snapshot_series(vec![snapshot], &options, &|| false).unwrap();
            for result in [&inline[0], &deferred[0]] {
                let ReplyLabels::Series { labels, .. } = &result.labels else {
                    panic!("labels were copied: {:?}", result.labels);
                };
                assert!(labels.is_shared_with(&series.labels));
                assert_eq!(result.labels.count(), expected.len());
            }
            drop(series);
            assert_eq!(inline[0].labels.pairs(), expected);
            assert_eq!(deferred[0].labels.pairs(), expected);

            let wire = crate::commands::fanout_codec::SeriesRangeResponse::try_from(
                deferred.into_iter().next().unwrap(),
            )
            .unwrap();
            let sent: Vec<_> = wire
                .labels
                .iter()
                .map(|label| (label.name.as_str(), label.value.as_str()))
                .collect();
            assert_eq!(sent, expected);
        }

        let series = labelled_series(&all);
        let unlabelled = snapshot_one(&series, "a".into(), None, &options(false, &[]), None);
        assert_eq!(unlabelled.labels, ReplyLabels::default());
    }

    /// A shard sends the coordinator only the series that carry the GROUPBY label: one
    /// without it belongs to no group, and would otherwise arrive looking like a member
    /// of the empty-valued one. An empty value that is really there is a group.
    #[test]
    fn test_shard_omits_series_without_the_group_label() {
        let us = labelled_series(&[("kind", "cpu"), ("region", "us")]);
        let blank = labelled_series(&[("kind", "cpu"), ("region", "")]);
        let unlabelled = labelled_series(&[("kind", "cpu")]);
        let grouped = MRangeOptions {
            range: RangeOptions::with_range(0, 500).unwrap(),
            grouping: Some(RangeGroupingOptions {
                aggregation: AggregatorConfig::new(AggregationType::Sum, None).unwrap(),
                group_label: "region".into(),
            }),
            ..Default::default()
        };
        let mut plain = grouped.clone();
        plain.grouping = None;

        assert!(takes_part(&us, &grouped));
        assert!(takes_part(&blank, &grouped));
        assert!(!takes_part(&unlabelled, &grouped));
        assert!(takes_part(&unlabelled, &plain));

        // The live path a shard takes under FILTER_BY_TS applies the same rule.
        let metas = || {
            vec![
                meta(&us, "a", None),
                meta(&blank, "b", None),
                meta(&unlabelled, "c", None),
            ]
        };
        let sent =
            process_mrange(metas(), grouped, MRangeScope::RemoteShard, None, &|| false).unwrap();
        assert_eq!(keys_of(&sent), vec!["a", "b"]);
        let groups: Vec<_> = sent
            .iter()
            .map(|r| r.group_label_value.as_deref())
            .collect();
        assert!(groups.contains(&Some("us")) && groups.contains(&Some("")));

        let sent =
            process_mrange(metas(), plain, MRangeScope::RemoteShard, None, &|| false).unwrap();
        assert_eq!(keys_of(&sent), vec!["a", "b", "c"]);
    }
}
