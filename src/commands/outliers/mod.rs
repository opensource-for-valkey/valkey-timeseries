//! `TS.OUTLIERS`: outlier detection over a range of one series.
//!
//! The command is the composition of parts kept separate so other read paths can reuse them:
//! [`spec`] parses what to detect and how to answer, [`detect`] runs it over one series'
//! samples, [`reply`] writes the answer and [`cost`] decides whether the work may hold the main
//! thread. This module only reads the range and routes the request.

mod cost;
mod detect;
mod reply;
mod source;
mod spec;

use crate::commands::analysis_runner::{reserve_analysis_slot, run_reserved_on_analysis_lane};
use crate::commands::command_parser::RangeOptionParser;
use crate::commands::{parse_command_arg_token, parse_timestamp_range};
use crate::common::context::is_blocking_denied;
use crate::common::replies::ReplyContext;
use crate::common::threads::Reservation;
use crate::common::{Sample, Timestamp};
use crate::config::outliers_max_samples;
use crate::iterators::get_range_latest_sample;
use crate::series::request_types::RangeOptions;
use crate::series::{TimeSeries, TimestampRange, get_timeseries};
use cost::{INLINE_COST_BUDGET_MICROS, estimated_cost_micros};
use detect::detect_series;
use reply::{BucketEcho, reply_with_outliers};
use source::{
    FILTER_BY_TS_STOPS, LaneInput, RANGE_TOKENS, budgeted_fill_bounds, check_range_options,
    input_bounds, over_limit, read_input, tracks_stored_samples,
};
use spec::{OutlierSpec, OutlierSpecParser, validate_rcf_budget};
use valkey_module::{
    AclPermissions, Context, NextArg, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue,
};

/// Samples a request may decode to find out whether it can run inline on a full lane: about
/// 1 ms, the inline budget, at the 5–9 ns per sample the compressed chunks decode at. A chunk
/// of the default size stays well inside it.
const BUSY_LANE_SCAN_BUDGET: usize = 1 << 17;

acl_categories!(TS_OUTLIERS, "ts.outliers", "read timeseries");
/// TS.OUTLIERS key fromTimestamp toTimestamp
///     [LATEST]
///     [FILTER_BY_TS ts...]
///     [FILTER_BY_VALUE min max]
///     [COUNT count]
///     [[ALIGN align] AGGREGATION aggregator bucketDuration [BUCKETTIMESTAMP bt] [EMPTY]]
///     [METHOD <method> [method-specific-options]]
///     [OUTPUT <full|simple|cleaned>]
///     [DIRECTION <positive|negative|both>]
///     [SEASONALITY <period1> [period2] ...]
#[valkey_module_macros::command({
    name: "ts.outliers",
    flags: [ReadOnly],
    summary: "Detect outliers in what TS.RANGE returns for a time series, range and options.",
    complexity: "N is the samples analyzed (buckets when aggregated), plus O(M) to read the M samples stored in the range. O(N log N) for the fence-based methods. ESD O(N log N+MAX_OUTLIERS*log N), worst-case O(N log N+MAX_OUTLIERS*log^2 N) on rounding ties. RCF O(N*NUM_TREES*log(SAMPLE_SIZE)). Multi-period SEASONALITY O(N^2).",
    since: "1.0.0",
    arity: -4,
    key_spec: [{
        flags: [ReadOnly, Access],
        begin_search: Index({ index: 1 }),
        find_keys: Range({ last_key: 0, steps: 1, limit: 0 })
    }]
})]
pub fn ts_outliers_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() < 4 {
        return Err(ValkeyError::WrongArity);
    }

    let mut args = args.into_iter().skip(1).peekable();

    let key = args.next_arg()?;
    let date_range = parse_timestamp_range(&mut args)?;

    // Range options and outlier clauses may come in any order; each list of variable length
    // ends at a token of either kind.
    let mut range = RangeOptionParser::new(date_range, &FILTER_BY_TS_STOPS);
    let mut spec = OutlierSpecParser::new(&RANGE_TOKENS);
    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        if spec.parse_token(token, &mut args)? || range.parse_token(token, &mut args)? {
            continue;
        }
        return Err(ValkeyError::String(format!(
            "TSDB: unknown option OUTLIERS {arg}"
        )));
    }
    // Validated as written: `ALIGN start` refuses `-`, and `ALIGN end` refuses `+`.
    let mut range = range.finish()?;
    check_range_options(&range)?;
    // Then the clock is read once: `*` and relative bounds resolve here, and the routing, the
    // copy, the bucket grid (`ALIGN start`/`end`) and the FULL echo all use these timestamps,
    // on whatever thread and however late they run.
    let (start, end) = range.get_timestamp_range();
    range.date_range = TimestampRange::from_timestamps(start, end)?;

    process_request(ctx, key, range, spec.finish())
}

/// Where a request runs, and what it has read so far.
enum Routed {
    /// On the main thread, with the analyzed series read.
    Inline(Vec<Sample>),
    /// On the analysis lane, in the place reserved for it, with what reading it needs.
    Lane(Reservation, LaneInput),
}

fn process_request(
    ctx: &Context,
    key: ValkeyString,
    range: RangeOptions,
    spec: OutlierSpec,
) -> ValkeyResult {
    let buckets = bucket_echo(&range);
    // `ts-outliers-max-samples` counts the analyzed series, not the samples read for it.
    let limit = outliers_max_samples();

    // Everything that can refuse without the samples runs before the read, which is the expensive
    // part on the main thread: the RCF budget, the sample cap and, for the lane, its queue place.
    let (routed, expected) = {
        let series = get_timeseries(ctx, &key, Some(AclPermissions::ACCESS))?;
        // TS.RANGE's window, resolved once for routing and every read: `-` is 0, so `- +30ms`
        // is [0, 30], not 30 ms past the series' first sample. The readers clamp the start to
        // the retention floor themselves.
        let (start, end) = range.get_timestamp_range();
        validate_rcf_budget(&spec.options)?;

        let tracks_stored = tracks_stored_samples(&range);
        // `FILTER_BY_TS` decodes only the chunks holding a listed timestamp, wherever they are,
        // and `EMPTY`'s fill looks them up a second time.
        let named = range.timestamp_filter.as_deref().map(|timestamps| {
            let fills = range
                .aggregation
                .as_ref()
                .is_some_and(|agg| agg.report_empty);
            series.named_decode_bound(timestamps) * if fills { 2 } else { 1 }
        });
        // The stored samples a read decodes: a COUNT over unfiltered samples stops early, but
        // only after decoding its way into the chunk the range starts in.
        let leading = series.leading_decode_bound(start, end);
        let read = |stored: usize| match (named, range.count) {
            (Some(named), _) => named,
            (None, Some(count)) if tracks_stored => stored.min(count.saturating_add(leading)),
            _ => stored,
        };
        // LATEST's open bucket, read once: it is part of the analyzed series, and with `EMPTY`
        // the buckets filled up to it can far outnumber the stored ones.
        let latest = get_range_latest_sample(ctx, &series, &range);
        let bounds = |stored| input_bounds(stored, &range, &series, (start, end), latest);
        // `EMPTY` looks past the range for the data its fill may reach. That usually stops at
        // the first sample, but a value filter that only lets a few samples through can keep
        // it reading, so it runs under a budget: past it, the request leaves the main thread
        // like any other that reads too much. `FILTER_BY_TS`'s search is charged above.
        let empty_fill = budgeted_fill_bounds(&series, &range);
        let fill_in_budget = named.is_some() || empty_fill.is_some();
        let leaves_main_thread = |stored, analyzed| {
            !fill_in_budget
                || estimated_cost_micros(read(stored), analyzed, &spec.options)
                    > INLINE_COST_BUDGET_MICROS
        };

        // The chunk lengths usually settle both decisions. Counting exactly decodes the chunks at
        // the ends of the range, so it is only for when they cannot, and only for a series whose
        // length follows the stored samples': past filters or buckets, the read itself counts.
        let mut stored = series.sample_count_bounds(start, end);
        let (mut at_least, mut at_most) = bounds(stored);
        if at_most > limit && tracks_stored {
            // Stops just past the cap, but the cap is exact: this is the one unbudgeted scan.
            let count = series
                .count_samples_in_range(start, end, limit + 1, usize::MAX)
                .unwrap_or(limit + 1);
            stored = (count, count);
            (at_least, at_most) = bounds(stored);
            if at_least > limit {
                return Err(over_limit(limit));
            }
        }

        // A deny-blocking client (MULTI, a script, an `RM_Call` without the K flag) runs inline
        // whatever the cost: the server asserts on blocking one.
        let lane_slot = if leaves_main_thread(stored.1, at_most) && !is_blocking_denied(ctx) {
            match reserve_analysis_slot(ctx, "outlier detection") {
                Ok(slot) => Some(slot),
                // Only a full lane is worth a scan, to not refuse a range that would be cheap.
                Err(_)
                    if !leaves_main_thread(stored.0, at_least)
                        && fits_inline_on_busy_lane(&series, start, end, |stored| {
                            leaves_main_thread(stored, bounds((stored, stored)).1)
                        }) =>
                {
                    None
                }
                Err(busy) => return Err(busy),
            }
        } else {
            None
        };

        let window = (start, end);
        let routed = match lane_slot {
            None => Routed::Inline(read_input(&series, &range, window, latest, at_most, limit)?),
            // Copying the chunks is cheap next to decoding them, so the lane decodes, and
            // aggregates and fills.
            Some(slot) => Routed::Lane(
                slot,
                LaneInput::take(&series, &range, window, latest, empty_fill),
            ),
        };
        (routed, at_most)
    };

    let (lane_slot, input) = match routed {
        Routed::Inline(samples) => {
            let result = detect_series(&samples, &spec.options)?;
            let reply_ctx = ReplyContext::new(ctx.ctx);
            reply_with_outliers(&reply_ctx, result, &samples, &spec, buckets.as_ref());
            return Ok(ValkeyValue::NoReply);
        }
        Routed::Lane(slot, input) => (slot, input),
    };

    run_reserved_on_analysis_lane(ctx, lane_slot, move |thread_ctx| {
        let samples = match input.read(&range, expected, limit) {
            Ok(samples) => samples,
            Err(err) => {
                thread_ctx.reply(Err(err));
                return;
            }
        };
        match detect_series(&samples, &spec.options) {
            Err(err) => {
                thread_ctx.reply(Err(err.into()));
            }
            Ok(result) => {
                let ctx = thread_ctx.get_reply_context();
                reply_with_outliers(&ctx, result, &samples, &spec, buckets.as_ref());
            }
        }
    })
}

/// How `range` buckets the analyzed series, for the `FULL` reply.
fn bucket_echo(range: &RangeOptions) -> Option<BucketEcho> {
    let aggregation = range.aggregation.as_ref()?;
    let (start, end) = range.date_range.get_timestamps(None);
    Some(BucketEcho {
        aggregator: aggregation.primary().aggregation_name(),
        bucket_duration: aggregation.bucket_duration,
        bucket_timestamp: aggregation.timestamp_output,
        empty: aggregation.report_empty,
        align: aggregation.alignment.get_aligned_timestamp(start, end),
    })
}

/// Whether a range the lane has no room for is cheap enough to run inline. Bounded, because a
/// busy lane sees this repeatedly and most of those requests end in a refusal anyway: a range
/// the scan cannot settle in budget is refused like any other.
fn fits_inline_on_busy_lane(
    series: &TimeSeries,
    start: Timestamp,
    end: Timestamp,
    leaves_main_thread: impl Fn(usize) -> bool,
) -> bool {
    series
        .count_samples_in_range(start, end, usize::MAX, BUSY_LANE_SCAN_BUDGET)
        .is_some_and(|samples| !leaves_main_thread(samples))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::Sample;
    use crate::series::chunks::{ChunkOps, GorillaChunk, TimeSeriesChunk};

    /// One chunk of `samples` constant values, the cheapest to hold and the slowest to scan.
    fn one_chunk_series(samples: i64) -> TimeSeries {
        let mut chunk = TimeSeriesChunk::Gorilla(GorillaChunk::with_max_size(1 << 20));
        for i in 0..samples {
            let sample = Sample {
                timestamp: i * 1000,
                value: 1.0,
            };
            chunk.add_sample(&sample).unwrap();
        }
        let mut series = TimeSeries::default();
        series.chunks.push(chunk);
        series.update_state_from_chunks();
        series
    }

    #[test]
    fn a_busy_lane_scan_keeps_a_cheap_range_and_refuses_the_rest() {
        let series = one_chunk_series(10_000);
        let over_5000 = |samples| samples > 5000;
        // Narrow, wherever it sits in the chunk.
        assert!(fits_inline_on_busy_lane(&series, 0, 99_000, over_5000));
        assert!(fits_inline_on_busy_lane(
            &series, 9_900_000, 9_999_000, over_5000
        ));
        // Too many samples for the main thread: still the lane's, which is full.
        assert!(!fits_inline_on_busy_lane(&series, 0, 9_999_000, over_5000));
    }

    #[test]
    fn a_busy_lane_scan_gives_up_at_its_budget() {
        let samples = BUSY_LANE_SCAN_BUDGET as i64 + 10;
        let series = one_chunk_series(samples);
        let never = |_| false;
        // In reach of the budget, then just past it.
        let reachable = (BUSY_LANE_SCAN_BUDGET as i64 - 1) * 1000;
        assert!(fits_inline_on_busy_lane(
            &series, reachable, reachable, never
        ));
        let last = (samples - 1) * 1000;
        assert!(!fits_inline_on_busy_lane(&series, last, last, never));
    }
}
