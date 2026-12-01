//! `TS.OUTLIERS`: outlier detection over a range of one series.
//!
//! The command is the composition of parts kept separate so other read paths can reuse them:
//! [`spec`] parses what to detect and how to answer, [`detect`] runs it over one series'
//! samples, [`reply`] writes the answer and [`cost`] decides whether the work may hold the main
//! thread. This module only reads the range and routes the request.

mod cost;
mod detect;
mod reply;
mod spec;

use crate::commands::analysis_runner::{reserve_analysis_slot, run_reserved_on_analysis_lane};
use crate::commands::{CommandArgToken, parse_command_arg_token, parse_timestamp_range};
use crate::common::Timestamp;
use crate::common::context::is_blocking_denied;
use crate::common::replies::ReplyContext;
use crate::config::outliers_max_samples;
use crate::series::{TimeSeries, TimestampRange, get_timeseries};
use cost::{INLINE_COST_BUDGET_MICROS, estimated_cost_micros};
use detect::detect_series;
use reply::reply_with_outliers;
use spec::{OutlierSpec, OutlierSpecParser, validate_rcf_budget};
use valkey_module::{
    AclPermissions, Context, NextArg, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue,
};

/// Samples a request may decode to find out whether it can run inline on a full lane: about
/// 1 ms, the inline budget, at the 5–9 ns per sample the compressed chunks decode at. A chunk
/// of the default size stays well inside it.
const BUSY_LANE_SCAN_BUDGET: usize = 1 << 17;

/// `TS.OUTLIERS` has no options of its own beyond the outlier clauses.
const HOST_TOKENS: &[CommandArgToken] = &[];

acl_categories!(TS_OUTLIERS, "ts.outliers", "read timeseries");
/// TS.OUTLIERS key fromTimestamp toTimestamp
///     [METHOD <method> [method-specific-options]]
///     [OUTPUT <full|simple|cleaned>]
///     [DIRECTION <positive|negative|both>]
///     [SEASONALITY <period1> [period2] ...]
#[valkey_module_macros::command({
    name: "ts.outliers",
    flags: [ReadOnly],
    summary: "Detect outlier samples in a time series over a timestamp range.",
    complexity: "O(N log N) for the fence-based methods. ESD O(N log N+MAX_OUTLIERS*log N), worst-case O(N log N+MAX_OUTLIERS*log^2 N) on rounding ties. RCF O(N*NUM_TREES*log(SAMPLE_SIZE)). Multi-period SEASONALITY O(N^2).",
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

    let mut parser = OutlierSpecParser::new(HOST_TOKENS);
    while let Some(arg) = args.next() {
        let token = parse_command_arg_token(arg.as_slice()).unwrap_or_default();
        if !parser.parse_token(token, &mut args)? {
            return Err(ValkeyError::String(format!(
                "TSDB: unknown option OUTLIERS {arg}"
            )));
        }
    }

    process_request(ctx, key, date_range, parser.finish())
}

fn process_request(
    ctx: &Context,
    key: ValkeyString,
    date_range: TimestampRange,
    spec: OutlierSpec,
) -> ValkeyResult {
    // Everything that can refuse without the samples runs before the read, which is the expensive
    // part on the main thread: the RCF budget, the sample cap and, for the lane, its queue place.
    let (samples, lane_slot) = {
        let series = get_timeseries(ctx, &key, Some(AclPermissions::ACCESS))?;
        let (start, end) = date_range.get_series_range(&series, None, false);
        validate_rcf_budget(&spec.options)?;

        let limit = outliers_max_samples();
        let leaves_main_thread =
            |samples| estimated_cost_micros(samples, &spec.options) > INLINE_COST_BUDGET_MICROS;

        // The chunk lengths usually settle both decisions. Counting exactly decodes the chunks at
        // the ends of the range, so it is only for when they cannot.
        let (mut at_least, mut at_most) = series.sample_count_bounds(start, end);
        if at_most > limit {
            // Stops just past the cap, but the cap is exact: this is the one unbudgeted scan.
            let count = series
                .count_samples_in_range(start, end, limit + 1, usize::MAX)
                .unwrap_or(limit + 1);
            if count > limit {
                return Err(ValkeyError::String(format!(
                    "TSDB: outlier detection: range holds more than the limit of {limit} samples"
                )));
            }
            (at_least, at_most) = (count, count);
        }

        // A deny-blocking client (MULTI, a script, an `RM_Call` without the K flag) runs inline
        // whatever the cost: the server asserts on blocking one.
        let lane_slot = if leaves_main_thread(at_most) && !is_blocking_denied(ctx) {
            match reserve_analysis_slot(ctx, "outlier detection") {
                Ok(slot) => Some(slot),
                // Only a full lane is worth a scan, to not refuse a range that would be cheap.
                Err(_)
                    if !leaves_main_thread(at_least)
                        && fits_inline_on_busy_lane(&series, start, end, leaves_main_thread) =>
                {
                    None
                }
                Err(busy) => return Err(busy),
            }
        } else {
            None
        };

        // A chunk the read cannot load fails the command: an empty answer would read as a
        // window with no data.
        let samples = series.get_range(start, end).map_err(|e| {
            ValkeyError::String(format!(
                "TSDB: outlier detection: cannot read the range: {e}"
            ))
        })?;
        (samples, lane_slot)
    };

    let Some(lane_slot) = lane_slot else {
        let result = detect_series(&samples, &spec.options)?;
        reply_with_outliers(&ReplyContext::new(ctx.ctx), result, &samples, &spec);
        return Ok(ValkeyValue::NoReply);
    };

    run_reserved_on_analysis_lane(ctx, lane_slot, move |thread_ctx| {
        match detect_series(&samples, &spec.options) {
            Err(err) => {
                thread_ctx.reply(Err(err.into()));
            }
            Ok(result) => {
                let ctx = thread_ctx.get_reply_context();
                reply_with_outliers(&ctx, result, &samples, &spec);
            }
        }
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
