//! The analysis lane: outlier detection, and standalone label searches, `TS.QUERYLABELS`,
//! `TS.QUERYINDEX`, `TS.MGET`, `TS.LABELSTATS` and range-filtered `TS.CARD` reads too large for
//! the main thread.
//!
//! A [`BoundedExecutor`] rather than the shared pool: an analysis job runs for a long time,
//! and would hold a shared worker that GIL holders wait on (R2 in `common::threads`). Bounded,
//! so a burst of large requests is refused rather than queued without limit.

use crate::common::acl::caller_user_name;
use crate::common::context::{get_current_db, is_blocking_denied};
use crate::common::replies::{ReplyContext, ThreadSafeReplyContext, block_client};
use crate::common::threads::{BoundedExecutor, Capacity, ExecutorStats, Reservation, lane_workers};
use crate::error_consts;
use crate::fanout::FanoutContext;
use crate::series::index::{
    SeriesCursor, SeriesSelection, plan_if_cheap, read_db_index, series_read_exceeds_inline_budget,
};
use crate::series::request_types::MetaDateRangeFilter;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyValue};

/// Jobs waiting for an analysis worker before new ones are refused.
const ANALYSIS_QUEUE_CAPACITY: usize = 256;

static ANALYSIS_EXECUTOR: BoundedExecutor = BoundedExecutor::new(
    "ts-analysis",
    lane_workers,
    Capacity::Fixed(ANALYSIS_QUEUE_CAPACITY),
);

/// Set by `TS._DEBUG PANIC_NEXT_ANALYSIS_JOB` (debug mode only): the next analysis job panics.
/// Integration tests use it to check that a failed job still answers its client.
static PANIC_NEXT_ANALYSIS_JOB: AtomicBool = AtomicBool::new(false);

/// The load on the analysis lane, for `TS._DEBUG METRICS`. Never starts the workers.
pub(crate) fn analysis_lane_stats() -> ExecutorStats {
    ANALYSIS_EXECUTOR.stats()
}

/// Makes the next job on the analysis lane panic. For tests; see [`PANIC_NEXT_ANALYSIS_JOB`].
pub(crate) fn panic_next_analysis_job() {
    PANIC_NEXT_ANALYSIS_JOB.store(true, Ordering::Relaxed);
}

/// Reserves a queue place on the analysis lane without blocking the client, so a busy lane is
/// an ordinary error reply (`TSDB: <what>: too many queued jobs (limit N)`), given before any
/// expensive work is spent on the request. Dropping the reservation gives the place back.
///
/// A client that cannot be blocked (inside `MULTI`, a script, or an `RM_Call` without the K
/// flag) is refused: the server asserts on blocking one. Callers run such requests inline
/// instead, and check [`is_blocking_denied`] first.
pub(crate) fn reserve_analysis_slot(ctx: &Context, what: &str) -> ValkeyResult<Reservation> {
    if is_blocking_denied(ctx) {
        return Err(ValkeyError::String(format!(
            "TSDB: {what} cannot run in the background inside MULTI, a script or a module call"
        )));
    }
    ANALYSIS_EXECUTOR
        .try_reserve()
        .map_err(|rejected| ValkeyError::String(format!("TSDB: {what}: {rejected}")))
}

/// Blocks the client of `ctx` and runs `job` on the analysis lane, which answers it, in a
/// place from [`reserve_analysis_slot`].
///
/// A job that panics, or ends without replying, is answered with an error when its reply
/// context drops; the cause goes to the server log.
pub(crate) fn run_reserved_on_analysis_lane<F>(
    ctx: &Context,
    slot: Reservation,
    job: F,
) -> ValkeyResult
where
    F: FnOnce(&ThreadSafeReplyContext) + Send + 'static,
{
    // Refused by the server (a client already blocked, or not a normal one): nothing has been
    // written to it, so it gets an error now. The reservation is given back as it drops.
    let Some(blocked_client) = block_client(ctx) else {
        return Err(ValkeyError::Str(error_consts::CANNOT_BLOCK_CLIENT));
    };
    let queued = slot.spawn(move || {
        let thread_ctx = ThreadSafeReplyContext::with_blocked_client(blocked_client);
        if PANIC_NEXT_ANALYSIS_JOB.swap(false, Ordering::Relaxed) {
            panic!("TS._DEBUG PANIC_NEXT_ANALYSIS_JOB");
        }
        job(&thread_ctx);
    });

    // Answered later, from the analysis lane. A job the lane refused was dropped unrun, and
    // its blocked client answered with an error as it dropped; the client is blocked, so it
    // must not be answered here as well.
    let _ = queued;
    Ok(ValkeyValue::NoReply)
}

/// Where a read that opens every series it matches runs, and the plan it reads, if one was
/// made. See [`schedule_series_read`].
pub(crate) enum SeriesReadPlacement {
    /// On the main thread, now.
    Inline(Option<SeriesCursor>),
    /// On the analysis lane, through [`run_read_on_analysis_lane`].
    Background(Option<SeriesCursor>),
}

/// Decides where a standalone read of `selection` in the caller's database runs. The main
/// thread reads at most `inline_limit` series.
///
/// Selectors that plan cheaply ([`plan_if_cheap`]) are planned here, once: the plan sizes
/// the read by its exact match count, so a narrow filter on a large database stays inline,
/// and it is the read's own plan on whichever thread runs it. Other selectors are planned by
/// the read, and the database's size stands in for the match count. A read over
/// `inline_limit` goes to the lane unless [`can_read_on_analysis_lane`] says no, and is then read
/// inline.
///
/// A plan fixes which series the read visits: series created after it are not read, and
/// series deleted before their batch are skipped.
pub(crate) fn schedule_series_read(
    ctx: &Context,
    selection: SeriesSelection<'_>,
    range: Option<MetaDateRangeFilter>,
    inline_limit: usize,
) -> ValkeyResult<SeriesReadPlacement> {
    let db = get_current_db(ctx);
    let plan = plan_if_cheap(db, selection, range)?;
    if series_read_exceeds_inline_budget(&read_db_index(db), plan.as_ref(), inline_limit)
        && can_read_on_analysis_lane(ctx)
    {
        Ok(SeriesReadPlacement::Background(plan))
    } else {
        Ok(SeriesReadPlacement::Inline(plan))
    }
}

/// Whether a read of the caller's database may move to the analysis lane: the client can
/// block (not `MULTI`, a script or a module call), and its ACL user name can be carried there
/// exactly ([`caller_user_name`]). A name that is not UTF-8 cannot, so that caller's reads
/// stay inline, where they run as the client's own context. Refusing it on the lane alone
/// would make the same command succeed or fail with the size of the data.
pub(crate) fn can_read_on_analysis_lane(ctx: &Context) -> bool {
    !is_blocking_denied(ctx) && caller_user_name(ctx).is_ok()
}

/// [`run_reserved_on_analysis_lane`] for a read of the caller's database, in a place reserved
/// here (a busy lane refuses the request): `read` runs on the lane
/// through a [`FanoutContext`] carrying the caller's ACL user and selected database, so each
/// lock it takes re-selects the one and re-installs the other. `reply` answers the client with
/// what it read; an error from `read` is answered as an error reply.
///
/// A client that disconnects ends its read: one still queued does not start, a batched one
/// stops at its next batch, and no reply is built.
///
/// The read gives the module lock back between batches, so it is not a point-in-time view:
/// it can observe writes made while it runs. Callers check [`can_read_on_analysis_lane`] first
/// and run inline when it says no; [`schedule_series_read`] does that for a series read.
pub(crate) fn run_read_on_analysis_lane<T, R, P>(
    ctx: &Context,
    what: &str,
    read: R,
    reply: P,
) -> ValkeyResult
where
    R: FnOnce(&FanoutContext) -> ValkeyResult<T> + Send + 'static,
    P: FnOnce(&ReplyContext, T) + Send + 'static,
{
    let slot = reserve_analysis_slot(ctx, what)?;
    run_reserved_read_on_analysis_lane(ctx, slot, read, reply)
}

/// [`run_read_on_analysis_lane`] in a place from [`reserve_analysis_slot`], for a caller that
/// reads inline, rather than refusing the request, when the lane has none.
pub(crate) fn run_reserved_read_on_analysis_lane<T, R, P>(
    ctx: &Context,
    slot: Reservation,
    read: R,
    reply: P,
) -> ValkeyResult
where
    R: FnOnce(&FanoutContext) -> ValkeyResult<T> + Send + 'static,
    P: FnOnce(&ReplyContext, T) + Send + 'static,
{
    // Read here, on the main thread, where the GIL is held.
    let src = FanoutContext::new(caller_user_name(ctx)?, get_current_db(ctx));
    run_reserved_on_analysis_lane(ctx, slot, move |thread_ctx| {
        match read_unless_gone(&src, thread_ctx.disconnected(), read) {
            Ok(value) => reply(&thread_ctx.get_reply_context(), value),
            Err(err) => {
                thread_ctx.reply(Err(err));
            }
        }
    })
}

/// Runs `read` for a client whose disconnect sets `gone`, which `src` reports as
/// [`FanoutContext::expired`] from here on. Fails without reading when the client has already
/// gone, and discards what was read when it went meanwhile.
fn read_unless_gone<T>(
    src: &FanoutContext,
    gone: &Arc<AtomicBool>,
    read: impl FnOnce(&FanoutContext) -> ValkeyResult<T>,
) -> ValkeyResult<T> {
    const GONE: ValkeyError = ValkeyError::Str(error_consts::FANOUT_REQUESTER_GAVE_UP);

    src.set_cancel_flag(Arc::clone(gone));
    if src.is_cancelled() {
        return Err(GONE);
    }
    let value = read(src)?;
    if src.is_cancelled() {
        return Err(GONE);
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gave_up<T>(result: ValkeyResult<T>) -> bool {
        matches!(result, Err(ValkeyError::Str(msg)) if msg == error_consts::FANOUT_REQUESTER_GAVE_UP)
    }

    #[test]
    fn a_read_whose_client_stays_is_answered() {
        let src = FanoutContext::new(None, 0);
        let gone = Arc::new(AtomicBool::new(false));
        let result = read_unless_gone(&src, &gone, |src| {
            assert!(!src.expired());
            Ok(7)
        });
        assert_eq!(result.unwrap(), 7);
    }

    #[test]
    fn a_queued_read_whose_client_left_does_not_start() {
        let src = FanoutContext::new(None, 0);
        let gone = Arc::new(AtomicBool::new(true));
        let mut started = false;
        let result = read_unless_gone(&src, &gone, |_| {
            started = true;
            Ok(())
        });
        assert!(gave_up(result));
        assert!(!started);
    }

    /// The batched readers stop on `expired`; one that had finished has its result dropped.
    #[test]
    fn a_read_sees_its_client_leave() {
        let src = FanoutContext::new(None, 0);
        let gone = Arc::new(AtomicBool::new(false));
        let result = read_unless_gone(&src, &gone, |src| {
            gone.store(true, Ordering::Relaxed);
            assert!(src.expired());
            Ok(())
        });
        assert!(gave_up(result));
    }
}
