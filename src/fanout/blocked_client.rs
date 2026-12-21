use crate::common::forkless::SAVE_IN_PROGRESS;
use crate::common::logging::log_error;
use crate::common::metrics::fanout as metrics;
use crate::common::replies::{DisconnectHook, DisconnectWatch, ReplyContext, is_resp3_client};
use crate::fanout::fanout_error::{ErrorKind, TIMEOUT_ERROR};
use crate::fanout::{FanoutClientCommand, FanoutResult};
use metered::Counter;
use std::ffi::c_void;
use std::os::raw::c_int;
use std::panic::{self, AssertUnwindSafe};
use std::time::{Duration, Instant};
use valkey_module::{
    Context, Status, ValkeyError, ValkeyModule_BlockClient,
    ValkeyModule_BlockedClientMeasureTimeEnd, ValkeyModule_BlockedClientMeasureTimeStart,
    ValkeyModule_GetBlockedClientPrivateData, ValkeyModule_UnblockClient, ValkeyModuleCtx,
    ValkeyModuleString, raw,
};

#[repr(C)]
pub(super) struct BlockedClientPrivateData<OP>
where
    OP: FanoutClientCommand,
{
    op: OP,
    result: FanoutResult,
    /// The reply was already written through a thread-safe context
    /// ([`FanoutBlockedClient::reply_off_main_thread`]); the server appends it after
    /// [`reply_callback`] runs, so the callback must write nothing.
    answered: bool,
}

impl<OP> BlockedClientPrivateData<OP>
where
    OP: FanoutClientCommand,
{
    pub(super) fn new(operation: OP, result: FanoutResult) -> Self {
        Self {
            op: operation,
            result,
            answered: false,
        }
    }
    fn reply(&mut self, ctx: &ReplyContext) -> Status {
        if self.answered {
            return Status::Ok;
        }
        match self.result.as_ref() {
            Ok(_) => self.op.reply(ctx),
            // A forkless save's refusal keeps its own error code: cluster clients retry
            // `TRYAGAIN`, and the blanket conversion below would make it `ERR TRYAGAIN`.
            Err(err) if err.kind == ErrorKind::ForklessSave => {
                ctx.reply(Err(ValkeyError::Str(SAVE_IN_PROGRESS)))
            }
            Err(err) => {
                let err: ValkeyError = err.into();
                ctx.reply(Err(err))
            }
        }
    }
}

/// High-level wrapper for a blocked client.
pub(super) struct FanoutBlockedClient<T: FanoutClientCommand> {
    inner: *mut raw::ValkeyModuleBlockedClient,
    data: Option<Box<BlockedClientPrivateData<T>>>,
    time_measurement_ongoing: bool,
    is_blocked: bool,
    /// When the server times the client out ([`timeout_callback`]).
    deadline: Instant,
    /// Whether the client negotiated RESP3, read on the main thread when it was blocked, for a
    /// reply written off it.
    resp3: bool,
    /// Reports the client's disconnect, after which no reply is read.
    disconnect: DisconnectWatch,
}

// SAFETY: `inner` is a raw pointer to a `ValkeyModuleBlockedClient`, which is safe to hand off
// to another thread (that is the whole point of blocking a client: another thread eventually
// calls `ValkeyModule_UnblockClient` on it). The `T: Send` bound makes the rest of the struct's
// soundness argument self-contained here: `data: Option<Box<BlockedClientPrivateData<T>>>` owns
// a `T`, so sending `Self` across threads also sends that `T`. `FanoutClientCommand` already
// requires `Send` as a supertrait, but that bound lives in a different file — restating it here
// means this impl stays sound even if that supertrait bound is ever relaxed.
unsafe impl<T: FanoutClientCommand + Send> Send for FanoutBlockedClient<T> {}

impl<T> FanoutBlockedClient<T>
where
    T: FanoutClientCommand,
{
    /// Blocks the client for up to `timeout` — the fan-out's deadline. The RPC timer bounds the
    /// remote shards, but nothing else bounds the local share, so this is the deadline for the
    /// whole operation: when it passes the client gets the fan-out timeout error (see
    /// [`timeout_callback`]) instead of being released with no reply, as it was under a fixed
    /// 60 s block with no timeout callback.
    ///
    /// The server owns the private data from `UnblockClient` on: [`reply_callback`] only borrows
    /// it and [`free_callback`] drops it. A client that timed out is detached before the
    /// operation finishes, so its reply callback never runs; with the reply callback doing the
    /// freeing, as it used to, that result (an MRANGE's samples, say) leaked. The same holds
    /// for a client that disconnects: the server runs only [`free_callback`] for it, and
    /// [`Self::reply_off_main_thread`] skips building its reply.
    ///
    /// Main thread only (the disconnect callback is installed here, and the client's protocol
    /// is read here for [`Self::reply_off_main_thread`]).
    ///
    /// `None` when the server refuses to block the client (one already blocked, a client that
    /// is not a normal one, a temporary module context): nothing has been written to it, so
    /// the caller must answer it.
    pub fn new(ctx: &Context, timeout: Duration) -> Option<Self> {
        // 0 means "never" to the server.
        let timeout_ms = i64::try_from(timeout.as_millis())
            .unwrap_or(i64::MAX)
            .max(1);
        let bc_ptr = unsafe {
            ValkeyModule_BlockClient.unwrap()(
                ctx.ctx as *mut ValkeyModuleCtx,
                Some(reply_callback::<T>),
                Some(timeout_callback),
                Some(free_callback::<T>),
                timeout_ms,
            )
        };
        if bc_ptr.is_null() {
            return None;
        }

        let mut res = Self {
            inner: bc_ptr,
            time_measurement_ongoing: false,
            data: None,
            is_blocked: true,
            deadline: Instant::now() + Duration::from_millis(timeout_ms as u64),
            resp3: is_resp3_client(ctx),
            disconnect: DisconnectWatch::new(bc_ptr.cast()),
        };

        res.measure_time_start();
        Some(res)
    }

    /// Runs `hook` on the main thread should the client disconnect while blocked. Main thread
    /// only.
    pub(super) fn on_disconnect(&self, hook: DisconnectHook) {
        self.disconnect.on_disconnect(hook);
    }

    /// Whether the client has disconnected: nobody will read a reply.
    pub(super) fn is_disconnected(&self) -> bool {
        self.disconnect.is_disconnected()
    }

    pub(super) fn set_private_data(&mut self, op: T, result: FanoutResult) {
        let private_data = Box::new(BlockedClientPrivateData::new(op, result));
        self.data = Some(private_data);
    }

    /// Writes `op`'s reply from the calling thread, through a thread-safe context bound to
    /// this client, and marks the client answered so [`reply_callback`] adds nothing: the
    /// server appends that context's output to the client after the callback runs. The
    /// client is unblocked, as on the main-thread path, when the last handle is dropped.
    ///
    /// Only for an `op` whose `reply` just writes the reply (no keyspace access, no ACL
    /// checks), which is what `FanoutClientCommand::should_reply_off_main_thread` promises.
    ///
    /// Past the client's deadline this builds nothing and leaves the reply to
    /// [`reply_callback`], which the server runs only if it has not timed the client out yet:
    /// a client that has had the timeout error costs no reply. A client that disconnected
    /// gets none either: nobody would read it. Returns `op` once its reply is written or
    /// skipped, for the caller to drop off the main thread, and `None` when `op` went to the
    /// main thread instead.
    pub(super) fn reply_off_main_thread(&mut self, mut op: T) -> Option<T> {
        if self.is_disconnected() {
            metrics::FANOUT_REPLY_DISCONNECTED.incr();
            // The server runs no reply callback for a client that has gone; marking it
            // answered keeps that callback from writing anything should it run regardless.
            self.mark_answered();
            return Some(op);
        }
        if Instant::now() >= self.deadline {
            metrics::FANOUT_REPLY_EXPIRED.incr();
            self.set_private_data(op, Ok(()));
            return None;
        }
        // SAFETY: `inner` is this client's live handle until `unblock`, which cannot run
        // while the caller holds `&mut self`. A thread-safe context bound to a blocked client
        // may be used from any thread and needs no GIL for replies. Asking the server for the
        // client's protocol would need it, so the reply uses the one read when it was blocked.
        unsafe {
            let ctx = raw::RedisModule_GetThreadSafeContext.unwrap()(self.inner.cast());
            let reply_ctx = ReplyContext::with_protocol(ctx, self.resp3);
            // As in [`reply_callback`]: `reply` is the command's own code, so a panic in it
            // becomes this client's error reply rather than a lost one.
            if panic::catch_unwind(AssertUnwindSafe(|| op.reply(&reply_ctx))).is_err() {
                log_error(format!("fanout: replying to '{}' panicked", T::name()));
                reply_ctx.reply_error_string(&format!(
                    "Internal error in fanout operation '{}'",
                    T::name()
                ));
            }
            raw::RedisModule_FreeThreadSafeContext.unwrap()(ctx);
        }
        self.mark_answered();
        Some(op)
    }

    /// For a client that has disconnected: no reply is written, and [`reply_callback`], which
    /// the server skips for such a client anyway, would write nothing either.
    pub(super) fn discard_reply(&mut self) {
        metrics::FANOUT_REPLY_DISCONNECTED.incr();
        self.mark_answered();
    }

    /// Leaves [`reply_callback`] nothing to write.
    fn mark_answered(&mut self) {
        let mut answered = BlockedClientPrivateData::new(T::default(), Ok(()));
        answered.answered = true;
        self.data = Some(Box::new(answered));
    }

    fn unblock(&mut self) {
        if !self.is_blocked {
            return;
        }
        self.is_blocked = false;
        // Before the unblock, after which the server may free the handle and reuse its address.
        self.disconnect.forget();

        // Ensure any ongoing measurement is ended.
        self.measure_time_end();

        // Take private_data for local use.
        let private_data_ptr = self.data.take().map_or(std::ptr::null_mut(), |boxed| {
            Box::into_raw(boxed) as *mut c_void
        });

        // Call out to the C API to actually unblock.
        unsafe {
            ValkeyModule_UnblockClient.unwrap()(self.inner, private_data_ptr);
        }
    }

    /// Start measuring time for a blocked client.
    pub fn measure_time_start(&mut self) {
        if self.time_measurement_ongoing {
            return;
        }
        unsafe { ValkeyModule_BlockedClientMeasureTimeStart.unwrap()(self.inner) };
        self.time_measurement_ongoing = true;
    }

    /// End measuring time for a blocked client.
    pub fn measure_time_end(&mut self) {
        if !self.time_measurement_ongoing {
            return;
        }
        unsafe { ValkeyModule_BlockedClientMeasureTimeEnd.unwrap()(self.inner) };
        self.time_measurement_ongoing = false;
    }
}

impl<T> Drop for FanoutBlockedClient<T>
where
    T: FanoutClientCommand,
{
    fn drop(&mut self) {
        self.unblock();
    }
}

extern "C" fn reply_callback<T: FanoutClientCommand>(
    ctx: *mut ValkeyModuleCtx,
    _argv: *mut *mut ValkeyModuleString,
    _argc: c_int,
) -> c_int {
    let op_ptr = unsafe { ValkeyModule_GetBlockedClientPrivateData.unwrap()(ctx) };
    let ctx = ReplyContext::new(ctx as *mut raw::RedisModuleCtx);
    if op_ptr.is_null() {
        // this means that there was an error in setting up RPC, so we should reply with an error.
        ctx.reply_error_string("No reply data") as c_int
    } else {
        // Borrowed: `free_callback` drops the data once this returns.
        // SAFETY: `unblock` stored a `Box<BlockedClientPrivateData<T>>` for this client, and the
        // server hands it back unchanged, on the main thread, before calling `free_callback`.
        let response_ctx = unsafe { &mut *op_ptr.cast::<BlockedClientPrivateData<T>>() };
        // `reply` is the command's own code, and unwinding into the server
        // aborts it. A panic before anything was written still gets an error
        // reply; one part-way through leaves only this client's reply short.
        match panic::catch_unwind(AssertUnwindSafe(|| response_ctx.reply(&ctx))) {
            Ok(status) => status as c_int,
            Err(_) => {
                log_error(format!("fanout: replying to '{}' panicked", T::name()));
                ctx.reply_error_string(&format!(
                    "Internal error in fanout operation '{}'",
                    T::name()
                )) as c_int
            }
        }
    }
}

/// The fan-out deadline passed with the operation still running: reply with the same error
/// the RPC timeout path sends. The operation's eventual result is discarded by `free_callback`.
extern "C" fn timeout_callback(
    ctx: *mut ValkeyModuleCtx,
    _argv: *mut *mut ValkeyModuleString,
    _argc: c_int,
) -> c_int {
    metrics::FANOUT_CLIENT_TIMEOUTS.incr();
    let ctx = ReplyContext::new(ctx as *mut raw::RedisModuleCtx);
    ctx.reply_error_string(TIMEOUT_ERROR) as c_int
}

/// Drops the private data `unblock` handed to the server — after `reply_callback`, or in its
/// place when the client has timed out or disconnected.
extern "C" fn free_callback<T: FanoutClientCommand>(
    _ctx: *mut ValkeyModuleCtx,
    privdata: *mut c_void,
) {
    if privdata.is_null() {
        return;
    }
    // SAFETY: created by `Box::into_raw` in `unblock`, and freed only here.
    let data = unsafe { Box::from_raw(privdata.cast::<BlockedClientPrivateData<T>>()) };
    // The command's own `Drop` runs here, called from C.
    if panic::catch_unwind(AssertUnwindSafe(|| drop(data))).is_err() {
        log_error(format!(
            "fanout: freeing the result of '{}' panicked",
            T::name()
        ));
    }
}
