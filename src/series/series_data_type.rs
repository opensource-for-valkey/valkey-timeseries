use std::ffi::CString;
use valkey_module::{Context, REDISMODULE_AUX_BEFORE_RDB, ValkeyString};
use valkey_module::{
    RedisModuleDefragCtx, RedisModuleDigest, RedisModuleString, native_types::ValkeyType,
};
use valkey_module::{RedisModuleIO, RedisModuleTypeMethods, logging, raw};

use crate::common::logging::log_debug;
use crate::common::metrics::rdb::LOAD_FAILURE;
use crate::series::TimeSeries;
use crate::series::defrag_series;
use crate::series::index::persistence::{load_index_from_rdb, save_index_to_rdb};
use crate::series::index::{get_db_index, next_timeseries_id};
use crate::series::serialization::{rdb_load_series, rdb_save_series};
use std::os::raw::{c_int, c_void};
use std::sync::atomic::{AtomicBool, Ordering};
use valkey_module::digest::Digest;
use valkey_module::logging::{ValkeyLogLevel, log_io_error};
use valkey_module::server_events::FlushSubevent;
use valkey_module_macros::flush_event_handler;

/// TimeSeries Module data type RDB encoding version.
///
/// We register the same module type name as RedisTimeSeries (`TSDB-TYPE`)
/// with an incompatible payload format; RTS 8.6 uses encver 9. The loaders
/// reject any encver outside [`MIN_TIMESERIES_TYPE_ENCODING_VERSION`]..=this
/// (see `rdb_load_series`) so a foreign payload fails cleanly instead of being
/// misparsed — RTS→valkey RDB/DUMP migration is explicitly not supported
/// (compat plan §7.4).
///
/// A later format bumps this and keeps [`MIN_TIMESERIES_TYPE_ENCODING_VERSION`] at the oldest
/// version it can still read, so payloads from older nodes (RDB, `DUMP`, `TS._RESTORE`) keep
/// loading.
// Until the first release, formats change in place without a bump, and payloads
// written by older builds are not supported.
pub(crate) const TIMESERIES_TYPE_ENCODING_VERSION: i32 = 1;

/// Oldest encoding version the loaders still accept.
pub(crate) const MIN_TIMESERIES_TYPE_ENCODING_VERSION: i32 = 1;

/// Whether this module can read a payload written with encoding version `enc_ver`.
pub(crate) fn is_supported_encoding_version(enc_ver: i32) -> bool {
    (MIN_TIMESERIES_TYPE_ENCODING_VERSION..=TIMESERIES_TYPE_ENCODING_VERSION).contains(&enc_ver)
}

/// The encoding version an internal command names for the payload it carries, if this module can
/// read it.
pub(crate) fn parse_payload_version(arg: &ValkeyString) -> Option<i32> {
    arg.parse_integer()
        .ok()
        .and_then(|version| i32::try_from(version).ok())
        .filter(|version| is_supported_encoding_version(*version))
}

/// Serializes `series` as an RDB would hold it, in [`TIMESERIES_TYPE_ENCODING_VERSION`]. Main
/// thread only.
pub(crate) fn save_to_string(series: &TimeSeries) -> Option<ValkeyString> {
    let raw_type = *VK_TIME_SERIES_TYPE.raw_type.borrow();
    let value = std::ptr::from_ref(series).cast_mut().cast::<c_void>();
    // `rdb_save` only reads the value.
    let payload = unsafe {
        raw::RedisModule_SaveDataTypeToString.unwrap()(std::ptr::null_mut(), value, raw_type)
    };
    if payload.is_null() {
        return None;
    }
    // `ValkeyString::new` takes a reference of its own, so the one we were given is released.
    let string = ValkeyString::new(None, payload);
    unsafe { raw::RedisModule_FreeString.unwrap()(std::ptr::null_mut(), payload) };
    Some(string)
}

/// Loads what [`save_to_string`] or `aof_rewrite` wrote in encoding version `enc_ver`. The series
/// has no key or db yet.
///
/// The string carries no encoding version of its own: the plain `LoadDataTypeFromString` supplies
/// 0, which `rdb_load_series`'s foreign-payload guard would (correctly) reject.
pub(crate) fn load_from_string(payload: &ValkeyString, enc_ver: i32) -> Option<TimeSeries> {
    let raw_type = *VK_TIME_SERIES_TYPE.raw_type.borrow();
    let series: *mut c_void = unsafe {
        raw::RedisModule_LoadDataTypeFromStringEncver.unwrap()(payload.inner, raw_type, enc_ver)
    };
    // `rdb_load` returns a `Box<TimeSeries>` leaked as a raw pointer; take ownership back.
    (!series.is_null()).then(|| unsafe { *Box::from_raw(series.cast::<TimeSeries>()) })
}

pub static VK_TIME_SERIES_TYPE: ValkeyType = ValkeyType::new(
    "TSDB-TYPE",
    TIMESERIES_TYPE_ENCODING_VERSION,
    RedisModuleTypeMethods {
        version: valkey_module::TYPE_METHOD_VERSION,
        rdb_load: Some(rdb_load),
        rdb_save: Some(rdb_save),
        aof_rewrite: Some(aof_rewrite),
        free: Some(free),
        mem_usage: Some(mem_usage),
        digest: Some(series_digest),
        aux_load: Some(aux_load),
        aux_save: None,
        aux_save_triggers: REDISMODULE_AUX_BEFORE_RDB as i32,
        free_effort: Some(free_effort),
        // Superseded by `unlink2`, which the server prefers when both are set.
        unlink: None,
        copy: Some(copy),
        defrag: Some(defrag),
        mem_usage2: None,
        free_effort2: None,
        unlink2: Some(unlink2),
        copy2: None,
        aux_save2: Some(aux_save),
    },
);

/// This variable is used to indicate that the module is in the midst of a `FLUSHALL` or `FLUSHDB` operation.
/// It is set to true when the operation starts and set to false when it ends.
///
/// We use this to optimize index management during deletes. To be specific, if all keys are being removed, there's
/// no need for individual updates as happens per single `free`. However, in Valkey, the "flushdb" notification is
/// only sent after ALL the appropriate keys are deleted, so from the `free` callback alone it is not obvious if
/// all keys are being removed.
///
/// All interested parties should use the `is_flushing_in_process` function to check if a flush is in process.
///
/// The flag is advisory, so both sides use `Relaxed`: nothing is ordered by it, and it does not
/// cover every flush-time free (see the `free` callback's note on `FLUSHALL ASYNC`).
static IS_FLUSHING: AtomicBool = AtomicBool::new(false);

#[flush_event_handler]
fn flushed_event_handler(_ctx: &Context, flush_event: FlushSubevent) {
    IS_FLUSHING.store(FlushSubevent::Started == flush_event, Ordering::Relaxed);
}

#[inline]
pub fn is_flushing_in_process() -> bool {
    IS_FLUSHING.load(Ordering::Relaxed)
}

unsafe extern "C" fn rdb_save(rdb: *mut RedisModuleIO, value: *mut c_void) {
    let series = unsafe { &*value.cast::<TimeSeries>() };
    rdb_save_series(series, rdb);
}

// The barrier in `rdb_load` only exists when panics unwind: with `panic = "abort"` a loader bug
// on a hostile payload aborts the server again, and nothing else would say so.
#[cfg(panic = "abort")]
compile_error!(
    "the rdb_load panic barrier needs panic = \"unwind\"; see series_data_type::rdb_load"
);

unsafe extern "C" fn rdb_load(rdb: *mut RedisModuleIO, enc_ver: c_int) -> *mut c_void {
    // A panic must not unwind across this `extern "C"` boundary, where it aborts the server:
    // a loader bug on a hostile payload becomes a failed load instead. What the loader holds
    // when it panics (interned labels, loaded chunks) is released by its destructors; nothing
    // is published before `rdb_load_series` returns.
    //
    // What the barrier does not do:
    // - It needs `panic = "unwind"`, which the `compile_error!` above pins.
    // - `AssertUnwindSafe` covers lock state as well, and that is not actually safe: a panic
    //   while the loader holds a lock (inside `InternedString::new_pair`, say) leaves that lock
    //   poisoned, and its next user fails. The barrier turns a panic into a failed load, nothing
    //   more.
    // - The default panic hook still prints the panic and its backtrace to stderr, before the
    //   load error below is logged. An operator sees both; that is intended.
    let loaded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rdb_load_series(rdb, enc_ver)
    }))
    .unwrap_or_else(|panic| {
        let what = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        Err(valkey_module::ValkeyError::String(format!(
            "series loader panicked: {what}"
        )))
    });
    match loaded {
        Ok(series) => Box::into_raw(Box::new(series)) as *mut std::ffi::c_void,
        Err(e) => {
            // Warning level: this aborts the RESTORE / RDB load, and the
            // message is the operator's only clue (e.g. a RedisTimeSeries
            // payload rejected by the encoding-version guard).
            logging::log_warning(format!("Failed to load series from RDB. {e:?}"));
            std::ptr::null_mut()
        }
    }
}

/// Persists the postings index as an RDB aux field (`AUX_BEFORE_RDB`). In a fork save this runs
/// in the fork child, so all locking inside is non-blocking; on contention nothing is written and
/// the loader falls back to the per-key rebuild. A forkless save (main thread, Valkey 9.2+)
/// writes nothing either. Registered as `aux_save2`, so writing nothing omits the aux field from
/// the RDB entirely.
unsafe extern "C" fn aux_save(rdb: *mut RedisModuleIO, when: c_int) {
    if when != REDISMODULE_AUX_BEFORE_RDB as c_int {
        return;
    }
    save_index_to_rdb(rdb);
}

/// Preloads the postings index from the RDB aux field. With `AUX_BEFORE_RDB` this runs before any
/// key loads; the per-key `loaded` path then reduces to a `has_id` check per series.
unsafe extern "C" fn aux_load(rdb: *mut RedisModuleIO, encver: c_int, when: c_int) -> c_int {
    if when != REDISMODULE_AUX_BEFORE_RDB as c_int {
        return raw::Status::Ok as c_int;
    }
    // Same guard as `rdb_load`: an aux field written by a foreign TSDB-TYPE
    // (or a future encoding) cannot be consumed positionally — fail the load
    // cleanly rather than misparse the stream.
    if !is_supported_encoding_version(encver) {
        logging::log_warning(format!(
            "Refusing TSDB-TYPE aux RDB payload with encoding version {encver} \
             (this module writes version {TIMESERIES_TYPE_ENCODING_VERSION})"
        ));
        LOAD_FAILURE.fetch_add(1, Ordering::Relaxed);
        return raw::Status::Err as c_int;
    }
    load_index_from_rdb(rdb)
}

unsafe extern "C" fn mem_usage(value: *const c_void) -> usize {
    let series = unsafe { &*(value as *mut TimeSeries) };
    series.memory_usage()
}

/// How much work freeing this value is, in allocations.
///
/// Without this callback the server assumes 1, which is below its `LAZYFREE_THRESHOLD` of 64, so
/// every series -- a multi-million-sample one included -- was freed synchronously on the main
/// thread and `UNLINK`, `lazyfree-lazy-expire` and friends did nothing for this type.
///
/// Registering it means `free` can now run on a lazyfree thread for any sizeable series, which
/// is why that callback no longer touches the index at all -- see the comment there.
unsafe extern "C" fn free_effort(_key: *mut RedisModuleString, value: *const c_void) -> usize {
    if value.is_null() {
        return 1;
    }
    let series = unsafe { &*value.cast::<TimeSeries>() };
    series.free_effort()
}

/// Drop the value. Deliberately nothing else -- in particular, no index work.
///
/// The server reaches this through exactly one call site (`freeModuleObject`, from
/// `decrRefCount`), and only from three places above it: `dbGenericDelete` and `dbOverwrite`,
/// both of which fire `unlink` first, and `emptyDbStructure`, where a flush retires whole
/// indexes at once. So `unlink` is the sole owner of index retirement and this callback has
/// nothing left to do.
///
/// It used to call `remove_series_from_index` here as well, which was not merely redundant:
///
///   * on every `DEL`/`UNLINK` it took the index write lock to remove an id that `unlink` had
///     removed moments earlier, logging "Tried to remove non-existing series id" each time --
///     one spurious warning per deleted series, reproduced at 8 for 8 deletes; and
///   * on a `FLUSHALL ASYNC` it did the same per key. `IS_FLUSHING` does not cover that: the
///     flush-end event fires as soon as `emptyData` returns, while the bio thread is still
///     draining the queue, so most of those frees see the flag already cleared and go on to
///     search an index that has just been emptied wholesale.
///
/// That second case is the reason this matters more now than it did. `free_effort` routinely
/// puts this callback on a lazyfree thread, so the redundant write lock would be taken from a
/// background thread, contending with main-thread queries for no result.
#[allow(unused)]
unsafe extern "C" fn free(value: *mut c_void) {
    let sm = value.cast::<TimeSeries>();
    drop(unsafe { Box::from_raw(sm) });
}

#[allow(non_snake_case, unused)]
unsafe extern "C" fn copy(
    from_key: *mut RedisModuleString,
    to_key: *mut RedisModuleString,
    value: *const c_void,
) -> *mut c_void {
    // NOTE: this callback runs on the main thread, which already holds the module GIL. It must
    // therefore NOT lock a thread-safe/detached context (that would deadlock) and must not invoke
    // commands. We only clone the value here and defer index maintenance to the `copy_to`
    // keyspace-notification handler, which runs with a valid context and the destination db
    // already selected.
    let old_series = unsafe { &*value.cast::<TimeSeries>() };
    let mut new_series = old_series.clone();
    // The destination is a brand-new series: assign a fresh id and drop rule/source linkage.
    // `_db` is intentionally left unset; the `copy_to` handler assigns it while indexing.
    new_series._db = None;
    new_series.id = next_timeseries_id();
    let mut len = 0usize;
    let to_ptr = raw::string_ptr_len(to_key, &mut len);
    new_series.key = if to_ptr.is_null() {
        Default::default()
    } else {
        unsafe { std::slice::from_raw_parts(to_ptr.cast::<u8>(), len) }.into()
    };
    new_series.src_series = None;
    new_series.rules.clear();
    Box::into_raw(Box::new(new_series)).cast::<c_void>()
}

/// Retire the series from the index. This is the *only* place that happens for a single key --
/// see `free` for why, and for the paths the server guarantees reach here first.
///
/// Registered as `unlink2` rather than `unlink` for the key context: the db and key name come
/// from the server, not from the series. The cached `series._db` goes stale on `SWAPDB` (the
/// indexes are swapped, the series are not touched), which sent the removal to the wrong db's
/// index and left a phantom entry behind; and removing by id alone, without the key, let
/// deleting a `RESTORE`d copy strip the original from the index.
unsafe extern "C" fn unlink2(ctx: *mut raw::RedisModuleKeyOptCtx, value: *const c_void) {
    if value.is_null() {
        return;
    }
    // In the middle of a flush the whole index is cleared at once by the flush handler.
    if is_flushing_in_process() {
        return;
    }
    let series = unsafe { &*value.cast::<TimeSeries>() };
    // Presence of both accessors is a load-time invariant (`check_required_module_apis`).
    // SAFETY: `ctx` is the live key context the server passes to this callback; the key name
    // it returns is owned by the server and valid for the duration of the call.
    let (db, key) = unsafe {
        let db = raw::RedisModule_GetDbIdFromOptCtx.unwrap()(ctx);
        let key = raw::RedisModule_GetKeyNameFromOptCtx.unwrap()(ctx);
        let mut len = 0usize;
        let ptr = raw::string_ptr_len(key.cast_mut(), &mut len);
        if ptr.is_null() {
            return;
        }
        (db, std::slice::from_raw_parts(ptr.cast::<u8>(), len))
    };
    let index = get_db_index(db);
    if !index.remove_timeseries_for_key(series, key) {
        log_debug(format!(
            "unlink: series id {} was not indexed under its key in db {db}",
            series.id
        ));
    }
}

unsafe extern "C" fn defrag(
    _ctx: *mut RedisModuleDefragCtx,
    _key: *mut RedisModuleString,
    value: *mut *mut c_void,
) -> c_int {
    if value.is_null() {
        return 0;
    }
    // Convert the pointer to a TimeSeries so we can operate on it.
    let series: &mut TimeSeries = unsafe { &mut *(*value).cast::<TimeSeries>() };
    if let Err(e) = defrag_series(series) {
        logging::log_warning(format!("TSDB: Error defragmenting series: {e:?}"));
    }
    // Always "done". A non-zero return asks the server to call us again with the cursor it
    // passed, and `defrag_series` is not incremental -- it compacts the whole series in one
    // call. Returning 1 on failure, as this did, would have spun `moduleLateDefrag` on a series
    // that fails every time. That path was unreachable while `free_effort` was unregistered
    // (effort 1 always defragged inline); registering it makes a large series take it.
    0
}

/// # Safety
/// Raw handler for the Timeseries digest callback.
unsafe extern "C" fn series_digest(md: *mut RedisModuleDigest, value: *mut c_void) {
    let mut digest = Digest::new(md);
    let val = unsafe { &*(value.cast::<TimeSeries>()) };
    val.debug_digest(&mut digest);
    digest.end_sequence();
}

unsafe extern "C" fn aof_rewrite(
    aof: *mut RedisModuleIO,
    key: *mut RedisModuleString,
    value: *mut c_void,
) {
    // IMPORTANT: this callback may run inside a forked snapshot child (both for ordinary AOF
    // rewrites and for atomic slot migration). In the child the module GIL mutex is inherited in a
    // locked state, so we must NOT lock a context or invoke commands (e.g. `DUMP`). Instead we
    // serialize the value directly through the type's own `rdb_save` callback, which needs no lock,
    // and emit `TS._RESTORE key <payload> <encoding-version>` — reconstructed by `ts_restore_cmd`
    // on replay.
    //
    // `raw_type` is a `RefCell`, borrowed here without the GIL. That's sound only because AOF
    // rewrites and slot migrations still fork, even on a server running forkless saves (Valkey
    // 9.2): a fork child has one thread. If either ever runs on a background thread, this borrow
    // races the main thread's (`ts_restore_cmd`) and needs a `Sync` home.
    let raw_type = *VK_TIME_SERIES_TYPE.raw_type.borrow();
    let payload = unsafe {
        raw::RedisModule_SaveDataTypeToString.unwrap()(std::ptr::null_mut(), value, raw_type)
    };
    if payload.is_null() {
        log_io_error(
            aof,
            ValkeyLogLevel::Warning,
            "Failed to serialize series for AOF rewrite",
        );
        return;
    }

    let restore_cmd = CString::new("TS._RESTORE").unwrap();
    // Two RedisModuleString arguments and the payload's encoding version.
    let format_str = CString::new("ssl").unwrap();
    unsafe {
        raw::RedisModule_EmitAOF.unwrap()(
            aof,
            restore_cmd.as_ptr(),
            format_str.as_ptr(),
            key,
            payload,
            TIMESERIES_TYPE_ENCODING_VERSION as std::ffi::c_longlong,
        );
        // We passed a NULL context to SaveDataTypeToString, so the string is not auto-managed;
        // release the reference we own.
        raw::RedisModule_FreeString.unwrap()(std::ptr::null_mut(), payload);
    }
}
