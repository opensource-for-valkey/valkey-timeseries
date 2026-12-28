//! Internal command emitted by the module's `aof_rewrite` callback.
//!
//! During an atomic slot migration (ASM), the source node snapshots each owned slot in a forked
//! child process using the module type's `aof_rewrite` callback. That callback cannot lock the
//! module GIL or invoke normal commands (e.g. `DUMP`) — doing so deadlocks the child, which has
//! inherited the GIL mutex in a locked state. Instead, `aof_rewrite` serializes the value directly
//! via the type's `rdb_save` callback (`RedisModule_SaveDataTypeToString`) and emits this command,
//! carrying the key and the serialized blob.
//!
//! On the destination node the emitted command stream is replayed like a replication feed, so this
//! handler reconstructs the `TimeSeries` via `rdb_load` (`RedisModule_LoadDataTypeFromString`),
//! stores it under the key, and indexes it. Indexing is deferred while a slot import is in progress
//! (see [`crate::series::index::server_events`]) so that "phantom" keys are not visible to queries
//! until the import completes.
//!
//! The same command is emitted during ordinary AOF rewrites when the AOF is written in command
//! format (i.e. without the RDB preamble), so this path is also exercised on plain AOF load.

use crate::common::context::{get_current_db, is_real_user_client};
use crate::config::is_debug_mode_enabled;
use crate::series::index::index_series_by_key;
use crate::series::series_data_type::{
    VK_TIME_SERIES_TYPE, load_from_string, parse_payload_version,
};
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

/// `TS._RESTORE key <serialized-payload> <encoding-version>`
///
/// The payload carries no encoding version of its own, so the emitter names it: a node reading
/// a payload from a newer or older node (slot migration, AOF replay) parses it by the layout it
/// was written with, or refuses a version it does not support instead of misreading it.
///
/// Internal-only: fed by `aof_rewrite`/AOF replay, never meant to be invoked by a regular
/// client. `is_real_user_client` rejects any caller that isn't the AOF-replay sentinel or a
/// replicated (master-link) command, mirroring the same guard used for `is_acl_enforced`. The
/// payload carries no DUMP footer, but that footer is only a version and a checksum anyone can
/// recompute, not a validation step: `RESTORE` reaches the same loader with a forged payload,
/// and the loader's own checks are all that stand between either command and a crafted
/// `TimeSeries`. The guard keeps an internal command internal; `RESTORE` has its own ACL.
///
/// The direct-client guard is waived when `ts.debug-mode` is enabled, the same escape hatch
/// `TS._DEBUG` uses to expose module internals to integration tests. This lets tests drive
/// malformed/truncated/corrupt payloads straight at the handler instead of having to fabricate
/// an AOF or a replication stream to reach it.
pub fn ts_restore_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if is_real_user_client(ctx) && !is_debug_mode_enabled() {
        return Err(ValkeyError::Str(
            "ERR TS._RESTORE is an internal command and cannot be invoked directly",
        ));
    }
    if args.len() != 4 {
        return Err(ValkeyError::WrongArity);
    }
    let enc_ver = parse_payload_version(&args[3]).ok_or(ValkeyError::Str(
        "TSDB: unsupported TS._RESTORE payload encoding version",
    ))?;
    let key = &args[1];
    let payload = &args[2];

    // This mirrors `RESTORE` but reads the buffer produced by `RedisModule_SaveDataTypeToString`
    // (no version/CRC footer).
    let mut series = load_from_string(payload, enc_ver)
        .ok_or(ValkeyError::Str("TSDB: failed to deserialize series"))?;

    let db = get_current_db(ctx);
    series._db = Some(db);
    series.key = key.as_slice().into();

    let writable_key = ctx.open_key_writable(key)?;
    if !writable_key.is_empty() {
        // A value already exists for this key; treat the restore as authoritative and replace it.
        writable_key.delete()?;
    }
    writable_key.set_value(&VK_TIME_SERIES_TYPE, series)?;

    // Module commands are never propagated implicitly. Without this, a slot import (which the
    // server feeds to replicas itself) left the imported series out of this node's AOF, so a
    // restart lost them; the same went for a replica's AOF. Propagation is off while loading,
    // so AOF replay of this command does not re-append it.
    ctx.replicate_verbatim();

    // During a slot import the index hides this series until the import completes.
    index_series_by_key(ctx, key.as_slice());

    Ok(ValkeyValue::SimpleStringStatic("OK"))
}
