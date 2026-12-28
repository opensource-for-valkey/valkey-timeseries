//! Internal command that brings a series' compaction links up to date after renames, used while a
//! forkless save runs (Valkey 9.2+; see `series::compaction::links::defer_relinks`).
//!
//! RENAME relinks the partners of a series with rules from its keyspace event, which declares
//! none of them. During a forkless save the module instead calls this command for each partner,
//! through `ValkeyModule_Call`, so that the partner is a declared key: the server saves it first
//! (or replies `-INUSE` and the module retries), and a full sync forwards the relink to a
//! replica that already has the partner.

use crate::common::context::{is_module_internal_call, is_real_user_client};
use crate::series::series_data_type::{load_from_string, parse_payload_version};
use crate::series::{
    is_key_in_use, load_replicated_links, settle_pending_relinks, try_get_timeseries_mut,
};
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

/// `TS._RELINK partner`, the module's own call: runs the relinks of `partner` that wait, and
/// replicates the links they leave.
///
/// `TS._RELINK partner links encodingVersion`, as replicated: gives `partner` those links. Most
/// receivers have them already, having relinked from their own rename events. Setting them again
/// is harmless, where repeating the renames would not be: a name may since have been reused.
///
/// Does nothing to a missing key or another type.
///
/// Internal-only: accepted from the module's own call, from the primary and from AOF replay,
/// and refused to anyone else, scripts and `MULTI` included. It declares only `partner`, so a
/// client allowed to write that one key could otherwise change its links to series it may not
/// touch (`TS.DELETERULE` declares both). Unlike `TS._RESTORE`, `ts.debug-mode` doesn't lift
/// this: no test needs to drive it directly.
pub fn ts_relink_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if is_real_user_client(ctx) && !is_module_internal_call() {
        return Err(ValkeyError::Str(
            "ERR TS._RELINK is an internal command and cannot be invoked directly",
        ));
    }
    match args.as_slice() {
        [_, partner] => {
            match try_get_timeseries_mut(ctx, partner, None) {
                Ok(Some(mut series)) => settle_pending_relinks(ctx, &mut series),
                // The server checks the declared key before this runs, so the save shouldn't
                // hold it. If it does, `OK` would have the module drop the relinks.
                Err(err) if is_key_in_use(&err) => return Err(err),
                Ok(None) | Err(_) => {}
            }
        }
        [_, partner, links, version] => {
            let links = parse_payload_version(version)
                .and_then(|version| load_from_string(links, version))
                .ok_or(ValkeyError::Str("TSDB: unreadable TS._RELINK payload"))?;
            if let Ok(Some(mut series)) = try_get_timeseries_mut(ctx, partner, None) {
                load_replicated_links(ctx, &mut series, links);
                ctx.replicate_verbatim();
            }
        }
        _ => return Err(ValkeyError::WrongArity),
    }
    Ok(ValkeyValue::SimpleStringStatic("OK"))
}
