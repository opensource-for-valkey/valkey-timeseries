//! Internal command that points a compaction partner at a renamed series, used while a forkless
//! save runs (Valkey 9.2+; see `series::compaction::links::defer_relinks`).
//!
//! RENAME relinks the partners of a series with rules from its keyspace event, which declares
//! none of them. During a forkless save the module instead calls this command for each partner,
//! through `ValkeyModule_Call`, so that the partner is a declared key: the server saves it first
//! (or replies `-INUSE` and the module retries), and a full sync forwards the relink to a
//! replica that already has the partner.

use crate::series::{relink_partner, try_get_timeseries_mut};
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

/// `TS._RELINK partner oldKey newKey`
///
/// Points `partner`'s links to `oldKey` at `newKey`. Replicated only when it changed something:
/// a replica relinks from its own rename event, so it usually finds nothing to do here. Does
/// nothing to a missing key or another type.
pub fn ts_relink_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    let [_, partner, old_key, new_key] = args.as_slice() else {
        return Err(ValkeyError::WrongArity);
    };
    let changed = match try_get_timeseries_mut(ctx, partner, None) {
        Ok(Some(mut series)) => relink_partner(&mut series, old_key.as_slice(), new_key.as_slice()),
        _ => false,
    };
    if changed {
        ctx.replicate_verbatim();
    }
    Ok(ValkeyValue::SimpleStringStatic("OK"))
}
