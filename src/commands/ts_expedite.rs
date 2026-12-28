//! Internal command the module calls on itself during a forkless save (Valkey 9.2+).
//!
//! A forkless save captures each key on a background thread while commands run, and makes a
//! write wait for any key the write *declares* that the save hasn't captured yet. Compaction
//! destinations and TS.MDEL matches are written without being declared, so a command calls this
//! one through `ValkeyModule_Call` first, naming every key it may write. The server's `call()`
//! then queues the ones not yet captured and returns `-INUSE` until they are. See
//! [`crate::common::forkless::expedite_undeclared_writes`].

use crate::common::context::{is_module_internal_call, is_real_user_client};
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

/// `TS._EXPEDITE key [key ...]`
///
/// Registered with the `write` flag and every argument as a key, which is all the server needs.
/// Writes nothing and replicates nothing.
///
/// Internal-only, like `TS._RELINK`: accepted only from the module's own call, and refused to
/// clients, scripts and `MULTI`, so it is never something a client can come to rely on. The
/// refusal can't undo the server's own handling of the declared keys, which runs before the
/// handler: a client's call still waits for the save to capture them. That changes no data.
pub fn ts_expedite_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if is_real_user_client(ctx) && !is_module_internal_call() {
        return Err(ValkeyError::Str(
            "ERR TS._EXPEDITE is an internal command and cannot be invoked directly",
        ));
    }
    if args.len() < 2 {
        return Err(ValkeyError::WrongArity);
    }
    Ok(ValkeyValue::SimpleStringStatic("OK"))
}
