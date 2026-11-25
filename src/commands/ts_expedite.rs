//! Internal command the module calls on itself during a forkless save (Valkey 9.2+).
//!
//! A forkless save captures each key on a background thread while commands run, and makes a
//! write wait for any key the write *declares* that the save hasn't captured yet. Compaction
//! destinations and TS.MDEL matches are written without being declared, so a command calls this
//! one through `ValkeyModule_Call` first, naming every key it may write. The server's `call()`
//! then queues the ones not yet captured and returns `-INUSE` until they are. See
//! [`crate::common::forkless::expedite_undeclared_writes`].

use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

/// `TS._EXPEDITE key [key ...]`
///
/// Registered with the `write` flag and every argument as a key, which is all the server needs.
/// Writes nothing and replicates nothing, so calling it from a client is harmless.
pub fn ts_expedite_cmd(_ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() < 2 {
        return Err(ValkeyError::WrongArity);
    }
    Ok(ValkeyValue::SimpleStringStatic("OK"))
}
