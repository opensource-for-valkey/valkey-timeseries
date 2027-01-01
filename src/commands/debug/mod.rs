//! `TS._DEBUG`: internal, undocumented-API introspection, gated on `debug-mode`.
//!
//! [`ts_debug`] holds the entry point and dispatcher; each larger subcommand has its own module.
//! `METRICS`, `STRINGPOOLSTATS` and `INDEXMEMORY` report this node unless given `CLUSTER`, which
//! fans them out across the cluster; their fanout commands live here too, each declared with
//! `fanout_operation!` like the rest.

mod configs;
mod index_memory;
mod index_memory_fanout_command;
mod metrics;
mod metrics_fanout_command;
mod string_pool_stats;
mod string_pool_stats_fanout_command;
mod target;
mod try_alloc;
mod ts_debug;

use crate::config::is_debug_mode_enabled;
use crate::error_consts;
use valkey_module::{ValkeyError, ValkeyResult};

pub use ts_debug::ts_debug_cmd;

/// Gates debug commands and fanout responders on this node's debug-mode setting.
fn ensure_debug_enabled() -> ValkeyResult<()> {
    if !is_debug_mode_enabled() {
        return Err(ValkeyError::Str(error_consts::DEBUG_MODE_DISABLED));
    }
    Ok(())
}
