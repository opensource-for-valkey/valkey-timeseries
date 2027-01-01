use super::configs::list_configs_cmd;
use super::ensure_debug_enabled;
use super::index_memory::index_memory;
use super::metrics::metrics_cmd;
use super::string_pool_stats::string_pool_stats;
use super::try_alloc::try_alloc;
use crate::commands::CommandArgIterator;
use crate::commands::analysis_runner::panic_next_analysis_job;
use crate::commands::command_parser::parse_query_index_command_args;
use crate::common::context::get_current_db;
use crate::common::replies::*;
use crate::fanout::{
    ClusterMapRefresh, FANOUT_SHARE_DELAY_MS, MAX_FANOUT_SHARE_DELAY_MS, inflight_requests,
    is_clustered, peer_request_count, peer_requests, refresh_cluster_map,
};
use crate::series::index::{key_sharing_counts, series_keys_by_selectors, series_shares_key};
use crate::series::try_get_timeseries;
use std::sync::atomic::Ordering;
use valkey_module::{
    AclPermissions, Context, NextArg, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue,
};

/// Lists this node's fanout RPCs that still have remote shares outstanding, oldest first: one
/// map per request with `id` (a string: ids span the full `u64` range),
/// `command`, `db` (the database it was issued in), `ageMs`, `remoteTargets` and `outstanding`.
///
/// TS._DEBUG INFLIGHT
///
/// Node-local: a request is in flight only on the node coordinating it. A fanout whose only
/// target is this node has no RPC and never appears, and a request leaves the list as soon as
/// its timer fires.
fn inflight(ctx: &Context, args: &mut CommandArgIterator) -> ValkeyResult<()> {
    args.done()?;
    let requests = inflight_requests();
    reply_with_array(ctx, requests.len());
    for request in &requests {
        reply_with_map(ctx, 6);
        reply_with_str(ctx, "id");
        reply_with_bulk_string(ctx, &request.id.to_string());
        reply_with_str(ctx, "command");
        reply_with_str(ctx, request.command);
        reply_with_str(ctx, "db");
        reply_with_integer(ctx, request.db.into());
        reply_with_str(ctx, "ageMs");
        reply_with_integer(ctx, request.age.as_millis().min(i64::MAX as u128) as i64);
        reply_with_str(ctx, "remoteTargets");
        reply_with_usize(ctx, request.remote_targets);
        reply_with_str(ctx, "outstanding");
        reply_with_integer(ctx, request.outstanding.min(i64::MAX as u64) as i64);
    }
    Ok(())
}

/// The fanout requests from peers that this node is serving, queued or running, writes
/// included: their number, or with `VERBOSE` one map per request, oldest first, with `sender`,
/// `id` (a string: ids span the full `u64` range), `command`, `db` (the database the requester
/// issued it in), `ageMs`, `state` (`queued` or `running`), `cancellable` and `cancelled`.
///
/// TS._DEBUG PEER_REQUESTS [VERBOSE]
///
/// Node-local, and refused outside cluster mode. A request leaves as soon as it has been
/// answered or dropped. The serving-side counterpart of `INFLIGHT`.
fn peer_requests_cmd(ctx: &Context, args: &mut CommandArgIterator) -> ValkeyResult<()> {
    let mut verbose = false;
    if let Some(arg) = args.peek() {
        if !arg.eq_ignore_ascii_case(b"verbose") {
            return Err(ValkeyError::Str(
                "Syntax error: unexpected argument, expected VERBOSE",
            ));
        }
        verbose = true;
        args.next();
    }
    args.done()?;
    if !is_clustered(ctx) {
        return Err(ValkeyError::Str(
            "TSDB: PEER_REQUESTS requires cluster mode",
        ));
    }
    if !verbose {
        reply_with_usize(ctx, peer_request_count());
        return Ok(());
    }
    let requests = peer_requests();
    reply_with_array(ctx, requests.len());
    for request in &requests {
        reply_with_map(ctx, 8);
        reply_with_str(ctx, "sender");
        reply_with_bulk_string(ctx, request.sender.as_str());
        reply_with_str(ctx, "id");
        reply_with_bulk_string(ctx, &request.id.to_string());
        reply_with_str(ctx, "command");
        reply_with_str(ctx, request.command);
        reply_with_str(ctx, "db");
        reply_with_integer(ctx, request.db.into());
        reply_with_str(ctx, "ageMs");
        reply_with_integer(ctx, request.age.as_millis().min(i64::MAX as u128) as i64);
        reply_with_str(ctx, "state");
        reply_with_str(ctx, if request.running { "running" } else { "queued" });
        reply_with_str(ctx, "cancellable");
        reply_with_bool(ctx, request.cancellable);
        reply_with_str(ctx, "cancelled");
        reply_with_bool(ctx, request.cancelled);
    }
    Ok(())
}

/// Rebuilds this node's cluster map from `CLUSTER NODES` now, instead of waiting for it to expire
/// or be marked stale, and reports the map it ends up with: a map with `outcome` (`changed` when a
/// new map was published, `unchanged` when the topology matched and only its expiry was
/// extended, `superseded` when a concurrent refresh had already published or confirmed a newer view), `consistent`, `shards` and `fingerprint` (a string: it spans the full `u64` range).
///
/// TS._DEBUG REFRESH_CLUSTERMAP
///
/// Node-local, and refused outside cluster mode. A failed rebuild keeps the previous map and
/// errors.
fn refresh_clustermap(ctx: &Context, args: &mut CommandArgIterator) -> ValkeyResult<()> {
    args.done()?;
    if !is_clustered(ctx) {
        return Err(ValkeyError::Str(
            "TSDB: REFRESH_CLUSTERMAP requires cluster mode",
        ));
    }
    // Every reply field comes from the snapshot the refresh itself published or kept: reloading
    // the global map here could pair this outcome with a map a concurrent refresh swapped in.
    let (outcome, map) = match refresh_cluster_map(ctx) {
        ClusterMapRefresh::Changed(map) => ("changed", map),
        ClusterMapRefresh::Unchanged(map) => ("unchanged", map),
        ClusterMapRefresh::Superseded(map) => ("superseded", map),
        ClusterMapRefresh::Failed => {
            return Err(ValkeyError::Str(
                "TSDB: failed to rebuild the cluster map; the previous map is kept",
            ));
        }
    };
    reply_with_map(ctx, 4);
    reply_with_str(ctx, "outcome");
    reply_with_str(ctx, outcome);
    reply_with_str(ctx, "consistent");
    reply_with_bool(ctx, map.is_consistent);
    reply_with_str(ctx, "shards");
    reply_with_usize(ctx, map.all_shards().len());
    reply_with_str(ctx, "fingerprint");
    reply_with_bulk_string(ctx, &map.cluster_slots_fingerprint().to_string());
    Ok(())
}

/// Runs a query against this node's *local* index only, bypassing the cluster fanout that
/// `TS.QUERYINDEX` performs. This is primarily used by tests to assert per-node index state (for
/// example, that a source node's index was cleared after an atomic slot migration, which a
/// fanned-out `TS.QUERYINDEX` cannot observe because peers may still hold the keys).
///
/// TS._DEBUG QUERYINDEX <filter> [<filter> ...]
fn local_query_index(ctx: &Context, args: &mut CommandArgIterator) -> ValkeyResult<()> {
    // HASHTAG and LOCAL are accepted by the shared parser but meaningless here: this path
    // never fans out, so they are discarded.
    let (options, _tags, _local) = parse_query_index_command_args(args)?;
    let mut keys = series_keys_by_selectors(ctx, &options.matchers, options.date_range)?;
    keys.sort_unstable();

    reply_with_array(ctx, keys.len());
    for key in keys.iter() {
        reply_with_slice(ctx, key);
    }
    Ok(())
}

/// Reports whether series and the index share their key allocations in the selected db. With a
/// key: `1` when that series and its directory entry hold the very same allocation
/// (`Arc::ptr_eq`), `0` when each holds its own, null when the key does not exist, and a
/// `WRONGTYPE` error when it holds something other than a series. Without: `[indexed, shared]`,
/// the directory's entry count and how many of them have a second owner.
///
/// The form without a key walks the whole directory on the calling thread, about 17 ns an entry
/// (2 ms for 129k series), taking the postings lock a batch at a time: a test and inspection
/// hook, like `QUERYINDEX`. Under concurrent writes it is a count, not a snapshot.
///
/// `TS._DEBUG` names no keys in its key spec, so the server checks none for it: the key form
/// checks read access itself, before the lookup, and refuses a key the caller may not read the
/// same way whether it exists, is a series, or neither.
///
/// TS._DEBUG KEYSHARING [key]
fn key_sharing(ctx: &Context, args: &mut CommandArgIterator) -> ValkeyResult<()> {
    let key = args.next();
    args.done()?;
    let db = get_current_db(ctx);
    let Some(key) = key else {
        let (indexed, shared) = key_sharing_counts(db);
        reply_with_array(ctx, 2);
        reply_with_usize(ctx, indexed);
        reply_with_usize(ctx, shared);
        return Ok(());
    };
    match try_get_timeseries(ctx, &key, Some(AclPermissions::ACCESS))? {
        Some(series) => reply_with_integer(ctx, series_shares_key(db, &series).into()),
        None => reply_with_null(ctx),
    };
    Ok(())
}

/// Makes every peer share this node serves from now on sleep `ms` on its worker, off the GIL,
/// before it runs; `0` turns the delay off. A test hook: it stands in for a slow but healthy peer,
/// which keeps answering liveness probes meanwhile. At most `MAX_FANOUT_SHARE_DELAY_MS`; a
/// sleeping share wakes early when it is cancelled, runs out of time, or the delay is lowered.
/// Turning debug mode off ends the delay too, without changing the stored value.
///
/// TS._DEBUG FANOUT_SHARE_DELAY <ms>
fn fanout_share_delay(ctx: &Context, args: &mut CommandArgIterator) -> ValkeyResult<()> {
    let ms = args.next_u64()?;
    args.done()?;
    if ms > MAX_FANOUT_SHARE_DELAY_MS {
        return Err(ValkeyError::String(format!(
            "TSDB: FANOUT_SHARE_DELAY must be at most {MAX_FANOUT_SHARE_DELAY_MS} ms"
        )));
    }
    FANOUT_SHARE_DELAY_MS.store(ms, Ordering::Relaxed);
    reply_with_str(ctx, "OK");
    Ok(())
}

/// Displays help text for the TS._DEBUG command.
fn help_cmd(ctx: &Context, args: &mut CommandArgIterator) -> ValkeyResult<()> {
    args.done()?;

    const HELP_TEXT: &[(&str, &str)] = &[
        (
            "TS._DEBUG METRICS [section ...] [VERBOSE] [LOCAL|PRIMARY|CLUSTER|HASHTAG <tags>]",
            "Show this node's module metrics, optionally for the named sections only (VERBOSE adds kind and description); CLUSTER sums counters and histograms over every node and lists gauges per node (PRIMARY over shard primaries; HASHTAG over the primaries of the shards owning those tags)",
        ),
        (
            "TS._DEBUG METRICS RESET [LOCAL|PRIMARY|CLUSTER|HASHTAG <tags>]",
            "Start this node's metric counters and histograms over (gauges are left alone), or every node's with CLUSTER (PRIMARY: shard primaries; HASHTAG: the primaries of the shards owning those tags)",
        ),
        (
            "TS._DEBUG INFLIGHT",
            "List this node's fanout requests with remote shares outstanding, oldest first",
        ),
        (
            "TS._DEBUG STRINGPOOLSTATS [TOPK] [LOCAL|PRIMARY|CLUSTER|HASHTAG <tags>]",
            "Show this node's String Interner Stats (CLUSTER or PRIMARY sums them over shard primaries; HASHTAG over the primaries of the shards owning those tags)",
        ),
        (
            "TS._DEBUG INDEXMEMORY [ALLDBS] [LOCAL|PRIMARY|CLUSTER|HASHTAG <tags>]",
            "Show this node's label index heap usage for the selected db, or every db with ALLDBS (CLUSTER sums it over one node per shard, replicas preferred; PRIMARY over shard primaries; HASHTAG over the primaries of the shards owning those tags)",
        ),
        (
            "TS._DEBUG PEER_REQUESTS [VERBOSE]",
            "Show how many fanout requests from peers this node is serving, queued or running, writes included; VERBOSE lists them, oldest first (cluster mode only)",
        ),
        (
            "TS._DEBUG REFRESH_CLUSTERMAP",
            "Rebuild this node's cluster map from CLUSTER NODES now and report the result (cluster mode only)",
        ),
        (
            "TS._DEBUG FANOUT_SHARE_DELAY <ms>",
            "Make every peer share this node serves sleep <ms> (at most 60000) off the GIL before running; 0 turns it off (tests slow shards)",
        ),
        (
            "TS._DEBUG QUERYINDEX <filter> [<filter> ...]",
            "Query this node's local index only (no cluster fanout)",
        ),
        (
            "TS._DEBUG KEYSHARING [key]",
            "Whether a series and its index entry share one key allocation (1/0), or [indexed, shared] for the selected db",
        ),
        (
            "TS._DEBUG LIST_CONFIGS [VERBOSE]",
            "List config names (default) or VERBOSE details",
        ),
        (
            "TS._DEBUG PANIC_NEXT_ANALYSIS_JOB",
            "Make the next job on the analysis lane panic (tests the error reply)",
        ),
        (
            "TS._DEBUG FAIL_NEXT_COMPACTION",
            "Make the next compaction rule application fail (tests dirty-rule recovery)",
        ),
        (
            "TS._DEBUG TRY_ALLOC <bytes> [ALIGN <n>] [ZEROED]",
            "Ask the module's allocator for <bytes> and free them, or report that it refused (tests allocation failure)",
        ),
    ];

    reply_with_map(ctx, HELP_TEXT.len());
    for &(command, description) in HELP_TEXT {
        reply_with_bulk_string(ctx, command);
        reply_with_bulk_string(ctx, description);
    }

    Ok(())
}

/// Main entry point for TS._DEBUG command.
///
/// The whole command surface is gated on `debug-mode`, which is off by default: these
/// subcommands expose module internals that are not part of the supported API. The gate is
/// checked before the subcommand is parsed, so a disabled server reports that it is disabled
/// rather than complaining about the arguments.
///
/// Every subcommand writes its own reply, so success maps to `NoReply`: `Ok(())` would convert
/// to a Null reply and send it after the real one, desynchronizing the client.
pub fn ts_debug_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    ensure_debug_enabled()?;
    // skip the command name and parse the subcommand keyword
    let mut itr = args.into_iter().skip(1).peekable();

    let keyword = itr.next_str()?;

    let result = hashify::fnc_map_ignore_case!(keyword.as_bytes(),
        "METRICS" => metrics_cmd(ctx, &mut itr),
        "STRINGPOOLSTATS" => string_pool_stats(ctx, &mut itr),
        "INDEXMEMORY" => index_memory(ctx, &mut itr),
        "INFLIGHT" => inflight(ctx, &mut itr),
        "PEER_REQUESTS" => peer_requests_cmd(ctx, &mut itr),
        "QUERYINDEX" => local_query_index(ctx, &mut itr),
        "KEYSHARING" => key_sharing(ctx, &mut itr),
        "REFRESH_CLUSTERMAP" => refresh_clustermap(ctx, &mut itr),
        "FANOUT_SHARE_DELAY" => fanout_share_delay(ctx, &mut itr),
        "HELP" => help_cmd(ctx, &mut itr),
        "LIST_CONFIGS" => list_configs_cmd(ctx, &mut itr),
        "TRY_ALLOC" => try_alloc(ctx, &mut itr),
        "PANIC_NEXT_ANALYSIS_JOB" => {
            itr.done()?;
            panic_next_analysis_job();
            reply_with_str(ctx, "OK");
            Ok(())
        },
        "FAIL_NEXT_COMPACTION" => {
            itr.done()?;
            crate::series::fail_next_compaction();
            reply_with_str(ctx, "OK");
            Ok(())
        },
        _ => Err(ValkeyError::String(format!(
            "Unknown subcommand: {} try HELP subcommand",
            keyword
        ))),
    );

    result.map(|()| ValkeyValue::NoReply)
}
