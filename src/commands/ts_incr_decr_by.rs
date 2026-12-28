use crate::commands::CommandArgToken;
use crate::commands::command_parser::{parse_timestamp, parse_value_arg};
use crate::commands::ts_create::{parse_series_options, series_option_keywords};
use crate::common::block_on_keys::signal_timeseries_ready;
use crate::common::context::notify_keyspace_event;
use crate::common::{Sample, Timestamp};
use crate::error_consts;
use crate::series::{
    SampleAddResult, TimeSeries, create_and_store_series, prepare_compaction_writes,
    try_get_timeseries_mut,
};
use valkey_module::{Context, ValkeyError, ValkeyResult, ValkeyString, ValkeyValue};

acl_categories!(TS_INCRBY, "ts.incrby", "write timeseries");
#[valkey_module_macros::command({
    name: "ts.incrby",
    flags: [Write, DenyOOM],
    summary: "Increase the value of the last sample, creating the series if needed.",
    complexity: "O(1)",
    since: "1.0.0",
    arity: -3,
    key_spec: [{
        flags: [ReadWrite, Access, Update],
        begin_search: Index({ index: 1 }),
        find_keys: Range({ last_key: 0, steps: 1, limit: 0 })
    }]
})]
pub fn ts_incrby_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    incr_decr(ctx, args, true)
}

acl_categories!(TS_DECRBY, "ts.decrby", "write timeseries");
#[valkey_module_macros::command({
    name: "ts.decrby",
    flags: [Write, DenyOOM],
    summary: "Decrease the value of the last sample, creating the series if needed.",
    complexity: "O(1)",
    since: "1.0.0",
    arity: -3,
    key_spec: [{
        flags: [ReadWrite, Access, Update],
        begin_search: Index({ index: 1 }),
        find_keys: Range({ last_key: 0, steps: 1, limit: 0 })
    }]
})]
pub fn ts_decrby_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    incr_decr(ctx, args, false)
}

fn incr_decr(ctx: &Context, args: Vec<ValkeyString>, is_increment: bool) -> ValkeyResult {
    if args.len() < 3 {
        return Err(ValkeyError::WrongArity);
    }

    let mut args = args;
    // RTS reports every unusable increment operand — unparseable, empty, NaN —
    // with one message, distinct from TS.ADD's "invalid value". NaN is refused here, before a
    // missing key is created: refusing it later left an empty series (and its replicated
    // TS.CREATE) behind.
    let delta = parse_value_arg(&args[2])
        .ok()
        .filter(|delta| !delta.is_nan())
        .ok_or(ValkeyError::Str(error_consts::INVALID_INCREMENT_VALUE))?;
    let timestamp = handle_parse_timestamp(&mut args)?;

    // Captured for replication before the create path consumes `args`. `TIMESTAMP` has
    // already been stripped above, so `create_options` holds only the caller's auto-creation
    // arguments (RETENTION, LABELS, CHUNK_SIZE, ...), re-emitted verbatim after the propagated
    // TS.INCRBY/TS.DECRBY. A replica does not need them to build the series: an auto-create is
    // replicated first as a resolved TS.CREATE.
    let key_name = args[1].clone();
    let delta_arg = args[2].clone();
    let create_options = args[3..].to_vec();

    // No module-side ACL check: the key spec covers the key (see TS.ADD). It declares `Access` as
    // well as `Update`, as the server's own INCRBY does: the new value depends on the stored one.
    let outcome = if let Some(mut series) = try_get_timeseries_mut(ctx, &key_name, None)? {
        prepare_compaction_writes(ctx, [&key_name], [&mut *series])?;
        handle_update(ctx, &mut series, &key_name, timestamp, delta, is_increment)?
    } else {
        create_series_and_update(ctx, args, timestamp, delta, is_increment)?
    };

    if outcome.replicate {
        replicate_and_notify(
            ctx,
            &key_name,
            &delta_arg,
            &create_options,
            is_increment,
            outcome.timestamp,
        );
    }

    Ok(ValkeyValue::Integer(outcome.timestamp))
}

/// What a successful increment settled on: the sample timestamp to report to the
/// caller, and whether the series actually changed and so must be propagated.
struct IncrOutcome {
    timestamp: Timestamp,
    replicate: bool,
}

fn create_series_and_update(
    ctx: &Context,
    mut args: Vec<ValkeyString>,
    timestamp: Option<Timestamp>,
    delta: f64,
    is_increment: bool,
) -> ValkeyResult<IncrOutcome> {
    let key_name = args.remove(1);
    const INVALID_ARGS: &[CommandArgToken] = &[CommandArgToken::OnDuplicate];

    let options = parse_series_options(args, 2, INVALID_ARGS)?;
    // Auto-create: no ts.create event (RTS parity). The create helper replicates the new series
    // as a resolved `TS.CREATE` (never this command, whose second propagation would double the
    // increment on replicas); this command then replicates itself.
    let mut series = create_and_store_series(ctx, &key_name, options, false, true)?;

    handle_update(ctx, &mut series, &key_name, timestamp, delta, is_increment)
}

/// Index of the first creation option: `TS.INCRBY key delta [options]`.
const FIRST_OPTION_INDEX: usize = 3;

/// Strip the `TIMESTAMP <ts>` option from `args` and parse it.
///
/// `TIMESTAMP` is only an option in the option region — after `key delta` and before
/// the variadic `LABELS` list, which runs to the end. Scanning the whole vector took a
/// key named `timestamp` for the option (removing the key and delta, then indexing past
/// the end: a panic, which aborts the server) and a `timestamp` label for the option
/// too. The first occurrence wins, and its operand is the next argument even when that
/// is `LABELS` (the reference then rejects it as an invalid timestamp). Option keywords
/// are found by walking option boundaries, so another option's operand spelled
/// `timestamp` or `labels` (`METRIC labels`) is not taken for a keyword.
fn handle_parse_timestamp(args: &mut Vec<ValkeyString>) -> ValkeyResult<Option<Timestamp>> {
    let timestamp_index = series_option_keywords(args, FIRST_OPTION_INDEX)
        .take_while(|&(_, token)| token != CommandArgToken::Labels)
        .find(|&(_, token)| token == CommandArgToken::Timestamp)
        .map(|(index, _)| index);
    if let Some(index) = timestamp_index {
        return if index < args.len() - 1 {
            args.remove(index);
            let timestamp_str = args.remove(index).to_string_lossy();
            let value = parse_timestamp(&timestamp_str)?;
            Ok(Some(value))
        } else {
            Err(ValkeyError::Str("TSDB: missing timestamp value"))
        };
    }
    Ok(None)
}

fn handle_update(
    ctx: &Context,
    series: &mut TimeSeries,
    key_name: &ValkeyString,
    timestamp: Option<Timestamp>,
    delta: f64,
    is_increment: bool,
) -> ValkeyResult<IncrOutcome> {
    let delta = if !is_increment { -delta } else { delta };

    // Captured before the write: an increment at exactly the last timestamp updates the
    // existing sample in place, which compaction must treat as an upsert rather than a
    // fresh append (see `run_compaction_for_increment`).
    let prev_last_ts = series.last_sample.map(|s| s.timestamp);
    let result = series.increment_sample_value(timestamp, delta)?;
    match result {
        SampleAddResult::Ok(added) => {
            // An increment is a write like any other and must drive the series'
            // compaction rules; without this a counter maintained by
            // TS.INCRBY/TS.DECRBY never reaches its downstream series.
            run_compaction_for_increment(ctx, series, key_name, added, prev_last_ts);
            // An increment at the last timestamp updates in place and adds nothing readable, so
            // only an append wakes blocked `TS.READ` readers. Not a `total_samples` comparison:
            // the retention trim that follows an append can drop more than it added.
            if prev_last_ts.is_none_or(|last| added.timestamp > last) {
                signal_timeseries_ready(ctx, key_name);
            }
            Ok(IncrOutcome {
                timestamp: added.timestamp,
                replicate: true,
            })
        }
        SampleAddResult::Ignored(_ts) => Ok(IncrOutcome {
            timestamp: series.last_timestamp(),
            replicate: false,
        }),
        SampleAddResult::Duplicate => Err(ValkeyError::Str(error_consts::DUPLICATE_SAMPLE_BLOCKED)),
        SampleAddResult::Error(err) => Err(ValkeyError::Str(err)),
        _ => {
            unreachable!("BUG: invalid return value from TimeSeries::add() in TS.INCRBY/TS.DECRBY")
        }
    }
}

/// Drive the series' compaction rules after a successful increment.
///
/// `TS.INCRBY key <d> TIMESTAMP <last_ts>` updates the existing sample in place; `prev_last_ts`
/// makes that a back-fill, so the bucket is recalculated from the source rather than the new
/// value streamed in as an additional sample (`TS.ADD k 0 0` then `TS.INCRBY k 1 TIMESTAMP 0`
/// must give an `avg` rollup of 1, not 0.5).
///
/// A failure is logged, not returned: the increment is already stored, and an error would
/// skip replication, leaving the replica without it (see TS.ADD).
fn run_compaction_for_increment(
    ctx: &Context,
    series: &mut TimeSeries,
    key_name: &ValkeyString,
    added: Sample,
    prev_last_ts: Option<Timestamp>,
) {
    if series.rules.is_empty() {
        return;
    }
    if let Err(err) = series.compact_sample(ctx, added, prev_last_ts) {
        ctx.log_warning(&format!(
            "TSDB: error running compaction for key '{key_name}': {err}"
        ));
    }
}

/// Propagate the increment with the timestamp the primary actually used.
///
/// Verbatim replication is wrong here: without an explicit `TIMESTAMP`, a replica (or an
/// AOF reload) re-derives "now" and lands the increment on a different timestamp than the
/// primary. That diverges the sample set outright, and then diverges retention trimming
/// and compaction-bucket assignment on top of it. Sending the resolved timestamp makes the
/// write deterministic. The caller's auto-creation options ride along verbatim, but the series
/// itself reaches a replica through the resolved `TS.CREATE` the create path propagated first.
fn replicate_and_notify(
    ctx: &Context,
    key_name: &ValkeyString,
    delta_arg: &ValkeyString,
    create_options: &[ValkeyString],
    is_increment: bool,
    ts: Timestamp,
) {
    let (command, event) = if is_increment {
        ("TS.INCRBY", c"ts.incrby")
    } else {
        ("TS.DECRBY", c"ts.decrby")
    };

    let timestamp_token = ctx.create_string("TIMESTAMP");
    let timestamp_arg = ctx.create_string(ts.to_string().as_bytes());
    let mut replication_args = vec![key_name, delta_arg, &timestamp_token, &timestamp_arg];
    replication_args.extend(create_options.iter());

    ctx.replicate(command, &*replication_args);
    notify_keyspace_event(ctx, event, key_name);
}
