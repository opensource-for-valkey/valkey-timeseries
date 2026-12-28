use crate::commands::ts_create::parse_series_options;
use crate::common::Sample;
use crate::common::replies::{reply_with_array, reply_with_integer};
use crate::series::{
    DuplicatePolicy, TimeSeries, bulk_insert_samples, create_and_store_series, parse_bulk_payload,
    prepare_compaction_writes, try_get_timeseries_mut,
};
use valkey_module::{Context, ValkeyResult, ValkeyString, ValkeyValue};

acl_categories!(TS_ADDBULK, "ts.addbulk", "write timeseries");
///
/// TS.ADDBULK key data
///     [RETENTION duration]
///     [DUPLICATE_POLICY policy]
///     [ON_DUPLICATE policy_ovr]
///     [ENCODING <COMPRESSED|UNCOMPRESSED>]
///     [CHUNK_SIZE chunkSize]
///     [METRIC metric | LABELS labelName labelValue ...]
///     [IGNORE ignoreMaxTimediff ignoreMaxValDiff]
///     [SIGNIFICANT_DIGITS significantDigits | DECIMAL_DIGITS decimalDigits]
///
#[valkey_module_macros::command({
    name: "ts.addbulk",
    flags: [Write, DenyOOM],
    summary: "Append multiple samples supplied as a JSON payload to a time series.",
    complexity: "O(N) where N is the number of samples in the payload.",
    since: "1.0.0",
    arity: -3,
    key_spec: [{
        flags: [ReadWrite, Update],
        begin_search: Index({ index: 1 }),
        find_keys: Range({ last_key: 0, steps: 1, limit: 0 })
    }]
})]
pub fn ts_addbulk_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() < 3 {
        return Err(valkey_module::ValkeyError::WrongArity);
    }

    let key = args[1].clone();
    // simd_json parses in place, so the payload needs a buffer of its own.
    let mut payload = args[2].as_slice().to_vec();

    // `TS.ADDBULK key data [options]`: options start at index 3.
    let options = parse_series_options(args, 3, &[])?;
    let on_duplicate = options.on_duplicate;

    // The key is opened before the payload is parsed, so a key of another type is reported
    // rather than whether the payload parses. No module-side ACL check: the key spec covers
    // `key` (see TS.ADD).
    if let Some(mut guard) = try_get_timeseries_mut(ctx, &key, None)? {
        let samples = parse_bulk_payload(&mut payload)?;
        prepare_compaction_writes(ctx, [&key], [&mut *guard])?;
        return process_series(ctx, &mut guard, samples, on_duplicate);
    }

    // Parsed before the series is created, so a bad payload leaves no empty series behind.
    let samples = parse_bulk_payload(&mut payload)?;

    // Auto-create: no ts.create event. The create helper replicates the new series as a resolved
    // `TS.CREATE`, as for the TS.ADD family; this command then replicates itself.
    let mut series = create_and_store_series(ctx, &key, options, false, true)?;
    process_series(ctx, &mut series, samples, on_duplicate)
}

#[inline]
fn process_series(
    ctx: &Context,
    series: &mut TimeSeries,
    samples: Vec<Sample>,
    on_duplicate: Option<DuplicatePolicy>,
) -> ValkeyResult {
    match handle_ingest(ctx, series, samples, on_duplicate) {
        Ok(val) => {
            ctx.replicate_verbatim();
            Ok(val)
        }
        Err(err) => Err(err),
    }
}

fn handle_ingest(
    ctx: &Context,
    series: &mut TimeSeries,
    samples: Vec<Sample>,
    on_duplicate: Option<DuplicatePolicy>,
) -> ValkeyResult {
    let sample_count = samples.len();

    // The override is resolved against the series' policy inside the merge.
    let results = bulk_insert_samples(ctx, series, &samples, on_duplicate);

    let success_count = results.iter().filter(|res| res.is_ok()).count();

    reply_with_array(ctx, 2);
    reply_with_integer(ctx, success_count as i64);
    reply_with_integer(ctx, sample_count as i64);

    Ok(ValkeyValue::NoReply)
}
