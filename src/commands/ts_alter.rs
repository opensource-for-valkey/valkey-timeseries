use crate::commands::command_parser::CommandArgToken;
use crate::commands::ts_create::parse_series_options_onto;
use crate::common::context::notify_keyspace_event;
use crate::labels::MetricName;
use crate::series::index::get_timeseries_index;
use crate::series::{TimeSeries, TimeSeriesOptions, with_timeseries_mut};
use std::ffi::CStr;
use std::ops::Deref;
use valkey_module::{Context, VALKEY_OK, ValkeyError, ValkeyResult, ValkeyString};

const ALTER_EVENT: &CStr = c"ts.alter";

acl_categories!(TS_ALTER, "ts.alter", "write timeseries");
/// Alter a time series
///
/// TS.ALTER key
///   [RETENTION retentionPeriod]
///   [ENCODING <COMPRESSED|UNCOMPRESSED|...>]   (validated, then ignored)
///   [DUPLICATE_POLICY duplicatePolicy]
///   [SIGNIFICANT_DIGITS significantDigits | DECIMAL_DIGITS decimalDigits]
///   [IGNORE ignoreMaxTimediff ignoreMaxValDiff]
///   [LABELS label1=value1 label2=value2 ...]
#[valkey_module_macros::command({
    name: "ts.alter",
    flags: [Write, DenyOOM],
    summary: "Update the configuration of an existing time series.",
    complexity: "O(1)",
    since: "1.0.0",
    arity: -2,
    key_spec: [{
        flags: [ReadWrite, Update],
        begin_search: Index({ index: 1 }),
        find_keys: Range({ last_key: 0, steps: 1, limit: 0 })
    }]
})]
pub fn ts_alter_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() < 2 {
        return Err(ValkeyError::WrongArity);
    }

    let mut args = args;
    let key = args.remove(1);

    // No module-side ACL check: the key spec covers `key` (see TS.ADD).
    with_timeseries_mut(ctx, &key, None, |series| {
        // Parse onto an empty baseline, not the module configuration: an option the
        // command did not name must stay `None` so it can be left untouched.
        //
        // `ENCODING` (and the bare `COMPRESSED` / `UNCOMPRESSED` keywords) are parsed and
        // validated as on `TS.CREATE`, then ignored, as RTS does: a series keeps the encoding
        // it was created with. `update_series` never reads `chunk_encoding`. Were it changed,
        // the chunks would no longer match it: the RDB loader would take the encoding back
        // from them on reload, and a series holding both would be refused by `RESTORE`
        // (`normalize_series`).
        let options = parse_series_options_onto(
            TimeSeriesOptions::empty(),
            args,
            1,
            &[CommandArgToken::OnDuplicate],
        )?;

        let changed = update_series(ctx, series, options, &key)?;

        ctx.replicate_verbatim();
        if changed {
            notify_keyspace_event(ctx, ALTER_EVENT, &key);
        }
        VALKEY_OK
    })
}

fn update_series(
    ctx: &Context,
    series: &mut TimeSeries,
    options: TimeSeriesOptions,
    key: &ValkeyString,
) -> ValkeyResult<bool> {
    let mut has_changed = false;

    // Retention goes first: widening it trims under the old window, and that can fail on a
    // chunk that no longer decodes. Failing before any other option is applied keeps the
    // ALTER all-or-nothing, which matters because a failed command is not replicated.
    if let Some(retention) = options.retention
        && retention != series.retention
    {
        series
            .set_retention(retention)
            .map_err(|_e| ValkeyError::Str("TSDB: error trimming expired samples"))?;
        has_changed = true;
    }

    if let Some(chunk_size) = options.chunk_size
        && chunk_size != series.chunk_size_bytes
    {
        series.chunk_size_bytes = chunk_size;
        has_changed = true;
    }

    if let Some(labels) = options.labels {
        has_changed = true;

        // reindex the series
        let guard = get_timeseries_index(ctx);
        let ts_index = guard.deref();

        ts_index.remove_timeseries(series);
        // update labels in series
        series.labels = if labels.is_empty() {
            MetricName::default()
        } else {
            MetricName::new(&labels)
        };

        ts_index.index_timeseries(series, key.as_slice());
    }

    if let Some(policy) = options.duplicate_policy
        && Some(policy) != series.sample_duplicates.policy
    {
        series.sample_duplicates.policy = Some(policy);
        has_changed = true;
    }

    // SIGNIFICANT_DIGITS / DECIMAL_DIGITS only affect values written after the
    // change; samples already stored are left as they are. `DECIMAL_DIGITS none` switches
    // rounding off.
    if let Some(rounding) = options.rounding
        && Some(rounding) != series.rounding
    {
        series.rounding = Some(rounding);
        has_changed = true;
    } else if options.no_rounding && series.rounding.is_some() {
        series.rounding = None;
        has_changed = true;
    }

    // IGNORE and DUPLICATE_POLICY are independent properties: altering one must
    // leave the other as it was.
    if let Some((max_time_delta, max_value_delta)) = options.ignore
        && (max_time_delta != series.sample_duplicates.max_time_delta
            || max_value_delta != series.sample_duplicates.max_value_delta)
    {
        series.sample_duplicates.max_time_delta = max_time_delta;
        series.sample_duplicates.max_value_delta = max_value_delta;
        has_changed = true;
    }

    Ok(has_changed)
}
