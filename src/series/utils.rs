use crate::common::acl::{KeyAccess, check_key_permissions};
use crate::common::constants::METRIC_NAME_LABEL;
use crate::common::context::{
    create_key_string, get_current_db, is_real_user_client, notify_keyspace_event,
};
use crate::common::forkless::refuse_auto_create_during_forkless_full_sync;
use crate::common::rounding::{NO_ROUNDING_KEYWORD, RoundingStrategy};
use crate::error_consts;
use crate::fanout::{calculate_hash_slot, is_clustered};
use crate::labels::{Label, MAX_LABELS_PER_SERIES, MetricName};
use crate::parser::metric_name::parse_metric_name;
use crate::series::chunks::ChunkEncoding;
use crate::series::compaction::{
    MAX_COMPACTION_RULES_PER_SOURCE, note_cross_slot_destination, note_policy_label_cap,
    note_policy_rule_cap,
};
use crate::series::index::{TimeSeriesIndex, get_db_index, next_timeseries_id};
use crate::series::series_data_type::VK_TIME_SERIES_TYPE;
use crate::series::{
    CompactionRule, SeriesGuard, SeriesGuardMut, SeriesLink, TimeSeries, TimeSeriesOptions,
    create_compaction_rules_from_config, forget_pending_relinks,
};
use std::ops::Deref;
use std::time::Duration;
use valkey_module::key::ValkeyKeyWritable;
use valkey_module::{AclPermissions, Context, ValkeyError, ValkeyResult, ValkeyString};

/// Runs `f` against the series stored at `key`, opened read-only.
///
/// Errors with `KEY_NOT_FOUND` when the key is missing, `WRONGTYPE` when it holds another
/// type, and the ACL error when `permissions` is given and the caller lacks it. See
/// [`try_get_timeseries`] for the ordering of those checks.
pub fn with_timeseries<R>(
    ctx: &Context,
    key: &ValkeyString,
    permissions: Option<AclPermissions>,
    f: impl FnOnce(&TimeSeries) -> ValkeyResult<R>,
) -> ValkeyResult<R> {
    let series = get_timeseries(ctx, key, permissions)?;
    f(&series)
}

/// Runs `f` against the series stored at `key`, opened for writing.
///
/// Same error contract as [`with_timeseries`].
pub fn with_timeseries_mut<R>(
    ctx: &Context,
    key: &ValkeyString,
    permissions: Option<AclPermissions>,
    f: impl FnOnce(&mut TimeSeries) -> ValkeyResult<R>,
) -> ValkeyResult<R> {
    let mut series = get_timeseries_mut(ctx, key, permissions)?;
    f(&mut series)
}

/// Opens `key` read-only and returns a guard over the series it holds.
///
/// A missing key is `KEY_NOT_FOUND`; use [`try_get_timeseries`] when absence is an
/// expected outcome rather than an error.
pub fn get_timeseries<'a>(
    ctx: &'a Context,
    key: &ValkeyString,
    permissions: Option<AclPermissions>,
) -> ValkeyResult<SeriesGuard<'a>> {
    try_get_timeseries(ctx, key, permissions)?.ok_or_else(invalid_series_key_error)
}

/// Opens `key` read-only and returns a guard over the series it holds, or `Ok(None)` when
/// the key does not exist.
///
/// When `permissions` is given the ACL check runs *before* the key is looked up, so a
/// caller without access learns nothing about whether the key exists or what type it
/// holds — the same order the server applies to its own key-spec checks. A key holding a
/// non-TSDB value surfaces the standard `WRONGTYPE` error rather than valkey-module-rs's
/// raw "Existing key has wrong Valkey type", matching RTS.
pub fn try_get_timeseries<'a>(
    ctx: &'a Context,
    key: &ValkeyString,
    permissions: Option<AclPermissions>,
) -> ValkeyResult<Option<SeriesGuard<'a>>> {
    if let Some(permissions) = permissions {
        check_key_permissions(ctx, key, &permissions)?;
    }
    open_timeseries(ctx, key)
}

/// [`try_get_timeseries`] for a loop over many keys: the caller's identity is
/// resolved once into `access` and each key costs one permission check.
pub fn try_get_timeseries_as<'a>(
    ctx: &'a Context,
    key: &ValkeyString,
    access: &KeyAccess,
) -> ValkeyResult<Option<SeriesGuard<'a>>> {
    access.check(key)?;
    open_timeseries(ctx, key)
}

fn open_timeseries<'a>(
    ctx: &'a Context,
    key: &ValkeyString,
) -> ValkeyResult<Option<SeriesGuard<'a>>> {
    match SeriesGuard::from_key(ctx, key) {
        Ok(guard) => Ok(Some(guard)),
        Err(ValkeyError::Str(err)) if err == error_consts::KEY_NOT_FOUND => Ok(None),
        Err(e) => Err(e),
    }
}

/// Opens `key` for writing and returns a mutable guard over the series it holds.
///
/// A missing key is `KEY_NOT_FOUND`; use [`try_get_timeseries_mut`] when absence is an
/// expected outcome (e.g. the auto-create write commands).
pub fn get_timeseries_mut<'a>(
    ctx: &'a Context,
    key: &ValkeyString,
    permissions: Option<AclPermissions>,
) -> ValkeyResult<SeriesGuardMut<'a>> {
    try_get_timeseries_mut(ctx, key, permissions)?.ok_or_else(invalid_series_key_error)
}

/// Opens `key` for writing and returns a mutable guard over the series it holds, or
/// `Ok(None)` when the key does not exist.
///
/// Same check ordering and error contract as [`try_get_timeseries`].
pub fn try_get_timeseries_mut<'a>(
    ctx: &'a Context,
    key: &ValkeyString,
    permissions: Option<AclPermissions>,
) -> ValkeyResult<Option<SeriesGuardMut<'a>>> {
    if let Some(permissions) = permissions {
        check_key_permissions(ctx, key, &permissions)?;
    }
    match SeriesGuardMut::from_key(ctx, key) {
        Ok(guard) => Ok(Some(guard)),
        Err(ValkeyError::Str(err)) if err == error_consts::KEY_NOT_FOUND => Ok(None),
        Err(e) => Err(e),
    }
}

pub(crate) fn invalid_series_key_error() -> ValkeyError {
    ValkeyError::Str(error_consts::KEY_NOT_FOUND)
}

/// Whether a visible series in `index` has exactly `labels`. The index can only name the series
/// that carry all of them, some with more, so each candidate's full label set is compared. Usually
/// a per-series label (`host`, `instance`) leaves one candidate.
///
/// Each key is resolved under the postings guard and opened after it is released: opening may
/// lazily expire the key, and the `unlink` callback that follows takes the postings write lock on
/// this thread.
fn has_series_with_label_set(ctx: &Context, index: &TimeSeriesIndex, labels: &MetricName) -> bool {
    let candidates = index.postings_by_labels(labels.iter());
    candidates.iter().any(|id| {
        let key = index
            .get_postings()
            .get_key_by_id(id)
            .map(|key| create_key_string(ctx, key.as_ref()));
        key.is_some_and(|key| {
            matches!(try_get_timeseries(ctx, &key, None), Ok(Some(series)) if series.labels == *labels)
        })
    })
}

pub fn create_series(
    key: &ValkeyString,
    options: TimeSeriesOptions,
    ctx: &Context,
) -> ValkeyResult<TimeSeries> {
    let mut ts = TimeSeries::with_options(options)?;
    if ts.id == 0 {
        ts.id = next_timeseries_id();
    }
    ts.key = key.as_slice().into();

    let db = get_current_db(ctx);
    // A policy may link the new series at once, before a relink for the one that had this key.
    forget_pending_relinks(db, key.as_slice());

    ts._db = Some(db);
    let guard = get_db_index(db);

    let index = guard.deref();

    // A `__name__` label opts in to Prometheus semantics, where a series *is* its label set: refuse
    // a second series with exactly the same labels.
    if ts.labels.get_value(METRIC_NAME_LABEL).is_some()
        && has_series_with_label_set(ctx, index, &ts.labels)
    {
        return Err(ValkeyError::Str(error_consts::DUPLICATE_SERIES));
    }

    index.index_timeseries(&ts, key.iter().as_slice());
    Ok(ts)
}

pub fn create_and_store_internal(
    ctx: &Context,
    key: &ValkeyString,
    options: TimeSeriesOptions,
    notify: bool,
) -> ValkeyResult<()> {
    let _key = ValkeyKeyWritable::open(ctx.ctx, key)?;
    // check if this refers to an existing series
    if !_key.is_empty() {
        return Err(ValkeyError::Str(error_consts::DUPLICATE_KEY));
    }

    let ts = create_series(key, options, ctx)?;
    _key.set_value(&VK_TIME_SERIES_TYPE, ts)?;

    // Only an explicit TS.CREATE emits `ts.create`; auto-creating write
    // commands (TS.ADD/TS.MADD/TS.INCRBY/...) emit just their own write
    // event, matching RedisTimeSeries (compat plan §7.3).
    if notify {
        notify_keyspace_event(ctx, c"ts.create", key);
        ctx.log_verbose("series created");
    }

    Ok(())
}

/// `explicit_create` distinguishes a client-issued `TS.CREATE` from the
/// auto-create performed by write commands (TS.ADD/TS.INCRBY/TS.ADDBULK):
///
/// - explicit: emits `ts.create`.
/// - auto-create: no `ts.create` event; the calling command replicates its own write.
///
/// Either way the series itself is replicated as a resolved `TS.CREATE` (see the body), never
/// the client's own argv: a bare `TS.CREATE` takes retention, encoding and chunk size from the
/// node it runs on, so replaying it verbatim on a replica with a different configuration builds
/// a different series. (The old corner case — a command erroring after an auto-create left the
/// primary with an empty series the replica never saw — is gone: the `TS.CREATE` is already
/// queued.)
///
/// No ACL check here: `key` must be one the calling command's key spec declares with a write flag.
/// The server has then checked it, and its write permission is one permission, so `Update` covers
/// the insert. A caller with a key from anywhere else must check it first.
pub fn create_and_store_series<'a>(
    ctx: &'a Context,
    key: &ValkeyString,
    options: TimeSeriesOptions,
    explicit_create: bool,
    add_compactions: bool,
) -> ValkeyResult<SeriesGuardMut<'a>> {
    if !explicit_create {
        // An auto-create propagates several commands, which aborts a primary feeding a forkless
        // full sync. Refuse before anything is created or queued.
        refuse_auto_create_during_forkless_full_sync(ctx)?;
    }
    create_and_store_internal(ctx, key, options, explicit_create)?;

    let mut series = get_timeseries_mut(ctx, key, None)?;

    // Replicate the series as the primary built it, defaults materialized. For an auto-create
    // this goes ahead of the write command's own propagation (`alsoPropagate` keeps call order),
    // so the replica's replayed write runs on the existing-key path. Its inline creation options
    // are inert there, but they are still scanned: an auto-creating write must propagate a form
    // that path reads as the create path did (TS.ADD sends itself bare, see its
    // `replicate_and_notify`). `TS.CREATE` here, not `replicate_verbatim`: that would copy the
    // *write's* argv and apply it twice.
    let create_args = resolved_create_args(ctx, &series);
    let mut replication_args: Vec<&ValkeyString> = Vec::with_capacity(create_args.len() + 1);
    replication_args.push(key);
    replication_args.extend(create_args.iter());
    ctx.replicate("TS.CREATE", replication_args.as_slice());

    if add_compactions {
        // If compactions are enabled, add the default compaction rules
        add_default_compactions(ctx, &mut series, key)?
    }
    Ok(series)
}

/// `TS.CREATE` options that recreate `series` exactly, every configuration-derived default
/// materialized. Creating a series replicates this (an auto-creating write ahead of itself) so a
/// replica or an AOF replay builds the series from the primary's configuration, not its own:
/// `ts-retention-policy`, `ts-encoding` and the chunk size are per node, and a retention mismatch
/// changes recalculation floors and therefore compaction output.
///
/// `TS.CREATE` starts from the receiving node's configured defaults, so an option that is
/// *absent* falls back to the replica's own value. Everything is therefore written out: `IGNORE`
/// with its zeros, and "no rounding" as `DECIMAL_DIGITS none`. The one omission is
/// `DUPLICATE_POLICY` for a series that pins none, which a created series always does (creation
/// starts from the configured policy).
///
/// A series with a `__name__` label is re-created through `METRIC` when that text parses back to
/// exactly the same label set, and through `LABELS` otherwise (a set with more labels than
/// `METRIC` takes). Names that are not identifiers (`cpu total`, `1x`) are quoted in the
/// `METRIC` text.
pub(crate) fn resolved_create_args(ctx: &Context, series: &TimeSeries) -> Vec<ValkeyString> {
    create_option_strings(series)
        .into_iter()
        // Label names and values are client bytes and may hold a NUL.
        .map(|arg| create_key_string(ctx, arg.as_bytes()))
        .collect()
}

/// The text of [`resolved_create_args`], separated so the rendering can be tested against the
/// option parsers without a server (building a `ValkeyString` needs one).
fn create_option_strings(series: &TimeSeries) -> Vec<String> {
    let mut args: Vec<String> = vec![
        "RETENTION".into(),
        series.retention.as_millis().to_string(),
        "ENCODING".into(),
        series.chunk_encoding.name().to_string(),
        "CHUNK_SIZE".into(),
        series.chunk_size_bytes.to_string(),
    ];
    if let Some(policy) = series.sample_duplicates.policy {
        args.push("DUPLICATE_POLICY".into());
        args.push(policy.as_str().to_string());
    }
    // Always spelled out, zeros included: `TS.CREATE` starts from the node's configured
    // `ts-ignore-max-*` defaults, so omitting a zero would let the replica's own apply.
    let dup = &series.sample_duplicates;
    args.push("IGNORE".into());
    args.push(dup.max_time_delta.to_string());
    args.push(dup.max_value_delta.to_string());
    match series.rounding {
        Some(RoundingStrategy::SignificantDigits(digits)) => {
            args.push("SIGNIFICANT_DIGITS".into());
            args.push(digits.to_string());
        }
        Some(RoundingStrategy::DecimalDigits(digits)) => {
            args.push("DECIMAL_DIGITS".into());
            args.push(digits.to_string());
        }
        // Spelled out like the rest: absent, the receiving node's configured default would apply.
        None => {
            args.push("DECIMAL_DIGITS".into());
            args.push(NO_ROUNDING_KEYWORD.into());
        }
    }
    if series.labels.get_value(METRIC_NAME_LABEL).is_some()
        && let Some(metric) = metric_text(series)
    {
        args.push("METRIC".into());
        args.push(metric);
    } else if !series.labels.is_empty() {
        args.push("LABELS".into());
        for label in series.labels.iter() {
            args.push(label.name.to_string());
            args.push(label.value.to_string());
        }
    }
    args
}

/// The `METRIC` operand for `series`, if `TS.CREATE` would read it back as the same label set.
fn metric_text(series: &TimeSeries) -> Option<String> {
    let text = series.prometheus_metric_name();
    let parsed = parse_metric_name(&text).ok()?;
    (MetricName::new(&parsed) == series.labels).then_some(text)
}

/// Applies `ts-compaction-policy` to a series a write command just auto-created: creates each
/// destination the policy names and attaches its rule, replicating both as the explicit
/// `TS.CREATE` + `TS.CREATERULE` a client would have issued.
fn add_default_compactions(
    ctx: &Context,
    series: &mut TimeSeries,
    key: &ValkeyString,
) -> ValkeyResult<()> {
    // A replica or an AOF replay never applies the policy itself: the primary that created the
    // series replicated the destinations and rules it built (below), so they come from the
    // primary's configuration and in the primary's rule order, not this node's.
    if !is_real_user_client(ctx) {
        return Ok(());
    }

    let Some(compaction_rules) = create_compaction_rules_from_config(key.as_slice()) else {
        // No compaction rules available for this key
        return Ok(());
    };

    let mut base_config = TimeSeriesOptions::from_config();
    base_config.chunk_encoding = ChunkEncoding::Uncompressed;

    // create a new series for each compaction rule
    for (dest_key, (rule, retention)) in compaction_rules.into_iter() {
        // Filtered policies can overlap on one key past what any series may hold; the policy
        // config already refuses more unfiltered ones (`PolicyConfig::build`).
        if series.rules.len() >= MAX_COMPACTION_RULES_PER_SOURCE {
            note_policy_rule_cap(key, &dest_key);
            continue;
        }

        let bucket_duration = rule.bucket_duration;
        let agg_type = rule.aggregator.aggregation_type();

        let mut policy_labels = vec![Label::new("aggregation", agg_type.name())];
        if let Some(condition) = rule.aggregator.condition() {
            policy_labels.push(Label::new("condition", &condition.to_string()));
        }
        let duration_str = bucket_duration.to_string();
        policy_labels.push(Label::new("time_bucket", &duration_str));

        // The destination is replicated as a `TS.CREATE`, which refuses more labels than a series
        // may hold: a replica would be left without the destination and its rule. A policy label
        // the source already has replaces its value rather than adding one.
        let label_count = series.labels.len()
            + policy_labels
                .iter()
                .filter(|label| series.labels.get_value(&label.name).is_none())
                .count();
        if label_count > MAX_LABELS_PER_SERIES {
            note_policy_label_cap(key, &dest_key, label_count);
            continue;
        }
        let mut labels = series.labels.to_label_vec();
        labels.extend(policy_labels);

        // In cluster mode a destination must live in its source's slot: the source's node owns
        // that slot and no other, so a destination named into another slot would be created
        // where the cluster cannot reach it. A source with a hash tag (`{cpu}.load`) keeps
        // its destinations in its slot; an untagged one's rule is skipped and counted.
        if is_clustered(ctx) && calculate_hash_slot(&dest_key) != calculate_hash_slot(key) {
            note_cross_slot_destination(key, &dest_key);
            continue;
        }

        let child_key = create_key_string(ctx, &dest_key);
        let options = TimeSeriesOptions {
            src: Some(SeriesLink::from_key(key.as_slice())),
            retention: Some(Duration::from_millis(retention)),
            labels: Some(labels),
            ..base_config
        };

        // Checked read-only first: closing a key opened for writing marks it modified, and
        // during a forkless save that leaves a key the save hasn't reached out of it. This key
        // isn't one the command declares, so the server can't capture it first.
        if !ctx.open_key(&child_key).is_null() {
            // Not ours to write into (adopting it would accept input RTS rejects). Skipped on
            // every node alike — a replica applies no policy and receives no rule for it — so
            // the nodes stay consistent; the warning is the only trace, and an operator who
            // wants the rule frees the key and re-creates the source.
            let msg = format!(
                "TSDB: compaction series for key '{child_key}' already exists; policy rule for \
                 '{key}' skipped."
            );
            ctx.log_warning(&msg);
            continue;
        }
        let value_key = ValkeyKeyWritable::open(ctx.ctx, &child_key)?;

        let destination = match create_series(&child_key, options, ctx) {
            Ok(dest_series) => dest_series,
            Err(e) => {
                let msg =
                    format!("TSDB: error creating compaction series for key \"{child_key}\": {e}");
                ctx.log_warning(&msg);
                continue;
            }
        };

        // Rendered before the value moves into the key.
        let create_args = resolved_create_args(ctx, &destination);
        value_key.set_value(&VK_TIME_SERIES_TYPE, destination)?;
        replicate_policy_destination(ctx, key, &child_key, &rule, &create_args);

        // The same insertion `TS.CREATERULE` performs on a replica, so the stored rule matches.
        series.add_compaction_rule(rule);
    }

    Ok(())
}

/// Replicate a policy-created destination and its rule as the explicit commands a client would
/// have issued, so a replica or an AOF replay rebuilds exactly this pair without a policy of its
/// own. Queued after the source's own resolved `TS.CREATE` (so the rule's source exists when the
/// replica applies it) and before the write command's own propagation.
fn replicate_policy_destination(
    ctx: &Context,
    source_key: &ValkeyString,
    dest_key: &ValkeyString,
    rule: &CompactionRule,
    create_args: &[ValkeyString],
) {
    let mut args: Vec<&ValkeyString> = Vec::with_capacity(create_args.len() + 1);
    args.push(dest_key);
    args.extend(create_args.iter());
    ctx.replicate("TS.CREATE", args.as_slice());

    let aggregation = ctx.create_string("AGGREGATION");
    // A filtered aggregator carries its condition inline (`countif>5`): the replica's
    // TS.CREATERULE refuses one without it.
    let mut agg_spec = rule.aggregator.aggregation_type().name().to_string();
    if let Some(condition) = rule.aggregator.condition() {
        agg_spec.push_str(&condition.to_string());
    }
    let agg_name = ctx.create_string(agg_spec.as_bytes());
    let duration = ctx.create_string(rule.bucket_duration.to_string().as_bytes());
    let align = ctx.create_string(rule.align_timestamp.to_string().as_bytes());
    ctx.replicate(
        "TS.CREATERULE",
        &[
            source_key,
            dest_key,
            &aggregation,
            &agg_name,
            &duration,
            &align,
        ],
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::command_parser::{
        parse_chunk_size, parse_metric_name as parse_create_metric, parse_nonnegative_duration,
        parse_nonnegative_duration_ms,
    };
    use crate::parser::number::parse_number;
    use crate::series::DuplicatePolicy;
    use crate::series::chunks::ChunkEncoding;

    fn series_with(options: TimeSeriesOptions) -> TimeSeries {
        TimeSeries::with_options(options).expect("valid options")
    }

    /// The operand(s) following `keyword`, which must appear exactly once in the option list.
    fn operands<'a>(args: &'a [String], keyword: &str, count: usize) -> &'a [String] {
        let positions: Vec<usize> = args
            .iter()
            .enumerate()
            .filter(|(_, arg)| arg.as_str() == keyword)
            .map(|(i, _)| i)
            .collect();
        assert_eq!(positions.len(), 1, "{keyword} in {args:?}");
        &args[positions[0] + 1..positions[0] + 1 + count]
    }

    #[test]
    fn test_renders_every_resolved_default() {
        let series = series_with(TimeSeriesOptions {
            retention: Some(Duration::from_millis(3000)),
            chunk_encoding: ChunkEncoding::Gorilla,
            chunk_size: Some(4096),
            duplicate_policy: Some(DuplicatePolicy::Sum),
            ignore: Some((10, 0.5)),
            rounding: Some(RoundingStrategy::DecimalDigits(2)),
            labels: Some(vec![Label::new("sensor", "temp"), Label::new("room", "r1")]),
            ..Default::default()
        });
        assert_eq!(
            create_option_strings(&series),
            [
                "RETENTION",
                "3000",
                "ENCODING",
                "gorilla",
                "CHUNK_SIZE",
                "4096",
                "DUPLICATE_POLICY",
                "sum",
                "IGNORE",
                "10",
                "0.5",
                "DECIMAL_DIGITS",
                "2",
                "LABELS",
                "room",
                "r1",
                "sensor",
                "temp",
            ]
        );
    }

    #[test]
    fn test_unset_options_are_not_pinned() {
        let series = series_with(TimeSeriesOptions {
            retention: Some(Duration::ZERO),
            chunk_size: Some(128),
            duplicate_policy: None,
            ..Default::default()
        });
        let args = create_option_strings(&series);
        for keyword in ["DUPLICATE_POLICY", "LABELS", "METRIC"] {
            assert!(!args.iter().any(|a| a == keyword), "{keyword} in {args:?}");
        }
        assert!(!args.iter().any(|a| a == "SIGNIFICANT_DIGITS"), "{args:?}");
        // A zero retention is pinned too: omitting it would let the replica apply its own.
        assert_eq!(operands(&args, "RETENTION", 1), ["0"]);
        assert_eq!(operands(&args, "CHUNK_SIZE", 1), ["128"]);
    }

    /// There is no way to say "no rounding" by leaving the option out: the receiving node would
    /// apply its configured `ts-decimal-digits`/`ts-significant-digits`. So it is spelled out.
    #[test]
    fn test_no_rounding_is_spelled_out() {
        let series = series_with(TimeSeriesOptions {
            rounding: None,
            ..Default::default()
        });
        let args = create_option_strings(&series);
        assert_eq!(operands(&args, "DECIMAL_DIGITS", 1), [NO_ROUNDING_KEYWORD]);
        assert!(!args.iter().any(|a| a == "SIGNIFICANT_DIGITS"), "{args:?}");
    }

    #[test]
    fn test_rounding_strategies_render_their_own_keyword() {
        for (rounding, keyword, digits) in [
            (
                RoundingStrategy::SignificantDigits(5),
                "SIGNIFICANT_DIGITS",
                "5",
            ),
            (RoundingStrategy::DecimalDigits(0), "DECIMAL_DIGITS", "0"),
        ] {
            let series = series_with(TimeSeriesOptions {
                rounding: Some(rounding),
                ..Default::default()
            });
            let args = create_option_strings(&series);
            assert_eq!(operands(&args, keyword, 1), [digits]);
        }
    }

    #[test]
    fn test_every_encoding_name_is_accepted_by_ts_create() {
        for encoding in [
            ChunkEncoding::Uncompressed,
            ChunkEncoding::Gorilla,
            ChunkEncoding::Chimp,
        ] {
            let series = series_with(TimeSeriesOptions {
                chunk_encoding: encoding,
                ..Default::default()
            });
            let args = create_option_strings(&series);
            let name = &operands(&args, "ENCODING", 1)[0];
            assert_eq!(ChunkEncoding::try_from(name.as_str()).unwrap(), encoding);
        }
    }

    #[test]
    fn test_every_duplicate_policy_name_is_accepted_by_ts_create() {
        for policy in [
            DuplicatePolicy::Block,
            DuplicatePolicy::KeepFirst,
            DuplicatePolicy::KeepLast,
            DuplicatePolicy::Min,
            DuplicatePolicy::Max,
            DuplicatePolicy::Sum,
        ] {
            let series = series_with(TimeSeriesOptions {
                duplicate_policy: Some(policy),
                ..Default::default()
            });
            let args = create_option_strings(&series);
            let name = &operands(&args, "DUPLICATE_POLICY", 1)[0];
            assert_eq!(
                DuplicatePolicy::try_from(name.as_bytes()).unwrap(),
                policy,
                "{name}"
            );
        }
    }

    #[test]
    fn test_retention_and_chunk_size_parse_back_exactly() {
        for retention_ms in [0_u64, 1, 500, 3000, 86_400_000, 31_536_000_000, 1 << 40] {
            let series = series_with(TimeSeriesOptions {
                retention: Some(Duration::from_millis(retention_ms)),
                ..Default::default()
            });
            let args = create_option_strings(&series);
            let rendered = &operands(&args, "RETENTION", 1)[0];
            assert_eq!(
                parse_nonnegative_duration(rendered).unwrap(),
                Duration::from_millis(retention_ms),
                "{rendered}"
            );
        }
        for chunk_size in [48_usize, 128, 4096, 1_048_576] {
            let series = series_with(TimeSeriesOptions {
                chunk_size: Some(chunk_size),
                ..Default::default()
            });
            let args = create_option_strings(&series);
            let rendered = &operands(&args, "CHUNK_SIZE", 1)[0];
            assert_eq!(
                parse_chunk_size(rendered).unwrap(),
                chunk_size,
                "{rendered}"
            );
        }
    }

    #[test]
    fn test_ignore_operands_parse_back_to_the_same_values() {
        let values = [
            0.0,
            0.1,
            0.5,
            1.0,
            0.300_000_000_000_000_04,
            1e-9,
            123_456_789.123_456_79,
            1e15,
            1e300,
            f64::MIN_POSITIVE,
            5e-324,
            f64::MAX,
            f64::INFINITY,
        ];
        for (time_delta, value_delta) in
            values
                .iter()
                .map(|&v| (1_u64, v))
                .chain([(0, 0.25), (60_000, 0.0), (1 << 40, 2.0)])
        {
            let series = series_with(TimeSeriesOptions {
                ignore: Some((time_delta, value_delta)),
                ..Default::default()
            });
            let args = create_option_strings(&series);
            let [time, value] = operands(&args, "IGNORE", 2) else {
                unreachable!()
            };
            assert_eq!(
                parse_nonnegative_duration_ms(time).unwrap(),
                time_delta as i64,
                "{time}"
            );
            assert_eq!(
                parse_number(value).unwrap().to_bits(),
                value_delta.to_bits(),
                "{value}"
            );
        }
    }

    /// Zeros are written too: `TS.CREATE` starts from the node's configured `ts-ignore-max-*`
    /// defaults, so leaving them out would let a replica's own non-zero ones apply.
    #[test]
    fn test_zero_ignore_is_pinned() {
        let series = series_with(TimeSeriesOptions {
            ignore: Some((0, 0.0)),
            ..Default::default()
        });
        let args = create_option_strings(&series);
        assert_eq!(operands(&args, "IGNORE", 2), ["0", "0"]);
    }

    fn render_labels(labels: &[Label]) -> (TimeSeries, Vec<String>) {
        let series = series_with(TimeSeriesOptions {
            labels: Some(labels.to_vec()),
            ..Default::default()
        });
        let args = create_option_strings(&series);
        (series, args)
    }

    #[test]
    fn test_metric_round_trips_through_the_metric_parser() {
        let cases: Vec<Vec<Label>> = vec![
            vec![Label::new("__name__", "cpu")],
            vec![Label::new("__name__", "cpu"), Label::new("host", "a")],
            vec![
                Label::new("__name__", "http_requests_total"),
                Label::new("method", "POST"),
                Label::new("status", "500"),
            ],
            vec![Label::new("__name__", "a:b:c"), Label::new("l", "v")],
            vec![
                Label::new("__name__", "cpu"),
                Label::new("quote", "say \"hi\""),
                Label::new("slash", "a\\b"),
                Label::new("newline", "a\nb"),
                Label::new("braces", "{x=\"y\"},z"),
                Label::new("unicode", "caf\u{e9} \u{1f600}"),
                Label::new("spaces", "  padded  "),
            ],
        ];
        // METRIC holds labels to what LABELS requires, so an empty value is spelled by neither.
        assert!(parse_create_metric(r#"cpu{a=""}"#).is_err());
        for labels in &cases {
            let (series, args) = render_labels(labels);
            assert!(
                !args.contains(&"LABELS".to_string()),
                "{labels:?}: {args:?}"
            );
            let metric = &operands(&args, "METRIC", 1)[0];
            let parsed = parse_create_metric(metric).expect("TS.CREATE METRIC accepts it");
            assert_eq!(MetricName::new(&parsed), series.labels, "{metric}");
        }
    }

    /// `LABELS __name__ …` lets a series hold a metric name or label names that are not
    /// identifiers. They used to fall back to `LABELS`, because the metric text wrote them raw
    /// and did not parse back; quoted, they replicate as `METRIC` like any other named series.
    #[test]
    fn test_names_that_are_not_identifiers_replicate_as_metric() {
        let cases: Vec<Vec<Label>> = vec![
            vec![Label::new("__name__", "cpu total"), Label::new("1x", "a")],
            vec![Label::new("__name__", "cpu"), Label::new("caf\u{e9}", "a")],
            vec![Label::new("__name__", "9cpu")],
            vec![Label::new("__name__", "cpu"), Label::new("a b", "c")],
        ];
        for labels in &cases {
            let (series, args) = render_labels(labels);
            assert!(
                !args.contains(&"LABELS".to_string()),
                "{labels:?}: {args:?}"
            );
            let metric = &operands(&args, "METRIC", 1)[0];
            let parsed = parse_create_metric(metric).expect("TS.CREATE METRIC accepts it");
            assert_eq!(MetricName::new(&parsed), series.labels, "{metric}");
        }
    }

    /// `LABELS` does not cap the label count, so a named series with more labels than `METRIC`
    /// takes falls back to `LABELS`, which keeps `__name__` as an ordinary pair; rendering it
    /// through `METRIC` would make the replica's `TS.CREATE` fail and rebuild the series from
    /// its own defaults.
    #[test]
    fn test_labels_over_the_metric_limit_fall_back_to_labels() {
        let over_limit: Vec<Label> = std::iter::once(Label::new("__name__", "cpu"))
            .chain(
                (0..crate::labels::MAX_LABELS_PER_SERIES)
                    .map(|i| Label::new(format!("l{i}"), "v".into())),
            )
            .collect();
        let (series, args) = render_labels(&over_limit);
        assert!(!args.contains(&"METRIC".to_string()), "{args:?}");
        let pos = args.iter().position(|a| a == "LABELS").unwrap();
        let pairs: Vec<Label> = args[pos + 1..]
            .chunks(2)
            .map(|pair| Label::new(&pair[0], &pair[1]))
            .collect();
        assert_eq!(MetricName::new(&pairs), series.labels, "{args:?}");
    }

    #[test]
    fn test_plain_labels_render_in_name_order() {
        let series = series_with(TimeSeriesOptions {
            labels: Some(vec![
                Label::new("b", "2"),
                Label::new("a", "1"),
                Label::new("caf\u{e9}", "\u{1f600}"),
            ]),
            ..Default::default()
        });
        let args = create_option_strings(&series);
        let pos = args.iter().position(|a| a == "LABELS").unwrap();
        assert_eq!(
            args[pos + 1..],
            ["a", "1", "b", "2", "caf\u{e9}", "\u{1f600}"]
        );
    }
}
