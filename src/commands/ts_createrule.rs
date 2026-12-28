use crate::aggregators::{AggregationType, Aggregator};
use crate::commands::CommandArgIterator;
use crate::commands::command_parser::{
    parse_bucket_duration_str, parse_inline_condition, split_aggregator_condition,
};
use crate::common::context::notify_keyspace_event;
use crate::error_consts;
use crate::parser::timestamp::parse_timestamp;
use crate::series::request_types::AggregatorConfig;
use crate::series::{
    CompactionRule, SeriesLink, check_new_rule_links, get_timeseries, get_timeseries_mut,
    live_source_key, settle_pending_relinks,
};
use std::ffi::CStr;
use valkey_module::{Context, NextArg, VALKEY_OK, ValkeyError, ValkeyResult, ValkeyString};

const CREATERULE_SRC_EVENT: &CStr = c"ts.createrule:src";
const CREATERULE_DEST_EVENT: &CStr = c"ts.createrule:dest";

acl_categories!(TS_CREATERULE, "ts.createrule", "write timeseries");
///
/// TS.CREATERULE sourceKey destKey AGGREGATION aggregator bucketDuration [alignTimestamp]
///
/// Creates a compaction rule from sourceKey to destKey with a specific aggregator and bucket duration.
/// sourceKey must be different from destKey, and the user must have read and write permission
/// on both keys: the rule copies data derived from sourceKey into destKey.
///
#[valkey_module_macros::command({
    name: "ts.createrule",
    flags: [Write, DenyOOM],
    summary: "Create a compaction rule from a source time series to a destination series.",
    complexity: "O(1)",
    since: "1.0.0",
    arity: -6,
    key_spec: [{
        flags: [ReadWrite, Access, Update],
        begin_search: Index({ index: 1 }),
        find_keys: Range({ last_key: 1, steps: 1, limit: 0 })
    }]
})]
pub fn ts_createrule_cmd(ctx: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    // Check for minimum number of arguments: command, sourceKey, destKey, AGGREGATION, aggregator, bucketDuration
    if args.len() < 6 {
        return Err(ValkeyError::WrongArity);
    }
    let mut args = args.into_iter().skip(1).peekable();

    // expect is fine here because we already checked the length above
    let source_key = args.next().expect("BUG: reading source_key in CREATERULE"); // Skip the command name
    let dest_key = args.next().expect("BUG: reading source_key in CREATERULE");

    // Validate that sourceKey is different from destKey
    if source_key == dest_key {
        return Err(ValkeyError::Str(
            "TSDB: the source key and destination key should be different",
        ));
    }

    // Read both series while validating the rule. The mutable guards are
    // acquired only after cycle detection so recursive reachability checks
    // cannot alias either series.
    let rule = {
        // Opened for its existence and type checks. No module-side ACL check on either key:
        // the key spec covers both (see TS.ADD).
        let _source_series = get_timeseries(ctx, &source_key, None)?;
        let dest_series = get_timeseries(ctx, &dest_key, None)?;

        // A source link whose source no longer has a rule for this key (the source was deleted
        // or overwritten, or this key is a `RESTORE`d copy of a destination) is stale, and is
        // replaced below rather than blocking the new rule. This also refuses a duplicate
        // `source -> dest` rule: a live one makes `source` the live source of `dest`.
        if live_source_key(ctx, &dest_series).is_some() {
            return Err(ValkeyError::Str(
                "TSDB: the destination key already has a src rule",
            ));
        }

        // Parse aggregation options
        parse_args(&mut args, SeriesLink::from_key(dest_key.as_slice()))?
    };

    check_new_rule_links(ctx, &source_key, &dest_key)?;

    let mut source_series = get_timeseries_mut(ctx, &source_key, None)?;
    let mut dest_series = get_timeseries_mut(ctx, &dest_key, None)?;

    // A relink still waiting for a forkless save must not reach the new rule.
    settle_pending_relinks(ctx, &mut source_series);
    settle_pending_relinks(ctx, &mut dest_series);

    // Any rule `source` still holds for `dest` is stale (the live case was refused above: `dest`
    // was deleted and re-created, or overwritten). Drop it, or the old rule would shadow the new
    // one when compaction resolves destinations.
    source_series.remove_compaction_rule(dest_key.as_slice());
    source_series.add_compaction_rule(rule);
    // Add the rule to the destination series
    dest_series.src_series = Some(SeriesLink::from_key(source_key.as_slice()));

    // Replicate the command
    ctx.replicate_verbatim();

    notify_keyspace_event(ctx, CREATERULE_SRC_EVENT, &source_key);
    notify_keyspace_event(ctx, CREATERULE_DEST_EVENT, &dest_key);

    VALKEY_OK
}

fn parse_args(args: &mut CommandArgIterator, dest: SeriesLink) -> ValkeyResult<CompactionRule> {
    let aggregation = args.next_str()?;
    if !aggregation.eq_ignore_ascii_case("AGGREGATION") {
        return Err(ValkeyError::Str(error_consts::CANNOT_PARSE_AGGREGATION));
    }

    let (agg_name, cond_str) = split_aggregator_condition(args.next_str()?)?;
    let aggregation_type = AggregationType::try_from(agg_name)?;
    let value_filter = cond_str.map(parse_inline_condition).transpose()?;

    let duration_str = args
        .next_str()
        .map_err(|_| ValkeyError::Str("TSDB: missing bucket duration"))?;
    let duration = parse_bucket_duration_str(duration_str)?;

    // possible align timestamp
    let align_timestamp = if let Ok(align_str) = args.next_str() {
        parse_timestamp(align_str)
            .map_err(|_| ValkeyError::Str(error_consts::INVALID_ALIGNMENT_TIMESTAMP))?
    } else {
        0
    };

    let bucket_duration = duration.as_millis() as u64;
    // Configure the aggregator with the possible value filter
    let aggr_config = AggregatorConfig::new(aggregation_type, value_filter)?;
    let mut aggregator = aggr_config.create_aggregator();

    // if we're a Rate aggregator, we need to set the bucket duration
    if let Aggregator::Rate(r) = &mut aggregator {
        r.set_window_ms(bucket_duration);
    }

    Ok(CompactionRule {
        dest,
        aggregator,
        bucket_duration,
        align_timestamp,
        bucket_start: None,
        has_samples: false,
        dirty: false,
    })
}
