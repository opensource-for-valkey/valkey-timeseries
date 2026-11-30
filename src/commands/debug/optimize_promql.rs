use crate::commands::CommandArgIterator;
use crate::commands::command_parser::parse_promql_query_uncached;
use crate::common::replies::reply_with_bulk_string;
use crate::promql::QueryOptions;
use crate::promql::engine::promql_engine::optimized_expr;
use valkey_module::Context;
use valkey_module::{NextArg, ValkeyError, ValkeyResult};

/// Replies with a PromQL query as the optimizer rewrites it before evaluation.
///
/// TS._DEBUG OPTIMIZE_PROMQL <query> [RANGE]
///
/// The query is checked and parsed as `TS.QUERY` checks it, so a query it refuses is refused
/// here with the same error, and the rewrite is the one evaluation applies under the live
/// configuration: with `ts-promql-optimize-queries` off the query comes back unchanged, only
/// re-printed. Without `RANGE` the rewrite is an instant query's, with the filter push-down;
/// with it, a range query's, which leaves the push-down to the data-derived pass while
/// `ts-promql-derived-filter-pushdown` is on, so the reply shows only the static rewrites.
pub(super) fn optimize_promql(ctx: &Context, args: &mut CommandArgIterator) -> ValkeyResult<()> {
    let query = args.next_string()?;
    let mut range = false;
    if let Some(arg) = args.peek() {
        if !arg.eq_ignore_ascii_case(b"range") {
            return Err(ValkeyError::Str(
                "Syntax error: unexpected argument, expected RANGE",
            ));
        }
        range = true;
        args.next();
    }
    args.done()?;

    let expr = parse_promql_query_uncached(&query)?;
    let options = QueryOptions::default();
    let push_down_filters = !(range && options.derived_filter_pushdown);
    let optimized = optimized_expr(expr, &options, push_down_filters);
    reply_with_bulk_string(ctx, &optimized.to_string());
    Ok(())
}
