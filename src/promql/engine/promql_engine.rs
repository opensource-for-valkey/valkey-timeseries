use crate::common::time::system_time_to_millis;
use crate::common::{Sample, Timestamp};
use crate::promql::deadline::Deadline;
use crate::promql::engine::admission::{check_reply_size, range_reply_bytes_floor};
use crate::promql::engine::derived_filters::derive_filters_in_place;
use crate::promql::engine::validate_max_series;
use crate::promql::engine::{QueryOptions, QueryReader};
use crate::promql::error::QueryError;
use crate::promql::exec::planner::{PlannedQuery, PreloadGrid};
use crate::promql::exec::preloader::Preloader;
use crate::promql::exec::types::{EvalLabels, SeriesMap};
use crate::promql::exec::utils::{
    evaluate_step_batch, merge_step_into_series_map, next_step_batch,
};
use crate::promql::model::{InstantSample, QueryValue, RangeSample};
use crate::promql::optimizer::{optimize_expr, simplify_expr};
use crate::promql::time::duration_ms;
use crate::promql::time::{grid_step_count, step_times};
use crate::promql::utils::{check_subquery_cost, validate_max_points_per_timeseries};
use crate::promql::{Evaluator, ExprResult, QueryResult};
use promql_parser::parser::value::ValueType;
use promql_parser::parser::{EvalStmt, Expr};
use std::sync::Arc;
use std::time::SystemTime;

#[cfg(test)]
use crate::promql::utils::range_bounds_to_system_time;
#[cfg(test)]
use std::ops::RangeBounds;
#[cfg(test)]
use std::time::Duration;

// `parse_query` and `PromqlQuerier` are a convenience API over
// `evaluate_instant` / `evaluate_range` that only tests use.
#[cfg(test)]
fn parse_query(query: &str) -> QueryResult<Expr> {
    crate::promql::parse_query(query).map_err(QueryError::InvalidQuery)
}

/// Apply the static optimizer if it is enabled. `push_down_filters` is false
/// where the data-derived pass will narrow the tree instead (see
/// [`simplify_expr`]).
fn optimize_statement(stmt: &mut EvalStmt, options: &QueryOptions, push_down_filters: bool) {
    if options.optimize_queries {
        // Keep this at the shared evaluation boundary so command handlers and
        // the convenience API apply precisely the same optional rewrites.
        let expr = std::mem::replace(&mut stmt.expr, promql_parser::parser::Expr::from(0.0));
        stmt.expr = optimized_expr(expr, options, push_down_filters);
    }
}

/// `expr` as [`optimize_statement`] rewrites it: unchanged when the optimizer is
/// off. An instant query pushes filters down; a range query does only while
/// the data-derived pass is off, so pass `!options.derived_filter_pushdown`
/// for one. Shared with `TS._DEBUG OPTIMIZE_PROMQL`, so what that command shows
/// is what a query is evaluated as.
pub(crate) fn optimized_expr(expr: Expr, options: &QueryOptions, push_down_filters: bool) -> Expr {
    if !options.optimize_queries {
        expr
    } else if push_down_filters {
        optimize_expr(expr)
    } else {
        simplify_expr(expr)
    }
}

/// Number of range-query steps evaluated in parallel and folded into the series
/// map per batch. Bounds peak intermediate memory to this many step results
/// rather than materializing every step at once (see `evaluate_range`).
const STEP_MERGE_CHUNK_SIZE: usize = 64;

// ── Shared evaluation free functions ────────────────────────────────

/// Whether `expr`'s outermost operation orders its result, which an instant query then
/// answers in as it is: the `sort` functions, and `topk`/`bottomk`/`limitk`/`limit_ratio`
/// (Prometheus answers `topk` by value). Any other result is sorted by labels.
fn orders_its_result(expr: &Expr) -> bool {
    match expr {
        Expr::Paren(p) => orders_its_result(&p.expr),
        Expr::Call(call) => matches!(
            call.func.name,
            "sort" | "sort_desc" | "sort_by_label" | "sort_by_label_desc"
        ),
        Expr::Aggregate(agg) => matches!(
            agg.op.to_string().as_str(),
            "topk" | "bottomk" | "limitk" | "limit_ratio"
        ),
        _ => false,
    }
}

/// Evaluate an instant PromQL query against the given reader.
pub fn evaluate_instant(
    reader: Arc<dyn QueryReader>,
    mut stmt: EvalStmt,
    query_time: SystemTime,
    opts: QueryOptions,
) -> Result<QueryValue, QueryError> {
    #[cfg(test)]
    let opts = crate::promql::exec::with_test_grid_switch(opts);
    optimize_statement(&mut stmt, &opts, true);
    check_subquery_cost(&stmt.expr, 1, opts.max_subquery_steps).map_err(QueryError::from)?;
    let deadline = Deadline::from_options(&opts);
    let evaluator = Evaluator::new(reader.as_ref(), opts);
    let keep_order = orders_its_result(&stmt.expr);

    // Before and after the evaluation: the deadline, the client, and memory.
    deadline.check()?;
    let result = evaluator.evaluate(stmt)?;
    deadline.check()?;

    // The result, not only each read: an operator can return more series than
    // any read did (`a or b`, `count_values`, `label_replace`).
    validate_max_series(result.series_count(), opts.max_series)?;
    // What the query returns, past what it loaded: see `charge_result_points`.
    evaluator.charge_result_points(result.point_count())?;

    let timestamp_ms = system_time_to_millis(query_time);
    match result {
        ExprResult::Scalar(value) => Ok(QueryValue::Scalar {
            timestamp_ms,
            value,
        }),
        // Every sample is stamped with the evaluation time, as Prometheus does: a
        // selector's sample keeps its own time while it is evaluated (`timestamp()`
        // reads it), but the query's answer is the vector *at* the evaluation time.
        ExprResult::InstantVector(samples) => {
            let mut samples: Vec<InstantSample> = samples
                .into_iter()
                .map(|s| InstantSample {
                    labels: s.labels.into_labels(),
                    timestamp_ms,
                    value: s.value,
                })
                .collect();
            // In label order, as a range result is, so the same query answers in the same
            // order on every node and after a restart; unless the query set an order itself.
            if !keep_order {
                par_sort_unstable_by(&mut samples, &|a: &InstantSample, b: &InstantSample| {
                    a.labels.cmp(&b.labels)
                });
            }
            Ok(QueryValue::Vector(samples))
        }
        // __name__ drops were already materialized by cleanup_metric_labels
        // inside evaluate_with_context.
        ExprResult::RangeVector(samples) => {
            let mut series: Vec<RangeSample> = samples
                .into_iter()
                .map(|s| RangeSample {
                    labels: s.labels.into_labels(),
                    samples: s.values.into_vec(),
                })
                .collect();
            par_sort_unstable_by(&mut series, &|a: &RangeSample, b: &RangeSample| {
                a.labels.cmp(&b.labels)
            });
            Ok(QueryValue::Matrix(series))
        }
        ExprResult::String(s) => Ok(QueryValue::String(s)),
    }
}

/// Evaluate a range PromQL query against the given reader.
pub fn evaluate_range(
    reader: Arc<dyn QueryReader>,
    mut stmt: EvalStmt,
    opts: QueryOptions,
) -> QueryResult<Vec<RangeSample>> {
    #[cfg(test)]
    let opts = crate::promql::exec::with_test_grid_switch(opts);
    // A range query answers a scalar or an instant vector at every step. Known from the
    // expression alone, so refused before the rewrites and the preload rather than at the
    // first step, after every read.
    match stmt.expr.value_type() {
        ValueType::Matrix => {
            return Err(QueryError::Execution(
                "range vectors not supported in range query evaluation".to_string(),
            ));
        }
        ValueType::String => {
            return Err(QueryError::Execution(
                "string expressions not supported in range query evaluation".to_string(),
            ));
        }
        ValueType::Scalar | ValueType::Vector => {}
    }
    optimize_statement(&mut stmt, &opts, !opts.derived_filter_pushdown);
    let start = stmt.start;
    let end = stmt.end;
    let step = stmt.interval;
    let lookback_delta = stmt.lookback_delta;

    if step.is_zero() {
        return Err(QueryError::InvalidQuery(
            "step must be greater than zero".to_string(),
        ));
    }

    let start_ms = system_time_to_millis(start);
    let end_ms = system_time_to_millis(end);

    // Reject an over-wide step grid before anything is sized from it. The preload
    // phase reserves one slot per step — `(end - start) / step` of them — so an
    // unbounded `END` (the `+` sentinel resolves to i64::MAX) would otherwise drive a
    // multi-terabyte allocation and abort the server. `max_points_per_series` carries
    // the configured `ts-promql-max-points-per-timeseries`; 0 (its default) leaves only
    // the `MAX_GRID_STEPS` ceiling, which applies whatever the setting.
    validate_max_points_per_timeseries(
        start_ms,
        end_ms,
        step,
        opts.max_points_per_series.unwrap_or(0),
    )
    .map_err(QueryError::from)?;

    let deadline = Deadline::from_options(&opts);

    let step_ms = duration_ms(step);
    // Every outer step evaluates each subquery in full.
    let outer_steps = grid_step_count(start_ms, end_ms, step_ms);
    check_subquery_cost(&stmt.expr, outer_steps, opts.max_subquery_steps)
        .map_err(QueryError::from)?;
    let lookback_delta_ms = duration_ms(lookback_delta);
    let range_ctx = crate::promql::EvalContext {
        query_start: start_ms,
        query_end: end_ms,
        evaluation_ts: end_ms,
        lookback_delta_ms,
        step_ms,
        deadline,
    };
    // Before planning, so the tree that is preloaded and the tree that is
    // stepped over are the same narrowed one: see `derived_filters`.
    if opts.derived_filter_pushdown {
        derive_filters_in_place(
            &mut stmt.expr,
            reader.as_ref(),
            &PreloadGrid::for_range(&range_ctx),
            opts,
        )?;
    }

    let plan = PlannedQuery::for_range(&stmt.expr, &range_ctx);
    let prepared = Preloader::new(reader.as_ref(), opts)
        .prepare(plan)
        .map_err(QueryError::from)?;
    let evaluator = Evaluator::with_prepared(reader.as_ref(), opts, prepared);

    deadline.check()?;

    let eval_step = |t: Timestamp| -> QueryResult<(Timestamp, ExprResult)> {
        // Per step: the deadline, the client, and memory.
        deadline.check()?;

        let ctx = crate::promql::EvalContext {
            evaluation_ts: t,
            ..range_ctx
        };

        let result = evaluator
            .evaluate_with_context(&stmt.expr, ctx)
            .map_err(QueryError::from)?;
        Ok((t, result))
    };

    // Process steps in bounded chunks rather than materializing every step's
    // result at once. Each chunk is evaluated in parallel and folded into the
    // series map before the next chunk starts, so peak intermediate memory is
    // bounded to `STEP_MERGE_CHUNK_SIZE` step results instead of O(steps).
    //
    // Ordering is preserved: `collect` keeps input order within a
    // chunk, and chunks are drained in ascending step order, so the per-series
    // sample vectors stay chronologically sorted without an extra sort.
    let mut step_ts = step_times(start_ms, end_ms, step_ms);
    let mut series_map = SeriesMap::default();
    // Samples merged into the result so far: what the query returns.
    let mut points = 0usize;

    loop {
        let chunk = next_step_batch(&mut step_ts, STEP_MERGE_CHUNK_SIZE);
        if chunk.is_empty() {
            break;
        }
        let chunk_results = evaluate_step_batch(chunk, eval_step)?;

        // Charged before it is merged: the result holds every step's samples
        // until the reply, and an expression that reads nothing (`vector(1)`,
        // a literal) generates them uncharged by any read.
        points += chunk_results
            .iter()
            .map(|(_, result)| result.point_count())
            .sum::<usize>();
        evaluator.charge_result_points(points)?;

        for (current_time, result) in chunk_results {
            match result {
                ExprResult::InstantVector(samples) => {
                    merge_step_into_series_map(&mut series_map, current_time, samples);
                }
                ExprResult::Scalar(value) => {
                    series_map
                        .entry(EvalLabels::empty())
                        .push(Sample::new(current_time, value));
                    series_map.end_step();
                }
                ExprResult::RangeVector(_) => {
                    return Err(QueryError::Execution(
                        "range vectors not supported in range query evaluation".to_string(),
                    ));
                }
                ExprResult::String(_) => {
                    return Err(QueryError::Execution(
                        "string expressions not supported in range query evaluation".to_string(),
                    ));
                }
            }
        }
        // `ts-promql-max-response-series` bounds the series the query returns.
        // Each read is bounded on its own, but the steps of a range query
        // accumulate series no single step had: `count_values` over a thousand
        // series makes one per distinct value per step. Checked per chunk, so a
        // query past it stops evaluating instead of finishing first.
        validate_max_series(series_map.len(), opts.max_series)?;
        // The reply's size is checked once more, exactly, when the result is
        // whole; this floor stops a result that will be refused then from
        // being built to the end first.
        check_reply_size(
            range_reply_bytes_floor(series_map.len(), points),
            opts.max_reply_bytes,
        )?;
    }

    let mut result: Vec<RangeSample> = series_map
        .into_series()
        .map(|(labels, samples)| RangeSample {
            samples,
            labels: labels.into_labels(),
        })
        .collect();
    // Series come out in first-seen order, which follows the evaluator's own (often
    // hash-map, so per-process random) order, so without this the same query returned
    // its series in a different order after a restart or on another node.
    // Prometheus sorts a range result by labels: pair by pair, name then value, the
    // shorter set first, which is `Labels`' own ordering.
    par_sort_unstable_by(&mut result, &|a: &RangeSample, b: &RangeSample| {
        a.labels.cmp(&b.labels)
    });

    Ok(result)
}

/// Below this many series a range result is sorted on the calling thread: at a few
/// nanoseconds a comparison, that is well under a millisecond.
const PAR_SORT_MIN_LEN: usize = 8192;

/// `sort_unstable_by`, split across the pool for a large slice: partition around the
/// median in place, then sort the two halves concurrently. A result with one series per
/// distinct value (`count_values` over many series and steps) can hold 100 000+ series,
/// and sorting that many label sets on one thread cost 12 ms of a 55 ms query.
fn par_sort_unstable_by<T, F>(v: &mut [T], cmp: &F)
where
    T: Send,
    F: Fn(&T, &T) -> std::cmp::Ordering + Sync,
{
    if v.len() <= PAR_SORT_MIN_LEN {
        v.sort_unstable_by(cmp);
        return;
    }
    let mid = v.len() / 2;
    v.select_nth_unstable_by(mid, cmp);
    let (lo, hi) = v.split_at_mut(mid);
    crate::common::threads::join(
        || par_sort_unstable_by(lo, cmp),
        || par_sort_unstable_by(hi, cmp),
    );
}

/// Tsdb manages a unified Promql QueryReader interface
#[cfg(test)]
pub(crate) struct PromqlQuerier {
    pub(crate) querier: Arc<dyn QueryReader>,
}

#[cfg(test)]
impl PromqlQuerier {
    pub(crate) fn with_query_reader(querier: Arc<dyn QueryReader>) -> Self {
        Self { querier }
    }

    /// Evaluate an instant PromQL query at `time` (now when `None`).
    pub fn eval_query(
        &self,
        query: &str,
        time: Option<SystemTime>,
        opts: &QueryOptions,
    ) -> QueryResult<QueryValue> {
        let expr = parse_query(query)?;
        let query_time = time.unwrap_or_else(SystemTime::now);
        let stmt = EvalStmt {
            expr,
            start: query_time,
            end: query_time,
            interval: Duration::from_secs(0),
            lookback_delta: opts.lookback_delta,
        };
        evaluate_instant(self.querier.clone(), stmt, query_time, *opts)
    }

    /// Evaluate a range PromQL query over `range` at `step`.
    pub fn eval_query_range(
        &self,
        query: &str,
        range: impl RangeBounds<SystemTime>,
        step: Duration,
        opts: &QueryOptions,
    ) -> QueryResult<Vec<RangeSample>> {
        let (start, end) = range_bounds_to_system_time(range);
        let stmt = EvalStmt {
            expr: parse_query(query)?,
            start,
            end,
            interval: step,
            lookback_delta: opts.lookback_delta,
        };
        evaluate_range(self.querier.clone(), stmt, *opts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::labels::Label;
    use crate::promql::engine::memory_series_querier::MemorySeriesQuerier;
    use crate::promql::engine::{MAX_SELECTOR_SERIES_ERROR_MSG, MAX_SERIES_ERROR_MSG};
    use std::time::UNIX_EPOCH;

    fn create_tsdb() -> PromqlQuerier {
        let querier = Arc::new(MemorySeriesQuerier::new());
        PromqlQuerier::with_query_reader(querier)
    }

    fn create_sample(
        metric_name: &str,
        label_pairs: Vec<(&str, &str)>,
        timestamp: i64,
        value: f64,
    ) -> RangeSample {
        let mut labels = vec![Label {
            name: "__name__".to_string(),
            value: metric_name.to_string(),
        }];
        for (key, val) in label_pairs {
            labels.push(Label {
                name: key.to_string(),
                value: val.to_string(),
            });
        }
        labels.sort();
        RangeSample {
            labels: crate::labels::Labels::new(labels),
            samples: vec![Sample { timestamp, value }],
        }
    }

    // ── Native read method tests ─────────────────────────────────────

    fn create_tsdb_with_data() -> PromqlQuerier {
        let querier = MemorySeriesQuerier::new();

        // Ingest two series into a bucket at minute 60 (covers 3,600,000–7,199,999 ms)
        let series = vec![
            create_sample("http_requests", vec![("env", "prod")], 4_000_000, 42.0),
            create_sample("http_requests", vec![("env", "staging")], 4_000_000, 10.0),
        ];

        for sample in series {
            for val in sample.samples {
                querier.add_sample(&sample.labels, val);
            }
        }

        PromqlQuerier::with_query_reader(Arc::new(querier))
    }

    /// What `TS._DEBUG OPTIMIZE_PROMQL` shows: nothing when the optimizer is off, the filter
    /// push-down only when asked for, and the static rewrites either way.
    #[test]
    fn optimized_expr_applies_the_configured_rewrite() {
        let rewrite = |query: &str, optimize_queries: bool, push_down_filters: bool| {
            let options = QueryOptions {
                optimize_queries,
                ..QueryOptions::default()
            };
            let expr = parse_query(query).unwrap();
            optimized_expr(expr, &options, push_down_filters).to_string()
        };
        let query = r#"foo{x="y"} + baz{a="b"} * (1 + 2)"#;
        assert_eq!(
            rewrite(query, false, true),
            parse_query(query).unwrap().to_string()
        );
        assert_eq!(
            rewrite(query, true, true),
            r#"foo{a="b",x="y"} + baz{a="b",x="y"} * 3"#
        );
        assert_eq!(
            rewrite(query, true, false),
            r#"foo{x="y"} + baz{a="b"} * 3"#
        );
    }

    #[test]
    fn optimized_identity_arithmetic_matches_unoptimized_results() {
        let querier = MemorySeriesQuerier::new();
        let labels = crate::labels::Labels::new(vec![Label {
            name: "__name__".to_string(),
            value: "signed_zero".to_string(),
        }]);
        querier.add_sample(&labels, Sample::new(4_000_000, -0.0));
        let tsdb = PromqlQuerier::with_query_reader(Arc::new(querier));
        let query_time = UNIX_EPOCH + Duration::from_secs(4_000);

        for query in [
            "signed_zero + 0",
            "0 + signed_zero",
            "signed_zero * 1",
            "1 * signed_zero",
            "signed_zero / 1",
        ] {
            let unoptimized = tsdb
                .eval_query(
                    query,
                    Some(query_time),
                    &QueryOptions {
                        optimize_queries: false,
                        ..QueryOptions::default()
                    },
                )
                .expect("unoptimized query must evaluate");
            let optimized = tsdb
                .eval_query(
                    query,
                    Some(query_time),
                    &QueryOptions {
                        optimize_queries: true,
                        ..QueryOptions::default()
                    },
                )
                .expect("optimized query must evaluate");

            let (QueryValue::Vector(unoptimized), QueryValue::Vector(optimized)) =
                (unoptimized, optimized)
            else {
                panic!("{query} must return an instant vector");
            };
            assert_eq!(unoptimized.len(), 1, "{query}");
            assert_eq!(optimized.len(), 1, "{query}");
            assert_eq!(unoptimized[0].labels, optimized[0].labels, "{query}");
            assert!(
                unoptimized[0].labels.get("__name__").is_none(),
                "{query} must drop the metric name"
            );
            assert_eq!(
                unoptimized[0].value.to_bits(),
                optimized[0].value.to_bits(),
                "{query} must preserve the exact floating-point result"
            );
        }
    }

    /// The static optimizer's set-operator rewrites and filter push-down must not change a
    /// result. Each query here was rewritten, before, into one that answered differently:
    /// values from the other operand, series an `on(job)` let through, or an `absent()`
    /// whose regex matcher was taken for a label on its output.
    #[test]
    fn optimized_set_operators_match_unoptimized_results() {
        let querier = MemorySeriesQuerier::new();
        let add = |name: &str, pairs: &[(&str, &str)], value: f64| {
            let mut labels = vec![Label {
                name: "__name__".to_string(),
                value: name.to_string(),
            }];
            labels.extend(pairs.iter().map(|(n, v)| Label {
                name: n.to_string(),
                value: v.to_string(),
            }));
            querier.add_sample(
                &crate::labels::Labels::new(labels),
                Sample::new(4_000_000, value),
            );
        };
        add("foo", &[("job", "a"), ("inst", "1")], 1.0);
        add("foo", &[("job", "a"), ("inst", "2")], 2.0);
        add("foo", &[("job", "b"), ("inst", "4")], 4.0);
        add("bar", &[("job", "a"), ("inst", "1")], 10.0);
        add("bar", &[("job", "a"), ("inst", "3")], 30.0);
        add("bar", &[("job", "c"), ("inst", "5")], 50.0);
        add("lonely", &[], 7.0);
        let tsdb = PromqlQuerier::with_query_reader(Arc::new(querier));
        let at = Some(UNIX_EPOCH + Duration::from_secs(4_000));

        let answer = |query: &str, optimize_queries: bool| {
            let opts = QueryOptions {
                optimize_queries,
                ..QueryOptions::default()
            };
            let QueryValue::Vector(samples) = tsdb.eval_query(query, at, &opts).unwrap() else {
                panic!("{query}: expected a vector");
            };
            let mut rendered: Vec<String> = samples
                .iter()
                .map(|s| format!("{:?} {}", s.labels, s.value))
                .collect();
            rendered.sort();
            rendered
        };
        for query in [
            "foo and (bar and foo)",
            "(bar and foo) or foo",
            "(bar or foo) and foo",
            "(bar or on(job) foo) or foo",
            "foo or (bar and on(job) foo)",
            "foo and (bar or on(job) foo)",
            "(foo and bar) or on(job) foo",
            "foo and (foo and bar)",
            "(foo and bar) and foo",
            "(bar and foo) and foo",
            "foo or (foo and bar)",
            "foo or (bar and foo)",
            "(foo and on(job) bar) or foo",
            "(bar or foo) or foo",
            "foo and (foo or bar)",
            "foo and (bar or foo)",
            "(foo or on(job) bar) and foo",
            r#"lonely + absent(foo{job=~"x|y"})"#,
        ] {
            assert_eq!(answer(query, true), answer(query, false), "{query}");
        }
        // The absent() case answers at all: `lonely{}` + `{}` is one series.
        assert_eq!(answer(r#"lonely + absent(foo{job=~"x|y"})"#, true).len(), 1);
    }

    /// `count_values("job", …)` writes each value into `job`, so its input's `job` filters
    /// are not facts about its output. Taken as facts, they narrowed the other operand of
    /// `+ on(job)` to the input's jobs, and the match was lost: with the static optimizer on
    /// an instant query, and in the data-derived push-down on a range query.
    #[test]
    fn count_values_labels_are_not_facts_about_its_input() {
        let querier = MemorySeriesQuerier::new();
        let add = |name: &str, pairs: &[(&str, &str)], value: f64| {
            let mut labels = vec![Label {
                name: "__name__".to_string(),
                value: name.to_string(),
            }];
            labels.extend(pairs.iter().map(|(n, v)| Label {
                name: n.to_string(),
                value: v.to_string(),
            }));
            for t in [3_940_000, 4_000_000] {
                querier.add_sample(
                    &crate::labels::Labels::new(labels.clone()),
                    Sample::new(t, value),
                );
            }
        };
        add("up", &[("job", "api"), ("instance", "a")], 6.0);
        add("info_metric", &[("job", "6")], 1.0);
        add("info_metric", &[("job", "api")], 100.0);
        let tsdb = PromqlQuerier::with_query_reader(Arc::new(querier));
        let query = r#"count_values without(instance)("job", up{job="api"}) + on(job) info_metric"#;
        let at = UNIX_EPOCH + Duration::from_secs(4_000);

        for optimize_queries in [false, true] {
            let opts = QueryOptions {
                optimize_queries,
                ..QueryOptions::default()
            };
            let QueryValue::Vector(v) = tsdb.eval_query(query, Some(at), &opts).unwrap() else {
                panic!("expected a vector");
            };
            assert_eq!(v.len(), 1, "optimize {optimize_queries}: {v:?}");
            assert_eq!(v[0].value, 2.0);
            let range = tsdb
                .eval_query_range(
                    query,
                    at - Duration::from_secs(60)..=at,
                    Duration::from_secs(60),
                    &opts,
                )
                .unwrap();
            assert_eq!(
                range.len(),
                1,
                "range, optimize {optimize_queries}: {range:?}"
            );
        }
    }

    /// An instant vector answers in label order, as a range result does, so the same query
    /// answers alike on every node and after a restart; a query that orders its own result
    /// (`sort_desc`, `topk`) keeps that order.
    #[test]
    fn instant_vectors_answer_in_label_order_unless_the_query_orders_them() {
        let querier = MemorySeriesQuerier::new();
        for (i, value) in [(3, 1.0), (1, 3.0), (2, 2.0), (5, 5.0), (4, 4.0)] {
            let labels = crate::labels::Labels::new(vec![
                Label {
                    name: "__name__".to_string(),
                    value: "o".to_string(),
                },
                Label {
                    name: "i".to_string(),
                    value: i.to_string(),
                },
            ]);
            querier.add_sample(&labels, Sample::new(4_000_000, value));
        }
        let tsdb = PromqlQuerier::with_query_reader(Arc::new(querier));
        let at = Some(UNIX_EPOCH + Duration::from_secs(4_000));
        let order = |query: &str| -> Vec<String> {
            let QueryValue::Vector(v) = tsdb
                .eval_query(query, at, &QueryOptions::default())
                .unwrap()
            else {
                panic!("expected a vector");
            };
            v.iter()
                .map(|s| s.labels.get("i").unwrap().to_string())
                .collect()
        };
        for query in ["o", "o * 2", "abs(o)"] {
            assert_eq!(order(query), ["1", "2", "3", "4", "5"], "{query}");
        }
        assert_eq!(order("sort_desc(o)"), ["5", "4", "1", "2", "3"]);
        assert_eq!(order("sort(o)"), ["3", "2", "1", "4", "5"]);
        assert_eq!(order("topk(2, o)").len(), 2);
    }

    #[test]
    fn optimized_range_evaluation_matches_unoptimized_results() {
        let querier = MemorySeriesQuerier::new();
        let labels = crate::labels::Labels::new(vec![Label {
            name: "__name__".to_string(),
            value: "range_metric".to_string(),
        }]);
        for timestamp in [4_000_000, 4_001_000] {
            querier.add_sample(&labels, Sample::new(timestamp, -0.0));
        }
        let tsdb = PromqlQuerier::with_query_reader(Arc::new(querier));
        let start = UNIX_EPOCH + Duration::from_secs(4_000);
        let end = UNIX_EPOCH + Duration::from_secs(4_001);
        let step = Duration::from_secs(1);

        let unoptimized = tsdb
            .eval_query_range(
                "range_metric + (1 - 1)",
                start..=end,
                step,
                &QueryOptions {
                    optimize_queries: false,
                    ..QueryOptions::default()
                },
            )
            .expect("unoptimized range query must evaluate");
        let optimized = tsdb
            .eval_query_range(
                "range_metric + (1 - 1)",
                start..=end,
                step,
                &QueryOptions {
                    optimize_queries: true,
                    ..QueryOptions::default()
                },
            )
            .expect("optimized range query must evaluate");

        assert_eq!(unoptimized.len(), 1);
        assert_eq!(optimized.len(), 1);
        assert_eq!(unoptimized[0].labels, optimized[0].labels);
        assert!(unoptimized[0].labels.get("__name__").is_none());
        assert_eq!(unoptimized[0].samples.len(), optimized[0].samples.len());
        for (unoptimized, optimized) in unoptimized[0].samples.iter().zip(&optimized[0].samples) {
            assert_eq!(unoptimized.timestamp, optimized.timestamp);
            assert_eq!(unoptimized.value.to_bits(), optimized.value.to_bits());
        }
    }

    #[test]
    fn eval_query_should_return_instant_vector() {
        let tsdb = create_tsdb_with_data();
        let query_time = UNIX_EPOCH + Duration::from_secs(4100);

        let opts = QueryOptions::default();
        let result = tsdb
            .eval_query("http_requests", Some(query_time), &opts)
            .unwrap();
        let mut samples = match result {
            QueryValue::Vector(samples) => samples,
            other => panic!("expected Vector, got {:?}", other),
        };
        samples.sort_by(|a, b| {
            a.labels
                .metric_name()
                .cmp(b.labels.metric_name())
                .then_with(|| a.labels.get("env").cmp(&b.labels.get("env")))
        });

        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0].labels.get("env"), Some("prod"));
        assert_eq!(samples[0].value, 42.0);
        assert_eq!(samples[1].labels.get("env"), Some("staging"));
        assert_eq!(samples[1].value, 10.0);
    }

    #[test]
    fn eval_query_should_respect_lookback_delta() {
        // Sample at t=4000s, query at t=4100s (100s later).
        // Default 5m lookback finds it; 10s lookback should not.
        let tsdb = create_tsdb_with_data();
        let query_time = UNIX_EPOCH + Duration::from_secs(4100);

        let wide = QueryOptions::default(); // 5m
        let results = tsdb
            .eval_query("http_requests", Some(query_time), &wide)
            .unwrap()
            .into_matrix()
            .unwrap();
        assert_eq!(results.len(), 2);

        let narrow = QueryOptions {
            lookback_delta: Duration::from_secs(10),
            ..QueryOptions::default()
        };
        let results = tsdb
            .eval_query("http_requests", Some(query_time), &narrow)
            .unwrap()
            .into_matrix()
            .unwrap();
        assert_eq!(
            results.len(),
            0,
            "10s lookback should miss samples 100s ago"
        );
    }

    #[test]
    fn eval_query_range_should_respect_lookback_delta() {
        // Same idea but for range queries: narrow lookback → no results.
        let tsdb = create_tsdb_with_data();
        let start = UNIX_EPOCH + Duration::from_secs(4100);
        let end = start;
        let step = Duration::from_secs(60);

        let wide = QueryOptions::default();
        let results = tsdb
            .eval_query_range("http_requests", start..=end, step, &wide)
            .unwrap();
        assert_eq!(results.len(), 2);

        let narrow = QueryOptions {
            lookback_delta: Duration::from_secs(10),
            ..QueryOptions::default()
        };
        let results = tsdb
            .eval_query_range("http_requests", start..=end, step, &narrow)
            .unwrap();
        assert!(
            results.is_empty(),
            "10s lookback should miss samples 100s ago"
        );
    }

    #[test]
    fn eval_query_should_return_scalar() {
        let tsdb = create_tsdb();
        let query_time = UNIX_EPOCH + Duration::from_secs(100);

        let opts = QueryOptions::default();
        let result = tsdb.eval_query("1+1", Some(query_time), &opts).unwrap();

        match result {
            QueryValue::Scalar {
                timestamp_ms,
                value,
            } => {
                assert_eq!(value, 2.0);
                assert_eq!(
                    timestamp_ms,
                    duration_ms(query_time.duration_since(UNIX_EPOCH).unwrap())
                );
            }
            other => panic!("expected Scalar, got {:?}", other),
        }
    }

    /// `max_series` (`ts-promql-max-response-series`) bounds what a query returns and
    /// `max_selector_series` (`ts-promql-max-series-per-selector`) what each of its reads
    /// returns: `sum(wide)` over more series than the result may hold is one series.
    #[test]
    fn the_result_cap_bounds_results_and_the_selector_cap_bounds_reads() {
        let querier = MemorySeriesQuerier::new();
        for i in 0..50 {
            let labels = crate::labels::Labels::new(vec![
                Label {
                    name: "__name__".to_string(),
                    value: "wide".to_string(),
                },
                Label {
                    name: "i".to_string(),
                    value: i.to_string(),
                },
            ]);
            querier.add_sample(&labels, Sample::new(4_000_000, 1.0));
        }
        let tsdb = PromqlQuerier::with_query_reader(Arc::new(querier));
        let time = UNIX_EPOCH + Duration::from_secs(4_000);
        let limits = |max_series, max_selector_series| QueryOptions {
            max_series,
            max_selector_series,
            ..QueryOptions::default()
        };
        let instant = |query: &str, opts: QueryOptions| tsdb.eval_query(query, Some(time), &opts);
        let range = |query: &str, opts: QueryOptions| {
            tsdb.eval_query_range(
                query,
                time..=time + Duration::from_secs(60),
                Duration::from_secs(30),
                &opts,
            )
        };

        // Fifty series in, one out: within a result cap of ten.
        match instant("sum(wide)", limits(10, 0)).unwrap() {
            QueryValue::Vector(samples) => assert_eq!(samples[0].value, 50.0),
            other => panic!("expected a vector, got {other:?}"),
        }
        assert_eq!(range("count(wide)", limits(10, 0)).unwrap().len(), 1);

        // Fifty series out: past it.
        for err in [
            instant("wide", limits(10, 0)).unwrap_err(),
            range("wide", limits(10, 0)).map(drop).unwrap_err(),
        ] {
            assert!(err.to_string().contains(MAX_SERIES_ERROR_MSG), "{err}");
        }

        // A read of fifty series, whatever the query returns: at the selector cap, and past it.
        assert!(instant("sum(wide)", limits(0, 50)).is_ok());
        for err in [
            instant("sum(wide)", limits(0, 49)).unwrap_err(),
            range("sum(wide)", limits(0, 49)).map(drop).unwrap_err(),
        ] {
            assert!(
                err.to_string().contains(MAX_SELECTOR_SERIES_ERROR_MSG),
                "{err}"
            );
        }
    }

    /// `max_points_per_series` (`ts-promql-max-points-per-timeseries`) is Prometheus'
    /// resolution limit: points a range query returns per series, checked on its steps. It
    /// used to cap the raw samples each read examined too, so a limit sized for a dashboard
    /// refused `rate(m[1d])` on 1 s data however few steps the query had.
    #[test]
    fn the_point_limit_bounds_output_steps_not_raw_samples() {
        let querier = MemorySeriesQuerier::new();
        let labels = crate::labels::Labels::new(vec![Label {
            name: "__name__".to_string(),
            value: "dense".to_string(),
        }]);
        // One sample a second for 200 s.
        for i in 0..200 {
            querier.add_sample(&labels, Sample::new(1_000_000 + i * 1_000, i as f64));
        }
        let tsdb = PromqlQuerier::with_query_reader(Arc::new(querier));
        let opts = QueryOptions {
            max_points_per_series: Some(10),
            ..QueryOptions::default()
        };
        let at = |secs| UNIX_EPOCH + Duration::from_secs(secs);

        // 150 raw samples per window, one output point: within a limit of 10.
        let rate = tsdb.eval_query("rate(dense[150s])", Some(at(1_199)), &opts);
        assert!(
            matches!(rate, Ok(QueryValue::Vector(ref v)) if v.len() == 1),
            "{rate:?}"
        );
        let range = tsdb
            .eval_query_range(
                "rate(dense[150s])",
                at(1_190)..=at(1_199),
                Duration::from_secs(1),
                &opts,
            )
            .unwrap();
        assert_eq!(range[0].samples.len(), 10);

        // Eleven steps: past it.
        let err = tsdb
            .eval_query_range(
                "rate(dense[150s])",
                at(1_189)..=at(1_199),
                Duration::from_secs(1),
                &opts,
            )
            .unwrap_err();
        assert!(err.to_string().contains("points"), "{err}");
    }

    fn instant_vector(tsdb: &PromqlQuerier, query: &str, secs: u64) -> Vec<InstantSample> {
        let time = UNIX_EPOCH + Duration::from_secs(secs);
        match tsdb.eval_query(query, Some(time), &QueryOptions::default()) {
            Ok(QueryValue::Vector(samples)) => samples,
            other => panic!("{query}: expected a vector, got {other:?}"),
        }
    }

    /// Prometheus forces an instant query's samples to the evaluation time, whatever
    /// the time of the underlying sample: the documented contract of `TS.QUERY`.
    #[test]
    fn instant_vector_samples_carry_the_evaluation_time() {
        let tsdb = create_tsdb_with_data();
        for query in [
            "http_requests",
            "http_requests offset 50s",
            "http_requests @ 4000",
            "abs(http_requests)",
            "-http_requests",
            "http_requests > 0",
            "http_requests * on(env) http_requests",
            "sort(http_requests)",
            r#"label_replace(http_requests, "x", "y", "", "")"#,
            "sum by (env) (http_requests)",
        ] {
            let samples = instant_vector(&tsdb, query, 4_100);
            assert_eq!(samples.len(), 2, "{query}");
            for sample in samples {
                assert_eq!(sample.timestamp_ms, 4_100_000, "{query}");
            }
        }
    }

    /// `timestamp()` reports a sample's own time only for a bare vector selector;
    /// any other argument was computed at the evaluation time, as in Prometheus.
    #[test]
    fn timestamp_reports_the_sample_time_only_for_a_bare_selector() {
        let tsdb = create_tsdb_with_data();
        for (query, expected) in [
            ("timestamp(http_requests)", 4_000.0),
            ("timestamp((http_requests))", 4_000.0),
            ("timestamp(http_requests @ 4000)", 4_000.0),
            ("timestamp(abs(http_requests))", 4_100.0),
            ("timestamp(http_requests > 0)", 4_100.0),
            ("timestamp(-http_requests)", 4_100.0),
            ("timestamp(timestamp(http_requests))", 4_100.0),
        ] {
            let samples = instant_vector(&tsdb, query, 4_100);
            assert_eq!(samples.len(), 2, "{query}");
            for sample in samples {
                assert_eq!(sample.value, expected, "{query}");
                assert_eq!(sample.timestamp_ms, 4_100_000, "{query}");
            }
        }

        // The same rule at every step of a range query.
        let start = UNIX_EPOCH + Duration::from_secs(4_060);
        let end = UNIX_EPOCH + Duration::from_secs(4_120);
        for (query, sample_time) in [
            ("timestamp(http_requests)", true),
            ("timestamp(abs(http_requests))", false),
        ] {
            let series = tsdb
                .eval_query_range(
                    query,
                    start..=end,
                    Duration::from_secs(30),
                    &QueryOptions::default(),
                )
                .unwrap();
            assert_eq!(series.len(), 2, "{query}");
            for s in series {
                assert_eq!(s.samples.len(), 3, "{query}");
                for point in s.samples {
                    let expected = if sample_time {
                        4_000.0
                    } else {
                        point.timestamp as f64 / 1000.0
                    };
                    assert_eq!(point.value, expected, "{query} at {}", point.timestamp);
                }
            }
        }
    }

    /// Under 1 KiB of text and no data: each level doubles the label, so 30 levels asked
    /// for 8 GiB, and the server aborted on the failed allocation before the limit.
    #[test]
    fn eval_query_refuses_a_label_doubled_past_the_limit() {
        let mut query = r#"label_replace(vector(1), "a", "xxxxxxxx", "", "")"#.to_string();
        for _ in 0..30 {
            query = format!(r#"label_join({query}, "a", "", "a", "a")"#);
        }
        let query = format!("count({query})");
        assert!(query.len() < 1024);

        let started = std::time::Instant::now();
        let err = create_tsdb()
            .eval_query(&query, None, &QueryOptions::default())
            .expect_err("the doubled label must be refused");
        assert!(
            err.to_string()
                .contains("label_join(): the value of label \"a\" would be longer than"),
            "unexpected error: {err}"
        );
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn eval_query_should_return_error_for_invalid_query() {
        let tsdb = create_tsdb();

        let opts = QueryOptions::default();
        let result = tsdb.eval_query("invalid{", None, &opts);

        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), QueryError::InvalidQuery(_)));
    }

    #[test]
    fn eval_query_range_should_return_range_samples() {
        let tsdb = create_tsdb_with_data();
        let start = UNIX_EPOCH + Duration::from_secs(4000);
        let end = UNIX_EPOCH + Duration::from_secs(4000);
        let step = Duration::from_secs(60);

        let opts = QueryOptions::default();
        let mut results = tsdb
            .eval_query_range("http_requests", start..=end, step, &opts)
            .unwrap();
        results.sort_by(|a, b| a.labels.get("env").cmp(&b.labels.get("env")));

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].labels.get("env"), Some("prod"));
        assert!(!results[0].samples.is_empty());
        assert_eq!(results[1].labels.get("env"), Some("staging"));
    }

    /// The parallel sort orders a slice past the sequential cutoff exactly as the
    /// sequential sort does, and leaves a short one to it.
    #[test]
    fn par_sort_matches_sequential_sort() {
        for len in [0, 1, PAR_SORT_MIN_LEN, PAR_SORT_MIN_LEN * 5 + 3] {
            // A scrambled permutation with repeats: a large stride modulo a prime.
            let mut v: Vec<u64> = (0..len as u64).map(|i| (i * 7_919) % 10_007).collect();
            let mut expected = v.clone();
            expected.sort_unstable();
            par_sort_unstable_by(&mut v, &|a: &u64, b: &u64| a.cmp(b));
            assert_eq!(v, expected, "len {len}");
        }
    }

    /// Range results come back sorted by labels, as Prometheus returns them, not in the
    /// series map's random iteration order.
    #[test]
    fn eval_query_range_sorts_series_by_labels() {
        let querier = MemorySeriesQuerier::new();
        let mut label_sets: Vec<Vec<(String, String)>> = (0..30)
            .map(|i| {
                let mut pairs = vec![
                    ("__name__".to_string(), format!("m{}", i % 3)),
                    ("host".to_string(), format!("h{:02}", (i * 7) % 30)),
                ];
                if i % 4 == 0 {
                    pairs.push(("zone".to_string(), "a".to_string()));
                }
                pairs
            })
            .collect();
        // A set that is a prefix of another sorts first.
        label_sets.push(vec![("__name__".to_string(), "m0".to_string())]);
        for pairs in &label_sets {
            let pairs: Vec<(&str, &str)> = pairs
                .iter()
                .map(|(n, v)| (n.as_str(), v.as_str()))
                .collect();
            querier.add_sample(
                &crate::labels::Labels::from_pairs(&pairs),
                Sample::new(1000, 1.0),
            );
        }
        let tsdb = PromqlQuerier::with_query_reader(Arc::new(querier));

        let at = UNIX_EPOCH + Duration::from_secs(1);
        let results = tsdb
            .eval_query_range(
                r#"{__name__=~"m.*"}"#,
                at..=at,
                Duration::from_secs(60),
                &QueryOptions::default(),
            )
            .unwrap();
        assert_eq!(results.len(), label_sets.len());
        for pair in results.windows(2) {
            assert!(
                pair[0].labels < pair[1].labels,
                "{} came before {}",
                pair[0].labels,
                pair[1].labels
            );
        }
        assert_eq!(
            results[0].labels.iter().count(),
            1,
            "the shortest m0 set sorts first"
        );
    }

    #[test]
    fn eval_query_range_should_return_scalar() {
        let tsdb = create_tsdb();
        let start = UNIX_EPOCH + Duration::from_secs(100);
        let end = UNIX_EPOCH + Duration::from_secs(160);
        let step = Duration::from_secs(60);

        let opts = QueryOptions::default();
        let results = tsdb
            .eval_query_range("1+1", start..=end, step, &opts)
            .unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].labels.metric_name(), "");
        assert_eq!(results[0].samples.len(), 2); // two steps: 100s and 160s
        assert_eq!(results[0].samples[0].value, 2.0);
        assert_eq!(results[0].samples[1].value, 2.0);
    }

    #[test]
    fn eval_query_range_vector_samples_use_step_timestamps() {
        let tsdb = create_tsdb_with_data();
        let start = UNIX_EPOCH + Duration::from_secs(4100);
        let end = UNIX_EPOCH + Duration::from_secs(4220);
        let step = Duration::from_secs(60);

        let opts = QueryOptions::default();
        let mut results = tsdb
            .eval_query_range("http_requests", start..=end, step, &opts)
            .unwrap();
        results.sort_by(|a, b| a.labels.get("env").cmp(&b.labels.get("env")));

        assert_eq!(results.len(), 2);
        for rs in results {
            let mut ts: Vec<_> = rs.samples.into_iter().map(|s| s.timestamp).collect();
            ts.sort_unstable();
            assert_eq!(ts, vec![4_100_000, 4_160_000, 4_220_000]);
        }
    }

    #[test]
    fn eval_query_range_should_return_error_for_invalid_query() {
        let tsdb = create_tsdb();
        let start = UNIX_EPOCH + Duration::from_secs(100);
        let end = UNIX_EPOCH + Duration::from_secs(200);

        let opts = QueryOptions::default();
        let result = tsdb.eval_query_range("invalid{", start..=end, Duration::from_secs(60), &opts);

        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), QueryError::InvalidQuery(_)));
    }

    // -----------------------------------------------------------------------
    // Offset / @ modifier tests (preloading)
    // -----------------------------------------------------------------------

    #[test]
    fn eval_query_with_offset_should_load_correct_bucket() {
        // Data at 4000s (bucket hour-60: 3600–7199s).
        // Query at 7600s with offset 1h → effective time = 4000s.
        let tsdb = create_tsdb_with_data();
        let query_time = UNIX_EPOCH + Duration::from_secs(7600);
        let opts = QueryOptions::default();

        let result = tsdb
            .eval_query("http_requests offset 1h", Some(query_time), &opts)
            .unwrap();
        let samples = result.into_matrix().unwrap();
        assert_eq!(samples.len(), 2, "offset 1h should find data at 4000s");
    }

    #[test]
    fn eval_query_range_with_offset_crossing_bucket() {
        // Data at 4000s. Range [7600,7660] with offset 1h → effective [4000,4060].
        let tsdb = create_tsdb_with_data();
        let start = UNIX_EPOCH + Duration::from_secs(7600);
        let end = UNIX_EPOCH + Duration::from_secs(7660);
        let step = Duration::from_secs(60);
        let opts = QueryOptions::default();

        let results = tsdb
            .eval_query_range("http_requests offset 1h", start..=end, step, &opts)
            .unwrap();
        assert!(!results.is_empty(), "offset range query should find data");
        for rs in &results {
            assert!(!rs.samples.is_empty());
        }
    }

    #[test]
    fn eval_query_with_offset_before_epoch_should_not_error() {
        // Query at 100s with offset 1h → effective time = -3500s (before epoch).
        let querier = Arc::new(MemorySeriesQuerier::new());
        let tsdb = PromqlQuerier::with_query_reader(querier);
        let query_time = UNIX_EPOCH + Duration::from_secs(100);
        let opts = QueryOptions::default();

        let result = tsdb
            .eval_query("up offset 1h", Some(query_time), &opts)
            .unwrap();
        let samples = result.into_matrix().unwrap();
        assert!(
            samples.is_empty(),
            "before-epoch offset should return empty"
        );
    }

    #[test]
    fn eval_query_range_with_at_before_epoch_should_not_error() {
        // `@ 0 offset 1h` pins evaluation to t=0, then offset pushes to -3600.
        let tsdb = create_tsdb();
        let start = UNIX_EPOCH + Duration::from_secs(1000);
        let end = UNIX_EPOCH + Duration::from_secs(2000);
        let step = Duration::from_secs(60);
        let opts = QueryOptions::default();

        let results = tsdb
            .eval_query_range("up @ 0 offset 1h", start..=end, step, &opts)
            .unwrap();
        assert!(
            results.is_empty() || results.iter().all(|rs| rs.samples.is_empty()),
            "@ 0 offset 1h should return empty matrix"
        );
    }

    #[test]
    fn eval_query_range_with_at_end_should_load_correct_bucket() {
        // Data at 4000s. Range [4000,8000]. `@ end()` pins to 8000s.
        // With the default 5m lookback, the sample at 4000s is within range from 8000.
        // Actually, @ end() pins evaluation to t=8000 for each step, but
        // lookback only covers 5min=300s. Data at 4000s is 4000s before 8000s,
        // so it won't be found by lookback. Let's use a range where @ end()
        // helps: range [3900,4100], data at 4000s, `@ end()` pins to 4100s,
        // lookback 5min covers it.
        let tsdb = create_tsdb_with_data();
        let start = UNIX_EPOCH + Duration::from_secs(3900);
        let end = UNIX_EPOCH + Duration::from_secs(4100);
        let step = Duration::from_secs(60);
        let opts = QueryOptions::default();

        let results = tsdb
            .eval_query_range("http_requests @ end()", start..=end, step, &opts)
            .unwrap();
        assert!(!results.is_empty(), "@ end() should find data");
        // All steps should see the same sample (pinned to end)
        for rs in &results {
            assert!(!rs.samples.is_empty());
        }
    }
}
