#[cfg(test)]
mod tests {
    use crate::promql::optimizer::filter_pushdown::{
        PUSHDOWN_WORK_BUDGET, WrittenFilters, get_common_label_filters_with,
        push_down_binary_op_filters_in_place, pushdown_filters_within,
    };
    use crate::promql::optimizer::optimize_expr;
    use promql_parser::label::{Matcher, Matchers};
    use promql_parser::parser::{Expr, parse};
    use rstest::rstest;
    use std::borrow::Cow;

    fn get_common_label_filters(e: &Expr) -> Vec<Matcher> {
        get_common_label_filters_with(e, &WrittenFilters)
    }

    /// Push `common_filters` into a copy of `expr`, which stands for one
    /// operand of a binary operation. A bare selector is left alone: the
    /// push-down only ever reaches one through an enclosing node.
    fn pushdown_binary_op_filters(expr: &Expr, common_filters: Vec<Matcher>) -> Cow<'_, Expr> {
        let pushable = matches!(
            expr,
            Expr::Call(_)
                | Expr::Binary(_)
                | Expr::Aggregate(_)
                | Expr::Paren(_)
                | Expr::Subquery(_)
                | Expr::Unary(_)
        );
        if common_filters.is_empty() || !pushable {
            return Cow::Borrowed(expr);
        }
        let mut copy = expr.clone();
        push_down_binary_op_filters_in_place(&mut copy, &common_filters);
        Cow::Owned(copy)
    }

    fn parse_selector(q: &str) -> Expr {
        parse(q).unwrap_or_else(|e| panic!("unexpected error in parse({}): {:?}", q, e))
    }

    #[test]
    fn test_optimize_simple() {
        validate_optimized("foo", "foo");
    }

    #[rstest]
    #[case("foo", r#"{a="b"}"#, r#"foo"#)]
    #[case(
        r#"round(rate(x[5m] offset -1h)) + 123 / {a="b"}"#,
        r#"{x="y"}"#,
        r#"round(rate(x{x="y"}[5m] offset -1h)) + 123 / {a="b", x="y"}"#
    )]
    #[case(r#"(foo[1h:5m])"#, r#"{a="b"}"#, r#"(foo{a="b"}[1h:5m])"#)]
    #[case(
        r#"foo + bar{x="y"}"#,
        r#"{c="d",a="b"}"#,
        r#"foo{a="b", c="d"} + bar{a="b", c="d", x="y"}"#
    )]
    #[case("sum(x)", r#"{a="b"}"#, "sum(x)")]
    #[case(r#"foo or bar"#, r#"{a="b"}"#, r#"foo{a="b"} or bar{a="b"}"#)]
    #[case(r#"foo or on(x) bar"#, r#"{a="b"}"#, r#"foo or on (x) bar"#)]
    #[case(
        r#"foo == on(x) group_LEft bar"#,
        r#"{a="b"}"#,
        r#"foo{a="b"} == on (x) group_left () bar"#
    )]
    #[case(
        r#"foo{x="y"} > ignoRIng(x) group_left(abc) bar"#,
        r#"{a="b"}"#,
        r#"foo{a="b", x="y"} > ignoring (x) group_left (abc) bar{a="b"}"#
    )]
    #[case(
        r#"foo{x="y"} >bool ignoring(x) group_right(abc,def) bar"#,
        r#"{a="b"}"#,
        r#"foo{a="b", x="y"} > bool ignoring (x) group_right (abc, def) bar{a="b"}"#
    )]
    #[case(
        r#"foo * ignoring(x) bar"#,
        r#"{a="b"}"#,
        r#"foo{a="b"} * ignoring (x) bar{a="b"}"#
    )]
    // Whatever the left operand drops for its own subtree, the right operand
    // still receives in full: the two are siblings.
    #[case(
        r#"label_replace(foo, "c", "$1", "x", "(.*)") + bar"#,
        r#"{a="b",c="d"}"#,
        r#"label_replace(foo{a="b"}, "c", "$1", "x", "(.*)") + bar{a="b", c="d"}"#
    )]
    #[case(
        r#"count_values("v", foo) + bar"#,
        r#"{v="1"}"#,
        r#"count_values("v", foo) + bar{v="1"}"#
    )]
    #[case(
        r#"(foo * on(x) group_left bar) + baz"#,
        r#"{x="1",y="2"}"#,
        r#"(foo{x="1", y="2"} * on (x) group_left () bar{x="1"}) + baz{x="1", y="2"}"#
    )]
    #[case(
        r#"foo{f1!~"x"} UNLEss bar{f2=~"y.+"}"#,
        r#"{a="b",x=~"y"}"#,
        r#"foo{a="b", f1!~"x", x=~"y"} unless bar{a="b", f2=~"y.+", x=~"y"}"#
    )]
    #[case(
        r#"a / sum(x)"#,
        r#"{a="b",c=~"foo|bar"}"#,
        r#"a{a="b", c=~"foo|bar"} / sum(x)"#
    )]
    #[case(
        // `scalar(foo)` has no labels to narrow: filtering `foo` would change
        // the scalar's value, not prune series.
        r#"scalar(foo)+bar"#,
        r#"{a="b"}"#,
        r#"scalar(foo) + bar{a="b"}"#
    )]
    #[case(
        r#"{a="b"} + on() group_left() {c="d"}"#,
        r#"{a="b"}"#,
        r#"{a="b"} + on () group_left () {c="d"}"#
    )]
    fn test_pushdown_binary_op_filters(
        #[case] q: &str,
        #[case] filters: &str,
        #[case] result_expected: &str,
    ) {
        let expr = parse_selector(q);
        let orig = expr.to_string();
        let filters_expr = parse_selector(filters);
        match filters_expr {
            Expr::VectorSelector(me) => {
                if me.matchers.or_matchers.len() > 1 {
                    panic!("filters={} mustn't contain 'or'", filters)
                }

                let lfs = me.matchers.matchers;

                let result_expr = pushdown_binary_op_filters(&expr, lfs);
                let expected_expr = parse(result_expected).expect("parse error in test");
                let result = result_expr.to_string();
                assert_eq!(
                    result_expr.as_ref(),
                    &expected_expr,
                    "pushdown_binary_op_filters({}, {});\nwant: {},\ngot: {}",
                    q,
                    filters,
                    result_expected,
                    result
                );
                // Verify that the original e didn't change after pushdown_binary_op_filters() call
                let s = expr.to_string();
                assert_eq!(
                    s, orig,
                    "the original expression has been changed;\ngot\n{}\nwant\n{}",
                    s, orig
                )
            }
            _ => {
                panic!(
                    "filters={} must be a metrics expression; got {}",
                    filters, filters_expr
                )
            }
        }
    }

    #[rstest]
    #[case("foo", "")]
    #[case(r#"{__name__="foo"}"#, "")]
    #[case(r#"{__name__=~"bar"}"#, "")]
    #[case(r#"{__name__=~"a|b",x="y"}"#, r#"{x="y"}"#)]
    #[case(r#"foo{c!="d",a="b"}"#, r#"{a="b",c!="d"}"#)]
    #[case(r#"1+foo"#, "")]
    #[case(r#"foo + bar{a="b"}"#, r#"{a="b"}"#)]
    #[case(r#"foo + bar / baz{a="b"}"#, r#"{a="b"}"#)]
    #[case(r#"foo{x!="y"} + bar / baz{a="b"}"#, r#"{a="b",x!="y"}"#)]
    #[case(
        r#"foo{x!="y"} + bar{x=~"a|b",q!~"we|rt"} / baz{a="b"}"#,
        r#"{a="b",q!~"we|rt",x!="y",x=~"a|b"}"#
    )]
    #[case(r#"{a="b"} + on() {c="d"}"#, "")]
    #[case(r#"{a="b"} + on() group_left() {c="d"}"#, r#"{a="b"}"#)]
    #[case(r#"{a="b"} + on(a) group_left() {c="d"}"#, r#"{a="b"}"#)]
    #[case(r#"{a="b"} + on(c) group_left() {c="d"}"#, r#"{a="b",c="d"}"#)]
    #[case(r#"{a="b"} + on(a,c) group_left() {c="d"}"#, r#"{a="b",c="d"}"#)]
    #[case(r#"{a="b"} + on(d) group_left() {c="d"}"#, r#"{a="b"}"#)]
    // A label named in the group clause is taken from the "one" side: a filter
    // on it from the "many" side holds only when the label is matched on too.
    #[case(r#"{a="b"} + on(c) group_left(a) {c="d"}"#, r#"{c="d"}"#)]
    #[case(r#"{a="b"} + on() group_left(a) {c="d"}"#, "")]
    #[case(r#"{a="b"} + ignoring(a) group_left(a) {c="d"}"#, r#"{c="d"}"#)]
    #[case(r#"{a="b"} + ignoring(x) group_left(a) {c="d"}"#, r#"{a="b",c="d"}"#)]
    #[case(r#"{a="b"} + on(a) group_right(c) {c="d"}"#, r#"{a="b"}"#)]
    #[case(r#"{a="b"} + ignoring(c) group_right(c) {c="d"}"#, r#"{a="b"}"#)]
    #[case(r#"{a="b"} + ignoring(x) group_right(c) {c="d"}"#, r#"{a="b",c="d"}"#)]
    // The one side's filters on a group-clause label hold for the result,
    // which takes that label from it; its other unmatched labels do not reach
    // the result at all.
    #[case(
        r#"{a="b"} + on(c) group_left(e) {c="d",e="f"}"#,
        r#"{a="b",c="d",e="f"}"#
    )]
    #[case(r#"{a="b"} + on(c) group_left(e) {c="d",g="h"}"#, r#"{a="b",c="d"}"#)]
    #[case(
        r#"{a="b",e="x"} + on(c) group_left(e) {c="d",e="f"}"#,
        r#"{a="b",c="d",e="f"}"#
    )]
    #[case(
        r#"{a="z"} + ignoring(a) group_left(a) {a="y",c="d"}"#,
        r#"{a="y",c="d"}"#
    )]
    #[case(r#"{a="b",e="f"} + on(c) group_right(a) {c="d"}"#, r#"{a="b",c="d"}"#)]
    #[case(r#"{a="b"} + on() group_right(s) {c="d"}"#, r#"{c="d"}"#)]
    #[case(r#"{a="b"} + On(a) groUp_right() {c="d"}"#, r#"{a="b",c="d"}"#)]
    #[case(r#"{a="b"} + on(c) group_right() {c="d"}"#, r#"{c="d"}"#)]
    #[case(r#"{a="b"} + on(a,c) group_right() {c="d"}"#, r#"{a="b",c="d"}"#)]
    #[case(r#"{a="b"} + on(d) group_right() {c="d"}"#, r#"{c="d"}"#)]
    #[case(r#"{a="b"} or {c="d"}"#, "")]
    #[case(r#"{a="b",x="y"} or {x="y",c="d"}"#, r#"{x="y"}"#)]
    #[case(r#"{a="b",x="y"} Or on() {x="y",c="d"}"#, "")]
    #[case(r#"{a="b",x="y"} Or on(a) {x="y",c="d"}"#, "")]
    #[case(r#"{a="b",x="y"} Or on(x) {x="y",c="d"}"#, r#"{x="y"}"#)]
    #[case(r#"{a="b",x="y"} Or on(x,y) {x="y",c="d"}"#, r#"{x="y"}"#)]
    #[case(r#"{a="b",x="y"} Or on(y) {x="y",c="d"}"#, "")]
    #[case(
        r#"(foo{a="b"} + bar{c="d"}) or (baz{x="y"} <= x{a="b"})"#,
        r#"{a="b"}"#
    )]
    #[case(r#"{a="b"} unless {c="d"}"#, r#"{a="b"}"#)]
    #[case(r#"{a="b"} unless on() {c="d"}"#, "")]
    #[case(r#"{a="b"} unLess on(a) {c="d"}"#, r#"{a="b"}"#)]
    #[case(r#"{a="b"} unless on(c) {c="d"}"#, "")]
    #[case(r#"{a="b"} unless on(a,c) {c="d"}"#, r#"{a="b"}"#)]
    #[case(r#"{a="b"} Unless on(x) {c="d"}"#, "")]
    // A scalar-valued operand carries no labels, whatever its argument matches.
    #[case(r#"scalar(c{x="1"})"#, "")]
    #[case(r#"a{y="2"} * scalar(c{x="1"})"#, r#"{y="2"}"#)]
    // `fill()` emits series from either side alone: only shared filters hold.
    #[case(r#"a{x="1",z="3"} + fill(0) b{y="2",z="3"}"#, r#"{z="3"}"#)]
    // common filters for 'or' filters
    #[case(r#"{a="b" or c="d",a="b"}"#, r#"{a="b"}"#)]
    #[case(r#"{a="b",c="d" or c="d",a="b"}"#, r#"{a="b",c="d"}"#)]
    #[case(r#"foo{x="y",a="b",c="d" or c="d",a="b"}"#, r#"{a="b",c="d"}"#)]
    fn test_get_common_label_filters(#[case] q: &str, #[case] result_expected: &str) {
        let e = parse_selector(q);
        let expr = optimize_expr(e);

        let mut lfs = get_common_label_filters(&expr);
        lfs.sort_by(|a, b| a.name.cmp(&b.name));
        let inner = promql_parser::parser::ast::VectorSelector {
            name: None,
            offset: None,
            matchers: Matchers {
                matchers: lfs,
                or_matchers: vec![],
            },
            at: None,
        };
        let vs = Expr::VectorSelector(inner);
        let result = vs.to_string();
        assert_eq!(result, result_expected, "get_common_label_filters({});", q);
    }

    #[rstest]
    #[case("a + b", "a + b")]
    #[case(
        r#"foo{label1="value1"} == bar"#,
        r#"foo{label1="value1"} == bar{label1="value1"}"#
    )]
    #[case(
        r#"foo{label1="value1"} == bar{label2="value2"}"#,
        r#"foo{label1="value1", label2="value2"} == bar{label1="value1", label2="value2"}"#
    )]
    #[case(
        r#"foo + bar{b=~"a.*", a!="ss"}"#,
        r#"foo{a!="ss", b=~"a.*"} + bar{a!="ss", b=~"a.*"}"#
    )]
    #[case(r#"foo{bar="1"} / 234"#, r#"foo{bar="1"} / 234"#)]
    #[case(r#"foo{bar="1"} / foo{bar="1"}"#, r#"foo{bar="1"} / foo{bar="1"}"#)]
    #[case(r#"123 + foo{bar!~"xx"}"#, r#"123 + foo{bar!~"xx"}"#)]
    #[case(r#"foo or bar{x="y"}"#, r#"foo or bar{x="y"}"#)]
    #[case(r#"foo{x="y"} * on() baz{a="b"}"#, r#"foo{x="y"} * on () baz{a="b"}"#)]
    #[case(
        r#"foo{x="y"} * on(a) baz{a="b"}"#,
        r#"foo{a="b", x="y"} * on (a) baz{a="b"}"#
    )]
    #[case(
        r#"foo{x="y"} * on(bar) baz{a="b"}"#,
        r#"foo{x="y"} * on (bar) baz{a="b"}"#
    )]
    #[case(
        r#"foo{x="y"} * on(x,a,bar) baz{a="b"}"#,
        r#"foo{a="b", x="y"} * on (x, a, bar) baz{a="b", x="y"}"#
    )]
    #[case(
        r#"foo{x="y"} * ignoring() baz{a="b"}"#,
        r#"foo{a="b", x="y"} * ignoring () baz{a="b", x="y"}"#
    )]
    #[case(
        r#"foo{x="y"} * ignoring(a) baz{a="b"}"#,
        r#"foo{x="y"} * ignoring (a) baz{a="b", x="y"}"#
    )]
    #[case(
        r#"foo{x="y"} * ignoring(bar) baz{a="b"}"#,
        r#"foo{a="b", x="y"} * ignoring (bar) baz{a="b", x="y"}"#
    )]
    #[case(
        r#"foo{x="y"} * ignoring(x,a,bar) baz{a="b"}"#,
        r#"foo{x="y"} * ignoring (x, a, bar) baz{a="b"}"#
    )]
    #[case(
        r#"foo{x="y"} * ignoring() group_left(foo,bar) baz{a="b"}"#,
        r#"foo{a="b", x="y"} * ignoring () group_left (foo, bar) baz{a="b", x="y"}"#
    )]
    #[case(
        r#"foo{x="y"} * on(a) group_left baz{a="b"}"#,
        r#"foo{a="b", x="y"} * on (a) group_left () baz{a="b"}"#
    )]
    #[case(
        r#"foo{x="y"} * on(a) group_right(x, y) baz{a="b"}"#,
        r#"foo{a="b", x="y"} * on (a) group_right (x, y) baz{a="b"}"#
    )]
    // A join on the left trims the set for its own operands only; the
    // right operand still gets the join's filters.
    #[case(
        r#"(foo{c="d"} * on(instance) group_left bar) + baz"#,
        r#"(foo{c="d"} * on(instance) group_left bar) + baz{c="d"}"#
    )]
    #[case(
        r#"(foo{c="d"} * on(instance) group_left(a) bar) and on(c) baz"#,
        r#"(foo{c="d"} * on(instance) group_left(a) bar) and on(c) baz{c="d"}"#
    )]
    // The joined `a` is bar's: bar's filter on it holds for the join, and
    // narrows what the join is matched with.
    #[case(
        r#"baz and on(a) (foo * on(instance) group_left(a) bar{a="y"})"#,
        r#"baz{a="y"} and on(a) (foo * on(instance) group_left(a) bar{a="y"})"#
    )]
    // A filter reaching a grouped join from above goes to the side whose
    // label the result carries: the many side for its own labels...
    #[case(
        r#"(foo * on(instance) group_left(version) bar) and on(job) baz{job="api"}"#,
        r#"(foo{job="api"} * on(instance) group_left(version) bar) and on(job) baz{job="api"}"#
    )]
    #[case(
        r#"baz{job="api"} and on(job) (bar * on(instance) group_right(version) foo)"#,
        r#"baz{job="api"} and on(job) (bar * on(instance) group_right(version) foo{job="api"})"#
    )]
    // ...the one side for a group-clause label.
    #[case(
        r#"(foo * on(instance) group_left(version) bar) and on(version) baz{version="1"}"#,
        r#"(foo * on(instance) group_left(version) bar{version="1"}) and on(version) baz{version="1"}"#
    )]
    // With fill(), narrowing a side on an unmatched label could unmatch a
    // series of the other side and make the fill synthesize a new result.
    #[case(
        r#"(foo * on(instance) group_left(version) fill(0) bar) and on(job) baz{job="api"}"#,
        r#"(foo * on(instance) group_left(version) fill(0) bar) and on(job) baz{job="api"}"#
    )]
    // The joined `a` is bar's, not foo's: `a="x"` must not reach baz.
    #[case(
        r#"baz and on(a) (foo{a="x"} * on(instance) group_left(a) bar)"#,
        r#"baz and on(a) (foo{a="x"} * on(instance) group_left(a) bar)"#
    )]
    #[case(
        r#"(foo{a="x"} * on(instance) group_left(a) bar) and on(a) baz"#,
        r#"(foo{a="x"} * on(instance) group_left(a) bar) and on(a) baz"#
    )]
    #[case(
        r#"baz and on(a) (foo * on(instance) group_right(a) bar{a="x"})"#,
        r#"baz and on(a) (foo * on(instance) group_right(a) bar{a="x"})"#
    )]
    // Matched on as well as copied: both sides agree, so the filter crosses.
    #[case(
        r#"baz and on(a) (foo{a="x"} * ignoring(x) group_left(a) bar)"#,
        r#"baz{a="x"} and on(a) (foo{a="x"} * ignoring(x) group_left(a) bar{a="x"})"#
    )]
    #[case(r#"foo AND bar{baz="aa"}"#, r#"foo{baz="aa"} and bar{baz="aa"}"#)]
    #[case(
        r#"{x="y",__name__="a"} + {a="b"}"#,
        r#"a{a="b", x="y"} + {a="b", x="y"}"#
    )]
    #[case(
        r#"{a="b"} + ({c="d"} * on() group_left() {e="f"})"#,
        r#"{a="b", c="d"} + ({a="b", c="d"} * on () group_left () {e="f"})"#
    )]
    #[case(
        r#"{a="b"} + ({c="d"} * on(a) group_left() {e="f"})"#,
        r#"{a="b", c="d"} + ({a="b", c="d"} * on (a) group_left () {a="b", e="f"})"#
    )]
    #[case(
        r#"{a="b"} + ({c="d"} * on(c) group_left() {e="f"})"#,
        r#"{a="b", c="d"} + ({a="b", c="d"} * on (c) group_left () {c="d", e="f"})"#
    )]
    #[case(
        r#"{a="b"} + ({c="d"} * on(e) group_left() {e="f"})"#,
        r#"{a="b", c="d", e="f"} + ({a="b", c="d", e="f"} * on (e) group_left () {e="f"})"#
    )]
    #[case(
        r#"{a="b"} + ({c="d"} * on(x) group_left() {e="f"})"#,
        r#"{a="b", c="d"} + ({a="b", c="d"} * on (x) group_left () {e="f"})"#
    )]
    #[case(
        r#"{a="b"} + ({c="d"} * on() group_right() {e="f"})"#,
        r#"{a="b", e="f"} + ({c="d"} * on () group_right () {a="b", e="f"})"#
    )]
    #[case(
        r#"{a="b"} + ({c="d"} * on(a) group_right() {e="f"})"#,
        r#"{a="b", e="f"} + ({a="b", c="d"} * on (a) group_right () {a="b", e="f"})"#
    )]
    #[case(
        r#"{a="b"} + ({c="d"} * on(c) group_right() {e="f"})"#,
        r#"{a="b", c="d", e="f"} + ({c="d"} * on (c) group_right () {a="b", c="d", e="f"})"#
    )]
    #[case(
        r#"{a="b"} + ({c="d"} * on(e) group_right() {e="f"})"#,
        r#"{a="b", e="f"} + ({c="d", e="f"} * on (e) group_right () {a="b", e="f"})"#
    )]
    #[case(
        r#"{a="b"} + ({c="d"} * on(x) group_right() {e="f"})"#,
        r#"{a="b", e="f"} + ({c="d"} * on (x) group_right () {a="b", e="f"})"#
    )]
    fn test_common_binary_expressions(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(r#"foo{a="b"} or bar{x="y"}"#, r#"foo{a="b"} or bar{x="y"}"#)]
    #[case(
        r#"(foo{a="b"} + bar{c="d"}) or (baz{x="y"} <= x{a="b"})"#,
        r#"(foo{a="b", c="d"} + bar{a="b", c="d"}) or (baz{a="b", x="y"} <= x{a="b", x="y"})"#
    )]
    #[case(
        r#"(foo{a="b"} + bar{c="d"}) or on(x) (baz{x="y"} <= x{a="b"})"#,
        r#"(foo{a="b", c="d"} + bar{a="b", c="d"}) or on (x) (baz{a="b", x="y"} <= x{a="b", x="y"})"#,
    )]
    #[case(r#"foo + (bar or baz{a="b"})"#, r#"foo + (bar or baz{a="b"})"#)]
    #[case(
        r#"foo + (bar{a="b"} or baz{a="b"})"#,
        r#"foo{a="b"} + (bar{a="b"} or baz{a="b"})"#
    )]
    #[case(
        r#"foo + (bar{a="b",c="d"} or baz{a="b"})"#,
        r#"foo{a="b"} + (bar{a="b", c="d"} or baz{a="b"})"#
    )]
    #[case(
        r#"foo{a="b"} + (bar OR baz{x="y"})"#,
        r#"foo{a="b"} + (bar{a="b"} or baz{a="b", x="y"})"#
    )]
    #[case(
        r#"foo{a="b"} + (bar{x="y",z="456"} OR baz{x="y",z="123"})"#,
        r#"foo{a="b", x="y"} + (bar{a="b", x="y", z="456"} or baz{a="b", x="y", z="123"})"#
    )]
    #[case(
        r#"foo{a="b"} unless bar{c="d"}"#,
        r#"foo{a="b"} unless bar{a="b", c="d"}"#
    )]
    #[case(
        r#"foo{a="b"} unless on() bar{c="d"}"#,
        r#"foo{a="b"} unless on () bar{c="d"}"#
    )]
    #[case(
        r#"foo + (bar{x="y"} unless baz{a="b"})"#,
        r#"foo{x="y"} + (bar{x="y"} unless baz{a="b", x="y"})"#
    )]
    #[case(
        r#"foo + (bar{x="y"} unless on() baz{a="b"})"#,
        r#"foo + (bar{x="y"} unless on () baz{a="b"})"#
    )]
    #[case(
        r#"foo{a="b"} + (bar UNLESS baz{x="y"})"#,
        r#"foo{a="b"} + (bar{a="b"} unless baz{a="b", x="y"})"#
    )]
    #[case(
        r#"foo{a="b"} + (bar{x="y"} unLESS baz)"#,
        r#"foo{a="b", x="y"} + (bar{a="b", x="y"} unless baz{a="b", x="y"})"#
    )]
    fn test_specially_handled_binary_expressions(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(
        r#"sum(foo{bar="baz"}) / a{b="c"}"#,
        r#"sum(foo{bar="baz"}) / a{b="c"}"#
    )]
    #[case(
        r#"sum(foo{bar="baz"}) by () / a{b="c"}"#,
        r#"sum(foo{bar="baz"}) by () / a{b="c"}"#
    )]
    #[case(
        r#"sum(foo{bar="baz"}) by (bar) / a{b="c"}"#,
        r#"sum(foo{bar="baz"}) by (bar) / a{b="c", bar="baz"}"#
    )]
    #[case(
        r#"sum(foo{bar="baz"}) by (b) / a{b="c"}"#,
        r#"sum(foo{b="c", bar="baz"}) by (b) / a{b="c"}"#
    )]
    #[case(
        r#"sum(foo{bar="baz"}) by (x) / a{b="c"}"#,
        r#"sum(foo{bar="baz"}) by (x) / a{b="c"}"#
    )]
    #[case(
        r#"sum(foo{bar="baz"}) by (bar,b) / a{b="c"}"#,
        r#"sum(foo{b="c", bar="baz"}) by (bar, b) / a{b="c", bar="baz"}"#
    )]
    #[case(
        r#"sum(foo{bar="baz"}) without () / a{b="c"}"#,
        r#"sum(foo{b="c", bar="baz"}) without () / a{b="c", bar="baz"}"#
    )]
    #[case(
        r#"sum(foo{bar="baz"}) without (bar) / a{b="c"}"#,
        r#"sum(foo{b="c", bar="baz"}) without (bar) / a{b="c"}"#
    )]
    #[case(
        r#"sum(foo{bar="baz"}) without (b) / a{b="c"}"#,
        r#"sum(foo{bar="baz"}) without (b) / a{b="c", bar="baz"}"#
    )]
    #[case(
        r#"sum(foo{bar="baz"}) without (x) / a{b="c"}"#,
        r#"sum(foo{b="c", bar="baz"}) without (x) / a{b="c", bar="baz"}"#
    )]
    #[case(
        r#"sum(foo{bar="baz"}) without (bar,b) / a{b="c"}"#,
        r#"sum(foo{bar="baz"}) without (bar, b) / a{b="c"}"#
    )]
    #[case(
        r#"topk(3, foo) by (baz,x) + bar{baz="a"}"#,
        r#"topk(3, foo{baz="a"}) by (baz, x) + bar{baz="a"}"#
    )]
    #[case(
        r#"topk(5, foo) without (x,y) + bar{baz="a"}"#,
        r#"topk(5, foo{baz="a"}) without (x, y) + bar{baz="a"}"#
    )]
    fn test_optimize_aggregate_funcs(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(
        r#"count_values("foo", bar{a="b",c="d"}) by (a,x,y) + baz{foo="c",x="q",z="r"}"#,
        r#"count_values("foo", bar{a="b",c="d",x="q"}) by(a,x,y) + baz{a="b",foo="c",x="q",z="r"}"#
    )]
    #[case(
        r#"count_values("foo", bar{a="b",c="d"}) by (a) + baz{foo="c",x="q",z="r"}"#,
        r#"count_values("foo", bar{a="b",c="d"}) by(a) + baz{a="b",foo="c",x="q",z="r"}"#
    )]
    #[case(
        r#"count_values("foo", bar{a="b",c="d"}) + baz{foo="c",x="q",z="r"}"#,
        r#"count_values("foo", bar{a="b",c="d"}) + baz{foo="c",x="q",z="r"}"#
    )]
    // `without` does not list the value label, so nothing but this guard stops
    // `foo="c"` reaching `bar` — where `foo` is not a series label at all and
    // the filter would match nothing.
    #[case(
        r#"count_values("foo", bar{a="b"}) without (x) + baz{foo="c"}"#,
        r#"count_values("foo", bar{a="b"}) without (x) + baz{a="b",foo="c"}"#
    )]
    // Filters on labels the input really carries still push through `without`.
    #[case(
        r#"count_values("foo", bar{a="b"}) without (x) + baz{foo="c",z="r"}"#,
        r#"count_values("foo", bar{a="b",z="r"}) without (x) + baz{a="b",foo="c",z="r"}"#
    )]
    fn test_count_values(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(
        r#"label_replace(foo, "a", "b", "c", "d") + bar{x="y"}"#,
        r#"label_replace(foo{x="y"}, "a", "b", "c", "d") + bar{x="y"}"#
    )]
    #[case(
        r#"label_replace(foo, "a", "b", "c", "d") + bar{a="y"}"#,
        r#"label_replace(foo, "a", "b", "c", "d") + bar{a="y"}"#
    )]
    #[case(
        r#"label_replace(foo{x="qwe"}, "a", "b", "c", "d") + bar{a="y"}"#,
        r#"label_replace(foo{x="qwe"}, "a", "b", "c", "d") + bar{a="y",x="qwe"}"#
    )]
    #[case(
        r#"label_replace(foo{x="qwe"}, "a", "b", "c", "d") + bar{x="y"}"#,
        r#"label_replace(foo{x="qwe",x="y"}, "a", "b", "c", "d") + bar{x="qwe",x="y"}"#
    )]
    #[case(
        r#"label_replace(foo{aa!="qwe"}, "a", "b", "c", "d") + bar{x="y"}"#,
        r#"label_replace(foo{aa!="qwe",x="y"}, "a", "b", "c", "d") + bar{aa!="qwe",x="y"}"#
    )]
    fn test_label_replace(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    /// A histogram function consumes its bucket labels: the result has no `le`
    /// or `vmrange`, so a filter on one says nothing about the other operand,
    /// and pushed the other way it would drop buckets and change the value.
    /// Other labels pass through as usual.
    #[rstest]
    #[case("histogram_avg")]
    #[case("histogram_stddev")]
    #[case("histogram_stdvar")]
    #[case("histogram_quantile(0.5,")]
    #[case("histogram_fraction(0, 1,")]
    fn histogram_functions_keep_bucket_filters_on_their_side(#[case] func: &str) {
        let call = |inner: &str| {
            if func.ends_with(',') {
                format!("{func} {inner})")
            } else {
                format!("{func}({inner})")
            }
        };
        for bucket_label in ["le", "vmrange"] {
            // Out of the argument: `bar` does not get the bucket filter.
            validate_optimized(
                &format!(
                    r#"{} + bar{{x="y"}}"#,
                    call(&format!(r#"foo{{{bucket_label}="1"}}"#))
                ),
                &format!(
                    r#"{} + bar{{x="y"}}"#,
                    call(&format!(r#"foo{{{bucket_label}="1",x="y"}}"#))
                ),
            );
            // Into the argument: `foo` does not get it either.
            validate_optimized(
                &format!(r#"{} + bar{{{bucket_label}!="1"}}"#, call("foo")),
                &format!(r#"{} + bar{{{bucket_label}!="1"}}"#, call("foo")),
            );
        }
    }

    /// `histogram_quantiles` also writes its quantile label, so a filter on that
    /// label is about the output: `foo` carries no such label to select on.
    #[rstest]
    #[case(
        r#"histogram_quantiles(foo, "q", 0.5) * on(q) bar{q="0.5"}"#,
        r#"histogram_quantiles(foo, "q", 0.5) * on (q) bar{q="0.5"}"#
    )]
    #[case(
        r#"histogram_quantiles(foo{q="1"}, "q", 0.5) + bar{x="y"}"#,
        r#"histogram_quantiles(foo{q="1",x="y"}, "q", 0.5) + bar{x="y"}"#
    )]
    #[case(
        r#"histogram_quantiles(foo{le="1"}, "q", 0.5) + bar{x="y"}"#,
        r#"histogram_quantiles(foo{le="1",x="y"}, "q", 0.5) + bar{x="y"}"#
    )]
    fn histogram_quantiles_keeps_its_label_filters_on_its_side(
        #[case] q: &str,
        #[case] result_expected: &str,
    ) {
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(
        r#"label_join(foo, "a", "b", "c") + bar{x="y"}"#,
        r#"label_join(foo{x="y"}, "a", "b", "c") + bar{x="y"}"#
    )]
    #[case(
        r#"label_join(foo, "a", "b", "c") + bar{a="y"}"#,
        r#"label_join(foo, "a", "b", "c") + bar{a="y"}"#
    )]
    #[case(
        r#"label_join(foo{a="qwe"}, "a", "b", "c") + bar{x="y"}"#,
        r#"label_join(foo{a="qwe",x="y"}, "a", "b", "c") + bar{x="y"}"#
    )]
    #[case(
        r#"label_join(foo{q="z"}, "a", "b", "c") + bar{a="y"}"#,
        r#"label_join(foo{q="z"}, "a", "b", "c") + bar{a="y",q="z"}"#
    )]
    #[case(
        r#"label_join(foo{q="z"}, "a", "b", "c") + bar{w="y"}"#,
        r#"label_join(foo{q="z",w="y"}, "a", "b", "c") + bar{q="z",w="y"}"#
    )]
    fn test_label_join(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(
        r#"round(foo{bar="baz"}) + sqrt(a{z=~"c"})"#,
        r#"round(foo{bar="baz", z=~"c"}) + sqrt(a{bar="baz", z=~"c"})"#
    )]
    #[case(
        r#"foo{bar="baz"} + sqrt(a{z=~"c"})"#,
        r#"foo{bar="baz", z=~"c"} + sqrt(a{bar="baz", z=~"c"})"#
    )]
    #[case(r#"round({__name__="foo"}) + bar"#, r#"round(foo) + bar"#)]
    #[case(
        r#"round({__name__=~"foo|bar"}) + baz"#,
        r#"round({__name__=~"foo|bar"}) + baz"#
    )]
    #[case(
        r#"round({__name__=~"foo|bar",a="b"}) + baz"#,
        r#"round({__name__=~"foo|bar", a="b"}) + baz{a="b"}"#
    )]
    #[case(
        r#"round({__name__=~"foo|bar",a="b"}) + sqrt(baz)"#,
        r#"round({__name__=~"foo|bar", a="b"}) + sqrt(baz{a="b"})"#
    )]
    #[case(
        r#"round(foo) + {__name__="bar",x="y"}"#,
        r#"round(foo{x="y"}) + bar{x="y"}"#
    )]
    #[case(
        r#"absent(foo{bar="baz"}) + sqrt(a{z=~"c"})"#,
        r#"absent(foo{bar="baz"}) + sqrt(a{bar="baz", z=~"c"})"#
    )]
    #[case(
        r#"absent(foo{bar="baz"}) + sqrt(a{z=~"c"})"#,
        r#"absent(foo{bar="baz"}) + sqrt(a{bar="baz", z=~"c"})"#
    )]
    fn test_optimize_transform_funcs(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(r#"round(sqrt(foo)) + bar"#, r#"round(sqrt(foo)) + bar"#)]
    #[case(
        r#"round(sqrt(foo)) + bar{b="a"}"#,
        r#"round(sqrt(foo{b="a"})) + bar{b="a"}"#
    )]
    #[case(
        r#"round(sqrt(foo{a="b"})) + bar{x="y"}"#,
        r#"round(sqrt(foo{a="b", x="y"})) + bar{a="b", x="y"}"#
    )]
    fn test_optimize_multi_level_transform_funcs(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(
        r#"sum(rate(foo[5m])) / rate(baz{a="b"}[5m])"#,
        r#"sum(rate(foo[5m])) / rate(baz{a="b"}[5m])"#
    )]
    #[case(
        r#"sum(rate(foo[5m])) by (a) / rate(baz{a="b"}[5m])"#,
        r#"sum(rate(foo{a="b"}[5m])) by (a) / rate(baz{a="b"}[5m])"#
    )]
    #[case(
        r#"rate(foo[5m]) + rate(bar{x="y"}[5m]) - rate(baz[5m])"#,
        r#"rate(foo{x="y"}[5m]) + rate(bar{x="y"}[5m]) - rate(baz{x="y"}[5m])"#
    )]
    #[case(
        r#"rate({__name__=~"foo|bar", x="y"}[5m]) + rate(baz[5m])"#,
        r#"rate({__name__=~"foo|bar", x="y"}[5m]) + rate(baz{x="y"}[5m])"#
    )]
    #[case(
        r#"absent_over_time(foo{x="y"}[5m]) + bar{a="b"}"#,
        r#"absent_over_time(foo{x="y"}[5m]) + bar{a="b",x="y"}"#
    )]
    #[case(
        r#"{x="y"} + quantile_over_time(0.5, {a="b"}[5m])"#,
        r#"{a="b",x="y"} + quantile_over_time(0.5, {a="b",x="y"}[5m])"#
    )]
    #[case(
        r#"quantile_over_time(0.5, foo{x="y"}[5m] offset 4h) + bar{a!="b"}"#,
        r#"quantile_over_time(0.5, foo{a!="b",x="y"}[5m] offset 4h) + bar{a!="b",x="y"}"#
    )]
    fn test_optimize_rollup_funcs(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    /// `zscore` and `modified_zscore` score each sample against the whole
    /// vector, so narrowing their argument would change every score: filters
    /// must not cross them going down. Their result keeps the input's labels,
    /// so filters still flow up. The `_over_time` forms are per series and
    /// narrow like any rollup.
    #[rstest]
    #[case(r#"zscore(foo) + bar{a="b"}"#, r#"zscore(foo) + bar{a="b"}"#)]
    #[case(
        r#"modified_zscore(foo) and bar{a="b"}"#,
        r#"modified_zscore(foo) and bar{a="b"}"#
    )]
    #[case(r#"zscore(foo{x="y"}) + bar"#, r#"zscore(foo{x="y"}) + bar{x="y"}"#)]
    #[case(
        r#"modified_zscore(foo{x="y"}) + bar"#,
        r#"modified_zscore(foo{x="y"}) + bar{x="y"}"#
    )]
    #[case(
        r#"zscore_over_time(foo[5m]) + bar{a="b"}"#,
        r#"zscore_over_time(foo{a="b"}[5m]) + bar{a="b"}"#
    )]
    #[case(
        r#"modified_zscore_over_time(foo[5m]) + bar{a="b"}"#,
        r#"modified_zscore_over_time(foo{a="b"}[5m]) + bar{a="b"}"#
    )]
    fn test_optimize_cross_series_scores(#[case] q: &str, #[case] result_expected: &str) {
        // Extension functions, which module load declares to the parser.
        crate::promql::register_parser_functions().unwrap();
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(
        r#"(foo @ end()) + bar{baz="a"}"#,
        r#"(foo{baz="a"} @ end()) + bar{baz="a"}"#
    )]
    #[case(
        r#"sum(foo @ end()) + bar{baz="a"}"#,
        r#"sum(foo @ end()) + bar{baz="a"}"#
    )]
    fn test_optimize_at_modifier(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(
        r#"rate(foo[1h:5m]) + bar{baz="a"}"#,
        r#"rate(foo{baz="a"}[1h:5m]) + bar{baz="a"}"#
    )]
    #[case(
        r#"rate(foo[5m]) + bar{baz="a"}"#,
        r#"rate(foo{baz="a"}[5m]) + bar{baz="a"}"#
    )]
    fn test_optimize_subqueries(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    #[rstest]
    #[case(r#"100 * foo / bar{baz="a"}"#, r#"100 * foo{baz="a"} / bar{baz="a"}"#)]
    #[case(r#"foo * 100 / bar{baz="a"}"#, r#"foo{baz="a"} * 100 / bar{baz="a"}"#)]
    #[case(r#"foo / bar{baz="a"} * 100"#, r#"foo{baz="a"} / bar{baz="a"} * 100"#)]
    #[case(
        r#"scalar(x) * foo / bar{baz="a"}"#,
        r#"scalar(x) * foo{baz="a"} / bar{baz="a"}"#
    )]
    // Nothing is pushed into or derived from `scalar(...)`, at any depth.
    #[case(
        r#"a{job="node"} > b * scalar(ratio)"#,
        r#"a{job="node"} > b{job="node"} * scalar(ratio)"#
    )]
    #[case(r#"a * scalar(m{x="1"})"#, r#"a * scalar(m{x="1"})"#)]
    // `fill()` keeps unmatched series, which a pushed filter would drop.
    #[case(r#"a + fill(0) b{x="1"}"#, r#"a + fill(0) b{x="1"}"#)]
    fn test_optimize_binop_with_consts_or_scalars(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    // `count_over_time` keeps its input's labels, so their filters cross it
    // in both directions like any other rollup's.
    #[rstest]
    #[case(
        r#"count_over_time(x{a="b"}[5m]) + y"#,
        r#"count_over_time(x{a="b"}[5m]) + y{a="b"}"#
    )]
    #[case(
        r#"y{a="b"} / count_over_time(x[5m])"#,
        r#"y{a="b"} / count_over_time(x{a="b"}[5m])"#
    )]
    fn test_optimize_count_over_time(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    // A selector with `or` matchers offers only the filters every group shares,
    // and a filter pushed into one is added to every group.
    #[rstest]
    #[case(
        r#"foo{a="1" or b="2"} + bar{c="3"}"#,
        r#"foo{a="1",c="3" or b="2",c="3"} + bar{c="3"}"#
    )]
    #[case(
        r#"foo{a="1",z="9" or b="2",z="9"} * bar"#,
        r#"foo{a="1",z="9" or b="2",z="9"} * bar{z="9"}"#
    )]
    #[case(
        r#"sum by (z) (foo{a="1",z="9" or b="2",z="9"}) + bar"#,
        r#"sum by (z) (foo{a="1",z="9" or b="2",z="9"}) + bar{z="9"}"#
    )]
    #[case(r#"foo{a="1" or b="2"} + bar"#, r#"foo{a="1" or b="2"} + bar"#)]
    fn test_optimize_or_matchers(#[case] q: &str, #[case] result_expected: &str) {
        validate_optimized(q, result_expected);
    }

    // A date function written without its optional argument has a vector
    // argument type but no argument: it contributes no filters and takes
    // none, where indexing the missing argument used to panic.
    #[rstest]
    #[case(r#"hour() + a{x="1"}"#, r#"hour() + a{x="1"}"#)]
    #[case(
        r#"a{x="1"} > bool on(x) minute()"#,
        r#"a{x="1"} > bool on(x) minute()"#
    )]
    #[case(
        r#"sum by (x) (a{x="1"}) - year()"#,
        r#"sum by (x) (a{x="1"}) - year()"#
    )]
    #[case(
        r#"day_of_week() * b{y="2"} + c"#,
        r#"day_of_week() * b{y="2"} + c{y="2"}"#
    )]
    fn test_optimize_call_without_its_optional_argument(
        #[case] q: &str,
        #[case] result_expected: &str,
    ) {
        validate_optimized(q, result_expected);
        assert!(get_common_label_filters(&parse_selector("month()")).is_empty());
    }

    #[test]
    fn a_spent_budget_still_normalizes_names_but_pushes_nothing() {
        let mut e = parse_selector(r#"{__name__="a", x="1"} + b"#);
        pushdown_filters_within(&mut e, &WrittenFilters, 0);
        assert_eq!(e, parse_selector(r#"a{x="1"} + b"#));
    }

    /// A chain whose terms each bring a label no other term has: unbounded,
    /// every level pushes a longer list into every selector below it, and 400
    /// terms took seconds. The budget stops it with the inner pushes made.
    #[test]
    fn a_chain_of_new_labels_stops_at_the_budget() {
        fn selector(e: &Expr) -> &promql_parser::parser::VectorSelector {
            match e {
                Expr::VectorSelector(vs) => vs,
                other => panic!("not a selector: {other}"),
            }
        }
        let q = (0..400)
            .map(|i| format!(r#"m{i}{{l{i}="v"}}"#))
            .collect::<Vec<_>>()
            .join(" + ");
        let mut e = parse_selector(&q);
        let spent = pushdown_filters_within(&mut e, &WrittenFilters, PUSHDOWN_WORK_BUDGET);
        assert_eq!(spent, PUSHDOWN_WORK_BUDGET);

        let Expr::Binary(outer) = &e else {
            panic!("not a binary operation")
        };
        assert_eq!(
            selector(&outer.rhs).matchers.matchers.len(),
            1,
            "outermost was narrowed"
        );
        let mut innermost = outer;
        while let Expr::Binary(inner) = &*innermost.lhs {
            innermost = inner;
        }
        // Narrowed by its own operation and by each enclosing one that ran
        // before the budget was spent, not by all 400.
        for operand in [&innermost.lhs, &innermost.rhs] {
            let pushed = selector(operand).matchers.matchers.len();
            assert!((2..400).contains(&pushed), "{pushed} matchers");
        }
    }

    fn validate_optimized(q: &str, expected: &str) {
        let e = parse_selector(q);
        let _orig = e.to_string();
        let e_optimized = optimize_expr(e.clone());
        let e_expected = parse_selector(expected);

        assert_eq!(
            &e_optimized,
            &e_expected,
            "optimize() returned unexpected result;\ngot\n{}\nexpected\n{}",
            e_optimized.prettify(),
            e_expected.prettify()
        );

        // assert_eq!(q_optimized, expected, "\nquery: {}", q);
    }
}
