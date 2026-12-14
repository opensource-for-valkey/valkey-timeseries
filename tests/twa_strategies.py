"""Hypothesis strategies shared by the TWA properties.

A drawn case is one or more series plus queries over them. The integration
properties compare the module with itself (a reverse read with the forward one,
a column with the same aggregator alone, a batch with single writes); the ones
in `tests/compat/test_compat_twa_properties.py` compare it with the reference.
Derived from public command documentation only.
"""

import math

from hypothesis import assume
from hypothesis import strategies as st
from valkey import ResponseError

MAX_TIMESTAMP = 2**63 - 1
# RTS aggregators that may share a list with `twa`.
LIST_PARTNERS = (
    "avg", "sum", "min", "max", "range", "count", "first", "last",
    "std.p", "std.s", "var.p", "var.s", "countnan", "countall",
)
# Module-only aggregators that may share a list with `twa`.
MODULE_PARTNERS = ("increase", "rate", "irate")
GROUP_REDUCERS = ("sum", "avg", "min", "max", "count", "countnan")
# Buckets an EMPTY query may report, so a query's rows stay few.
MAX_EMPTY_BUCKETS = 400

# Magnitudes stay at or below 1e300: near the float limit the reference's TWA
# overflows where the module's does not (an overflow artifact, see DIV-0072). The Rust
# properties in src/aggregators/twa_tests.rs cover the full range.
VALUES = st.one_of(
    st.just("NaN"),
    st.integers(-20, 20),
    st.sampled_from([-1e300, 1e300]),
    st.floats(-1e300, 1e300, allow_nan=False, allow_infinity=False),
)


@st.composite
def series(draw, min_size=1, max_size=12, near_limit=True):
    """Samples near zero or, when `near_limit`, at the top of the timestamp range."""
    base = draw(st.sampled_from([0, 0, 0, MAX_TIMESTAMP - 200] if near_limit else [0]))
    offsets = draw(st.lists(st.integers(0, 160), min_size=min_size, max_size=max_size, unique=True))
    return [(base + offset, draw(VALUES)) for offset in sorted(offsets)]


def _resolve(bound, samples, low):
    if bound == "-":
        return samples[0][0] if samples else 0
    if bound == "+":
        return samples[-1][0] if samples else 0
    return bound


def _bounds(draw, samples):
    first, last = samples[0][0], samples[-1][0]
    start = draw(st.one_of(st.just("-"), st.integers(max(0, first - 20), last + 20)))
    end = draw(st.one_of(
        st.just("+"),
        st.integers(0, 80).map(lambda d: min(MAX_TIMESTAMP, _resolve(start, samples, True) + d)),
    ))
    return start, end


def _aggregation(draw, start, end, samples, aggregators, open_alignment=False):
    """`ALIGN a AGGREGATION list width BUCKETTIMESTAMP bt [EMPTY]`, the TS.RANGE order.
    Without `open_alignment`, `ALIGN start` with `-` and `ALIGN end` with `+` become 0."""
    width = draw(st.sampled_from([1, 2, 3, 5, 10, 17, 25, 50, 1000]))
    align = draw(st.sampled_from([0, 1, 3, 7, 18, "start", "end"]))
    if not open_alignment and (
            (start == "-" and align == "start") or (end == "+" and align == "end")):
        align = 0
    bt = draw(st.sampled_from(["-", "~", "+"]))
    empty = draw(st.booleans())
    if empty:
        span = _resolve(end, samples, False) - _resolve(start, samples, True)
        assume(span // width <= MAX_EMPTY_BUCKETS)
    return ("ALIGN", align, "AGGREGATION", aggregators, width, "BUCKETTIMESTAMP", bt,
            *(("EMPTY",) if empty else ()))


def _filters(draw, samples):
    first, last = samples[0][0], samples[-1][0]
    timestamps = [t for t, _ in samples]
    return draw(st.one_of(
        st.just(()),
        st.lists(st.sampled_from(timestamps + [first + 1, last + 7]), min_size=1, unique=True)
        .map(lambda ts: ("FILTER_BY_TS", *ts)),
        st.tuples(st.integers(-20, 5), st.integers(0, 20))
        .map(lambda lh: ("FILTER_BY_VALUE", min(lh), max(lh))),
    ))


@st.composite
def range_query(draw, key, samples, partners=LIST_PARTNERS):
    """One TS.RANGE or TS.REVRANGE with a `twa` column, as a command tuple."""
    start, end = _bounds(draw, samples)
    filters = _filters(draw, samples)
    limit = draw(st.one_of(st.just(()), st.integers(1, 5).map(lambda n: ("COUNT", n))))
    partner = draw(st.sampled_from(partners))
    aggregators = draw(st.sampled_from(["twa", f"{partner},twa", f"twa,{partner}"]))
    command = draw(st.sampled_from(["TS.RANGE", "TS.REVRANGE"]))
    return (command, key, start, end, *filters, *limit,
            *_aggregation(draw, start, end, samples, aggregators))


@st.composite
def grouped_query(draw, samples):
    """A TS.MRANGE or TS.MREVRANGE over the `twa:group` label, grouped and reduced.

    Returns `(command, reducer, count, range_query)`, where `range_query` is the
    per-series TS.RANGE shape `group_twa` reads.
    """
    start, end = _bounds(draw, samples)
    aggregation = _aggregation(draw, start, end, samples, "twa")
    reducer = draw(st.sampled_from(GROUP_REDUCERS))
    count = draw(st.one_of(st.none(), st.integers(1, 5)))
    reverse = draw(st.booleans())
    command = (
        "TS.MREVRANGE" if reverse else "TS.MRANGE", start, end,
        *(("COUNT", count) if count else ()), *aggregation,
        "FILTER", "twa:group=g", "GROUPBY", "twa:group", "REDUCE", reducer,
    )
    return command, reducer, count, ("TS.RANGE", "unused", start, end, *aggregation)


@st.composite
def join_case(draw):
    """`(left, right, command, joined, query)`: two series, a TS.JOIN twa command over
    `twa:left`/`twa:right`, the same join without aggregation over the whole timeline, and
    the command's TS.RANGE form for a key that holds the joined rows. `ALIGN end` with a
    `+` end and COUNT are drawn too: they decide how far the join's survey reads."""
    left = draw(series(near_limit=False), label="left")
    right = draw(series(near_limit=False), label="right")
    kind = draw(st.sampled_from(["inner", "left", "right", "full", "semi", "anti", "asof"]))
    transform = None if kind in ("semi", "anti") else draw(st.sampled_from(["sum", "sub", "avg"]))
    kind_args = (kind.upper(),)
    if kind == "asof":
        direction = draw(st.sampled_from(["previous", "next", "nearest"]))
        tolerance = draw(st.one_of(st.none(), st.integers(0, 40)))
        exact = draw(st.booleans())
        kind_args = ("ASOF", direction.upper(), *(() if tolerance is None else (tolerance,)),
                     "ALLOW_EXACT_MATCH", "true" if exact else "false")
    both = sorted(left + right, key=lambda s: s[0])
    start, end = _bounds(draw, both)
    aggregation = _aggregation(draw, start, end, both, "twa", open_alignment=True)
    limit = draw(st.one_of(st.just(()), st.integers(1, 5).map(lambda n: ("COUNT", n))))
    # TS.JOIN takes ALIGN inside AGGREGATION: `AGGREGATION twa width ALIGN a ...`.
    align, rest = aggregation[:2], aggregation[2:]
    join = (*kind_args, *(("REDUCE", transform) if transform else ()))
    command = ("TS.JOIN", "twa:left", "twa:right", start, end, *join, *limit,
               *rest[:3], *align, *rest[3:])
    joined = ("TS.JOIN", "twa:left", "twa:right", "-", "+", *join)
    query = ("TS.RANGE", "twa:joined", start, end, *limit, *aggregation)
    return left, right, command, joined, query


@st.composite
def compaction_rule(draw):
    """`(width, alignment)` for `TS.CREATERULE ... AGGREGATION twa width [alignment]`."""
    width = draw(st.sampled_from([1, 2, 3, 5, 10, 17, 25, 50]))
    alignment = draw(st.sampled_from([0, 0, 1, 3, 7]))
    return width, alignment


def load(client, key, samples, *create_args):
    client.execute_command("TS.CREATE", key, *create_args)
    for timestamp, value in samples:
        client.execute_command("TS.ADD", key, timestamp, value)


def batch_and_single(client, rule, retention, prefix, writes, batch):
    """`(single, batch)`: the twa destination's rows after `prefix` and `writes` as single
    TS.ADDs, and after `prefix` and then `batch(source)`. A write older than retention is
    refused on both; a repeated timestamp replaces the sample (DUPLICATE_POLICY LAST)."""
    width, alignment = rule
    replies = {}
    for name in ("single", "batch"):
        source, destination = f"twa:{name}", f"twa:{name}:dst"
        client.execute_command(
            "TS.CREATE", source, "RETENTION", retention, "DUPLICATE_POLICY", "LAST")
        client.execute_command("TS.CREATE", destination)
        client.execute_command(
            "TS.CREATERULE", source, destination, "AGGREGATION", "twa", width, alignment)
        for timestamp, value in prefix + ([] if name == "batch" else writes):
            try:
                client.execute_command("TS.ADD", source, timestamp, value)
            except ResponseError:
                pass
        if name == "batch":
            batch(source)
        replies[name] = rows(client.execute_command("TS.RANGE", destination, "-", "+"))
    return replies["single"], replies["batch"]


def column(command, reply, name="twa"):
    """`[[timestamp, value]]` for the column `name` of an aggregated reply."""
    index = command[command.index("AGGREGATION") + 1].split(",").index(name) + 1
    return [[int(row[0]), float(row[index])] for row in reply]


def rows(reply):
    """`[[timestamp, value]]` of a single-value reply (TS.RANGE, TS.JOIN)."""
    return [[int(t), float(v)] for t, v in reply]


def grouped_rows(reply):
    """The rows of the only group in a TS.MRANGE GROUPBY reply (RESP2 or RESP3)."""
    groups = list(reply.values()) if isinstance(reply, dict) else reply
    return rows(groups[0][-1]) if groups else []


def magnitude(*series):
    """The largest |value| in the samples: rounding in an average scales with it."""
    return max((abs(float(v)) for samples in series for _, v in samples
                if not math.isnan(float(v))), default=0.0)


def same_rows(expected, actual, rel_tol=0.0, scale=1.0):
    """Equal timestamps, and values equal (NaN matches NaN) within `rel_tol` of the
    value or of `scale`, the input magnitude: an average near 0 of large values keeps
    their rounding error."""
    return len(expected) == len(actual) and all(
        t == s and (
            math.isnan(v) and math.isnan(w)
            or v == w
            or rel_tol and math.isclose(v, w, rel_tol=rel_tol, abs_tol=rel_tol * max(scale, 1.0))
        )
        for (t, v), (s, w) in zip(expected, actual)
    )


def mismatch(**parts):
    return "\n".join(f"{name}={value!r}" for name, value in parts.items())
