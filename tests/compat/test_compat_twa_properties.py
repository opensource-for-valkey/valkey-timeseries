"""The module's `twa` against the pinned running reference, on random series.

Range reads in both directions, grouped reduction and streaming compaction, on the
same server state. Where a registered divergence applies, the comparison states the
module's side of it:
- a twa TS.REVRANGE equals the reference's TS.RANGE reversed (DIV-0073);
- an EMPTY query whose first bucket starts below 0 is moved to `ALIGN 0` (DIV-0054,
  pinned by test_compat_range.py::TestEmptyFillDivergence);
- a bucket timestamp past the last timestamp, which the reference wraps negative, is the
  last timestamp here.
A value may differ in its last digits, as the two sum in their own order: within 1e-12
of the largest sample that reaches its bucket (the bucket's samples and the nearest real
one on each side, after the query's filters). Counts are exact.

  COMPAT_TWA_MAX_EXAMPLES=N   examples per property (default 200)
  TWA_RANDOM=1                a new seed each run (default: a fixed seed)
"""

import math
import os

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from twa_direction import forward_form, is_twa_reverse, reversed_rows
from twa_strategies import (
    MAX_TIMESTAMP, column, compaction_rule, grouped_query, grouped_rows, load, mismatch,
    range_query, rows, same_rows, series,
)

_SETTINGS = settings(
    max_examples=int(os.environ.get("COMPAT_TWA_MAX_EXAMPLES", "200")),
    derandomize=not os.environ.get("TWA_RANDOM"),
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.filter_too_much],
)
_TOLERANCE = 1e-12
_EXACT_REDUCERS = ("count", "countnan")


def _fresh(diff):
    """Empty servers per example; the fixture flushes once per test only."""
    diff.reference.flushall()
    diff.subject.flushall()
    return diff.reference, diff.subject


def _load_both(diff, key, samples, *create_args):
    for client in (diff.reference, diff.subject):
        load(client, key, samples, *create_args)


def _resolve(bound, samples, edge):
    if bound in ("-", "+"):
        return samples[edge][0] if samples else 0
    return int(bound)


def _width(command):
    return int(command[command.index("AGGREGATION") + 2])


def _offset(command, width):
    """Where a bucket's timestamp lies in it: at its start, middle or end (BUCKETTIMESTAMP)."""
    at = command.index("BUCKETTIMESTAMP") + 1 if "BUCKETTIMESTAMP" in command else None
    return {"-": 0, "~": width // 2, "+": width}[command[at] if at else "-"]


def _shared(command, samples):
    """`command`, with an EMPTY grid that starts below 0 moved to `ALIGN 0` (DIV-0054)."""
    command = list(command)
    if "EMPTY" in command:
        at = command.index("ALIGN") + 1
        bounds = 1 if command[0] in ("TS.MRANGE", "TS.MREVRANGE") else 2
        start = _resolve(command[bounds], samples, 0)
        end = _resolve(command[bounds + 1], samples, -1)
        align = {"start": start, "end": end}.get(command[at], command[at])
        width = _width(command)
        if start - (start - align) % width < 0:
            command[at] = 0
    return tuple(command)


def _unwrapped(rows_):
    """The reference's rows with a wrapped bucket timestamp (negative: every sample here is
    at or after 0) as the module reports it, the last timestamp."""
    return [[t if t >= 0 else min(MAX_TIMESTAMP, t + 2**64), v] for t, v in rows_]


def _filtered(samples, command):
    """The real samples the query reads after FILTER_BY_TS and FILTER_BY_VALUE."""
    real = [(t, float(v)) for t, v in samples if not math.isnan(float(v))]
    if "FILTER_BY_TS" in command:
        at = command.index("FILTER_BY_TS") + 1
        stamps = set()
        while at < len(command) and isinstance(command[at], int):
            stamps.add(command[at])
            at += 1
        real = [(t, v) for t, v in real if t in stamps]
    if "FILTER_BY_VALUE" in command:
        at = command.index("FILTER_BY_VALUE")
        low, high = command[at + 1], command[at + 2]
        real = [(t, v) for t, v in real if low <= v <= high]
    return real


def _starts(reference_rows, offset):
    """Each row's bucket start, from the reference's own label: a label past the timestamp
    limit wraps negative there, so it still names one bucket."""
    return [(t if t >= 0 else t + 2**64) - offset for t, _ in reference_rows]


def _scale(real, start, width, window=None):
    """The largest |value| that reaches the bucket at `start` clipped to `window`: its real
    samples, and on each side the nearest real sample outside, unless one sits on that edge."""
    low, high = start, start + width
    if window is not None:
        low, high = max(low, window[0]), min(high, window[1])
    reach = [v for t, v in real if low <= t <= high]
    stamps = {t for t, _ in real}
    if low not in stamps:
        reach += [v for t, v in real if t < low][-1:]
    if high not in stamps:
        reach += [v for t, v in real if t > high][:1]
    return max((abs(v) for v in reach), default=0.0)


def _same(expected, actual, scales, exact=False):
    """Equal timestamps, and equal values (NaN matches NaN) or, unless `exact`, values within
    the tolerance of each row's scale (exact when the scale is 0)."""
    return len(expected) == len(actual) == len(scales) and all(
        t == s and (
            math.isnan(v) and math.isnan(w)
            or v == w
            or not exact and math.isclose(
                v, w, rel_tol=_TOLERANCE, abs_tol=_TOLERANCE * scale)
        )
        for (t, v), (s, w), scale in zip(expected, actual, scales)
    )


def test_the_tolerance_follows_the_values_magnitude():
    """A bucket of 1e-20 values must not compare equal to 0, nor 1 to 1 + 1e-9, and a larger
    sample that does not reach the bucket must not widen it."""
    rows = [(0, 1e-20)]
    assert _same(rows, [(0, 1e-20 * (1 + 1e-14))], [1e-20])
    assert not _same(rows, [(0, 0.0)], [1e-20])
    assert not _same([(0, 1.0)], [(0, 1.0 + 1e-9)], [1.0])
    assert not _same([(0, 0.0)], [(0, 1e-300)], [0.0])
    assert _scale([(0, 1e-20), (10, 1e-20), (20, 1.0)], 0, 10) == 1e-20
    assert _scale([(0, 1.0), (5, 1e-20), (10, 1e-20), (20, 1e-20)], 10, 10) == 1e-20
    # Clipped to the window [15, 16]: the sample at 10 is behind 14 and 15.
    assert _scale([(10, 1.0), (14, 1e-20), (15, 1e-20), (16, 1e-20)], 10, 10, (15, 16)) == 1e-20
    # A label past the limit: the reference's wrapped label names the bucket at M-6.
    top = MAX_TIMESTAMP
    start = _starts([[top - 6 + 10 - 2**64, 0.0]], 10)[0]
    assert start == top - 6
    assert _scale([(top - 10, 1.0), (top - 9, 1e-20), (top - 5, 1e-20), (top - 3, 1e-20)],
                  start, 10) == 1e-20


def _reference_reply(diff, command):
    """The reference's reply to `command`, a twa TS.REVRANGE as its TS.RANGE reversed."""
    if is_twa_reverse(command):
        forward, count = forward_form(command)
        return reversed_rows(diff.reference.execute_command(*forward), count)
    return diff.reference.execute_command(*command)


@_SETTINGS
@given(data=st.data())
def test_range_twa_column_equals_the_reference(diff, data):
    _fresh(diff)
    samples = data.draw(series(), label="samples")
    _load_both(diff, "twa:range", samples)
    for _ in range(4):
        command = _shared(data.draw(range_query("twa:range", samples), label="command"), samples)
        reference = column(command, _reference_reply(diff, command))
        expected = _unwrapped(reference)
        actual = column(command, diff.subject.execute_command(*command))
        real, width = _filtered(samples, command), _width(command)
        window = (_resolve(command[2], samples, 0), _resolve(command[3], samples, -1))
        scales = [_scale(real, start, width, window)
                  for start in _starts(reference, _offset(command, width))]
        assert _same(expected, actual, scales), mismatch(
            samples=samples, command=command, reference=expected, subject=actual)


@_SETTINGS
@given(data=st.data())
def test_grouped_reduction_equals_the_reference(diff, data):
    _fresh(diff)
    members = data.draw(st.lists(series(near_limit=False), min_size=1, max_size=4), label="members")
    for index, samples in enumerate(members):
        _load_both(diff, f"twa:member:{index}", samples, "LABELS", "twa:group", "g")
    both = sorted((s for samples in members for s in samples), key=lambda s: s[0])
    command, reducer, _, _ = data.draw(grouped_query(both), label="command")
    command = _shared(command, both)
    expected = grouped_rows(diff.reference.execute_command(*command))
    actual = grouped_rows(diff.subject.execute_command(*command))
    width = _width(command)
    reals = [(_filtered(samples, command),
              (_resolve(command[1], samples, 0), _resolve(command[2], samples, -1)))
             for samples in members]
    scales = [max(_scale(real, start, width, window) for real, window in reals)
              for start in _starts(expected, _offset(command, width))]
    assert _same(expected, actual, scales,
                 exact=reducer in _EXACT_REDUCERS), mismatch(
        members=members, command=command, reference=expected, subject=actual)


@_SETTINGS
@given(samples=series(near_limit=False), rule=compaction_rule())
def test_streaming_compaction_equals_the_reference(diff, samples, rule):
    width, alignment = rule
    _fresh(diff)
    for client in (diff.reference, diff.subject):
        client.execute_command("TS.CREATE", "twa:src")
        client.execute_command("TS.CREATE", "twa:dst")
        client.execute_command(
            "TS.CREATERULE", "twa:src", "twa:dst", "AGGREGATION", "twa", width, alignment)
        for timestamp, value in samples:
            client.execute_command("TS.ADD", "twa:src", timestamp, value)
    expected = rows(diff.reference.execute_command("TS.RANGE", "twa:dst", "-", "+"))
    actual = rows(diff.subject.execute_command("TS.RANGE", "twa:dst", "-", "+"))
    real = _filtered(samples, ())
    assert _same(expected, actual, [_scale(real, start, width) for start, _ in expected]), mismatch(
        samples=samples, rule=rule, reference=expected, subject=actual)


def test_div0072_twa_near_the_float_limit(diff):
    """DIV-0072: the reference's TWA overflows on finite values; the module averages them."""
    cases = [
        ([(0, -1e308), (1, 1e308)], 1, [[0, float("inf")], [1, 1e308]], [[0, 0.0], [1, 1e308]]),
        ([(0, 1e300), (10**9, 1e300)], 10**10, [[0, float("inf")]], [[0, 1e300]]),
    ]
    for index, (samples, width, reference, subject) in enumerate(cases):
        key = f"twa:limit:{index}"
        for client in (diff.reference, diff.subject):
            load(client, key, samples)
        command = ("TS.RANGE", key, "-", "+", "AGGREGATION", "twa", width)
        assert rows(diff.reference.execute_command(*command)) == reference
        assert rows(diff.subject.execute_command(*command)) == subject


def test_div0073_twa_revrange_is_range_reversed(diff):
    """DIV-0073: the reference's TS.REVRANGE gives a bucket next to a NaN another value
    and drops an EMPTY edge row; the module's is its TS.RANGE reversed."""
    samples = [(t, "NaN") for t in range(9)]
    samples[3], samples[5] = (3, 0), (5, 1)
    cases = [
        (samples, ("-", "+", "AGGREGATION", "twa", 2),
         [[4, 0.75], [2, 0.25]], [[4, 0.75], [2, 0.0]]),
        ([(0, "NaN")], ("-", 0, "ALIGN", 1, "AGGREGATION", "twa", 3, "EMPTY"),
         [], [[0, float("nan")]]),
    ]
    for index, (points, query, reference, subject) in enumerate(cases):
        key = f"twa:direction:{index}"
        for client in (diff.reference, diff.subject):
            load(client, key, points)
        assert same_rows(rows(diff.reference.execute_command("TS.REVRANGE", key, *query)), reference)
        assert same_rows(rows(diff.subject.execute_command("TS.REVRANGE", key, *query)), subject)
        forward = rows(diff.subject.execute_command("TS.RANGE", key, *query))
        assert same_rows(forward[::-1], subject)

