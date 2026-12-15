"""The module's `twa` against itself, on random series.

Each property states a relation between two reads or writes of the module: a reverse
read and the forward one, a column and the same aggregator alone, a batch and single
writes, TS.JOIN and TS.RANGE over the joined rows, a corrected rule and a replay. The
values themselves are checked against the reference in
`tests/compat/test_compat_twa_properties.py`, and against the Rust properties in
`src/aggregators/twa_tests.rs`.

  TWA_MAX_EXAMPLES=N   examples per property (default 100)
  TWA_RANDOM=1         a new seed each run (default: a fixed seed, so CI is repeatable)
"""

import json
import math
import os

from hypothesis import HealthCheck, assume, given, settings
from hypothesis import strategies as st

from twa_strategies import (
    MODULE_PARTNERS, LIST_PARTNERS, batch_and_single, column, compaction_rule, join_case, load,
    mismatch, range_query, same_rows, series,
)
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase

_SETTINGS = settings(
    max_examples=int(os.environ.get("TWA_MAX_EXAMPLES", "100")),
    derandomize=not os.environ.get("TWA_RANDOM"),
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.filter_too_much],
)


def _exact(reply):
    """A reply with every value as a float and NaN as a string, so `==` compares bits.
    Timestamps arrive as integers and stay integers: near the timestamp limit two of them
    can be the same float."""
    if isinstance(reply, (list, tuple)):
        return [_exact(part) for part in reply]
    if isinstance(reply, int):
        return reply
    value = float(reply)
    return "NaN" if math.isnan(value) else value


class TestTWAProperties(ValkeyTimeSeriesTestCaseBase):
    def fresh(self):
        self.client.flushall()
        return self.client

    def test_bucket_end_timestamps_near_the_limit_saturate_as_for_avg(self):
        """A bucket that ends past the last timestamp reports it, for `twa` as for `avg`
        (the reference wraps it negative, so tests/compat steers clear of this case)."""
        client = self.fresh()
        top = 2**63 - 1
        load(client, "twa:top", [(top - 150, 1), (top - 60, 4), (top - 5, 2)])
        for bucket_timestamp in ("+", "~"):
            stamps = {
                aggregator: [row[0] for row in client.execute_command(
                    "TS.RANGE", "twa:top", "-", "+", "AGGREGATION", aggregator, 50,
                    "BUCKETTIMESTAMP", bucket_timestamp)]
                for aggregator in ("twa", "avg")
            }
            assert stamps["twa"] == stamps["avg"], stamps
            assert stamps["twa"][-1] == top, stamps

    def test_join_align_end_with_an_open_end_aligns_on_the_last_row(self):
        """`ALIGN end` with a `+` end aligns on the last joined row, with COUNT too: the
        join must read to the tail, not stop at the window's first row."""
        client = self.fresh()
        load(client, "twa:left", [(0, 0), (7, 7), (23, 23)])
        load(client, "twa:right", [(0, 0), (7, 0), (23, 0)])
        join = ("TS.JOIN", "twa:left", "twa:right", "-", "+")
        tail = ("REDUCE", "sum", "AGGREGATION", "twa", 10, "ALIGN", "end")
        rows = [[0, 1.5], [3, 8.0], [23, 23.0]]
        assert _exact(client.execute_command(*join, *tail)) == rows
        assert _exact(client.execute_command(*join, "COUNT", 1, *tail)) == rows[:1]

    def test_retention_does_not_move_an_align_start_grid(self):
        """Retention clips the window, but `ALIGN start` anchors the grid on the requested
        start, as for `avg`. The rows are the reference's."""
        client = self.fresh()
        load(client, "twa:kept", [(t, t % 7) for t in range(0, 301, 10)], "RETENTION", 100)
        rows = {
            aggregator: _exact(client.execute_command(
                "TS.RANGE", "twa:kept", 150, 300, "ALIGN", "start", "AGGREGATION", aggregator, 30))
            for aggregator in ("twa", "avg")
        }
        assert rows["twa"] == [[180, 2.0], [210, 10 / 3], [240, 3.0], [270, 8 / 3], [300, 6.0]]
        assert [t for t, _ in rows["twa"]] == [t for t, _ in rows["avg"]]

    @_SETTINGS
    @given(data=st.data(), shape=st.sampled_from(["RANGE", "MRANGE", "NRANGE"]))
    def test_reverse_read_is_the_forward_read_reversed(self, data, shape):
        """A bucket has one value (DIV-0073): TS.REVRANGE, ungrouped TS.MREVRANGE and
        TS.NREVRANGE only list the forward rows newest first, and COUNT keeps the newest."""
        client = self.fresh()
        samples = data.draw(series(), label="samples")
        load(client, "twa:model", samples, "LABELS", "twa:model", "1")
        command = data.draw(
            range_query("twa:model", samples, LIST_PARTNERS + MODULE_PARTNERS), label="command")
        count = command[command.index("COUNT") + 1] if "COUNT" in command else None
        uncounted = tuple(a for i, a in enumerate(command)
                          if a != "COUNT" and command[i - 1] != "COUNT")

        def read(reverse, arguments):
            name = f"TS.{shape[:-5]}{'REV' if reverse else ''}RANGE"
            if shape == "MRANGE":
                reply = client.execute_command(name, *arguments, "FILTER", "twa:model=1")
                groups = list(reply.values()) if isinstance(reply, dict) else reply
                return _exact(groups[0][-1])
            if shape == "NRANGE":
                return _exact(client.execute_command(name, 1, "twa:model", *arguments))
            return _exact(client.execute_command(name, "twa:model", *arguments))

        expected = read(False, uncounted[2:])[::-1][:count]
        actual = read(True, command[2:])
        assert expected == actual, mismatch(
            samples=samples, shape=shape, command=command, forward=expected, backward=actual)

    @_SETTINGS
    @given(data=st.data(), alone=st.sampled_from((None,) + LIST_PARTNERS + MODULE_PARTNERS))
    def test_nrange_of_one_key_equals_its_range(self, data, alone):
        """TS.NRANGE of one key lists that key's TS.RANGE rows, for `twa` lists and for
        each other aggregator alone (`alone`)."""
        client = self.fresh()
        samples = data.draw(series(), label="samples")
        load(client, "twa:model", samples)
        command = list(data.draw(
            range_query("twa:model", samples, LIST_PARTNERS + MODULE_PARTNERS), label="command"))
        reverse = command[0] == "TS.REVRANGE"
        if alone:
            command[command.index("AGGREGATION") + 1] = alone
            # Known, not TWA: TS.NREVRANGE fills `last` forward (factory item
            # vt-ts-nrevrange-last-with-empty-nan).
            assume(not (alone == "last" and reverse and "EMPTY" in command))
        expected = [[row[0], *_exact(row[1:])] for row in client.execute_command(*command)]
        nrange = client.execute_command(
            "TS.NREVRANGE" if reverse else "TS.NRANGE", 1, "twa:model", *command[2:])
        actual = [[timestamp, *_exact(values)] for timestamp, values in nrange]
        assert expected == actual, mismatch(
            samples=samples, command=command, range=expected, nrange=actual)

    @_SETTINGS
    @given(data=st.data())
    def test_a_column_beside_twa_equals_that_column_alone(self, data):
        """Each column of `twa,X` is X's own forward reply on the buckets X reports, newest
        first in a reverse read (DIV-0073): `last` with EMPTY depends on the direction alone.

        Without COUNT: a list reports the union of its columns' buckets, so COUNT
        keeps a different first n buckets for `twa,X` than for X alone.
        """
        client = self.fresh()
        samples = data.draw(series(near_limit=False), label="samples")
        # Retention clips the window but not the grid an explicit start anchors.
        retention = data.draw(st.sampled_from([0, 0]) | st.integers(1, 160), label="retention")
        load(client, "twa:model", samples, "RETENTION", retention)
        command = data.draw(
            range_query("twa:model", samples, LIST_PARTNERS + MODULE_PARTNERS), label="command")
        self.assert_columns_equal_them_alone(client, samples, command)

    @settings(_SETTINGS, max_examples=5 * _SETTINGS.max_examples)
    @given(data=st.data())
    def test_last_beside_twa_with_empty_equals_last_alone(self, data):
        """The case above that `last`'s EMPTY fill makes hard, drawn every time. It needs
        a window that opens after samples and holds NaNs, hence the extra examples."""
        client = self.fresh()
        samples = data.draw(series(near_limit=False), label="samples")
        load(client, "twa:model", samples)
        command = list(data.draw(range_query("twa:model", samples, ("last",)), label="command"))
        at = command.index("AGGREGATION") + 1
        if command[at] == "twa":
            command[at] = data.draw(st.sampled_from(["twa,last", "last,twa"]), label="list")
        if "EMPTY" not in command:
            command.append("EMPTY")
        self.assert_columns_equal_them_alone(client, samples, tuple(command))

    def assert_columns_equal_them_alone(self, client, samples, command):
        if "COUNT" in command:
            at = command.index("COUNT")
            command = command[:at] + command[at + 2:]
        names = command[command.index("AGGREGATION") + 1].split(",")
        mixed = client.execute_command(*command)
        reverse = command[0] == "TS.REVRANGE"
        for name in names:
            alone = ["TS.RANGE", *command[1:]]
            alone[alone.index("AGGREGATION") + 1] = name
            expected = column(alone, client.execute_command(*alone), name)
            if reverse:
                expected.reverse()
            reported = {t for t, _ in expected}
            actual = [row for row in column(command, mixed, name) if row[0] in reported]
            assert same_rows(expected, actual), mismatch(
                samples=samples, command=command, column=name, alone=expected, mixed=actual)

    @settings(_SETTINGS, max_examples=5 * _SETTINGS.max_examples)
    @given(case=join_case())
    def test_join_twa_equals_the_range_of_the_joined_rows(self, case):
        """TS.JOIN twa averages the joined timeline: the same TS.RANGE twa over a key that
        holds the joined rows, neighbors outside the window included. A closing row past
        a closed end is rare in a draw, hence the extra examples."""
        client = self.fresh()
        left, right, command, joined, query = case
        load(client, "twa:left", left)
        load(client, "twa:right", right)
        # SEMI and ANTI have no REDUCE: a row is `[left, None]`, and twa reads the left value.
        timeline = [(int(row[0][0]), row[0][1]) if isinstance(row[0], list) else
                    (int(row[0]), row[1]) for row in client.execute_command(*joined)]
        load(client, "twa:joined", timeline)
        # TS.RANGE takes `ALIGN start` only with an explicit start (and `end` with an explicit
        # end); TS.JOIN resolves them to the joined rows' own edge, as `-` and `+` are.
        query = list(query)
        at = query.index("ALIGN") + 1
        edge = {("start", "-"): 0, ("end", "+"): -1}.get((query[at], query[2 if query[at] == "start" else 3]))
        if edge is not None:
            query[at] = timeline[edge][0] if timeline else 0
        expected = _exact(client.execute_command(*query))
        actual = _exact(client.execute_command(*command))
        assert expected == actual, mismatch(
            left=left, right=right, command=command, timeline=timeline, range=expected, join=actual)

    def stream(self, samples, rule, create=()):
        """Feed `samples` through a twa rule from `twa:src` to `twa:dst`."""
        client = self.client
        width, alignment = rule
        client.execute_command("TS.CREATE", "twa:src", *create)
        client.execute_command("TS.CREATE", "twa:dst")
        client.execute_command(
            "TS.CREATERULE", "twa:src", "twa:dst", "AGGREGATION", "twa", width, alignment)
        for timestamp, value in samples:
            client.execute_command("TS.ADD", "twa:src", timestamp, value)

    @_SETTINGS
    @given(samples=series(near_limit=False), rule=compaction_rule())
    def test_streaming_compaction_reads_the_same_backwards(self, samples, rule):
        self.fresh()
        self.stream(samples, rule)
        forward = _exact(self.client.execute_command("TS.RANGE", "twa:dst", "-", "+"))
        backward = _exact(self.client.execute_command("TS.REVRANGE", "twa:dst", "-", "+"))
        assert forward[::-1] == backward, mismatch(
            samples=samples, rule=rule, forward=forward, backward=backward)

    @_SETTINGS
    @given(
        samples=series(near_limit=False, min_size=2),
        rule=compaction_rule(),
        edits=st.lists(st.one_of(
            st.tuples(st.just("add"), st.integers(0, 160), st.integers(-20, 20)),
            st.tuples(st.just("add"), st.integers(0, 160), st.just("NaN")),
            st.tuples(st.just("del"), st.integers(0, 160), st.integers(0, 20)),
        ), min_size=1, max_size=4),
    )
    def test_compaction_after_edits_equals_replaying_the_final_source(self, samples, rule, edits):
        """COMPATIBILITY.md: corrections and deletions rebuild with the same bucket math, so
        the destination equals a new rule fed the final source in time order."""
        client = self.fresh()
        self.stream(samples, rule, ("DUPLICATE_POLICY", "LAST"))
        for kind, timestamp, argument in edits:
            if kind == "add":
                client.execute_command("TS.ADD", "twa:src", timestamp, argument)
            else:
                client.execute_command("TS.DEL", "twa:src", timestamp, timestamp + argument)
        final = client.execute_command("TS.RANGE", "twa:src", "-", "+")
        width, alignment = rule
        client.execute_command("TS.CREATE", "twa:replay")
        client.execute_command("TS.CREATE", "twa:replay:dst")
        client.execute_command(
            "TS.CREATERULE", "twa:replay", "twa:replay:dst", "AGGREGATION", "twa", width, alignment)
        for timestamp, value in final:
            client.execute_command("TS.ADD", "twa:replay", timestamp, value)
        expected = _exact(client.execute_command("TS.RANGE", "twa:replay:dst", "-", "+"))
        actual = _exact(client.execute_command("TS.RANGE", "twa:dst", "-", "+"))
        assert expected == actual, mismatch(
            samples=samples, rule=rule, edits=edits, final=final, replay=expected, module=actual)

    @_SETTINGS
    @given(
        samples=series(near_limit=False, min_size=2),
        rule=compaction_rule(),
        retention=st.sampled_from([0, 5, 10, 30, 100]),
        data=st.data(),
    )
    def test_madd_equals_the_same_writes_one_by_one(self, samples, rule, retention, data):
        """TS.MADD after earlier writes applies its items in order; the destination cannot tell
        it from TS.ADDs, repeated timestamps included."""
        self.fresh()
        repeats = data.draw(st.lists(st.tuples(
            st.sampled_from([t for t, _ in samples]), st.integers(-20, 20)), max_size=3),
            label="repeats")
        shuffled = data.draw(st.permutations(samples + repeats), label="order")
        cut = data.draw(st.integers(0, len(shuffled) - 1), label="cut")
        prefix, writes = shuffled[:cut], shuffled[cut:]
        single, batch = batch_and_single(self.client, rule, retention, prefix, writes, lambda source: (
            self.client.execute_command("TS.MADD", *(a for t, v in writes for a in (source, t, v)))))
        assert same_rows(single, batch), mismatch(prefix=prefix, writes=writes, rule=rule,
                                                  retention=retention, single=single, batch=batch)

    @_SETTINGS
    @given(
        samples=series(near_limit=False, min_size=2),
        rule=compaction_rule(),
        retention=st.sampled_from([0, 5, 10, 30, 100]),
        data=st.data(),
    )
    def test_addbulk_equals_the_same_writes_one_by_one(self, samples, rule, retention, data):
        """TS.ADDBULK after earlier writes equals its samples as TS.ADDs in time order.
        JSON has no NaN, so the payload holds only numbers."""
        self.fresh()
        shuffled = data.draw(st.permutations(samples), label="order")
        cut = data.draw(st.integers(1, len(shuffled) - 1), label="cut")
        prefix = shuffled[:cut]
        writes = sorted((t, 0 if v == "NaN" else v) for t, v in shuffled[cut:])
        payload = json.dumps({"timestamps": [t for t, _ in writes], "values": [v for _, v in writes]})
        single, batch = batch_and_single(self.client, rule, retention, prefix, writes, lambda source: (
            self.client.execute_command("TS.ADDBULK", source, payload)))
        assert same_rows(single, batch), mismatch(
            prefix=prefix, writes=writes, rule=rule, retention=retention, single=single, batch=batch)
