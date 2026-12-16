"""TWA compaction edits obey the same bucket calculation as forward traversal."""
import itertools
import json
import os

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from twa_strategies import batch_and_single
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase


def assert_rows(actual, expected):
    assert len(actual) == len(expected), (actual, expected)
    for (timestamp, value), (expected_timestamp, expected_value) in zip(actual, expected):
        assert timestamp == expected_timestamp
        assert float(value) == pytest.approx(float(expected_value), nan_ok=True)


class TestTWACompaction(ValkeyTimeSeriesTestCaseBase):
    def rule(self, source="twa:source", destination="twa:destination", width=10, alignment=0):
        for key in (source, destination):
            self.client.execute_command("TS.CREATE", key, "DUPLICATE_POLICY", "last")
        self.client.execute_command("TS.CREATERULE", source, destination,
                                    "AGGREGATION", "twa", width, alignment)

    def add(self, points, key="twa:source"):
        for timestamp, value in points:
            self.client.execute_command("TS.ADD", key, timestamp, value)

    def rows(self, key="twa:destination", latest=False):
        return self.client.execute_command("TS.RANGE", key, "-", "+", *(("LATEST",) if latest else ()))

    def test_corrections_and_deletions_refresh_neighboring_buckets(self):
        self.rule()
        self.add([(0, 0), (5, 5), (10, 10), (15, 15), (20, 20)])
        assert_rows(self.rows(), [(0, 5), (10, 15)])
        self.add([(10, 30)])
        assert_rows(self.rows(), [(0, 10), (10, 20)])
        self.add([(15, 45), (25, 25)])
        assert_rows(self.rows(latest=True), [(0, 10), (10, 35), (20, 22.5)])
        self.client.execute_command("TS.DEL", "twa:source", 10, 10)
        assert_rows(self.rows(latest=True), [(0, 8.75), (10, 33.75), (20, 22.5)])
        self.client.execute_command("TS.DEL", "twa:source", 15, 15)
        assert_rows(self.rows(latest=True), [(0, 5), (20, 22.5)])
        self.add([(30, 30)])
        assert_rows(self.rows(), [(0, 5), (20, 25)])

    def test_nan_correction_uses_one_bucket_math(self):
        self.rule()
        self.add([(2, 2), (8, "NaN"), (12, 12), (18, "NaN"), (22, 22)])
        assert_rows(self.rows(latest=True), [(0, 6), (10, 15), (20, 21)])
        self.add([(12, 120)])
        assert_rows(self.rows(latest=True), [(0, 49.2), (10, 86.28), (20, 31.8)])

    @pytest.mark.parametrize("points", [[(14, 14)], [(14, 14), (16, 16)]])
    def test_deleting_no_samples_preserves_latest(self, points):
        self.rule()
        self.add(points)
        before = self.rows(latest=True)
        assert self.client.execute_command("TS.DEL", "twa:source", 0, 10) == 0
        assert_rows(self.rows(latest=True), before)

    def test_emptying_source_resets_publication_eligibility(self):
        self.rule()
        self.add([(11, 11)])
        self.client.execute_command("TS.DEL", "twa:source", 0, 20)
        self.add([(16, "NaN"), (24, "NaN")])
        assert_rows(self.rows(latest=True), [(20, 0)])
        self.add([(25, 25), (30, 30)])
        assert_rows(self.rows(), [(20, 27.5)])

    @pytest.mark.parametrize("alignment", [0, 3, 17])
    def test_rebuilt_buckets_match_full_forward_traversal(self, alignment):
        self.rule(alignment=alignment)
        self.add([(0, 1), (2, 9), (8, "NaN"), (12, 13), (18, 3), (22, 37), (42, 8)])
        for timestamp, value in [(8, 7), (12, "NaN"), (2, -5), (18, 30), (22, 22)]:
            self.add([(timestamp, value)])
            expected = self.client.execute_command(
                "TS.RANGE", "twa:source", "-", "+", "AGGREGATION", "twa", 10,
                "ALIGN", alignment)
            # The final source bucket is still open.
            assert_rows(self.rows(), expected[:-1])

    @pytest.mark.parametrize("order", list(itertools.permutations([0, 5, 10, 15, 20])))
    def test_batch_and_ordered_writes_reconstruct_same_closed_buckets(self, order):
        self.rule()
        args = list(itertools.chain.from_iterable(("twa:source", t, t + 1) for t in order))
        self.client.execute_command("TS.MADD", *args)
        assert_rows(self.rows(), [(0, 6), (10, 16)])

    def test_batch_back_fill_refreshes_neighbors_at_their_own_retention_floor(self):
        """A batch that back-fills an old bucket must not let a sample retention later drops
        into the next bucket: the batch equals the same writes one by one."""
        expected = None
        for batch in (False, True):
            source, destination = f"floor:{batch}:source", f"floor:{batch}:destination"
            self.client.execute_command("TS.CREATE", source, "RETENTION", 1000)
            self.client.execute_command("TS.CREATE", destination)
            self.client.execute_command(
                "TS.CREATERULE", source, destination, "AGGREGATION", "twa", 100)
            self.add([(1010, 1)], source)
            later = [(150, 5), (1500, 9), (1050, 3)]
            if batch:
                self.client.execute_command(
                    "TS.MADD", *itertools.chain.from_iterable((source, t, v) for t, v in later))
            else:
                self.add(later, source)
            rows = self.rows(destination)
            if expected is None:
                expected = rows
        assert_rows(rows, expected)
        assert_rows(rows, [(100, 4.883720930232558), (1000, 2.7407407407407405)])

    def test_madd_back_fill_under_retention_equals_single_writes(self):
        """A later item that raises the retention floor must not reach a bucket an earlier
        back-fill already published: 77 lands after 55, whose bucket the floor then cuts."""
        writes = [(151, 4), (11, "NaN"), (55, 16), (49, "NaN"), (77, "NaN"), (180, -7)]
        single, batch = batch_and_single(self.client, (10, 0), 100, [], writes, lambda source: (
            self.client.execute_command(
                "TS.MADD", *itertools.chain.from_iterable((source, t, v) for t, v in writes))))
        assert_rows(batch, single)
        assert_rows(batch, [(50, 15.6875), (150, 2.293103448275862)])

    def test_madd_repeat_beside_a_bucket_retention_dropped_equals_single_writes(self):
        """Bucket 90 carried the sample at 0 in from its line; once retention drops it, the
        repeat at 109 refreshes bucket 90 without it, in the batch as one by one."""
        writes = [(109, 3), (109, 7)]
        single, batch = batch_and_single(self.client, (10, 0), 30, [(0, 3), (91, 1)], writes,
                                         lambda source: self.client.execute_command(
            "TS.MADD", *itertools.chain.from_iterable((source, t, v) for t, v in writes)))
        assert_rows(batch, single)
        assert_rows(batch, [(0, 2.89010989010989), (90, 2.5)])

    def test_madd_beside_a_nan_that_hides_a_dropped_sample_equals_single_writes(self):
        """Bucket 10's newest sample before it is the NaN at 8; the real one it carries in,
        at 2, is below the floor 5 that the batch's 35 sets."""
        writes = [(35, 3), (35, -9)]
        single, batch = batch_and_single(
            self.client, (10, 0), 30, [(2, 1), (8, "NaN"), (12, -19), (15, -14)], writes,
            lambda source: self.client.execute_command(
                "TS.MADD", *itertools.chain.from_iterable((source, t, v) for t, v in writes)))
        assert_rows(batch, single)
        assert_rows(batch, [(0, -7), (10, -14.546875)])

    def test_addbulk_back_fill_under_retention_equals_single_writes(self):
        writes = [(2, -20), (93, 20), (100, 3)]
        payload = json.dumps({"timestamps": [t for t, _ in writes], "values": [v for _, v in writes]})
        single, batch = batch_and_single(
            self.client, (25, 0), 30, [(102, -7), (118, 17), (21, 2)], writes,
            lambda source: self.client.execute_command("TS.ADDBULK", source, payload))
        assert_rows(batch, single)
        assert_rows(batch, [(75, 9.5)])

    def test_neighbor_refresh_keeps_a_bucket_retention_has_partly_dropped(self):
        """A back-fill next to a bucket whose source samples retention dropped leaves it."""
        self.client.execute_command("TS.CREATE", "twa:source", "RETENTION", 100)
        self.client.execute_command("TS.CREATE", "twa:destination")
        self.client.execute_command(
            "TS.CREATERULE", "twa:source", "twa:destination", "AGGREGATION", "twa", 2)
        self.add([(0, 0), (2, "NaN"), (1, "NaN"), (4, "NaN"), (101, "NaN"), (3, "NaN")])
        assert_rows(self.rows(), [(0, 0)])

    @pytest.mark.parametrize("first,second", [("twa", "sum"), ("sum", "twa")])
    def test_cascades_receive_actual_changed_buckets(self, first, second):
        for key in ("chain:source", "chain:middle", "chain:destination"):
            self.client.execute_command("TS.CREATE", key, "DUPLICATE_POLICY", "last")
        for source, dest, kind in [("chain:source", "chain:middle", first),
                                   ("chain:middle", "chain:destination", second)]:
            self.client.execute_command("TS.CREATERULE", source, dest, "AGGREGATION", kind, 10)
        self.add([(0, 0), (5, 5), (10, 10), (15, 15), (20, 20), (25, 25), (30, 30), (35, 35)],
                 "chain:source")
        for command in [("TS.ADD", "chain:source", 10, 30),
                        ("TS.DEL", "chain:source", 10, 10),
                        ("TS.DEL", "chain:source", 25, 35),
                        ("TS.ADD", "chain:source", 40, 40)]:
            self.client.execute_command(*command)
            expected = self.client.execute_command(
                "TS.RANGE", "chain:middle", "-", "+", "AGGREGATION", second, 10)
            assert_rows(self.rows("chain:destination"), expected[:-1])

    @pytest.mark.parametrize("first", ["twa", "avg"])
    def test_a_back_fill_leaves_a_chained_rules_open_bucket_as_avg_does(self, first):
        """A back-fill refreshes the twa neighbors as written samples. It does not mark them as
        a removed span, which would make the next rule rebuild its open bucket and count the
        middle samples written before that rule existed."""
        for key in ("chain:source", "chain:middle", "chain:destination"):
            self.client.execute_command("TS.CREATE", key, "DUPLICATE_POLICY", "last")
        self.client.execute_command(
            "TS.CREATERULE", "chain:source", "chain:middle", "AGGREGATION", first, 10)
        self.add([(t, t) for t in range(0, 131, 10)], "chain:source")
        self.client.execute_command(
            "TS.CREATERULE", "chain:middle", "chain:destination", "AGGREGATION", "count", 100)
        self.add([(140, 140), (150, 150)], "chain:source")
        latest = ("TS.GET", "chain:destination", "LATEST")
        assert self.client.execute_command(*latest) == [100, b"2"]
        self.client.execute_command("TS.ADD", "chain:source", 55, 999)
        assert self.client.execute_command(*latest) == [100, b"2"]

    def test_dump_restore_preserves_open_integral_and_links(self):
        self.rule()
        self.add([(2, 2), (8, "NaN"), (12, 12)])
        before = self.rows(latest=True)
        payload = self.client.execute_command("DUMP", "twa:source")
        self.client.execute_command("RESTORE", "twa:source", 0, payload, "REPLACE")
        assert_rows(self.rows(latest=True), before)
        self.add([(22, 22)])
        assert_rows(self.rows(latest=True), [(0, 6), (10, 15), (20, 21)])

    def test_large_values_over_a_long_bucket_stay_finite_across_restore(self):
        """value x duration passes f64::MAX here; the average of 1e300 is still 1e300."""
        width = 10**10
        self.rule(width=width)
        self.add([(0, 1e300), (10**9, 1e300)])
        assert_rows(self.rows(latest=True), [(0, 1e300)])
        payload = self.client.execute_command("DUMP", "twa:source")
        self.client.execute_command("RESTORE", "twa:source", 0, payload, "REPLACE")
        self.add([(2 * 10**9, 1e300), (width, 1e300)])
        assert_rows(self.rows(), [(0, 1e300)])
        query = ("TS.RANGE", "twa:source", "-", "+", "AGGREGATION", "twa", width)
        assert_rows(self.client.execute_command(*query), [(0, 1e300), (width, 1e300)])

    @pytest.mark.parametrize("aggregators,row", [("twa", [80, 9]), ("twa,last", [80, 9, 9])])
    def test_latest_open_bucket_does_not_widen_empty_fill(self, aggregators, row):
        """LATEST's open bucket is a bucket of its own: EMPTY reports no gap before it, as for
        `last` alone and in RedisTimeSeries 8.12."""
        self.client.execute_command("TS.CREATE", "latest:source")
        self.client.execute_command("TS.CREATE", "latest:destination")
        self.client.execute_command(
            "TS.CREATERULE", "latest:source", "latest:destination", "AGGREGATION", "last", 20)
        self.add([(38, 5), (81, 9)], "latest:source")
        reply = self.client.execute_command(
            "TS.RANGE", "latest:destination", 71, 132, "LATEST",
            "AGGREGATION", aggregators, 10, "EMPTY")
        assert [[int(r[0]), *map(float, r[1:])] for r in reply] == [row]

    def test_latest_bucket_beside_a_stored_sample_at_its_timestamp_keeps_the_gap_row(self):
        """A sample written straight into the destination at the open bucket's timestamp is
        stored data: EMPTY still reports the gap before it, as RedisTimeSeries 8.12 does."""
        self.client.execute_command("TS.CREATE", "latest:source")
        self.client.execute_command("TS.CREATE", "latest:destination")
        self.client.execute_command(
            "TS.CREATERULE", "latest:source", "latest:destination", "AGGREGATION", "last", 10)
        self.add([(38, 5), (81, 9)], "latest:source")
        self.add([(80, 100)], "latest:destination")
        reply = self.client.execute_command(
            "TS.RANGE", "latest:destination", 71, 132, "LATEST",
            "AGGREGATION", "twa", 10, "EMPTY")
        assert [(int(t), float(v)) for t, v in reply][0] == (70, 91.45)

    def test_policy_creates_a_streaming_twa_rule(self):
        self.client.execute_command("CONFIG", "SET", "ts.ts-compaction-policy", "twa:10ms:0")
        try:
            self.add([(2, 2), (12, 12), (22, 22)], "policy:twa")
            assert_rows(self.rows("policy:twa_TWA_10"), [(0, 6), (10, 15)])
        finally:
            self.client.execute_command("CONFIG", "SET", "ts.ts-compaction-policy", "")

    @pytest.mark.parametrize("points", [
        [(2, "NaN"), (12, "NaN")], [(2, 2), (8, "NaN"), (12, "NaN")],
    ])
    def test_restore_preserves_nan_only_bucket_state(self, points):
        self.rule()
        self.add(points)
        before = self.rows(latest=True)
        payload = self.client.execute_command("DUMP", "twa:source")
        self.client.execute_command("RESTORE", "twa:source", 0, payload, "REPLACE")
        assert_rows(self.rows(latest=True), before)
        self.add([(22, "NaN")])
        assert_rows(self.rows(latest=True), before[:-1] + [(20, 0)])


# Writes that leave every TwaState field in use at the reload: a carried-in sample, a NaN
# after the last real one, values whose area overflows f64 (the scaled area), and a bucket
# whose only real sample is the incoming one (a point value with no covered time).
_RESTORE_VALUE = st.one_of(
    st.just("NaN"), st.integers(-20, 20), st.sampled_from([1e300, -1e300]))
_RESTORE_WRITES = st.lists(
    st.tuples(st.integers(1, 7), _RESTORE_VALUE), min_size=1, max_size=25)


class TestTWARuleRestore(ValkeyTimeSeriesTestCaseBase):
    """A twa rule's open bucket round-trips through RDB field for field."""

    def digest(self, key):
        return self.client.execute_command("DEBUG", "DIGEST-VALUE", key)

    def rule(self, prefix, width, alignment):
        source, destination = f"{prefix}:src", f"{prefix}:dst"
        for key in (source, destination):
            self.client.execute_command("TS.CREATE", key)
        self.client.execute_command(
            "TS.CREATERULE", source, destination, "AGGREGATION", "twa", width, alignment)
        return source, destination

    @settings(max_examples=int(os.environ.get("TWA_MAX_EXAMPLES", "100")),
              deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(writes=_RESTORE_WRITES, split=st.integers(0, 25), width=st.sampled_from([3, 10]),
           alignment=st.integers(0, 9), how=st.sampled_from(["restore", "reload"]))
    def test_restored_rule_continues_as_one_never_saved(self, writes, split, width, alignment,
                                                        how):
        """`DEBUG DIGEST-VALUE` hashes every TwaState field, so an equal digest after DUMP and
        RESTORE, or after DEBUG RELOAD, means the open bucket came back exactly. The restored
        rule then publishes, and shows under LATEST, what a twin that was never saved does."""
        c = self.client
        c.flushall()
        points, timestamp = [], 0
        for step, value in writes:
            timestamp += step
            points.append((timestamp, value))
        split = min(split, len(points))
        source, destination = self.rule("saved", width, alignment % width)
        for point in points[:split]:
            c.execute_command("TS.ADD", source, *point)
        before = self.digest(source), c.execute_command("TS.RANGE", destination, "-", "+", "LATEST")
        if how == "restore":
            payload = c.execute_command("DUMP", source)
            c.execute_command("RESTORE", source, 0, payload, "REPLACE")
        else:
            c.execute_command("DEBUG", "RELOAD")
        after = self.digest(source), c.execute_command("TS.RANGE", destination, "-", "+", "LATEST")
        assert after == before

        twin_source, twin_destination = self.rule("twin", width, alignment % width)
        for point in points:
            c.execute_command("TS.ADD", twin_source, *point)
        for point in points[split:]:
            c.execute_command("TS.ADD", source, *point)
        for latest in ((), ("LATEST",)):
            assert (c.execute_command("TS.RANGE", destination, "-", "+", *latest)
                    == c.execute_command("TS.RANGE", twin_destination, "-", "+", *latest))


# One write to the source of a twa rule: an append, a back-fill, a batch that mixes both, a
# repeat under another duplicate policy, or a deletion.
@st.composite
def _source_write(draw, high):
    value = draw(st.one_of(st.just("NaN"), st.integers(-20, 20)))
    kind = draw(st.sampled_from(["add", "backfill", "madd", "dup", "del"]))
    if kind == "add":
        return ("TS.ADD", "src", high + draw(st.integers(1, 8)), value)
    if kind == "backfill":
        return ("TS.ADD", "src", draw(st.integers(0, max(high, 0))), value)
    if kind == "dup":
        return ("TS.ADD", "src", draw(st.integers(0, max(high, 0))), value,
                "ON_DUPLICATE", draw(st.sampled_from(["FIRST", "MIN", "MAX", "SUM"])))
    if kind == "del":
        low = draw(st.integers(0, max(high, 0)))
        return ("TS.DEL", "src", low, low + draw(st.integers(0, 12)))
    items = []
    for _ in range(draw(st.integers(1, 6))):
        stamp = draw(st.one_of(st.integers(0, max(high, 0)), st.integers(high + 1, high + 12)))
        items += ["src", stamp, draw(st.one_of(st.just("NaN"), st.integers(-20, 20)))]
    return ("TS.MADD", *items)


@st.composite
def _write_sequences(draw):
    writes, high = [], 0
    for _ in range(draw(st.integers(1, 30))):
        write = draw(_source_write(high))
        if write[0] in ("TS.ADD", "TS.MADD"):
            high = max([high] + [int(x) for x in write[2::3] if write[0] == "TS.MADD"]
                       + ([int(write[2])] if write[0] == "TS.ADD" else []))
        writes.append(write)
    return writes


class TestTWARuleMatchesQuery(ValkeyTimeSeriesTestCaseBase):
    """A twa rule's closed buckets are the twa query of its source, whatever the writes."""

    @settings(max_examples=int(os.environ.get("TWA_MAX_EXAMPLES", "100")),
              deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(writes=_write_sequences(), width=st.sampled_from([1, 3, 5, 10, 25]),
           alignment=st.integers(0, 24))
    def test_closed_buckets_equal_the_query_after_every_write(self, writes, width, alignment):
        """Without retention, every closed bucket the rule publishes, after each append,
        back-fill, batch or deletion, is the row `TS.RANGE ... AGGREGATION twa` gives for that
        bucket. The rule refreshes a bucket's neighbors only when a write can change them, so
        a refresh it skips wrongly shows here as a stale bucket."""
        c = self.client
        c.flushall()
        alignment %= width
        c.execute_command("TS.CREATE", "src", "DUPLICATE_POLICY", "LAST")
        c.execute_command("TS.CREATE", "dst")
        c.execute_command("TS.CREATERULE", "src", "dst", "AGGREGATION", "twa", width, alignment)
        for step, write in enumerate(writes):
            try:
                c.execute_command(*write)
            except Exception:
                continue
            last = c.execute_command("TS.GET", "src")
            if not last:
                continue
            # The bucket holding the source's last sample is still open.
            open_start = int(last[0]) - (int(last[0]) - alignment) % width
            expected = [row for row in c.execute_command(
                "TS.RANGE", "src", "-", "+", "AGGREGATION", "twa", width, "ALIGN", alignment)
                if int(row[0]) < open_start]
            published = [row for row in c.execute_command("TS.RANGE", "dst", "-", "+")
                         if int(row[0]) < open_start]
            try:
                assert_rows(published, expected)
            except AssertionError as error:
                raise AssertionError(f"after write {step} of {writes[:step + 1]}") from error


# Values and write kinds the one-level property above does not draw: infinities, INCRBY and
# DECRBY, and TS.ADDBULK.
_WIDE_VALUE = st.one_of(st.just("NaN"), st.just("inf"), st.just("-inf"), st.integers(-20, 20))


@st.composite
def _wide_write(draw, key, high):
    kind = draw(st.sampled_from(["add", "backfill", "madd", "dup", "del", "incr", "addbulk"]))
    if kind == "add":
        return ("TS.ADD", key, high + draw(st.integers(1, 8)), draw(_WIDE_VALUE))
    if kind == "backfill":
        return ("TS.ADD", key, draw(st.integers(0, max(high, 0))), draw(_WIDE_VALUE))
    if kind == "dup":
        return ("TS.ADD", key, draw(st.integers(0, max(high, 0))), draw(_WIDE_VALUE),
                "ON_DUPLICATE", draw(st.sampled_from(["FIRST", "MIN", "MAX", "SUM"])))
    if kind == "del":
        low = draw(st.integers(0, max(high, 0)))
        return ("TS.DEL", key, low, low + draw(st.integers(0, 12)))
    if kind == "incr":
        return (draw(st.sampled_from(["TS.INCRBY", "TS.DECRBY"])), key, draw(st.integers(1, 5)),
                "TIMESTAMP", high + draw(st.integers(0, 8)))
    stamps = draw(st.lists(st.one_of(st.integers(0, max(high, 0)),
                                     st.integers(high + 1, high + 12)), min_size=1, max_size=6))
    if kind == "addbulk":
        stamps = sorted(stamps)
        values = [draw(st.integers(-20, 20)) for _ in stamps]
        return ("TS.ADDBULK", key, json.dumps({"timestamps": stamps, "values": values}))
    items = []
    for stamp in stamps:
        items += [key, stamp, draw(_WIDE_VALUE)]
    return ("TS.MADD", *items)


def _written_stamps(write):
    if write[0] == "TS.ADD":
        return [int(write[2])]
    if write[0] == "TS.MADD":
        return [int(x) for x in write[2::3]]
    if write[0] in ("TS.INCRBY", "TS.DECRBY"):
        return [int(write[4])]
    if write[0] == "TS.ADDBULK":
        return json.loads(write[2])["timestamps"]
    return []


@st.composite
def _wide_sequences(draw, key="src"):
    writes, high = [], 0
    for _ in range(draw(st.integers(1, 30))):
        write = draw(_wide_write(key, high))
        high = max([high] + _written_stamps(write))
        writes.append(write)
    return writes


_CHAIN_AGGREGATORS = ["twa", "avg", "last", "first", "sum", "count", "min", "max"]


@st.composite
def _chains(draw):
    first = draw(st.sampled_from(["twa", "avg", "last"]))
    second = draw(st.sampled_from(_CHAIN_AGGREGATORS))
    if "twa" not in (first, second):
        second = "twa"
    width = draw(st.sampled_from([1, 3, 5, 10]))
    return (first, width, draw(st.integers(0, width - 1)),
            second, width * draw(st.integers(1, 4)), None)


def _closed_rows_match(c, key, query_key, aggregator, width, alignment, context):
    """`key`'s rows before the bucket that holds `query_key`'s last sample equal the query
    `TS.RANGE query_key ... AGGREGATION aggregator width ALIGN alignment`."""
    last = c.execute_command("TS.GET", query_key)
    if not last:
        return
    open_start = int(last[0]) - (int(last[0]) - alignment) % width
    expected = [row for row in c.execute_command(
        "TS.RANGE", query_key, "-", "+", "AGGREGATION", aggregator, width, "ALIGN", alignment)
        if int(row[0]) < open_start]
    published = [row for row in c.execute_command("TS.RANGE", key, "-", "+")
                 if int(row[0]) < open_start]
    try:
        assert_rows(published, expected)
    except AssertionError as error:
        raise AssertionError(f"{key} vs {aggregator} of {query_key}, {context}") from error


class TestTWAChainMatchesQuery(ValkeyTimeSeriesTestCaseBase):
    """Each level of a chain that holds a twa rule publishes the query of the level above it."""

    @settings(max_examples=int(os.environ.get("TWA_MAX_EXAMPLES", "100")),
              deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(writes=_wide_sequences(), chain=_chains())
    def test_each_level_equals_the_query_of_the_level_above(self, writes, chain):
        """Without retention, after each write, every closed bucket of `mid` is the query of
        `src`, and every closed bucket of `dst` is the query of `mid`. The writes include
        infinities, INCRBY and DECRBY, and TS.ADDBULK."""
        first, width, alignment, second, width2, _ = chain
        alignment2 = alignment % width2
        c = self.client
        c.flushall()
        c.execute_command("TS.CREATE", "src", "DUPLICATE_POLICY", "LAST")
        c.execute_command("TS.CREATE", "mid", "DUPLICATE_POLICY", "LAST")
        c.execute_command("TS.CREATE", "dst")
        c.execute_command("TS.CREATERULE", "src", "mid", "AGGREGATION", first, width, alignment)
        c.execute_command("TS.CREATERULE", "mid", "dst", "AGGREGATION", second, width2,
                          alignment2)
        for step, write in enumerate(writes):
            try:
                c.execute_command(*write)
            except Exception:
                continue
            context = f"after write {step} of {writes[:step + 1]}, chain {chain}"
            _closed_rows_match(c, "mid", "src", first, width, alignment, context)
            _closed_rows_match(c, "dst", "mid", second, width2, alignment2, context)


class TestTWAChainBatchEqualsSingleWrites(ValkeyTimeSeriesTestCaseBase):
    """A batch into the source of a twa -> twa chain leaves each level as single writes do."""

    def _levels(self, batch):
        c = self.client
        c.flushall()
        c.execute_command("TS.CREATE", "src")
        c.execute_command("TS.CREATE", "mid", "RETENTION", 15, "ENCODING", "COMPRESSED")
        c.execute_command("TS.CREATE", "dst")
        c.execute_command("TS.CREATERULE", "src", "mid", "AGGREGATION", "twa", 10)
        c.execute_command("TS.CREATERULE", "mid", "dst", "AGGREGATION", "twa", 20)
        c.execute_command("TS.ADD", "src", 116, 4)
        writes = [(57, 0), (147, 10)]
        if batch:
            c.execute_command("TS.MADD", *itertools.chain.from_iterable(("src", t, v)
                                                                         for t, v in writes))
        else:
            for timestamp, value in writes:
                c.execute_command("TS.ADD", "src", timestamp, value)
        return [c.execute_command("TS.RANGE", key, "-", "+") for key in ("mid", "dst")]

    def test_a_back_fill_and_an_append_reach_the_last_level_as_single_writes_do(self):
        """The back-fill at 57 writes `mid`'s bucket 50, which `dst`'s bucket 40 reads, before
        the append at 147 moves `mid`'s retention past it."""
        single = self._levels(batch=False)
        batch = self._levels(batch=True)
        for got, expected in zip(batch, single):
            assert_rows(got, expected)
        assert len(batch[1]) == 1 and int(batch[1][0][0]) == 40


class TestTWARuleCreatedAfterSamples(ValkeyTimeSeriesTestCaseBase):
    """A twa rule made on a source that already holds samples: a batch equals single writes."""

    def _destination(self, prefix, writes, batch):
        c = self.client
        c.flushall()
        c.execute_command("TS.CREATE", "s", "DUPLICATE_POLICY", "LAST")
        c.execute_command("TS.CREATE", "d")
        for timestamp, value in prefix:
            c.execute_command("TS.ADD", "s", timestamp, value)
        c.execute_command("TS.CREATERULE", "s", "d", "AGGREGATION", "twa", 10)
        if batch:
            c.execute_command("TS.MADD", *itertools.chain.from_iterable(("s", t, v)
                                                                         for t, v in writes))
        else:
            for timestamp, value in writes:
                c.execute_command("TS.ADD", "s", timestamp, value)
        replies = [c.execute_command("TS.RANGE", "d", "-", "+")]
        # A NaN-only open bucket has no single LATEST value yet (Redis 8.12 gives 0, NaN or a
        # denormal), filed as vt-latest-on-a-compaction-with-nan: LATEST is compared only when
        # the open bucket holds a real sample.
        last = int(c.execute_command("TS.GET", "s")[0])
        open_rows = c.execute_command("TS.RANGE", "s", last - last % 10, last)
        if any(float(value) == float(value) for _, value in open_rows):
            replies.append(c.execute_command("TS.RANGE", "d", "-", "+", "LATEST"))
        return replies

    def test_a_repeat_in_the_rules_first_bucket_carries_in_the_sample_before_the_rule(self):
        """The repeat at 15 re-reads bucket 10, which carries in (5, 10) from before the rule,
        as Redis 8.12 does for both the batch and single writes."""
        prefix, writes = [(1, 0), (5, 10)], [(15, 12), (15, 20), (25, 0)]
        single = self._destination(prefix, writes, batch=False)
        batch = self._destination(prefix, writes, batch=True)
        assert_rows(batch[0], single[0])
        assert_rows(batch[0], [(10, 16.25)])

    @settings(max_examples=int(os.environ.get("TWA_MAX_EXAMPLES", "100")),
              deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(prefix=st.lists(st.tuples(st.integers(0, 40), st.integers(-20, 20)), max_size=6),
           writes=st.lists(st.tuples(st.integers(0, 60),
                                     st.one_of(st.just("NaN"), st.integers(-20, 20))),
                           min_size=1, max_size=6))
    def test_a_batch_equals_single_writes(self, prefix, writes):
        """Without retention or IGNORE, a TS.MADD after the rule is made leaves the destination,
        stored and LATEST, as the same items written one by one do."""
        single = self._destination(prefix, writes, batch=False)
        batch = self._destination(prefix, writes, batch=True)
        assert len(batch) == len(single)
        for stored, expected in zip(batch, single):
            assert_rows(stored, expected)
