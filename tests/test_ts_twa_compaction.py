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
