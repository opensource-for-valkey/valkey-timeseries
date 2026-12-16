"""Exact conditions of twa behaviors that the wider tests reach only in part: MRANGE reads live
series, JOIN alignment and work budget, destination events and wakes, and replication and
failure recovery of a twa rule."""
import time
from typing import List

import pytest
from valkey import ResponseError

from common import SERVER_PATH, get_module_path
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.valkey_test_case import ReplicationTestCase

import test_ts_replication
from test_ts_keyspace import wait_for_message
from test_ts_read import LONG_BLOCK_MS, TsReadTestBase
from test_ts_twa_compaction import _closed_rows_match, assert_rows
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase, ValkeyTimeSeriesTestCaseDebugMode


def _madd(client, key, points, chunk=5000):
    if not client.execute_command("EXISTS", key):
        client.execute_command("TS.CREATE", key)
    for i in range(0, len(points), chunk):
        args = []
        for timestamp, value in points[i:i + chunk]:
            args += [key, timestamp, value]
        client.execute_command("TS.MADD", *args)


def _in_multi(client, *command):
    """`command` inside MULTI, where the client cannot block, so it runs on the main thread."""
    pipe = client.pipeline(transaction=True)
    pipe.execute_command(*command)
    (reply,) = pipe.execute()
    return reply


class TestTWABatchEqualsSingleWrites(ValkeyTimeSeriesTestCaseBase):
    """A batch that back-fills or repeats into a twa source is applied item by item, so the
    destination is what the single writes give, the destination's IGNORE included."""

    def _destination(self, prefix, batch):
        c = self.client
        c.execute_command("TS.CREATE", f"{prefix}:s", "DUPLICATE_POLICY", "LAST")
        c.execute_command("TS.CREATE", f"{prefix}:d", "DUPLICATE_POLICY", "LAST", "IGNORE", 1000,
                          0.5)
        c.execute_command("TS.CREATERULE", f"{prefix}:s", f"{prefix}:d", "AGGREGATION", "twa", 10)
        writes = ((0, 1), (10, 1.25), (10, 1), (20, 1))
        if batch:
            c.execute_command("TS.MADD", *[x for t, v in writes for x in (f"{prefix}:s", t, v)])
        else:
            for t, v in writes:
                c.execute_command("TS.ADD", f"{prefix}:s", t, v)
        return c.execute_command("TS.RANGE", f"{prefix}:d", "-", "+")

    def test_a_repeat_into_a_bucket_ignore_drops_is_not_published(self):
        """Bucket 10 closes at 1, within IGNORE's 0.5 of bucket 0's 1, so it is dropped."""
        single = self._destination("one", batch=False)
        assert self._destination("many", batch=True) == single
        assert [int(t) for t, _ in single] == [0]


class TestTWAMRangeReadsLiveSeries(ValkeyTimeSeriesTestCaseBase):
    """A standalone twa MRANGE reads each live series, not a window snapshot: its rows use the
    samples just outside the window, as TS.RANGE does, also where a large read is deferred."""

    SERIES = 64
    SAMPLES = 2000
    WINDOW = (1503, 2497)

    def load(self):
        # 64 * (1024 + 1000) work units in the window: past the size at which a read a
        # snapshot can answer is deferred.
        for i in range(self.SERIES):
            key = f"live:{i}"
            self.client.execute_command("TS.CREATE", key, "LABELS", "group", "live")
            _madd(self.client, key, [(1000 + j, (j * 7 + i) % 97) for j in range(self.SAMPLES)])

    def test_each_series_row_is_its_range_row(self):
        self.load()
        start, end = self.WINDOW
        aggregation = ("AGGREGATION", "twa", 100)
        query = ("TS.MRANGE", start, end, *aggregation, "FILTER", "group=live")
        reply = self.client.execute_command(*query)
        assert _in_multi(self.client, *query) == reply
        assert len(reply) == self.SERIES
        for key, _labels, rows in reply:
            # The first and last buckets carry in 1502 and close at 2498, both outside it.
            assert rows == self.client.execute_command("TS.RANGE", key, start, end, *aggregation), key

    def test_grouped_reverse_count_reduces_the_range_rows(self):
        self.load()
        start, end = self.WINDOW
        aggregation = ("AGGREGATION", "twa", 100)
        query = ("TS.MREVRANGE", start, end, "COUNT", 3, *aggregation, "FILTER", "group=live",
                 "GROUPBY", "group", "REDUCE", "sum")
        reply = self.client.execute_command(*query)
        assert _in_multi(self.client, *query) == reply
        sums = {}
        for i in range(self.SERIES):
            for timestamp, value in self.client.execute_command(
                    "TS.RANGE", f"live:{i}", start, end, *aggregation):
                sums[timestamp] = sums.get(timestamp, 0.0) + float(value)
        expected = sorted(sums.items(), reverse=True)[:3]
        [(_group, _labels, rows)] = reply
        assert [row[0] for row in rows] == [timestamp for timestamp, _ in expected]
        for (_, value), (_, want) in zip(rows, expected):
            assert float(value) == pytest.approx(want)
        # The newest bucket is [2400, 2500), which the window cuts at 2497.
        assert rows[0][0] == 2400


class TestTWAJoinAlignStart(ValkeyTimeSeriesTestCaseBase):
    """`ALIGN start` with `-` aligns on the joined rows' first timestamp, not on a raw input
    sample that no joined row keeps."""

    def load(self):
        c = self.client
        # Unmatched raw prefixes: left only at 0..9, right only at 10 and 11.
        _madd(c, "align:l", [(t, t) for t in range(10)])
        _madd(c, "align:r", [(10, 50), (11, 60)])
        common = [(13, 1), (17, 9), (24, 3), (31, 8), (38, 2), (45, 7)]
        _madd(c, "align:l", common)
        _madd(c, "align:r", [(t, v * 2) for t, v in common])
        rows = c.execute_command("TS.JOIN", "align:l", "align:r", "-", "+", "INNER", "REDUCE", "sum")
        assert rows[0][0] == 13
        _madd(c, "align:derived", [(int(t), v.decode()) for t, v in rows])

    @pytest.mark.parametrize("extra", [(), ("COUNT", 1), ("EMPTY",)])
    def test_align_start_uses_the_explicit_start_inside_a_raw_prefix(self, extra):
        """Start 4 lies in the left input's unmatched prefix. The buckets align on 4, not on
        13, the first joined row: the first row is the bucket [4, 14)."""
        self.load()
        aggregation = ("AGGREGATION", "twa", 10, "ALIGN", "start", *extra)
        actual = self.client.execute_command(
            "TS.JOIN", "align:l", "align:r", 4, "+", "INNER", "REDUCE", "sum", *aggregation)
        expected = self.client.execute_command("TS.RANGE", "align:derived", 4, "+", *aggregation)
        assert actual[0][0] == 4
        assert_rows(actual, expected)

    @pytest.mark.parametrize("extra", [(), ("COUNT", 1), ("EMPTY",)])
    def test_align_start_with_an_open_start_uses_the_first_joined_row(self, extra):
        """`-` is the joined rows' first timestamp, 13, not a raw input's first sample, 0."""
        self.load()
        aggregation = ("AGGREGATION", "twa", 10, "ALIGN", "start", *extra)
        actual = self.client.execute_command(
            "TS.JOIN", "align:l", "align:r", "-", "+", "INNER", "REDUCE", "sum", *aggregation)
        expected = self.client.execute_command("TS.RANGE", "align:derived", 13, "+", *aggregation)
        assert actual[0][0] == 13
        assert_rows(actual, expected)


class TestTWAJoinBudget(ValkeyTimeSeriesTestCaseDebugMode):
    """An inline TS.JOIN with COUNT runs within a work budget (65,536 units), else on the
    analysis lane. A twa join reads its rows in more than one pass, and every pass charges the
    budget, rejected samples included, as does every bucket it returns. With the next lane job
    armed to panic, a join answered from the lane fails with an internal error."""

    N = 40_000

    def test_a_count_twa_join_inside_the_budget_runs_inline(self):
        c = self.client
        _madd(c, "budget:l", [(t, t % 13) for t in range(self.N)])
        _madd(c, "budget:r", [(t, t % 7) for t in range(self.N)])
        join = ("TS.JOIN", "budget:l", "budget:r", "-", "+", "INNER", "REDUCE", "sum")
        aggregation = ("AGGREGATION", "twa", 10)

        self.arm_analysis_job_panic(c)
        limited = c.execute_command(*join, "COUNT", 3, *aggregation)
        assert [row[0] for row in limited] == [0, 10, 20]
        assert limited == _in_multi(c, *join, "COUNT", 3, *aggregation)
        # Still armed: without COUNT the join goes to the lane.
        with pytest.raises(ResponseError, match="internal error"):
            c.execute_command(*join, *aggregation)

    def test_every_twa_pass_charges_the_samples_the_filter_rejects(self):
        # Each side's first 30,000 samples fail the value filter: one pass over them costs
        # 60,000 units, inside the budget; two cost more than it.
        c = self.client
        prefix = 30_000
        for key in ("pass:l", "pass:r"):
            _madd(c, key, [(t, -1 if t < prefix else t % 11) for t in range(self.N)])
        join = ("TS.JOIN", "pass:l", "pass:r", "-", "+", "INNER", "FILTER_BY_VALUE", 0, 100,
                "REDUCE", "sum", "COUNT", 1)

        self.arm_analysis_job_panic(c)
        # One pass: answered inline, so the armed job does not fire.
        avg = c.execute_command(*join, "AGGREGATION", "avg", 10)
        assert [row[0] for row in avg] == [prefix]
        # twa reads the rejected prefix again on each pass, which runs out the budget.
        twa = ("AGGREGATION", "twa", 10)
        with pytest.raises(ResponseError, match="internal error"):
            c.execute_command(*join, *twa)
        # Disarmed: the lane gives the whole answer, not the part read inline.
        answer = c.execute_command(*join, *twa)
        assert [row[0] for row in answer] == [prefix]
        assert answer == _in_multi(c, *join, *twa)

    def test_each_empty_twa_bucket_charges_the_budget(self):
        # Four samples, so the reads are cheap; 70,000 EMPTY buckets are past the budget.
        c = self.client
        for key in ("empty:l", "empty:r"):
            c.execute_command("TS.ADD", key, 0, 1)
            c.execute_command("TS.ADD", key, 1_000_000, 2)
        query = ("TS.JOIN", "empty:l", "empty:r", "-", "+", "REDUCE", "sum", "COUNT", 70_000,
                 "AGGREGATION", "twa", 1, "EMPTY")

        self.arm_analysis_job_panic(c)
        with pytest.raises(ResponseError, match="internal error"):
            c.execute_command(*query)
        answer = c.execute_command(*query)
        assert len(answer) == 70_000
        assert answer == _in_multi(c, *query)


class TestTWADestinationEvents(TsReadTestBase):
    """A twa bucket close emits `ts.add:dest` on the destination. A back-fill that rewrites a
    closed bucket emits none there, whether or not the value changes, and a rewrite still
    wakes a reader blocked on the destination."""

    def setup_rule(self):
        c = self.client
        c.execute_command("TS.CREATE", "ev:src", "DUPLICATE_POLICY", "last")
        c.execute_command("TS.CREATE", "ev:dst")
        c.execute_command("TS.CREATERULE", "ev:src", "ev:dst", "AGGREGATION", "twa", 100)
        self.events = c.pubsub()
        self.events.psubscribe("__keyspace@0__:ev:*")
        c.execute_command("CONFIG", "SET", "notify-keyspace-events", "KEA")
        self.drain()

    def drain(self, timeout=0.5):
        found = []
        deadline = time.time() + timeout
        while time.time() < deadline:
            message = wait_for_message(self.events, ignore_subscribe_messages=True, timeout=0.05)
            if message and message["type"] == "pmessage":
                key = message["channel"].decode().removeprefix("__keyspace@0__:")
                found.append((key, message["data"].decode()))
        return found

    def rows(self):
        return self.client.execute_command("TS.RANGE", "ev:dst", "-", "+")

    def test_a_close_emits_and_a_rewrite_does_not(self):
        c = self.client
        self.setup_rule()
        c.execute_command("TS.ADD", "ev:src", 0, 0)
        assert ("ev:dst", "ts.add:dest") not in self.drain()
        c.execute_command("TS.ADD", "ev:src", 100, 10)          # closes bucket 0
        assert ("ev:dst", "ts.add:dest") in self.drain()
        for timestamp, value in ((200, 0), (300, 10), (400, 0)):
            c.execute_command("TS.ADD", "ev:src", timestamp, value)
        self.drain()
        assert_rows(self.rows(), [(0, 5), (100, 5), (200, 5), (300, 5)])

        c.execute_command("TS.ADD", "ev:src", 150, 200)         # rewrites closed bucket 100
        events = self.drain()
        assert ("ev:src", "ts.add") in events
        assert not [event for event in events if event[0] == "ev:dst"], events
        assert_rows(self.rows(), [(0, 5), (100, 102.5), (200, 5), (300, 5)])

        before = self.rows()
        c.execute_command("TS.ADD", "ev:src", 250, 5)           # on the line: no value changes
        events = self.drain()
        assert ("ev:src", "ts.add") in events
        assert not [event for event in events if event[0] == "ev:dst"], events
        assert self.rows() == before

    def test_a_rewrite_wakes_a_reader_of_the_destination(self):
        c = self.client
        self.setup_rule()
        for timestamp, value in ((0, 0), (100, 10), (200, 0), (300, 10), (400, 0)):
            c.execute_command("TS.ADD", "ev:src", timestamp, value)
        assert_rows(self.rows(), [(0, 5), (100, 5), (200, 5), (300, 5)])

        reader = self.reader("TS.READ", "ev:dst", "-", "BLOCK", LONG_BLOCK_MS, 1, "CONDITION", ">", 50)
        try:
            c.execute_command("TS.ADD", "ev:src", 150, 200)     # bucket 100 becomes 102.5
            # A reader that is not woken returns the same sample at its timeout.
            reply = reader.result(timeout=LONG_BLOCK_MS / 1000 / 2)
            assert_rows(reply, [(100, 102.5)])
        finally:
            reader.close(c)


_Replication = test_ts_replication.TestTimeSeriesReplication


class TestTWAReplicationPins(ReplicationTestCase):
    """A replica applies each accepted write through its own twa rules and ends with the
    primary's samples and open state, through mixed batches, a full sync, and a rule failure on
    the primary only."""

    REPLICAS_COUNT = 1

    wait_for_replication = _Replication.wait_for_replication
    rule = _Replication.rule
    assert_compaction_equivalent = _Replication.assert_compaction_equivalent
    assert_rule_state_equivalent = _Replication.assert_rule_state_equivalent
    force_full_resync = _Replication.force_full_resync
    info_debug = staticmethod(_Replication.info_debug)
    wait_link_up = staticmethod(_Replication.wait_link_up)

    @pytest.fixture(autouse=True)
    def setup_test(self, setup):
        self.args = {"enable-debug-command": "yes", "loadmodule": get_module_path()}
        self.server, self.client = self.create_server(
            testdir=self.testdir, server_path=SERVER_PATH, args=self.args)
        self.setup_replication(num_replicas=1)

    def get_config_file_lines(self, test_dir, port) -> List[str]:
        return _Replication.get_config_file_lines(self, test_dir, port)

    def chain(self, prefix):
        src, mid, top = f"{prefix}:src", f"{prefix}:mid", f"{prefix}:top"
        self.rule(src, mid, "twa", 100, src_options=("DUPLICATE_POLICY", "LAST"))
        self.client.execute_command("TS.CREATE", top)
        assert self.client.execute_command(
            "TS.CREATERULE", mid, top, "AGGREGATION", "twa", 300, 50) == b"OK"
        return src, mid, top

    def assert_replica_equivalent(self, src, mid, top, context):
        try:
            self.assert_compaction_equivalent(src, mid, top)
            self.assert_rule_state_equivalent(src, mid)
            replica = self.replicas[0].client
            _closed_rows_match(replica, mid, src, "twa", 100, 0, context)
        except AssertionError as error:
            raise AssertionError(context) from error

    def test_mixed_batches_and_a_full_sync_reach_the_replica(self):
        src, mid, top = self.chain("rep")
        writes = [
            ("TS.ADD", src, 0, 4),
            ("TS.MADD", src, 30, 6, src, 120, "NaN", src, 260, 1),
            # A batch of a back-fill, a repeat, an append and a far append.
            ("TS.MADD", src, 50, 9, src, 260, 3, src, 340, 2, src, 900, 5),
            ("TS.ADDBULK", src, '{"timestamps": [610, 410, 520], "values": [7, 70, -2]}'),
            ("TS.INCRBY", src, 3, "TIMESTAMP", 905),
            ("TS.DECRBY", src, 1, "TIMESTAMP", 905),
            ("TS.ADD", src, 700, "NaN"),
            ("TS.DEL", src, 400, 450),
            ("TS.MADD", src, 950, 1, src, 1210, 8, src, 1210, 9),
        ]
        for step, write in enumerate(writes):
            self.client.execute_command(*write)
            self.assert_replica_equivalent(src, mid, top, f"after write {step}: {write}")

        # A full sync loads the rules' saved open state; both sides then continue as one.
        self.force_full_resync()
        self.assert_replica_equivalent(src, mid, top, "after the full sync")
        for step, write in enumerate([
            ("TS.ADD", src, 1250, 2),
            ("TS.MADD", src, 1100, 0, src, 1499, 6, src, 1600, 3),
            ("TS.DEL", src, 1200, 1260),
            ("TS.ADD", src, 2100, 1),
        ]):
            self.client.execute_command(*write)
            self.assert_replica_equivalent(src, mid, top, f"after the sync, write {step}: {write}")

    def test_a_failed_twa_rule_is_dirty_on_the_primary_and_heals_to_the_replicas_state(self):
        """`TS._DEBUG` is enabled on the primary only, so the replica's own application succeeds
        and holds the state a rule that never failed holds."""
        src, dst = "fail:src", "fail:dst"
        self.client.execute_command("CONFIG", "SET", "ts.debug-mode", "yes")
        try:
            self.rule(src, dst, "twa", 1000)
            for timestamp, value in ((0, 1), (300, 2)):
                self.client.execute_command("TS.ADD", src, timestamp, value)
            self.client.execute_command("TS._DEBUG", "FAIL_NEXT_COMPACTION")
            assert self.client.execute_command("TS.ADD", src, 600, 4) == 600
            self.wait_for_replication()
            replica = self.replicas[0].client
            assert self.info_debug(self.client, src)[b"rulesState"][0][4] == 1   # primary: dirty
            assert self.info_debug(replica, src)[b"rulesState"][0][4] == 0       # replica: applied

            # Rebuilds bucket 0 through 600, the source's tail before this write, then closes it.
            self.client.execute_command("TS.ADD", src, 1000, 8)
            assert self.info_debug(self.client, src)[b"rulesState"][0][4] == 0
            self.assert_compaction_equivalent(src, dst)
            self.assert_rule_state_equivalent(src)
            # The closed bucket is the query's row for it.
            assert_rows(self.client.execute_command("TS.RANGE", dst, "-", "+"),
                        self.client.execute_command("TS.RANGE", src, "-", "+", "AGGREGATION", "twa", 1000)[:1])
        finally:
            self.client.execute_command("CONFIG", "SET", "ts.debug-mode", "no")

    def test_a_failed_twa_rule_does_not_stop_its_siblings_cascade(self):
        """Rule `a` fails on the write on which sibling `b` closes a bucket. `b`'s bucket still
        reaches `b`'s own rule, and once `a` heals, every key equals the replica's."""
        src, a, b, c_out = "sib:src", "sib:a", "sib:b", "sib:c"
        self.client.execute_command("CONFIG", "SET", "ts.debug-mode", "yes")
        try:
            self.rule(src, a, "twa", 1000)
            self.client.execute_command("TS.CREATE", b)
            self.client.execute_command("TS.CREATERULE", src, b, "AGGREGATION", "twa", 1000)
            self.client.execute_command("TS.CREATE", c_out)
            self.client.execute_command("TS.CREATERULE", b, c_out, "AGGREGATION", "twa", 2000)
            self.client.execute_command("TS.ADD", src, 0, 1)
            self.client.execute_command("TS._DEBUG", "FAIL_NEXT_COMPACTION")
            self.client.execute_command("TS.ADD", src, 1000, 3)    # a fails; b closes bucket 0
            rules = self.info_debug(self.client, src)[b"rulesState"]
            assert [r[0] for r in rules] == [a.encode(), b.encode()]
            assert [r[4] for r in rules] == [1, 0]
            assert self.client.execute_command("TS.RANGE", b, "-", "+") == [[0, b"2"]]
            # b's closed bucket reached c: the replica, where nothing failed, has the same state.
            self.assert_rule_state_equivalent(b)

            for timestamp, value in ((2000, 5), (3000, 1), (4500, 2)):
                self.client.execute_command("TS.ADD", src, timestamp, value)
            assert [r[4] for r in self.info_debug(self.client, src)[b"rulesState"]] == [0, 0]
            self.assert_compaction_equivalent(src, b, c_out)
            self.assert_rule_state_equivalent(src, b)
            # The healed rule's open bucket and later closes equal its sibling's.
            assert self.client.execute_command("TS.RANGE", a, 1000, "+") == \
                self.client.execute_command("TS.RANGE", b, 1000, "+")
        finally:
            self.client.execute_command("CONFIG", "SET", "ts.debug-mode", "no")
