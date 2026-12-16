"""Clean-room pins for TWA conditions the other compat suites leave open: inverted and clamped
windows, LATEST beside both filters and beside a later direct write, and compaction writes next
to absent, ignored, out-of-retention or open destination buckets.

Each test pins one exact condition. Where a kept divergence applies, the test asserts each
engine's own reply and names the DIV entry.
"""
import math

import pytest

from compat_helpers import mk_series
from test_compat_twa_nan import _compare_batch


def _rows(reply):
    return [[int(t), float(v)] for t, v in reply]


def _subject(diff, *command):
    return _rows(diff.subject.execute_command(*command))


def _reference(diff, *command):
    return _rows(diff.reference.execute_command(*command))


def _both(diff, *command):
    """Runs a write on each engine without comparing the replies."""
    return (diff.subject.execute_command(*command), diff.reference.execute_command(*command))


def _rule(diff, source, destination, width=10, *destination_options):
    diff("TS.CREATE", source, "RETENTION", 0, "CHUNK_SIZE", 4096, "DUPLICATE_POLICY", "LAST")
    diff("TS.CREATE", destination, "RETENTION", 0, "DUPLICATE_POLICY", "LAST",
         *destination_options)
    diff("TS.CREATERULE", source, destination, "AGGREGATION", "twa", width)


def _assert_rows(got, want):
    assert [t for t, _ in got] == [t for t, _ in want], (got, want)
    for (_, value), (_, expected) in zip(got, want):
        if math.isnan(expected):
            assert math.isnan(value), (got, want)
        else:
            assert value == pytest.approx(expected, rel=1e-12), (got, want)


class TestWindowBounds:
    def _source(self, diff):
        diff("TS.CREATE", "w:s", "RETENTION", 20, "CHUNK_SIZE", 4096, "DUPLICATE_POLICY", "LAST")
        mk_series(diff, "w:d")
        diff("TS.CREATERULE", "w:s", "w:d", "AGGREGATION", "twa", 10)
        for timestamp in (100, 105, 112, 118, 125, 133, 141):
            diff("TS.ADD", "w:s", timestamp, timestamp)

    def test_an_inverted_or_wholly_expired_window_has_no_rows(self, diff):
        """A start past the end gives no rows, with EMPTY, with LATEST, and in reverse. The
        source's retention floor is 121, so a window below it clamps to an inverted one."""
        self._source(diff)
        for command in [
            ("TS.RANGE", "w:s", 30, 20, "AGGREGATION", "twa", 10, "EMPTY"),
            ("TS.REVRANGE", "w:s", 30, 20, "AGGREGATION", "twa", 10, "EMPTY"),
            ("TS.RANGE", "w:s", 135, 128, "AGGREGATION", "twa", 10, "EMPTY"),
            ("TS.RANGE", "w:s", 50, 110, "AGGREGATION", "twa", 10, "EMPTY"),
            ("TS.RANGE", "w:d", 150, 140, "LATEST", "AGGREGATION", "twa", 10, "EMPTY"),
            ("TS.RANGE", "w:d", 141, 140, "LATEST"),
        ]:
            assert diff(*command) == []

    def test_a_window_below_the_retention_floor_starts_at_it(self, diff):
        self._source(diff)
        assert _rows(diff("TS.RANGE", "w:s", "-", "+")) == [[125, 125.0], [133, 133.0],
                                                             [141, 141.0]]
        rows = _rows(diff("TS.RANGE", "w:s", 100, 135, "AGGREGATION", "twa", 10, "EMPTY"))
        _assert_rows(rows, [[120, 127.5], [130, 132.5]])
        diff("TS.RANGE", "w:s", "-", "+", "AGGREGATION", "twa", 10, "EMPTY")

    def test_div0013_a_relative_end_counts_from_the_start_before_the_floor_clamp(self, diff):
        """DIV-0013: the reference rejects `+Nms`, so each is compared with its absolute form.
        `20 +110ms` ends at 130, not at the floor 121 plus 110; `- +130ms` ends at 130."""
        self._source(diff)
        for relative, absolute in [((20, "+110ms"), (20, 130)), (("-", "+130ms"), ("-", 130))]:
            subject = _subject(diff, "TS.RANGE", "w:s", *relative, "AGGREGATION", "twa", 10,
                               "EMPTY")
            reference = _reference(diff, "TS.RANGE", "w:s", *absolute, "AGGREGATION", "twa",
                                   10, "EMPTY")
            _assert_rows(subject, reference)
            _assert_rows(subject, [[120, 127.5], [130, 130.0]])


class TestLatest:
    def _destination(self, diff):
        diff("TS.CREATE", "l:s", "DUPLICATE_POLICY", "LAST")
        mk_series(diff, "l:d")
        diff("TS.CREATERULE", "l:s", "l:d", "AGGREGATION", "avg", 10)
        for timestamp, value in ((0, 4), (5, 6), (10, 20), (15, 30), (20, 8), (26, 50), (33, 7)):
            diff("TS.ADD", "l:s", timestamp, value)
        # The open bucket 30 holds 7: LATEST adds [30, 7] after the stored [20, 29].
        assert _rows(diff("TS.RANGE", "l:d", "-", "+", "LATEST"))[-2:] == [[20, 29.0], [30, 7.0]]

    def test_latest_is_read_as_a_sample_that_both_filters_must_keep(self, diff):
        self._destination(diff)
        commands = []
        for timestamps in ((), ("FILTER_BY_TS", 0, 10, 20, 30), ("FILTER_BY_TS", 0, 10, 20),
                           ("FILTER_BY_TS", 30)):
            for values in ((), ("FILTER_BY_VALUE", 0, 100), ("FILTER_BY_VALUE", 0, 10),
                           ("FILTER_BY_VALUE", 6, 8)):
                # A gap bucket next to LATEST is pinned on its own below.
                for aggregation in (("twa", 20), ("twa", 20, "EMPTY"), ("twa", 10)):
                    for bounds in (("-", "+"), (5, "+"), (0, 29), (0, 30), (25, "+")):
                        for command in ("TS.RANGE", "TS.REVRANGE"):
                            commands.append((command, "l:d", *bounds, "LATEST", *timestamps,
                                             *values, "AGGREGATION", *aggregation))
        _compare_batch(diff, commands, "l:d LATEST")
        keep = ("TS.RANGE", "l:d", "-", "+", "LATEST")
        assert _subject(diff, *keep, "FILTER_BY_TS", 0, 10, 20, 30, "FILTER_BY_VALUE", 6, 8,
                        "AGGREGATION", "twa", 20) == [[20, 7.0]]
        assert _subject(diff, *keep, "FILTER_BY_TS", 0, 10, 20, "FILTER_BY_VALUE", 6, 8,
                        "AGGREGATION", "twa", 20) == []
        assert _subject(diff, *keep, "FILTER_BY_TS", 30, "FILTER_BY_VALUE", 0, 6,
                        "AGGREGATION", "twa", 20) == []
        # An open end reaches LATEST's timestamp; without LATEST nothing is stored past 20.
        assert _subject(diff, "TS.RANGE", "l:d", 25, "+", "LATEST", "AGGREGATION", "twa",
                        10) == [[30, 7.0]]
        assert _subject(diff, "TS.RANGE", "l:d", 25, "+", "AGGREGATION", "twa", 10) == []

    def test_a_gap_line_does_not_reach_latest(self, diff):
        """Bucket 21 of width 7 holds no sample. LATEST's [30, 7] closes the stored [20, 29]'s
        bucket, but it is a bucket of its own, not a gap neighbor: the gap holds 29."""
        self._destination(diff)
        rows = _subject(diff, "TS.RANGE", "l:d", "-", "+", "LATEST", "AGGREGATION", "twa", 7,
                        "EMPTY")
        assert rows[3] == [21, 29.0]

    @pytest.mark.parametrize("filters,width", [((), 7), (("FILTER_BY_VALUE", 0, 10), 10)])
    def test_latest_gap_neighbor_matches_the_reference(self, diff, filters, width):
        self._destination(diff)
        query = ("TS.RANGE", "l:d", "-", "+", "LATEST", *filters, "AGGREGATION", "twa", width,
                 "EMPTY")
        _assert_rows(_subject(diff, *query), _reference(diff, *query))

    def _newer_direct_write(self, diff):
        diff("TS.CREATE", "n:s", "DUPLICATE_POLICY", "LAST")
        diff("TS.CREATE", "n:d", "DUPLICATE_POLICY", "LAST")
        diff("TS.CREATERULE", "n:s", "n:d", "AGGREGATION", "avg", 10)
        for timestamp, value in ((0, 4), (5, 6), (12, 20), (15, 30)):
            diff("TS.ADD", "n:s", timestamp, value)
        diff("TS.ADD", "n:d", 50, 99)

    def test_div0074_latest_older_than_a_direct_write_is_not_read_by_twa(self, diff):
        """The open bucket [10, 25] is older than the direct write [50, 99]. Raw reads place it
        as the reference does. A twa read leaves it out, in both directions; the reference reads
        it after the write, so its bucket 50 is about 1.14e20."""
        self._newer_direct_write(diff)
        assert _rows(diff("TS.RANGE", "n:d", "-", "+", "LATEST")) == [
            [0, 5.0], [50, 99.0], [10, 25.0]]
        assert _rows(diff("TS.REVRANGE", "n:d", "-", "+", "LATEST")) == [
            [10, 25.0], [50, 99.0], [0, 5.0]]
        stored = [[0, 14.4], [50, 99.0]]
        for command, want in (("TS.RANGE", stored), ("TS.REVRANGE", stored[::-1])):
            query = (command, "n:d", "-", "+", "AGGREGATION", "twa", 10)
            _assert_rows(_subject(diff, *query), want)
            _assert_rows(_subject(diff, *query[:4], "LATEST", *query[4:]), want)
        reference = _reference(diff, "TS.RANGE", "n:d", "-", "+", "LATEST", "AGGREGATION", "twa",
                               10)
        _assert_rows(reference, [[0, 14.4], [50, 1.1436981325699922e20]])

    @pytest.mark.parametrize("query", [
        (71, "+", "LATEST", "FILTER_BY_VALUE", 0, 10, "AGGREGATION", "twa", 10),
        (71, "+", "LATEST", "FILTER_BY_VALUE", 50, 200, "AGGREGATION", "twa", 10),
        (71, "+", "LATEST", "AGGREGATION", "twa", 10),
        ("-", "+", "LATEST", "AGGREGATION", "twa", 10),
        ("-", "+", "LATEST", "AGGREGATION", "twa", 20, "EMPTY"),
        ("-", "+", "LATEST", "AGGREGATION", "twa", 5, "EMPTY"),
    ])
    def test_latest_at_a_direct_writes_timestamp_matches_the_reference(self, diff, query):
        """The open bucket [80, 9] and a direct write [80, 100] share a timestamp. The stored
        sample closes the bucket before it; the open one, read after it, is bucket 80's value."""
        diff("TS.CREATE", "e:s", "DUPLICATE_POLICY", "LAST")
        diff("TS.CREATE", "e:d", "DUPLICATE_POLICY", "LAST")
        diff("TS.CREATERULE", "e:s", "e:d", "AGGREGATION", "last", 10)
        for timestamp, value in ((38, 5), (81, 9)):
            diff("TS.ADD", "e:s", timestamp, value)
        diff("TS.ADD", "e:d", 80, 100)
        command = ("TS.RANGE", "e:d", *query)
        _assert_rows(_subject(diff, *command), _reference(diff, *command))
        assert _subject(diff, *command)[-1] == ([80, 100.0] if 50 in query else [80, 9.0])


class TestRuleWithoutAnOpenBucket:
    """The rule is made after the source's samples at 1, 5 and 25, so it has no open bucket."""

    def _rule_after_samples(self, diff):
        diff("TS.CREATE", "r:s", "DUPLICATE_POLICY", "LAST")
        diff("TS.CREATE", "r:d", "DUPLICATE_POLICY", "LAST")
        for timestamp, value in ((1, 2), (5, 6), (25, 4)):
            diff("TS.ADD", "r:s", timestamp, value)
        diff("TS.CREATERULE", "r:s", "r:d", "AGGREGATION", "twa", 10)
        assert diff("TS.GET", "r:d", "LATEST") == []

    @pytest.mark.parametrize("write,published,latest", [
        # A back-fill to an older bucket publishes it at once.
        ((3, 9), [[0, 6.083333333333333]], [0, 6.083333333333333]),
        ((5, "NaN"), [[0, 4.972222222222222]], [0, 4.972222222222222]),
        # A bucket the rule skipped is created by a back-fill into it.
        ((13, 9), [[10, 7.810416666666667]], [10, 7.810416666666667]),
        # An append opens its own bucket.
        ((27, 9), [], [20, 9.0]),
        ((45, 1), [], [40, 1.0]),
    ])
    def test_a_back_fill_before_the_first_open_bucket(self, diff, write, published, latest):
        self._rule_after_samples(diff)
        diff("TS.ADD", "r:s", *write)
        _assert_rows(_rows(diff("TS.RANGE", "r:d", "-", "+")), published)
        got = diff("TS.GET", "r:d", "LATEST")
        assert int(got[0]) == latest[0] and float(got[1]) == pytest.approx(latest[1])
        diff("TS.RANGE", "r:d", "-", "+", "LATEST")
        diff("TS.ADD", "r:s", 60, 3)
        diff("TS.RANGE", "r:d", "-", "+")
        diff("TS.GET", "r:d", "LATEST")

    @pytest.mark.parametrize("write", [("TS.ADD", "r:s", 25, 7),
                                       ("TS.INCRBY", "r:s", 3, "TIMESTAMP", 25)])
    def test_an_update_of_the_source_tail_opens_its_bucket(self, diff, write):
        """The update is the affected bucket's: bucket 20 opens over the source's line into
        it, [5, 6] to [25, 7], and closes with the line on to [60, 3]."""
        self._rule_after_samples(diff)
        diff(*write)
        assert _subject(diff, "TS.RANGE", "r:d", "-", "+", "LATEST") == [[20, 6.875]]
        diff("TS.ADD", "r:s", 60, 3)
        _assert_rows(_subject(diff, "TS.RANGE", "r:d", "-", "+"), [[20, 6.794642857142857]])
        _assert_rows(_subject(diff, "TS.RANGE", "r:d", "-", "+"),
                     _subject(diff, "TS.RANGE", "r:s", 20, 60, "AGGREGATION", "twa", 10)[:1])


class TestBackFillNeighbors:
    """Samples at 2, 6 and 14 come before the rule, so buckets 0 and 10 are absent at the
    destination; appends at 25, 35 and 41 publish buckets 20 and 30 and open bucket 40."""

    def _published(self, diff):
        diff("TS.CREATE", "b:s", "DUPLICATE_POLICY", "LAST")
        diff("TS.CREATE", "b:d", "DUPLICATE_POLICY", "LAST")
        for timestamp, value in ((2, 2), (6, 6), (14, 4)):
            diff("TS.ADD", "b:s", timestamp, value)
        diff("TS.CREATERULE", "b:s", "b:d", "AGGREGATION", "twa", 10)
        for timestamp, value in ((25, 5), (35, 1), (41, 9)):
            diff("TS.ADD", "b:s", timestamp, value)
        _assert_rows(_rows(diff("TS.RANGE", "b:d", "-", "+")),
                     [[20, 4.0], [30, 3.166666666666667]])

    @pytest.mark.parametrize("write,touched", [
        ((12, 50), [10]), ((18, 50), [10, 20]), ((15, "NaN"), [10, 20]), ((28, "NaN"), [20]),
    ])
    def test_div0071_a_back_fill_creates_no_absent_neighbor(self, diff, write, touched):
        """Each write changes the line out of bucket 0, which is absent at the destination:
        neither engine creates it. Bucket 30 has a real sample before 40, so its carry is
        unchanged and both engines keep its streamed value. DIV-0071: the subject rebuilds the
        touched buckets as the source's query gives them."""
        self._published(diff)
        diff("TS.ADD", "b:s", *write)
        query = {t: v for t, v in _subject(diff, "TS.RANGE", "b:s", 0, 39, "AGGREGATION", "twa",
                                           10)}
        for rows in (_subject(diff, "TS.RANGE", "b:d", "-", "+"),
                     _reference(diff, "TS.RANGE", "b:d", "-", "+")):
            buckets = dict(rows)
            assert 0 not in buckets
            assert buckets[30] == pytest.approx(3.166666666666667)
            assert buckets[30] != pytest.approx(query[30])
        subject = dict(_subject(diff, "TS.RANGE", "b:d", "-", "+"))
        for bucket in touched:
            assert subject[bucket] == pytest.approx(query[bucket], rel=1e-12)
        diff("TS.GET", "b:d", "LATEST")


class TestDeletion:
    def _open(self, diff):
        _rule(diff, "x:s", "x:d")
        for timestamp, value in ((2, 2), (14, 4), (25, 5), (35, 1), (44, 9), (47, 3)):
            diff("TS.ADD", "x:s", timestamp, value)
        got = diff("TS.GET", "x:d", "LATEST")
        assert int(got[0]) == 40 and float(got[1]) == pytest.approx(6.698412698412698)

    @pytest.mark.parametrize("span", [(30, 39), (35, 35), (20, 39)])
    def test_div0071_a_deletion_before_the_open_bucket_rebuilds_it(self, diff, span):
        """The deleted samples lie before the open bucket 40 but carry its incoming line. The
        subject rebuilds bucket 40 as the source's query gives it. DIV-0071: the reference
        keeps the open value it had."""
        self._open(diff)
        assert diff("TS.DEL", "x:s", *span) >= 1
        query = _subject(diff, "TS.RANGE", "x:s", 0, 49, "AGGREGATION", "twa", 10)
        latest = diff.subject.execute_command("TS.GET", "x:d", "LATEST")
        assert [int(latest[0]), float(latest[1])] == pytest.approx(query[-1], rel=1e-12)
        _assert_rows(_subject(diff, "TS.RANGE", "x:d", "-", "+"), query[:-1])
        reference = diff.reference.execute_command("TS.GET", "x:d", "LATEST")
        assert float(reference[1]) == pytest.approx(6.698412698412698)

    def test_a_deletion_of_no_sample_keeps_the_open_bucket(self, diff):
        self._open(diff)
        assert diff("TS.DEL", "x:s", 36, 37) == 0
        got = diff("TS.GET", "x:d", "LATEST")
        assert float(got[1]) == pytest.approx(6.698412698412698)
        diff("TS.RANGE", "x:d", "-", "+")
        diff("TS.ADD", "x:s", 58, 6)
        diff("TS.RANGE", "x:d", "-", "+")


class TestDestinationFilters:
    """The destination ignores a sample within 0.5 of its last value, inside 1000 ms. Bucket 10
    (5.1585 after 5.09) and bucket 40 (8.2175 after 8.107) are dropped as they close."""

    def _closed(self, diff, retention):
        diff("TS.CREATE", "f:s", "DUPLICATE_POLICY", "LAST")
        diff("TS.CREATE", "f:d", "DUPLICATE_POLICY", "LAST", "IGNORE", 1000, 0.5,
             "RETENTION", retention)
        diff("TS.CREATERULE", "f:s", "f:d", "AGGREGATION", "twa", 10)
        # DIV-0070: a write whose closed bucket the destination ignores replies differently.
        for timestamp, value in ((1, 5), (11, 5.2), (21, 5.1), (31, 8), (41, 8.3), (51, 8.1),
                                 (61, 2)):
            _both(diff, "TS.ADD", "f:s", timestamp, value)

    def _stored(self, diff):
        subject = _subject(diff, "TS.RANGE", "f:d", "-", "+")
        _assert_rows(_reference(diff, "TS.RANGE", "f:d", "-", "+"), subject)
        return dict(subject)

    def test_a_close_drops_a_bucket_the_destination_ignores(self, diff):
        self._closed(diff, 0)
        assert sorted(self._stored(diff)) == [0, 20, 30, 50]

    def test_div0071_a_rebuild_writes_a_bucket_the_close_dropped(self, diff):
        """The back-fill rebuilds bucket 10 though its value is within the ignore threshold.
        DIV-0071: the subject also refreshes bucket 20 to the source's query."""
        self._closed(diff, 0)
        diff("TS.ADD", "f:s", 15, 5.3)
        subject = dict(_subject(diff, "TS.RANGE", "f:d", "-", "+"))
        reference = dict(_reference(diff, "TS.RANGE", "f:d", "-", "+"))
        assert subject[10] == pytest.approx(5.227333333333333) == reference[10]
        query = dict(_subject(diff, "TS.RANGE", "f:s", 0, 59, "AGGREGATION", "twa", 10))
        assert subject[20] == pytest.approx(query[20], rel=1e-12)

    def test_a_back_fill_next_to_a_dropped_bucket_does_not_write_it(self, diff):
        """The back-fill at 5 changes the line into bucket 10, which the close dropped."""
        self._closed(diff, 0)
        diff("TS.ADD", "f:s", 5, 40)
        stored = self._stored(diff)
        assert sorted(stored) == [0, 20, 30, 50]
        assert stored[0] == pytest.approx(24.166666666666668)

    @pytest.mark.parametrize("write,want", [
        # Bucket 10 is older than the destination's retention: nothing changes.
        ((15, 40), {30: 8.107000000000003, 50: 5.6305}),
        # Bucket 30 is rebuilt; bucket 40, dropped at its close, and bucket 20, older than the
        # retention, are not written.
        ((33, 30), {30: 18.939875, 50: 5.6305}),
    ])
    def test_destination_retention_refuses_an_older_rebuild(self, diff, write, want):
        self._closed(diff, 25)
        assert sorted(self._stored(diff)) == [30, 50]
        diff("TS.ADD", "f:s", *write)
        stored = self._stored(diff)
        assert sorted(stored) == sorted(want)
        for bucket, value in want.items():
            assert stored[bucket] == pytest.approx(value)

    def test_div0017_a_chained_rule_reads_only_the_stored_rounded_buckets(self, diff):
        """DIV-0017: the reference refuses the second rule, so this is the subject's alone. The
        downstream rule sees the stored, rounded rows, without the dropped buckets 10 and 40."""
        client = diff.subject
        client.execute_command("TS.CREATE", "c:s", "DUPLICATE_POLICY", "LAST")
        client.execute_command("TS.CREATE", "c:d", "DUPLICATE_POLICY", "LAST", "IGNORE", 1000,
                               0.5, "DECIMAL_DIGITS", 1)
        client.execute_command("TS.CREATE", "c:e", "DUPLICATE_POLICY", "LAST")
        client.execute_command("TS.CREATERULE", "c:s", "c:d", "AGGREGATION", "twa", 10)
        client.execute_command("TS.CREATERULE", "c:d", "c:e", "AGGREGATION", "twa", 20)
        for timestamp, value in ((1, 5), (11, 5.2), (21, 5.1), (31, 8), (41, 8.3), (51, 8.1),
                                 (61, 2), (71, 2.1), (81, 9), (95, 1)):
            client.execute_command("TS.ADD", "c:s", timestamp, value)
        stored = _rows(client.execute_command("TS.RANGE", "c:d", "-", "+"))
        assert [t for t, _ in stored] == [0, 20, 30, 50, 60, 70, 80]
        assert all(round(v, 1) == v for _, v in stored)
        downstream = _rows(client.execute_command("TS.RANGE", "c:e", "-", "+"))
        query = _rows(client.execute_command("TS.RANGE", "c:d", "-", "+", "AGGREGATION", "twa",
                                             20))
        _assert_rows(downstream, query[:-1])


class TestCounterWrites:
    STEPS = [(5, 3), (2, 3), (4, 8), (-3, 14), (-1, 14), (10, 27), (1, 27), (-20, 41), (2, 52)]

    def test_div0071_incrby_and_decrby_feed_the_rule_as_an_add_of_the_result(self, diff):
        """Each counter write lands on its destination as a TS.ADD of the resulting value does
        on a second rule, on each engine. Updates at 14 and 27 change the line out of the
        closed bucket before: DIV-0071, the subject refreshes it to the source's query."""
        _rule(diff, "i:s", "i:d")
        _rule(diff, "i:add", "i:add:d")
        for engine, client in (("subject", diff.subject), ("reference", diff.reference)):
            for delta, timestamp in self.STEPS:
                command = "TS.INCRBY" if delta > 0 else "TS.DECRBY"
                client.execute_command(command, "i:s", abs(delta), "TIMESTAMP", timestamp)
                value = client.execute_command("TS.GET", "i:s")[1]
                client.execute_command("TS.ADD", "i:add", timestamp, value)
                for read in (("TS.RANGE", "-", "+"), ("TS.GET", "LATEST")):
                    counter = client.execute_command(read[0], "i:d", *read[1:])
                    added = client.execute_command(read[0], "i:add:d", *read[1:])
                    assert counter == added, (engine, delta, timestamp, read)
        closed = _subject(diff, "TS.RANGE", "i:d", "-", "+")
        query = _subject(diff, "TS.RANGE", "i:s", "-", "+", "AGGREGATION", "twa", 10)
        _assert_rows(closed, query[:-1])
        reference = dict(_reference(diff, "TS.RANGE", "i:d", "-", "+"))
        assert closed[0] == [0, pytest.approx(9.38095238095238)]
        assert reference[0] == pytest.approx(9.428571428571429)
