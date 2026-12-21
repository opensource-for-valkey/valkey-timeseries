"""`-0.0` keeps its sign through every path that stores, rewrites or moves a sample.

`-0.0 == 0.0`, so a codec, an upsert or a serializer that drops the sign passes any test
that compares values numerically. These tests look at the sign itself (`math.copysign`)
after each path: the three encodings, single and batch writes, a duplicate-policy rewrite,
compaction, multi-series reads, DUMP/RESTORE and an RDB reload, in RESP2 and RESP3.
Replication and cluster fan-out are covered in `test_ts_replication.py` and
`test_ts_negative_zero_cme.py`.
"""
import math

import pytest
import valkey
from valkeytestframework.conftest import resource_port_tracker
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase

ENCODINGS = ["UNCOMPRESSED", "GORILLA", "CHIMP"]

# Zeros of both signs next to each other, so an XOR codec has to carry a lone sign bit.
SAMPLES = [(10, "0"), (20, "-0.0"), (30, "-0"), (40, "0.0"), (50, "1.5"), (60, "-0.0")]


def signs(rows):
    """`(timestamp, sign)` per row: -1 or 1 for a zero, None for any other value."""
    out = []
    for ts, value in rows:
        v = float(value)
        out.append((ts, int(math.copysign(1, v)) if v == 0 else None))
    return out


EXPECTED = [(10, 1), (20, -1), (30, -1), (40, 1), (50, None), (60, -1)]


class TestNegativeZero(ValkeyTimeSeriesTestCaseBase):

    def create(self, key, encoding, *extra):
        self.client.execute_command(
            "TS.CREATE", key, "ENCODING", encoding, "DUPLICATE_POLICY", "LAST", *extra
        )

    def resp3(self):
        return valkey.Valkey(host=self.server.bind_ip, port=self.server.port, protocol=3)

    @pytest.mark.parametrize("encoding", ENCODINGS)
    def test_single_and_batch_writes_keep_the_sign(self, encoding):
        c = self.client
        self.create("single", encoding)
        for ts, v in SAMPLES:
            c.execute_command("TS.ADD", "single", ts, v)
        self.create("batch", encoding)
        c.execute_command("TS.MADD", *[x for ts, v in SAMPLES for x in ("batch", ts, v)])

        for key in ("single", "batch"):
            assert signs(c.execute_command("TS.RANGE", key, "-", "+")) == EXPECTED, key
            assert signs(c.execute_command("TS.REVRANGE", key, "-", "+")) == EXPECTED[::-1], key
            assert signs([c.execute_command("TS.GET", key)]) == [(60, -1)], key

        # RESP3 replies a double, so the sign is the reply's own, not a parse of "-0".
        r3 = self.resp3()
        rows = r3.execute_command("TS.RANGE", "single", "-", "+")
        assert [(ts, math.copysign(1, v) if v == 0 else None) for ts, v in rows] == EXPECTED

    @pytest.mark.parametrize("encoding", ENCODINGS)
    def test_a_duplicate_rewrite_changes_only_the_sign(self, encoding):
        """`LAST` replaces `0.0` with `-0.0` and back, although the two compare equal."""
        c = self.client
        self.create("k", encoding)
        for ts, v in SAMPLES:
            c.execute_command("TS.ADD", "k", ts, v)
        c.execute_command("TS.ADD", "k", 10, "-0.0")
        c.execute_command("TS.ADD", "k", 20, "0")
        c.execute_command("TS.MADD", "k", 30, "0", "k", 40, "-0")

        expected = [(10, -1), (20, 1), (30, 1), (40, -1), (50, None), (60, -1)]
        assert signs(c.execute_command("TS.RANGE", "k", "-", "+")) == expected

    @pytest.mark.parametrize("encoding", ENCODINGS)
    def test_ignore_drops_a_sign_only_rewrite_of_the_last_sample(self, encoding):
        """The documented IGNORE rule: under `LAST`, a sample at the last timestamp whose
        value differs by no more than `ts-ignore-max-val-diff` (default 0) is dropped, and
        `|0.0 - -0.0| == 0`. An earlier sample is rewritten (test above); the last is not."""
        c = self.client
        self.create("k", encoding)
        for ts, v in SAMPLES:
            c.execute_command("TS.ADD", "k", ts, v)
        c.execute_command("TS.ADD", "k", 60, "0")
        c.execute_command("TS.MADD", "k", 60, "0.0")
        assert signs(c.execute_command("TS.RANGE", "k", 60, 60)) == [(60, -1)]

    @pytest.mark.parametrize("encoding", ENCODINGS)
    def test_dump_restore_and_reload_keep_the_sign(self, encoding):
        c = self.client
        # A small chunk, so the samples span sealed chunks as well as the open one.
        self.create("k", encoding, "CHUNK_SIZE", 64)
        for i in range(200):
            c.execute_command("TS.ADD", "k", 10 * (i + 1), "-0.0" if i % 3 else "0")
        expected = [(10 * (i + 1), -1 if i % 3 else 1) for i in range(200)]
        assert signs(c.execute_command("TS.RANGE", "k", "-", "+")) == expected

        c.execute_command("RESTORE", "copy", 0, c.execute_command("DUMP", "k"))
        assert signs(c.execute_command("TS.RANGE", "copy", "-", "+")) == expected

        c.execute_command("DEBUG", "RELOAD")
        for key in ("k", "copy"):
            assert signs(c.execute_command("TS.RANGE", key, "-", "+")) == expected, key

    @pytest.mark.parametrize("aggregation", ["first", "last"])
    def test_compaction_publishes_the_sign(self, aggregation):
        """A rule whose bucket value is `-0.0` writes `-0.0` to the destination."""
        c = self.client
        self.create("src", "CHIMP")
        self.create("dst", "CHIMP")
        c.execute_command("TS.CREATERULE", "src", "dst", "AGGREGATION", aggregation, 100)
        # Bucket 0 holds only -0.0; bucket 100 only 0.0; bucket 200 opens and closes them.
        for ts, v in [(0, "-0.0"), (50, "-0.0"), (100, "0"), (150, "0"), (200, "1")]:
            c.execute_command("TS.ADD", "src", ts, v)
        assert signs(c.execute_command("TS.RANGE", "dst", "-", "+")) == [(0, -1), (100, 1)]

        # The same buckets computed at read time.
        rows = c.execute_command(
            "TS.RANGE", "src", 0, 199, "AGGREGATION", aggregation, 100
        )
        assert signs(rows) == [(0, -1), (100, 1)]

    def test_multi_series_reads_keep_the_sign(self):
        c = self.client
        for encoding in ENCODINGS:
            key = f"m:{encoding}"
            self.create(key, encoding, "LABELS", "group", "zeros")
            for ts, v in SAMPLES:
                c.execute_command("TS.ADD", key, ts, v)

        for reply in (
            c.execute_command("TS.MRANGE", "-", "+", "FILTER", "group=zeros"),
            c.execute_command("TS.MREVRANGE", "-", "+", "FILTER", "group=zeros"),
        ):
            assert len(reply) == len(ENCODINGS)
            for key, _labels, rows in reply:
                got = sorted(signs(rows))
                assert got == EXPECTED, key

        for key, _labels, sample in c.execute_command("TS.MGET", "FILTER", "group=zeros"):
            assert signs([sample]) == [(60, -1)], key
