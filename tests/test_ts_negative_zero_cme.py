"""`-0.0` keeps its sign across cluster fan-out.

Shards ship samples to the coordinator as chunks: uncompressed below 16 samples, Chimp at
16 and above, and one chunk per column for a multi-aggregation reply. `-0.0 == 0.0`, so
the sign itself is compared (`math.copysign`). Unit tests pin the codec bit for bit
(`fanout_codec::proptest_roundtrip`); this checks the path end to end.
"""
import math

import pytest
from valkeytestframework.conftest import resource_port_tracker
from valkey_timeseries_test_case import ValkeyTimeSeriesClusterTestCase

# One key per shard tag, each with a short series (uncompressed on the wire) and a long one
# (Chimp on the wire).
TAGS = ["{a}", "{b}", "{c}"]
LENGTHS = {"short": 5, "long": 40}


def value(i):
    # Zeros of both signs next to each other, so the codec has to carry a lone sign bit.
    return "-0.0" if i % 3 else "0"


def sign(v):
    v = float(v)
    return int(math.copysign(1, v)) if v == 0 else None


class TestNegativeZeroCluster(ValkeyTimeSeriesClusterTestCase):

    def load(self):
        cluster = self.new_cluster_client()
        for tag in TAGS:
            for name, n in LENGTHS.items():
                key = f"z:{tag}:{name}"
                cluster.execute_command(
                    "TS.CREATE", key, "LABELS", "set", "zeros", "len", name
                )
                for i in range(n):
                    cluster.execute_command("TS.ADD", key, 10 * (i + 1), value(i))

    def test_mrange_and_mget_keep_the_sign_across_shards(self):
        self.load()
        client = self.new_client_for_primary(0)

        reply = client.execute_command("TS.MRANGE", "-", "+", "FILTER", "set=zeros")
        assert len(reply) == len(TAGS) * len(LENGTHS)
        for key, _labels, rows in reply:
            n = LENGTHS[key.decode().rsplit(":", 1)[1]]
            expected = [(10 * (i + 1), -1 if i % 3 else 1) for i in range(n)]
            assert [(ts, sign(v)) for ts, v in rows] == expected, key

        reply = client.execute_command("TS.MREVRANGE", "-", "+", "FILTER", "set=zeros")
        for key, _labels, rows in reply:
            n = LENGTHS[key.decode().rsplit(":", 1)[1]]
            expected = [(10 * (i + 1), -1 if i % 3 else 1) for i in reversed(range(n))]
            assert [(ts, sign(v)) for ts, v in rows] == expected, key

        for key, _labels, (ts, v) in client.execute_command("TS.MGET", "FILTER", "set=zeros"):
            n = LENGTHS[key.decode().rsplit(":", 1)[1]]
            assert (ts, sign(v)) == (10 * n, -1 if (n - 1) % 3 else 1), key

    @pytest.mark.parametrize("reducer", ["max", "min"])
    def test_groupby_reduce_keeps_the_sign_across_shards(self, reducer):
        """Each shard reduces its own series and ships a partial state; the coordinator
        combines them. Every series holds the same values, so each bucket's result is
        that value, sign included."""
        self.load()
        client = self.new_client_for_primary(0)
        reply = client.execute_command(
            "TS.MRANGE", "-", "+", "FILTER", "set=zeros", "len=long",
            "GROUPBY", "len", "REDUCE", reducer,
        )
        assert len(reply) == 1
        _group, _labels, rows = reply[0]
        expected = [(10 * (i + 1), -1 if i % 3 else 1) for i in range(LENGTHS["long"])]
        assert [(ts, sign(v)) for ts, v in rows] == expected

    @pytest.mark.parametrize("bucket", [10, 30])
    def test_multi_aggregation_columns_keep_the_sign(self, bucket):
        """Each aggregation column travels as its own chunk: 40 one-sample buckets go as
        Chimp, 14 three-sample buckets (mixing both signs) go uncompressed."""
        self.load()
        client = self.new_client_for_primary(0)
        reply = client.execute_command(
            "TS.MRANGE", "-", "+", "AGGREGATION", "first,last", bucket,
            "FILTER", "set=zeros", "len=long",
        )
        assert len(reply) == len(TAGS)
        n = LENGTHS["long"]
        samples = [(10 * (i + 1), -1 if i % 3 else 1) for i in range(n)]
        buckets = {}
        for ts, s in samples:
            buckets.setdefault(ts - ts % bucket, []).append(s)
        expected = [(b, ss[0], ss[-1]) for b, ss in sorted(buckets.items())]
        for key, _labels, rows in reply:
            got = [(row[0], sign(row[1]), sign(row[2])) for row in rows]
            assert got == expected, key
