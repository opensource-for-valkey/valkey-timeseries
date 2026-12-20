import itertools
import json
import math
import random
import time
from typing import List, Tuple, Optional

import pytest
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import *

from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase


class TestCompactionAdd(ValkeyTimeSeriesTestCaseBase):
    """Test compaction behavior when adding samples to TimeSeries"""

    def create_source_and_dest_series(
        self, source_key: str, dest_key: str, retention_ms: Optional[int] = None
    ) -> None:
        """Helper to create source and destination time series"""
        # Create the source series
        if retention_ms:
            self.client.execute_command(
                "TS.CREATE", source_key, "RETENTION", retention_ms
            )
        else:
            self.client.execute_command("TS.CREATE", source_key)

        # Create destination series for compaction
        self.client.execute_command("TS.CREATE", dest_key)

    def add_compaction_rule(
        self,
        source_key: str,
        dest_key: str,
        aggregation: str,
        bucket_duration_ms: int,
        align_timestamp: int = 0,
    ) -> None:
        """Helper to add compaction rule between series"""
        self.client.execute_command(
            "TS.CREATERULE",
            source_key,
            dest_key,
            "AGGREGATION",
            aggregation,
            bucket_duration_ms,
            align_timestamp,
        )

    def add_sample(self, key: str, timestamp: int, value: float) -> None:
        """Helper to add a sample to a series"""
        self.client.execute_command("TS.ADD", key, timestamp, value)

    @staticmethod
    def info_debug(client, key):
        """`TS.INFO key DEBUG` as a dict (the RESP2 flat list, pairwise)."""
        flat = client.execute_command("TS.INFO", key, "DEBUG")
        return {flat[i]: flat[i + 1] for i in range(0, len(flat), 2)}

    def test_info_debug_reports_rule_state(self):
        """The open-bucket state a rule carries is otherwise invisible: a wrong accumulator only
        shows downstream, one bucket later. DEBUG exposes it so tests can compare nodes."""
        src, dst = "state:src", "state:dst"
        self.create_source_and_dest_series(src, dst)
        self.add_compaction_rule(src, dst, "sum", 1000)

        assert self.info_debug(self.client, src)[b"rulesState"] == [[dst.encode(), None, 0, None, 0]]
        assert self.info_debug(self.client, dst)[b"rulesState"] == []

        self.add_sample(src, 100, 1.5)
        self.add_sample(src, 200, 2.0)
        assert self.info_debug(self.client, src)[b"rulesState"] == [[dst.encode(), 0, 1, b"3.5", 0]]

        self.add_sample(src, 1000, 7.0)  # closes bucket 0
        assert self.info_debug(self.client, src)[b"rulesState"] == [[dst.encode(), 1000, 1, b"7", 0]]

    # Every aggregator a rule accepts. The conditional ones take an inline condition.
    RULE_AGGREGATORS = [
        "avg", "sum", "min", "max", "range", "count", "countall", "countnan", "first", "last",
        "std.p", "std.s", "var.p", "var.s", "rate", "irate", "increase", "twa",
        "sum<100", "count<100", "all<100", "any<100", "none<100", "share<100",
    ]

    # Per aggregator: (samples fed before DEBUG RELOAD, the one in-bucket sample fed after it).
    # The sequence must leave state that shows in the bucket's published value, and state that
    # only a later update of the reloaded rule can expose:
    #   - Unconditional aggregators: a NaN (countnan counts it, the rest skip it), and a counter
    #     that never decreases (a reset leaves irate with dt = 0, so no value). The post-reload
    #     sample reads last_value (increase, rate) and last_sample (irate).
    #   - Conditional aggregators: no NaN, since all/any/none count it as a non-match and one in
    #     the prefix would pin `all` at false. The post-reload sample is above the comparand, so
    #     a lost or reset filter (the default one matches everything) changes the outcome:
    #     sum/count/share/all start with matching values (`all` is still true, to be flipped),
    #     any/none with non-matching ones (`any` is still false, `none` still true).
    UNCONDITIONAL_SAMPLES = (((0, 1), (300, 50), (450, "nan"), (700, 60)), (900, 150))
    MATCHING_FIRST_SAMPLES = (((0, 1), (300, 50), (700, 60)), (900, 150))
    NON_MATCHING_FIRST_SAMPLES = (((0, 200), (300, 150), (700, 120)), (900, 150))
    RULE_SAMPLES = {
        "sum<100": MATCHING_FIRST_SAMPLES,
        "count<100": MATCHING_FIRST_SAMPLES,
        "share<100": MATCHING_FIRST_SAMPLES,
        "all<100": MATCHING_FIRST_SAMPLES,
        "any<100": NON_MATCHING_FIRST_SAMPLES,
        "none<100": NON_MATCHING_FIRST_SAMPLES,
    }

    @pytest.mark.parametrize("agg", RULE_AGGREGATORS)
    def test_rule_state_survives_reload(self, agg):
        """Mid-bucket rule state round-trips through RDB for every aggregator: the observable
        state is unchanged by DEBUG RELOAD, and after one more sample lands in the reloaded rule's
        open bucket, closing it publishes the same value as a twin rule created *after* the
        reload and fed the whole sequence."""
        c = self.client
        pre_samples, post_sample = self.RULE_SAMPLES.get(agg, self.UNCONDITIONAL_SAMPLES)
        closing_sample = (1000, 5)
        c.execute_command("TS.CREATE", "rl:src")
        c.execute_command("TS.CREATE", "rl:dst")
        c.execute_command("TS.CREATERULE", "rl:src", "rl:dst", "AGGREGATION", agg, 1000)
        for ts, value in pre_samples:
            c.execute_command("TS.ADD", "rl:src", ts, value)
        before = self.info_debug(c, "rl:src")[b"rulesState"]

        c.execute_command("DEBUG", "RELOAD")
        assert self.info_debug(c, "rl:src")[b"rulesState"] == before, agg

        c.execute_command("TS.CREATE", "rl:twin:src")
        c.execute_command("TS.CREATE", "rl:twin:dst")
        c.execute_command("TS.CREATERULE", "rl:twin:src", "rl:twin:dst", "AGGREGATION", agg, 1000)
        for ts, value in pre_samples + (post_sample, closing_sample):
            c.execute_command("TS.ADD", "rl:twin:src", ts, value)
        # The reloaded rule keeps aggregating its open bucket (state that only later updates
        # read: a filter's operator and comparand, a counter's last value), then closes it.
        c.execute_command("TS.ADD", "rl:src", *post_sample)
        c.execute_command("TS.ADD", "rl:src", *closing_sample)
        twin_range = c.execute_command("TS.RANGE", "rl:twin:dst", "-", "+")
        assert twin_range, f"{agg}: the twin published nothing, so the comparison would be vacuous"
        assert c.execute_command("TS.RANGE", "rl:dst", "-", "+") == twin_range, agg

    def get_samples(
        self, key: str, start_ts: int = 0, end_ts: int = None
    ) -> List[Tuple[int, float]]:
        """Helper to get all samples from a series"""
        if end_ts is None:
            end_ts = int(time.time() * 1000)
        return self.client.execute_command("TS.RANGE", key, start_ts, end_ts)

    def test_basic_compaction_on_sample_add(self):
        """Test that compaction occurs when adding samples to source series"""
        source_key = "test:source:basic"
        dest_key = "test:dest:basic"

        self.create_source_and_dest_series(source_key, dest_key)
        self.add_compaction_rule(
            source_key, dest_key, "avg", 10000
        )  # 10-second buckets

        # Add samples spanning multiple buckets
        base_ts = 1000
        samples = [
            (base_ts, 10.0),
            (base_ts + 5000, 20.0),  # Same bucket
            (base_ts + 12000, 30.0),  # New bucket
            (base_ts + 18000, 40.0),  # Same bucket as previous
        ]

        for ts, value in samples:
            self.add_sample(source_key, ts, value)

        # Verify the source series has all samples
        source_samples = self.client.execute_command("TS.RANGE", source_key, 0, "+")
        assert len(source_samples) == 4

        # Verify compaction created aggregated samples
        dest_samples = self.client.execute_command("TS.RANGE", dest_key, 0, "+")
        assert len(dest_samples) >= 1  # At least one completed bucket

        # Verify first bucket average: (10 + 20) / 2 = 15
        first_bucket = dest_samples[0]
        assert first_bucket[1] == b"15"

    def test_compaction_with_different_aggregations(self):
        """Test compaction with various aggregation types"""
        aggregations = ["avg", "sum", "min", "max", "count"]
        base_ts = 100000  # Fixed the base timestamp for consistency in tests

        for agg in aggregations:
            source_key = f"test:source:{agg}"
            dest_key = f"test:dest:{agg}"

            self.create_source_and_dest_series(source_key, dest_key)
            self.add_compaction_rule(source_key, dest_key, agg, 10000)

            # Add samples that will complete at least one bucket
            samples = [(base_ts, 10.0), (base_ts + 5000, 20.0), (base_ts + 15000, 30.0)]

            for ts, value in samples:
                self.client.execute_command("TS.ADD", source_key, ts, value)

            # Verify compaction occurred
            dest_samples = self.client.execute_command("TS.RANGE", dest_key, "-", "+")
            assert len(dest_samples) >= 1

            # Verify aggregation results
            if agg == "avg":
                assert dest_samples[0][1] == b"15"  # (10 + 20) / 2
            elif agg == "sum":
                assert dest_samples[0][1] == b"30"  # 10 + 20
            elif agg == "min":
                assert dest_samples[0][1] == b"10"
            elif agg == "max":
                assert dest_samples[0][1] == b"20"
            elif agg == "count":
                assert dest_samples[0][1] == b"2"

    def test_compaction_with_align_timestamp(self):
        """Test that compaction respects align timestamp parameter"""
        source_key = "test:source:aligned"
        dest_key = "test:dest:aligned"

        self.create_source_and_dest_series(source_key, dest_key)

        # Align to 5-second offset within 10-second buckets
        align_ts = 5000
        self.add_compaction_rule(source_key, dest_key, "avg", 10000, align_ts)

        base_ts = int(time.time() * 1000)
        # Round down to the nearest 10 seconds, then add align offset
        aligned_base = (base_ts // 10000) * 10000 + align_ts

        samples = [
            (aligned_base, 10.0),
            (aligned_base + 3000, 20.0),  # Same aligned bucket
            (aligned_base + 12000, 30.0),  # Next aligned bucket
        ]

        for ts, value in samples:
            self.client.execute_command("TS.ADD", source_key, ts, value)

        dest_samples = self.client.execute_command("TS.RANGE", dest_key, 0, "+")
        assert len(dest_samples) >= 1

        # Verify the first bucket is aligned correctly
        first_bucket_ts = dest_samples[0][0]
        assert (first_bucket_ts - align_ts) % 10000 == 0


    def test_compaction_maintains_order_with_out_of_order_samples(self):
        """Test compaction handles out-of-order sample insertion correctly"""
        source_key = "test:source:ooo"
        dest_key = "test:dest:ooo"

        self.create_source_and_dest_series(source_key, dest_key)
        self.add_compaction_rule(source_key, dest_key, "avg", 10000, 1000)

        # Use a fixed base timestamp aligned to bucket boundary (align=1000, bucket=10000)
        # Bucket covers [1000, 11000), so all samples at 1000..8000 are in the same bucket.
        base_ts = 1000

        # Add samples out of order — all within the same bucket [1000, 11000)
        samples = [
            (base_ts + 7000, 30.0),  # Future sample first
            (base_ts, 10.0),  # Past sample
            (base_ts + 4000, 20.0),  # Middle sample
            (base_ts + 2000, 15.0),  # Another past sample (upsert scenario)
        ]

        for ts, value in samples:
            self.client.execute_command("TS.ADD", source_key, ts, value)

        # Add a sample in the next bucket to finalize the first one
        self.client.execute_command("TS.ADD", source_key, base_ts + 10000, 0.0)

        # Verify source maintains all samples in correct order
        source_samples = self.client.execute_command("TS.RANGE", source_key, "-", "+")
        assert len(source_samples) == 5

        # Verify compaction handled the out-of-order inserts correctly
        dest_samples = self.client.execute_command("TS.RANGE", dest_key, "-", "+")
        assert len(dest_samples) >= 1

        # (10 + 15 + 20 + 30) / 4 = 18.75
        assert dest_samples[0][1] == b"18.75"

    def test_compaction_bucket_finalization(self):
        """Test that compaction properly finalizes buckets when new buckets start"""
        source_key = "test:source:finalize"
        dest_key = "test:dest:finalize"

        self.create_source_and_dest_series(source_key, dest_key)
        self.add_compaction_rule(source_key, dest_key, "sum", 5000)  # 5 second buckets

        base_ts = 100000

        # Add samples to the first bucket
        self.client.execute_command("TS.ADD", source_key, base_ts, 10.0)
        self.client.execute_command("TS.ADD", source_key, base_ts + 2000, 20.0)

        # Verify no compaction yet (bucket not finalized)
        dest_samples = self.client.execute_command("TS.RANGE", dest_key, "-", "+")
        assert len(dest_samples) == 0

        # Add sample to new bucket - should finalize the previous bucket
        self.client.execute_command("TS.ADD", source_key, base_ts + 7000, 30.0)

        # Now the first bucket should be finalized and compacted
        dest_samples = self.client.execute_command("TS.RANGE", dest_key, "-", "+")
        assert len(dest_samples) == 1
        assert dest_samples[0][1] == b"30"  # sum: 10 + 20

    def test_compaction_with_sample_upsert(self):
        """Test compaction handles sample upserts (timestamp <= last_timestamp) correctly"""
        source_key = "test:source:upsert"
        dest_key = "test:dest:upsert"

        self.create_source_and_dest_series(source_key, dest_key)
        self.add_compaction_rule(source_key, dest_key, "avg", 10000, 1000)

        base_ts = 1000

        # Add initial samples
        self.add_sample(source_key, base_ts, 10.0)
        self.add_sample(source_key, base_ts + 5000, 20.0)
        self.add_sample(source_key, base_ts + 15000, 30.0)  # Finalizes first bucket

        # Verify initial compaction
        dest_samples = self.client.execute_command("TS.RANGE", dest_key, "-", "+")
        initial_count = len(dest_samples)

        # Upsert an earlier sample (should recalculate bucket)
        self.add_sample(source_key, base_ts + 2000, 40.0)

        # Verify compaction was recalculated
        dest_samples_after = self.client.execute_command("TS.RANGE", dest_key, "-", "+")
        assert len(dest_samples_after) >= initial_count

        # Value should have changed due to upsert. The recomputed bucket
        # [1000, 11000) holds (10 + 40 + 20) / 3; the sample at 16000 belongs
        # to the next bucket and must NOT be folded into the recompute
        # (reference-verified: RedisTimeSeries returns the same value).
        new_value = float(dest_samples_after[0][1])
        assert new_value == pytest.approx(70 / 3)

    def test_compaction_across_multiple_destination_series(self):
        """Test that one source can compact to multiple destinations with different rules"""
        source_key = "test:source:multi"
        dest_key_1 = "test:dest:multi:1"
        dest_key_2 = "test:dest:multi:2"

        self.create_source_and_dest_series(source_key, dest_key_1)
        self.client.execute_command("TS.CREATE", dest_key_2)

        # Create different compaction rules
        self.add_compaction_rule(source_key, dest_key_1, "avg", 10000)  # 10s avg
        self.add_compaction_rule(source_key, dest_key_2, "max", 20000)  # 20s max

        base_ts = 1000

        # Add samples spanning multiple bucket sizes
        samples = [
            (base_ts, 10.0),
            (base_ts + 5000, 20.0),
            (base_ts + 12000, 30.0),
            (base_ts + 18000, 40.0),
            (
                base_ts + 25000,
                50.0,
            ),  # Forces both rules to finalize at least one bucket
        ]

        for ts, value in samples:
            self.add_sample(source_key, ts, value)

        # Verify both destinations received compacted data
        dest1_samples = self.client.execute_command("TS.RANGE", dest_key_1, "-", "+")
        dest2_samples = self.client.execute_command("TS.RANGE", dest_key_2, "-", "+")

        assert len(dest1_samples) >= 1  # At least one 10s bucket completed
        assert len(dest2_samples) >= 1  # At least one 20s bucket completed

        # Verify aggregation differences
        # dest1 should have avg of the first bucket: (10 + 20) / 2 = 15
        assert float(dest1_samples[0][1]) == 15.0

        # dest2 should have max of first 20s bucket: max(10, 20, 30, 40) = 40
        assert float(dest2_samples[0][1]) == 40.0

    def test_compaction_with_retention_policy(self):
        """Test compaction works correctly with retention policies"""
        source_key = "test:source:retention"
        dest_key = "test:dest:retention"

        # Create a series with 30-second retention
        retention_ms = 30000
        self.create_source_and_dest_series(source_key, dest_key, retention_ms)
        self.add_compaction_rule(source_key, dest_key, "avg", 5000)  # 5 second buckets

        base_ts = int(time.time() * 1000)

        # Add samples over time
        old_samples = [
            (base_ts - 40000, 10.0),  # Should be dropped due to retention
            (base_ts - 20000, 20.0),  # Within retention
            (base_ts - 10000, 30.0),  # Within retention
            (base_ts, 40.0),  # Current
        ]

        for ts, value in old_samples:
            self.add_sample(source_key, ts, value)
            # Very old samples might be rejected

        # Verify retention policy applied to source
        source_samples = self.client.execute_command("TS.RANGE", source_key, "-", "+")

        # All samples within retention should be preserved
        valid_samples = [s for s in old_samples if s[0] >= (base_ts - retention_ms)]
        assert len(source_samples) <= len(valid_samples)

        # Verify compaction still occurred for valid samples
        dest_samples = self.client.execute_command("TS.RANGE", dest_key, "-", "+")
        assert len(dest_samples) >= 1

    def _test_compaction_error_handling(self):
        """Test compaction handles errors gracefully"""
        source_key = "test:source:error"
        dest_key = "test:dest:error"

        self.create_source_and_dest_series(source_key, dest_key)
        self.add_compaction_rule(source_key, dest_key, "avg", 10000)

        # Add some normal samples
        base_ts = int(time.time() * 1000)
        self.add_sample(source_key, base_ts, 10.0)
        self.add_sample(source_key, base_ts + 5000, 10.0)

        # Delete destination series to simulate error condition
        self.client.execute_command("DEL", dest_key)

        # Adding new sample should handle missing destination gracefully
        try:
            self.add_sample(source_key, base_ts + 15000, 10.0)
            # Should not raise exception, just log the error internally
        except Exception as e:
            pytest.fail(f"Compaction error handling failed: {e}")

        # Verify source series still accepts samples
        source_samples = self.client.execute_command("TS.RANGE", source_key, "-", "+")
        assert len(source_samples) == 3

    def test_compaction_performance_with_many_samples(self):
        """Test compaction performance with a large number of samples"""
        source_key = "test:source:perf"
        dest_key = "test:dest:perf"

        self.create_source_and_dest_series(source_key, dest_key)
        self.add_compaction_rule(source_key, dest_key, "avg", 1000)  # 1-second buckets

        # Add many samples
        base_ts = int(time.time() * 1000)
        sample_count = 1000

        start_time = time.time()

        for i in range(sample_count):
            ts = base_ts + (i * 100)  # 100ms intervals
            value = float(i % 100)
            self.add_sample(source_key, ts, value)

        end_time = time.time()

        # Verify all samples were added
        source_samples = self.client.execute_command("TS.RANGE", source_key, "-", "+")
        assert len(source_samples) == sample_count

        # Verify compaction occurred efficiently
        dest_samples = self.client.execute_command("TS.RANGE", dest_key, "-", "+")
        expected_buckets = sample_count // 10  # ~10 samples per 1s bucket
        assert len(dest_samples) >= expected_buckets * 0.8  # Allow some variance

        # Performance check - should complete within reasonable time
        duration = end_time - start_time
        assert duration < 10.0, f"Compaction took too long: {duration}s"

    def test_compaction_maintains_consistent_state(self):
        """Test that compaction maintains a consistent state across operations"""
        source_key = "test:source:consistent"
        dest_key = "test:dest:consistent"

        self.create_source_and_dest_series(source_key, dest_key)
        self.add_compaction_rule(source_key, dest_key, "sum", 5000)

        base_ts = 100000

        # Add samples in mixed order to test state consistency
        operations = [
            (base_ts, 10.0),
            (base_ts + 2000, 20.0),
            (base_ts + 7000, 30.0),  # New bucket
            (base_ts + 1000, 15.0),  # Upsert in first bucket
            (base_ts + 8000, 35.0),  # Add to the second bucket
            (base_ts + 12000, 40.0),  # Third bucket
        ]

        for ts, value in operations:
            self.add_sample(source_key, ts, value)

        info = self.ts_info(source_key)
        print(info)

        # Verify that the final state is consistent
        source_samples = self.client.execute_command("TS.RANGE", source_key, "-", "+")
        print(source_samples)
        dest_samples = self.client.execute_command("TS.RANGE", dest_key, "-", "+")
        print(dest_samples)

        # Source should have all samples
        assert len(source_samples) == len(operations)

        # Destination should have compacted buckets
        assert len(dest_samples) >= 2  # At least two completed buckets

        # Verify compaction calculations are correct
        # (reference-verified: RedisTimeSeries returns the same values)
        # First bucket [100000, 105000): 10 + 20 + 15 (upsert) = 45
        # Second bucket [105000, 110000): 30 + 35 = 65
        assert len(dest_samples) >= 2

        assert float(dest_samples[0][1]) == 45.0
        assert float(dest_samples[1][1]) == 65.0

    def test_chained_avg_aggregates_over_intermediate_series_not_raw_source(self):
        """A chained rule aggregates its own declared source series, not the top-level
        raw stream. For a non-associative aggregator like AVG this is only observable
        with a chain: mid->dest AVG must average mid's own stored bucket values, not
        recompute an average directly over src's raw samples (those two differ unless
        every mid sub-bucket happens to have the same sample count)."""
        src = "test:chained_avg:src"
        mid = "test:chained_avg:mid"
        dest = "test:chained_avg:dest"

        self.client.execute_command("TS.CREATE", src)
        self.client.execute_command("TS.CREATE", mid)
        self.client.execute_command("TS.CREATE", dest)

        # src --AVG(10)--> mid --AVG(20)--> dest
        self.add_compaction_rule(src, mid, "avg", 10)
        self.add_compaction_rule(mid, dest, "avg", 20)

        # mid bucket [0,10): 3 samples (10,20,30) -> avg 20; closes when ts=11 arrives.
        self.add_sample(src, 1, 10.0)
        self.add_sample(src, 2, 20.0)
        self.add_sample(src, 3, 30.0)

        # mid bucket [10,20): 1 sample (100) -> avg 100; closes when ts=21 arrives.
        self.add_sample(src, 11, 100.0)

        # Closes mid bucket [10,20) and starts mid's next bucket; dest's bucket [0,20)
        # still open at this point (needs mid's *next* closure to finalize).
        self.add_sample(src, 21, 1.0)

        # Closes mid bucket [20,30), which closes dest's bucket [0,20).
        self.add_sample(src, 31, 5.0)

        # mid must hold its own two closed sub-bucket averages: avg(10,20,30)=20 and
        # avg(100)=100 -- not raw sums/counts from src. (ts=31 also closed mid's third
        # bucket [20,30) with avg(1)=1, irrelevant to this assertion, hence the range cap.)
        mid_samples = self.get_samples(mid, 0, 19)
        assert mid_samples == [[0, b"20"], [10, b"100"]]

        # dest's rule (mid->dest AVG) must average mid's own two stored values (20, 100)
        # = 60. The old (buggy) behavior fed src's raw samples straight into dest's
        # aggregator, which would instead compute avg(10,20,30,100) = 40.
        dest_samples = self.get_samples(dest, 0, 19)
        assert dest_samples == [[0, b"60"]]

    def test_aligned_rule_recalculates_the_clamped_first_bucket(self):
        """With ALIGN 500 and 1000ms buckets the first bucket is [0, 500). An upsert into it
        used to recalculate [0, 1000), folding the next bucket's samples in as well."""
        c = self.client
        c.execute_command("TS.CREATE", "algn:src")
        c.execute_command("TS.CREATE", "algn:dst")
        c.execute_command("TS.CREATERULE", "algn:src", "algn:dst", "AGGREGATION", "sum", 1000, 500)
        c.execute_command("TS.ADD", "algn:src", 100, 1)
        c.execute_command("TS.ADD", "algn:src", 700, 10)  # closes [0, 500)
        assert c.execute_command("TS.RANGE", "algn:dst", "-", "+") == [[0, b"1"]]

        c.execute_command("TS.ADD", "algn:src", 50, 100)  # back-fill into [0, 500)
        assert c.execute_command("TS.RANGE", "algn:dst", "-", "+") == [[0, b"101"]]

    def test_batch_backfill_uses_the_retention_floor_of_its_last_write(self):
        """TS.MADD must publish what the same writes do one TS.ADD at a time. A bucket
        back-filled after the batch's high-water mark rose must drop samples retention has
        since evicted; the batch path used the floor of an earlier back-fill instead."""
        c = self.client
        for key in ("bf:seq", "bf:batch"):
            c.execute_command("TS.CREATE", key, "RETENTION", 1000)
            c.execute_command("TS.CREATE", f"{key}:dst")
            c.execute_command("TS.CREATERULE", key, f"{key}:dst", "AGGREGATION", "sum", 1000)
            c.execute_command("TS.ADD", key, 50, 1)
            c.execute_command("TS.ADD", key, 950, 1)

        for ts in (900, 1400, 600):
            c.execute_command("TS.ADD", "bf:seq", ts, 1)
        c.execute_command("TS.MADD", "bf:batch", 900, 1, "bf:batch", 1400, 1, "bf:batch", 600, 1)

        seq = c.execute_command("TS.RANGE", "bf:seq:dst", "-", "+")
        batch = c.execute_command("TS.RANGE", "bf:batch:dst", "-", "+")
        assert seq == [[0, b"3"]]
        assert batch == seq

    def test_rate_rule_with_sub_second_buckets_survives_reload(self):
        """`rate` kept its window in whole seconds, so a 500ms bucket divided by zero and
        published nothing; after a reload the window must come back from the rule."""
        c = self.client
        c.execute_command("TS.CREATE", "rate:src")
        c.execute_command("TS.CREATE", "rate:dst")
        c.execute_command("TS.CREATERULE", "rate:src", "rate:dst", "AGGREGATION", "rate", 500)
        for ts, value in ((0, 0), (400, 5), (600, 10)):
            c.execute_command("TS.ADD", "rate:src", ts, value)
        assert c.execute_command("TS.RANGE", "rate:dst", "-", "+") == [[0, b"10"]]

        c.execute_command("DEBUG", "RELOAD")
        for ts, value in ((900, 15), (1100, 20)):
            c.execute_command("TS.ADD", "rate:src", ts, value)
        # Bucket 500 runs from the carried 5 (bucket 0's last sample) to 15: also a baseline
        # that has to survive the reload.
        assert c.execute_command("TS.RANGE", "rate:dst", "-", "+") == [[0, b"10"], [500, b"20"]]

    def test_open_sum_bucket_of_zero_reports_its_value(self):
        """A bucket whose sum is 0 still has samples and a current aggregate."""
        c = self.client
        c.execute_command("TS.CREATE", "zs:src")
        c.execute_command("TS.CREATE", "zs:dst")
        c.execute_command("TS.CREATERULE", "zs:src", "zs:dst", "AGGREGATION", "sum", 1000)
        c.execute_command("TS.ADD", "zs:src", 0, 0)
        flat = c.execute_command("TS.INFO", "zs:src", "DEBUG")
        info = {flat[i]: flat[i + 1] for i in range(0, len(flat), 2)}
        assert info[b"rulesState"][0] == [b"zs:dst", 0, 1, b"0", 0]

    def test_increase_rule_matches_a_range_over_the_source(self):
        """A counter rule carries the last sample into the next bucket, as TS.RANGE does, and
        keeps doing so when a back-fill or a delete changes the sample a bucket starts from."""
        c = self.client
        c.execute_command("TS.CREATE", "cnt:src", "DUPLICATE_POLICY", "LAST")
        c.execute_command("TS.CREATE", "cnt:dst")
        c.execute_command("TS.CREATERULE", "cnt:src", "cnt:dst", "AGGREGATION", "increase", 1000)

        def check():
            closed = c.execute_command("TS.RANGE", "cnt:dst", "-", "+")
            expected = c.execute_command("TS.RANGE", "cnt:src", "-", "+",
                                         "AGGREGATION", "increase", 1000)
            # The source's last bucket is still open in the rule.
            assert closed == expected[:-1]

        for ts, value in ((0, 1), (500, 3), (1200, 7), (1800, 8), (2100, 10), (3000, 15)):
            c.execute_command("TS.ADD", "cnt:src", ts, value)
        check()
        assert c.execute_command("TS.RANGE", "cnt:dst", "-", "+") == [
            [0, b"2"], [1000, b"5"], [2000, b"2"]]

        # Raising bucket 1000's last sample moves bucket 2000's starting point.
        c.execute_command("TS.ADD", "cnt:src", 1800, 9)
        check()
        assert c.execute_command("TS.RANGE", "cnt:dst", "-", "+")[2] == [2000, b"1"]

        # Emptying bucket 1000 makes bucket 2000 start from bucket 0's last sample.
        c.execute_command("TS.DEL", "cnt:src", 1000, 1999)
        check()
        assert c.execute_command("TS.RANGE", "cnt:dst", "-", "+") == [[0, b"2"], [2000, b"7"]]

    def test_incrby_at_the_last_timestamp_recalculates_the_bucket(self):
        """Review focus 3: an in-place increment of the last sample is an upsert; streaming it
        as a new sample would average 0 and 1 to 0.5."""
        c = self.client
        self.create_source_and_dest_series("inc:src", "inc:dst")
        self.add_compaction_rule("inc:src", "inc:dst", "avg", 1000)
        c.execute_command("TS.ADD", "inc:src", 0, 0)
        c.execute_command("TS.INCRBY", "inc:src", 1, "TIMESTAMP", 0)
        assert c.execute_command("TS.GET", "inc:dst", "LATEST") == [0, b"1"]
        c.execute_command("TS.ADD", "inc:src", 1000, 5)
        assert c.execute_command("TS.RANGE", "inc:dst", "-", "+") == [[0, b"1"]]

    def test_ignored_sample_runs_no_compaction(self):
        """Review focus 4: a sample IGNORE suppresses must not reach the rule."""
        c = self.client
        c.execute_command("TS.CREATE", "ign:src", "DUPLICATE_POLICY", "LAST", "IGNORE", 10, 0.5)
        c.execute_command("TS.CREATE", "ign:dst")
        self.add_compaction_rule("ign:src", "ign:dst", "sum", 1000)
        c.execute_command("TS.ADD", "ign:src", 0, 1)
        c.execute_command("TS.ADD", "ign:src", 5, 1.2)   # within both thresholds: ignored
        c.execute_command("TS.ADD", "ign:src", 1000, 2)
        assert c.execute_command("TS.RANGE", "ign:dst", "-", "+") == [[0, b"1"]]


def _keys(levels):
    return ["chain:src", *(f"chain:{level}" for level in range(1, levels + 1))]


def _chain_levels(client, command, options, earlier, writes, rules=None):
    """Every destination's rows after `earlier` and then `writes`, sent with `command`.

    `rules`, as (aggregator, bucket duration), feed `chain:1`, `chain:2`, ...: sums of 10, 20, ...
    unless given. The destinations are created with `options` (the TS.CREATE arguments of each).
    `earlier` is `(level, timestamp, value)` writes and
    `writes` is `(timestamp, value)` writes to the source."""
    client.flushall()
    keys = _keys(len(options))
    client.execute_command("TS.CREATE", keys[0], "DUPLICATE_POLICY", "LAST")
    for key, option in zip(keys[1:], options):
        client.execute_command("TS.CREATE", key, *option)
    rules = rules or [("sum", 10 * 2 ** level) for level in range(len(options))]
    for (source, destination), rule in zip(itertools.pairwise(keys), rules, strict=True):
        client.execute_command("TS.CREATERULE", source, destination, "AGGREGATION", *rule)
    for level, timestamp, value in earlier:
        client.execute_command("TS.ADD", keys[level], timestamp, value)

    if command == "TS.MADD":
        client.execute_command(command, *itertools.chain.from_iterable(
            (keys[0], timestamp, value) for timestamp, value in writes))
    elif command == "TS.ADDBULK":
        timestamps, values = zip(*writes)
        client.execute_command(
            command, keys[0], json.dumps({"timestamps": timestamps, "values": values}))
    else:
        for timestamp, value in writes:
            client.execute_command(command, keys[0], timestamp, value)
    return [[[int(t), float(v)] for t, v in client.execute_command("TS.RANGE", key, "-", "+")]
            for key in keys[1:]]


class TestChainRetentionBatchEqualsSingleWrites(ValkeyTimeSeriesTestCaseBase):
    """A batch into the source of a rule chain leaves every level as the same writes do one
    TS.ADD at a time, when a destination that has rules of its own has retention.

    The reference refuses chains, so the module's own single writes are the expected result.
    Sum rules of 10, 20, ... feed `chain:1`, `chain:2`, ...; each case is
    `(retention per destination, earlier writes as (level, timestamp, value), batch, last level)`.
    """

    MADD_CASES = {
        # 55 writes chain:1's bucket 50 while its floor is 0. The batch path streamed 100 and 120
        # first, which raised the floor to 70, so bucket 50 was refused and never reached chain:2.
        "back_fill_before_the_floor_rises": (
            (30, 0), [(0, 0, 5)], [(100, 1), (55, 2), (120, 3), (40, 4)], [[0, 5], [40, 2]]),
        # 56 changes bucket 50's sum to 9, but after 120 chain:1 refuses it: chain:2 keeps the 2
        # it was given. Reordering the batch's bucket writes is not enough to get this right,
        # since the source already holds 56 when they are recalculated.
        "rewrite_after_the_floor_rises": (
            (30, 0), [(0, 0, 5)], [(100, 1), (55, 2), (120, 3), (56, 7)], [[0, 5], [40, 2]]),
        # Appends only, but direct writes put chain:1 ahead of its source. chain:2 has already
        # published bucket 160 (7). The batch path recalculated it after chain:1 trimmed its
        # samples, found none, and deleted it.
        "appends_into_a_destination_ahead_of_its_source": (
            (30, 0), [(0, 162, 9), (1, 190, 8), (1, 170, 7)], [(343, 8), (361, 8)],
            [[160, 16], [180, 8]]),
        # The level with retention is not the source's own destination. 55 reaches chain:2's
        # bucket 40 after chain:2 moved on to bucket 100, which 160 then closes.
        "retention_further_down_the_chain": (
            (0, 30, 0), [(0, 0, 5), (0, 100, 1), (0, 130, 1)], [(55, 2), (160, 3)],
            [[0, 5], [40, 2]]),
    }
    # TS.ADDBULK writes in timestamp order, so its back-fill has to precede the append.
    ADDBULK_CASES = {
        "back_fill_before_the_floor_rises": (
            (30, 0), [(0, 0, 5), (0, 80, 1)], [(55, 2), (130, 3), (140, 4)],
            [[0, 5], [40, 2], [80, 1]]),
        "appends_into_a_destination_ahead_of_its_source":
            MADD_CASES["appends_into_a_destination_ahead_of_its_source"],
    }
    CASES = [
        *(pytest.param("TS.MADD", *case, id=f"madd-{name}") for name, case in MADD_CASES.items()),
        *(pytest.param("TS.ADDBULK", *case, id=f"addbulk-{name}")
          for name, case in ADDBULK_CASES.items()),
    ]

    def _levels(self, command, retentions, earlier, writes):
        options = [("RETENTION", retention) for retention in retentions]
        return _chain_levels(self.client, command, options, earlier, writes)

    @pytest.mark.parametrize("command, retentions, earlier, writes, last_level", CASES)
    def test_single_writes(self, command, retentions, earlier, writes, last_level):
        """The expected result the batch is held to below."""
        assert self._levels("TS.ADD", retentions, earlier, writes)[-1] == last_level

    @pytest.mark.parametrize("command, retentions, earlier, writes, last_level", CASES)
    def test_batch_equals_single_writes(self, command, retentions, earlier, writes, last_level):
        single = self._levels("TS.ADD", retentions, earlier, writes)
        assert self._levels(command, retentions, earlier, writes) == single

    def test_batch_follows_a_recreated_destination_to_its_new_source(self):
        """`src` keeps its rule for `dst` until its next write, though `dst` was deleted,
        recreated and given to `mid`. That rule says `dst` is behind its source; the live path
        runs through `mid`, which a direct write put ahead of `src`."""
        c = self.client
        results = []
        for batch in (False, True):
            c.flushall()
            for key in ("src", "mid", "dst", "end"):
                c.execute_command("TS.CREATE", key)
            c.execute_command("TS.CREATERULE", "src", "mid", "AGGREGATION", "sum", 10)
            c.execute_command("TS.CREATERULE", "src", "dst", "AGGREGATION", "sum", 10)
            c.execute_command("TS.ADD", "src", 162, 9)
            c.execute_command("DEL", "dst")
            c.execute_command("TS.CREATE", "dst", "RETENTION", 30)
            c.execute_command("TS.CREATERULE", "mid", "dst", "AGGREGATION", "sum", 10)
            c.execute_command("TS.CREATERULE", "dst", "end", "AGGREGATION", "sum", 20)
            c.execute_command("TS.ADD", "mid", 230, 9)
            assert [rule[0] for rule in TestCompactionAdd.info_debug(c, "src")[b"rulesState"]] == [
                b"mid", b"dst"]

            if batch:
                c.execute_command("TS.MADD", "src", 204, 9, "src", 362, 7)
            else:
                c.execute_command("TS.ADD", "src", 204, 9)
                c.execute_command("TS.ADD", "src", 362, 7)
            results.append([c.execute_command("TS.RANGE", key, "-", "+")
                            for key in ("mid", "dst", "end")])
        single, batched = results
        assert single[-1] == [[160, b"9"]]
        assert batched == single

    def test_in_order_batch_equals_single_writes(self):
        """The common case: appends to a chain no one else writes to agree already."""
        writes = [(t, t % 7) for t in range(0, 400, 3)]
        single = self._levels("TS.ADD", (30, 60, 0), [], writes)
        assert all(single)
        for command in ("TS.MADD", "TS.ADDBULK"):
            assert self._levels(command, (30, 60, 0), [], writes) == single


def _ignore(time, value):
    return "DUPLICATE_POLICY", "LAST", "IGNORE", time, value


class TestIgnoringDestinationBatchEqualsSingleWrites(ValkeyTimeSeriesTestCaseBase):
    """A batch leaves a destination with IGNORE as the same writes do one TS.ADD at a time.

    A closing bucket goes through the destination's IGNORE and a recalculated one does not, so
    which buckets are kept depends on the order of the two. Each case is `(TS.CREATE options per
    destination, earlier writes as (level, timestamp, value), batch, last level)`, run through
    the rules of `_chain_levels`.
    """

    MADD_CASES = {
        # 5 writes bucket 0 before 20 closes bucket 10, which is then within IGNORE of it. The
        # batch closed bucket 10 first, into an empty destination.
        "back_fill_before_a_close": (
            [_ignore(1000, 0)], [], [(12, 1), (5, 1), (20, 9)], [[0, 1]]),
        # 0 is written twice, the second time after 10 closed its bucket. The batch left 0 out of
        # the closes altogether, so bucket 10 was compared with nothing.
        "repeat_of_a_closed_bucket": (
            [_ignore(1000, 3)], [], [(0, 1), (10, 9), (0, 9), (20, 1)], [[0, 9]]),
        # The last level filters. Both writes back-fill the source, but bucket 50 is an append to
        # chain:1, which closes chain:2's bucket 0 before bucket 20 is recalculated. The batch
        # passed them down in time order, so bucket 20 was closed, and dropped, instead.
        "append_within_a_back_fill_run": (
            [(), _ignore(1000, 3)], [(0, 0, 5), (0, 96, 3)], [(52, 9), (28, 2)],
            [[0, 5], [20, 2]]),
    }
    # In timestamp order, as TS.ADDBULK writes.
    SORTED_CASES = {
        # 11 reaches bucket 10 while it is open, so closing it is its first write to the
        # destination. The batch recalculated it instead, which IGNORE does not filter.
        "back_fill_into_the_open_bucket": (
            [_ignore(1000, 3)], [(0, 0, 1), (0, 12, 1)], [(11, 1), (20, 1)], [[0, 1]]),
        # Bucket 10 is within IGNORE of bucket 0, and bucket 20 is then too far from bucket 0 to
        # be. The batch kept bucket 10, and lost bucket 20 to it.
        "bucket_kept_after_an_ignored_one": (
            [_ignore(15, 3)], [(0, 16, 1)], [(7, 2), (27, 1), (60, 2)], [[0, 2], [20, 1]]),
        # With no time window, IGNORE still matches a direct write at the closing bucket.
        "direct_write_at_the_closing_bucket": (
            [_ignore(0, 3)], [(0, 31, 5), (1, 30, 7)], [(30, 1), (45, 1)], [[30, 7]]),
        # chain:1 filters, and chain:2 sums what it kept.
        "chain_below_an_ignoring_destination": (
            [_ignore(1000, 3), ()], [(0, 0, 1), (0, 12, 1)], [(11, 1), (20, 9), (45, 1), (70, 1)],
            [[0, 1], [20, 9]]),
        # Appends only, but a direct write put chain:1 ahead of its source, so bucket 0 is a
        # back-fill there and bucket 50 is not.
        "appends_into_a_destination_ahead_of_its_source": (
            [(), _ignore(1000, 3)], [(0, 5, 8), (1, 30, 8)], [(56, 2), (95, 6)], [[0, 8]]),
    }
    MADD_CASES |= SORTED_CASES
    CASES = [
        *(pytest.param("TS.MADD", *case, id=f"madd-{name}") for name, case in MADD_CASES.items()),
        *(pytest.param("TS.ADDBULK", *case, id=f"addbulk-{name}")
          for name, case in SORTED_CASES.items()),
    ]

    def _levels(self, command, options, earlier, writes):
        return _chain_levels(self.client, command, options, earlier, writes)

    @pytest.mark.parametrize("command, options, earlier, writes, last_level", CASES)
    def test_single_writes(self, command, options, earlier, writes, last_level):
        """The expected result the batch is held to below."""
        assert self._levels("TS.ADD", options, earlier, writes)[-1] == last_level

    @pytest.mark.parametrize("command, options, earlier, writes, last_level", CASES)
    def test_batch_equals_single_writes(self, command, options, earlier, writes, last_level):
        single = self._levels("TS.ADD", options, earlier, writes)
        assert self._levels(command, options, earlier, writes) == single

    def test_item_the_source_ignores_does_not_hide_a_later_append(self):
        """The source drops 109, so 105 appends after it and closes bucket 100. Taken for a
        back-fill like 95, it would be applied along with it, and close the bucket first."""
        c = self.client
        writes = [(100, 1), (109, 1), (95, 1), (105, 9), (120, 1)]
        results = []
        for batch in (False, True):
            c.flushall()
            c.execute_command("TS.CREATE", "src", *_ignore(10, 2))
            c.execute_command("TS.CREATE", "dst", *_ignore(1000, 3))
            c.execute_command("TS.CREATERULE", "src", "dst", "AGGREGATION", "sum", 5)
            if batch:
                replies = c.execute_command(
                    "TS.MADD", *itertools.chain.from_iterable(("src", *w) for w in writes))
            else:
                replies = [c.execute_command("TS.ADD", "src", *w) for w in writes]
            assert replies == [100, 100, 95, 105, 120]
            results.append(c.execute_command("TS.RANGE", "dst", "-", "+"))
        single, batched = results
        assert single == [[95, b"1"], [105, b"9"]]
        assert batched == single

    def test_random_batches_equal_single_writes(self):
        """One rule and a chain of two, with IGNORE at either level and direct writes between."""
        rng = random.Random(20261217)
        options = [[_ignore(15, 3)], [_ignore(0, 4)], [_ignore(15, 3), ()],
                   [(), _ignore(25, 3)], [_ignore(15, 3), _ignore(25, 3)]]
        for case in range(400):
            option = options[case % len(options)]
            earlier = [(0, t, rng.randint(1, 9)) for t in rng.sample(range(200), rng.randint(0, 6))]
            if case % 2:
                # First, so that they never repeat a bucket chain:1 already holds.
                earlier = [(1, 10 * t, rng.randint(1, 9)) for t in rng.sample(range(25), 2)] + earlier
            writes = [(rng.randint(0, 260), rng.randint(1, 9)) for _ in range(rng.randint(2, 9))]
            for command, batch in (("TS.MADD", writes), ("TS.ADDBULK", sorted(dict(writes).items()))):
                single = self._levels("TS.ADD", option, earlier, batch)
                assert self._levels(command, option, earlier, batch) == single, (
                    command, option, earlier, batch)


class TestRetractedBucketKeepsDirectWrites(ValkeyTimeSeriesTestCaseBase):
    """A back-fill that leaves a bucket nothing to count takes the rule's own sample out of the
    destination, and no other sample that a client wrote into the bucket's span.

    A counter bucket is NaN until a sample before it gives it a baseline, and the level below does
    not count NaN. Single writes can pass through such a state where a batch does not, or the
    reverse, so a direct write lost to it was also lost on only one of the two paths.
    """

    COUNTERS = ("rate", "increase", "irate")
    # (rules, earlier writes as (level, timestamp, value), batch, last level)
    MADD_CASES = {
        # 101 gives chain:1 a NaN bucket 100, alone in chain:2's bucket [100, 150) until 140.
        "below_a_counter": (
            [("increase", 10), ("last", 50)], [(2, 109, 1), (1, 190, 1)],
            [(258, 1), (101, 1), (140, 1)], [[100, 0], [109, 1]]),
        # The bucket that is retracted is chain:2's, and the direct write is one level further on.
        "two_levels_below_a_counter": (
            [("irate", 30), ("irate", 40), ("last", 30)], [(3, 32, 1), (0, 66, 1)],
            [(397, 1), (110, 1), (205, 1), (46, 1)], [[32, 1]]),
    }
    SORTED_CASES = {
        # The batch was the one to lose the direct write here.
        "batch_recalculates_once": (
            [("irate", 20), ("last", 20), ("last", 30)],
            [(0, 2, 1), (0, 171, 1), (0, 137, 1), (3, 152, 1)], [(42, 8), (241, 1)], [[152, 1]]),
    }
    CASES = [
        *(pytest.param("TS.MADD", *case, id=f"madd-{name}")
          for name, case in (MADD_CASES | SORTED_CASES).items()),
        *(pytest.param("TS.ADDBULK", *case, id=f"addbulk-{name}")
          for name, case in SORTED_CASES.items()),
    ]

    def _levels(self, command, rules, earlier, writes):
        options = [("DUPLICATE_POLICY", "LAST")] * len(rules)
        levels = _chain_levels(self.client, command, options, earlier, writes, rules)
        # NaN equals nothing, itself included.
        return [[[t, None if math.isnan(v) else v] for t, v in level] for level in levels]

    @pytest.mark.parametrize("command, rules, earlier, writes, last_level", CASES)
    def test_batch_and_single_writes_keep_it(self, command, rules, earlier, writes, last_level):
        single = self._levels("TS.ADD", rules, earlier, writes)
        batched = self._levels(command, rules, earlier, writes)
        assert single[-1] == last_level
        assert batched == single

    def test_random_batches_equal_single_writes(self):
        """No direct write lands on a bucket start, which the rule publishes to as well: whether
        a back-fill finds the one or the other there can depend on the batching."""
        rng = random.Random(20261220)
        for case in range(1500):
            depth = rng.choice((2, 2, 3))
            rules = [(rng.choice((*self.COUNTERS, "last", "sum")), rng.choice((10, 20, 30, 40, 50)))
                     for _ in range(depth)]
            earlier = [(0, rng.randrange(200), rng.randint(0, 9)) for _ in range(rng.randint(0, 4))]
            earlier += [(rng.randint(1, depth), 10 * rng.randrange(20) + rng.randint(1, 9),
                         rng.randint(0, 9)) for _ in range(rng.randint(1, 4))]
            rng.shuffle(earlier)
            writes = [(rng.randrange(400), rng.randint(0, 9)) for _ in range(rng.randint(2, 6))]
            command, batch = (("TS.MADD", writes) if case % 2
                              else ("TS.ADDBULK", sorted(dict(writes).items())))
            single = self._levels("TS.ADD", rules, earlier, batch)
            assert self._levels(command, rules, earlier, batch) == single, (
                command, rules, earlier, batch)

    def test_nan_back_fill_into_an_empty_bucket(self):
        """One rule, and no published bucket to retract: as on the reference."""
        c = self.client
        c.execute_command("TS.CREATE", "src")
        c.execute_command("TS.CREATE", "dst")
        c.execute_command("TS.CREATERULE", "src", "dst", "AGGREGATION", "sum", 100)
        c.execute_command("TS.ADD", "src", 500, 1)
        c.execute_command("TS.ADD", "dst", 150, 9)
        c.execute_command("TS.ADD", "src", 120, "nan")
        assert c.execute_command("TS.RANGE", "dst", "-", "+") == [[150, b"9"]]

    def test_retracting_the_newest_bucket_reopens_the_one_before(self):
        """15 leaves src's bucket 10 only a NaN inside the retention window, so mid loses its
        newest sample and dst's bucket 0, closed by it, is open again. The direct writes to dst
        beside and after bucket 0 stay, and the next bucket of mid closes it once more."""
        c = self.client
        c.execute_command("TS.CREATE", "src", "RETENTION", 15)
        for key in ("mid", "dst"):
            c.execute_command("TS.CREATE", key)
        c.execute_command("TS.CREATERULE", "src", "mid", "AGGREGATION", "sum", 10)
        c.execute_command("TS.CREATERULE", "mid", "dst", "AGGREGATION", "sum", 10)
        for ts, value in ((0, 5), (10, 7), (28, 8)):
            c.execute_command("TS.ADD", "src", ts, value)
        c.execute_command("TS.ADD", "dst", 4, 1)
        c.execute_command("TS.ADD", "dst", 50, 2)
        assert c.execute_command("TS.RANGE", "dst", "-", "+") == [[0, b"5"], [4, b"1"], [50, b"2"]]

        c.execute_command("TS.ADD", "src", 15, "nan")
        assert c.execute_command("TS.RANGE", "mid", "-", "+") == [[0, b"5"]]
        assert c.execute_command("TS.RANGE", "dst", "-", "+") == [[4, b"1"], [50, b"2"]]

        c.execute_command("TS.ADD", "src", 40, 1)
        assert c.execute_command("TS.RANGE", "mid", "-", "+") == [[0, b"5"], [20, b"8"]]
        assert c.execute_command("TS.RANGE", "dst", "-", "+") == [[0, b"5"], [4, b"1"], [50, b"2"]]
