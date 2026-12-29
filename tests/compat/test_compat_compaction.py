"""Tier A compaction deep-dive (test plan §6, "Compaction deep-dive scenarios").

The plan calls compaction the highest historical-divergence area and gives it its
own module. Scenarios here are the ones it enumerates:

  - bucket finalization timing (when does a sample land downstream)
  - out-of-order writes into an already-finalized bucket
  - TS.DEL on source ranges covered by a finalized bucket
  - retention expiring source data under an active rule
  - TWA streaming boundaries and NaNs — test_compat_twa_compaction.py
  - restart persistence of partial-bucket state (DEBUG RELOAD on both engines
    mid-bucket, compare downstream after the next write)

Every command issued through the `diff` fixture is sent to both engines and its
reply diffed automatically. Downstream state is probed with TS.RANGE/TS.INFO
after each mutation — the plan's L2 (semantics) layer, which is what actually
catches compaction divergence: a wrong bucket is a wrong TS.RANGE on the
destination, not a wrong TS.ADD reply.

Written clean-room from public RedisTimeSeries documentation and black-box
observation of the reference server. Do NOT consult RedisTimeSeries source or
test code (see tests/compat/README.md).
"""

import math
import sys

import pytest
from valkey.exceptions import ResponseError

from compat_helpers import AGGREGATORS, mk_series

BUCKET = 1000

_FOLDS_UNPUBLISHED = (
    "DIV-0069: on a rule with no open bucket, the reference never publishes the bucket of "
    "pre-rule samples a back-fill or TS.DEL makes the newest; it folds it into the next one or "
    "drops it"
)


def _rule(diff, src, dst, aggregator="sum", bucket=BUCKET, *extra):
    """Source + destination + rule, with all engine defaults pinned."""
    mk_series(diff, src)
    mk_series(diff, dst)
    diff("TS.CREATERULE", src, dst, "AGGREGATION", aggregator, bucket, *extra)


def _probe(diff, src, dst):
    """The state that must agree after any compaction-affecting mutation."""
    diff("TS.RANGE", src, "-", "+")
    diff("TS.RANGE", dst, "-", "+")
    diff("TS.INFO", src)
    diff("TS.INFO", dst)


class TestBucketFinalization:
    """When does a source sample become a downstream sample?"""

    def test_bucket_lands_downstream_only_once_closed(self, diff):
        _rule(diff, "c:fin:src", "c:fin:dst")
        # Bucket [0,1000) stays open: nothing downstream yet.
        diff("TS.ADD", "c:fin:src", 0, 1.0)
        diff("TS.RANGE", "c:fin:dst", "-", "+")
        diff("TS.ADD", "c:fin:src", 500, 2.0)
        diff("TS.RANGE", "c:fin:dst", "-", "+")
        # A write past the boundary closes it.
        diff("TS.ADD", "c:fin:src", 1000, 4.0)
        _probe(diff, "c:fin:src", "c:fin:dst")
        # ... and the new bucket is now the open one.
        diff("TS.ADD", "c:fin:src", 1500, 8.0)
        diff("TS.RANGE", "c:fin:dst", "-", "+")
        diff("TS.ADD", "c:fin:src", 2000, 16.0)
        _probe(diff, "c:fin:src", "c:fin:dst")

    def test_sample_exactly_on_boundary_closes_previous_bucket(self, diff):
        _rule(diff, "c:bnd:src", "c:bnd:dst")
        diff("TS.ADD", "c:bnd:src", 999, 1.0)
        diff("TS.RANGE", "c:bnd:dst", "-", "+")
        diff("TS.ADD", "c:bnd:src", 1000, 2.0)  # boundary: closes [0,1000)
        _probe(diff, "c:bnd:src", "c:bnd:dst")

    def test_skipping_buckets_does_not_emit_empty_ones(self, diff):
        """A gap in the source must not fabricate downstream buckets."""
        _rule(diff, "c:skip:src", "c:skip:dst")
        diff("TS.ADD", "c:skip:src", 0, 1.0)
        diff("TS.ADD", "c:skip:src", 5000, 2.0)  # jumps over [1000,5000)
        _probe(diff, "c:skip:src", "c:skip:dst")

    def test_latest_exposes_the_open_bucket(self, diff):
        _rule(diff, "c:open:src", "c:open:dst")
        diff("TS.ADD", "c:open:src", 0, 1.0)
        diff("TS.ADD", "c:open:src", 500, 2.0)
        diff("TS.RANGE", "c:open:dst", "-", "+")
        diff("TS.RANGE", "c:open:dst", "-", "+", "LATEST")
        diff("TS.GET", "c:open:dst")
        diff("TS.GET", "c:open:dst", "LATEST")

    def test_latest_open_bucket_under_a_bounded_range(self, diff):
        """LATEST must hide the open bucket unless the query reaches past the last
        *stored* sample — and single-key and multi-key must agree on that.

        With no bucket closed yet the destination has no stored samples, so a query
        ending at the open bucket's own start reaches nothing: both engines report
        empty. TS.MRANGE used to re-derive this rule locally and checked only that the
        bucket's timestamp fell in range, so it reported a bucket TS.RANGE omitted —
        the engine contradicting itself. Found by the Tier C fuzzer.
        """
        _rule(diff, "c:lob:src", "c:lob:dst", "avg", 500)
        diff("TS.ALTER", "c:lob:dst", "LABELS", "grp", "lob")
        diff("TS.ADD", "c:lob:src", 0, 0)  # opens [0,500); nothing closed

        # Bounded ranges, single-key and multi-key, must agree with each other.
        for end in (0, 1, 250, 499, 500, 1000):
            diff("TS.RANGE", "c:lob:dst", 0, end, "LATEST")
            diff("TS.REVRANGE", "c:lob:dst", 0, end, "LATEST")
            diff("TS.MRANGE", 0, end, "LATEST", "FILTER", "grp=lob")
            diff("TS.MREVRANGE", 0, end, "LATEST", "FILTER", "grp=lob")
        diff("TS.RANGE", "c:lob:dst", "-", "+", "LATEST")
        diff("TS.MRANGE", "-", "+", "LATEST", "FILTER", "grp=lob")

        # Once a bucket closes, the stored sample is visible and LATEST adds the new
        # open one on top — the same on both paths.
        diff("TS.ADD", "c:lob:src", 500, 0)
        for end in (0, 499, 500, 999, 1000):
            diff("TS.RANGE", "c:lob:dst", 0, end, "LATEST")
            diff("TS.MRANGE", 0, end, "LATEST", "FILTER", "grp=lob")

    @pytest.mark.parametrize("agg", AGGREGATORS)
    def test_each_aggregator_finalizes_the_same_bucket(self, diff, agg):
        _rule(diff, f"c:agg:src:{agg}", f"c:agg:dst:{agg}", agg)
        for ts, value in [(0, 1.0), (250, 2.0), (750, 4.0), (1000, 8.0), (2000, 16.0)]:
            diff("TS.ADD", f"c:agg:src:{agg}", ts, value)
        _probe(diff, f"c:agg:src:{agg}", f"c:agg:dst:{agg}")


class TestOutOfOrderWrites:
    def test_write_into_finalized_bucket(self, diff):
        """The headline case: does a late sample rewrite a closed bucket?"""
        _rule(diff, "c:ooo:src", "c:ooo:dst")
        diff("TS.ADD", "c:ooo:src", 0, 1.0)
        diff("TS.ADD", "c:ooo:src", 1000, 2.0)   # closes [0,1000) as sum=1
        diff("TS.RANGE", "c:ooo:dst", "-", "+")
        diff("TS.ADD", "c:ooo:src", 500, 99.0)   # late arrival into [0,1000)
        _probe(diff, "c:ooo:src", "c:ooo:dst")

    def test_recalculated_bucket_ignores_the_destinations_ignore(self, diff):
        """A back-fill that changes the destination's newest bucket rewrites it, whatever the
        destination's IGNORE thresholds: they filter writes, and a recalculation corrects one
        already made. Recomputing bucket 2000 from 100 to 103 sits within `IGNORE 1 10` of it."""
        diff("TS.CREATE", "c:ign:src")
        diff("TS.CREATE", "c:ign:dst", "DUPLICATE_POLICY", "LAST", "IGNORE", 1, 10)
        diff("TS.CREATERULE", "c:ign:src", "c:ign:dst", "AGGREGATION", "sum", 1000)
        for ts, value in ((0, 5), (1000, 7), (2000, 100), (3000, 1), (2500, 3)):
            # Replies differ when the destination ignores a bucket: RTS answers the source's
            # TS.ADD with the destination's last timestamp. Only the stored result is compared.
            diff.both("TS.ADD", "c:ign:src", ts, value)
        diff("TS.RANGE", "c:ign:dst", "-", "+")

    def test_bucket_recomputed_after_a_delete_ignores_the_destinations_ignore(self, diff):
        """A TS.DEL inside a published bucket recomputes it, and the rewrite is not a new write
        either: bucket 1000 goes from 25 back to 20, within `IGNORE 1000 1` of bucket 0 (20), and
        must not vanish from the destination."""
        diff("TS.CREATE", "c:igd:src")
        diff("TS.CREATE", "c:igd:dst", "DUPLICATE_POLICY", "LAST", "IGNORE", 1000, 1)
        diff("TS.CREATERULE", "c:igd:src", "c:igd:dst", "AGGREGATION", "sum", 1000)
        for ts, value in ((0, 20), (1000, 20), (1500, 5), (2000, 1)):
            diff.both("TS.ADD", "c:igd:src", ts, value)
        diff("TS.RANGE", "c:igd:dst", "-", "+")
        diff("TS.DEL", "c:igd:src", 1500, 1500)
        diff("TS.RANGE", "c:igd:dst", "-", "+")

    def test_reply_when_the_destination_ignores_the_closing_bucket(self, diff):
        """DIV-0070: a write that closes a bucket the destination's IGNORE drops replies with
        its own timestamp here, and with the destination's last timestamp on the reference.
        The stored data agrees."""
        diff("TS.CREATE", "c:igr:src")
        diff("TS.CREATE", "c:igr:dst", "DUPLICATE_POLICY", "LAST", "IGNORE", 1000, 10)
        diff("TS.CREATERULE", "c:igr:src", "c:igr:dst", "AGGREGATION", "sum", 1000)
        diff("TS.ADD", "c:igr:src", 0, 5)
        diff("TS.ADD", "c:igr:src", 1000, 7)
        assert diff.reference.execute_command("TS.ADD", "c:igr:src", 2000, 1) == 0
        assert diff.subject.execute_command("TS.ADD", "c:igr:src", 2000, 1) == 2000
        diff("TS.RANGE", "c:igr:src", "-", "+")
        diff("TS.RANGE", "c:igr:dst", "-", "+")

    def test_closing_bucket_honours_the_destinations_ignore(self, diff):
        """A bucket that closes is a new write to the destination, so the destination's IGNORE
        applies to it as to any other: bucket 1000 (7) lands within `IGNORE 1000 10` of bucket
        0 (5) and is dropped, on both engines."""
        diff("TS.CREATE", "c:ignc:src")
        diff("TS.CREATE", "c:ignc:dst", "DUPLICATE_POLICY", "LAST", "IGNORE", 1000, 10)
        diff("TS.CREATERULE", "c:ignc:src", "c:ignc:dst", "AGGREGATION", "sum", 1000)
        for ts, value in ((0, 5), (1000, 7), (2000, 1), (3000, 1)):
            # Replies differ when the destination ignores a bucket: RTS answers the source's
            # TS.ADD with the destination's last timestamp. Only the stored result is compared.
            diff.both("TS.ADD", "c:ignc:src", ts, value)
        diff("TS.RANGE", "c:ignc:dst", "-", "+")

    @pytest.mark.parametrize("value", [0, 2, 100])
    @pytest.mark.parametrize("write", ["TS.ADD", "TS.MADD"])
    def test_backfill_republishes_a_bucket_the_destinations_ignore_dropped(
        self, diff, write, value
    ):
        """Bucket 1000 (7) closes within `IGNORE 1000 10` of bucket 0 (5) and is dropped. A
        back-fill into it recalculates it, and the recalculation is written whatever the
        thresholds, even when it leaves the aggregate unchanged (`value` 0) or within them (2):
        the reference publishes the bucket in all three cases."""
        diff("TS.CREATE", "c:igb:src")
        diff("TS.CREATE", "c:igb:dst", "DUPLICATE_POLICY", "LAST", "IGNORE", 1000, 10)
        diff("TS.CREATERULE", "c:igb:src", "c:igb:dst", "AGGREGATION", "sum", 1000)
        for ts, v in ((0, 5), (1000, 7), (2000, 1), (3000, 1)):
            # Replies differ when the destination ignores a bucket (DIV-0070).
            diff.both("TS.ADD", "c:igb:src", ts, v)
        diff("TS.RANGE", "c:igb:dst", "-", "+")
        if write == "TS.ADD":
            diff("TS.ADD", "c:igb:src", 1500, value)
        else:
            diff("TS.MADD", "c:igb:src", 1500, value, "c:igb:src", 1600, 0)
        diff("TS.RANGE", "c:igb:dst", "-", "+")

    @pytest.mark.parametrize("write", ["TS.ADD", "TS.MADD"])
    @pytest.mark.parametrize("ignore, earlier, writes, rollup", [
        # A back-fill writes bucket 0 before bucket 10 closes.
        ((1000, 0), [], [(12, 1), (5, 1), (20, 9)], [0]),
        # A back-fill into the open bucket, which then closes.
        ((1000, 3), [(0, 1), (12, 1)], [(11, 1), (20, 1)], [0]),
        # A repeat of a timestamp whose bucket has closed since.
        ((1000, 3), [], [(0, 1), (10, 9), (0, 9), (20, 1)], [0]),
        # Bucket 10 is dropped, and so bucket 20 is not.
        ((15, 3), [(16, 1)], [(7, 2), (27, 1), (60, 2)], [0, 20]),
    ])
    def test_batch_meets_the_destinations_ignore_in_argument_order(
        self, diff, write, ignore, earlier, writes, rollup
    ):
        """TS.MADD keeps the buckets its items would keep one TS.ADD at a time."""
        diff("TS.CREATE", "c:igm:src", "DUPLICATE_POLICY", "LAST")
        diff("TS.CREATE", "c:igm:dst", "DUPLICATE_POLICY", "LAST", "IGNORE", *ignore)
        diff("TS.CREATERULE", "c:igm:src", "c:igm:dst", "AGGREGATION", "sum", 10)
        # Replies differ when the destination ignores a bucket (DIV-0070).
        for ts, value in earlier:
            diff.both("TS.ADD", "c:igm:src", ts, value)
        if write == "TS.ADD":
            for ts, value in writes:
                diff.both("TS.ADD", "c:igm:src", ts, value)
        else:
            diff.both("TS.MADD", *(arg for item in writes for arg in ("c:igm:src", *item)))
        stored = diff("TS.RANGE", "c:igm:dst", "-", "+")
        assert [int(ts) for ts, _ in stored] == rollup

    def test_write_into_bucket_two_back(self, diff):
        _rule(diff, "c:ooo2:src", "c:ooo2:dst")
        for ts, value in [(0, 1.0), (1000, 2.0), (2000, 4.0)]:
            diff("TS.ADD", "c:ooo2:src", ts, value)
        diff("TS.RANGE", "c:ooo2:dst", "-", "+")
        diff("TS.ADD", "c:ooo2:src", 100, 99.0)
        _probe(diff, "c:ooo2:src", "c:ooo2:dst")

    def test_out_of_order_within_the_open_bucket(self, diff):
        _rule(diff, "c:ooo3:src", "c:ooo3:dst")
        diff("TS.ADD", "c:ooo3:src", 750, 1.0)
        diff("TS.ADD", "c:ooo3:src", 250, 2.0)  # still open, still in order-free
        diff("TS.ADD", "c:ooo3:src", 1000, 4.0)  # closes it
        _probe(diff, "c:ooo3:src", "c:ooo3:dst")

    def test_duplicate_timestamp_in_finalized_bucket(self, diff):
        """Regression guard: recalculating a bucket must include ts=0 samples.

        The recalculation filter used to drop timestamp 0, so overwriting a lone
        ts=0 sample (DUPLICATE_POLICY LAST) deleted the downstream bucket instead
        of updating it (subject=[] vs reference=[[0, 50.0]]).
        """
        _rule(diff, "c:dup:src", "c:dup:dst")
        diff("TS.ALTER", "c:dup:src", "DUPLICATE_POLICY", "LAST")
        diff("TS.ADD", "c:dup:src", 0, 1.0)
        diff("TS.ADD", "c:dup:src", 1000, 2.0)
        diff("TS.RANGE", "c:dup:dst", "-", "+")
        diff("TS.ADD", "c:dup:src", 0, 50.0)  # overwrite inside a closed bucket
        _probe(diff, "c:dup:src", "c:dup:dst")


class TestDeleteInteraction:
    def test_del_range_covered_by_finalized_bucket(self, diff):
        _rule(diff, "c:del:src", "c:del:dst")
        for ts, value in [(0, 1.0), (500, 2.0), (1000, 4.0), (2000, 8.0)]:
            diff("TS.ADD", "c:del:src", ts, value)
        diff("TS.RANGE", "c:del:dst", "-", "+")
        diff("TS.DEL", "c:del:src", 0, 999)  # exactly one finalized bucket
        _probe(diff, "c:del:src", "c:del:dst")

    def test_del_partial_bucket(self, diff):
        _rule(diff, "c:delp:src", "c:delp:dst")
        for ts, value in [(0, 1.0), (500, 2.0), (1000, 4.0), (2000, 8.0)]:
            diff("TS.ADD", "c:delp:src", ts, value)
        diff("TS.DEL", "c:delp:src", 0, 250)  # removes one of two samples
        _probe(diff, "c:delp:src", "c:delp:dst")

    def test_del_across_several_buckets(self, diff):
        _rule(diff, "c:dela:src", "c:dela:dst")
        for ts in range(0, 5000, 250):
            diff("TS.ADD", "c:dela:src", ts, ts / 1000.0)
        diff("TS.RANGE", "c:dela:dst", "-", "+")
        diff("TS.DEL", "c:dela:src", 500, 3500)
        _probe(diff, "c:dela:src", "c:dela:dst")

    def test_del_on_the_open_bucket(self, diff):
        _rule(diff, "c:delo:src", "c:delo:dst")
        diff("TS.ADD", "c:delo:src", 0, 1.0)
        diff("TS.ADD", "c:delo:src", 1000, 2.0)
        diff("TS.ADD", "c:delo:src", 1500, 4.0)  # open bucket [1000,2000)
        diff("TS.DEL", "c:delo:src", 1500, 1500)
        diff("TS.ADD", "c:delo:src", 2000, 8.0)  # closes it
        _probe(diff, "c:delo:src", "c:delo:dst")

    def test_del_directly_on_the_destination(self, diff):
        _rule(diff, "c:deld:src", "c:deld:dst")
        for ts, value in [(0, 1.0), (1000, 2.0), (2000, 4.0)]:
            diff("TS.ADD", "c:deld:src", ts, value)
        diff("TS.RANGE", "c:deld:dst", "-", "+")
        diff("TS.DEL", "c:deld:dst", 0, 0)
        _probe(diff, "c:deld:src", "c:deld:dst")

    @pytest.mark.parametrize(
        "bounds",
        [(9, 11), (8, 8), (5, 20), (0, 0), (1, 2), (0, 20), ("-", "+"), ("-", 11)],
    )
    def test_del_reaching_an_expired_bucket_is_refused(self, diff, bounds):
        """The bucket holding fromTimestamp starts below the retention floor (5), so the source
        cannot recompute it: both engines refuse, whether or not a sample matches."""
        _rule(diff, "c:delx:src", "c:delx:dst", "avg", 10)
        diff("TS.ALTER", "c:delx:src", "RETENTION", 10)
        for ts, value in [(0, 1.0), (5, 2.0), (8, 3.0), (11, 4.0), (15, 5.0)]:
            diff("TS.ADD", "c:delx:src", ts, value)
        with pytest.raises(ResponseError, match="beyond the series retention period"):
            diff("TS.DEL", "c:delx:src", *bounds)
        _probe(diff, "c:delx:src", "c:delx:dst")

    @pytest.mark.parametrize("bounds", [(10, 11), (11, 11), (15, 15), (100, 200)])
    def test_del_from_a_retained_bucket_keeps_expired_history(self, diff, bounds):
        _rule(diff, "c:dell:src", "c:dell:dst", "avg", 10)
        diff("TS.ALTER", "c:dell:src", "RETENTION", 10)
        for ts, value in [(0, 1.0), (5, 2.0), (8, 3.0), (11, 4.0), (15, 5.0)]:
            diff("TS.ADD", "c:dell:src", ts, value)
        diff("TS.DEL", "c:dell:src", *bounds)
        diff("TS.RANGE", "c:dell:dst", "-", "+")

    def test_del_before_an_unexpired_series_is_refused(self, diff):
        """Nothing expired here, but `-` is timestamp 0, whose bucket is below the floor (37)."""
        _rule(diff, "c:delu:src", "c:delu:dst", "avg", 10)
        diff("TS.ALTER", "c:delu:src", "RETENTION", 20)
        for ts, value in [(40, 1.0), (50, 2.0), (57, 3.0)]:
            diff("TS.ADD", "c:delu:src", ts, value)
        with pytest.raises(ResponseError, match="beyond the series retention period"):
            diff("TS.DEL", "c:delu:src", "-", "+")
        diff("TS.DEL", "c:delu:src", 40, 45)
        _probe(diff, "c:delu:src", "c:delu:dst")

    @pytest.mark.parametrize("align, refused, accepted", [(0, 39, 40), (5, 44, 45)])
    def test_del_refusal_follows_the_rule_grid(self, diff, align, refused, accepted):
        _rule(diff, "c:delg:src", "c:delg:dst", "avg", 10, align)
        diff("TS.ALTER", "c:delg:src", "RETENTION", 20)
        for ts in range(0, 60, 3):
            diff("TS.ADD", "c:delg:src", ts, ts)
        with pytest.raises(ResponseError, match="beyond the series retention period"):
            diff("TS.DEL", "c:delg:src", refused, 48)
        diff("TS.DEL", "c:delg:src", accepted, 48)
        _probe(diff, "c:delg:src", "c:delg:dst")


class TestRetentionInteraction:
    """Retention applied eagerly on add, matching RTS.

    TS.INFO's `totalSamples`/`firstTimestamp` reflect the retained window (not
    the physically-buffered samples) because a write now trims the series
    synchronously, as RedisTimeSeries does — see TimeSeries::add / trim.
    """

    def test_retention_trims_source_under_an_active_rule(self, diff):
        mk_series(diff, "c:ret:src")
        mk_series(diff, "c:ret:dst")
        diff("TS.ALTER", "c:ret:src", "RETENTION", 2000)
        diff("TS.CREATERULE", "c:ret:src", "c:ret:dst", "AGGREGATION", "sum", BUCKET)
        # Each write advances the retention window; downstream must keep the
        # buckets it already finalized even as their source samples age out.
        for ts, value in [(0, 1.0), (1000, 2.0), (2000, 4.0), (3000, 8.0), (5000, 16.0)]:
            diff("TS.ADD", "c:ret:src", ts, value)
        _probe(diff, "c:ret:src", "c:ret:dst")

    @pytest.mark.parametrize("aggregator", ["sum", "avg", "count", "last"])
    def test_rejected_duplicate_after_a_close_recalculates_nothing(self, diff, aggregator):
        """A BLOCK duplicate in TS.MADD is rejected and stores nothing, so it must not count as a
        back-fill. `2500` closes bucket 1000 and lifts the retention floor to 1500; replaying the
        rejected `1800` as a back-fill recalculated the bucket under that floor and dropped
        `1100` from it."""
        _rule(diff, "c:rejdup:src", "c:rejdup:dst", aggregator)
        diff("TS.ALTER", "c:rejdup:src", "RETENTION", 1000)
        diff("TS.MADD", "c:rejdup:src", 1100, 1, "c:rejdup:src", 1800, 2,
             "c:rejdup:src", 2500, 4, "c:rejdup:src", 1800, 8)
        _probe(diff, "c:rejdup:src", "c:rejdup:dst")

    def test_retention_on_the_destination(self, diff):
        mk_series(diff, "c:retd:src")
        mk_series(diff, "c:retd:dst")
        diff("TS.ALTER", "c:retd:dst", "RETENTION", 2000)
        diff("TS.CREATERULE", "c:retd:src", "c:retd:dst", "AGGREGATION", "sum", BUCKET)
        for ts in range(0, 6000, 500):
            diff("TS.ADD", "c:retd:src", ts, 1.0)
        _probe(diff, "c:retd:src", "c:retd:dst")


class TestRuleLifecycle:
    def test_createrule_on_a_source_that_already_has_data(self, diff):
        """Pre-existing samples are not back-filled downstream."""
        mk_series(diff, "c:pre:src")
        mk_series(diff, "c:pre:dst")
        for ts, value in [(0, 1.0), (500, 2.0), (1000, 4.0)]:
            diff("TS.ADD", "c:pre:src", ts, value)
        diff("TS.CREATERULE", "c:pre:src", "c:pre:dst", "AGGREGATION", "sum", BUCKET)
        diff("TS.RANGE", "c:pre:dst", "-", "+")
        diff("TS.ADD", "c:pre:src", 2000, 8.0)
        _probe(diff, "c:pre:src", "c:pre:dst")

    @pytest.mark.parametrize(
        "write",
        [
            pytest.param("TS.ADD", marks=pytest.mark.xfail(strict=True, reason=_FOLDS_UNPUBLISHED)),
            pytest.param("TS.MADD", marks=pytest.mark.xfail(strict=True, reason=_FOLDS_UNPUBLISHED)),
        ],
    )
    def test_backfill_as_first_write_after_createrule(self, diff, write):
        """A rule created on a source that already holds samples, whose first write is a
        back-fill into the bucket holding the source's last sample: does the bucket open from
        that one write, or from what the source holds? Decides the batch-of-one unification."""
        diff("TS.CREATE", "c:cbf:src")
        for ts, value in ((0, 1.0), (1200, 2.0), (1500, 4.0)):
            diff("TS.ADD", "c:cbf:src", ts, value)
        diff("TS.CREATE", "c:cbf:dst")
        diff("TS.CREATERULE", "c:cbf:src", "c:cbf:dst", "AGGREGATION", "sum", 1000)
        diff(write, "c:cbf:src", 1300, 8.0)      # back-fill; the rule has no open bucket yet
        diff("TS.GET", "c:cbf:dst", "LATEST")
        diff("TS.ADD", "c:cbf:src", 2000, 16.0)  # closes bucket 1000
        diff("TS.RANGE", "c:cbf:dst", "-", "+")

    @pytest.mark.parametrize(
        "write",
        ["TS.ADD", "TS.MADD"],
    )
    def test_backfill_behind_the_open_bucket_as_first_write(self, diff, write):
        """Same, but the first write back-fills a bucket *older* than the one holding the
        source's last sample."""
        diff("TS.CREATE", "c:cbo:src")
        for ts, value in ((0, 1.0), (1200, 2.0), (1500, 4.0)):
            diff("TS.ADD", "c:cbo:src", ts, value)
        diff("TS.CREATE", "c:cbo:dst")
        diff("TS.CREATERULE", "c:cbo:src", "c:cbo:dst", "AGGREGATION", "sum", 1000)
        diff(write, "c:cbo:src", 300, 8.0)
        diff("TS.GET", "c:cbo:dst", "LATEST")
        diff("TS.ADD", "c:cbo:src", 2000, 16.0)
        diff("TS.RANGE", "c:cbo:dst", "-", "+")

    @pytest.mark.parametrize("write", ["TS.ADD", "TS.MADD"])
    def test_backfill_behind_the_open_bucket_is_published_at_once(self, diff, write):
        """Right after the back-fill, a non-`LATEST` read of the destination: with no open
        bucket, a back-fill into a bucket older than the one holding the source's last sample is
        a closed bucket, published at once (it used to be held as the rule's open bucket)."""
        diff("TS.CREATE", "c:cbp:src")
        for ts, value in ((0, 1.0), (1200, 2.0), (1500, 4.0)):
            diff("TS.ADD", "c:cbp:src", ts, value)
        diff("TS.CREATE", "c:cbp:dst")
        diff("TS.CREATERULE", "c:cbp:src", "c:cbp:dst", "AGGREGATION", "sum", 1000)
        diff(write, "c:cbp:src", 300, 8.0)
        diff("TS.RANGE", "c:cbp:dst", "-", "+")

    @pytest.mark.parametrize("write", ["TS.ADD", "TS.MADD"])
    @pytest.mark.xfail(strict=True, reason=_FOLDS_UNPUBLISHED)
    def test_backfill_behind_the_open_bucket_then_tail_delete(self, diff, write):
        """The same back-fill, then a `TS.DEL` of the source's last sample before any forward
        close. Bucket 0 is already published on both engines, so the delete cannot discard it
        (ours used to, while bucket 0 was held open). What still differs is bucket 1000, which
        the delete re-opens over samples written before the rule: the forward close publishes it
        here, while the reference never does and folds its `1200` sample into bucket 2000
        (`LATEST` reads 18 there), as in `test_backfill_as_first_write_after_createrule`."""
        diff("TS.CREATE", "c:cbd:src")
        for ts, value in ((0, 1.0), (1200, 2.0), (1500, 4.0)):
            diff("TS.ADD", "c:cbd:src", ts, value)
        diff("TS.CREATE", "c:cbd:dst")
        diff("TS.CREATERULE", "c:cbd:src", "c:cbd:dst", "AGGREGATION", "sum", 1000)
        diff(write, "c:cbd:src", 300, 8.0)
        diff("TS.DEL", "c:cbd:src", 1500, 1500)
        diff("TS.ADD", "c:cbd:src", 2000, 16.0)   # closes bucket 1000
        diff("TS.RANGE", "c:cbd:dst", "-", "+")

    @pytest.mark.xfail(strict=True, reason=_FOLDS_UNPUBLISHED)
    def test_tail_delete_reopening_a_back_filled_bucket(self, diff):
        """DIV-0069, the dropping half: back-fills publish buckets 0 and 4000 at once, a TS.DEL of
        the source's last sample makes 4000 the newest bucket again (so it is retracted and
        re-opened), and the next append closes it. We publish it again; the reference drops it."""
        diff("TS.CREATE", "c:ctd:src")
        for ts in (0, 5000):
            diff("TS.ADD", "c:ctd:src", ts, 1)
        diff("TS.CREATE", "c:ctd:dst")
        diff("TS.CREATERULE", "c:ctd:src", "c:ctd:dst", "AGGREGATION", "sum", 1000)
        diff("TS.ADD", "c:ctd:src", 100, 2)
        diff("TS.ADD", "c:ctd:src", 4500, 3)
        diff("TS.RANGE", "c:ctd:dst", "-", "+")
        diff("TS.DEL", "c:ctd:src", 5000, 5000)
        diff("TS.ADD", "c:ctd:src", 6000, 1)
        diff("TS.RANGE", "c:ctd:dst", "-", "+")

    def test_deleterule_stops_compaction_and_keeps_data(self, diff):
        _rule(diff, "c:drule:src", "c:drule:dst")
        for ts, value in [(0, 1.0), (1000, 2.0), (2000, 4.0)]:
            diff("TS.ADD", "c:drule:src", ts, value)
        diff("TS.RANGE", "c:drule:dst", "-", "+")
        diff("TS.DELETERULE", "c:drule:src", "c:drule:dst")
        diff("TS.INFO", "c:drule:src")
        diff("TS.ADD", "c:drule:src", 3000, 8.0)
        diff("TS.ADD", "c:drule:src", 4000, 16.0)
        _probe(diff, "c:drule:src", "c:drule:dst")

    def test_deleting_the_source_key(self, diff):
        _rule(diff, "c:dsrc:src", "c:dsrc:dst")
        for ts, value in [(0, 1.0), (1000, 2.0)]:
            diff("TS.ADD", "c:dsrc:src", ts, value)
        diff("DEL", "c:dsrc:src")
        diff("TS.RANGE", "c:dsrc:dst", "-", "+")
        diff("TS.INFO", "c:dsrc:dst")

    def test_deleting_the_destination_key(self, diff):
        _rule(diff, "c:ddst:src", "c:ddst:dst")
        diff("TS.ADD", "c:ddst:src", 0, 1.0)
        diff("DEL", "c:ddst:dst")
        diff("TS.INFO", "c:ddst:src")
        # Writes must survive a destination that vanished underneath the rule.
        diff("TS.ADD", "c:ddst:src", 1000, 2.0)
        diff("TS.ADD", "c:ddst:src", 2000, 4.0)
        diff("TS.RANGE", "c:ddst:src", "-", "+")
        diff("TS.INFO", "c:ddst:src")

    def test_deleting_the_source_frees_the_destination_for_a_new_rule(self, diff):
        _rule(diff, "c:refeed:src", "c:refeed:dst")
        mk_series(diff, "c:refeed:other")
        diff("TS.ADD", "c:refeed:src", 0, 1.0)
        diff("DEL", "c:refeed:src")
        diff("TS.CREATERULE", "c:refeed:other", "c:refeed:dst", "AGGREGATION", "max", BUCKET)
        diff("TS.INFO", "c:refeed:dst")
        for ts, value in [(0, 5.0), (1000, 7.0)]:
            diff("TS.ADD", "c:refeed:other", ts, value)
        diff("TS.RANGE", "c:refeed:dst", "-", "+")

    @pytest.mark.parametrize("original", ["live", "deleted"])
    def test_restored_copy_of_a_destination_accepts_a_rule(self, diff, original):
        """A copy of a destination restored under another key is not fed by the original's
        source, so it can take a rule of its own. DUMP payloads are engine-specific (DIV-0010),
        so each engine restores its own."""
        _rule(diff, "c:dcopy:src", "c:dcopy:dst")
        mk_series(diff, "c:dcopy:other")
        diff("TS.ADD", "c:dcopy:src", 0, 1.0)
        for client in (diff.reference, diff.subject):
            payload = client.dump("c:dcopy:dst")
            if original == "deleted":
                client.delete("c:dcopy:dst")
            client.restore("c:dcopy:copy", 0, payload)
        diff("TS.INFO", "c:dcopy:copy")
        diff("TS.CREATERULE", "c:dcopy:other", "c:dcopy:copy", "AGGREGATION", "max", BUCKET)
        diff("TS.INFO", "c:dcopy:copy")
        for ts, value in [(1000, 2.0), (2000, 4.0)]:
            diff("TS.ADD", "c:dcopy:src", ts, value)
            diff("TS.ADD", "c:dcopy:other", ts, value * 10)
        diff("TS.RANGE", "c:dcopy:copy", "-", "+")

    def test_multiple_rules_from_one_source(self, diff):
        mk_series(diff, "c:multi:src")
        mk_series(diff, "c:multi:sum")
        mk_series(diff, "c:multi:max")
        diff("TS.CREATERULE", "c:multi:src", "c:multi:sum", "AGGREGATION", "sum", BUCKET)
        diff("TS.CREATERULE", "c:multi:src", "c:multi:max", "AGGREGATION", "max", 2000)
        for ts in range(0, 5000, 250):
            diff("TS.ADD", "c:multi:src", ts, ts / 1000.0)
        diff("TS.RANGE", "c:multi:sum", "-", "+")
        diff("TS.RANGE", "c:multi:max", "-", "+")
        diff("TS.INFO", "c:multi:src")

    def test_self_rule_rejected(self, diff):
        mk_series(diff, "c:self")
        with pytest.raises(ResponseError):
            diff("TS.CREATERULE", "c:self", "c:self", "AGGREGATION", "avg", BUCKET)

    def test_rule_on_rule_is_an_accepted_input_superset(self, diff):
        """DIV-0017: we allow chaining a rule off a compaction destination.

        RTS refuses ("the source key already has a source rule"), so a
        destination is a leaf there. We accept it, which means a downstream
        series can itself compact into a third — an accepted-input superset,
        non-registrable per plan §5.2, so it is asserted per-engine here.
        """
        _rule(diff, "c:chain:a", "c:chain:b")
        mk_series(diff, "c:chain:c")
        with pytest.raises(ResponseError):
            diff.reference.execute_command(
                "TS.CREATERULE", "c:chain:b", "c:chain:c", "AGGREGATION", "avg", BUCKET
            )
        diff.subject.execute_command(
            "TS.CREATERULE", "c:chain:b", "c:chain:c", "AGGREGATION", "avg", BUCKET
        )

    def test_missing_source_or_destination(self, diff):
        mk_series(diff, "c:exists")
        with pytest.raises(ResponseError):
            diff("TS.CREATERULE", "c:nosuch", "c:exists", "AGGREGATION", "avg", BUCKET)
        with pytest.raises(ResponseError):
            diff("TS.CREATERULE", "c:exists", "c:nosuch", "AGGREGATION", "avg", BUCKET)

    def test_deleterule_nonexistent(self, diff):
        mk_series(diff, "c:norule:src")
        mk_series(diff, "c:norule:dst")
        with pytest.raises(ResponseError):
            diff("TS.DELETERULE", "c:norule:src", "c:norule:dst")


class TestRestoreKeepsRules:
    """DIV-0061: a rule survives DUMP/RESTORE of its ends under their own keys here; RTS 8.10
    drops it on both ends. Asserted per-engine: DUMP payloads are engine-specific (DIV-0010)."""

    @staticmethod
    def _restore_in_place(client, *keys):
        payloads = [client.dump(key) for key in keys]
        client.delete(*keys)
        for key, payload in zip(keys, payloads):
            client.restore(key, 0, payload)

    @staticmethod
    def _links(client, src, dst):
        def info(key):
            reply = client.execute_command("TS.INFO", key)
            return reply if isinstance(reply, dict) else dict(zip(reply[::2], reply[1::2]))

        rules = info(src)[b"rules"]
        # RESP3 replies with a map of destKey -> rule, RESP2 with [destKey, ...] entries.
        dests = list(rules) if isinstance(rules, dict) else [rule[0] for rule in rules]
        return dests, info(dst)[b"sourceKey"]

    @pytest.mark.parametrize(
        "restored",
        [("c:rst:src",), ("c:rst:dst",), ("c:rst:src", "c:rst:dst")],
        ids=["source", "destination", "both"],
    )
    def test_rule_survives_restore_under_the_same_key(self, diff, restored):
        _rule(diff, "c:rst:src", "c:rst:dst")
        diff("TS.ADD", "c:rst:src", 0, 1.0)
        for client in (diff.reference, diff.subject):
            self._restore_in_place(client, *restored)
            client.execute_command("TS.ADD", "c:rst:src", 1000, 2.0)

        assert self._links(diff.reference, "c:rst:src", "c:rst:dst") == ([], None)
        assert diff.reference.execute_command("TS.RANGE", "c:rst:dst", "-", "+") == []

        assert self._links(diff.subject, "c:rst:src", "c:rst:dst") == ([b"c:rst:dst"], b"c:rst:src")
        assert [
            (int(ts), float(value))
            for ts, value in diff.subject.execute_command("TS.RANGE", "c:rst:dst", "-", "+")
        ] == [(0, 1.0)]


class TestAlignTimestamp:
    @pytest.mark.parametrize("align", [0, 100, 500])
    def test_align_timestamp_shifts_buckets(self, diff, align):
        _rule(diff, f"c:al:src:{align}", f"c:al:dst:{align}", "sum", BUCKET, align)
        for ts in range(0, 4000, 250):
            diff("TS.ADD", f"c:al:src:{align}", ts, 1.0)
        _probe(diff, f"c:al:src:{align}", f"c:al:dst:{align}")


class TestIncrByCompaction:
    def test_incrby_feeds_the_rule(self, diff):
        _rule(diff, "c:incr:src", "c:incr:dst")
        for ts in (100, 500, 1000, 1500, 2000):
            diff("TS.INCRBY", "c:incr:src", 2, "TIMESTAMP", ts)
        _probe(diff, "c:incr:src", "c:incr:dst")


class TestReloadPartialBucket:
    """Plan §6: DEBUG RELOAD mid-bucket on both engines, compare downstream
    after the next write.

    Each engine must round-trip *itself* (our RDB is not readable by RTS and
    vice versa — DIV-0010); the diff is on the post-reload replies.
    """

    def _reload(self, diff):
        diff.reference.execute_command("DEBUG", "RELOAD")
        diff.subject.execute_command("DEBUG", "RELOAD")

    def test_reload_mid_bucket_then_close_it(self, diff):
        _rule(diff, "c:rel:src", "c:rel:dst")
        diff("TS.ADD", "c:rel:src", 0, 1.0)
        diff("TS.ADD", "c:rel:src", 500, 2.0)  # bucket [0,1000) open, sum so far 3
        self._reload(diff)
        # Partial-bucket state must survive the reload: closing the bucket after
        # restart must still produce sum=3, not sum=0 or a lost bucket.
        diff("TS.ADD", "c:rel:src", 1000, 4.0)
        _probe(diff, "c:rel:src", "c:rel:dst")

    def test_reload_preserves_rule_metadata(self, diff):
        _rule(diff, "c:relm:src", "c:relm:dst", "avg", 2000, 500)
        diff("TS.ADD", "c:relm:src", 0, 1.0)
        self._reload(diff)
        diff("TS.INFO", "c:relm:src")
        diff("TS.INFO", "c:relm:dst")

    def test_reload_between_every_bucket(self, diff):
        _rule(diff, "c:relb:src", "c:relb:dst", "max")
        for ts, value in [(0, 1.0), (500, 5.0), (1000, 2.0), (1500, 9.0), (2000, 3.0)]:
            diff("TS.ADD", "c:relb:src", ts, value)
            self._reload(diff)
        _probe(diff, "c:relb:src", "c:relb:dst")

    def test_reload_after_out_of_order_write(self, diff):
        _rule(diff, "c:relo:src", "c:relo:dst")
        diff("TS.ADD", "c:relo:src", 0, 1.0)
        diff("TS.ADD", "c:relo:src", 1000, 2.0)
        diff("TS.ADD", "c:relo:src", 500, 99.0)
        self._reload(diff)
        diff("TS.ADD", "c:relo:src", 2000, 4.0)
        _probe(diff, "c:relo:src", "c:relo:dst")


@pytest.fixture
def strict_subject(diff):
    """Run one test with the subject in `ts-compatibility-mode strict`.

    Yields the same `diff` client. The subject server is session-scoped, so the
    previous value is always restored — a leak here would silently change what
    every later test expects. Module configs are namespaced by the module name
    (DIV-0008), hence the `ts.` prefix.
    """
    param = "ts.ts-compatibility-mode"
    current = diff.subject.execute_command("CONFIG", "GET", param)
    # valkey-py parses CONFIG GET into a dict; older/raw paths give a flat list.
    previous = (
        next(iter(current.values())) if isinstance(current, dict) else current[1]
    )
    diff.subject.execute_command("CONFIG", "SET", param, "strict")
    try:
        yield diff
    finally:
        diff.subject.execute_command("CONFIG", "SET", param, previous)


class TestOutOfOrderBackfill:
    """DIV-0023 (ungated): TS.GET on a destination whose *older* bucket was back-filled, and what
    the destination's IGNORE and RETENTION go by afterwards.

    Pinned per-engine rather than via `diff`: the only registry regex able to match it
    would cover "reference=<ts> subject=<ts>" on TS.GET/TS.MGET and absorb any real
    last-sample bug (plan §5.3).
    """

    @staticmethod
    def _backfill(client):
        client.execute_command("TS.CREATE", "c:bsrc", "LABELS", "grp", "bf")
        client.execute_command("TS.CREATE", "c:bdst", "LABELS", "grp", "bf")
        client.execute_command(
            "TS.CREATERULE", "c:bsrc", "c:bdst", "AGGREGATION", "avg", 500
        )
        client.execute_command("TS.ADD", "c:bsrc", 0, 0)      # opens bucket [0,500)
        client.execute_command("TS.ADD", "c:bsrc", 1000, 0)   # closes it, opens [1000,1500)
        client.execute_command("TS.ADD", "c:bsrc", 500, 0)    # back-fills [500,1000)

    def test_backfilled_bucket_is_stored_identically(self, diff):
        """The stored downstream data agrees — without IGNORE or RETENTION on the destination, the
        divergence is only in the last sample reported."""
        diff("TS.CREATE", "c:b2src")
        diff("TS.CREATE", "c:b2dst")
        diff("TS.CREATERULE", "c:b2src", "c:b2dst", "AGGREGATION", "avg", 500)
        diff("TS.ADD", "c:b2src", 0, 0)
        diff("TS.ADD", "c:b2src", 1000, 0)
        diff("TS.ADD", "c:b2src", 500, 0)
        diff("TS.RANGE", "c:b2dst", "-", "+")
        diff("TS.GET", "c:b2dst", "LATEST")

    def test_get_after_backfilling_an_older_bucket(self, diff):
        """RTS keeps reporting the stale bucket; we report the last sample actually
        stored (which its own TS.RANGE agrees on). Pins DIV-0023."""
        self._backfill(diff.reference)
        self._backfill(diff.subject)

        # Identical stored data on both engines.
        assert (
            diff.reference.execute_command("TS.RANGE", "c:bdst", "-", "+")
            == diff.subject.execute_command("TS.RANGE", "c:bdst", "-", "+")
        )

        ref_get = diff.reference.execute_command("TS.GET", "c:bdst")
        sub_get = diff.subject.execute_command("TS.GET", "c:bdst")
        assert ref_get[0] == 0, f"expected RTS to report the stale bucket, got {ref_get!r}"
        assert sub_get[0] == 500, f"expected the last stored bucket, got {sub_get!r}"

        # LATEST (the open bucket) agrees on both.
        assert (
            diff.reference.execute_command("TS.GET", "c:bdst", "LATEST")
            == diff.subject.execute_command("TS.GET", "c:bdst", "LATEST")
        )

    @pytest.mark.parametrize("write", ["TS.ADD", "TS.MADD"])
    def test_ignore_compares_with_the_last_sample_stored(self, diff, write):
        """DIV-0023 seen through IGNORE. 78 back-fills bucket 70, the destination's newest. The
        bucket that closes next, 80 (4), is within `IGNORE 15 3` of bucket 70 (6) but not of
        bucket 10, the last sample RTS still reports, so only RTS stores it."""
        writes = ((88, 4), (17, 4), (78, 6), (258, 4))
        rollups = []
        for client in (diff.reference, diff.subject):
            client.execute_command("TS.CREATE", "c:bisrc")
            client.execute_command(
                "TS.CREATE", "c:bidst", "DUPLICATE_POLICY", "LAST", "IGNORE", 15, 3)
            client.execute_command(
                "TS.CREATERULE", "c:bisrc", "c:bidst", "AGGREGATION", "last", 10)
            if write == "TS.ADD":
                for ts, value in writes:
                    client.execute_command("TS.ADD", "c:bisrc", ts, value)
            else:
                client.execute_command(
                    "TS.MADD", *(arg for item in writes for arg in ("c:bisrc", *item)))
            rollups.append(_float_samples(client.execute_command("TS.RANGE", "c:bidst", "-", "+")))
        reference, subject = rollups
        assert reference == [(10, 4), (70, 6), (80, 4)]
        assert subject == [(10, 4), (70, 6)]

    @pytest.mark.parametrize("write", ["TS.ADD", "TS.MADD"])
    def test_retention_window_ends_at_the_last_sample_stored(self, diff, write):
        """DIV-0023 seen through RETENTION. 55 back-fills bucket 50, the destination's newest, so
        bucket 0 is out of its 40 ms window. RTS still reports bucket 0 as the last sample and
        ends the window there. The next bucket to close moves both windows to the same place."""
        writes = ((1, 1), (100, 2), (55, 3))
        rollups = []
        for client in (diff.reference, diff.subject):
            client.execute_command("TS.CREATE", "c:brsrc")
            client.execute_command("TS.CREATE", "c:brdst", "RETENTION", 40)
            client.execute_command(
                "TS.CREATERULE", "c:brsrc", "c:brdst", "AGGREGATION", "last", 10)
            if write == "TS.ADD":
                for ts, value in writes:
                    client.execute_command("TS.ADD", "c:brsrc", ts, value)
            else:
                client.execute_command(
                    "TS.MADD", *(arg for item in writes for arg in ("c:brsrc", *item)))
            rollups.append(_float_samples(client.execute_command("TS.RANGE", "c:brdst", "-", "+")))
        reference, subject = rollups
        assert reference == [(0, 1), (50, 3)]
        assert subject == [(50, 3)]

        diff("TS.ADD", "c:brsrc", 200, 5)
        diff("TS.RANGE", "c:brdst", "-", "+")
        diff("TS.GET", "c:brdst")

    def test_strict_mode_reports_the_stored_bucket_too(self, strict_subject):
        """DIV-0023 is not gated: even in `ts-compatibility-mode strict` we report the last sample
        the destination holds, which RTS's own TS.RANGE agrees with, rather than RTS's cached
        last-sample. Per-engine assertions for the same reason as the sibling test above."""
        diff = strict_subject
        self._backfill(diff.reference)
        self._backfill(diff.subject)

        assert diff.reference.execute_command("TS.GET", "c:bdst")[0] == 0
        assert diff.subject.execute_command("TS.GET", "c:bdst")[0] == 500
        assert (
            diff.reference.execute_command("TS.GET", "c:bdst", "LATEST")
            == diff.subject.execute_command("TS.GET", "c:bdst", "LATEST")
        )
        assert (
            diff.reference.execute_command("TS.RANGE", "c:bdst", "-", "+")
            == diff.subject.execute_command("TS.RANGE", "c:bdst", "-", "+")
        )


def _float_samples(reply):
    """`[[ts, value], ...]` as `(int, float)` pairs, whatever each engine's RESP2/RESP3 encoding
    (`b"NaN"` vs `b"nan"`, `b"1E308"` vs `b"1e+308"`, or a RESP3 double)."""
    return [(int(ts), float(value)) for ts, value in reply]


def _same_samples(a, b):
    return len(a) == len(b) and all(
        ta == tb and (va == vb or (math.isnan(va) and math.isnan(vb)))
        for (ta, va), (tb, vb) in zip(a, b)
    )


class TestNanBackfillOnDestination:
    """DIV-0060 (ungated): a back-fill that turns a published bucket's aggregate into NaN.

    `std.s` over `±1e308` overflows to NaN. RTS keeps the stale published value in the
    destination although its own `TS.RANGE ... AGGREGATION std.s` over the source says NaN; we
    replace it with the recomputed NaN. Pinned per-engine: as with DIV-0023, a registry regex
    able to match it ("reference=0 subject=nan" on TS.RANGE/TS.GET) would absorb any real
    NaN-propagation bug.
    """

    @staticmethod
    def _backfill(client):
        client.execute_command("TS.CREATE", "c:nbsrc", "DUPLICATE_POLICY", "LAST")
        client.execute_command("TS.CREATE", "c:nbdst")
        client.execute_command(
            "TS.CREATERULE", "c:nbsrc", "c:nbdst", "AGGREGATION", "std.s", 1000
        )
        client.execute_command("TS.ADD", "c:nbsrc", 0, "1e308")
        client.execute_command("TS.ADD", "c:nbsrc", 1000, 1)  # publishes [0, 0]
        for ts, value in ((100, "1e308"), (200, "-1e308"), (300, "-1e308")):
            client.execute_command("TS.ADD", "c:nbsrc", ts, value)  # back-fill bucket 0

    def test_destination_holds_the_recomputed_nan(self, diff):
        self._backfill(diff.reference)
        self._backfill(diff.subject)

        def both(*args):
            return (
                _float_samples(diff.reference.execute_command(*args)),
                _float_samples(diff.subject.execute_command(*args)),
            )

        # Identical stored source data, and both engines aggregate it to NaN.
        ref_src, sub_src = both("TS.RANGE", "c:nbsrc", "-", "+")
        assert _same_samples(ref_src, sub_src), (ref_src, sub_src)
        ref_agg, sub_agg = both("TS.RANGE", "c:nbsrc", 0, 999, "AGGREGATION", "std.s", 1000)
        assert _same_samples(ref_agg, sub_agg), (ref_agg, sub_agg)
        assert len(sub_agg) == 1 and math.isnan(sub_agg[0][1]), sub_agg

        # The destination: RTS keeps the stale bucket, we hold the recomputation.
        ref_dst, sub_dst = both("TS.RANGE", "c:nbdst", "-", "+")
        assert ref_dst == [(0, 0.0)], f"expected RTS to keep the stale bucket, got {ref_dst!r}"
        assert len(sub_dst) == 1 and sub_dst[0][0] == 0 and math.isnan(sub_dst[0][1]), sub_dst


class TestAllNanBucketOnDestination:
    """DIV-0075 (ungated): a closed bucket recomputed while it holds nothing but NaN.

    The destination holds no sample for such a bucket here, as `TS.RANGE ... AGGREGATION` over the
    source reports no row for it on both engines. RTS publishes its aggregator's untouched state,
    and a value that is NaN never replaces one, so whichever was there first stays. Pinned
    per-engine, as DIV-0060 is.
    """

    @staticmethod
    def _both(diff, aggregator, *commands, source_options=()):
        """Each engine's destination rows and its own aggregation of the source, after `commands`
        on a source `s` with a rule of 100 into `d`. Bucket 100 is closed by the sample at 500."""
        states = []
        for client in (diff.reference, diff.subject):
            client.execute_command(
                "TS.CREATE", "c:nan:s", "DUPLICATE_POLICY", "LAST", *source_options)
            client.execute_command("TS.CREATE", "c:nan:d", "DUPLICATE_POLICY", "LAST")
            rule = ("AGGREGATION", aggregator, 100)
            client.execute_command("TS.CREATERULE", "c:nan:s", "c:nan:d", *rule)
            for name, key, *args in commands:
                client.execute_command(name, f"c:nan:{key}", *args)
            states.append((
                _float_samples(client.execute_command("TS.RANGE", "c:nan:d", "-", "+")),
                _float_samples(client.execute_command("TS.RANGE", "c:nan:s", 0, 499, *rule)),
            ))
        return states

    @pytest.mark.parametrize("aggregator, published", [
        ("sum", math.nan), ("avg", math.nan), ("first", math.nan), ("last", math.nan),
        ("std.p", math.nan), ("twa", math.nan), ("var.s", 0.0), ("count", 1.0),
        ("range", -math.inf), ("min", sys.float_info.max), ("max", -sys.float_info.max),
    ])
    def test_back_fill_into_an_empty_bucket(self, diff, aggregator, published):
        (ref, ref_source), (sub, sub_source) = self._both(
            diff, aggregator, ("TS.ADD", "s", 500, 1), ("TS.ADD", "s", 120, "nan"))
        assert _same_samples(ref, [(100, published)]), ref
        assert sub == []
        assert ref_source == sub_source == []

    def test_reference_keeps_the_nan_once_numbers_arrive(self, diff):
        (ref, ref_source), (sub, sub_source) = self._both(
            diff, "sum", ("TS.ADD", "s", 500, 1), ("TS.ADD", "s", 120, "nan"),
            ("TS.ADD", "s", 130, 4), ("TS.ADD", "s", 140, 5))
        assert _same_samples(ref, [(100, math.nan)]), ref
        assert sub == ref_source == sub_source == [(100, 9.0)]

    @pytest.mark.parametrize("source_options, commands", [
        pytest.param((), (("TS.ADD", "s", 120, 3), ("TS.ADD", "s", 130, "nan"),
                          ("TS.ADD", "s", 500, 1), ("TS.DEL", "s", 120, 120)), id="deleted"),
        pytest.param(("RETENTION", 400), (("TS.ADD", "s", 110, 3), ("TS.ADD", "s", 500, 1),
                     ("TS.ADD", "s", 520, 1), ("TS.ADD", "s", 180, "nan")), id="expired"),
    ])
    def test_reference_keeps_the_value_of_numbers_that_are_gone(
        self, diff, source_options, commands
    ):
        (ref, ref_source), (sub, sub_source) = self._both(
            diff, "sum", *commands, source_options=source_options)
        assert ref == [(100, 3.0)]
        assert sub == ref_source == sub_source == []

    def test_direct_write_on_the_bucket_start(self, diff):
        """It shares the rule's slot, so it goes with the bucket here and outlasts the NaN there."""
        (ref, _), (sub, _) = self._both(
            diff, "sum", ("TS.ADD", "s", 500, 1), ("TS.ADD", "d", 100, 9),
            ("TS.ADD", "s", 120, "nan"))
        assert ref == [(100, 9.0)]
        assert sub == []

    def test_direct_write_inside_the_bucket_is_kept_by_both(self, diff):
        (ref, _), (sub, _) = self._both(
            diff, "sum", ("TS.ADD", "s", 500, 1), ("TS.ADD", "d", 150, 9),
            ("TS.ADD", "s", 120, "nan"))
        assert _same_samples(ref, [(100, math.nan), (150, 9.0)]), ref
        assert sub == [(150, 9.0)]

    def test_nan_in_time_order_publishes_nothing_on_either(self, diff):
        (ref, _), (sub, _) = self._both(
            diff, "sum", ("TS.ADD", "s", 120, "nan"), ("TS.ADD", "s", 500, 1))
        assert ref == sub == []


class TestReverseLatestAggregationOnDestination:
    """DIV-0030/0031: reverse + LATEST + AGGREGATION on a compaction destination, with the
    range ending before the destination's open bucket.

    `LATEST` appends the rule's still-open bucket to the destination's data. Reading
    backwards with a re-aggregation, RTS appears to start from that appended bucket, find it
    past the range end, and stop — returning nothing and dropping the closed bucket that is
    inside the range. We return it, which is what our own forward query and our own
    non-LATEST reverse query both return.

    Per-engine assertions rather than `diff`: the registry entries are scoped to
    "reference=[] subject=[[...]]", so routing the diverging call through `diff` would
    exercise the entry rather than the behavior. The boundary tests below are what keep the
    entry honest — they pin that dropping any single condition makes the engines agree, so a
    regression that widened the divergence would fail here instead of being absorbed.
    """

    @staticmethod
    def _rule_with_open_bucket(client):
        client.execute_command("TS.CREATE", "c:lsrc", "LABELS", "grp", "lat")
        client.execute_command("TS.CREATE", "c:ldst", "LABELS", "grp", "lat")
        client.execute_command(
            "TS.CREATERULE", "c:lsrc", "c:ldst", "AGGREGATION", "avg", 500
        )
        client.execute_command("TS.ADD", "c:lsrc", 0, 0)      # opens [0,500)
        client.execute_command("TS.MADD", "c:lsrc", 500, 0)   # closes it, opens [500,1000)

    def test_reverse_latest_aggregation_drops_the_in_range_bucket_on_rts(self, diff):
        self._rule_with_open_bucket(diff.reference)
        self._rule_with_open_bucket(diff.subject)

        args = ("TS.REVRANGE", "c:ldst", "-", 1, "LATEST", "AGGREGATION", "avg", 500)
        ref = diff.reference.execute_command(*args)
        sub = diff.subject.execute_command(*args)

        assert ref == [], f"expected RTS to drop the in-range bucket, got {ref!r}"
        assert [s[0] for s in sub] == [0], f"expected the closed bucket at 0, got {sub!r}"

        # The multi-key form behaves the same (DIV-0031).
        margs = ("TS.MREVRANGE", "-", 1, "LATEST", "AGGREGATION", "avg", 500,
                 "FILTER", "grp=lat")

        def samples_by_key(reply):
            """RESP2 gives [key, labels, samples] rows; RESP3 a map whose value list
            carries extra metadata entries. Samples are last in both."""
            items = reply.items() if isinstance(reply, dict) else ((r[0], r) for r in reply)
            return {k: v[-1] for k, v in items}

        mref = samples_by_key(diff.reference.execute_command(*margs))
        msub = samples_by_key(diff.subject.execute_command(*margs))
        assert mref[b"c:ldst"] == []
        assert [s[0] for s in msub[b"c:ldst"]] == [0]

    def test_our_reverse_agrees_with_our_own_forward(self, diff):
        """The reason we do not match RTS here: its reply contradicts itself."""
        self._rule_with_open_bucket(diff.subject)

        fwd = diff.subject.execute_command(
            "TS.RANGE", "c:ldst", "-", 1, "LATEST", "AGGREGATION", "avg", 500
        )
        rev = diff.subject.execute_command(
            "TS.REVRANGE", "c:ldst", "-", 1, "LATEST", "AGGREGATION", "avg", 500
        )
        assert [s[0] for s in fwd] == [s[0] for s in rev] == [0]

    def test_dropping_any_single_condition_agrees(self, diff):
        """All five conditions are required; each of these must diff clean, so the
        registry entries can not quietly widen."""
        self._rule_with_open_bucket(diff.reference)
        self._rule_with_open_bucket(diff.subject)

        # no LATEST
        diff("TS.REVRANGE", "c:ldst", "-", 1, "AGGREGATION", "avg", 500)
        # no AGGREGATION
        diff("TS.REVRANGE", "c:ldst", "-", 1, "LATEST")
        # forward instead of reverse
        diff("TS.RANGE", "c:ldst", "-", 1, "LATEST", "AGGREGATION", "avg", 500)
        # range end at/after the open bucket
        diff("TS.REVRANGE", "c:ldst", "-", 500, "LATEST", "AGGREGATION", "avg", 500)
        diff("TS.REVRANGE", "c:ldst", "-", "+", "LATEST", "AGGREGATION", "avg", 500)

    def test_plain_series_with_the_same_samples_agrees(self, diff):
        """Not a general reverse/LATEST bug: it needs a compaction destination."""
        diff("TS.CREATE", "c:lplain", "LABELS", "grp", "lat2")
        diff("TS.ADD", "c:lplain", 0, 0)
        diff("TS.ADD", "c:lplain", 500, 0)
        diff("TS.REVRANGE", "c:lplain", "-", 1, "LATEST", "AGGREGATION", "avg", 500)

    def test_with_empty_the_reference_repeats_the_whole_bucket_run(self, diff):
        """Same broken RTS path, second symptom: adding `EMPTY` turns "returns nothing"
        into "returns everything twice".

        With the range reaching past the open bucket — where the plain reverse+LATEST read
        agrees (see test_dropping_any_single_condition_agrees) — RTS replies with the
        window's five buckets as an all-NaN run followed by the same five carrying their
        values, ten rows for a five-bucket window. We reply with the five, which is our
        forward reply reversed. Per-engine again: the delta is a row-count difference, and
        the registry entries are scoped to the empty-reply shape.
        """
        for client in (diff.reference, diff.subject):
            client.execute_command("TS.CREATE", "c:esrc")
            client.execute_command("TS.CREATE", "c:edst")
            client.execute_command(
                "TS.CREATERULE", "c:esrc", "c:edst", "AGGREGATION", "avg", 500
            )
            client.execute_command("TS.ADD", "c:esrc", 0, 0)
            client.execute_command("TS.ADD", "c:esrc", 2000, 0)
            client.execute_command("TS.MADD", "c:esrc", 3000, 0)  # opens [3000,3500)

        args = ("TS.REVRANGE", "c:edst", 0, 2001, "LATEST",
                "AGGREGATION", "avg", 500, "EMPTY")
        ref = diff.reference.execute_command(*args)
        sub = diff.subject.execute_command(*args)

        assert [row[0] for row in ref] == [2000, 1500, 1000, 500, 0] * 2, ref
        assert [row[0] for row in sub] == [2000, 1500, 1000, 500, 0], sub

        # Our reply is the forward one reversed, and the forward one agrees with RTS.
        diff("TS.RANGE", "c:edst", 0, 2001, "LATEST", "AGGREGATION", "avg", 500, "EMPTY")
        # Dropping LATEST agrees too, so EMPTY alone is not the trigger.
        diff("TS.REVRANGE", "c:edst", 0, 2001, "AGGREGATION", "avg", 500, "EMPTY")


def _row_timestamps(reply):
    """The bucket timestamps a range reply carries, per series for the multi-key form
    (RESP2 `[key, labels, samples]` rows or a RESP3 map, samples last in both)."""
    if isinstance(reply, dict):
        return {key: [row[0] for row in value[-1]] for key, value in reply.items()}
    if reply and isinstance(reply[0][0], bytes):
        return {row[0]: [sample[0] for sample in row[-1]] for row in reply}
    return [row[0] for row in reply]


def _diff_and_match_rows(diff, *args):
    """`diff`, then the same rows on both engines, asserted directly.

    DIV-0030/0031 are registered for `extended`, and the registry is not scoped by mode:
    through `diff` alone, a strict subject that kept the closed buckets would match the
    entries and pass. The direct check compares which series and which bucket timestamps
    each engine returns, which float formatting (DIV-0002..0007) does not touch.
    """
    diff(*args)
    reference = diff.reference.execute_command(*args)
    subject = diff.subject.execute_command(*args)
    assert _row_timestamps(subject) == _row_timestamps(reference), (reference, subject)


class TestStrictReverseLatestAggregation:
    """DIV-0030/0031 under `ts-compatibility-mode strict`: we reply as RTS does.

    Observed black-box on the reference: a reverse, aggregated LATEST read of a compaction
    destination comes back with no samples whenever its end lies past the destination's
    last stored sample but before the still-open bucket. Every case here is diffed and its
    rows compared directly (see `_diff_and_match_rows`), so the boundaries are pinned on both
    sides: one millisecond either way of that window, and each option that does or does
    not change it, must agree exactly.

    EMPTY is left out: it turns the empty reply into a duplicated bucket run (see
    TestReverseLatestAggregationOnDestination), which strict does not reproduce.
    """

    @staticmethod
    def _destination(client):
        """Stored buckets at 0, 500 and 1000; the open bucket is at 1500."""
        client.execute_command("TS.CREATE", "c:sr:src", "LABELS", "grp", "sr", "n", "src")
        client.execute_command("TS.CREATE", "c:sr:dst", "LABELS", "grp", "sr", "n", "dst")
        client.execute_command(
            "TS.CREATERULE", "c:sr:src", "c:sr:dst", "AGGREGATION", "avg", 500
        )
        for ts, value in ((0, 1), (100, 3), (500, 5), (700, 7), (1000, 9), (1600, 11)):
            client.execute_command("TS.ADD", "c:sr:src", ts, value)

    @pytest.fixture
    def destination(self, strict_subject):
        self._destination(strict_subject.reference)
        self._destination(strict_subject.subject)
        return strict_subject

    @pytest.mark.parametrize("end", [999, 1000, 1001, 1200, 1499, 1500, 1501, "+"])
    @pytest.mark.parametrize(
        "options",
        [
            ("AGGREGATION", "avg", 500),
            ("AGGREGATION", "avg", 250),
            ("AGGREGATION", "count", 1000),
            ("AGGREGATION", "avg,max", 500),
            ("AGGREGATION", "avg", 500, "BUCKETTIMESTAMP", "mid"),
            ("ALIGN", 100, "AGGREGATION", "avg", 500),
            ("COUNT", 1, "AGGREGATION", "avg", 500),
            ("FILTER_BY_TS", 0, 1000, "AGGREGATION", "avg", 500),
            ("FILTER_BY_VALUE", 0, 100, "AGGREGATION", "avg", 500),
            ("FILTER_BY_TS", 0, 1000, "FILTER_BY_VALUE", 0, 100, "AGGREGATION", "avg", 500),
            (),
        ],
        ids=lambda o: "-".join(map(str, o)) or "raw",
    )
    def test_revrange(self, destination, end, options):
        _diff_and_match_rows(destination, "TS.REVRANGE", "c:sr:dst", "-", end, "LATEST", *options)
        _diff_and_match_rows(destination, "TS.REVRANGE", "c:sr:dst", 600, end, "LATEST", *options)

    @pytest.mark.parametrize("end", [1000, 1200, 1500])
    @pytest.mark.parametrize(
        "options",
        [
            ("AGGREGATION", "avg", 500),
            ("AGGREGATION", "avg,max", 500),
            ("WITHLABELS", "AGGREGATION", "avg", 500),
            ("SELECTED_LABELS", "n", "AGGREGATION", "avg", 500),
            ("COUNT", 1, "AGGREGATION", "avg", 500),
            # The fuzzer's case: the emptied destination is then excluded as RTS excludes it.
            ("AGGREGATION", "avg", 500, "EXCLUDEEMPTY"),
            ("AGGREGATION", "avg,max", 500, "EXCLUDEEMPTY"),
        ],
        ids=lambda o: "-".join(map(str, o)),
    )
    def test_mrevrange(self, destination, end, options):
        _diff_and_match_rows(
            destination, "TS.MREVRANGE", "-", end, "LATEST", *options, "FILTER", "grp=sr"
        )

    @pytest.mark.parametrize("reducer", ["sum", "count", "max"])
    def test_groupby_members_keep_their_buckets(self, destination, reducer):
        """A GROUPBY member is read ascending on RTS too, so its buckets count."""
        _diff_and_match_rows(
            destination, "TS.MREVRANGE", "-", 1200, "LATEST", "AGGREGATION", "avg", 500,
            "FILTER", "grp=sr", "GROUPBY", "grp", "REDUCE", reducer,
        )

    def test_extended_mode_keeps_the_in_range_buckets(self, diff):
        """The default mode still answers with the buckets (DIV-0030)."""
        self._destination(diff.subject)
        reply = diff.subject.execute_command(
            "TS.REVRANGE", "c:sr:dst", "-", 1200, "LATEST", "AGGREGATION", "avg", 500
        )
        assert [row[0] for row in reply] == [1000, 500, 0], reply


class TestDelThatEmptiesTheSource:
    def test_newest_expired_bucket_stays_published(self, diff):
        """DIV-0076 (ungated): the reference re-opens the newest expired bucket until the next
        append."""
        src, dst = "c:emp:src", "c:emp:dst"
        _rule(diff, src, dst, "avg", 50)
        diff("TS.ALTER", src, "RETENTION", 100)
        for ts, value in [(0, 20), (40, 24), (60, 30), (80, 32), (200, 999)]:
            diff("TS.ADD", src, ts, value)
        diff("TS.RANGE", dst, "-", "+")
        diff("TS.DEL", src, 200, 200)
        kept = {}
        for client in (diff.reference, diff.subject):
            rows = client.execute_command("TS.RANGE", dst, "-", "+")
            kept[client] = [(ts, float(value)) for ts, value in rows]
        assert kept == {diff.reference: [(0, 22)], diff.subject: [(0, 22), (50, 31)]}
        diff("TS.ADD", src, 300, 1)
        diff("TS.RANGE", dst, "-", "+")

    def test_newest_imported_bucket_stays(self, diff):
        """DIV-0076 (ungated): no source sample lies behind the imported buckets."""
        src, dst = "c:emi:src", "c:emi:dst"
        _rule(diff, src, dst, "sum", 100)
        for ts, value in [(0, 5), (200, 7)]:
            diff("TS.ADD", dst, ts, value)
        for ts in (300, 400):
            diff("TS.ADD", src, ts, 1)
        diff("TS.DEL", src, 300, 400)
        for ts in (600, 700):
            diff("TS.ADD", src, ts, 1)
        rows = {}
        for client in (diff.reference, diff.subject):
            reply = client.execute_command("TS.RANGE", dst, "-", "+")
            rows[client] = [(ts, float(value)) for ts, value in reply]
        assert rows == {
            diff.reference: [(0, 5), (600, 1)],
            diff.subject: [(0, 5), (200, 7), (600, 1)],
        }

    @pytest.mark.parametrize("bounds", [("-", "+"), ("-", 300), (0, "+")])
    def test_del_from_minus_starts_at_timestamp_zero(self, diff, bounds):
        """The destination holds a bucket older than the source's first sample."""
        src, dst = "c:emz:src", "c:emz:dst"
        _rule(diff, src, dst, "sum", 100)
        diff("TS.ADD", dst, 0, 7)
        for ts in (300, 400):
            diff("TS.ADD", src, ts, 1)
        diff("TS.DEL", src, *bounds)
        diff("TS.RANGE", dst, "-", "+")
        for ts in (600, 700):
            diff("TS.ADD", src, ts, 1)
        _probe(diff, src, dst)
