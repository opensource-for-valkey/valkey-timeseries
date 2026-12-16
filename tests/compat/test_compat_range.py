"""Tier A read-path matrix: TS.RANGE / TS.REVRANGE (test plan §6).

Covers the row's specific dimensions: `-`/`+` bounds, inclusive boundaries,
COUNT, AGGREGATION × all 13 aggregators × bucket boundary cases, ALIGN
(`-`/`+`/`start`/`end`/explicit ts), BUCKETTIMESTAMP (`-`/`+`/`~`), EMPTY,
FILTER_BY_TS, FILTER_BY_VALUE, LATEST on a compaction target, and option
ordering — plus the dimensions applied to every command: arg parsing (valid /
invalid / missing value / duplicated / case-insensitivity), key states (missing
key, WRONGTYPE, empty series), and error paths. Each test runs under RESP2 and
RESP3 via the `protocol` parametrization in conftest.

Every command issued through the `diff` fixture is sent to both engines and its
reply diffed automatically; a test body is just the command sequence.

Written clean-room from public RedisTimeSeries documentation and black-box
observation of the reference server. Do NOT consult RedisTimeSeries source or
test code (see tests/compat/README.md).
"""

import itertools
import random

import pytest
from valkey.exceptions import ResponseError

from compat_helpers import (
    AGGREGATORS,
    mk_populated,
    mk_series,
)
from compat_normalize import diff_replies, normalize_reply
from twa_direction import forward_form, is_twa_reverse, reversed_rows

RANGE_COMMANDS = ("TS.RANGE", "TS.REVRANGE")

# A series with an intra-bucket gap (nothing in [2000,3000)) so EMPTY and
# bucket-alignment cases have a hole to expose, and unevenly spaced samples so
# twa and the variance family have something non-trivial to chew on.
BASE_SAMPLES = [
    (0, 1.0),
    (250, 2.0),
    (750, 4.0),
    (1000, 8.0),
    (1500, 16.0),
    (3000, 32.0),
    (3999, 64.0),
    (4000, 128.0),
]


@pytest.fixture(params=RANGE_COMMANDS)
def range_cmd(request):
    """Every scenario that is direction-agnostic runs for both directions."""
    return request.param


class TestBounds:
    def test_full_range_and_explicit_bounds(self, diff, range_cmd):
        mk_populated(diff, "r:bounds", BASE_SAMPLES)
        diff(range_cmd, "r:bounds", "-", "+")
        diff(range_cmd, "r:bounds", 0, 4000)
        diff(range_cmd, "r:bounds", "-", 1000)
        diff(range_cmd, "r:bounds", 1000, "+")

    def test_bounds_are_inclusive(self, diff, range_cmd):
        mk_populated(diff, "r:incl", BASE_SAMPLES)
        # Both endpoints land exactly on samples: both must be returned.
        diff(range_cmd, "r:incl", 250, 1000)
        # ±1 around a sample isolates the inclusivity decision.
        diff(range_cmd, "r:incl", 251, 999)
        diff(range_cmd, "r:incl", 249, 1001)

    def test_single_point_range(self, diff, range_cmd):
        mk_populated(diff, "r:point", BASE_SAMPLES)
        diff(range_cmd, "r:point", 1000, 1000)  # on a sample
        diff(range_cmd, "r:point", 1001, 1001)  # between samples

    def test_range_outside_data(self, diff, range_cmd):
        mk_populated(diff, "r:outside", BASE_SAMPLES)
        diff(range_cmd, "r:outside", 10000, 20000)
        diff(range_cmd, "r:outside", 0, 0)

    def test_start_after_end(self, diff, range_cmd):
        """An inverted window is an empty result, not an error."""
        mk_populated(diff, "r:reversed", BASE_SAMPLES)
        diff(range_cmd, "r:reversed", 4000, 0)
        diff(range_cmd, "r:reversed", 4000, 0, "AGGREGATION", "sum", 1000)

    def test_negative_timestamp_bounds(self, diff, range_cmd):
        mk_populated(diff, "r:neg", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:neg", -1000, 1000)


class TestCount:
    def test_count_truncates_from_the_scan_direction(self, diff, range_cmd):
        mk_populated(diff, "r:count", BASE_SAMPLES)
        for count in (1, 3, len(BASE_SAMPLES), len(BASE_SAMPLES) + 10):
            diff(range_cmd, "r:count", "-", "+", "COUNT", count)

    def test_count_zero_rejected(self, diff, range_cmd):
        """COUNT must be >= 1: zero is rejected, not treated as "no samples"."""
        mk_populated(diff, "r:count0", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:count0", "-", "+", "COUNT", 0)

    def test_count_negative_rejected(self, diff, range_cmd):
        mk_populated(diff, "r:countneg", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:countneg", "-", "+", "COUNT", -1)

    def test_count_applies_after_aggregation(self, diff, range_cmd):
        mk_populated(diff, "r:countagg", BASE_SAMPLES)
        diff(range_cmd, "r:countagg", "-", "+", "AGGREGATION", "sum", 1000, "COUNT", 2)


class TestAggregation:
    @pytest.mark.parametrize("agg", AGGREGATORS)
    def test_aggregator_over_multi_sample_buckets(self, diff, range_cmd, agg):
        mk_populated(diff, "r:agg", BASE_SAMPLES)
        diff(range_cmd, "r:agg", "-", "+", "AGGREGATION", agg, 1000)

    @pytest.mark.parametrize("agg", AGGREGATORS)
    def test_aggregator_single_sample_bucket(self, diff, range_cmd, agg):
        """One sample per bucket: the sample-variance family's degenerate case."""
        mk_populated(diff, "r:agg1", [(0, 5.0), (1000, 7.0), (2000, 11.0)])
        diff(range_cmd, "r:agg1", "-", "+", "AGGREGATION", agg, 1000)

    @pytest.mark.parametrize("agg", AGGREGATORS)
    def test_aggregator_whole_series_in_one_bucket(self, diff, range_cmd, agg):
        mk_populated(diff, "r:agg_one", BASE_SAMPLES)
        diff(range_cmd, "r:agg_one", "-", "+", "AGGREGATION", agg, 100000)

    # NaN-only buckets. Bucket emission is per-aggregator — the bucket is returned iff that
    # aggregation accepted a sample from it — so an all-NaN bucket is real for the counters
    # that accept NaNs and absent for everything else. Nothing exercised NaN samples here
    # before, which is why a per-bucket emission rule diverged unnoticed.
    NAN_AGGREGATORS = AGGREGATORS + ("countall", "countnan")

    @pytest.mark.parametrize("agg", NAN_AGGREGATORS)
    def test_aggregator_over_all_nan_bucket(self, diff, range_cmd, agg):
        mk_populated(diff, "r:nan", [(1000, "nan"), (2000, "nan"), (3000, "nan")])
        diff(range_cmd, "r:nan", "-", "+", "AGGREGATION", agg, 4000)

    @pytest.mark.parametrize("agg", NAN_AGGREGATORS)
    def test_aggregator_over_all_nan_bucket_with_empty(self, diff, range_cmd, agg):
        """With EMPTY the bucket is emitted either way — but an aggregator that did accept
        the NaNs must report its real count, not the fill."""
        mk_populated(diff, "r:nanE", [(1000, "nan"), (3000, "nan"), (5000, "nan")])
        diff(range_cmd, "r:nanE", 0, 6000, "ALIGN", 0, "AGGREGATION", agg, 2000, "EMPTY")

    @pytest.mark.parametrize("agg", NAN_AGGREGATORS)
    def test_aggregator_over_mixed_nan_bucket(self, diff, range_cmd, agg):
        mk_populated(diff, "r:nanMix", [(1000, 1.0), (2000, "nan"), (3000, 3.0)])
        diff(range_cmd, "r:nanMix", "-", "+", "AGGREGATION", agg, 4000)

    @pytest.mark.parametrize("agg", NAN_AGGREGATORS)
    def test_aggregator_over_ordinary_bucket(self, diff, range_cmd, agg):
        """The converse direction: countnan accepts only NaNs, so a bucket of ordinary
        readings is absent for it while every other aggregator reports it."""
        mk_populated(diff, "r:nanOrd", [(1000, 1.0), (2000, 2.0)])
        diff(range_cmd, "r:nanOrd", "-", "+", "AGGREGATION", agg, 4000)

    def test_bucket_boundary_assignment(self, diff, range_cmd):
        """Samples exactly on, ±1 around, a bucket boundary."""
        mk_populated(
            diff, "r:boundary",
            [(999, 1.0), (1000, 2.0), (1001, 3.0), (1999, 4.0), (2000, 5.0)],
        )
        diff(range_cmd, "r:boundary", "-", "+", "AGGREGATION", "count", 1000)
        diff(range_cmd, "r:boundary", "-", "+", "AGGREGATION", "first", 1000)
        diff(range_cmd, "r:boundary", "-", "+", "AGGREGATION", "last", 1000)

    def test_bucket_duration_one(self, diff, range_cmd):
        mk_populated(diff, "r:bucket1", [(0, 1.0), (1, 2.0), (2, 3.0)])
        diff(range_cmd, "r:bucket1", "-", "+", "AGGREGATION", "sum", 1)

    def test_bucket_duration_zero_rejected(self, diff, range_cmd):
        mk_populated(diff, "r:bucket0", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:bucket0", "-", "+", "AGGREGATION", "avg", 0)

    def test_bucket_duration_negative_rejected(self, diff, range_cmd):
        mk_populated(diff, "r:bucketneg", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:bucketneg", "-", "+", "AGGREGATION", "avg", -1000)

    def test_twa_aggregation(self, diff, range_cmd):
        mk_populated(diff, "r:twa", BASE_SAMPLES)
        diff(range_cmd, "r:twa", "-", "+", "AGGREGATION", "twa", 1000)

    def test_unknown_aggregator_rejected(self, diff, range_cmd):
        mk_populated(diff, "r:aggbad", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:aggbad", "-", "+", "AGGREGATION", "median", 1000)

    def test_aggregator_name_is_case_insensitive(self, diff, range_cmd):
        mk_populated(diff, "r:aggcase", BASE_SAMPLES)
        diff(range_cmd, "r:aggcase", "-", "+", "AGGREGATION", "AVG", 1000)
        diff(range_cmd, "r:aggcase", "-", "+", "AGGREGATION", "Std.P", 1000)
        diff(range_cmd, "r:aggcase", "-", "+", "aggregation", "avg", 1000)


class TestAlign:
    @pytest.mark.parametrize("align", ["-", "+", "start", "end", "START", "End", 250, 0])
    def test_align_variants(self, diff, range_cmd, align):
        mk_populated(diff, "r:align", BASE_SAMPLES)
        diff(range_cmd, "r:align", 250, 3999, "ALIGN", align, "AGGREGATION", "sum", 1000)

    def test_align_shifts_bucket_boundaries(self, diff, range_cmd):
        mk_populated(diff, "r:alignshift", BASE_SAMPLES)
        for align in (0, 100, 500, 999):
            diff(
                range_cmd, "r:alignshift", "-", "+",
                "ALIGN", align, "AGGREGATION", "count", 1000,
            )

    def test_align_without_aggregation_rejected(self, diff, range_cmd):
        mk_populated(diff, "r:alignbare", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:alignbare", "-", "+", "ALIGN", 0)

    def test_align_invalid_value_rejected(self, diff, range_cmd):
        mk_populated(diff, "r:alignbad", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(
                range_cmd, "r:alignbad", "-", "+",
                "ALIGN", "middle", "AGGREGATION", "avg", 1000,
            )


class TestBucketTimestamp:
    # The accepted vocabulary is three aliases pairs: -/start, +/end, ~/mid
    # (case-insensitive). `low`/`high` are NOT accepted — see
    # test_buckettimestamp_invalid_value_rejected.
    @pytest.mark.parametrize("bt", ["-", "+", "~", "mid", "start", "end", "MID", "Start"])
    def test_buckettimestamp_variants(self, diff, range_cmd, bt):
        mk_populated(diff, "r:bt", BASE_SAMPLES)
        diff(
            range_cmd, "r:bt", "-", "+",
            "AGGREGATION", "avg", 1000, "BUCKETTIMESTAMP", bt,
        )

    # BUCKETTIMESTAMP without AGGREGATION is ignored by RTS rather than
    # rejected — covered by TestOptionParsing::test_unknown_or_inapplicable_*.

    @pytest.mark.parametrize("bt", ["center", "low", "high"])
    def test_buckettimestamp_invalid_value_rejected(self, diff, range_cmd, bt):
        mk_populated(diff, "r:btbad", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(
                range_cmd, "r:btbad", "-", "+",
                "AGGREGATION", "avg", 1000, "BUCKETTIMESTAMP", bt,
            )

    def test_buckettimestamp_mid_rounding(self, diff, range_cmd):
        """`~` on an odd bucket duration: the midpoint is not an integer."""
        mk_populated(diff, "r:btmid", [(0, 1.0), (1, 2.0), (2, 3.0), (3, 4.0)])
        diff(
            range_cmd, "r:btmid", "-", "+",
            "AGGREGATION", "avg", 3, "BUCKETTIMESTAMP", "~",
        )


I64_MAX = 2**63 - 1


class TestBucketBoundaries:
    def test_empty_at_duration_one_reports_every_missing_bucket(self, diff, range_cmd):
        mk_populated(diff, "r:unit", [(0, 1.0), (3, 2.0)])
        diff(range_cmd, "r:unit", "-", "+", "AGGREGATION", "sum", 1, "EMPTY")

    @pytest.mark.parametrize("extra", ((), ("EMPTY",)))
    def test_final_bucket_holds_i64_max(self, diff, range_cmd, extra):
        mk_populated(diff, "r:top", [(I64_MAX - 1, 1.0), (I64_MAX, 2.0)])
        diff(range_cmd, "r:top", "-", "+", "AGGREGATION", "sum", 10, *extra)

    def test_empty_fills_up_to_the_final_bucket(self, diff, range_cmd):
        mk_populated(diff, "r:topgap", [(I64_MAX - 30, 1.0), (I64_MAX, 2.0)])
        diff(range_cmd, "r:topgap", "-", "+", "AGGREGATION", "sum", 10, "EMPTY")

    @pytest.mark.parametrize("duration", (2**61, 2**61 + 1))
    def test_large_duration(self, diff, range_cmd, duration):
        mk_populated(diff, "r:wide", [(I64_MAX - 2, 1.0), (I64_MAX - 1, 2.0)])
        diff(range_cmd, "r:wide", "-", "+", "AGGREGATION", "sum", duration)

    def test_duration_above_i64_rejected(self, diff, range_cmd):
        mk_populated(diff, "r:wide2", [(1, 1.0)])
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:wide2", "-", "+", "AGGREGATION", "sum", 2**63)


F64_MAX = 1.7976931348623157e308


class TestExtremeValues:
    @pytest.mark.parametrize("values", (
        (F64_MAX, F64_MAX),
        (F64_MAX, F64_MAX, -F64_MAX),
        (-F64_MAX, -F64_MAX, -F64_MAX),
    ))
    def test_avg_of_values_whose_sum_overflows(self, diff, range_cmd, values):
        mk_populated(diff, "r:huge", list(enumerate(values)))
        diff(range_cmd, "r:huge", "-", "+", "AGGREGATION", "avg", 10)


class TestEmpty:
    @pytest.mark.parametrize("agg", AGGREGATORS)
    def test_empty_gap_bucket_value_per_aggregator(self, diff, range_cmd, agg):
        """The gap in BASE_SAMPLES ([2000,3000)) must materialize under EMPTY.

        The per-aggregator fill value is exactly the cell the plan calls out,
        and it is not uniform: sum/count fill 0, most fill NaN, and `last`
        carries the previous bucket's value forward.
        """
        mk_populated(diff, "r:empty", BASE_SAMPLES)
        diff(range_cmd, "r:empty", "-", "+", "AGGREGATION", agg, 1000, "EMPTY")

    @pytest.mark.parametrize("agg", ("first", "last"))
    def test_empty_carry_forward_follows_scan_order(self, diff, range_cmd, agg):
        """A gap bucket inherits from the previously *emitted* bucket, so which
        neighbour is carried depends on the scan direction, not on chronology.

        This was DIV-0016 (our carry stayed chronological, so the reverse
        direction came out swapped). The entry was removed 2026-07-29 once the
        carry was confirmed to follow scan order on both engines; these are the
        assertions that keep it that way, over several gap shapes rather than
        just the one in BASE_SAMPLES.
        """
        for name, samples in (
            ("base", BASE_SAMPLES),
            ("multi", [(0, 1.0), (3000, 2.0), (7000, 3.0)]),
            ("wide", [(0, 1.0), (9000, 2.0)]),
            ("dense-then-gap", [(0, 1.0), (500, 2.0), (1000, 3.0), (6000, 4.0)]),
        ):
            key = f"r:carry:{name}"
            mk_populated(diff, key, samples)
            diff(range_cmd, key, "-", "+", "AGGREGATION", agg, 1000, "EMPTY")

    def test_empty_carry_forward_across_bucket_sizes(self, diff, range_cmd):
        """The carry has to survive a bucket boundary that does not line up with
        the samples — a regression here would show as a shifted fill."""
        mk_populated(diff, "r:carry:sizes", BASE_SAMPLES)
        for bucket in (500, 2000, 3000):
            diff(range_cmd, "r:carry:sizes", "-", "+", "AGGREGATION", "last", bucket, "EMPTY")
            diff(range_cmd, "r:carry:sizes", "-", "+", "AGGREGATION", "first", bucket, "EMPTY")

    def test_empty_does_not_extend_past_data(self, diff, range_cmd):
        """EMPTY fills interior gaps; the queried window is wider than the data."""
        mk_populated(diff, "r:emptyedge", [(1000, 1.0), (5000, 2.0)])
        diff(range_cmd, "r:emptyedge", 0, 9000, "AGGREGATION", "sum", 1000, "EMPTY")

    def test_empty_with_align_and_buckettimestamp(self, diff, range_cmd):
        mk_populated(diff, "r:emptycombo", BASE_SAMPLES)
        diff(
            range_cmd, "r:emptycombo", "-", "+",
            "ALIGN", 500, "AGGREGATION", "avg", 1000,
            "BUCKETTIMESTAMP", "~", "EMPTY",
        )

    # EMPTY without AGGREGATION is ignored by RTS rather than rejected —
    # covered by TestOptionParsing::test_unknown_or_inapplicable_option_rejected.


class TestFilterByTs:
    def test_filter_by_ts_basic(self, diff, range_cmd):
        mk_populated(diff, "r:fbts", BASE_SAMPLES)
        diff(range_cmd, "r:fbts", "-", "+", "FILTER_BY_TS", 250, 1000, 4000)

    def test_filter_by_ts_nonexistent_timestamps(self, diff, range_cmd):
        mk_populated(diff, "r:fbtsmiss", BASE_SAMPLES)
        diff(range_cmd, "r:fbtsmiss", "-", "+", "FILTER_BY_TS", 1, 2, 3)
        diff(range_cmd, "r:fbtsmiss", "-", "+", "FILTER_BY_TS", 250, 999, 1000)

    def test_filter_by_ts_unsorted_and_duplicated(self, diff, range_cmd):
        mk_populated(diff, "r:fbtsdup", BASE_SAMPLES)
        diff(range_cmd, "r:fbtsdup", "-", "+", "FILTER_BY_TS", 4000, 250, 1000, 250)

    def test_filter_by_ts_intersects_the_range_window(self, diff, range_cmd):
        mk_populated(diff, "r:fbtswin", BASE_SAMPLES)
        # 4000 is listed but outside [0,1500]: the window still applies.
        diff(range_cmd, "r:fbtswin", 0, 1500, "FILTER_BY_TS", 250, 4000)

    def test_filter_by_ts_with_aggregation(self, diff, range_cmd):
        mk_populated(diff, "r:fbtsagg", BASE_SAMPLES)
        diff(
            range_cmd, "r:fbtsagg", "-", "+",
            "FILTER_BY_TS", 0, 250, 3000, "AGGREGATION", "sum", 1000,
        )

    @pytest.mark.parametrize("aggregator", ["sum", "last", "count"])
    @pytest.mark.parametrize(
        "window, timestamps",
        [
            pytest.param((50, 70), (10, 55, 90), id="passing-data-on-both-sides"),
            pytest.param((50, 70), (55, 90), id="passing-data-after-only"),
            pytest.param((50, 70), (10, 55), id="passing-data-before-only"),
            pytest.param((60, 70), (10, 90), id="window-is-a-gap"),
            pytest.param((60, 70), (10,), id="window-past-the-last-entry"),
            pytest.param((60, 70), (90,), id="window-before-the-first-entry"),
            pytest.param((50, 70), (11, 55, 91), id="outside-entries-match-no-sample"),
            pytest.param((60, 70), (90, 10, 90), id="unsorted-and-duplicated"),
        ],
    )
    def test_empty_fill_sees_entries_outside_the_window(
        self, diff, range_cmd, window, timestamps, aggregator
    ):
        # Entries outside the window return no samples, but they still decide how far EMPTY
        # reaches, exactly as passing samples outside the window do under FILTER_BY_VALUE.
        mk_populated(diff, "r:fbtsfill", [(10, 1.0), (55, 2.0), (90, 3.0)])
        diff(
            range_cmd, "r:fbtsfill", *window, "FILTER_BY_TS", *timestamps,
            "AGGREGATION", aggregator, 5, "EMPTY",
        )

    def test_empty_fill_applies_the_value_filter_to_outside_entries(self, diff, range_cmd):
        mk_populated(diff, "r:fbtsfillv", [(10, 1.0), (55, 2.0), (90, 3.0)])
        for bounds in ((1.5, 2.5), (1.5, 3.5), (0.5, 2.5)):
            diff(
                range_cmd, "r:fbtsfillv", 50, 70, "FILTER_BY_TS", 10, 55, 90,
                "FILTER_BY_VALUE", *bounds, "AGGREGATION", "sum", 5, "EMPTY",
            )

    def test_filter_by_ts_requires_a_timestamp(self, diff, range_cmd):
        mk_populated(diff, "r:fbtsempty", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:fbtsempty", "-", "+", "FILTER_BY_TS")

    def test_filter_by_ts_invalid_timestamp_rejected(self, diff, range_cmd):
        mk_populated(diff, "r:fbtsbad", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:fbtsbad", "-", "+", "FILTER_BY_TS", "abc")


NAN = float("nan")


class TestEmptyFillAroundStoredNan:
    """A stored NaN is a sample, but it is not data as far as EMPTY is concerned.

    It does not extend the fill past the samples the query sees, whichever aggregator is used,
    and `last` looks back past it for the value a gap inherits. Expectations come from the
    reference through `diff`; the seeded case exists because these rules interact, and the
    corners were found by comparing random series rather than by reasoning about them.
    """

    @pytest.mark.parametrize(
        "samples, window",
        [
            pytest.param(((0, 5.0), (10, NAN), (100, 7.0)), (0, 200), id="nan-bucket-carries"),
            pytest.param(((0, 5.0), (10, NAN), (100, 7.0)), (50, 200), id="seed-skips-nan"),
            pytest.param(((0, 5.0), (10, NAN), (100, 7.0)), (20, 200), id="seed-skips-nan-at-edge"),
            pytest.param(((0, 5.0), (10, NAN), (100, 7.0)), (15, 200), id="nan-sample-outside-window"),
            pytest.param(((0, 5.0), (10, NAN), (100, 7.0)), (10, 200), id="first-bucket-only-nan"),
            pytest.param(((0, 5.0), (10, NAN), (100, 7.0)), (5, 200), id="window-opens-mid-bucket"),
            pytest.param(
                ((0, 5.0), (10, NAN), (20, 6.0), (30, NAN), (100, 7.0)), (40, 200), id="seed-is-latest"
            ),
            pytest.param(
                ((0, 5.0), (10, NAN), (20, 6.0), (30, NAN), (100, 7.0)), (25, 200), id="seed-held-by-run"
            ),
            pytest.param(((0, NAN), (100, 7.0)), (0, 200), id="only-nan-before"),
            pytest.param(((0, NAN), (100, 7.0)), (50, 200), id="nan-does-not-lead"),
            pytest.param(((12, 7.0), (40, NAN), (70, 6.0)), (15, 70), id="leading-run-holds-its-seed"),
        ],
    )
    def test_last_carry(self, diff, range_cmd, samples, window):
        mk_populated(diff, "r:nanlast", samples)
        diff(range_cmd, "r:nanlast", *window, "AGGREGATION", "last", 10, "EMPTY")

    @pytest.mark.parametrize("aggregator", AGGREGATORS)
    @pytest.mark.parametrize(
        "samples",
        [
            pytest.param(((0, NAN), (100, 7.0)), id="nan-before"),
            pytest.param(((0, 7.0), (100, NAN)), id="nan-after"),
            pytest.param(((0, NAN), (100, NAN)), id="nan-both-sides"),
            pytest.param(((0, NAN), (60, 1.0)), id="nan-before-a-window-sample"),
            pytest.param(((60, 1.0), (100, NAN)), id="nan-after-a-window-sample"),
            pytest.param(((0, 1.0), (100, 2.0)), id="control-values-both-sides"),
        ],
    )
    def test_nan_does_not_extend_the_fill(self, diff, range_cmd, samples, aggregator):
        mk_populated(diff, "r:nanspan", samples)
        diff(range_cmd, "r:nanspan", 50, 90, "AGGREGATION", aggregator, 10, "EMPTY")

    def test_seeded_nan_heavy_series(self, diff, range_cmd):
        rng = random.Random(1717)
        for case in range(150):
            key = f"r:nanrandom:{case}"
            timestamps = sorted(rng.sample(range(160), rng.randint(1, 9)))
            nan_chance = rng.choice((0.2, 0.5, 0.8))
            samples = [
                (ts, NAN if rng.random() < nan_chance else float(rng.randint(1, 9)))
                for ts in timestamps
            ]
            mk_populated(diff, key, samples)

            start = rng.randint(0, 150)
            filters = rng.choice(
                (
                    (),
                    ("FILTER_BY_TS", *rng.sample(timestamps, rng.randint(1, len(timestamps))), 170),
                    ("FILTER_BY_VALUE", 2, 7),
                )
            )
            diff(
                range_cmd, key, start, rng.randint(start, 170), *filters,
                "AGGREGATION", rng.choice(("last", "last", "sum", "count", "avg")),
                rng.choice((5, 10, 25)), "EMPTY",
            )


class TestReverseCountMatchesAFullRead:
    """Reverse COUNT reads only as far back as it needs, which must not change a single row."""

    SAMPLES = (
        (0, 1.0), (7, 2.0), (250, NAN), (260, 5.0), (1400, 3.0), (1410, NAN), (5000, 9.0),
        (5005, 1.0), (5999, 4.0), (6000, 0.0), (6020, 2.0),
    )

    @pytest.mark.parametrize("empty", [(), ("EMPTY",)], ids=["no-empty", "empty"])
    @pytest.mark.parametrize("aggregator", AGGREGATORS)
    def test_every_aggregator(self, diff, range_cmd, aggregator, empty):
        mk_populated(diff, "r:revtail", self.SAMPLES)
        for count in (1, 2, 3, 50):
            command = (
                range_cmd, "r:revtail", "-", "+", "COUNT", count,
                "AGGREGATION", aggregator, 100, *empty,
            )
            if is_twa_reverse(command):
                # DIV-0073: the reference's forward rows, newest first.
                forward, count = forward_form(command)
                expected = reversed_rows(diff.reference.execute_command(*forward), count)
                actual = diff.subject.execute_command(*command)
                assert not [d for d in diff_replies(
                    normalize_reply(range_cmd, expected), normalize_reply(range_cmd, actual))
                    if d.kind != "float-format"], (command, expected, actual)
            else:
                diff(*command)

    @pytest.mark.parametrize("empty", [(), ("EMPTY",)], ids=["no-empty", "empty"])
    @pytest.mark.parametrize(
        "options",
        [
            pytest.param(("ALIGN", "start"), id="align-start"),
            pytest.param(("ALIGN", "end"), id="align-end"),
            pytest.param(("ALIGN", 37), id="align-timestamp"),
            pytest.param(("BUCKETTIMESTAMP", "+"), id="timestamp-end"),
            pytest.param(("BUCKETTIMESTAMP", "~"), id="timestamp-mid"),
        ],
    )
    def test_bucket_options(self, diff, range_cmd, options, empty):
        mk_populated(diff, "r:revtailopt", self.SAMPLES)
        for start, end in ((0, 7000), (300, 5500), (5002, 6010)):
            for count in (1, 3):
                diff(
                    range_cmd, "r:revtailopt", start, end, "COUNT", count,
                    "AGGREGATION", "last", 100, *options, *empty,
                )

    def test_value_filter_that_empties_the_newest_buckets(self, diff, range_cmd):
        # A short read has to widen: nothing near the end of this series passes.
        mk_populated(diff, "r:revtailfbv", self.SAMPLES)
        for count in (1, 2, 4):
            diff(
                range_cmd, "r:revtailfbv", "-", "+", "COUNT", count,
                "FILTER_BY_VALUE", 4.5, 5.5, "AGGREGATION", "sum", 10,
            )

    def test_seeded_series(self, diff, range_cmd):
        rng = random.Random(1515)
        for case in range(120):
            key = f"r:revtailrandom:{case}"
            timestamps = sorted(rng.sample(range(3000), rng.randint(1, 30)))
            mk_populated(
                diff, key,
                [(ts, NAN if rng.random() < 0.2 else float(rng.randint(1, 9))) for ts in timestamps],
            )
            diff(
                range_cmd, key, "-", "+", "COUNT", rng.randint(1, 6),
                "AGGREGATION", rng.choice(("last", "first", "sum", "avg", "max", "count")),
                rng.choice((5, 25, 100, 500)), *rng.choice(((), ("EMPTY",))),
            )


class TestFilterByValue:
    def test_filter_by_value_basic(self, diff, range_cmd):
        mk_populated(diff, "r:fbv", BASE_SAMPLES)
        diff(range_cmd, "r:fbv", "-", "+", "FILTER_BY_VALUE", 2.0, 16.0)

    def test_filter_by_value_bounds_are_inclusive(self, diff, range_cmd):
        mk_populated(diff, "r:fbvincl", BASE_SAMPLES)
        diff(range_cmd, "r:fbvincl", "-", "+", "FILTER_BY_VALUE", 8.0, 8.0)
        diff(range_cmd, "r:fbvincl", "-", "+", "FILTER_BY_VALUE", 8.001, 15.999)

    def test_filter_by_value_min_greater_than_max(self, diff, range_cmd):
        mk_populated(diff, "r:fbvinv", BASE_SAMPLES)
        diff(range_cmd, "r:fbvinv", "-", "+", "FILTER_BY_VALUE", 100.0, 1.0)

    def test_filter_by_value_negative_and_zero(self, diff, range_cmd):
        mk_populated(diff, "r:fbvneg", [(0, -5.0), (100, 0.0), (200, 5.0)])
        diff(range_cmd, "r:fbvneg", "-", "+", "FILTER_BY_VALUE", -5.0, 0.0)
        diff(range_cmd, "r:fbvneg", "-", "+", "FILTER_BY_VALUE", 0.0, 0.0)

    def test_filter_by_value_with_aggregation(self, diff, range_cmd):
        mk_populated(diff, "r:fbvagg", BASE_SAMPLES)
        diff(
            range_cmd, "r:fbvagg", "-", "+",
            "FILTER_BY_VALUE", 1.0, 16.0, "AGGREGATION", "count", 1000,
        )

    def test_filter_by_value_missing_operand_rejected(self, diff, range_cmd):
        mk_populated(diff, "r:fbvmiss", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:fbvmiss", "-", "+", "FILTER_BY_VALUE", 1.0)

    def test_filter_by_value_invalid_operand_rejected(self, diff, range_cmd):
        mk_populated(diff, "r:fbvbad", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:fbvbad", "-", "+", "FILTER_BY_VALUE", "low", "high")

    @pytest.mark.parametrize("low", [
        "010", "0010", "09", "08", "010.5", "-010", "0x8", "+8", ".5", "5.", "0.010", "-inf",
    ])
    def test_filter_by_value_operand_forms_agree(self, diff, range_cmd, low):
        """A leading zero is decimal on both engines: `010` is 10, not octal 8."""
        mk_populated(diff, "r:fbvform", [(1, 8.0), (2, 9.0), (3, 10.0), (4, 10.5), (5, 11.0)])
        diff(range_cmd, "r:fbvform", "-", "+", "FILTER_BY_VALUE", low, "20")

    @pytest.mark.parametrize("low", ["nan", "0x", "1e", "--8", "+-8", "-+8", "1__0", "_10", "10_"])
    def test_filter_by_value_unparseable_operand_rejected(self, diff, range_cmd, low):
        mk_populated(diff, "r:fbvunp", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:fbvunp", "-", "+", "FILTER_BY_VALUE", low, "20")

    @pytest.mark.parametrize("low", ["1_0", "5m", "1k", "0b1", "0o7"])
    def test_filter_by_value_operand_superset(self, diff, range_cmd, low):
        """DIV-0066: accepted here, rejected by RTS."""
        mk_populated(diff, "r:fbvsup", BASE_SAMPLES)
        args = (range_cmd, "r:fbvsup", "-", "+", "FILTER_BY_VALUE", low, "20")
        with pytest.raises(ResponseError):
            diff.reference.execute_command(*args)
        diff.subject.execute_command(*args)

    def test_filter_by_value_hex_float_only_on_reference(self, diff, range_cmd):
        """DIV-0066, the other direction: RTS reads the C99 hex float `0x1p3` as 8."""
        mk_populated(diff, "r:fbvhex", BASE_SAMPLES)
        args = (range_cmd, "r:fbvhex", "-", "+", "FILTER_BY_VALUE", "0x1p3", "20")
        diff.reference.execute_command(*args)
        with pytest.raises(ResponseError):
            diff.subject.execute_command(*args)

    def test_filter_by_ts_and_value_combined(self, diff, range_cmd):
        mk_populated(diff, "r:fbboth", BASE_SAMPLES)
        diff(
            range_cmd, "r:fbboth", "-", "+",
            "FILTER_BY_TS", 250, 1000, 1500, "FILTER_BY_VALUE", 2.0, 8.0,
        )


class TestLatest:
    """LATEST on a compaction target with an open (unfinalized) bucket."""

    def _rule(self, diff):
        mk_series(diff, "r:latest:src")
        mk_series(diff, "r:latest:dst")
        diff("TS.CREATERULE", "r:latest:src", "r:latest:dst", "AGGREGATION", "sum", 1000)
        # Buckets [0,1000) and [1000,2000) are closed by the 2500 write; the
        # bucket containing 2500 stays open.
        for ts, value in [(0, 1.0), (500, 2.0), (1000, 4.0), (1500, 8.0), (2500, 16.0)]:
            diff("TS.ADD", "r:latest:src", ts, value)

    def test_latest_on_compaction_target(self, diff, range_cmd):
        self._rule(diff)
        diff(range_cmd, "r:latest:dst", "-", "+")
        diff(range_cmd, "r:latest:dst", "-", "+", "LATEST")

    def test_latest_is_ignored_on_a_plain_series(self, diff, range_cmd):
        mk_populated(diff, "r:latestplain", BASE_SAMPLES)
        diff(range_cmd, "r:latestplain", "-", "+", "LATEST")

    def test_latest_respects_the_range_window(self, diff, range_cmd):
        self._rule(diff)
        # The open bucket's timestamp (2000) is outside this window.
        diff(range_cmd, "r:latest:dst", 0, 1500, "LATEST")

    def test_latest_with_aggregation_on_target(self, diff, range_cmd):
        self._rule(diff)
        diff(
            range_cmd, "r:latest:dst", "-", "+",
            "LATEST", "AGGREGATION", "max", 2000,
        )

    def test_latest_on_an_inverted_window_with_retention(self, diff, range_cmd):
        """An inverted window is empty, the open bucket included, on a target with retention."""
        mk_series(diff, "r:latest3:src")
        mk_series(diff, "r:latest3:dst", "RETENTION", 100000)
        diff("TS.CREATERULE", "r:latest3:src", "r:latest3:dst", "AGGREGATION", "sum", 1000)
        # The bucket starting at 2000 stays open.
        for ts, value in [(1000, 1.0), (1500, 2.0), (2000, 4.0), (2500, 8.0)]:
            diff("TS.ADD", "r:latest3:src", ts, value)
        diff(range_cmd, "r:latest3:dst", 2000, 2000, "LATEST")
        diff(range_cmd, "r:latest3:dst", 2000, 0, "LATEST")
        diff(range_cmd, "r:latest3:dst", 2000, 1999, "LATEST")

    def test_latest_on_empty_source_bucket(self, diff, range_cmd):
        mk_series(diff, "r:latest2:src")
        mk_series(diff, "r:latest2:dst")
        diff("TS.CREATERULE", "r:latest2:src", "r:latest2:dst", "AGGREGATION", "avg", 1000)
        diff(range_cmd, "r:latest2:dst", "-", "+", "LATEST")
        diff("TS.ADD", "r:latest2:src", 100, 1.0)
        diff(range_cmd, "r:latest2:dst", "-", "+", "LATEST")


class TestOptionParsing:
    def test_option_names_are_case_insensitive(self, diff, range_cmd):
        mk_populated(diff, "r:case", BASE_SAMPLES)
        diff(range_cmd, "r:case", "-", "+", "count", 3)
        diff(range_cmd, "r:case", "-", "+", "Filter_By_Value", 1.0, 8.0)
        diff(
            range_cmd, "r:case", 0, 4000,
            "align", "-", "aggregation", "avg", 1000, "buckettimestamp", "+", "empty",
        )

    def test_duplicated_option(self, diff, range_cmd):
        """DIV-0014: neither engine errors on a repeated option; they disagree
        on which copy wins (RTS keeps the first, we keep the last)."""
        mk_populated(diff, "r:dupopt", BASE_SAMPLES)
        for args in (
            ("COUNT", 5, "COUNT", 2),
            ("AGGREGATION", "sum", 1000, "AGGREGATION", "avg", 2000),
        ):
            reference = diff.reference.execute_command(range_cmd, "r:dupopt", "-", "+", *args)
            subject = diff.subject.execute_command(range_cmd, "r:dupopt", "-", "+", *args)
            assert reference and subject, "both engines accept a repeated option"

    def test_missing_option_value(self, diff, range_cmd):
        mk_populated(diff, "r:missingval", BASE_SAMPLES)
        for tail in (["COUNT"], ["ALIGN"], ["AGGREGATION"], ["AGGREGATION", "avg"]):
            with pytest.raises(ResponseError):
                diff(range_cmd, "r:missingval", "-", "+", *tail)

    @pytest.mark.parametrize(
        "tail",
        [
            ["GARBAGE"],                    # not a token at all
            ["WITHLABELS"],                 # a real token, but not for TS.RANGE
            ["EMPTY"],                      # valid only alongside AGGREGATION
            ["BUCKETTIMESTAMP", "-"],       # ditto
        ],
    )
    def test_unknown_or_inapplicable_option_rejected(self, diff, range_cmd, tail):
        """DIV-0015: we reject what RTS 8.10 silently ignores.

        RTS's range parser drops trailing tokens it does not recognize or can
        not apply — `TS.RANGE k - + GARBAGE` returns samples. We reject them.
        Per-engine assertions because this is an over-strict rejection, and the
        registry can only scope it by a regex broad enough to mask real
        regressions in the same delta class.
        """
        mk_populated(diff, "r:unknownopt", BASE_SAMPLES)
        diff.reference.execute_command(range_cmd, "r:unknownopt", "-", "+", *tail)
        with pytest.raises(ResponseError):
            diff.subject.execute_command(range_cmd, "r:unknownopt", "-", "+", *tail)

    def test_missing_required_args(self, diff, range_cmd):
        mk_populated(diff, "r:arity", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:arity")
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:arity", "-")

    def test_invalid_timestamp_bounds(self, diff, range_cmd):
        mk_populated(diff, "r:badts", BASE_SAMPLES)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:badts", "not-a-ts", "+")
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:badts", "-", "not-a-ts")
        # A bare negative integer is an absolute timestamp, and rejected as one
        # — not silently reinterpreted as a relative "1000ms ago" offset.
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:badts", -1000, 1000)
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:badts", "-", -5)

    def test_relative_and_now_bounds_are_an_accepted_input_superset(self, diff, range_cmd):
        """DIV-0013: we accept range bounds RTS rejects.

        `*` (now) and unit-suffixed offsets (`-1h`) are deliberate extensions to
        the bound grammar; RTS 8.10 answers both with "wrong fromTimestamp".
        Asserted per-engine because plan §5.2 makes an accepted-input superset
        non-registrable — the harness hard-fails it through `diff` by design, so
        this test states the gap explicitly instead of hiding it.
        """
        mk_populated(diff, "r:super", BASE_SAMPLES)
        for bound in ("*", "-1h"):
            with pytest.raises(ResponseError):
                diff.reference.execute_command(range_cmd, "r:super", bound, "+")
            diff.subject.execute_command(range_cmd, "r:super", bound, "+")

    def test_full_option_combination(self, diff, range_cmd):
        mk_populated(diff, "r:combo", BASE_SAMPLES)
        # ALIGN start needs an explicit start bound (both engines enforce that).
        diff(
            range_cmd, "r:combo", 0, 4000,
            "FILTER_BY_TS", 0, 250, 750, 1000, 1500, 3000, 3999, 4000,
            "FILTER_BY_VALUE", 1.0, 64.0,
            "COUNT", 4,
            "ALIGN", "start",
            "AGGREGATION", "avg", 1000,
            "BUCKETTIMESTAMP", "~",
            "EMPTY",
        )


class TestKeyStates:
    def test_missing_key(self, diff, range_cmd):
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:nonexistent", "-", "+")

    def test_wrongtype(self, diff, range_cmd):
        diff("SET", "r:string", "hello")
        with pytest.raises(ResponseError):
            diff(range_cmd, "r:string", "-", "+")

    def test_empty_series(self, diff, range_cmd):
        mk_series(diff, "r:emptyseries")
        diff(range_cmd, "r:emptyseries", "-", "+")
        diff(range_cmd, "r:emptyseries", "-", "+", "COUNT", 5)
        diff(range_cmd, "r:emptyseries", "-", "+", "AGGREGATION", "avg", 1000)
        diff(range_cmd, "r:emptyseries", "-", "+", "AGGREGATION", "avg", 1000, "EMPTY")

    def test_single_sample_series(self, diff, range_cmd):
        mk_populated(diff, "r:single", [(1000, 42.0)])
        diff(range_cmd, "r:single", "-", "+")
        for agg in ("avg", "count", "std.s", "var.s"):
            diff(range_cmd, "r:single", "-", "+", "AGGREGATION", agg, 1000)


class TestValueFormatting:
    """Float formatting is the classic divergence source (plan §5.1, §11)."""

    def test_special_values(self, diff, range_cmd):
        mk_populated(
            diff, "r:floats",
            [
                (0, 0.0),
                (100, -0.0),
                (200, 1e-300),
                (300, 1e300),
                (400, 0.1),
                (500, 1.0 / 3.0),
                (600, 123456789.000001),
                (700, -1.5e-8),
            ],
        )
        diff(range_cmd, "r:floats", "-", "+")

    def test_aggregation_produces_repeating_decimals(self, diff, range_cmd):
        mk_populated(diff, "r:repeating", [(0, 1.0), (1, 1.0), (2, 2.0)])
        diff(range_cmd, "r:repeating", "-", "+", "AGGREGATION", "avg", 1000)


class TestAggregationOverflow:
    """DIV-0022: the variance/stddev family overflows to NaN on RTS for huge magnitudes.

    Pinned per-engine instead of via `diff`, because the only registry regex that could
    cover it ("reference='NaN' subject=<n>") would also absorb a real aggregation bug
    returning a number where RTS returns NaN (plan §5.3; see tests/compat/README.md
    "Divergences the registry can not express").
    """

    # sqrt(DBL_MAX) ~= 1.34e154: above this, RTS's naive sum-of-squares overflows to
    # +Inf and the Inf - Inf term yields NaN.
    VARIANCE_AGGREGATORS = ("std.p", "std.s", "var.p", "var.s")

    @pytest.mark.parametrize("agg", ("std.p", "var.p"))
    def test_variance_family_overflows_on_rts(self, diff, agg):
        """A single sample has zero variance; RTS reports NaN once x**2 overflows."""
        for client in (diff.reference, diff.subject):
            client.execute_command("TS.CREATE", "r:ovf")
            client.execute_command("TS.ADD", "r:ovf", 0, "1.7976931348623157e308")

        ref = diff.reference.execute_command(
            "TS.RANGE", "r:ovf", "-", "+", "AGGREGATION", agg, 500
        )
        sub = diff.subject.execute_command(
            "TS.RANGE", "r:ovf", "-", "+", "AGGREGATION", agg, 500
        )
        assert float(ref[0][1]) != float(ref[0][1]), f"expected RTS NaN, got {ref!r}"
        assert float(sub[0][1]) == 0.0, f"expected a correct 0.0, got {sub!r}"

    @pytest.mark.parametrize("agg", ("std.p", "var.p"))
    def test_below_the_overflow_boundary_agrees(self, diff, agg):
        """1e150 squares to 1e300 (finite), so both engines agree — this is the delta
        class DIV-0022 must not be allowed to mask."""
        mk_populated(diff, "r:safe", [(0, 1e150)])
        diff("TS.RANGE", "r:safe", "-", "+", "AGGREGATION", agg, 500)

    def test_non_variance_aggregators_agree_at_dbl_max(self, diff):
        """avg/sum/min/max do not accumulate squares, so a single DBL_MAX sample is fine
        on both. Scoped to overflow: it does NOT mean sum/avg agree at these magnitudes
        generally — a bucket that mixes them diverges (DIV-0039, TestSumAvgAccumulation)."""
        mk_populated(diff, "r:big", [(0, 1.7976931348623157e308)])
        for agg in ("avg", "sum", "min", "max", "count", "first", "last"):
            diff("TS.RANGE", "r:big", "-", "+", "AGGREGATION", agg, 500)


def _samples(row):
    """The sample list of a GROUPBY row, under either protocol.

    RESP2 gives [label, labels, samples]; RESP3 a map whose value is
    [labels, reducers, sources, samples]. Samples are last in both.
    """
    return row[-1]


class TestSumAvgAccumulation:
    """DIV-0039: sum/avg over a bucket that mixes magnitudes.

    We accumulate with compensated (Neumaier) summation; RTS adds naively left to right,
    absorbing the small terms into the rounding of the large ones. Once the large terms
    cancel, RTS is left with the absorption error rather than the small terms.

    Pinned per-engine instead of via `diff` because no registry regex can express it: the
    total-cancellation shape ("reference='0' subject=<n>") is already claimed by
    DIV-0024/DIV-0026 for the variance family, and the partial-cancellation shape
    (reference non-zero but wrong) would need a rule loose enough to absorb any value
    delta on the command (plan §5.3; see tests/compat/README.md "Divergences the registry
    can not express").
    """

    # Same double in magnitude with opposite signs, plus a term far below both. The exact
    # sum is 1; the naive running sum absorbs the 1 into 1e150's rounding, then cancels.
    CANCELLING = ("-9.999999999999999e149", "1", "1e150")

    def _fill(self, diff, key, values):
        for client in (diff.reference, diff.subject):
            client.execute_command("TS.CREATE", key)
            for ts, value in enumerate(values):
                client.execute_command("TS.ADD", key, ts, value)

    @pytest.mark.parametrize("agg,expected", (("sum", 1.0), ("avg", 1.0 / 3.0)))
    def test_total_cancellation_zeroes_the_bucket_on_rts(self, diff, agg, expected):
        """RTS loses the surviving term entirely and reports exactly 0."""
        self._fill(diff, f"r:cancel:{agg}", self.CANCELLING)
        query = ("TS.RANGE", f"r:cancel:{agg}", "-", "+", "AGGREGATION", agg, 1000)
        ref = diff.reference.execute_command(*query)
        sub = diff.subject.execute_command(*query)
        assert float(ref[0][1]) == 0.0, f"expected RTS 0, got {ref!r}"
        assert float(sub[0][1]) == pytest.approx(expected), f"got {sub!r}"

    def test_partial_cancellation_leaves_rts_a_non_zero_wrong_value(self, diff):
        """The shape no registry entry covers, and the reason DIV-0039 is
        documentation_only: RTS returns the absorption error, not 0, so a
        `reference='0'` rule would not match it and a looser one would absorb
        every value delta on TS.RANGE. Ordinary magnitudes are enough here —
        a millisecond added to a 1e6 counter."""
        self._fill(diff, "r:partial", ("1e6", "0.001", "-1e6"))
        query = ("TS.RANGE", "r:partial", "-", "+", "AGGREGATION", "sum", 1000)
        ref = float(diff.reference.execute_command(*query)[0][1])
        sub = float(diff.subject.execute_command(*query)[0][1])
        assert sub == 0.001, f"expected the exact surviving term, got {sub!r}"
        assert ref != 0.0, "this case is the *partial* shape; 0 means it stopped being it"
        assert ref != sub, f"expected RTS to differ, got {ref!r}"

    def test_groupby_reduce_diverges_the_same_way(self, diff):
        """The shrunk fuzzer reproducer: one series per value, grouped into one bucket."""
        for client in (diff.reference, diff.subject):
            for i, value in enumerate(self.CANCELLING):
                client.execute_command("TS.CREATE", f"r:g{i}", "LABELS", "metric", "grp")
                client.execute_command("TS.ADD", f"r:g{i}", 0, value)

        query = ("TS.MRANGE", "-", "+", "FILTER", "metric=grp",
                 "GROUPBY", "metric", "REDUCE", "sum")
        ref = diff.reference.execute_command(*query)
        sub = diff.subject.execute_command(*query)
        ref_rows = list(ref.values()) if isinstance(ref, dict) else ref
        sub_rows = list(sub.values()) if isinstance(sub, dict) else sub
        assert float(_samples(ref_rows[0])[0][1]) == 0.0, f"expected RTS 0, got {ref!r}"
        assert float(_samples(sub_rows[0])[0][1]) == 1.0, f"got {sub!r}"

    def test_compaction_destination_diverges_the_same_way(self, diff):
        """The second route into a reply: the rule's own accumulator, not the read path."""
        for client in (diff.reference, diff.subject):
            client.execute_command("TS.CREATE", "r:src")
            client.execute_command("TS.CREATE", "r:dst")
            client.execute_command("TS.CREATERULE", "r:src", "r:dst",
                                   "AGGREGATION", "sum", 1000)
            for ts, value in enumerate(self.CANCELLING):
                client.execute_command("TS.ADD", "r:src", ts, value)
            client.execute_command("TS.ADD", "r:src", 5000, 0)  # close the bucket

        ref = diff.reference.execute_command("TS.RANGE", "r:dst", "-", "+")
        sub = diff.subject.execute_command("TS.RANGE", "r:dst", "-", "+")
        assert float(ref[0][1]) == 0.0, f"expected RTS 0, got {ref!r}"
        assert float(sub[0][1]) == 1.0, f"got {sub!r}"

    def test_our_result_does_not_depend_on_sample_order(self, diff):
        """Compensation, not ordering, is the root cause: Neumaier gives 1 for every
        permutation, while the naive sum gives 0 for four of the six and 1 for two. A
        naive accumulator could not be 'matched' stably even if we wanted to."""
        for i, perm in enumerate(itertools.permutations(self.CANCELLING)):
            key = f"r:perm{i}"
            diff.subject.execute_command("TS.CREATE", key)
            for ts, value in enumerate(perm):
                diff.subject.execute_command("TS.ADD", key, ts, value)
            got = diff.subject.execute_command(
                "TS.RANGE", key, "-", "+", "AGGREGATION", "sum", 1000
            )
            assert float(got[0][1]) == 1.0, f"permutation {perm} gave {got!r}"

    @pytest.mark.parametrize("agg", ("sum", "avg"))
    def test_well_conditioned_buckets_agree(self, diff, agg):
        """The delta class DIV-0039 must not be allowed to mask: without a magnitude mix
        there is nothing to absorb, and the engines must agree exactly. This is also the
        property fuzz_strategies.WELL_CONDITIONED_VALUES relies on."""
        mk_populated(diff, f"r:wc:{agg}", [(0, 10.0), (1, -5.0), (2, 2.0), (3, -1.0)])
        diff("TS.RANGE", f"r:wc:{agg}", "-", "+", "AGGREGATION", agg, 1000)


class TestEmptyFillSpan:
    """The span `EMPTY` fills: the query window clipped to the series' own extent.

    A bucket is reported iff it falls inside both, so the fill runs past the samples the
    query saw whenever the series continues beyond the window — and stops at the data
    otherwise. Every case here agrees with RedisTimeSeries 8.10 and is diffed as such;
    the one state that does not is pinned separately in TestEmptyFillDivergence.
    """

    @pytest.mark.parametrize("bucket_ts", ("-", "+", "~"))
    def test_fill_reaches_the_window_end_when_data_continues(self, diff, range_cmd, bucket_ts):
        """The window ends mid-series: the bucket after the last in-window sample is still
        reported, because the series has data beyond the window."""
        mk_populated(diff, "r:fill:end", [(0, 0.0), (501, 7.0)])
        diff(range_cmd, "r:fill:end", 0, 500, "AGGREGATION", "min", 500,
             "BUCKETTIMESTAMP", bucket_ts, "EMPTY")

    def test_fill_stops_at_the_data_when_the_window_runs_past_it(self, diff, range_cmd):
        """Mirror image: nothing beyond the last sample, so the fill stops there however
        far the window reaches."""
        mk_populated(diff, "r:fill:past", [(0, 0.0), (501, 7.0)])
        diff(range_cmd, "r:fill:past", 0, 9000, "AGGREGATION", "min", 500, "EMPTY")
        diff(range_cmd, "r:fill:past", 0, 9000, "AGGREGATION", "sum", 500, "EMPTY")

    def test_fill_reaches_the_window_start_when_data_precedes_it(self, diff, range_cmd):
        """Leading side of the same rule."""
        mk_populated(diff, "r:fill:lead", [(0, 1.0), (5000, 2.0)])
        diff(range_cmd, "r:fill:lead", 2000, 3000, "AGGREGATION", "min", 1000, "EMPTY")
        # ...and stops at the first sample when the window opens before the series.
        diff(range_cmd, "r:fill:lead", 0, 9000, "AGGREGATION", "min", 1000, "EMPTY")

    def test_window_that_is_a_pure_gap_is_reported(self, diff, range_cmd):
        """No sample inside the window at all: still reported, as one run of empty
        buckets, because data exists on both sides."""
        mk_populated(diff, "r:fill:gap", [(1000, 1.0), (5000, 2.0)])
        diff(range_cmd, "r:fill:gap", 2000, 3000, "AGGREGATION", "min", 1000, "EMPTY")
        diff(range_cmd, "r:fill:gap", 2000, 3000, "AGGREGATION", "last", 1000, "EMPTY")

    def test_window_outside_the_extent_reports_nothing(self, diff, range_cmd):
        """Past either edge there is no intersection, so nothing is reported — the case
        that keeps the rule from degenerating into "fill the whole window"."""
        mk_populated(diff, "r:fill:outside", [(1000, 1.0), (5000, 2.0)])
        diff(range_cmd, "r:fill:outside", 0, 999, "AGGREGATION", "min", 1000, "EMPTY")
        diff(range_cmd, "r:fill:outside", 5001, 9000, "AGGREGATION", "min", 1000, "EMPTY")

    def test_the_window_edge_bucket_boundary(self, diff, range_cmd):
        """A bucket starting exactly on the window end is reported; one starting past it
        is not. Off-by-one on either side changes the row count."""
        mk_populated(diff, "r:fill:edge", [(300, 1.0), (5000, 7.0)])
        for end in (749, 750, 1249, 1250, 1251):
            diff(range_cmd, "r:fill:edge", 300, end, "ALIGN", 250,
                 "AGGREGATION", "min", 500, "EMPTY")

    def test_filters_decide_which_samples_bound_the_fill(self, diff, range_cmd):
        """The extent is measured over the samples that pass the query's filters, so a
        filter that removes the data beyond the window pulls the fill back in — and one
        that leaves it lets the fill reach the window edge."""
        mk_populated(diff, "r:fill:filter", [(0, 0.0), (501, 99.0)])
        # 99 fails the filter: nothing passes beyond the window, so no trailing bucket.
        diff(range_cmd, "r:fill:filter", 0, 500, "AGGREGATION", "min", 500, "EMPTY",
             "FILTER_BY_VALUE", 0, 10)
        # ...and it passes with a wider filter, so the trailing bucket comes back.
        diff(range_cmd, "r:fill:filter", 0, 500, "AGGREGATION", "min", 500, "EMPTY",
             "FILTER_BY_VALUE", 0, 100)
        # FILTER_BY_TS is bounded by the window, so nothing outside it can pass.
        diff(range_cmd, "r:fill:filter", 0, 500, "AGGREGATION", "min", 500, "EMPTY",
             "FILTER_BY_TS", 0)

    def test_no_in_window_sample_passes_the_filter(self, diff, range_cmd):
        """A filter that empties the window suppresses the reply entirely, even though
        the unfiltered series has data on both sides of it."""
        mk_populated(diff, "r:fill:nofilter", [(0, 99.0), (501, 0.0)])
        diff(range_cmd, "r:fill:nofilter", 0, 500, "AGGREGATION", "min", 500, "EMPTY",
             "FILTER_BY_VALUE", 0, 1)

    def test_retention_bounds_the_extent(self, diff, range_cmd):
        """Trimmed samples are not part of the extent, so they cannot anchor a fill."""
        for client in (diff.reference, diff.subject):
            client.execute_command("TS.CREATE", "r:fill:ret", "RETENTION", 2000)
            client.execute_command("TS.ADD", "r:fill:ret", 1000, 1.0)
            client.execute_command("TS.ADD", "r:fill:ret", 5000, 2.0)
        diff(range_cmd, "r:fill:ret", 0, 9000, "AGGREGATION", "min", 1000, "EMPTY")

    def test_empty_series_reports_nothing(self, diff, range_cmd):
        mk_series(diff, "r:fill:none")
        diff(range_cmd, "r:fill:none", 0, 5000, "AGGREGATION", "min", 1000, "EMPTY")


class TestEmptyFillDivergence:
    """DIV-0054: an `ALIGN` offset that is not a multiple of the bucket duration puts a
    bucket boundary below timestamp 0, and there the reference suppresses the leading and
    trailing fill. Asserted per engine — the delta is a plain row-count difference, which
    no registry regex could scope without also absorbing real bugs.
    """

    SAMPLES = [(0, 0.0), (501, 7.0)]
    QUERY = (0, 500, "ALIGN", 250, "AGGREGATION", "min", 500, "EMPTY")

    def test_forward_fill_is_suppressed_on_a_negative_grid(self, diff):
        mk_populated(diff, "r:neg:grid", self.SAMPLES)
        reference = diff.reference.execute_command("TS.RANGE", "r:neg:grid", *self.QUERY)
        subject = diff.subject.execute_command("TS.RANGE", "r:neg:grid", *self.QUERY)
        assert [row[0] for row in reference] == [0], reference
        assert [row[0] for row in subject] == [0, 250], subject

    def test_the_reference_reports_that_bucket_in_reverse(self, diff):
        """What makes it a self-contradiction rather than a rule: RTS's own reverse reply
        returns the bucket its forward reply dropped, and we agree with the reverse one."""
        mk_populated(diff, "r:neg:rev", self.SAMPLES)
        for client in (diff.reference, diff.subject):
            rows = client.execute_command("TS.REVRANGE", "r:neg:rev", *self.QUERY)
            assert [row[0] for row in rows] == [250, 0], rows

    def test_the_reference_reports_that_bucket_when_it_holds_a_sample(self, diff):
        """And the same forward query returns it as soon as the bucket is not empty, so
        the omission is about the fill, not about the bucket being out of range."""
        mk_populated(diff, "r:neg:data", [(0, 0.0), (300, 5.0), (501, 7.0)])
        diff("TS.RANGE", "r:neg:data", *self.QUERY)

    def test_twa_follows_the_same_fill(self, diff):
        """The `twa` engine reports the same edge bucket, with its interpolated value, in
        both directions; the reference drops it going forward only."""
        mk_populated(diff, "r:neg:twa", self.SAMPLES)
        query = (*self.QUERY[:5], "twa", *self.QUERY[6:])
        reference = diff.reference.execute_command("TS.RANGE", "r:neg:twa", *query)
        subject = diff.subject.execute_command("TS.RANGE", "r:neg:twa", *query)
        assert [row[0] for row in reference] == [0], reference
        assert [row[0] for row in subject] == [0, 250], subject
        for client in (diff.reference, diff.subject):
            rows = client.execute_command("TS.REVRANGE", "r:neg:twa", *query)
            assert [row[0] for row in rows] == [250, 0], rows

    def test_non_negative_grids_agree(self, diff, range_cmd):
        """The boundary of the divergence: shift the same data off timestamp 0 and the
        aligned grid stays non-negative, where the engines agree exactly."""
        mk_populated(diff, "r:neg:shifted", [(300, 0.0), (801, 7.0)])
        diff(range_cmd, "r:neg:shifted", 300, 800, "ALIGN", 250,
             "AGGREGATION", "min", 500, "EMPTY")
