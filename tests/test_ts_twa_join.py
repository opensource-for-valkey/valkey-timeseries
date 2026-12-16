"""A scalar JOIN timeline has the same TWA as its materialized time series."""
import itertools
import math

import pytest

from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase


class TestTWAJoin(ValkeyTimeSeriesTestCaseBase):
    @pytest.mark.parametrize("kind", [
        ("INNER",), ("LEFT",), ("RIGHT",), ("FULL",), ("SEMI",), ("ANTI",),
        ("ASOF", "PREVIOUS"), ("ASOF", "NEXT", 20),
        ("ASOF", "NEAREST", 20, "ALLOW_EXACT_MATCH", "false"),
    ])
    @pytest.mark.parametrize("filters", [
        (), ("FILTER_BY_VALUE", 0, 30), ("FILTER_BY_TS", 0, 10, 20, 30, 100, 200),
    ])
    def test_twa_matches_materialized_scalar_timeline(self, kind, filters):
        left = [(0, 1), (9, 9), (10, "NaN"), (20, 20), (30, 30), (100, 10), (200, 20)]
        right = [(0, 2), (10, 5), (15, 15), (20, "NaN"), (30, 40), (100, 20), (200, 40)]
        for key, points in [("twa:join:left", left), ("twa:join:right", right)]:
            self.client.execute_command("TS.CREATE", key)
            for timestamp, value in points:
                self.client.execute_command("TS.ADD", key, timestamp, value)
        transform = () if kind[0] in ("SEMI", "ANTI") else ("REDUCE", "sum")
        base = ("TS.JOIN", "twa:join:left", "twa:join:right")
        derived = self.client.execute_command(*base, "-", "+", *kind, *filters, *transform)
        self.client.execute_command("TS.CREATE", "twa:join:derived")
        for row in derived:
            timestamp, value = row[0] if not transform else row
            value = "NaN" if math.isnan(float(value)) else value
            self.client.execute_command("TS.ADD", "twa:join:derived", timestamp, value)
        for bounds, empty, count in itertools.product(
            (("-", "+"), (7, 24), (80, 150), (100, 100)),
            ((), ("EMPTY",)), ((), ("COUNT", 1)),
        ):
            aggregation = ("AGGREGATION", "twa", 10, "ALIGN", 3,
                           "BUCKETTIMESTAMP", "~", *empty, *count)
            actual = self.client.execute_command(
                *base, *bounds, *kind, *filters, *transform, *aggregation)
            expected = self.client.execute_command(
                "TS.RANGE", "twa:join:derived", *bounds, *aggregation)
            assert len(actual) == len(expected), (bounds, empty, count, actual, expected)
            for (a_timestamp, a_value), (e_timestamp, e_value) in zip(actual, expected):
                assert a_timestamp == e_timestamp
                assert float(a_value) == pytest.approx(float(e_value), nan_ok=True)
