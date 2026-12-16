"""TWA is temporal per-series aggregation; REDUCE combines its resulting cells."""
import itertools

import pytest
from valkey.exceptions import ResponseError

from compat_helpers import mk_populated


@pytest.mark.parametrize("reducer", ["sum", "avg", "min", "max", "count", "countnan"])
def test_twa_then_cross_series_reduce(diff, reducer):
    mk_populated(diff, "twa:group:a",
                 [(0, 1), (9, 9), (15, "NaN"), (21, 21), (29, "NaN")],
                 "LABELS", "fleet", "a")
    mk_populated(diff, "twa:group:b",
                 [(0, 2), (9, "NaN"), (15, "NaN"), (21, 42), (29, 58)],
                 "LABELS", "fleet", "a")
    for command, bounds, empty, columns, count in itertools.product(
        ("TS.MRANGE", "TS.MREVRANGE"),
        (("-", "+"), (5, 24), (10, 19)),
        ((), ("EMPTY",)),
        ("twa",),
        ((), ("COUNT", 1)),
    ):
        diff(command, *bounds, *count, "AGGREGATION", columns, 10, *empty,
             "FILTER", "fleet=a", "GROUPBY", "fleet", "REDUCE", reducer)


def test_twa_is_not_a_cross_series_reducer(diff):
    mk_populated(diff, "twa:group:a", [(0, 1)], "LABELS", "fleet", "a")
    with pytest.raises(ResponseError):
        diff("TS.MRANGE", "-", "+", "FILTER", "fleet=a",
             "GROUPBY", "fleet", "REDUCE", "twa")
