"""Clean-room streaming parity and narrowly pinned mutation cache differences."""
import itertools
import math
import random

import pytest

from compat_helpers import mk_series
from test_compat_twa_nan import _compare_batch


def rule(diff, prefix, width=10, alignment=0, retention=0):
    source, destination = prefix + ":source", prefix + ":destination"
    diff("TS.CREATE", source, "RETENTION", retention, "CHUNK_SIZE", 4096,
         "ENCODING", "COMPRESSED", "DUPLICATE_POLICY", "LAST")
    mk_series(diff, destination)
    diff("TS.CREATERULE", source, destination, "AGGREGATION", "twa", width, alignment)
    return source, destination


@pytest.mark.parametrize("alignment", [0, 3, 25])
def test_streaming_placement_matrix(diff, alignment):
    for index, states in enumerate(itertools.product(("absent", "nan", "real"), repeat=6)):
        source, dest = rule(diff, f"twa:stream:{index}", alignment=alignment)
        writes = [(t, "NaN" if state == "nan" else value)
                  for t, value, state in zip(
                      (0, 2, 8, 12, 18, 22), (1, 9, -5, 13, 3, 37), states)
                  if state != "absent"] + [(28, 28), (42, 42)]
        commands = []
        for timestamp, value in writes:
            commands.extend([
                ("TS.ADD", source, timestamp, value),
                ("TS.RANGE", dest, "-", "+"),
                ("TS.GET", dest, "LATEST"),
                ("TS.REVRANGE", dest, "-", "+", "LATEST", "COUNT", 1),
            ])
        _compare_batch(diff, commands, writes)


def test_streaming_randomized_retention_and_alignment(diff):
    rng = random.Random(812639)
    for index in range(100):
        width = rng.choice((1, 2, 3, 5, 10, 17, 25, 50))
        source, dest = rule(diff, f"twa:random:{index}", width,
                            rng.randrange(100), rng.choice((0, 10, 50)))
        timestamp = rng.randrange(100)
        for _ in range(30):
            timestamp += rng.randrange(1, 101)
            value = "NaN" if rng.random() < .5 else rng.randrange(-20, 21)
            diff("TS.ADD", source, timestamp, value)
            diff("TS.RANGE", dest, "-", "+")
            diff("TS.GET", dest, "LATEST")


@pytest.mark.parametrize("points,subject_value", [
    ([(14, 14)], 14.0), ([(14, 14), (16, 16)], 15.0),
])
def test_div0071_noop_deletion_preserves_subject_integral(diff, points, subject_value):
    source, dest = rule(diff, "twa:noop")
    for timestamp, value in points:
        diff("TS.ADD", source, timestamp, value)
    diff("TS.DEL", source, 0, 10)
    subject = diff.subject.execute_command("TS.GET", dest, "LATEST")
    reference = diff.reference.execute_command("TS.GET", dest, "LATEST")
    assert int(subject[0]) == int(reference[0]) == 10
    assert float(subject[1]) == subject_value
    if len(points) == 1:
        assert math.isnan(float(reference[1]))
    else:
        assert float(reference[1]) == pytest.approx(1.976436865040309e+19, rel=1e-5)


def test_div0071_correction_reuses_bucket_math(diff):
    source, dest = rule(diff, "twa:correct")
    for timestamp, value in [(2, 2), (8, "NaN"), (12, 12), (12, 120)]:
        diff("TS.ADD", source, timestamp, value)
    subject = diff.subject.execute_command("TS.GET", dest, "LATEST")
    reference = diff.reference.execute_command("TS.GET", dest, "LATEST")
    assert int(subject[0]) == int(reference[0]) == 10
    assert float(subject[1]) == pytest.approx(108.2)
    assert math.isnan(float(reference[1]))
    assert float(diff.subject.execute_command("TS.RANGE", dest, "-", "+")[0][1]) == pytest.approx(49.2)
    assert float(diff.reference.execute_command("TS.RANGE", dest, "-", "+")[0][1]) == 6.0


def test_div0071_empty_source_clears_publication_eligibility(diff):
    source, dest = rule(diff, "twa:empty")
    diff("TS.ADD", source, 11, 11)
    diff("TS.DEL", source, 0, 30)
    for timestamp in (16, 24):
        diff("TS.ADD", source, timestamp, "NaN")
    assert diff.subject.execute_command("TS.RANGE", dest, "-", "+") == []
    reference = diff.reference.execute_command("TS.RANGE", dest, "-", "+")
    assert len(reference) == 1
    assert int(reference[0][0]) == 10 and float(reference[0][1]) == 0.0


def test_del_rebuilds_a_retained_bucket_without_its_expired_predecessor(diff):
    """Bucket 100 is inside the retention window (floor 90), but the sample at 80 that it carried
    in is not. Both engines accept the delete and rebuild the bucket from what the source holds,
    so it equals the source's own `TS.RANGE ... AGGREGATION twa`."""
    source, dest = rule(diff, "twa:expired-carry", width=100, retention=120)
    for timestamp, value in ((80, 10), (120, 20), (190, 30), (210, 40)):
        diff("TS.ADD", source, timestamp, value)
    diff("TS.RANGE", dest, "-", "+")
    assert diff("TS.DEL", source, 120, 120) == 1
    rebuilt = diff("TS.RANGE", dest, 100, 199)
    assert [(int(ts), float(value)) for ts, value in rebuilt] == [(100, 32.5)]
    assert diff("TS.RANGE", source, "-", "+", "AGGREGATION", "twa", 100)[:1] == rebuilt


def test_rule_on_a_populated_source_starts_with_its_first_write(diff):
    """docs/commands/ts.createrule.md: a `twa` rule starts with the first write after it is
    created. Its first bucket has no incoming segment from older samples, on both engines,
    so it can differ from the source's own `TS.RANGE ... AGGREGATION twa`."""
    source, dest = "twa:populated:source", "twa:populated:destination"
    mk_series(diff, source)
    mk_series(diff, dest)
    diff("TS.MADD", source, 1, 0, source, 5, 10)
    diff("TS.CREATERULE", source, dest, "AGGREGATION", "twa", 10)
    for timestamp, value in ((15, 20), (25, 0)):
        diff("TS.ADD", source, timestamp, value)
        diff("TS.RANGE", dest, "-", "+")
        diff("TS.GET", dest, "LATEST")
    diff("TS.RANGE", source, "-", "+", "AGGREGATION", "twa", 10)
    rows = lambda *command: [[int(t), float(v)] for t, v in diff.subject.execute_command(*command)]
    assert rows("TS.RANGE", dest, "-", "+") == [[10, 15.0]]
    assert [10, 16.25] in rows("TS.RANGE", source, "-", "+", "AGGREGATION", "twa", 10)
