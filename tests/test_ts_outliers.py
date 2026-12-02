import math
import select
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from typing import List, Any

import pytest
from valkey import ResponseError, StrictValkey

from outlier_result import AnomalyEntry, AnomalyMethod, TSOutliersFullResult, TSOutliersCleanedResult
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase, ValkeyTimeSeriesTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import *


def create_normal_series(client, key, start_time=1000, count=100):
    """Create a time series with normal data points."""
    for i in range(count):
        client.execute_command(
            'TS.ADD', key, start_time + i * 1000,
            math.sin(i * 0.1)
        )
    return start_time, count


def create_series_with_outliers(client, key, start_time=1000):
    """Create a time series with clear outliers."""
    values = [1.0, 2.0, 1.5, 2.2, 1.8, 10.0, 2.1, 1.9, 1.7, 50.0]
    for i, val in enumerate(values):
        client.execute_command(
            'TS.ADD', key, start_time + i * 1000, val
        )
    return start_time, len(values)


# Above the inline limit for lightweight methods, so the detection runs on the analysis lane.
BACKGROUND_SAMPLE_COUNT = 6000

MAX_SAMPLES_CONFIG = 'ts.ts-outliers-max-samples'


def create_background_sized_series(client, key):
    """A series large enough for the analysis lane, with one clear outlier in the middle."""
    pipe = client.pipeline(transaction=False)
    for i in range(BACKGROUND_SAMPLE_COUNT):
        value = 50.0 if i == BACKGROUND_SAMPLE_COUNT // 2 else math.sin(i * 0.1)
        pipe.execute_command('TS.ADD', key, 1000 + i * 1000, value)
    pipe.execute()


def resp_command(*args) -> bytes:
    """The wire form of a command, for a connection that does not wait for its reply."""
    parts = [str(arg).encode() for arg in args]
    return b''.join([f'*{len(parts)}\r\n'.encode()]
                    + [f'${len(part)}\r\n'.encode() + part + b'\r\n' for part in parts])


def create_dense_chunk_series(client, key):
    """A series whose samples all sit in one chunk, more of them than the inline limit."""
    client.execute_command('TS.CREATE', key, 'CHUNK_SIZE', 1048576)
    create_background_sized_series(client, key)
    info = client.execute_command('TS.INFO', key)
    fields = dict(zip(info[::2], info[1::2]))
    assert fields.get(b'chunkCount', fields.get('chunkCount')) == 1


def convert_anomaly_entries(result: List[Any]) -> list[AnomalyEntry]:
    """Convert raw TS.OUTLIERS result to a list of AnomalyEntry."""
    entries = []
    result = result or []
    for entry in result:
        entry = AnomalyEntry.parse(entry)
        entries.append(entry)
    return entries


class TestOutliersMethods(ValkeyTimeSeriesTestCaseBase):
    """Test different outlier detection methods."""

    def test_outliers_empty_series(self):
        """Test outlier detection on empty series."""
        key = 'test:outliers:empty'
        self.client.execute_command('TS.CREATE', key)

        with pytest.raises(Exception) as exc_info:
            self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore')
        assert 'insufficient data' in str(exc_info.value).lower()

    def test_auto_seasonality_on_three_samples_does_not_panic(self):
        """Auto seasonality treats a three-sample range as having no period."""
        key = 'test:outliers:seasonality:auto:three_samples'
        for i, value in enumerate((1.0, 2.0, 1.0)):
            self.client.execute_command('TS.ADD', key, 1000 + i * 1000, value)

        result = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+',
            'OUTPUT', 'full', 'METHOD', 'zscore', 'SEASONALITY', 'auto',
        )

        assert len(TSOutliersFullResult.parse(result).samples) == 3

    def test_outliers_without_method_defaults_to_zscore(self):
        key = 'test:outliers:default_method'
        create_series_with_outliers(self.client, key)
        plain = self.client.execute_command('TS.OUTLIERS', key, '-', '+')
        explicit = self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore', 'THRESHOLD', 3.0)
        assert plain == explicit

        # FULL output carries every score and the method name, so a different default would show.
        plain_full = self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'OUTPUT', 'full')
        explicit_full = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+', 'OUTPUT', 'full', 'METHOD', 'zscore', 'THRESHOLD', 3.0)
        assert plain_full == explicit_full
        assert TSOutliersFullResult.parse(plain_full).method == AnomalyMethod.ZSCORE

    def test_auto_seasonality_with_a_gap_is_documented_as_compressed(self):
        """Review Focus 1: a NaN gap closes up before decomposition; the reply must still have one entry per sample."""
        key = 'test:outliers:seasonality:gap'
        for i in range(96):
            self.client.execute_command('TS.ADD', key, 1000 + i * 1000, 'nan' if i == 40 else math.sin(i * math.tau / 24))
        res = TSOutliersFullResult.parse(self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'OUTPUT', 'full', 'METHOD', 'zscore', 'SEASONALITY', 'auto'))
        assert len(res.samples) == 96 and math.isnan(res.samples[40].score)

    def test_background_detection_runs_inline_inside_multi(self):
        """A detection large enough for the analysis lane cannot block a client inside
        MULTI, so it runs inline there, with the same answer."""
        key = 'test:outliers:background:multi'
        create_background_sized_series(self.client, key)

        expected = self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore')
        assert any(entry.value == 50.0 for entry in convert_anomaly_entries(expected))

        tx = self.client.pipeline(transaction=True)
        tx.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore')
        [in_multi] = tx.execute()
        assert in_multi == expected

    def test_sample_cap_refuses_before_decoding(self):
        """A range over the cap is refused."""
        key = 'test:outliers:cap'
        create_background_sized_series(self.client, key)
        self.client.execute_command('CONFIG', 'SET', MAX_SAMPLES_CONFIG, 5000)
        try:
            with pytest.raises(ResponseError, match='holds more than the limit of 5000 samples'):
                self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore')
            # a narrower range under the cap still works
            narrow = self.client.execute_command(
                'TS.OUTLIERS', key, 1000, 1000 + 9 * 1000, 'METHOD', 'zscore')
            assert narrow is not None
        finally:
            self.client.execute_command('CONFIG', 'SET', MAX_SAMPLES_CONFIG, 1000000)

    def test_sample_cap_counts_only_the_samples_in_the_range(self):
        """A narrow range inside a chunk holding more than the cap is not charged for the chunk."""
        key = 'test:outliers:cap:dense'
        create_dense_chunk_series(self.client, key)
        self.client.execute_command('CONFIG', 'SET', MAX_SAMPLES_CONFIG, 1000)
        try:
            narrow = self.client.execute_command(
                'TS.OUTLIERS', key, 1000, 1000 + 99 * 1000, 'METHOD', 'zscore')
            assert narrow is not None
            # One sample past the cap is refused, so the cap is exact. A narrow range under it
            # ran above.
            with pytest.raises(ResponseError, match='holds more than the limit of 1000 samples'):
                self.client.execute_command(
                    'TS.OUTLIERS', key, 1000, 1000 + 1000 * 1000, 'METHOD', 'zscore')
        finally:
            self.client.execute_command('CONFIG', 'SET', MAX_SAMPLES_CONFIG, 1000000)

    def test_sample_cap_applies_inside_multi(self):
        """A client that cannot block runs inline whatever the cost, but not whatever the size."""
        key = 'test:outliers:cap:multi'
        create_background_sized_series(self.client, key)
        self.client.execute_command('CONFIG', 'SET', MAX_SAMPLES_CONFIG, 5000)
        try:
            tx = self.client.pipeline(transaction=True)
            tx.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore')
            [in_multi] = tx.execute(raise_on_error=False)
            assert isinstance(in_multi, ResponseError)
            assert 'limit of 5000' in str(in_multi)
        finally:
            self.client.execute_command('CONFIG', 'SET', MAX_SAMPLES_CONFIG, 1000000)

    def test_lowering_the_cap_does_not_cancel_a_queued_job(self):
        """Admission is checked once, at submission."""
        key = 'test:outliers:cap:queued'
        create_background_sized_series(self.client, key)
        other = StrictValkey(host=self.server.bind_ip, port=self.server.port, socket_timeout=120)

        with ThreadPoolExecutor(max_workers=1) as pool:
            # The long job blocks `other`, so it gets its own thread. Wait until the server has
            # admitted it. If it finishes before the cap is lowered the test still passes, with
            # less to say; no wait can rule that out.
            # Two seasonal periods over 6,000 samples: about a second on the lane.
            queued = pool.submit(
                other.execute_command,
                'TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore', 'SEASONALITY', 24, 168)
            wait_for_true(lambda: queued.done()
                          or self.client.info('clients')['blocked_clients'] > 0)
            self.client.execute_command('CONFIG', 'SET', MAX_SAMPLES_CONFIG, 1000)
            try:
                with pytest.raises(ResponseError, match='limit of 1000'):
                    self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore')
                # Admitted before the change: it still gets its answer.
                assert isinstance(queued.result(timeout=120), list)
            finally:
                self.client.execute_command('CONFIG', 'SET', MAX_SAMPLES_CONFIG, 1000000)

    def test_a_full_lane_still_serves_a_narrow_range(self):
        """A range whose chunks suggest the lane, but whose samples do not, runs inline when the
        lane has no room, while a range that does need the lane is refused."""
        key = 'test:outliers:lane:full'
        create_dense_chunk_series(self.client, key)
        # Two seasonal periods cost O(n^2): over 1,200 samples about 50 ms each, long enough to
        # keep the lane full and short enough for the queue to drain after the test.
        slow_job = resp_command(
            'TS.OUTLIERS', key, 1000, 1000 + 1199 * 1000, 'METHOD', 'zscore', 'SEASONALITY', 24, 168)
        fillers = []

        def fill_lane_until_it_refuses():
            # More than the queue holds. Refusals start only once the queue is full, which takes
            # about as long as an admitted job, so read replies until one is a refusal.
            batch = [socket.create_connection((self.server.bind_ip, self.server.port))
                     for _ in range(300)]
            fillers.extend(batch)
            for filler in batch:
                filler.sendall(slow_job)
            pending = list(batch)
            deadline = time.monotonic() + 30
            while pending and time.monotonic() < deadline:
                readable, _, _ = select.select(pending, [], [], deadline - time.monotonic())
                for filler in readable:
                    pending.remove(filler)
                    if b'too many queued' in filler.recv(200):
                        return
            raise AssertionError('the analysis lane never refused a filler')

        def wide_is_refused_and_narrow_runs():
            fill_lane_until_it_refuses()
            # One read from the socket, so nothing frees a place between the two. A place freed
            # just before them admits the wide range, which ends this attempt.
            pipe = self.client.pipeline(transaction=False)
            pipe.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore')
            pipe.execute_command('TS.OUTLIERS', key, 1000, 1000 + 99 * 1000, 'METHOD', 'zscore')
            wide, narrow = pipe.execute(raise_on_error=False)
            if not (isinstance(wide, ResponseError) and 'too many queued' in str(wide)):
                return False
            assert isinstance(narrow, list), narrow
            return True

        try:
            wait_for_true(wide_is_refused_and_narrow_runs)
        finally:
            for filler in fillers:
                filler.close()

    def test_outliers_nonexistent_key(self):
        """Test outlier detection on non-existent key."""
        with pytest.raises(ResponseError, match="the key does not exist"):
            self.client.execute_command('TS.OUTLIERS', 'nonexistent', "-", "+", "method", "zscore")

    @pytest.mark.parametrize('estimator', ['HYBRID', 'CLASSIC'])
    def test_esd_has_no_estimator_option(self, estimator):
        key = 'test:outliers:esd:estimator'
        create_normal_series(self.client, key, count=50)
        with pytest.raises(ResponseError, match=f'unknown ESD option {estimator}'):
            self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'esd', estimator)

    def test_esd_rejects_alpha_outside_open_unit_interval(self):
        """ESD alpha must be validated before it reaches statrs' inverse CDF."""
        with pytest.raises(ResponseError, match="ALPHA must be greater than 0 and less than 1"):
            self.client.execute_command(
                'TS.OUTLIERS', 'test:outliers:esd:alpha', '-', '+',
                'METHOD', 'esd', 'ALPHA', 13,
            )

    def test_esd_retains_the_later_tied_spike(self):
        key = 'test:outliers:esd:tied_spikes'
        for timestamp, value in enumerate((-20, 0, 'nan', 0, 20, 0, 0, 0)):
            self.client.execute_command('TS.ADD', key, timestamp, value)

        result = TSOutliersFullResult.parse(self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+', 'METHOD', 'esd', 'MAX_OUTLIERS', 1, 'OUTPUT', 'full',
        ))

        assert result.method == AnomalyMethod.ESD
        assert [sample.timestamp for sample in result.samples if sample.signal != 0] == [4]
        assert result.samples[4].signal == 1 and result.samples[4].score > 0.5
        assert result.samples[0].score == 0.5
        assert math.isnan(result.samples[2].score)

    def test_option_validation_rejects_out_of_range_values(self):
        """EWMA/ESD alpha, integer options and RCF decay are validated at parse time."""
        key = 'test:outliers:validation'
        create_normal_series(self.client, key, count=50)
        bad = [
            ('METHOD', 'ewma', 'ALPHA', 0), ('METHOD', 'ewma', 'ALPHA', 2), ('METHOD', 'ewma', 'ALPHA', 'nan'),
            ('METHOD', 'esd', 'ALPHA', 0),
            ('METHOD', 'smoothed-zscore', 'LAG', 3.9),
            ('METHOD', 'zscore', 'SMOOTHED', 'LAG', 3.9),
            ('METHOD', 'esd', 'MAX_OUTLIERS', 2.5),
            ('METHOD', 'rcf', 'OUTPUT_AFTER', 0), ('METHOD', 'rcf', 'OUTPUT_AFTER', 2.5),
            ('METHOD', 'rcf', 'DECAY', -1), ('METHOD', 'rcf', 'DECAY', 5), ('METHOD', 'rcf', 'DECAY', 'nan'),
        ]
        for args in bad:
            with pytest.raises(ResponseError):
                self.client.execute_command('TS.OUTLIERS', key, '-', '+', *args)

    def test_esd_max_outliers_above_the_cap_is_refused_at_parse_time(self):
        """The documented 1..1000 range is enforced by the parser, before a lane slot or the decode."""
        key = 'test:outliers:validation:max_outliers'
        create_normal_series(self.client, key, count=50)
        for value in (0, 1001, 18446744073709551615):
            with pytest.raises(ResponseError, match="MAX_OUTLIERS must be between 1 and 1000"):
                self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'esd', 'MAX_OUTLIERS', value)

    def test_option_validation_accepts_boundary_values(self):
        """The closed ends of the documented ranges are valid."""
        key = 'test:outliers:validation:bounds'
        create_normal_series(self.client, key, count=50)
        good = [
            ('METHOD', 'ewma', 'ALPHA', 1),
            ('METHOD', 'rcf', 'DECAY', 0),
            ('METHOD', 'rcf', 'DECAY', 1),
        ]
        for args in good:
            self.client.execute_command('TS.OUTLIERS', key, '-', '+', *args)

    def test_huge_lag_is_an_error_not_a_panic(self):
        """A LAG beyond any series length reports the shortfall; it must not overflow."""
        key = 'test:outliers:validation:lag'
        create_normal_series(self.client, key, count=50)
        with pytest.raises(ResponseError, match="insufficient samples"):
            self.client.execute_command(
                'TS.OUTLIERS', key, '-', '+',
                'METHOD', 'smoothed-zscore', 'LAG', 18446744073709551615,
            )
        assert self.client.ping()

    def test_method_spc_cusum_negative_spike(self):
        """Test SPC CUSUM control chart method negative spike."""
        key = 'test:outliers:method:cusum'

        ts = [10.0, 9.0, 11.0, 10.5, 9.5, 10.0, 9.0, 11.0, 10.5, 9.5, 9.0]
        ts.extend([-30.0] * 10)  # Negative spike - much larger deviation
        ts.extend([10.0, 9.0, 11.0, 10.5, 9.5, 8.0])

        for i, val in enumerate(ts):
            self.client.execute_command('TS.ADD', key, 1000 + i * 1000, val)

        result = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+', 'METHOD', 'cusum'
        )

        assert len(result) >= 4

    def test_method_spc_cusum_gradual_shift(self):
        """Test SPC CUSUM control chart method gradual shift."""

        key = 'test:outliers:method:cusum:shift'
        ts = [float(i) for i in range(0, 50)]

        # Gradual upward shift
        for i in range(50):
            ts.append(float(i + 50))

        for i, val in enumerate(ts):
            self.client.execute_command('TS.ADD', key, 1000 + i * 1000, val)

        result = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+', 'METHOD', 'cusum'
        )
        outliers = convert_anomaly_entries(result)

        print("cusum gradual shift result", outliers)
        positive_count = sum(1 for entry in outliers if entry.signal == 1)
        assert positive_count >= 4


    def test_spc_baseline_is_fitted_on_the_first_hundred_samples(self):
        """CUSUM and EWMA fit target and sigma on the first min(n/2, 100) samples (documented).

        A constant head fits a zero sigma, so the limits have no width and every later sample
        that differs from it is reported. There is no whole-series fallback.
        """
        head = 100
        values = [50.0] * head + [50.0 + math.sin(i * 0.1) for i in range(1, 201)]
        first_after_head = 1000 + head * 1000

        for method in ('cusum', 'ewma'):
            key = f'test:outliers:spc_baseline:{method}'
            pipe = self.client.pipeline(transaction=False)
            for i, val in enumerate(values):
                pipe.execute_command('TS.ADD', key, 1000 + i * 1000, val)
            pipe.execute()

            result = TSOutliersFullResult.parse(self.client.execute_command(
                'TS.OUTLIERS', key, '-', '+', 'OUTPUT', 'full', 'METHOD', method))

            flagged = result.anomalies()
            assert len(flagged) > 150, f"{method}: {len(flagged)} flagged"
            assert all(s.timestamp >= first_after_head for s in flagged), f"{method}: flagged inside the head"

            info = result.method_info
            assert info is not None, method
            assert info.center_line == 50.0, method
            low, high = info.control_limits
            assert high - low == 0.0, f"{method}: limits {info.control_limits} have width"
            # CUSUM reports its limits as offsets from the center: collapsed, that is 0, never -0.
            assert math.copysign(1.0, low) > 0, f"{method}: lower limit {low!r}"

    def test_invalid_method(self):
        """Test with an invalid method name."""
        key = 'test:outliers:invalid'
        create_series_with_outliers(self.client, key)

        with pytest.raises(ResponseError, match='TSDB: unknown anomaly detection method'):
            self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'invalid')

    def test_method_zscore(self):
        """Test outlier detection with default z-score method."""
        key = 'test:outliers:zscore'
        client = self.client

        data = [
            0.10, 0.05, 0.12, 0.08, 0.11, 0.09, 0.07, 0.10, 0.06, 0.08, 0.09, 0.11, 0.10, 0.07,
            0.08, 0.12, 0.09, 0.10, 0.08, 0.07, 6.00,  # strong positive anomaly
            0.09, 0.11, 0.08, 0.10, 0.07, 0.09, 0.10, -6.00,  # strong negative anomaly
            0.08, 0.09, 0.10,
        ]

        for i, val in enumerate(data):
            self.client.execute_command('TS.ADD', key, 1000 + i * 1000, val)

        result = client.execute_command('TS.OUTLIERS', key, "-", "+", "method", "zscore")
        anomalies = convert_anomaly_entries(result)

        assert len(anomalies) == 2
        assert anomalies[0].signal == 1
        assert anomalies[0].value == 6.00

        assert anomalies[1].signal == -1
        assert anomalies[1].value == -6.00

    def test_method_modified_zscore(self):
        """Test Modified Z-score using median absolute deviation"""
        key = "modified_zscore_test"

        self.client.execute_command("TS.CREATE", key)

        # Create a series with outliers
        values = [1.0, 2.0, 1.5, 2.2, 1.8, 10.0, 2.1, 1.9]
        for i, value in enumerate(values):
            self.client.execute_command("TS.ADD", key, i, value)

        result = self.client.execute_command(
            "TS.OUTLIERS", key, "-", "+",
            "method", "modified-zscore", "threshold", 3.5
        )

        outliers = convert_anomaly_entries(result)

        assert len(outliers) == 1
        assert outliers[0].signal == 1
        assert outliers[0].value == 10.0

    def test_method_iqr(self):
        """Test Interquartile Range (IQR) anomaly detection"""
        key = "iqr_test"

        self.client.execute_command("TS.CREATE", key)

        # Create a series with outliers
        for i in range(100):
            value = 1.0 if i != 50 else 10.0
            self.client.execute_command("TS.ADD", key, i, value)

        result = self.client.execute_command(
            "TS.OUTLIERS", key, "-", "+",
            "method", "iqr",
            "threshold", 1.5
        )

        result = convert_anomaly_entries(result)
        assert len(result) == 1
        assert result[0].signal == 1
        assert result[0].value == 10.00

        VALUES = [
            50.0, 51.0, 49.0, 52.0, 48.0,  # Normal range
            100.0,  # High outlier
            50.0, 49.0, 51.0,  # Normal range
            5.0,  # Low outlier
            50.0, 52.0,  # Normal range
        ]

        key2 = "iqr_test_2"
        self.client.execute_command("TS.CREATE", key2)
        for i, value in enumerate(VALUES):
            self.client.execute_command("TS.ADD", key2, 1000 + i * 1000, value)

        result2 = self.client.execute_command(
            "TS.OUTLIERS", key2, "-", "+",
            "method", "iqr",
            "threshold", 1.5
        )

        outliers = convert_anomaly_entries(result2)
        assert len(outliers) == 2

        assert outliers[0].signal == 1
        assert outliers[0].value == 100.0
        assert outliers[1].signal == -1
        assert outliers[1].value == 5.0

    def test_method_spc_ewma(self):
        """Test SPC EWMA control chart method."""
        key = 'test:outliers:method:ewma'
        self.client.execute_command('TS.CREATE', key)

        # Test with multiple scattered anomalies
        ts = [2.0 + 0.1 * math.sin(i * 0.1) for i in range(100)]
        # Add multiple anomalies
        ts[10] = 6.0
        ts[30] = -2.0
        ts[50] = 7.0
        ts[80] = -3.0

        for i, val in enumerate(ts):
            self.client.execute_command('TS.ADD', key, 1000 + i * 1000, val)

        result = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+', 'METHOD', 'ewma',
            'ALPHA', 0.3
        )
        anomalies = convert_anomaly_entries(result)

        assert len(anomalies) >= 3
        assert anomalies[0].signal == 1
        assert anomalies[0].value == 6.0
        assert anomalies[1].signal == -1
        assert anomalies[1].value == -2.0
        assert anomalies[2].signal == 1
        assert anomalies[2].value == 7.0
        assert anomalies[3].signal == -1
        assert anomalies[3].value == -3.0

    def test_method_smoothed_zscore(self):
        """Test smoothed z-score method."""
        key = 'test:outliers:method:smoothed'

        ts = [
            1.0, 1.0, 1.1, 1.0, 0.9, 1.0, 1.0, 1.1, 1.0, 0.9,
            1.0, 1.1, 1.0, 1.0, 0.9, 1.0, 1.0, 1.1, 1.0, 1.0,
            5.0,  # anomaly
            1.0, 1.0, 1.0,
        ]
        for i, val in enumerate(ts):
            self.client.execute_command('TS.ADD', key, 1000 + i * 1000, val)

        result = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+',
            'METHOD', 'smoothed-zscore', 'LAG', 10, 'THRESHOLD', 2.0, 'INFLUENCE', 0.0
        )
        anomalies = convert_anomaly_entries(result)

        assert len(anomalies) == 1
        assert anomalies[0].signal == 1  # Positive anomaly
        assert anomalies[0].value == 5.0

    def test_smoothed_zscore_short_series_is_an_error(self):
        """A series no longer than LAG has nothing to classify: error, not an empty reply."""
        key = 'test:outliers:method:smoothed:short'

        for i, val in enumerate([1.0, 1.0, 1.0, 1.0, 1.0, 500.0, 1.0, 1.0]):
            self.client.execute_command('TS.ADD', key, 1000 + i * 1000, val)

        with pytest.raises(ResponseError, match='Need at least 11 observations, got 8'):
            self.client.execute_command(
                'TS.OUTLIERS', key, '-', '+', 'METHOD', 'smoothed-zscore', 'LAG', 10
            )

    def test_method_mad(self):
        """Test Median Absolute Deviation (Mad) detection"""
        key = "mad_test"

        self.client.execute_command("TS.CREATE", key)

        values = [
            1067.0, 1085.0, 1133.0, 1643.0, 3328.0, 3351.0, 3369.0, 3385.0, 3412.0, 3438.0, 3441.0,
            3451.0, 3462.0, 3465.0, 3497.0, 3505.0, 3514.0, 3519.0, 3521.0, 3525.0, 3529.0, 3531.0,
            3555.0, 3575.0, 3587.0, 3600.0, 3624.0, 3634.0, 3635.0, 3639.0, 3652.0, 3652.0, 3660.0,
            3662.0, 3665.0, 3667.0, 3673.0, 3677.0, 3687.0, 3688.0, 3700.0, 3717.0, 3736.0, 3739.0,
            3743.0, 3761.0, 3773.0, 3780.0, 3783.0, 3791.0, 3823.0, 3833.0, 3834.0, 3848.0, 3859.0,
            3860.0, 3861.0, 3866.0, 3870.0, 3881.0, 3882.0, 3884.0, 3892.0, 3897.0, 3903.0, 3909.0,
            3920.0, 3921.0, 3928.0, 3942.0, 3946.0, 3959.0, 3994.0, 3998.0, 4023.0, 4065.0, 4115.0,
            4161.0, 4175.0, 4183.0, 4228.0, 4247.0, 4253.0, 4256.0, 4275.0, 4277.0, 4327.0, 4398.0,
            4416.0, 4642.0,
        ]

        expected = [1067.0, 1085.0, 1133.0, 1643.0, 4642.0]

        for i, value in enumerate(values):
            self.client.execute_command("TS.ADD", key, 1000 + i * 1000, value)

        result = self.client.execute_command("TS.OUTLIERS",
                                             key, "-", "+",
                                             "method", "mad",
                                             "threshold", 3.0,
                                             "estimator", "simple"
                                             )

        anomalies = convert_anomaly_entries(result)

        assert len(anomalies) == len(expected)
        for anomaly, exp in zip(anomalies, expected):
            assert anomaly.value == exp

    def test_method_double_mad(self):
        """Test Double Median Absolute Deviation (Double Mad) outlier detection"""
        key = "double_mad_test"

        self.client.execute_command("TS.CREATE", key)

        VALUES = [
            -2002.0, -2001.0, -2000.0, 9.0, 47.0, 50.0, 71.0, 78.0, 79.0, 97.0, 98.0, 117.0, 123.0,
            136.0, 138.0, 143.0, 145.0, 167.0, 185.0, 202.0, 216.0, 217.0, 229.0, 235.0, 242.0, 257.0,
            297.0, 300.0, 315.0, 344.0, 347.0, 347.0, 360.0, 362.0, 368.0, 387.0, 400.0, 428.0, 455.0,
            468.0, 484.0, 493.0, 523.0, 557.0, 574.0, 586.0, 605.0, 617.0, 618.0, 634.0, 641.0, 646.0,
            649.0, 674.0, 678.0, 689.0, 699.0, 703.0, 709.0, 714.0, 740.0, 795.0, 798.0, 839.0, 880.0,
            938.0, 941.0, 983.0, 1014.0, 1021.0, 1022.0, 1165.0, 1183.0, 1195.0, 1250.0, 1254.0,
            1288.0, 1292.0, 1326.0, 1362.0, 1363.0, 1421.0, 1549.0, 1585.0, 1605.0, 1629.0, 1694.0,
            1695.0, 1719.0, 1799.0, 1827.0, 1828.0, 1862.0, 1991.0, 2140.0, 2186.0, 2255.0, 2266.0,
            2295.0, 2321.0, 2419.0, 2919.0, 3612.0, 6000.0, 6001.0, 6002.0,
        ]

        EXPECTED = [-2002.0, -2001.0, -2000.0, 6000.0, 6001.0, 6002.0]

        for i, value in enumerate(VALUES):
            self.client.execute_command("TS.ADD", key, i, value)

        result = self.client.execute_command("TS.OUTLIERS",
                                             key, "-", "+",
                                             "method", "double-mad",
                                             "threshold", 3.0,
                                             "estimator", "harrell-davis"
                                             )

        outliers = convert_anomaly_entries(result)

        assert len(outliers) == len(EXPECTED)
        for outlier, exp in zip(outliers, EXPECTED):
            assert outlier.value == exp

    def test_anomaly_direction_filtering(self):
        """Test filtering anomalies by direction"""
        key = "direction_test"

        self.client.execute_command("TS.CREATE", key)

        # Create a sufficient baseline with variance
        values = []
        for i in range(30):
            # Add slight variance around 10.0 for valid std dev
            values.append(10.0 + 0.2 * math.sin(i * 0.5))

        # Add positive anomaly
        values.append(20.0)  # Strong positive spike

        # More baseline
        for i in range(10):
            values.append(10.0 + 0.2 * math.sin(i * 0.5))

        # Add negative anomaly
        values.append(-5.0)  # Strong negative spike

        # Final baseline
        for i in range(9):
            values.append(10.0 + 0.2 * math.sin(i * 0.5))

        for i, value in enumerate(values):
            self.client.execute_command("TS.ADD", key, i, value)

        # Test direction="positive"
        result = self.client.execute_command("TS.OUTLIERS",
                                             key, "-", "+",
                                             "method", "zscore",
                                             "threshold", 3.0,
                                             "direction", "positive")

        outliers = convert_anomaly_entries(result)
        assert len(outliers) == 1
        assert outliers[0].signal == 1  # Positive signal
        assert outliers[0].value == 20.0

        # Test direction="negative"
        result = self.client.execute_command("TS.OUTLIERS",
                                             key, "-", "+",
                                             "method", "zscore",
                                             "threshold", 3.0,
                                             "direction", "negative")

        outliers = convert_anomaly_entries(result)
        assert len(outliers) == 1
        assert outliers[0].signal == -1  # Negative signal
        assert outliers[0].value == -5.0

        # Test direction="both"
        result = self.client.execute_command("TS.OUTLIERS",
                                             key, "-", "+",
                                             "method", "zscore",
                                             "threshold", 3.0,
                                             "direction", "both")

        outliers = convert_anomaly_entries(result)

        assert len(outliers) == 2
        assert outliers[0].signal == 1  # Positive signal
        assert outliers[0].value == 20.0
        assert outliers[1].signal == -1  # Negative signal
        assert outliers[1].value == -5.0

    def test_insufficient_data_error(self):
        """Test error handling with insufficient data"""
        key = "insufficient_test"

        self.client.execute_command("TS.CREATE", key)

        # Add only 2 points
        self.client.execute_command("TS.ADD", key, 0, 1.0)
        self.client.execute_command("TS.ADD", key, 1, 2.0)

        with pytest.raises(Exception):
            self.client.execute_command("TS.OUTLIERS", key, method="zscore")

    def test_zscore_constant_series(self):
        """Test anomaly detection on constant series (no anomalies expected)"""
        key = "constant_test"

        self.client.execute_command("TS.CREATE", key)

        # Add constant values
        for i in range(50):
            self.client.execute_command("TS.ADD", key, i, 1.0)

        result = self.client.execute_command("TS.OUTLIERS",
                                             key, "-", "+",
                                             "method", "zscore",
                                             "threshold", 3.0,
        )

        assert len(result) == 0

    def test_cleaned_output_after_a_step(self):
        """A constant baseline must not blind CUSUM: the baseline stays, the shifted tail goes."""
        key = 'test:outliers:cleaned:after_step'
        for i in range(100):
            self.client.execute_command('TS.ADD', key, 1000 + i, 5.0)
        for i in range(100):
            self.client.execute_command('TS.ADD', key, 1100 + i, 50.0)

        res = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+', 'METHOD', 'cusum', 'OUTPUT', 'cleaned'
        )

        assert TSOutliersCleanedResult.parse(res).sample_count() == 100

    def test_format_cleaned(self):
        """Test OUTPUT cleaned returns only samples with directed anomalies removed."""
        key = 'test:outliers:format:cleaned'

        # Create data with clear anomalies
        data = [
            10.0, 10.5, 9.8, 10.2, 9.9,  # Normal values
            50.0,  # Positive anomaly
            10.1, 10.3, 9.7, 10.0,  # Normal values
            -30.0,  # Negative anomaly
            10.2, 9.9, 10.1,  # Normal values
        ]

        for i, val in enumerate(data):
            self.client.execute_command('TS.ADD', key, 1000 + i * 1000, val)

        # Test OUTPUT cleaned with DIRECTION both (default)
        result = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+',
            'OUTPUT', 'cleaned',
            'METHOD', 'zscore', 'THRESHOLD', '2.5'
        )

        # CLEANED is an array of [timestamp, value] samples
        result = TSOutliersCleanedResult.parse(result)
        anomalies_both = convert_anomaly_entries(
            self.client.execute_command(
                'TS.OUTLIERS', key, '-', '+',
                'OUTPUT', 'simple',
                'METHOD', 'zscore', 'THRESHOLD', '2.5'
            )
        )

        assert len(anomalies_both) == 2

        # Cleaned samples should exclude anomalies
        sample_values = [s.value for s in result.samples]
        assert 50.0 not in sample_values
        assert -30.0 not in sample_values
        assert len(sample_values) == len(data) - len(anomalies_both)

        # Test OUTPUT cleaned with DIRECTION positive (only removes positive anomalies)
        result_positive = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+',
            'OUTPUT', 'cleaned',
            'DIRECTION', 'positive',
            'METHOD', 'zscore', 'THRESHOLD', '2.5'
        )

        res = TSOutliersCleanedResult.parse(result_positive)
        samples_pos = res.samples
        anomalies_pos = convert_anomaly_entries(
            self.client.execute_command(
                'TS.OUTLIERS', key, '-', '+',
                'OUTPUT', 'simple',
                'DIRECTION', 'positive',
                'METHOD', 'zscore', 'THRESHOLD', '2.5'
            )
        )

        assert len(anomalies_pos) == 1
        assert anomalies_pos[0].value == 50.0
        assert anomalies_pos[0].signal == 1

        # Cleaned samples should only exclude positive anomaly
        sample_values_pos = [s.value for s in samples_pos]
        assert 50.0 not in sample_values_pos
        assert -30.0 in sample_values_pos  # Negative anomaly should remain
        assert len(samples_pos) == len(data) - 1

        # Test OUTPUT cleaned with DIRECTION negative (only removes negative anomalies)
        result_negative = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+',
            'OUTPUT', 'cleaned',
            'DIRECTION', 'negative',
            'METHOD', 'zscore', 'THRESHOLD', '2.5'
        )

        res = TSOutliersCleanedResult.parse(result_negative)
        samples_neg = res.samples
        anomalies_neg = convert_anomaly_entries(
            self.client.execute_command(
                'TS.OUTLIERS', key, '-', '+',
                'OUTPUT', 'simple',
                'DIRECTION', 'negative',
                'METHOD', 'zscore', 'THRESHOLD', '2.5'
            )
        )

        assert len(anomalies_neg) == 1
        assert anomalies_neg[0].value == -30.0
        assert anomalies_neg[0].signal == -1

        # Cleaned samples should only exclude negative anomaly
        sample_values_neg = [s.value for s in samples_neg]
        assert -30.0 not in sample_values_neg
        assert 50.0 in sample_values_neg  # Positive anomaly should remain
        assert len(samples_neg) == len(data) - 1

    def test_seasonality_rejects_degenerate_and_oversized_periods(self):
        key = 'test:outliers:seasonality:bad_periods'
        create_normal_series(self.client, key, count=50)
        for period in (0, 1, 2**63, 26):
            with pytest.raises(ResponseError):
                self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore', 'SEASONALITY', period)

    def test_daily_seasonality_with_spike(self):
        """Test detection on a daily seasonal pattern with an anomalous spike."""
        key = "test:seasonality:daily:spike"

        # Use more history so STL has enough repeated cycles to model the pattern reliably.
        days = 28  # 4 weeks is more stable than 7 days
        spike_day = 14
        spike_hour = 14
        spike_ts = None

        for day in range(days):
            for hour in range(24):
                if 9 <= hour <= 17:
                    value = 100.0 + 20.0 * math.sin((hour - 9) * math.pi / 8)
                else:
                    value = 30.0 + 10.0 * math.sin(hour * math.pi / 12)

                ts = 1000 + (day * 24 + hour) * 3600000

                if day == spike_day and hour == spike_hour:
                    value = 500.0
                    spike_ts = ts

                self.client.execute_command("TS.ADD", key, ts, value)

        items = self.client.execute_command("TS.RANGE", key, "-", "+")
        print(f"items = {len(items)}")

        raw = self.client.execute_command(
            "TS.OUTLIERS", key, "-", "+",
            "OUTPUT", "full",
            "SEASONALITY", 24,
            "METHOD", "zscore", "THRESHOLD", "3.0",
        )

        result = TSOutliersFullResult.parse(raw)

        # Basic structure checks
        assert len(result.samples) > 500
        assert result.method.value == "ZScore"
        assert result.parameters["threshold"] == 3.0
        anomalies = result.anomalies()
        assert anomalies, "Expected at least one anomaly"
        assert anomalies[0].timestamp == spike_ts
        assert anomalies[0].value == 500.0

        # The anomaly should be returned in the outliers structure
        assert len(result.anomalies()) == 1, f"Expected one anomaly, got {result.anomalies()}"
        anomaly = result.anomalies()[0]
        assert anomaly.timestamp == spike_ts
        assert anomaly.value == 500.0
        assert anomaly.signal == 1
        assert anomaly.is_positive_anomaly()



    def test_seasonality_with_ewma_method(self):
        """Test EWMA method with seasonal decomposition."""
        key = 'test:seasonality:ewma'

        # Create pattern with daily seasonality
        data = []
        for day in range(14):
            for hour in range(24):
                base = 100.0
                seasonal = 40.0 * math.sin(hour * math.pi / 12)
                noise = 2.0 * math.sin((day * 24 + hour) * 0.5)

                value = base + seasonal + noise
                data.append(value)

        # Add multiple anomalies
        data[100] = 250.0
        data[200] = 10.0
        data[280] = 270.0

        for i, val in enumerate(data):
            self.client.execute_command('TS.ADD', key, 1000 + i * 3600000, val)

        result = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+',
            'SEASONALITY', 24,
            'METHOD', 'ewma', 'ALPHA', '0.3'
        )

        anomalies = convert_anomaly_entries(result)
        assert len(anomalies) >= 2
        assert any(abs(a.value - 250.0) < 0.1 for a in anomalies)

    def test_multiple_seasonalities_daily_and_weekly(self):
        """Test detection with both daily and weekly seasonality patterns (OUTPUT full)."""
        key = 'test:seasonality:multiple:daily:weekly'

        # Build data with daily + weekly cycles
        data = []
        for week in range(6):
            for day in range(7):
                weekly_factor = 1.3 if day < 5 else 0.6
                for hour in range(24):
                    if 9 <= hour <= 17:
                        daily_component = 80.0 + 30.0 * math.sin((hour - 13) * math.pi / 8)
                    else:
                        daily_component = 40.0 + 15.0 * math.sin(hour * math.pi / 12)
                    value = weekly_factor * daily_component
                    data.append(value)

        # Inject anomalies (compute indices carefully)
        idx_pos1 = 2 * 7 * 24 + 2 * 24 + 14  # week 2, wed 14:00
        idx_neg = 3 * 7 * 24 + 6 * 24 + 3  # week 3, sun 03:00
        idx_pos2 = 4 * 7 * 24 + 4 * 24 + 11  # week 4, fri 11:00

        data[idx_pos1] = 400.0
        data[idx_neg] = -50.0
        data[idx_pos2] = 380.0

        # Add to TS
        for i, val in enumerate(data):
            self.client.execute_command('TS.ADD', key, 1000 + i * 3600000, val)

        # Check stored count
        items = self.client.execute_command("TS.RANGE", key, "-", "+")
        stored_count = len(items)
        assert stored_count == len(data), f"TS.RANGE returned {stored_count}, expected {len(data)}"

        raw = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+',
            'OUTPUT', 'full',
            'SEASONALITY', 24, 168,  # daily, weekly
            'METHOD', 'zscore', 'THRESHOLD', '3.0'
        )

        result = TSOutliersFullResult.parse(raw)

        # basic checks
        assert result.method.value == "ZScore", f"unexpected method {result.method}"
        assert abs(result.parameters["threshold"] - 3.0) < 1e-12, f"unexpected threshold {result.parameters['threshold']}"
        # Seasonal decomposition can surface extra edge anomalies; require at least the injected spikes.
        assert len(result.anomalies()) >= 3, f"expected at least 3 anomalies, got {len(result.anomalies())}"

        # Verify anomaly details
        anomaly_values = [a.value for a in result.anomalies()]
        assert any(abs(v - 400.0) < 1e-8 for v in anomaly_values)
        assert any(abs(v + 50.0) < 1e-8 for v in anomaly_values)
        assert any(abs(v - 380.0) < 1e-8 for v in anomaly_values)

        # verify positive/negative signal distribution
        positive_anomalies = [a for a in result.anomalies() if a.signal == 1]
        negative_anomalies = [a for a in result.anomalies() if a.signal == -1]
        assert len(positive_anomalies) >= 1, f"expected at least one positive anomaly, got {positive_anomalies}"
        assert len(negative_anomalies) >= 1, f"expected at least one negative anomaly, got {negative_anomalies}"


    def test_multiple_seasonalities_with_trend(self):
        """Test detection with multiple seasonalities and an underlying trend."""
        key = 'test:seasonality:multiple:trend'

        # Create a pattern with daily, weekly cycles, and upward trend
        data = []
        for week in range(8):
            for day in range(7):
                # Weekly component
                weekly_component = 20.0 * math.sin(day * math.pi / 3.5)

                for hour in range(24):
                    # Daily component
                    daily_component = 30.0 * math.sin(hour * math.pi / 12)

                    # Upward trend
                    trend = (week * 7 + day) * 0.5

                    value = 100.0 + weekly_component + daily_component + trend
                    data.append(value)

        # Add anomalies
        data[300] = 500.0  # Strong positive spike
        data[600] = 10.0  # Strong negative spike

        for i, val in enumerate(data):
            self.client.execute_command('TS.ADD', key, 1000 + i * 3600000, val)

        result = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+',
            'SEASONALITY', 24, 168,
            'METHOD', 'modified-zscore', 'THRESHOLD', '3.5'
        )

        anomalies = convert_anomaly_entries(result)
        assert len(anomalies) >= 2

        anomaly_values = [a.value for a in anomalies]
        assert 500.0 in anomaly_values
        assert 10.0 in anomaly_values

    def test_seasonality_with_moderate_trend(self):
        """Test detection with daily seasonality and a moderate upward trend."""
        key = 'test:seasonality:daily:moderate_trend'

        # Create a pattern with daily and weekly cycles, plus a moderate upward trend
        data = []
        for week in range(8):
            for day in range(7):
                # Weekly component - weekday vs weekend pattern
                weekly_factor = 1.2 if day < 5 else 0.8

                for hour in range(24):
                    # Daily component - business hours pattern
                    if 9 <= hour <= 17:
                        hourly_factor = 1.5
                    elif 6 <= hour <= 21:
                        hourly_factor = 1.0
                    else:
                        hourly_factor = 0.5

                    # Moderate upward trend
                    trend = (week * 7 + day) * 0.5

                    # Base value with seasonal components
                    base = 50.0
                    value = base + trend + (weekly_factor * 20.0) + (hourly_factor * 15.0)

                    # Add small noise for realistic variance
                    noise = math.sin(hour * 0.5) * 2.0
                    data.append(value + noise)

        # Add clear anomalies that stand out from the pattern
        data[300] = 500.0  # Strong positive spike
        data[600] = -50.0  # Strong negative spike
        data[900] = 450.0  # Another positive spike

        for i, val in enumerate(data):
            self.client.execute_command('TS.ADD', key, 1000 + i * 3600000, val)

        # Use a single seasonality period (daily) for more stable decomposition
        result = self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+',
            'SEASONALITY', 24,  # daily seasonality
            'METHOD', 'modified-zscore',  # More robust to outliers
            'THRESHOLD', 3.5
        )

        anomalies = convert_anomaly_entries(result)

        # Should detect at least 2 of the 3 anomalies
        assert len(anomalies) >= 2

        # Check for specific anomaly values
        anomaly_values = [a.value for a in anomalies]
        assert any(abs(v - 500.0) < 1.0 for v in anomaly_values)

        # Verify we have both positive and negative detections
        signals = [a.signal for a in anomalies]
        assert 1 in signals  # At least one positive anomaly


class TestOutliersLaneFailureStillReplies(ValkeyTimeSeriesTestCaseDebugMode):
    """A detection that fails unexpectedly on the analysis lane must still answer its client.

    The client is blocked while the lane runs the detection. A panic there used to unblock it
    without a reply (or, before the lane, abort the server), so the client waited forever or,
    if it pipelined, read the next command's reply as this one's.
    """

    def _client(self):
        # A missing reply shows up as a socket timeout instead of hanging the suite.
        return StrictValkey(host=self.server.bind_ip, port=self.server.port, socket_timeout=10)

    def test_panicking_detection_answers_with_an_error(self):
        client = self._client()
        key = 'test:outliers:lane:panic'
        create_background_sized_series(client, key)

        assert client.execute_command('TS._DEBUG', 'PANIC_NEXT_ANALYSIS_JOB') in (b'OK', 'OK', True)
        with pytest.raises(ResponseError, match='internal error'):
            client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore')

        # The cause is in the server log, as the error says.
        wait_for_true(lambda: self.server.verify_string_in_logfile(
            'job panicked: TS._DEBUG PANIC_NEXT_ANALYSIS_JOB'))

        # The connection is still in step, and the lane still serves the next detection.
        assert client.ping()
        result = client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore')
        assert any(entry.value == 50.0 for entry in convert_anomaly_entries(result))
        assert self.server.is_alive()

    def test_short_range_placement_counts_the_forest(self):
        client = self._client()
        key = 'test:outliers:placement:forest'
        for ts, value in enumerate([1.0, 2.0, 3.0], start=1):
            client.execute_command('TS.ADD', key, ts, value)

        # Three samples through the default forest stay inline: the armed panic is not consumed.
        client.execute_command('TS._DEBUG', 'PANIC_NEXT_ANALYSIS_JOB')
        client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'rcf')

        # The same three samples through a large forest go to the lane and consume it.
        with pytest.raises(ResponseError, match='internal error'):
            client.execute_command(
                'TS.OUTLIERS', key, '-', '+', 'METHOD', 'rcf', 'NUM_TREES', 256, 'SAMPLE_SIZE', 4096)

    def test_placement_counts_the_buckets_empty_fills_up_to_the_open_one(self):
        """LATEST's open bucket can lie far past the stored ones, and EMPTY fills the gap."""
        client = self._client()
        src, dest = 'test:outliers:placement:open:src', 'test:outliers:placement:open:dest'
        client.execute_command('TS.CREATE', src)
        client.execute_command('TS.CREATE', dest)
        client.execute_command('TS.CREATERULE', src, dest, 'AGGREGATION', 'avg', 10000)
        # Three stored buckets, then an open one 6,000 buckets later.
        for ts, value in [(0, 1.0), (10000, 2.0), (20000, 4.0), (60_100_000, 3.0)]:
            client.execute_command('TS.ADD', src, ts, value)
        assert len(client.execute_command('TS.RANGE', dest, '-', '+')) == 3
        options = ['AGGREGATION', 'avg', 10000, 'EMPTY', 'METHOD', 'zscore']
        assert len(client.execute_command(
            'TS.RANGE', dest, '-', '+', 'LATEST', *options[:4])) == 6011

        # Without LATEST, three buckets stay inline: the armed panic is not consumed.
        client.execute_command('TS._DEBUG', 'PANIC_NEXT_ANALYSIS_JOB')
        client.execute_command('TS.OUTLIERS', dest, '-', '+', *options)

        # With it, 6,011 buckets go to the lane and consume it.
        with pytest.raises(ResponseError, match='internal error'):
            client.execute_command('TS.OUTLIERS', dest, '-', '+', 'LATEST', *options)

    def test_placement_counts_empty_fill_scans(self):
        """EMPTY looks past the range for data the fill may reach. A value filter that nothing
        there passes makes that a long scan, which sends a cheap detection to the lane."""
        client = self._client()
        key = 'test:outliers:placement:fill-scan'
        pipe = client.pipeline(transaction=False)
        # 50,000 readings before the range that the filter below rejects: past the scan budget.
        for i in range(50_000):
            pipe.execute_command('TS.ADD', key, i * 5, 100.0)
        for i in range(50):
            pipe.execute_command('TS.ADD', key, 300_000 + i * 1000, math.sin(i))
        pipe.execute()
        frm, to = 290_000, 360_000
        options = ['AGGREGATION', 'avg', 1000, 'EMPTY', 'METHOD', 'zscore']

        # Unfiltered, the scans stop at once: the armed panic is not consumed. Nor is it by
        # FILTER_BY_TS, whose fill reads only the chunks holding the timestamps it lists.
        client.execute_command('TS._DEBUG', 'PANIC_NEXT_ANALYSIS_JOB')
        client.execute_command('TS.OUTLIERS', key, frm, to, *options)
        client.execute_command('TS.OUTLIERS', key, frm, to, 'FILTER_BY_TS', 100,
                               *[300_000 + i * 1000 for i in range(0, 50, 2)], *options)

        # Filtered, they read every sample before the range: the lane runs it and consumes it.
        with pytest.raises(ResponseError, match='internal error'):
            client.execute_command(
                'TS.OUTLIERS', key, frm, to, 'FILTER_BY_VALUE', -2, 2, *options)

    def test_placement_counts_what_count_decodes_to_reach_the_range(self):
        """COUNT stops a read early, but a compressed chunk decodes from its start: a few samples
        near the end of a long chunk still cost the whole prefix."""
        client = self._client()
        key = 'test:outliers:placement:count-prefix'
        client.execute_command('TS.CREATE', key, 'CHUNK_SIZE', 1048576)
        for batch in range(20):
            pipe = client.pipeline(transaction=False)
            for i in range(batch * 10_000, (batch + 1) * 10_000):
                pipe.execute_command('TS.ADD', key, 1000 + i * 1000, float(i % 5))
            pipe.execute()
        info = client.execute_command('TS.INFO', key)
        fields = dict(zip(info[::2], info[1::2]))
        assert fields.get(b'chunkCount', fields.get('chunkCount')) == 1

        # The first 100 samples of the chunk stay inline: the armed panic is not consumed.
        client.execute_command('TS._DEBUG', 'PANIC_NEXT_ANALYSIS_JOB')
        client.execute_command('TS.OUTLIERS', key, '-', '+', 'COUNT', 100, 'METHOD', 'zscore')

        # 100 samples near its end decode 190,000 before them: the lane runs it and consumes it.
        frm = 1000 + 190_000 * 1000
        with pytest.raises(ResponseError, match='internal error'):
            client.execute_command('TS.OUTLIERS', key, frm, '+', 'COUNT', 100, 'METHOD', 'zscore')

    def test_placement_uses_chunk_lengths_while_the_lane_has_room(self):
        """The chunk lengths decide while the lane has room: counting exactly would cost more
        than the hand-off, so a narrow range inside a long chunk runs on the lane."""
        client = self._client()
        key = 'test:outliers:placement:dense'
        create_dense_chunk_series(client, key)

        client.execute_command('TS._DEBUG', 'PANIC_NEXT_ANALYSIS_JOB')
        with pytest.raises(ResponseError, match='internal error'):
            client.execute_command('TS.OUTLIERS', key, 1000, 1000 + 99 * 1000, 'METHOD', 'zscore')

    def test_a_long_read_into_few_buckets_leaves_the_main_thread(self):
        """200,000 samples in a few dozen buckets is a cheap detection after an expensive read:
        the read alone sends it to the lane, which decodes it from a copy of the chunks."""
        client = self._client()
        key = 'test:outliers:placement:bucketed'
        client.execute_command('TS.CREATE', key)
        pipe = client.pipeline(transaction=False)
        for batch in range(200):
            args = []
            for i in range(batch * 1000, (batch + 1) * 1000):
                args += [key, i * 10, math.sin(i * 0.001)]
            pipe.execute_command('TS.MADD', *args)
        pipe.execute()

        command = ['TS.OUTLIERS', key, '-', '+', 'AGGREGATION', 'avg', 60000, 'METHOD', 'zscore']
        expected = client.execute_command('TS.RANGE', key, '-', '+', 'AGGREGATION', 'avg', 60000)
        full = TSOutliersFullResult.parse(client.execute_command(*command, 'OUTPUT', 'FULL'))
        assert same_samples(expected, full.samples)

        # A narrow window of the same series stays inline: the armed panic is not consumed.
        client.execute_command('TS._DEBUG', 'PANIC_NEXT_ANALYSIS_JOB')
        client.execute_command(
            'TS.OUTLIERS', key, 0, 99_990, 'AGGREGATION', 'avg', 1000, 'METHOD', 'zscore')
        # The whole range goes to the lane and consumes it.
        with pytest.raises(ResponseError, match='internal error'):
            client.execute_command(*command)

    def test_placement_follows_estimated_cost(self):
        client = self._client()
        key = 'test:outliers:placement'
        create_normal_series(client, key, count=2000)

        # 2,000 cheap samples stay inline: the armed panic is not consumed.
        client.execute_command('TS._DEBUG', 'PANIC_NEXT_ANALYSIS_JOB')
        client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore')

        # The same range with two seasonal periods goes to the lane and consumes it.
        with pytest.raises(ResponseError, match='internal error'):
            client.execute_command('TS.OUTLIERS', key, '-', '+', 'METHOD', 'zscore', 'SEASONALITY', 24, 168)
        wait_for_true(lambda: self.server.verify_string_in_logfile(
            'job panicked: TS._DEBUG PANIC_NEXT_ANALYSIS_JOB'))


RANGE_START = 1_000_000


def same_samples(range_reply, full_samples):
    """Whether TS.OUTLIERS FULL analyzed exactly the samples TS.RANGE returned."""
    if len(range_reply) != len(full_samples):
        return False
    for (ts, value), sample in zip(range_reply, full_samples):
        expected = float(value)
        if int(ts) != sample.timestamp:
            return False
        if math.isnan(expected) != math.isnan(sample.value):
            return False
        if not math.isnan(expected) and expected != sample.value:
            return False
    return True


class TestOutliersRangeOptions(ValkeyTimeSeriesTestCaseBase):
    """TS.OUTLIERS analyzes exactly what TS.RANGE returns for the same range and options."""

    START = RANGE_START

    def create_irregular_series(self, key):
        """300 one-second samples with a 50-second gap and two spikes."""
        pipe = self.client.pipeline(transaction=False)
        for i in range(300):
            if 100 <= i < 150:
                continue
            value = 25.0 if i in (60, 220) else math.sin(i * 0.1)
            pipe.execute_command('TS.ADD', key, self.START + i * 1000, value)
        pipe.execute()

    RANGE_OPTION_SETS = [
        ['AGGREGATION', 'avg', 10000],
        ['AGGREGATION', 'sum', 10000, 'EMPTY'],
        ['ALIGN', 'start', 'AGGREGATION', 'max', 7000, 'BUCKETTIMESTAMP', 'mid'],
        ['AGGREGATION', 'avg', 5000, 'EMPTY'],
        ['FILTER_BY_VALUE', -0.5, 0.5],
        ['FILTER_BY_TS'] + [RANGE_START + i * 1000 for i in range(0, 300, 7)],
        ['COUNT', 50],
        ['AGGREGATION', 'count', 5000, 'EMPTY', 'COUNT', 30],
        ['FILTER_BY_VALUE', -0.9, 0.9, 'AGGREGATION', 'min', 15000],
    ]

    @pytest.mark.parametrize('method', [['METHOD', 'zscore'], ['METHOD', 'rcf']])
    def test_analyzes_what_ts_range_returns(self, method):
        """zscore runs these inline and rcf on the analysis lane: both see the TS.RANGE reply."""
        key = 'test:outliers:range:contract'
        self.create_irregular_series(key)
        frm, to = self.START, self.START + 299 * 1000
        for options in self.RANGE_OPTION_SETS:
            expected = self.client.execute_command('TS.RANGE', key, frm, to, *options)
            full = TSOutliersFullResult.parse(self.client.execute_command(
                'TS.OUTLIERS', key, frm, to, *options, *method, 'OUTPUT', 'FULL'))
            assert same_samples(expected, full.samples), options

    def test_empty_fill_on_the_lane_matches_ts_range(self):
        """EMPTY's fill on the lane, from a FILTER_BY_TS list or past a value filter whose scan
        outlasts the main thread's budget, analyzes what TS.RANGE returns."""
        key = 'test:outliers:range:empty-lane'
        pipe = self.client.pipeline(transaction=False)
        # 50,000 samples outside the window that no value filter below passes: past the scan
        # budget.
        for i in range(50_000):
            pipe.execute_command('TS.ADD', key, self.START + i * 5, 100.0)
        for i in range(50):
            pipe.execute_command('TS.ADD', key, self.START + 300_000 + i * 1000, math.sin(i))
        pipe.execute()
        # Both go to the lane: the first for its 40,001 buckets, the second for its forest.
        cheap = ['METHOD', 'zscore', 'OUTPUT', 'FULL']
        forest = ['METHOD', 'rcf', 'NUM_TREES', 256, 'SAMPLE_SIZE', 4096, 'OUTPUT', 'FULL']
        frm, to = self.START + 290_000, self.START + 360_000
        cases = [
            # Two timestamps 40 s apart, in 1 ms buckets: 40,001 buckets from two lookups, and
            # one before the window that only the fill reads.
            (['FILTER_BY_TS', self.START + 100, self.START + 300_000, self.START + 340_000,
              'AGGREGATION', 'count', 1, 'EMPTY'], cheap),
            (['FILTER_BY_VALUE', -2, 2, 'AGGREGATION', 'avg', 1000, 'EMPTY'], forest),
            (['FILTER_BY_VALUE', -2, 2, 'AGGREGATION', 'last', 3000, 'EMPTY'], forest),
        ]
        for options, method in cases:
            expected = self.client.execute_command('TS.RANGE', key, frm, to, *options)
            full = TSOutliersFullResult.parse(self.client.execute_command(
                'TS.OUTLIERS', key, frm, to, *options, *method))
            assert same_samples(expected, full.samples), options

    def test_inline_inside_multi_matches(self):
        key = 'test:outliers:range:multi'
        self.create_irregular_series(key)
        command = ['TS.OUTLIERS', key, '-', '+', 'AGGREGATION', 'avg', 5000, 'EMPTY',
                   'METHOD', 'rcf', 'OUTPUT', 'FULL']
        expected = self.client.execute_command(*command)
        tx = self.client.pipeline(transaction=True)
        tx.execute_command(*command)
        [in_multi] = tx.execute()
        assert in_multi == expected

    def test_a_relative_end_after_minus_is_the_ts_range_window(self):
        """`- +N` is TS.RANGE's window, [0, N], on every path: raw or filtered, on the lane or
        inline inside MULTI. It is not N past the series' first sample."""
        key = 'test:outliers:range:relative-end'
        for i in range(20):
            self.client.execute_command('TS.ADD', key, 10000 + i * 10, math.sin(i))
        # A forest large enough to send even a few samples to the lane.
        lane = ['METHOD', 'rcf', 'NUM_TREES', 256, 'SAMPLE_SIZE', 4096, 'OUTPUT', 'FULL']

        for options in [[], ['FILTER_BY_VALUE', -2, 2]]:
            expected = self.client.execute_command('TS.RANGE', key, '-', '+10095ms', *options)
            assert len(expected) == 10, options
            command = ['TS.OUTLIERS', key, '-', '+10095ms', *options, *lane]
            on_lane = TSOutliersFullResult.parse(self.client.execute_command(*command))
            assert same_samples(expected, on_lane.samples), options
            tx = self.client.pipeline(transaction=True)
            tx.execute_command(*command)
            [in_multi] = tx.execute()
            assert same_samples(expected, TSOutliersFullResult.parse(in_multi).samples), options

            # A window TS.RANGE finds empty is empty everywhere, whatever detection makes of it.
            assert self.client.execute_command('TS.RANGE', key, '-', '+30ms', *options) == []
            command = ['TS.OUTLIERS', key, '-', '+30ms', *options, *lane]
            with pytest.raises(ResponseError) as on_lane_err:
                self.client.execute_command(*command)
            tx = self.client.pipeline(transaction=True)
            tx.execute_command(*command)
            [in_multi_err] = tx.execute(raise_on_error=False)
            assert str(in_multi_err) == str(on_lane_err.value), options

    def test_latest_includes_the_open_bucket(self):
        src, dest = 'test:outliers:range:src', 'test:outliers:range:dest'
        self.client.execute_command('TS.CREATE', src)
        self.client.execute_command('TS.CREATE', dest)
        self.client.execute_command('TS.CREATERULE', src, dest, 'AGGREGATION', 'avg', 10000)
        for i in range(105):
            self.client.execute_command('TS.ADD', src, self.START + i * 1000, i % 7)
        expected = self.client.execute_command('TS.RANGE', dest, '-', '+', 'LATEST')
        without = self.client.execute_command('TS.RANGE', dest, '-', '+')
        assert len(expected) == len(without) + 1
        full = TSOutliersFullResult.parse(self.client.execute_command(
            'TS.OUTLIERS', dest, '-', '+', 'LATEST', 'OUTPUT', 'FULL'))
        assert same_samples(expected, full.samples)

    def test_options_may_come_in_any_order(self):
        key = 'test:outliers:range:order'
        self.create_irregular_series(key)
        # Method options end at a range option, and FILTER_BY_TS ends at an outlier clause.
        full = TSOutliersFullResult.parse(self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+', 'METHOD', 'esd', 'ALPHA', 0.01, 'COUNT', 40,
            'OUTPUT', 'FULL'))
        assert len(full.samples) == 40
        assert float(full.parameters['alpha']) == 0.01
        timestamps = [self.START + i * 1000 for i in range(10)]
        full = TSOutliersFullResult.parse(self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+', 'FILTER_BY_TS', *timestamps, 'METHOD', 'zscore',
            'OUTPUT', 'FULL'))
        assert [s.timestamp for s in full.samples] == timestamps

    def test_a_gap_in_counts_is_a_dip(self):
        """`count` buckets with EMPTY report a gap as zeros, which detection sees."""
        key = 'test:outliers:range:gap'
        pipe = self.client.pipeline(transaction=False)
        for i in range(200):
            if not 100 <= i < 120:
                pipe.execute_command('TS.ADD', key, self.START + i * 1000, 1.0)
        pipe.execute()
        outliers = convert_anomaly_entries(self.client.execute_command(
            'TS.OUTLIERS', key, '-', '+', 'AGGREGATION', 'count', 5000, 'EMPTY', 'METHOD', 'iqr'))
        gap = [self.START + i * 1000 for i in range(100, 120, 5)]
        assert [entry.timestamp for entry in outliers] == gap
        assert all(entry.value == 0.0 and entry.signal == -1 for entry in outliers)

    def test_align_is_checked_against_the_bounds_as_written(self):
        """`ALIGN start` needs an explicit start and `ALIGN end` an explicit end, as in TS.RANGE."""
        key = 'test:outliers:range:align'
        self.create_irregular_series(key)
        for frm, to, align in [('-', '+', 'start'), ('-', '+', 'end'), ('-', 1000, 'start'),
                               (1000, '+', 'end')]:
            options = ['ALIGN', align, 'AGGREGATION', 'avg', 1000]
            with pytest.raises(ResponseError) as expected:
                self.client.execute_command('TS.RANGE', key, frm, to, *options)
            with pytest.raises(ResponseError) as got:
                self.client.execute_command('TS.OUTLIERS', key, frm, to, *options)
            assert str(got.value) == str(expected.value), (frm, to, align)

    def test_multiple_aggregators_are_refused(self):
        key = 'test:outliers:range:multi-agg'
        self.create_irregular_series(key)
        with pytest.raises(ResponseError, match='single aggregator'):
            self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'AGGREGATION', 'avg,max', 10000)

    def test_misplaced_options_are_refused(self):
        key = 'test:outliers:range:misplaced'
        self.create_irregular_series(key)
        with pytest.raises(ResponseError, match='unknown option OUTLIERS EMPTY'):
            self.client.execute_command(
                'TS.OUTLIERS', key, '-', '+', 'AGGREGATION', 'avg', 1000, 'METHOD', 'iqr', 'EMPTY')
        with pytest.raises(ResponseError):
            self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'COUNT', 0)

    def test_the_cap_counts_the_analyzed_series(self):
        """Buckets are what is analyzed: 6,000 samples in 60 s buckets fit a cap of 1,000,
        while one-millisecond EMPTY buckets over the same data do not."""
        key = 'test:outliers:range:cap'
        create_background_sized_series(self.client, key)
        self.client.execute_command('CONFIG', 'SET', MAX_SAMPLES_CONFIG, 1000)
        try:
            with pytest.raises(ResponseError, match='holds more than the limit of 1000 samples'):
                self.client.execute_command('TS.OUTLIERS', key, '-', '+')
            assert self.client.execute_command(
                'TS.OUTLIERS', key, '-', '+', 'AGGREGATION', 'avg', 60000) is not None
            with pytest.raises(ResponseError, match='holds more than the limit of 1000 samples'):
                self.client.execute_command(
                    'TS.OUTLIERS', key, '-', '+', 'AGGREGATION', 'count', 1, 'EMPTY')
            # COUNT keeps an over-long raw range under the cap.
            assert self.client.execute_command(
                'TS.OUTLIERS', key, '-', '+', 'COUNT', 1000) is not None
        finally:
            self.client.execute_command('CONFIG', 'SET', MAX_SAMPLES_CONFIG, 1000000)

    def test_full_reply_echoes_the_bucketing(self):
        key = 'test:outliers:range:echo'
        self.create_irregular_series(key)
        frm = self.START + 3000

        def as_dict(reply):
            if isinstance(reply, dict):
                return {k.decode() if isinstance(k, bytes) else k: v for k, v in reply.items()}
            return {(k.decode() if isinstance(k, bytes) else k): v
                    for k, v in zip(reply[::2], reply[1::2])}

        full = as_dict(self.client.execute_command(
            'TS.OUTLIERS', key, frm, '+', 'ALIGN', 'start', 'AGGREGATION', 'max', 7000,
            'BUCKETTIMESTAMP', 'mid', 'EMPTY', 'OUTPUT', 'FULL'))
        echo = {k: (v.decode() if isinstance(v, bytes) else v)
                for k, v in as_dict(full['aggregation']).items()}
        assert echo['aggregator'] == 'max'
        assert echo['bucket_duration'] == 7000
        assert echo['bucket_timestamp'] == 'mid'
        assert echo['empty'] in (1, True)
        assert echo['align'] == frm

        raw = as_dict(self.client.execute_command('TS.OUTLIERS', key, '-', '+', 'OUTPUT', 'FULL'))
        assert 'aggregation' not in raw

    def test_a_clock_bound_is_read_once(self):
        """`*` is resolved once: the buckets the lane builds lie on the grid FULL reports,
        however much later the lane runs."""
        key = 'test:outliers:range:clock'
        self.create_irregular_series(key)
        slow = 'test:outliers:range:clock:slow'
        create_dense_chunk_series(self.client, slow)
        # About 50 ms each on the lane: queued ahead, they hold the request back past a tick.
        slow_job = resp_command(
            'TS.OUTLIERS', slow, 1000, 1000 + 1199 * 1000, 'METHOD', 'zscore', 'SEASONALITY', 24, 168)
        command = ['TS.OUTLIERS', key, '-', '*', 'ALIGN', 'end', 'AGGREGATION', 'avg', 7000,
                   'METHOD', 'rcf', 'NUM_TREES', 256, 'SAMPLE_SIZE', 4096, 'OUTPUT', 'FULL']
        for _ in range(3):
            fillers = [socket.create_connection((self.server.bind_ip, self.server.port))
                       for _ in range(8)]
            try:
                for filler in fillers:
                    filler.sendall(slow_job)
                reply = self.client.execute_command(*command)
            finally:
                for filler in fillers:
                    filler.close()
            full = TSOutliersFullResult.parse(reply)
            fields = reply if isinstance(reply, dict) else dict(zip(reply[::2], reply[1::2]))
            echo = fields.get(b'aggregation', fields.get('aggregation'))
            echo = echo if isinstance(echo, dict) else dict(zip(echo[::2], echo[1::2]))
            align = int(echo.get(b'align', echo.get('align')))
            assert full.samples
            off_grid = [s.timestamp for s in full.samples if (s.timestamp - align) % 7000]
            assert off_grid == [], align
