from valkey_timeseries_test_case import (
    ValkeyTimeSeriesTestCaseBase,
    ValkeyTimeSeriesTestCaseDebugMode,
)
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_equal, wait_for_true
from valkey import ResponseError
import threading
import valkey
import time
import pytest


class TestTimeSeriesMRange(ValkeyTimeSeriesTestCaseBase):

    def setup_data(self):
        # Create test time series with different labels
        self.client.execute_command('TS.CREATE', 'ts1', 'LABELS', 'sensor', 'temp', 'location', 'kitchen')
        self.client.execute_command('TS.CREATE', 'ts2', 'LABELS', 'sensor', 'temp', 'location', 'living_room')
        self.client.execute_command('TS.CREATE', 'ts3', 'LABELS', 'sensor', 'humid', 'location', 'kitchen')
        self.client.execute_command('TS.CREATE', 'ts4', 'LABELS', 'sensor', 'humid', 'location', 'living_room')

        # Add data points
        now = 1000
        self.start_ts = now  # - 100

        for i in range(0, 100, 10):
            # Add temperature readings (incrementing)
            self.client.execute_command('TS.ADD', 'ts1', self.start_ts + i, 20 + i / 10)
            self.client.execute_command('TS.ADD', 'ts2', self.start_ts + i, 25 + i / 10)

            # Add humidity readings (fluctuating)
            self.client.execute_command('TS.ADD', 'ts3', self.start_ts + i, 50 + (i % 20))
            self.client.execute_command('TS.ADD', 'ts4', self.start_ts + i, 60 + (i % 15))

    def test_mrange_basic(self):
        """Test basic TS.MRANGE functionality with filters"""

        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'FILTER', 'sensor=temp')

        # Should return 2 time series
        assert len(result) == 2

        # Each time series should have a key, labels and values
        for series in result:
            assert series[0] in [b'ts1', b'ts2']

            assert isinstance(series[1], list)  # Labels
            assert isinstance(series[2], list)  # values
            # Each series should have 10 data points (0, 10, 20, ..., 100)
            # print(series[1])
            # print(series[2])
            assert len(series[2]) == 10

    def test_mrange_withlabels(self):
        """Test TS.MRANGE with WITHLABELS option"""

        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'WITHLABELS', 'FILTER', 'location=kitchen')

        assert len(result) == 2  # Should return ts1 and ts3

        # Check that labels are returned
        for series in result:
            labels_dict = {item[0].decode(): item[1].decode() for item in series[1]}
            assert labels_dict['location'] == 'kitchen'
            assert labels_dict['sensor'] in ['temp', 'humid']

    def test_mrange_selected_labels(self):
        """Test TS.MRANGE with the SELECTED_LABELS option"""

        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'FILTER', 'sensor=humid', 'SELECTED_LABELS', 'sensor')

        assert len(result) == 2  # Should return ts3 and ts4

        # Check that only selected labels are returned
        for series in result:
            labels_dict = {item[0].decode(): item[1].decode() for item in series[1]}
            assert len(labels_dict) == 1  # Only the 'sensor' label should be returned
            assert labels_dict['sensor'] == 'humid'

    def test_mrange_filter_by_value(self):
        """Test TS.MRANGE with the FILTER_BY_VALUE option"""

        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'FILTER_BY_VALUE', 25, 30, 'FILTER', 'sensor=temp')
        print(result)

        # Should only return ts2 as ts1 values start at 20
        assert len(result) == 2
        for series in result:
            assert series[0] in [b'ts1', b'ts2']
            assert any(25 <= float(sample[1]) <= 30 for sample in series[2])

    def test_mrange_aggregation(self):
        """Test TS.MRANGE with the AGGREGATION option"""
        # Get average temperatures in 20-second buckets

        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'AGGREGATION', 'avg', 20,
                                             'FILTER', 'sensor=temp')

        # Should return 2 time series with ~5 aggregated samples each (100/20=5)
        assert len(result) == 2
        for series in result:
            # Might be 5 or 6 samples depending on the exact bucket alignment
            assert len(series[2]) in [5, 6]

    def test_mrange_groupby(self):
        """Test TS.MRANGE with GROUPBY option"""

        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'AGGREGATION', 'avg', 20,
                                             'FILTER', 'sensor=temp',
                                             'GROUPBY', 'sensor',
                                             'REDUCE', 'sum')

        ts1 = self.client.execute_command('TS.RANGE', 'ts1', self.start_ts, self.start_ts + 100)
        ts2 = self.client.execute_command('TS.RANGE', 'ts2', self.start_ts, self.start_ts + 100)
        print("TS1:", ts1)
        print("TS2:", ts2)
        res_agg = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                              'AGGREGATION', 'avg', 20,
                                              'FILTER', 'sensor=temp')
        # Should return just 1 time series that groups both temperature sensors
        assert len(result) == 1

        # Check values are aggregated (sum of both sensors)
        for ts, val in result[0][2]:
            val = float(val.decode())
            assert val > 40  # Sum of two temp sensors should be > 40

    def test_mrange_groupby_reduce_with_inline_condition(self):
        """GROUPBY/REDUCE reducers take the same inline op value condition
        syntax as AGGREGATION, e.g. REDUCE countif>5."""
        self.setup_data()

        result = self.client.execute_command(
            'TS.MRANGE', self.start_ts, self.start_ts + 100,
            'FILTER', 'sensor=temp',
            'GROUPBY', 'sensor',
            'REDUCE', 'countif>0')

        assert len(result) == 1
        for ts, val in result[0][2]:
            assert float(val) >= 0

    def test_mrange_groupby_reduce_condition_errors(self):
        """A condition-requiring reducer without an inline condition, or a
        condition attached to a reducer that doesn't support one, is an error."""
        self.setup_data()

        with pytest.raises(ResponseError, match="TSDB: missing condition for aggregator"):
            self.client.execute_command(
                'TS.MRANGE', self.start_ts, self.start_ts + 100,
                'FILTER', 'sensor=temp',
                'GROUPBY', 'sensor', 'REDUCE', 'countif')

        with pytest.raises(ResponseError, match="TSDB: aggregation type does not support a filter condition"):
            self.client.execute_command(
                'TS.MRANGE', self.start_ts, self.start_ts + 100,
                'FILTER', 'sensor=temp',
                'GROUPBY', 'sensor', 'REDUCE', 'avg>0')

    @pytest.mark.parametrize('reducer', ['first', 'last', 'rate', 'irate', 'increase'])
    def test_mrange_groupby_rejects_order_and_time_dependent_reducers(self, reducer):
        self.setup_data()

        with pytest.raises(ResponseError, match="TSDB: Invalid reducer type"):
            self.client.execute_command(
                'TS.MRANGE', self.start_ts, self.start_ts + 100,
                'FILTER', 'sensor=temp',
                'GROUPBY', 'sensor', 'REDUCE', reducer)

    def test_mrange_empty(self):

        self.setup_data()

        """Test TS.MRANGE with empty filter results"""
        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'FILTER', 'sensor=nonexistent')

        # Should return an empty list
        assert len(result) == 0

    def test_mrange_complex_filter(self):
        """Test TS.MRANGE with complex filter expressions"""

        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'FILTER', 'sensor=temp', 'location!=kitchen')

        # Should return just ts2 (temp sensor in living room)
        assert len(result) == 1
        assert result[0][0] == b'ts2'

    def test_mrevrange(self):
        """Test TS.MREVRANGE (reverse order)"""

        self.setup_data()

        result = self.client.execute_command('TS.MREVRANGE', self.start_ts, self.start_ts + 100,
                                             'FILTER', 'sensor=temp')
        # Should return 2 time series
        assert len(result) == 2

        # Check that timestamps are in descending order
        for series in result:
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps == sorted(timestamps, reverse=True)

    def test_mrange_count_basic(self):
        """Test TS.MRANGE COUNT returns exactly the requested number of samples"""
        self.setup_data()

        # Request only 3 samples
        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'COUNT', 3, 'FILTER', 'sensor=temp')

        assert len(result) == 2  # Two temperature series
        for series in result:
            assert len(series[2]) == 3  # Exactly 3 samples
            # Verify timestamps are sequential from the start
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps[0] == self.start_ts
            assert timestamps[1] == self.start_ts + 10
            assert timestamps[2] == self.start_ts + 20

    def test_mrange_count_exceeds_available(self):
        """Test TS.MRANGE COUNT when the requested count exceeds available samples"""
        self.setup_data()

        # Request more samples than exist (we have 10, request 20)
        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'COUNT', 20, 'FILTER', 'sensor=humid')

        assert len(result) == 2
        for series in result:
            # Should return all 10 available samples, not fail
            assert len(series[2]) == 10

    def test_mrange_count_with_aggregation_avg(self):
        """Test TS.MRANGE COUNT combined with AGGREGATION avg"""
        self.setup_data()

        # Get average in 20-second buckets, but limit to 2 buckets
        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'AGGREGATION', 'avg', 20,
                                             'COUNT', 2,
                                             'FILTER', 'sensor=temp')

        assert len(result) == 2  # Two temperature series
        for series in result:
            print("series:", series)
            # Should return exactly 2 aggregated samples
            assert len(series[2]) == 2
            # Verify the samples are aggregated values
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps[0] == self.start_ts

    def test_mrange_count_with_aggregation_sum(self):
        """Test TS.MRANGE COUNT combined with the AGGREGATION sum"""
        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'AGGREGATION', 'sum', 30,
                                             'COUNT', 3,
                                             'FILTER', 'sensor=humid')

        assert len(result) == 2
        for series in result:
            print("series:", series)
            assert len(series[2]) == 3
            # Verify values are sums (should be larger than individual readings)
            for ts, val in series[2]:
                val = float(val.decode())
                assert val > 50  # Sum of multiple readings

    def test_mrange_count_with_aggregation_max(self):
        """Test TS.MRANGE COUNT combined with AGGREGATION max"""
        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'AGGREGATION', 'max', 25,
                                             'COUNT', 2,
                                             'FILTER', 'location=kitchen')

        assert len(result) == 2  # ts1 and ts3
        for series in result:
            print("series:", series)
            assert len(series[2]) == 2

    def test_mrange_count_with_groupby(self):
        """Test TS.MRANGE COUNT combined with GROUPBY"""
        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'COUNT', 5,
                                             'FILTER', 'sensor=temp',
                                             'GROUPBY', 'sensor',
                                             'REDUCE', 'sum')

        # Should return 1 grouped series
        assert len(result) == 1
        # Should have exactly 5 samples due to COUNT
        assert len(result[0][2]) == 5

        # Verify timestamps are from the beginning
        timestamps = [sample[0] for sample in result[0][2]]
        expected_timestamps = [self.start_ts + i * 10 for i in range(5)]
        assert timestamps == expected_timestamps

    def test_mrange_count_with_groupby_and_aggregation(self):
        """Test TS.MRANGE COUNT combined with both GROUPBY and AGGREGATION"""
        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'AGGREGATION', 'avg', 20,
                                             'COUNT', 2,
                                             'WITHLABELS',
                                             'FILTER', 'sensor=humid',
                                             'GROUPBY', 'location',
                                             'REDUCE', 'max')

        # Should return 2 grouped series (one per location)
        assert len(result) == 2

        for series in result:
            # Each should have exactly 2 aggregated samples
            assert len(series[2]) == 2

            # Verify groupby labels
            labels_dict = {item[0].decode(): item[1].decode() for item in series[1]}
            assert labels_dict['location'] in ['kitchen', 'living_room']
            assert labels_dict['__reducer__'] == 'max'

    def test_mrange_count_zero(self):
        """Test TS.MRANGE with COUNT 0 (rejected: COUNT must be >= 1)

        COUNT 0 used to return every series with an empty sample list. It is now
        an error, matching RedisTimeSeries — a zero here is a typo, not a request
        for no data, and silently returning nothing hid it (see tests/compat).
        """
        self.setup_data()

        with pytest.raises(ResponseError, match="Invalid COUNT value"):
            self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'COUNT', 0,
                                        'FILTER', 'sensor=temp')

    def test_mrange_count_with_filter_by_value(self):
        """Test TS.MRANGE COUNT combined with FILTER_BY_VALUE"""
        self.setup_data()

        result = self.client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                             'FILTER_BY_VALUE', 20, 30,
                                             'COUNT', 3,
                                             'FILTER', 'sensor=temp')

        for series in result:
            # Should have at most 3 samples
            assert len(series[2]) <= 3
            # All values should be within the filter range
            for ts, val in series[2]:
                val = float(val.decode())
                assert 20 <= val <= 30

    def test_mrange_latest_with_compaction_basic(self):
        """Test TS.MRANGE LATEST returns the latest compacted sample"""
        # Create source series
        self.client.execute_command('TS.CREATE', 'source:temp:1',
                                    'LABELS', 'sensor', 'temp', 'location', 'room1')
        self.client.execute_command('TS.CREATE', 'source:temp:2',
                                    'LABELS', 'sensor', 'temp', 'location', 'room2')

        # Create compaction rules
        self.client.execute_command('TS.CREATE', 'compact:temp:1',
                                    'LABELS', 'sensor', 'temp', 'location', 'room1', 'agg', 'avg')
        self.client.execute_command('TS.CREATE', 'compact:temp:2',
                                    'LABELS', 'sensor', 'temp', 'location', 'room2', 'agg', 'avg')

        self.client.execute_command('TS.CREATERULE', 'source:temp:1', 'compact:temp:1',
                                    'AGGREGATION', 'avg', 60000)
        self.client.execute_command('TS.CREATERULE', 'source:temp:2', 'compact:temp:2',
                                    'AGGREGATION', 'avg', 60000)

        # Add samples to source series
        base_ts = 1000
        for i in range(5):
            self.client.execute_command('TS.ADD', 'source:temp:1', base_ts + i * 10000, 20 + i)
            self.client.execute_command('TS.ADD', 'source:temp:2', base_ts + i * 10000, 25 + i)

        # Add one more recent sample that creates a compacted value
        latest_ts = base_ts + 70000
        self.client.execute_command('TS.ADD', 'source:temp:1', latest_ts, 30)
        self.client.execute_command('TS.ADD', 'source:temp:2', latest_ts, 35)

        # Query without LATEST
        result_no_latest = self.client.execute_command('TS.MRANGE', base_ts, latest_ts,
                                                       'FILTER', 'agg=avg')

        # Query with LATEST
        result_with_latest = self.client.execute_command('TS.MRANGE', base_ts, latest_ts,
                                                         'LATEST',
                                                         'FILTER', 'agg=avg')

        assert len(result_no_latest) == 2
        assert len(result_with_latest) == 2

        # With LATEST should include the most recent compacted sample
        for series in result_with_latest:
            # Should have at least one sample
            assert len(series[2]) >= 1

    def test_mrange_latest_without_compaction(self):
        """Test TS.MRANGE LATEST on non-compacted series has no effect"""
        self.setup_data()

        # Query regular series with LATEST flag
        result_with_latest = self.client.execute_command('TS.MRANGE', self.start_ts,
                                                         self.start_ts + 100,
                                                         'LATEST',
                                                         'FILTER', 'sensor=temp')

        result_without_latest = self.client.execute_command('TS.MRANGE', self.start_ts,
                                                            self.start_ts + 100,
                                                            'FILTER', 'sensor=temp')

        # Results should be identical for non-compacted series
        assert len(result_with_latest) == len(result_without_latest)
        for i in range(len(result_with_latest)):
            assert result_with_latest[i][0] == result_without_latest[i][0]
            assert len(result_with_latest[i][2]) == len(result_without_latest[i][2])

    def test_mrange_latest_empty_range(self):
        """Test TS.MRANGE LATEST with time range that has no compacted data"""
        # Create compaction series
        self.client.execute_command('TS.CREATE', 'source:test')
        self.client.execute_command('TS.CREATE', 'compact:test',
                                    'LABELS', 'status', 'active')
        self.client.execute_command('TS.CREATERULE', 'source:test', 'compact:test',
                                    'AGGREGATION', 'avg', 50000)

        # Add data in a different time range
        base_ts = 100000
        for i in range(5):
            self.client.execute_command('TS.ADD', 'source:test', base_ts + i * 10000, i)

        # Query a range with no data
        result = self.client.execute_command('TS.MRANGE', 1000, 5000,
                                             'LATEST',
                                             'FILTER', 'status=active')

        assert len(result) == 1
        # Should return empty data
        assert len(result[0][2]) == 0

    def setup_exclude_empty_data(self):
        """Three series sharing s=1: `s` and `t` have samples in [-, 500],
        `u` only has one at 2000, and `n` only has a NaN at 150."""
        for key in ('s', 't', 'u', 'n'):
            self.client.execute_command('TS.CREATE', key, 'LABELS', 's', '1', 't', '1')
        self.client.execute_command('TS.MADD',
                                    's', 100, 100, 't', 100, 100,
                                    's', 200, 200, 't', 300, 300,
                                    's', 400, 400, 't', 400, 400,
                                    'u', 2000, 2000)
        self.client.execute_command('TS.ADD', 'n', 150, 'nan')

    def test_mrange_exclude_empty(self):
        """EXCLUDEEMPTY drops matched series that report no samples in the range."""
        self.setup_exclude_empty_data()

        # By default every matched series is reported, `u` with an empty list.
        result = self.client.execute_command('TS.MRANGE', '-', 500, 'FILTER', 's=1')
        assert [series[0] for series in result] == [b'n', b's', b't', b'u']
        assert result[3][2] == []

        result = self.client.execute_command('TS.MRANGE', '-', 500, 'EXCLUDEEMPTY',
                                             'FILTER', 's=1')
        # `u` has no samples in the range; `n`'s only sample is NaN, which is
        # still a reported sample, so it stays.
        assert [series[0] for series in result] == [b'n', b's', b't']

    def test_mrevrange_exclude_empty(self):
        """EXCLUDEEMPTY applies identically to the reverse-order command."""
        self.setup_exclude_empty_data()

        result = self.client.execute_command('TS.MREVRANGE', '-', 500, 'EXCLUDEEMPTY',
                                             'FILTER', 's=1')
        assert [series[0] for series in result] == [b'n', b's', b't']
        for series in result:
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps == sorted(timestamps, reverse=True)

    def test_mrange_exclude_empty_all_series_empty(self):
        """When nothing has samples in the range, the reply is empty rather than
        a list of empty series."""
        self.setup_exclude_empty_data()

        result = self.client.execute_command('TS.MRANGE', 5000, 6000, 'FILTER', 's=1')
        assert len(result) == 4

        result = self.client.execute_command('TS.MRANGE', 5000, 6000, 'EXCLUDEEMPTY',
                                             'FILTER', 's=1')
        assert result == []

    def test_mrange_exclude_empty_after_sample_filters(self):
        """Emptiness is judged on what is reported, so a series emptied by
        FILTER_BY_VALUE or FILTER_BY_TS is excluded too."""
        self.setup_exclude_empty_data()

        # Only `s` and `t` have samples with values in [0, 500]; `u`'s sample is
        # 2000 and `n`'s is NaN, which no value filter matches.
        result = self.client.execute_command('TS.MRANGE', '-', '+', 'EXCLUDEEMPTY',
                                             'FILTER_BY_VALUE', 0, 500, 'FILTER', 's=1')
        assert [series[0] for series in result] == [b's', b't']

        # FILTER_BY_TS terminates its timestamp list at EXCLUDEEMPTY.
        result = self.client.execute_command('TS.MRANGE', '-', '+',
                                             'FILTER_BY_TS', 100, 200, 'EXCLUDEEMPTY',
                                             'FILTER', 's=1')
        assert [series[0] for series in result] == [b's', b't']
        assert [sample[0] for sample in result[0][2]] == [100, 200]
        assert [sample[0] for sample in result[1][2]] == [100]

    def test_mrange_exclude_empty_with_aggregation(self):
        """Under AGGREGATION the rule applies to the produced buckets."""
        self.setup_exclude_empty_data()

        result = self.client.execute_command('TS.MRANGE', '-', 500, 'AGGREGATION', 'sum', 100,
                                             'EXCLUDEEMPTY', 'FILTER', 's=1')
        # `u` produces no buckets in the range. `n`'s only sample is NaN, and sum
        # ignores NaN values, so its single bucket has no values to report either.
        assert [series[0] for series in result] == [b's', b't']

    def test_mrange_exclude_empty_with_selected_labels(self):
        """SELECTED_LABELS ends its label list at EXCLUDEEMPTY rather than
        swallowing the flag as a label name."""
        self.setup_exclude_empty_data()

        result = self.client.execute_command('TS.MRANGE', '-', 500,
                                             'SELECTED_LABELS', 't', 'EXCLUDEEMPTY',
                                             'FILTER', 's=1')
        assert [series[0] for series in result] == [b'n', b's', b't']
        for series in result:
            assert series[1] == [[b't', b'1']]

    def test_mrange_exclude_empty_with_groupby_is_an_error(self):
        """GROUPBY collapses series into groups, so there is no per-series
        emptiness left to act on; the combination is rejected."""
        self.setup_exclude_empty_data()

        for command in ('TS.MRANGE', 'TS.MREVRANGE'):
            # before FILTER
            with pytest.raises(ResponseError, match="TSDB: EXCLUDEEMPTY is not allowed with GROUPBY"):
                self.client.execute_command(command, '-', 500, 'EXCLUDEEMPTY',
                                            'FILTER', 's=1', 'GROUPBY', 't', 'REDUCE', 'max')
            # and after the GROUPBY ... REDUCE block
            with pytest.raises(ResponseError, match="TSDB: EXCLUDEEMPTY is not allowed with GROUPBY"):
                self.client.execute_command(command, '-', 500,
                                            'FILTER', 's=1', 'GROUPBY', 't', 'REDUCE', 'max',
                                            'EXCLUDEEMPTY')

    def test_mrange_exclude_empty_accepted_in_every_option_position(self):
        """The flag is an option token, so it is honored wherever options are
        accepted — including the trailing position the documented syntax uses.

        DIV-0050: RedisTimeSeries rejects the trailing form because its FILTER
        expression list does not stop at EXCLUDEEMPTY. Ours does, like every
        other option token; in this dialect a bare word is a metric-name
        selector, so not stopping would read the documented form as
        `__name__="EXCLUDEEMPTY"` and reply empty instead of erroring.
        """
        self.setup_exclude_empty_data()

        expected = [b'n', b's', b't']
        for args in (
            ('EXCLUDEEMPTY', 'FILTER', 's=1'),
            ('EXCLUDEEMPTY', 'WITHLABELS', 'FILTER', 's=1'),
            ('LATEST', 'EXCLUDEEMPTY', 'FILTER', 's=1'),
            ('FILTER', 's=1', 'EXCLUDEEMPTY'),
        ):
            result = self.client.execute_command('TS.MRANGE', '-', 500, *args)
            assert [series[0] for series in result] == expected, args

    def test_mrange_exclude_empty_case_insensitive(self):
        """Like every other token, the flag is matched case-insensitively."""
        self.setup_exclude_empty_data()

        result = self.client.execute_command('TS.MRANGE', '-', 500, 'excludeempty',
                                             'FILTER', 's=1')
        assert [series[0] for series in result] == [b'n', b's', b't']

    def test_mrange_hashtag_is_accepted_and_ignored_outside_a_cluster(self):
        """HASHTAG only scopes the cluster fanout, so a standalone server still answers in full.

        Like the other option tokens it is honored wherever options are accepted,
        including the trailing position after the FILTER expression list.
        """
        self.setup_data()

        expected = [b'ts1', b'ts2']

        for command in ('TS.MRANGE', 'TS.MREVRANGE'):
            for args in (
                ('HASHTAG', 'anything', 'FILTER', 'sensor=temp'),
                ('HASHTAG', 'a,b,c', 'FILTER', 'sensor=temp'),
                ('HASHTAG', '{braced}', 'FILTER', 'sensor=temp'),
                ('hashtag', 'lowercase', 'FILTER', 'sensor=temp'),
                ('WITHLABELS', 'HASHTAG', 'x', 'FILTER', 'sensor=temp'),
                ('FILTER', 'sensor=temp', 'HASHTAG', 'trailing'),
            ):
                result = self.client.execute_command(command, self.start_ts, self.start_ts + 100, *args)
                assert sorted(series[0] for series in result) == expected, (command, args)
                for series in result:
                    assert len(series[2]) == 10

    def test_mrange_hashtag_requires_a_value(self):
        """An empty HASHTAG value is rejected rather than treated as 'no tags'."""
        self.setup_data()

        for command in ('TS.MRANGE', 'TS.MREVRANGE'):
            with pytest.raises(ResponseError, match="missing HASHTAG argument"):
                self.client.execute_command(command, self.start_ts, self.start_ts + 100,
                                            'HASHTAG', '', 'FILTER', 'sensor=temp')

            with pytest.raises(ResponseError, match="missing HASHTAG argument"):
                self.client.execute_command(command, self.start_ts, self.start_ts + 100,
                                            'FILTER', 'sensor=temp', 'HASHTAG')


class TestTimeSeriesMRangeDeferred(ValkeyTimeSeriesTestCaseDebugMode):
    """A standalone TS.MRANGE large enough to pay for it is answered off the main thread: the
    client is blocked while a ts-mrange lane worker decodes and replies."""

    SERIES = 64
    SAMPLES = 2000

    def load(self, prefix='d'):
        """SERIES x SAMPLES samples under `group=<prefix>`: about 2 ms of decoding alone, past
        the main-thread time above which a lone read is deferred."""
        pipe = self.client.pipeline(transaction=False)
        for i in range(self.SERIES):
            key = f'{prefix}:{i}'
            pipe.execute_command('TS.CREATE', key, 'LABELS', 'group', prefix)
            args = []
            for j in range(self.SAMPLES):
                args += [key, 1000 + j, j % 97]
            pipe.execute_command('TS.MADD', *args)
        pipe.execute()

    def usec_per_call(self, run, times=10):
        self.client.execute_command('CONFIG', 'RESETSTAT')
        for _ in range(times):
            run()
        return self.client.info('commandstats')['cmdstat_ts.mrange']['usec_per_call']

    def test_deferred_mrange_reports_its_lane_time(self):
        """INFO commandstats (and so latency tracking and the slow log) counts the decode a
        deferred read does on the lane, about as much as the same read inline."""
        self.load()
        query = ('TS.MRANGE', '-', '+', 'AGGREGATION', 'sum', 1_000_000, 'FILTER', 'group=d')

        def deferred():
            self.client.execute_command(*query)

        def inline():
            # MULTI keeps the read on the main thread.
            pipe = self.client.pipeline(transaction=True)
            pipe.execute_command(*query)
            pipe.execute()

        deferred_usec = self.usec_per_call(deferred)
        inline_usec = self.usec_per_call(inline)
        # Counting only the main thread's share (taking the snapshot) reports a few percent.
        assert deferred_usec >= inline_usec / 2, (deferred_usec, inline_usec)

    @pytest.mark.parametrize("protocol", [2, 3])
    def test_deferred_reply_has_the_inline_shape(self, protocol):
        """The lane writes the reply in the client's own protocol: RESP3 gets the map form a
        read kept on the main thread gets, RESP2 the array form."""
        self.load()
        client = valkey.Valkey(host=self.server.bind_ip, port=self.server.port, protocol=protocol)
        queries = (
            ('TS.MRANGE', '-', '+', 'WITHLABELS', 'AGGREGATION', 'avg', 100, 'FILTER', 'group=d'),
            ('TS.MREVRANGE', '-', '+', 'AGGREGATION', 'max', 100, 'FILTER', 'group=d',
             'GROUPBY', 'group', 'REDUCE', 'sum'),
        )
        for query in queries:
            deferred = client.execute_command(*query)
            # MULTI keeps the read on the main thread.
            pipe = client.pipeline(transaction=True)
            pipe.execute_command(*query)
            [inline] = pipe.execute()
            assert deferred == inline, query
            if protocol == 3:
                assert isinstance(deferred, dict), query
            else:
                assert isinstance(deferred, list), query

    def load_labelled(self, client, count):
        pipe = client.pipeline(transaction=False)
        for i in range(count):
            key = f'l:{i}'
            pipe.execute_command('TS.CREATE', key, 'LABELS', 'service', 'api', 'host', f'h{i:04}', 'kind', 'l')
            pipe.execute_command('TS.ADD', key, 1000 + i, i)
        pipe.execute()

    # A one-sample series costs the main thread about 0.8 us, and a read is deferred from 350 us:
    # eight are read inline and 600 deferred.
    @pytest.mark.parametrize('count', [8, 600])
    @pytest.mark.parametrize('command', ['TS.MRANGE', 'TS.MREVRANGE'])
    def test_labels_follow_the_request(self, command, count):
        """WITHLABELS replies every label; SELECTED_LABELS those asked for, in the order asked,
        with a null for one the series lacks. An inline and a deferred read agree."""
        self.load_labelled(self.client, count)
        resp3 = valkey.Valkey(host=self.server.bind_ip, port=self.server.port, protocol=3)

        def shown(i):
            return {
                ('WITHLABELS',): [[b'host', f'h{i:04}'.encode()], [b'kind', b'l'], [b'service', b'api']],
                ('SELECTED_LABELS', 'service', 'nope', 'host'):
                    [[b'service', b'api'], [b'nope', None], [b'host', f'h{i:04}'.encode()]],
                (): [],
            }

        try:
            for options in shown(0):
                query = (command, '-', '+', *options, 'FILTER', 'kind=l')
                rows = {row[0]: row[1] for row in self.client.execute_command(*query)}
                assert rows == {f'l:{i}'.encode(): shown(i)[options] for i in range(count)}, options
                rows = {key: row[0] for key, row in resp3.execute_command(*query).items()}
                assert rows == {
                    f'l:{i}'.encode(): {name: value for name, value in shown(i)[options]}
                    for i in range(count)}, options
        finally:
            resp3.close()

    def test_labels_outlive_series_deleted_during_the_read(self):
        """A deferred read holds the labels of series that other clients delete meanwhile, and
        can be the last to let go of them."""
        count = 600
        self.load_labelled(self.client, count)
        writer = self.server.get_new_client()
        query = ('TS.MRANGE', '-', '+', 'WITHLABELS', 'FILTER', 'kind=l')

        def churn():
            for _ in range(15):
                writer.delete(*(f'l:{i}' for i in range(count)))
                self.load_labelled(writer, count)

        churning = threading.Thread(target=churn)
        churning.start()
        while churning.is_alive():
            for key, labels, _ in self.client.execute_command(*query):
                host = f"h{int(key.split(b':')[1]):04}".encode()
                assert labels == [[b'host', host], [b'kind', b'l'], [b'service', b'api']]
        churning.join()
        assert len(self.client.execute_command(*query)) == count

    def test_killed_clients_leave_nothing_blocked(self):
        """Clients killed while their deferred reads are in flight are let go: nothing stays
        blocked, the lane drains, and the next read is answered."""
        self.load()
        query = ('TS.MRANGE', '-', '+', 'FILTER', 'group=d')
        readers = [self.server.get_new_client() for _ in range(16)]
        ids = {reader.client_id() for reader in readers}

        def all_reads_sent():
            # A client is blocked only while the lane decodes its read, a few ms on CI, so
            # polling blocked_clients can miss the whole burst. Once the server has dispatched a
            # reader's MRANGE, CLIENT LIST names it as the reader's last command and keeps it,
            # whether the read is still queued, running or already answered.
            sent = {int(entry['id']) for entry in self.client.client_list()
                    if entry.get('cmd', '').lower() == 'ts.mrange'}
            return ids <= sent

        # Readers whose connection was killed before their reply arrived: their read was still
        # queued, running or unwritten when the kill landed.
        cut_off = []

        def run(reader):
            try:
                reader.execute_command(*query)
            except Exception:  # noqa: BLE001 - killed mid-read, as intended
                cut_off.append(reader)

        threads = [threading.Thread(target=run, args=(r,), daemon=True) for r in readers]
        for thread in threads:
            thread.start()
        wait_for_true(all_reads_sent, timeout=15)
        for client_id in ids:
            self.client.execute_command('CLIENT', 'KILL', 'ID', client_id)
        for thread in threads:
            thread.join(timeout=15)

        wait_for_equal(lambda: self.client.info('clients')['blocked_clients'], 0, timeout=15)
        wait_for_true(lambda: self.debug_metrics()['exec_mrange_running'] == 0
                      and self.debug_metrics()['exec_mrange_queued'] == 0, timeout=15)
        result = self.client.execute_command(*query)
        assert len(result) == self.SERIES
        assert all(len(series[2]) == self.SAMPLES for series in result)
        if not cut_off:
            # Every read was answered before its kill landed, so the checks above did not cover
            # a kill mid-read. Report that rather than pass; waiting for a read to be in flight
            # is the race this test used to lose.
            pytest.skip('every read was answered before the kill landed')
