import math
import os

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from valkey import ResponseError, Valkey, ValkeyCluster
from valkeytestframework.conftest import resource_port_tracker
from valkey_timeseries_test_case import ValkeyTimeSeriesClusterTestCase
from twa_strategies import LIST_PARTNERS, MODULE_PARTNERS, load, mismatch, range_query, series
import pytest


def _exact(reply):
    """A reply with every number as a float and NaN as a string, so `==` compares bits."""
    if isinstance(reply, (list, tuple)):
        return [_exact(part) for part in reply]
    value = float(reply)
    return "NaN" if math.isnan(value) else value


class TestTimeSeriesMRangeClustered(ValkeyTimeSeriesClusterTestCase):
    """Integration tests for TS.MRANGE and TS.MREVRANGE in clustered mode."""

    def test_twa_grouping_and_count_across_shards(self):
        """Owners calculate TWA with neighbors outside the query window."""
        cluster = self.new_cluster_client()
        keys = ["twa:{slot1}:left", "twa:{slot2}:right"]
        assert cluster.get_node_from_key(keys[0]).name != cluster.get_node_from_key(keys[1]).name
        for key, points in zip(keys, [
            [(0, 1), (9, "NaN"), (10, 4), (19, 8), (20, 3), (29, 6), (30, 7)],
            [(0, 2), (9, 9), (10, "NaN"), (19, 3), (20, 5), (29, "NaN"), (30, 8)],
        ]):
            cluster.execute_command("TS.CREATE", key, "LABELS", "group", "twa")
            for timestamp, value in points:
                cluster.execute_command("TS.ADD", key, timestamp, value)
        coordinator = self.new_client_for_primary(0)
        forward = [cluster.execute_command("TS.RANGE", key, 5, 30,
                                           "AGGREGATION", "twa", 10, "EMPTY")
                   for key in keys]
        expected = [(row[0], sum(float(source[index][1]) for source in forward))
                    for index, row in enumerate(forward[0])]
        assert len({len(rows) for rows in forward}) == 1
        for command in ("TS.MRANGE", "TS.MREVRANGE"):
            reverse = command == "TS.MREVRANGE"
            result = coordinator.execute_command(
                command, 5, 30, "AGGREGATION", "twa", 10, "EMPTY", "COUNT", 2,
                "FILTER", "group=twa", "GROUPBY", "group", "REDUCE", "sum")
            rows = [(int(t), float(v)) for t, v in result[0][2]]
            wanted = (expected[::-1] if reverse else expected)[:2]
            assert [t for t, _ in rows] == [t for t, _ in wanted]
            assert [v for _, v in rows] == pytest.approx([v for _, v in wanted])
            # Ungrouped reverse rows retain their own traversal direction.
            result = coordinator.execute_command(
                command, 5, 30, "AGGREGATION", "twa", 10, "EMPTY", "COUNT", 2,
                "FILTER", "group=twa")
            expected_by_key = {
                key.encode(): cluster.execute_command(
                    "TS.REVRANGE" if reverse else "TS.RANGE", key, 5, 30,
                    "AGGREGATION", "twa", 10, "EMPTY", "COUNT", 2)
                for key in keys
            }
            for key, _, rows in result:
                wanted = expected_by_key[key]
                assert [t for t, _ in rows] == [t for t, _ in wanted]
                assert [float(v) for _, v in rows] == pytest.approx([float(v) for _, v in wanted])

    def test_twa_reverse_count_equals_the_forward_rows_reversed(self):
        """A reverse read lists the forward rows newest first (DIV-0073), whichever shard path
        serves it: a reducer the shards cannot pre-reduce, and columns beside twa on the
        coordinator's own series. 100 at 19 lifts bucket 20 above 1 only through its
        incoming line."""
        cluster = self.new_cluster_client()
        keys = ["twa:{slot1}:left", "twa:{slot2}:right"]
        assert cluster.get_node_from_key(keys[0]).name != cluster.get_node_from_key(keys[1]).name
        for key in keys:
            cluster.execute_command("TS.CREATE", key, "LABELS", "group", "twa")
            for timestamp, value in ((11, 0), (19, 100), (21, 0), (28, 0), (31, 0)):
                cluster.execute_command("TS.ADD", key, timestamp, value)
        coordinator = self.new_client_for_primary(0)

        def rows(reply):
            return [[int(row[0]), *map(float, row[1:])] for row in reply]

        query = (5, 30, "AGGREGATION", "twa", 10)
        grouped = ("FILTER", "group=twa", "GROUPBY", "group", "REDUCE", "share>1")
        forward = rows(coordinator.execute_command("TS.MRANGE", *query, *grouped)[0][2])
        assert forward == [[10, 1.0], [20, 1.0]]
        backward = coordinator.execute_command("TS.MREVRANGE", *query, "COUNT", 2, *grouped)
        assert rows(backward[0][2]) == forward[::-1]

        mixed = (5, 30, "AGGREGATION", "twa,avg", 10)
        replies = coordinator.execute_command("TS.MREVRANGE", *mixed, "COUNT", 2, "FILTER", "group=twa")
        assert len(replies) == 2
        for key, _, reply in replies:
            forward = rows(cluster.execute_command("TS.RANGE", key.decode(), *mixed))
            assert rows(reply) == forward[::-1][:2], key

    @settings(max_examples=int(os.environ.get("TWA_MAX_EXAMPLES", "100")) // 4,
              derandomize=not os.environ.get("TWA_RANDOM"),
              deadline=None,
              suppress_health_check=[HealthCheck.function_scoped_fixture,
                                     HealthCheck.filter_too_much])
    @given(data=st.data())
    def test_twa_rows_of_each_shard_equal_its_own_range(self, data):
        """Ungrouped TS.MRANGE and TS.MREVRANGE list each series' own TS.RANGE or
        TS.REVRANGE rows, whichever shard owns it."""
        cluster = self.new_cluster_client()
        keys = ["twa:{slot1}:left", "twa:{slot2}:right"]
        members = [data.draw(series(near_limit=False), label=key) for key in keys]
        for key, samples in zip(keys, members):
            cluster.delete(key)
            load(cluster, key, samples, "LABELS", "group", "twa")
        both = sorted((s for samples in members for s in samples), key=lambda s: s[0])
        command = data.draw(range_query("unused", both, LIST_PARTNERS + MODULE_PARTNERS),
                            label="command")
        name = command[0].removeprefix("TS.")
        replies = self.new_client_for_primary(0).execute_command(
            f"TS.M{name}", *command[2:], "FILTER", "group=twa")
        actual = {key.decode(): _exact(reply) for key, _, reply in replies}
        expected = {key: _exact(cluster.execute_command(f"TS.{name}", key, *command[2:]))
                    for key in keys}
        assert expected == actual, mismatch(members=members, command=command)

    def setup_clustered_data(self):
        """Create test time series with hash tags for cluster slot alignment."""
        # Use hash tags to control slot distribution
        cluster_client: ValkeyCluster = self.new_cluster_client()

        cluster_client.execute_command('TS.CREATE', 'ts:{slot1}:temp1', 'LABELS', 'sensor', 'temp', 'region', 'east')
        cluster_client.execute_command('TS.CREATE', 'ts:{slot1}:temp2', 'LABELS', 'sensor', 'temp', 'region', 'west')
        cluster_client.execute_command('TS.CREATE', 'ts:{slot2}:humid1', 'LABELS', 'sensor', 'humid', 'region', 'east')
        cluster_client.execute_command('TS.CREATE', 'ts:{slot2}:humid2', 'LABELS', 'sensor', 'humid', 'region', 'west')

        self.start_ts = 1000

        for i in range(0, 100, 10):
            cluster_client.execute_command('TS.ADD', 'ts:{slot1}:temp1', self.start_ts + i, 20 + i / 10)
            cluster_client.execute_command('TS.ADD', 'ts:{slot1}:temp2', self.start_ts + i, 25 + i / 10)
            cluster_client.execute_command('TS.ADD', 'ts:{slot2}:humid1', self.start_ts + i, 50 + (i % 20))
            cluster_client.execute_command('TS.ADD', 'ts:{slot2}:humid2', self.start_ts + i, 60 + (i % 15))

    def test_mrange_cme_rejects_unbounded_filter(self):
        """A 'match everything' filter list must still carry a positive matcher.

        The tests below use 'sensor=~"[a-z]+"' / 'region=~"[a-z]+"' to select every series:
        every value here is lowercase letters. 'sensor!=none' selects the same set but is a
        negative matcher, so a filter list containing only that has nothing to intersect
        against but the whole keyspace and is rejected. So is 'sensor=~".+"': it is the
        presence check 'sensor!=', which RedisTimeSeries does not accept as a positive matcher.
        """
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        self.assert_filters_rejected('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                     'FILTER', 'sensor!=none', client=client)
        self.assert_filters_rejected('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                     'FILTER', 'sensor=~".+"', client=client)

        # The bounded form selects every series, since all of them have a matching 'sensor'.
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'FILTER', 'sensor=~"[a-z]+"')
        assert len(result) == 4

    def test_mrange_cme_basic(self):
        """Test TS.MRANGE across series in different hash slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'FILTER', 'sensor=temp')

        assert len(result) == 2
        for series in result:
            assert series[0] in [b'ts:{slot1}:temp1', b'ts:{slot1}:temp2']
            assert len(series[2]) == 10

    def test_mrange_cme_with_aggregation(self):
        """Test TS.MRANGE with aggregation across different slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)

        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'AGGREGATION', 'avg', 20,
                                        'FILTER', 'region=east')

        assert len(result) == 2
        for series in result:
            assert series[0] in [b'ts:{slot1}:temp1', b'ts:{slot2}:humid1']
            assert len(series[2]) in [5, 6]

    def test_mrange_cme_groupby(self):
        """Test TS.MRANGE GROUPBY across series in different slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)

        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'WITHLABELS',
                                        'FILTER', 'region=~"[a-z]+"',
                                        'GROUPBY', 'region',
                                        'REDUCE', 'sum')

        print("GroupBy result", result)

        assert len(result) == 2

        regions_found = set()
        for series in result:
            labels_dict = {item[0]: item[1] for item in series[1]}
            regions_found.add(labels_dict.get(b'region'))
            assert len(series[2]) == 10

        assert regions_found == {b'east', b'west'}

    def test_mrange_cme_groupby_with_aggregation(self):
        """Test TS.MRANGE GROUPBY with AGGREGATION across slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'AGGREGATION', 'avg', 20,
                                        'WITHLABELS',
                                        'FILTER', 'sensor=~"[a-z]+"',
                                        'GROUPBY', 'sensor',
                                        'REDUCE', 'max')

        assert len(result) == 2

        sensors_found = set()
        for series in result:
            labels_dict = {item[0]: item[1] for item in series[1]}
            sensors_found.add(labels_dict.get(b'sensor'))
            assert labels_dict[b'__reducer__'] == b'max'

        assert sensors_found == {b'temp', b'humid'}

    def test_mrange_cme_count(self):
        """Test TS.MRANGE COUNT across different slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'COUNT', 3,
                                        'FILTER', 'region=west')

        assert len(result) == 2
        for series in result:
            assert len(series[2]) == 3
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps[0] == self.start_ts

    def test_mrange_cme_groupby_count(self):
        """Test TS.MRANGE GROUPBY with COUNT across slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'COUNT', 4,
                                        'FILTER', 'sensor=~"[a-z]+"',
                                        'GROUPBY', 'region',
                                        'REDUCE', 'avg')

        assert len(result) == 2
        for series in result:
            assert len(series[2]) == 4

    def test_mrange_cme_withlabels(self):
        """Test TS.MRANGE WITHLABELS across different slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'WITHLABELS',
                                        'FILTER', 'region=east')

        assert len(result) == 2
        for series in result:
            labels_dict = {item[0]: item[1] for item in series[1]}
            assert labels_dict[b'region'] == b'east'
            assert b'sensor' in labels_dict

    def test_mrange_cme_selected_labels(self):
        """Test TS.MRANGE SELECTED_LABELS across different slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'SELECTED_LABELS', 'region',
                                        'FILTER', 'sensor=~"[a-z]+"')

        assert len(result) == 4
        for series in result:
            labels_dict = {item[0]: item[1] for item in series[1]}
            assert len(labels_dict) == 1
            assert b'region' in labels_dict

    def test_mrange_cme_filter_by_value(self):
        """Test TS.MRANGE FILTER_BY_VALUE across different slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'FILTER_BY_VALUE', 55, 70,
                                        'FILTER', 'sensor=humid')

        assert len(result) == 2
        for series in result:
            for ts, val in series[2]:
                val = float(val.decode())
                assert 55 <= val <= 70

    @pytest.mark.parametrize('command, options', [
        ('TS.MRANGE', []),
        ('TS.MREVRANGE', []),
        ('TS.MRANGE', ['AGGREGATION', 'sum', 10]),
        ('TS.MRANGE', ['AGGREGATION', 'sum', 10, 'EMPTY']),
        ('TS.MRANGE', ['AGGREGATION', 'sum,max', 10]),
    ])
    def test_mrange_cme_filter_by_ts_outside_window_matches_nothing(self, command, options):
        """Every FILTER_BY_TS entry outside the window leaves nothing to match.

        That must stay distinct from "no filter", which returns the whole window. Each series
        is still listed, with no samples, as it is on a standalone server.
        """
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command(command, self.start_ts, self.start_ts + 90,
                                        'FILTER_BY_TS', self.start_ts - 500,
                                        *options,
                                        'FILTER', 'sensor=~"[a-z]+"')

        assert sorted((series[0], series[2]) for series in result) == [
            (b'ts:{slot1}:temp1', []),
            (b'ts:{slot1}:temp2', []),
            (b'ts:{slot2}:humid1', []),
            (b'ts:{slot2}:humid2', []),
        ]

    def test_mrange_cme_filter_by_ts_outside_window_groupby(self):
        """A FILTER_BY_TS entirely outside the window leaves every group with no samples."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 90,
                                        'FILTER_BY_TS', self.start_ts - 500,
                                        'FILTER', 'sensor=~"[a-z]+"',
                                        'GROUPBY', 'sensor', 'REDUCE', 'sum')

        assert sorted((group[0], group[2]) for group in result) == [
            (b'sensor=humid', []),
            (b'sensor=temp', []),
        ]

    def test_mrange_cme_filter_by_ts_outside_window_excludeempty(self):
        """EXCLUDEEMPTY drops every series a FILTER_BY_TS outside the window has emptied."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 90,
                                        'FILTER_BY_TS', self.start_ts - 500,
                                        'EXCLUDEEMPTY',
                                        'FILTER', 'sensor=~"[a-z]+"')

        assert result == []

    def test_mrange_cme_filter_by_ts_partly_outside_window(self):
        """Only the entries inside the window return samples."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 90,
                                        'FILTER_BY_TS', self.start_ts - 500, self.start_ts + 50,
                                        'FILTER', 'sensor=temp')

        assert len(result) == 2
        for series in result:
            assert [sample[0] for sample in series[2]] == [self.start_ts + 50]

    def test_mrange_cme_empty_fill_sees_filter_by_ts_entries_outside_the_window(self):
        """Shards get the whole list, so entries past each edge let EMPTY fill out to it."""
        client = self.new_client_for_primary(0)
        cluster_client: ValkeyCluster = self.new_cluster_client()
        for key in ('ts:{slot1}:fill', 'ts:{slot2}:fill'):
            for timestamp, value in ((10, 1), (55, 2), (90, 3)):
                cluster_client.execute_command('TS.ADD', key, timestamp, value, 'LABELS', 'k', 'fill')

        result = client.execute_command('TS.MRANGE', 50, 70,
                                        'FILTER_BY_TS', 10, 55, 90,
                                        'AGGREGATION', 'sum', 5, 'EMPTY',
                                        'FILTER', 'k=fill')

        assert len(result) == 2
        for series in result:
            assert series[2] == [[50, b'0'], [55, b'2'], [60, b'0'], [65, b'0'], [70, b'0']]

    def test_mrevrange_cme_last_empty_fill_around_stored_nan(self):
        """Shards aggregate ascending, but `last` still fills as the newest-first reply requires.

        Expected rows are replies from the pinned reference. Forward, bucket 10 would be NaN.
        """
        client = self.new_client_for_primary(0)
        cluster_client: ValkeyCluster = self.new_cluster_client()
        for key in ('ts:{slot1}:nan', 'ts:{slot2}:nan'):
            for timestamp, value in ((0, 5), (10, 'nan'), (100, 7)):
                cluster_client.execute_command('TS.ADD', key, timestamp, value, 'LABELS', 'k', 'nan')

        result = client.execute_command('TS.MREVRANGE', 10, 200,
                                        'AGGREGATION', 'last', 10, 'EMPTY',
                                        'FILTER', 'k=nan')

        assert len(result) == 2
        for series in result:
            assert series[2] == [[100, b'7']] + [[t, b'5'] for t in range(90, 0, -10)]

    @pytest.mark.parametrize('options, expected', [
        pytest.param(['COUNT', 2], [[6000, b'2'], [5000, b'9']], id='raw'),
        pytest.param(['COUNT', 1, 'FILTER_BY_VALUE', 4, 6], [[250, b'5']], id='raw-value-filter'),
        pytest.param(['COUNT', 1, 'FILTER_BY_TS', 0, 250], [[250, b'5']], id='raw-timestamp-filter'),
        pytest.param(['COUNT', 2, 'AGGREGATION', 'sum', 100],
                     [[6000, b'2'], [5000, b'9']], id='aggregated'),
        pytest.param(['COUNT', 1, 'FILTER_BY_VALUE', 4, 6, 'AGGREGATION', 'sum', 100],
                     [[200, b'5']], id='aggregated-value-filter-widens'),
        pytest.param(['COUNT', 2, 'FILTER_BY_TS', 0, 250, 5000, 'AGGREGATION', 'sum', 100],
                     [[5000, b'9'], [200, b'5']], id='aggregated-timestamp-filter'),
        pytest.param(['COUNT', 3, 'AGGREGATION', 'sum', 100, 'EMPTY'],
                     [[6000, b'2'], [5900, b'0'], [5800, b'0']], id='empty'),
        pytest.param(['COUNT', 3, 'AGGREGATION', 'last', 100, 'EMPTY'],
                     [[6000, b'2'], [5900, b'9'], [5800, b'9']], id='empty-last'),
        pytest.param(['COUNT', 2, 'AGGREGATION', 'avg,max', 100],
                     [[6000, b'2', b'2'], [5000, b'9', b'9']], id='multi-aggregation'),
        pytest.param(['COUNT', 50, 'AGGREGATION', 'sum', 1000],
                     [[6000, b'2'], [5000, b'9'], [0, b'6']], id='count-above-the-buckets'),
    ])
    def test_mrevrange_cme_count_returns_each_series_tail(self, options, expected):
        """Shards keep each series' newest COUNT items, however they choose to read them."""
        client = self.new_client_for_primary(0)
        cluster_client: ValkeyCluster = self.new_cluster_client()
        keys = ('ts:{slot1}:tail', 'ts:{slot2}:tail')
        for key in keys:
            for timestamp, value in ((0, 1), (250, 5), (260, 'nan'), (5000, 9), (6000, 2)):
                cluster_client.execute_command('TS.ADD', key, timestamp, value, 'LABELS', 'k', 'tail')

        result = client.execute_command('TS.MREVRANGE', '-', '+', *options, 'FILTER', 'k=tail')

        assert sorted(series[0].decode() for series in result) == sorted(keys)
        for series in result:
            assert series[2] == expected

    def test_mrevrange_cme_count_with_latest_includes_the_open_bucket(self):
        """LATEST's open bucket is the newest item, so it is part of a shard's tail."""
        client = self.new_client_for_primary(0)
        cluster_client: ValkeyCluster = self.new_cluster_client()
        cluster_client.execute_command('TS.CREATE', 'ts:{slot1}:src')
        cluster_client.execute_command('TS.CREATE', 'ts:{slot1}:dst', 'LABELS', 'k', 'open')
        cluster_client.execute_command('TS.CREATERULE', 'ts:{slot1}:src', 'ts:{slot1}:dst',
                                       'AGGREGATION', 'sum', 100)
        for timestamp, value in ((10, 1), (110, 2), (210, 3), (310, 4)):
            cluster_client.execute_command('TS.ADD', 'ts:{slot1}:src', timestamp, value)

        result = client.execute_command('TS.MREVRANGE', '-', '+', 'LATEST', 'COUNT', 2,
                                        'FILTER', 'k=open')
        assert result[0][2] == [[300, b'4'], [200, b'3']]

        result = client.execute_command('TS.MREVRANGE', '-', '+', 'LATEST', 'COUNT', 2,
                                        'AGGREGATION', 'sum', 200, 'FILTER', 'k=open')
        assert result[0][2] == [[200, b'7'], [0, b'3']]

    def test_mrevrange_cme_count_with_groupby_reduces_each_bucket_fully(self):
        """A bucket in the reply has to include every series holding it, not just the newest."""
        client = self.new_client_for_primary(0)
        cluster_client: ValkeyCluster = self.new_cluster_client()
        for timestamp, value in ((0, 1), (100, 2), (200, 3)):
            cluster_client.execute_command('TS.ADD', 'ts:{slot1}:grp', timestamp, value,
                                           'LABELS', 'k', 'grp')
        for timestamp, value in ((100, 10), (200, 20), (900, 30)):
            cluster_client.execute_command('TS.ADD', 'ts:{slot2}:grp', timestamp, value,
                                           'LABELS', 'k', 'grp')

        for reducer, expected in (('sum', [[900, b'30'], [200, b'23']]),
                                  ('range', [[900, b'0'], [200, b'17']])):
            result = client.execute_command('TS.MREVRANGE', '-', '+', 'COUNT', 2, 'FILTER', 'k=grp',
                                            'GROUPBY', 'k', 'REDUCE', reducer)
            assert result[0][2] == expected, reducer

    @pytest.mark.parametrize('command', ['TS.MRANGE', 'TS.MREVRANGE'])
    def test_mrange_cme_count_with_groupby_spans_members_chunks(self, command):
        """A shard copies only each member's own first or last COUNT samples for a raw group
        COUNT. The group's buckets must still be whole, with members on different timestamp
        grids, ending at different times, over many chunks, on several shards."""
        cluster_client: ValkeyCluster = self.new_cluster_client()
        members = {
            # key: (first timestamp, step, samples)
            'cc:{slot1}:a': (0, 10, 400),
            'cc:{slot2}:b': (5, 15, 250),
            'cc:{slot3}:c': (0, 10, 300),
            'cc:{slot1}:d': (3, 7, 500),
        }
        for n, (key, (first, step, count)) in enumerate(members.items()):
            cluster_client.execute_command('TS.CREATE', key, 'CHUNK_SIZE', 48,
                                           'LABELS', 'kind', 'cc', 'g', 'x')
            args = []
            for i in range(count):
                args += [key, first + i * step, n * 100 + i % 17]
            cluster_client.execute_command('TS.MADD', *args)

        client = self.new_client_for_primary(0)
        for reducer in ('sum', 'share>50', 'max'):
            full = client.execute_command(command, '-', '+', 'FILTER', 'kind=cc',
                                          'GROUPBY', 'g', 'REDUCE', reducer)[0][2]
            for count in (1, 5, 37, 400, 5000):
                result = client.execute_command(command, '-', '+', 'COUNT', count,
                                                'FILTER', 'kind=cc',
                                                'GROUPBY', 'g', 'REDUCE', reducer)
                assert result[0][2] == full[:count], (reducer, count)

    def test_mrange_cme_empty_result(self):
        """Test TS.MRANGE with no matching series across slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'FILTER', 'sensor=nonexistent')

        assert len(result) == 0

    def test_mrange_cme_groupby_reduce_min(self):
        """Test TS.MRANGE GROUPBY with REDUCE min across slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'WITHLABELS',
                                        'FILTER', 'sensor=temp',
                                        'GROUPBY', 'sensor',
                                        'REDUCE', 'min')

        assert len(result) == 1
        labels_dict = {item[0]: item[1] for item in result[0][1]}
        assert labels_dict[b'__reducer__'] == b'min'

        for ts, val in result[0][2]:
            val = float(val.decode())
            assert val >= 20

    def test_mrange_cme_groupby_reduce_max(self):
        """Test TS.MRANGE GROUPBY with REDUCE max across slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'WITHLABELS',
                                        'FILTER', 'sensor=humid',
                                        'GROUPBY', 'region',
                                        'REDUCE', 'max')

        assert len(result) == 2
        for series in result:
            labels_dict = {item[0]: item[1] for item in series[1]}
            assert labels_dict[b'__reducer__'] == b'max'

    def test_mrange_cme_latest(self):
        """Test TS.MRANGE with LATEST flag across slots (compaction)."""
        cluster_client = self.new_cluster_client()

        # Setup source and dest series in different slots
        # Slot 1
        cluster_client.execute_command('TS.CREATE', 'ts:{slot1}:src', 'LABELS', 'type', 'source', 'pair', '1')
        cluster_client.execute_command('TS.CREATE', 'ts:{slot1}:dst', 'LABELS', 'type', 'dest', 'pair', '1')
        cluster_client.execute_command('TS.CREATERULE', 'ts:{slot1}:src', 'ts:{slot1}:dst', 'AGGREGATION', 'sum', 10)

        # Slot 2
        cluster_client.execute_command('TS.CREATE', 'ts:{slot2}:src', 'LABELS', 'type', 'source', 'pair', '2')
        cluster_client.execute_command('TS.CREATE', 'ts:{slot2}:dst', 'LABELS', 'type', 'dest', 'pair', '2')
        cluster_client.execute_command('TS.CREATERULE', 'ts:{slot2}:src', 'ts:{slot2}:dst', 'AGGREGATION', 'sum', 10)

        # Add samples
        # Bucket 1000-1010 (Closed by 1010)
        cluster_client.execute_command('TS.ADD', 'ts:{slot1}:src', 1000, 10)
        cluster_client.execute_command('TS.ADD', 'ts:{slot1}:src', 1005, 10)
        cluster_client.execute_command('TS.ADD', 'ts:{slot2}:src', 1000, 5)
        cluster_client.execute_command('TS.ADD', 'ts:{slot2}:src', 1005, 5)

        # Bucket 1010-1020 (Open)
        cluster_client.execute_command('TS.ADD', 'ts:{slot1}:src', 1010, 20)
        cluster_client.execute_command('TS.ADD', 'ts:{slot1}:src', 1015, 20)
        cluster_client.execute_command('TS.ADD', 'ts:{slot2}:src', 1010, 15)
        cluster_client.execute_command('TS.ADD', 'ts:{slot2}:src', 1015, 15)

        client = self.new_client_for_primary(0)

        # 1. Without LATEST
        result = client.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'type=dest')
        assert len(result) == 2
        for series in result:
            # Should only have the closed bucket (1000)
            assert len(series[2]) == 1
            assert series[2][0][0] == 1000

        # 2. With LATEST
        result = client.execute_command('TS.MRANGE', '-', '+', 'LATEST', 'FILTER', 'type=dest')
        assert len(result) == 2
        for series in result:
            # Should have closed bucket (1000) and open bucket (1010)
            assert len(series[2]) == 2
            timestamps = [s[0] for s in series[2]]
            assert timestamps == [1000, 1010]

            # Check values
            key = series[0].decode()
            if 'ts:{slot1}:dst' in key:
                assert series[2][1][1] == b'40'  # 20 + 20
            elif 'ts:{slot2}:dst' in key:
                assert series[2][1][1] == b'30'  # 15 + 15

    # TS.MREVRANGE ---
    def test_mrevrange_cme(self):
        """Test TS.MREVRANGE across different slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MREVRANGE', self.start_ts, self.start_ts + 100,
                                        'FILTER', 'sensor=humid')

        assert len(result) == 2
        for series in result:
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps == sorted(timestamps, reverse=True)

    def test_mrevrange_cme_groupby(self):
        """Test TS.MREVRANGE GROUPBY across slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MREVRANGE', self.start_ts, self.start_ts + 100,
                                        'FILTER', 'region=~"[a-z]+"',
                                        'GROUPBY', 'sensor',
                                        'REDUCE', 'sum')

        assert len(result) == 2
        for series in result:
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps == sorted(timestamps, reverse=True)

    def test_mrevrange_cme_count_aggregation(self):
        """Test TS.MREVRANGE with COUNT and AGGREGATION across slots."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command('TS.MREVRANGE', self.start_ts, self.start_ts + 100,
                                        'AGGREGATION', 'sum', 25,
                                        'COUNT', 2,
                                        'FILTER', 'region=east')

        assert len(result) == 2
        for series in result:
            assert len(series[2]) == 2
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps == sorted(timestamps, reverse=True)

    def test_mrevrange_cme_withlabels(self):
        """TS.MREVRANGE WITHLABELS across slots returns labels and reverse-ordered samples."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command(
            'TS.MREVRANGE', self.start_ts, self.start_ts + 100,
            'WITHLABELS',
            'FILTER', 'sensor=temp'
        )

        assert len(result) == 2
        for series in result:
            labels_dict = {item[0]: item[1] for item in series[1]}
            assert labels_dict[b'sensor'] == b'temp'
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps == sorted(timestamps, reverse=True)

    def test_mrevrange_cme_selected_labels(self):
        """TS.MREVRANGE SELECTED_LABELS across slots returns only requested labels."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        result = client.execute_command(
            'TS.MREVRANGE', self.start_ts, self.start_ts + 100,
            'SELECTED_LABELS', 'region',
            'FILTER', 'sensor=~"[a-z]+"'
        )

        assert len(result) == 4
        for series in result:
            labels_dict = {item[0].decode(): item[1].decode() for item in series[1]}
            assert set(labels_dict.keys()) == {'region'}
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps == sorted(timestamps, reverse=True)

    def test_mrevrange_cme_latest(self):
        """Test TS.MREVRANGE with LATEST flag across slots (compaction)."""
        cluster_client = self.new_cluster_client()

        # Setup source and dest series in different slots
        cluster_client.execute_command('TS.CREATE', 'ts:{slot1}:src_rev', 'LABELS', 'type', 'source_rev', 'pair', '1')
        cluster_client.execute_command('TS.CREATE', 'ts:{slot1}:dst_rev', 'LABELS', 'type', 'dest_rev', 'pair', '1')
        cluster_client.execute_command('TS.CREATERULE', 'ts:{slot1}:src_rev', 'ts:{slot1}:dst_rev', 'AGGREGATION',
                                       'sum', 10)

        cluster_client.execute_command('TS.CREATE', 'ts:{slot2}:src_rev', 'LABELS', 'type', 'source_rev', 'pair', '2')
        cluster_client.execute_command('TS.CREATE', 'ts:{slot2}:dst_rev', 'LABELS', 'type', 'dest_rev', 'pair', '2')
        cluster_client.execute_command('TS.CREATERULE', 'ts:{slot2}:src_rev', 'ts:{slot2}:dst_rev', 'AGGREGATION',
                                       'sum', 10)

        # Add samples
        # Bucket 1000-1010 (Closed)
        cluster_client.execute_command('TS.ADD', 'ts:{slot1}:src_rev', 1000, 10)
        cluster_client.execute_command('TS.ADD', 'ts:{slot1}:src_rev', 1005, 10)
        cluster_client.execute_command('TS.ADD', 'ts:{slot2}:src_rev', 1000, 5)
        cluster_client.execute_command('TS.ADD', 'ts:{slot2}:src_rev', 1005, 5)

        # Bucket 1010-1020 (Open)
        cluster_client.execute_command('TS.ADD', 'ts:{slot1}:src_rev', 1010, 20)
        cluster_client.execute_command('TS.ADD', 'ts:{slot1}:src_rev', 1015, 20)
        cluster_client.execute_command('TS.ADD', 'ts:{slot2}:src_rev', 1010, 15)
        cluster_client.execute_command('TS.ADD', 'ts:{slot2}:src_rev', 1015, 15)

        client = self.new_client_for_primary(0)

        # 1. Without LATEST
        result = client.execute_command('TS.MREVRANGE', '-', '+', 'FILTER', 'type=dest_rev')
        assert len(result) == 2
        for series in result:
            assert len(series[2]) == 1
            assert series[2][0][0] == 1000

        # 2. With LATEST
        result = client.execute_command('TS.MREVRANGE', '-', '+', 'LATEST', 'FILTER', 'type=dest_rev')
        assert len(result) == 2
        for series in result:
            assert len(series[2]) == 2
            timestamps = [s[0] for s in series[2]]
            # Reverse order
            assert timestamps == [1010, 1000]

            key = series[0].decode()
            if 'ts:{slot1}:dst_rev' in key:
                assert series[2][0][1] == b'40'
            elif 'ts:{slot2}:dst_rev' in key:
                assert series[2][0][1] == b'30'

    def test_mrevrange_cme_strict_latest_empties_destination(self):
        """DIV-0031 under `ts-compatibility-mode strict`, answered across shards.

        Each shard decides for its own destinations: one whose range ends after its last
        stored bucket but before its open one gets no samples, as RedisTimeSeries replies,
        so EXCLUDEEMPTY drops it. GROUPBY members keep their buckets on both engines.
        """
        cluster_client = self.new_cluster_client()
        for tag in ("slot1", "slot2"):
            src, dst = f"ts:{{{tag}}}:sl_src", f"ts:{{{tag}}}:sl_dst"
            cluster_client.execute_command("TS.CREATE", src, "LABELS", "kind", "sl_src")
            cluster_client.execute_command("TS.CREATE", dst, "LABELS", "kind", "sl_dst")
            cluster_client.execute_command("TS.CREATERULE", src, dst, "AGGREGATION", "avg", 500)
            for ts in (0, 500, 1000, 1600):  # stored buckets 0 and 500; open bucket 1500
                cluster_client.execute_command("TS.ADD", src, ts, 1)

        primaries = [self.new_client_for_primary(i) for i in range(len(self.replication_groups))]
        query = ("TS.MREVRANGE", "-", 1200, "LATEST", "AGGREGATION", "avg", 500)
        try:
            for primary in primaries:
                primary.execute_command("CONFIG", "SET", "ts.ts-compatibility-mode", "strict")
            client = primaries[0]

            result = client.execute_command(*query, "FILTER", "kind=sl_dst")
            assert len(result) == 2
            assert all(series[2] == [] for series in result), result

            assert client.execute_command(*query, "EXCLUDEEMPTY", "FILTER", "kind=sl_dst") == []

            grouped = client.execute_command(
                *query, "FILTER", "kind=sl_dst", "GROUPBY", "kind", "REDUCE", "count"
            )
            assert [row[0] for row in grouped[0][2]] == [1000, 500, 0], grouped

            # The range end at the last stored bucket is outside the window.
            at_last = client.execute_command(
                "TS.MREVRANGE", "-", 1000, "LATEST", "AGGREGATION", "avg", 500,
                "FILTER", "kind=sl_dst",
            )
            assert all([row[0] for row in s[2]] == [1000, 500, 0] for s in at_last), at_last
        finally:
            for primary in primaries:
                primary.execute_command("CONFIG", "SET", "ts.ts-compatibility-mode", "extended")

        result = client.execute_command(*query, "FILTER", "kind=sl_dst")
        assert all([row[0] for row in s[2]] == [1000, 500, 0] for s in result), result

    def test_mrange_cme_exclude_empty(self):
        """EXCLUDEEMPTY drops empty series regardless of which shard owns them.

        The series with no in-range samples are split across two slots, so a
        correct result requires both the shard-side pre-filter and the
        coordinator's authoritative pass to agree.
        """
        self.setup_clustered_data()

        cluster_client: ValkeyCluster = self.new_cluster_client()
        # Two more series matching 'sensor=temp'/'sensor=humid', one per slot,
        # with samples well outside the queried range.
        cluster_client.execute_command('TS.CREATE', 'ts:{slot1}:temp3', 'LABELS', 'sensor', 'temp', 'region', 'north')
        cluster_client.execute_command('TS.CREATE', 'ts:{slot2}:humid3', 'LABELS', 'sensor', 'humid', 'region', 'north')
        cluster_client.execute_command('TS.ADD', 'ts:{slot1}:temp3', 900000, 1)
        cluster_client.execute_command('TS.ADD', 'ts:{slot2}:humid3', 900000, 1)

        client = self.new_client_for_primary(0)

        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'FILTER', 'sensor=~"[a-z]+"')
        assert len(result) == 6
        empty = [series[0] for series in result if len(series[2]) == 0]
        assert sorted(empty) == [b'ts:{slot1}:temp3', b'ts:{slot2}:humid3']

        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'EXCLUDEEMPTY', 'FILTER', 'sensor=~"[a-z]+"')
        assert [series[0] for series in result] == [
            b'ts:{slot1}:temp1', b'ts:{slot1}:temp2',
            b'ts:{slot2}:humid1', b'ts:{slot2}:humid2',
        ]

        result = client.execute_command('TS.MREVRANGE', self.start_ts, self.start_ts + 100,
                                        'EXCLUDEEMPTY', 'FILTER', 'sensor=~"[a-z]+"')
        assert len(result) == 4
        for series in result:
            timestamps = [sample[0] for sample in series[2]]
            assert timestamps == sorted(timestamps, reverse=True)

    def test_mrange_cme_exclude_empty_with_groupby_is_an_error(self):
        """The GROUPBY conflict is rejected at parse time, before any fanout."""
        self.setup_clustered_data()

        client = self.new_client_for_primary(0)
        for command in ('TS.MRANGE', 'TS.MREVRANGE'):
            with pytest.raises(ResponseError, match="TSDB: EXCLUDEEMPTY is not allowed with GROUPBY"):
                client.execute_command(command, self.start_ts, self.start_ts + 100,
                                       'EXCLUDEEMPTY', 'FILTER', 'sensor=~"[a-z]+"',
                                       'GROUPBY', 'region', 'REDUCE', 'max')

    def tag_per_primary(self, cluster_client: ValkeyCluster):
        """Return one hash tag per primary, each owned by a different node.

        The tag -> slot -> node mapping depends on how the harness splits the slot
        range across primaries, so the tags are discovered at runtime rather than
        hard-coded ({slot1} and {slot2} happen to share a primary here).
        """
        by_node = {}
        for i in range(1000):
            tag = f'tag{i}'
            node = cluster_client.get_node_from_key('{%s}' % tag)
            by_node.setdefault((node.host, node.port), tag)
            if len(by_node) == self.CLUSTER_SIZE:
                break

        assert len(by_node) == self.CLUSTER_SIZE, \
            f'found tags for only {len(by_node)} of {self.CLUSTER_SIZE} primaries'
        return [by_node[node] for node in sorted(by_node)]

    def setup_tagged_data(self):
        """One series per primary, all matching FILTER sensor=tagged."""
        cluster_client: ValkeyCluster = self.new_cluster_client()
        tags = self.tag_per_primary(cluster_client)

        self.start_ts = 1000
        keys = []
        for i, tag in enumerate(tags):
            key = f'ts:{{{tag}}}:sensor'
            cluster_client.execute_command('TS.CREATE', key, 'LABELS', 'sensor', 'tagged', 'shard', str(i))
            for offset in range(0, 100, 10):
                cluster_client.execute_command('TS.ADD', key, self.start_ts + offset, i * 100 + offset)
            keys.append(key.encode())
        return tags, keys

    def test_mrange_cme_hashtag_scopes_fanout(self):
        """TS.MRANGE HASHTAG restricts fanout to the shards owning the tags' slots"""
        tags, keys = self.setup_tagged_data()
        client = self.new_client_for_primary(0)

        def mrange_keys(*args):
            result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                            *args, 'FILTER', 'sensor=tagged')
            # Every returned series still carries its samples.
            for series in result:
                assert len(series[2]) == 10
            return sorted(series[0] for series in result)

        # Without HASHTAG every shard answers.
        assert mrange_keys() == sorted(keys)

        # A single tag reaches only the shard owning its slot.
        for tag, key in zip(tags, keys):
            assert mrange_keys('HASHTAG', tag) == [key], f'HASHTAG {tag}'

        # Tags are comma separated and the reply is their union.
        assert mrange_keys('HASHTAG', ','.join(tags[:2])) == sorted(keys[:2])
        assert mrange_keys('HASHTAG', ','.join(tags)) == sorted(keys)

        # The braced form hashes to the same slot as the bare tag.
        assert mrange_keys('HASHTAG', '{%s}' % tags[0]) == [keys[0]]

    def test_mrevrange_cme_hashtag_scopes_fanout(self):
        """HASHTAG scopes TS.MREVRANGE the same way and composes with other options"""
        tags, keys = self.setup_tagged_data()
        client = self.new_client_for_primary(0)

        result = client.execute_command('TS.MREVRANGE', self.start_ts, self.start_ts + 100,
                                        'HASHTAG', tags[2], 'COUNT', 3, 'WITHLABELS',
                                        'FILTER', 'sensor=tagged')
        assert len(result) == 1
        assert result[0][0] == keys[2]
        assert {label_pair[0]: label_pair[1] for label_pair in result[0][1]} == {b'sensor': b'tagged', b'shard': b'2'}

        timestamps = [sample[0] for sample in result[0][2]]
        assert timestamps == [self.start_ts + 90, self.start_ts + 80, self.start_ts + 70]

    def test_mrange_cme_hashtag_with_aggregation_and_groupby(self):
        """A HASHTAG-scoped fanout still aggregates and groups over the shards it reached"""
        tags, keys = self.setup_tagged_data()
        client = self.new_client_for_primary(0)

        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'HASHTAG', ','.join(tags[:2]),
                                        'AGGREGATION', 'max', 100,
                                        'FILTER', 'sensor=tagged')
        assert sorted(series[0] for series in result) == sorted(keys[:2])

        # GROUPBY collapses only the series the HASHTAG-scoped fanout returned.
        result = client.execute_command('TS.MRANGE', self.start_ts, self.start_ts + 100,
                                        'HASHTAG', tags[0],
                                        'FILTER', 'sensor=tagged',
                                        'GROUPBY', 'sensor', 'REDUCE', 'max')
        assert len(result) == 1
        assert result[0][0] == b'sensor=tagged'

    @pytest.mark.parametrize("reducer, east, west", [
        # Partial states: each shard groups its own members.
        pytest.param('sum', 4.0, 2.0, id='partials'),
        # No partial states for `any`: the coordinator groups per-series buckets.
        pytest.param('any>2', 1.0, 0.0, id='per-series'),
    ])
    def test_mrange_cme_groupby_drops_series_without_the_group_label(self, reducer, east, west):
        """A series lacking the GROUPBY label belongs to no group, whoever does the grouping.

        When the coordinator groups what the shards send, a missing label value and an
        empty one look the same on the wire, so a shard that sent such a series had it
        grouped under the empty value ('region='), where standalone, the partials path and
        RedisTimeSeries all leave it out.
        """
        cluster_client: ValkeyCluster = self.new_cluster_client()
        series = {
            'g:{slot1}:a': ('region', 'east'),
            'g:{slot2}:b': ('region', 'west'),
            'g:{slot3}:c': ('region', 'east'),
            'g:{slot1}:d': None,
            'g:{slot2}:e': None,
            'g:{slot3}:f': None,
        }
        for value, (key, label) in enumerate(series.items(), start=1):
            labels = ['kind', 'grp'] + (list(label) if label else [])
            cluster_client.execute_command('TS.CREATE', key, 'LABELS', *labels)
            cluster_client.execute_command('TS.ADD', key, 1000, value)

        client = self.new_client_for_primary(0)
        queries = {
            'plain': [],
            'aggregated': ['AGGREGATION', 'max', 1000],
            # FILTER_BY_TS takes the shard's live read instead of its snapshots.
            'filter_by_ts': ['FILTER_BY_TS', 1000],
        }
        for name, extra in queries.items():
            result = client.execute_command('TS.MRANGE', '-', '+', *extra,
                                            'FILTER', 'kind=grp',
                                            'GROUPBY', 'region', 'REDUCE', reducer)
            groups = {entry[0]: [float(v) for _, v in entry[2]] for entry in result}
            # east = a and c (1, 3), west = b (2); d, e and f are in no group.
            assert groups == {b'region=east': [east], b'region=west': [west]}, (name, result)

        # Without GROUPBY every series still answers.
        result = client.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'kind=grp')
        assert len(result) == len(series)

    def test_mrange_cme_large_resp3_reply_keeps_its_shape(self):
        """A merged reply large enough to be written off the main thread still uses the
        client's protocol: RESP3 gets a map keyed by series, with the samples RESP2 gets."""
        cluster_client: ValkeyCluster = self.new_cluster_client()
        for key in ('big:{slot1}:a', 'big:{slot1}:b', 'big:{slot2}:a', 'big:{slot2}:b'):
            cluster_client.execute_command('TS.CREATE', key, 'LABELS', 'kind', 'big')
            args = []
            for i in range(500):
                args += [key, 1000 + i, i % 13]
            cluster_client.execute_command('TS.MADD', *args)

        query = ('TS.MRANGE', '-', '+', 'WITHLABELS', 'FILTER', 'kind=big')
        primary = self.get_primary(0)
        resp2 = self.new_client_for_primary(0).execute_command(*query)
        resp3 = Valkey(host=primary.bind_ip, port=primary.port, protocol=3).execute_command(*query)

        assert isinstance(resp3, dict)
        assert sorted(resp3) == sorted(series[0] for series in resp2)
        for key, labels, samples in resp2:
            labels3, metadata, samples3 = resp3[key]
            assert labels3 == {name: value for name, value in labels}
            assert metadata == {b'aggregators': []}
            assert samples3 == [[ts, float(value)] for ts, value in samples]
