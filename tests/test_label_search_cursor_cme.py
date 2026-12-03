import pytest
from valkey import ResponseError, ValkeyCluster
from valkeytestframework.conftest import resource_port_tracker
from valkey_timeseries_test_case import ValkeyTimeSeriesClusterTestCase
from common import LabelSearchResponse
from test_label_search_cursor import walk, walked_values


class TestLabelSearchCursorCluster(ValkeyTimeSeriesClusterTestCase):

    def create_hosts(self, count=60):
        cluster: ValkeyCluster = self.new_cluster_client()
        pipe = cluster.pipeline()
        for i in range(count):
            role = 'web' if i % 2 == 0 else 'db'
            labels = ('__name__', f'metric_{i % 11:02d}', 'host', f'{role}-{i // 2:03d}',
                      'role', role, f'label_{i % 9}', 'x')
            # Spread over every shard, each value on two of them.
            # A series is its label set, so the copies differ in `copy`.
            pipe.execute_command('TS.CREATE', f'ts:{{{i % 7}}}:{i}', 'LABELS', *labels, 'copy', 'a')
            pipe.execute_command('TS.CREATE', f'dup:{{{(i + 3) % 7}}}:{i}', 'LABELS', *labels, 'copy', 'b')
        pipe.execute()

    def test_value_pages_merge_across_shards(self):
        self.create_hosts()
        client = self.new_client_for_primary(0)
        full = LabelSearchResponse.parse(client.execute_command('TS.LABELVALUES', 'host', 'LIMIT', 1000))
        expected = [r.value for r in full.results]
        assert len(expected) == 60

        for args in (('LIMIT', 7), ('SORTBY', 'value', 'DESC', 'LIMIT', 5)):
            pages = walk(client, 'TS.LABELVALUES', 'host', *args)
            want = expected if 'DESC' not in args else list(reversed(expected))
            assert walked_values(pages) == want

    def test_score_pages_merge_across_shards(self):
        self.create_hosts()
        client = self.new_client_for_primary(0)
        args = ('host', 'SEARCH', 'web', 'SORTBY', 'score')
        full = LabelSearchResponse.parse(client.execute_command('TS.LABELVALUES', *args, 'LIMIT', 1000))
        pages = walk(client, 'TS.LABELVALUES', *args, 'LIMIT', 4)
        assert walked_values(pages) == [r.value for r in full.results]

    def test_name_pages_merge_across_shards(self):
        self.create_hosts()
        client = self.new_client_for_primary(0)
        for command in ('TS.LABELNAMES', 'TS.METRICNAMES'):
            full = LabelSearchResponse.parse(client.execute_command(command, 'LIMIT', 1000))
            pages = walk(client, command, 'LIMIT', 3)
            assert walked_values(pages) == [r.value for r in full.results], command

    def test_any_node_continues_a_cursor(self):
        self.create_hosts()
        first = LabelSearchResponse.parse(
            self.new_client_for_primary(0).execute_command('TS.LABELVALUES', 'host', 'LIMIT', 10))
        other = LabelSearchResponse.parse(
            self.new_client_for_primary(1).execute_command('TS.LABELVALUES', 'CURSOR', first.next_cursor))
        assert other.results[0].value > first.results[-1].value
        assert len(other.results) == 10

    def test_a_cursor_reaches_past_the_shard_limit(self):
        """One shard holds more values than a shard returns at once: the cursor reaches the rest."""
        cluster = self.new_cluster_client()
        client = self.new_client_for_primary(0)
        pipe = cluster.pipeline()
        for i in range(1001):
            pipe.execute_command('TS.CREATE', f'trunc:{{trunc}}:{i}', 'LABELS', 'host', f'h{i:04}')
        pipe.execute()

        pages = walk(client, 'TS.LABELVALUES', 'host', 'LIMIT', 1000)
        assert len(pages) == 2
        assert walked_values(pages) == [f'h{i:04}'.encode() for i in range(1001)]

    def test_a_local_cursor_continues_only_on_its_node(self):
        self.create_hosts()
        issuer = self.new_client_for_primary(0)
        first = LabelSearchResponse.parse(
            issuer.execute_command('TS.LABELVALUES', 'host', 'LOCAL', 'LIMIT', 2))
        assert first.next_cursor
        with pytest.raises(ResponseError, match='LOCAL cursor'):
            self.new_client_for_primary(1).execute_command('TS.LABELVALUES', 'CURSOR', first.next_cursor)

        # The issuing node walks its own values, and only those.
        local = walk(issuer, 'TS.LABELVALUES', 'host', 'LOCAL', 'LIMIT', 2)
        full = LabelSearchResponse.parse(
            issuer.execute_command('TS.LABELVALUES', 'host', 'LOCAL', 'LIMIT', 1000))
        assert walked_values(local) == [r.value for r in full.results]
