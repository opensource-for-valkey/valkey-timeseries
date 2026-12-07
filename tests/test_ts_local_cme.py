import pytest
from valkey import ResponseError, ValkeyCluster
from valkeytestframework.conftest import resource_port_tracker
from valkey_timeseries_test_case import ValkeyTimeSeriesClusterTestCase
from common import LabelSearchResponse, parse_stats_response, parse_labelstats_totals

LOCAL_WITH_HASHTAG = 'LOCAL and HASHTAG are mutually exclusive'


class TestTimeSeriesLocalCluster(ValkeyTimeSeriesClusterTestCase):
    """LOCAL answers a multi-series command from the receiving node alone, skipping the fan-out."""

    def tag_per_primary(self, cluster_client: ValkeyCluster):
        """One hash tag per primary, discovered at runtime (the slot split is the harness's)."""
        by_node = {}
        for i in range(1000):
            tag = f'tag{i}'
            node = cluster_client.get_node_from_key('{%s}' % tag)
            by_node.setdefault((node.host, node.port), tag)
            if len(by_node) == self.CLUSTER_SIZE:
                break
        assert len(by_node) == self.CLUSTER_SIZE
        return [by_node[node] for node in sorted(by_node)]

    def setup_data(self):
        """One series per primary; each has its own metric name, `shard` value and `only<i>` label."""
        cluster_client: ValkeyCluster = self.new_cluster_client()
        tags = self.tag_per_primary(cluster_client)
        for i, tag in enumerate(tags):
            key = f'ts:{{{tag}}}:local'
            cluster_client.execute_command('TS.CREATE', key, 'METRIC', f'm{i}{{scope="local",shard="{i}",only{i}="1"}}')
            cluster_client.execute_command('TS.ADD', key, 1000, i)
        return tags

    def primaries(self):
        """(client, its local series keys) for each primary."""
        result = []
        for i in range(self.CLUSTER_SIZE):
            client = self.new_client_for_primary(i)
            local_keys = sorted(client.keys('ts:*'))
            assert len(local_keys) == 1, 'each primary holds exactly one series'
            result.append((client, local_keys))
        return result

    def test_local_reads_this_node_only(self):
        self.setup_data()
        all_count = self.CLUSTER_SIZE

        # Each series' `shard` label, read through the ordinary fan-out.
        rows = self.new_client_for_primary(0).execute_command('TS.MGET', 'WITHLABELS', 'FILTER', 'scope=local')
        shard_of = {r[0]: dict((k, v) for k, v in r[1])[b'shard'] for r in rows}
        assert len(shard_of) == all_count

        for client, local_keys in self.primaries():
            shard = shard_of[local_keys[0]]
            metric = b'm' + shard

            # Fanned out, every primary's series is seen.
            assert len(client.execute_command('TS.MGET', 'FILTER', 'scope=local')) == all_count

            # TS.MGET, LOCAL before and after FILTER.
            for args in (('LOCAL', 'FILTER', 'scope=local'), ('FILTER', 'scope=local', 'LOCAL')):
                assert sorted(r[0] for r in client.execute_command('TS.MGET', *args)) == local_keys

            # TS.MRANGE / TS.MREVRANGE.
            for cmd in ('TS.MRANGE', 'TS.MREVRANGE'):
                assert len(client.execute_command(cmd, '-', '+', 'FILTER', 'scope=local')) == all_count
                rows = client.execute_command(cmd, '-', '+', 'FILTER', 'scope=local', 'LOCAL')
                assert sorted(r[0] for r in rows) == local_keys
                rows = client.execute_command(cmd, '-', '+', 'LOCAL', 'WITHLABELS', 'FILTER', 'scope=local')
                assert sorted(r[0] for r in rows) == local_keys

            # TS.QUERYINDEX: LOCAL leads the bare selectors or ends them.
            assert len(client.execute_command('TS.QUERYINDEX', 'scope=local')) == all_count
            assert sorted(client.execute_command('TS.QUERYINDEX', 'LOCAL', 'scope=local')) == local_keys
            assert sorted(client.execute_command('TS.QUERYINDEX', 'scope=local', 'LOCAL')) == local_keys

            # TS.CARD, with and without a matcher. Without one, the fan-out counts every
            # shard's series and LOCAL this node's.
            assert client.execute_command('TS.CARD', 'FILTER', 'scope=local') == all_count
            assert client.execute_command('TS.CARD', 'FILTER', 'scope=local', 'LOCAL') == 1
            assert client.execute_command('TS.CARD', 'LOCAL') == 1
            assert client.execute_command('TS.CARD') == all_count

            # TS.QUERYLABELS.
            values = client.execute_command('TS.QUERYLABELS', 'VALUES', 'shard', 'FILTER', 'scope=local')
            assert len(values) == all_count
            for args in (('LOCAL', 'FILTER', 'scope=local'), ('FILTER', 'scope=local', 'LOCAL')):
                values = client.execute_command('TS.QUERYLABELS', 'VALUES', 'shard', *args)
                assert list(values) == [shard]

            # TS.LABELSTATS, LOCAL before and after FILTER.
            stats = parse_stats_response(client.execute_command('TS.LABELSTATS', 'FILTER', 'scope=local'))
            assert stats['totalSeries'] == all_count
            for args in (('LOCAL', 'FILTER', 'scope=local'), ('FILTER', 'scope=local', 'LOCAL')):
                stats = parse_stats_response(client.execute_command('TS.LABELSTATS', *args))
                assert stats['totalSeries'] == 1
                local = parse_labelstats_totals(client.execute_command('TS.LABELSTATS', 'TOTALS', *args))
                assert local == {
                    'totalSeries': 1,
                    'totalLabels': stats['totalLabels'],
                    'totalLabelValuePairs': stats['totalLabelValuePairs'],
                    'approximate': 0,
                }

            # TS.LABELVALUES / TS.METRICNAMES / TS.LABELNAMES.
            def search(*args):
                return sorted(lv.value for lv in LabelSearchResponse.parse(client.execute_command(*args)).results)

            assert len(search('TS.LABELVALUES', 'shard', 'FILTER', 'scope=local')) == all_count
            assert search('TS.LABELVALUES', 'shard', 'FILTER', 'scope=local', 'LOCAL') == [shard]
            assert search('TS.LABELVALUES', 'shard', 'LOCAL', 'FILTER', 'scope=local') == [shard]
            assert len(search('TS.METRICNAMES', 'FILTER', 'scope=local')) == all_count
            assert search('TS.METRICNAMES', 'LOCAL', 'FILTER', 'scope=local') == [metric]
            only = [n for n in search('TS.LABELNAMES', 'FILTER', 'scope=local') if n.startswith(b'only')]
            assert len(only) == all_count
            only = [n for n in search('TS.LABELNAMES', 'LOCAL', 'FILTER', 'scope=local') if n.startswith(b'only')]
            assert only == [b'only' + shard]

    def test_local_mdel_deletes_on_this_node_only(self):
        self.setup_data()
        clients = self.primaries()
        client, local_keys = clients[0]

        # Range deletion first: LOCAL between the range and FILTER.
        assert client.execute_command('TS.MDEL', 0, 2000, 'LOCAL', 'FILTER', 'scope=local') == 1
        assert client.execute_command('TS.RANGE', local_keys[0], '-', '+') == []
        for other, other_keys in clients[1:]:
            assert len(other.execute_command('TS.RANGE', other_keys[0], '-', '+')) == 1

        # LOCAL after the FILTER list ends it: not a `__name__="LOCAL"` selector that would
        # leave the deletion fanned out to every shard.
        assert client.execute_command('TS.MDEL', 0, 2000, 'FILTER', 'scope=local', 'LOCAL') == 0
        for other, other_keys in clients[1:]:
            assert len(other.execute_command('TS.RANGE', other_keys[0], '-', '+')) == 1

        # Series deletion: LOCAL before FILTER.
        assert client.execute_command('TS.MDEL', 'LOCAL', 'FILTER', 'scope=local') == 1
        assert client.keys('ts:*') == []
        for other, other_keys in clients[1:]:
            assert sorted(other.keys('ts:*')) == other_keys

    def test_local_and_hashtag_are_mutually_exclusive(self):
        tags = self.setup_data()
        client = self.new_client_for_primary(0)
        tag = tags[0]

        cases = [
            ('TS.MGET', 'LOCAL', 'HASHTAG', tag, 'FILTER', 'scope=local'),
            ('TS.MGET', 'HASHTAG', tag, 'FILTER', 'scope=local', 'LOCAL'),
            ('TS.MRANGE', '-', '+', 'LOCAL', 'HASHTAG', tag, 'FILTER', 'scope=local'),
            ('TS.MREVRANGE', '-', '+', 'HASHTAG', tag, 'FILTER', 'scope=local', 'LOCAL'),
            ('TS.MDEL', 'LOCAL', 'HASHTAG', tag, 'FILTER', 'scope=local'),
            ('TS.MDEL', 0, 10, 'HASHTAG', tag, 'LOCAL', 'FILTER', 'scope=local'),
            ('TS.MDEL', 'HASHTAG', tag, 'FILTER', 'scope=local', 'LOCAL'),
            ('TS.QUERYINDEX', 'HASHTAG', tag, 'LOCAL', 'scope=local'),
            ('TS.QUERYINDEX', 'HASHTAG', tag, 'scope=local', 'LOCAL'),
            ('TS.QUERYLABELS', 'LABELS', 'HASHTAG', tag, 'FILTER', 'scope=local', 'LOCAL'),
            ('TS.CARD', 'LOCAL', 'HASHTAG', tag, 'FILTER', 'scope=local'),
            ('TS.QUERYLABELS', 'LABELS', 'LOCAL', 'HASHTAG', tag, 'FILTER', 'scope=local'),
            ('TS.LABELSTATS', 'HASHTAG', tag, 'FILTER', 'scope=local', 'LOCAL'),
            ('TS.LABELNAMES', 'LOCAL', 'HASHTAG', tag),
            ('TS.LABELVALUES', 'shard', 'HASHTAG', tag, 'LOCAL'),
            ('TS.METRICNAMES', 'LOCAL', 'FILTER', 'scope=local', 'HASHTAG', tag),
        ]
        for args in cases:
            with pytest.raises(ResponseError, match=LOCAL_WITH_HASHTAG):
                client.execute_command(*args)

        # The refused MDELs deleted nothing.
        assert len(client.execute_command('TS.QUERYINDEX', 'scope=local')) == self.CLUSTER_SIZE
