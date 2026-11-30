import pytest
from valkey import ResponseError
from valkeytestframework.conftest import resource_port_tracker
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase
from common import LabelSearchResponse, parse_stats_response

LOCAL_WITH_HASHTAG = 'LOCAL and HASHTAG are mutually exclusive'


class TestTimeSeriesLocal(ValkeyTimeSeriesTestCaseBase):
    """LOCAL only skips the cluster fan-out, so a standalone server answers in full."""

    def setup_data(self):
        for i in range(3):
            self.client.execute_command('TS.CREATE', f'ts{i}', 'METRIC', f'm{i}{{scope="local",shard="{i}"}}')
            self.client.execute_command('TS.ADD', f'ts{i}', 1000, i)

    def test_local_is_a_no_op_on_standalone(self):
        self.setup_data()
        client = self.client
        keys = [b'ts0', b'ts1', b'ts2']

        def search(*args):
            return sorted(lv.value for lv in LabelSearchResponse.parse(client.execute_command(*args)).results)

        # Option tokens are case-insensitive, LOCAL included.
        for local in ('LOCAL', 'local'):
            assert sorted(r[0] for r in client.execute_command('TS.MGET', local, 'FILTER', 'scope=local')) == keys
            assert sorted(r[0] for r in client.execute_command('TS.MGET', 'FILTER', 'scope=local', local)) == keys
            for cmd in ('TS.MRANGE', 'TS.MREVRANGE'):
                rows = client.execute_command(cmd, '-', '+', 'FILTER', 'scope=local', local)
                assert sorted(r[0] for r in rows) == keys
            assert sorted(client.execute_command('TS.QUERYINDEX', local, 'scope=local')) == keys
            assert client.execute_command('TS.CARD', local, 'FILTER', 'scope=local') == 3
            assert client.execute_command('TS.CARD', local) == 3
            values = client.execute_command('TS.QUERYLABELS', 'VALUES', 'shard', local, 'FILTER', 'scope=local')
            assert sorted(values) == [b'0', b'1', b'2']
            stats = parse_stats_response(client.execute_command('TS.LABELSTATS', 'FILTER', 'scope=local', local))
            assert stats['totalSeries'] == 3
            assert search('TS.LABELVALUES', 'shard', local) == [b'0', b'1', b'2']
            assert search('TS.METRICNAMES', 'FILTER', 'scope=local', local) == [b'm0', b'm1', b'm2']
            assert b'shard' in search('TS.LABELNAMES', local)

        assert client.execute_command('TS.MDEL', 0, 2000, 'LOCAL', 'FILTER', 'scope=local') == 3
        assert client.execute_command('TS.MDEL', 0, 2000, 'FILTER', 'scope=local', 'LOCAL') == 0
        assert client.execute_command('TS.MDEL', 'LOCAL', 'FILTER', 'scope=local') == 3
        assert client.execute_command('TS.QUERYINDEX', 'scope=local') == []

    def test_local_ends_the_filter_list(self):
        """LOCAL stops a FILTER list rather than reading as a metric-name selector."""
        self.setup_data()
        # A bare `LOCAL` selector would be `__name__="LOCAL"`, and match nothing.
        assert len(self.client.execute_command('TS.MGET', 'FILTER', 'scope=local', 'LOCAL')) == 3
        assert len(self.client.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'scope=local', 'LOCAL')) == 3
        # TS.QUERYINDEX's bare selector list and TS.QUERYLABELS' FILTER list end at LOCAL too.
        assert len(self.client.execute_command('TS.QUERYINDEX', 'scope=local', 'LOCAL')) == 3
        assert len(self.client.execute_command('TS.QUERYINDEX', 'scope=local', 'HASHTAG', 't')) == 3
        values = self.client.execute_command('TS.QUERYLABELS', 'VALUES', 'shard', 'FILTER', 'scope=local', 'LOCAL')
        assert sorted(values) == [b'0', b'1', b'2']
        # Nothing may follow the trailing scope option.
        for args in (('TS.QUERYINDEX', 'scope=local', 'LOCAL', 'shard=1'),
                     ('TS.QUERYLABELS', 'LABELS', 'FILTER', 'scope=local', 'LOCAL', 'shard=1')):
            with pytest.raises(ResponseError, match='invalid argument'):
                self.client.execute_command(*args)

    def test_mdel_scope_options_once_each(self):
        """A second HASHTAG would replace the first list and skip the shards it named."""
        self.setup_data()
        cases = [
            (('TS.MDEL', 'HASHTAG', 'a', 'FILTER', 'scope=local', 'HASHTAG', 'b'), 'HASHTAG specified more than once'),
            (('TS.MDEL', 'HASHTAG', 'a', 'HASHTAG', 'b', 'FILTER', 'scope=local'), 'HASHTAG specified more than once'),
            (('TS.MDEL', 0, 10, 'HASHTAG', 'a', 'FILTER', 'scope=local', 'HASHTAG', 'b'),
             'HASHTAG specified more than once'),
            (('TS.MDEL', 'LOCAL', 'FILTER', 'scope=local', 'LOCAL'), 'LOCAL specified more than once'),
            (('TS.MDEL', 0, 10, 'LOCAL', 'LOCAL', 'FILTER', 'scope=local'), 'LOCAL specified more than once'),
        ]
        for args, message in cases:
            with pytest.raises(ResponseError, match=message):
                self.client.execute_command(*args)
        assert len(self.client.execute_command('TS.QUERYINDEX', 'scope=local')) == 3

    def test_local_and_hashtag_are_mutually_exclusive(self):
        self.setup_data()
        cases = [
            ('TS.MGET', 'LOCAL', 'HASHTAG', 't', 'FILTER', 'scope=local'),
            ('TS.MRANGE', '-', '+', 'HASHTAG', 't', 'FILTER', 'scope=local', 'LOCAL'),
            ('TS.MREVRANGE', '-', '+', 'LOCAL', 'FILTER', 'scope=local', 'HASHTAG', 't'),
            ('TS.MDEL', 'HASHTAG', 't', 'LOCAL', 'FILTER', 'scope=local'),
            ('TS.MDEL', 0, 10, 'LOCAL', 'HASHTAG', 't', 'FILTER', 'scope=local'),
            ('TS.QUERYINDEX', 'LOCAL', 'HASHTAG', 't', 'scope=local'),
            ('TS.CARD', 'HASHTAG', 't', 'LOCAL'),
            ('TS.QUERYLABELS', 'VALUES', 'shard', 'HASHTAG', 't', 'LOCAL'),
            ('TS.LABELSTATS', 'LOCAL', 'HASHTAG', 't'),
            ('TS.LABELNAMES', 'HASHTAG', 't', 'LOCAL'),
            ('TS.LABELVALUES', 'shard', 'LOCAL', 'HASHTAG', 't'),
            ('TS.METRICNAMES', 'HASHTAG', 't', 'LOCAL'),
        ]
        for args in cases:
            with pytest.raises(ResponseError, match=LOCAL_WITH_HASHTAG):
                self.client.execute_command(*args)
        # The refused MDELs deleted nothing.
        assert len(self.client.execute_command('TS.QUERYINDEX', 'scope=local')) == 3

    def test_local_refused_where_not_an_option(self):
        """Commands without a fan-out do not take LOCAL."""
        self.setup_data()
        with pytest.raises(ResponseError):
            self.client.execute_command('TS.RANGE', 'ts0', '-', '+', 'LOCAL')
        with pytest.raises(ResponseError):
            self.client.execute_command('TS.GET', 'ts0', 'LOCAL')
        # MDEL takes LOCAL after the range, never before it, and nothing after its scope options.
        with pytest.raises(ResponseError):
            self.client.execute_command('TS.MDEL', 'LOCAL', 0, 10, 'FILTER', 'scope=local')
        with pytest.raises(ResponseError):
            self.client.execute_command('TS.MDEL', 'FILTER', 'scope=local', 'LOCAL', 'scope=other')
        assert len(self.client.execute_command('TS.QUERYINDEX', 'scope=local')) == 3
