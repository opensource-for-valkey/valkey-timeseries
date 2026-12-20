import select
import socket
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from valkey import ResponseError, Valkey
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_true

from valkey_timeseries_test_case import (
    ValkeyTimeSeriesClusterTestCaseDebugMode,
    ValkeyTimeSeriesTestCaseBase,
    ValkeyTimeSeriesTestCaseDebugMode,
)

FORMS = [
    (),
    ('LIMIT', 1000),
    ('LABEL', 'host', 'LIMIT', 50),
    ('LABEL', ''),
    ('TOTALS',),
    ('FILTER', 'service=api'),
    ('LABEL', 'host', 'FILTER', 'host=~"h000[0-4][0-9]"'),
    ('TOTALS', 'FILTER', 'service=api'),
    ('FILTER', 'service=missing'),
]


def populate(client, pairs):
    """Series whose labels make `pairs` distinct label-value pairs: `service=api` on every one,
    and a `host` of its own."""
    pipe = client.pipeline(transaction=False)
    for i in range(pairs - 1):
        pipe.execute_command(
            'TS.CREATE', f'series:{i}', 'LABELS', 'service', 'api', 'host', f'h{i:05}')
        if i % 5000 == 4999:
            pipe.execute()
    pipe.execute()


def connect(server, **options):
    return Valkey(host=server.bind_ip, port=server.port, socket_timeout=30, **options)


class TestTsLabelStatsBackground(ValkeyTimeSeriesTestCaseBase):
    @pytest.mark.parametrize('protocol', [2, 3])
    def test_background_read_matches_inline_in_selected_database(self, protocol):
        client = connect(self.server, db=1, protocol=protocol)
        try:
            populate(client, 9000)
            # The worker must keep the caller's database, even when DB 0 has matching labels.
            populate(self.client, 12)
            for form in FORMS:
                command = ('TS.LABELSTATS', *form)
                background = client.execute_command(*command)
                tx = client.pipeline(transaction=True)
                tx.execute_command(*command)
                assert tx.execute() == [background], form
        finally:
            client.close()

    def test_access_is_checked_before_the_read(self):
        populate(self.client, 9000)
        self.client.execute_command(
            'ACL', 'SETUSER', 'scoped', 'on', '>password', '+ts.labelstats', '~series:1*')
        scoped = connect(self.server, username='scoped', password='password')
        try:
            for form in [(), ('FILTER', 'service=api'), ('TOTALS', 'FILTER', 'service=api')]:
                with pytest.raises(ResponseError, match='read permission'):
                    scoped.execute_command('TS.LABELSTATS', *form)
            # Without all-keys access, unfiltered totals are the series count alone.
            assert len(scoped.execute_command('TS.LABELSTATS', 'TOTALS')) == 4
            self.client.execute_command('ACL', 'SETUSER', 'scoped', 'allkeys')
            assert scoped.execute_command('TS.LABELSTATS') == self.client.execute_command(
                'TS.LABELSTATS')
        finally:
            scoped.close()

    def test_series_created_during_background_reads(self):
        """Writers queue for the same lock the scan takes a batch at a time."""
        populate(self.client, 9000)
        writer = connect(self.server)

        def create():
            for i in range(2000):
                writer.execute_command('TS.CREATE', f'new:{i}', 'LABELS', 'extra', i)

        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                creating = pool.submit(create)
                last = 0
                while not creating.done():
                    reply = self.client.execute_command('TS.LABELSTATS', 'TOTALS')
                    series = reply[1]
                    assert last <= series <= 8999 + 2000
                    last = series
                creating.result()
        finally:
            writer.close()
        assert self.client.execute_command('TS.LABELSTATS', 'TOTALS')[:6] == [
            b'totalSeries', 10999, b'totalLabels', 3, b'totalLabelValuePairs', 11000]


class TestTsLabelStatsBackgroundScheduling(ValkeyTimeSeriesTestCaseDebugMode):
    # The most label-value pairs each form reads on the main thread.
    @pytest.mark.parametrize('form, limit', [
        ((), 8032),
        (('LABEL', 'host'), 7952),
        (('LIMIT', 1000), 481),
        (('TOTALS',), 8192),
        (('FILTER', 'service=api'), 2008),
        (('TOTALS', 'FILTER', 'host=h00001'), 2048),
    ])
    def test_large_reads_use_the_lane(self, form, limit):
        # The clients select different-sized databases; the panic hook is process-global.
        small = connect(self.server, db=1)
        large = connect(self.server, db=0)
        try:
            populate(small, limit)
            populate(large, limit + 1)
            self.arm_analysis_job_panic(large)
            command = ('TS.LABELSTATS', *form)
            assert small.execute_command(*command)
            # Even a large read stays inline when the client cannot block.
            tx = large.pipeline(transaction=True)
            tx.execute_command(*command)
            expected = tx.execute()[0]
            assert large.eval('return redis.call(unpack(ARGV))', 0, *command) == expected
            # All the reads above left the worker-only hook armed. One more pair uses the lane.
            with pytest.raises(ResponseError, match='internal error'):
                large.execute_command(*command)
            assert large.execute_command(*command) == expected
            assert large.ping()
        finally:
            small.close()
            large.close()

    def test_clients_that_disconnect_leave_nothing_behind(self):
        """Their reads are queued or running when the connection closes."""
        populate(self.client, 9000)
        command = ('TS.LABELSTATS', 'LIMIT', 1000, 'FILTER', 'service=api')
        expected = self.client.execute_command(*command)
        packed = b''.join(self.client.connection_pool.get_connection('_').pack_command(*command))
        for _ in range(5):
            leavers = [socket.create_connection((self.server.bind_ip, self.server.port))
                       for _ in range(50)]
            for leaver in leavers:
                leaver.sendall(packed)
            for leaver in leavers:
                leaver.close()

        def lane_is_idle():
            metrics = self.debug_metrics()
            return (metrics['exec_analysis_queued'] == 0 and metrics['exec_analysis_running'] == 0
                    and self.client.info('clients')['blocked_clients'] == 0)

        wait_for_true(lane_is_idle, timeout=15)
        assert self.client.execute_command(*command) == expected

    def test_a_full_lane_answers_inline(self):
        """TS.LABELSTATS was never refused for load before it used the lane, and still is not."""
        populate(self.client, 9000)
        pipe = self.client.pipeline(transaction=False)
        for i in range(1200):
            pipe.execute_command('TS.ADD', 'slow', 1000 + i * 1000, i % 24)
        pipe.execute()
        # Two seasonal periods cost O(n^2): about 50 ms each, long enough to keep the lane full
        # and short enough for the queue to drain after the test.
        slow_job = ('TS.OUTLIERS', 'slow', '-', '+', 'METHOD', 'zscore', 'SEASONALITY', 24, 168)
        packed = b''.join(self.client.connection_pool.get_connection('_').pack_command(*slow_job))
        expected = self.client.execute_command('TS.LABELSTATS')
        fillers = []

        def fill_lane_until_it_refuses():
            batch = [socket.create_connection((self.server.bind_ip, self.server.port))
                     for _ in range(300)]
            fillers.extend(batch)
            for filler in batch:
                filler.sendall(packed)
            pending = list(batch)
            deadline = time.monotonic() + 30
            while pending and time.monotonic() < deadline:
                readable, _, _ = select.select(pending, [], [], deadline - time.monotonic())
                for filler in readable:
                    pending.remove(filler)
                    if b'too many queued' in filler.recv(200):
                        return
            raise AssertionError('the analysis lane never refused a filler')

        def full_lane_still_answers():
            fill_lane_until_it_refuses()
            # One read from the socket, so nothing frees a place between the two. A refused
            # outlier job shows the lane was full when TS.LABELSTATS arrived.
            pipe = self.client.pipeline(transaction=False)
            pipe.execute_command(*slow_job)
            pipe.execute_command('TS.LABELSTATS')
            refused, reply = pipe.execute(raise_on_error=False)
            if not (isinstance(refused, ResponseError) and 'too many queued' in str(refused)):
                return False
            assert reply == expected
            return True

        try:
            wait_for_true(full_lane_still_answers)
        finally:
            for filler in fillers:
                filler.close()


class TestTsLabelStatsMergeCluster(ValkeyTimeSeriesClusterTestCaseDebugMode):
    def test_every_coordinator_merges_large_shares_alike(self):
        cluster = self.new_cluster_client()
        pipe = cluster.pipeline(transaction=False)
        for i in range(3000):
            pipe.execute_command(
                'TS.CREATE', f'series:{i}', 'LABELS', 'service', 'api', 'host', f'h{i:05}',
                'rack', f'r{i % 40}')
        pipe.execute()

        for form in [(), ('LABEL', 'rack', 'LIMIT', 1000), ('FILTER', 'rack=r1'),
                     ('FILTER', 'service=missing')]:
            replies = [self.client_for_primary(i).execute_command('TS.LABELSTATS', *form)
                       for i in range(self.CLUSTER_SIZE)]
            assert replies[0] == replies[1] == replies[2], form

        reply = self.client_for_primary(0).execute_command(
            'TS.LABELSTATS', 'LABEL', 'rack', 'LIMIT', 1000)
        stats = dict(zip(reply[::2], reply[1::2]))
        assert stats[b'totalSeries'] == 3000
        assert stats[b'totalLabels'] == 3
        assert stats[b'totalLabelValuePairs'] == 3041
        assert len(stats[b'seriesCountByFocusLabelValue']) == 40
        assert len(stats[b'seriesCountByLabelValuePair']) == 1000
