import select
import socket
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from valkey import ResponseError, Valkey
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_true

from valkey_timeseries_test_case import (
    ValkeyTimeSeriesTestCaseBase,
    ValkeyTimeSeriesTestCaseDebugMode,
)

# The most series each form reads on the main thread: 1024 / (2 + labels replied per series),
# counting WITHLABELS as ten labels.
INLINE_LIMITS = [
    ((), 512),
    (('LATEST',), 512),
    (('SELECTED_LABELS', 'instance', 'service'), 256),
    (('WITHLABELS',), 85),
]


def populate(client, count=1300):
    pipe = client.pipeline(transaction=False)
    for i in range(count):
        key = f'series:{i}'
        pipe.execute_command(
            'TS.CREATE', key, 'LABELS', 'service', 'api', 'instance', f'host{i:04}',
        )
        # Every fourth series is empty: its sample is replied as an empty array.
        if i % 4:
            pipe.execute_command('TS.ADD', key, 1000 + i, i)
    pipe.execute()


def reply_keys(reply):
    """The keys of a TS.MGET reply: a map in RESP3, an array of rows in RESP2."""
    return sorted(reply) if isinstance(reply, dict) else sorted(row[0] for row in reply)


def keys(indexes):
    return sorted(f'series:{i}'.encode() for i in indexes)


class TestTsMgetBackground(ValkeyTimeSeriesTestCaseBase):
    @pytest.mark.parametrize('protocol', [2, 3])
    def test_background_read_matches_inline_in_selected_database(self, protocol):
        client = Valkey(host=self.server.bind_ip, port=self.server.port,
                        db=1, protocol=protocol, socket_timeout=10)
        try:
            populate(client)
            # The worker must keep the caller's database, even when DB 0 has matching labels.
            populate(self.client, count=12)
            for args, expected in [
                (('FILTER', 'service=api'), range(1300)),
                (('WITHLABELS', 'FILTER', 'service=api'), range(1300)),
                (('SELECTED_LABELS', 'instance', 'missing', 'FILTER', 'service=api'), range(1300)),
                (('LATEST', 'FILTER', 'service=api'), range(1300)),
                (('FILTER', 'service=api', 'instance!=host0001'),
                 [i for i in range(1300) if i != 1]),
                (('WITHLABELS', 'FILTER', 'instance=~"host000[12]+"'), [1, 2]),
                (('FILTER', 'service=missing'), []),
            ]:
                command = ('TS.MGET', *args)
                background = client.execute_command(*command)
                assert reply_keys(background) == keys(expected)
                tx = client.pipeline(transaction=True)
                tx.execute_command(*command)
                assert tx.execute() == [background]
        finally:
            client.close()

    def test_background_read_replies_labels_and_samples(self):
        populate(self.client)
        rows = {row[0]: row[1:] for row in self.client.execute_command(
            'TS.MGET', 'WITHLABELS', 'FILTER', 'service=api')}
        assert len(rows) == 1300
        assert rows[b'series:1299'] == [
            [[b'instance', b'host1299'], [b'service', b'api']], [2299, b'1299']]
        assert rows[b'series:4'] == [[[b'instance', b'host0004'], [b'service', b'api']], []]

    @pytest.mark.parametrize('count', [10, 600])
    def test_selected_labels_follow_the_request(self, count):
        """In request order, with nil for a label the series lacks."""
        populate(self.client, count=count)
        command = ('TS.MGET', 'SELECTED_LABELS', 'service', 'nope', 'instance',
                   'FILTER', 'service=api')
        rows = {row[0]: row[1] for row in self.client.execute_command(*command)}
        assert rows == {
            f'series:{i}'.encode(): [
                [b'service', b'api'], [b'nope', None],
                [b'instance', f'host{i:04}'.encode()]]
            for i in range(count)}
        resp3 = Valkey(host=self.server.bind_ip, port=self.server.port, protocol=3,
                       socket_timeout=10)
        try:
            reply = resp3.execute_command(*command)
            assert {key: row[0] for key, row in reply.items()} == {
                f'series:{i}'.encode(): {
                    b'service': b'api', b'nope': None, b'instance': f'host{i:04}'.encode()}
                for i in range(count)}
        finally:
            resp3.close()

    def test_labels_outlive_series_deleted_during_the_read(self):
        """A background read holds the labels of series that other clients delete meanwhile, and
        can be the last to let go of them."""
        count = 600
        populate(self.client, count=count)
        writer = Valkey(host=self.server.bind_ip, port=self.server.port, socket_timeout=30)

        def churn():
            for _ in range(15):
                pipe = writer.pipeline(transaction=False)
                for i in range(count):
                    pipe.execute_command('DEL', f'series:{i}')
                pipe.execute()
                populate(writer, count=count)

        command = ('TS.MGET', 'WITHLABELS', 'FILTER', 'service=api')
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                churning = pool.submit(churn)
                while not churning.done():
                    for key, labels, _ in self.client.execute_command(*command):
                        host = f"host{int(key.split(b':')[1]):04}".encode()
                        assert labels == [[b'instance', host], [b'service', b'api']]
                churning.result()
        finally:
            writer.close()
        assert reply_keys(self.client.execute_command(*command)) == keys(range(count))

    def test_background_latest_reads_the_open_bucket(self):
        count = 600
        pipe = self.client.pipeline(transaction=False)
        for i in range(count):
            pipe.execute_command('TS.CREATE', f'src:{i}', 'LABELS', 'id', i)
            pipe.execute_command('TS.CREATE', f'dst:{i}', 'LABELS', 'role', 'rollup', 'dst_id', i)
            pipe.execute_command(
                'TS.CREATERULE', f'src:{i}', f'dst:{i}', 'AGGREGATION', 'sum', 1000)
            pipe.execute_command('TS.ADD', f'src:{i}', 1000, 1)
            pipe.execute_command('TS.ADD', f'src:{i}', 2000, 10)
            pipe.execute_command('TS.ADD', f'src:{i}', 2500, 5)
        pipe.execute()
        closed = self.client.execute_command('TS.MGET', 'FILTER', 'role=rollup')
        assert [row[2] for row in closed] == [[1000, b'1']] * count
        latest = self.client.execute_command('TS.MGET', 'LATEST', 'FILTER', 'role=rollup')
        assert [row[2] for row in latest] == [[2000, b'15']] * count

    def test_background_read_keeps_access_rules(self):
        populate(self.client, count=1024)
        # Its id follows every series the reader can access.
        self.client.execute_command('TS.ADD', 'secret', 4000, 1, 'LABELS', 'service', 'api')
        self.client.execute_command(
            'ACL', 'SETUSER', 'mget-reader', 'on', '>password',
            '+ts.mget', '+multi', '+exec', '~series:*',
        )
        reader = Valkey(host=self.server.bind_ip, port=self.server.port,
                        username='mget-reader', password='password', socket_timeout=10)
        try:
            command = ('TS.MGET', 'FILTER', 'service=api')
            with pytest.raises(ResponseError, match='read permission'):
                reader.execute_command(*command)
            tx = reader.pipeline(transaction=True)
            tx.execute_command(*command)
            with pytest.raises(ResponseError, match='read permission'):
                tx.execute()
            # A later job sees the caller's updated permissions.
            self.client.execute_command('ACL', 'SETUSER', 'mget-reader', '~secret')
            assert reply_keys(reader.execute_command(*command)) == sorted(
                keys(range(1024)) + [b'secret'])
        finally:
            reader.close()


class TestTsMgetBackgroundScheduling(ValkeyTimeSeriesTestCaseDebugMode):
    @pytest.mark.parametrize('options, limit', INLINE_LIMITS)
    def test_the_cutoff_falls_with_the_labels_replied(self, options, limit):
        # The clients select different-sized databases; the panic hook is process-global.
        small = Valkey(host=self.server.bind_ip, port=self.server.port, db=1, socket_timeout=10)
        large = Valkey(host=self.server.bind_ip, port=self.server.port, db=0, socket_timeout=10)
        try:
            populate(small, count=limit)
            populate(large, count=limit + 1)
            self.arm_analysis_job_panic(large)
            command = ('TS.MGET', *options, 'FILTER', 'service=api')
            assert len(small.execute_command(*command)) == limit
            # A narrow filter is sized by its matches, not by the database.
            for selector in ['instance=host0001', 'instance=(host0001,host0002)',
                             'service=missing']:
                large.execute_command('TS.MGET', *options, 'FILTER', selector)
            # Even a large read stays inline when the client cannot block.
            tx = large.pipeline(transaction=True)
            tx.execute_command(*command)
            expected = tx.execute()[0]
            assert len(expected) == limit + 1
            assert large.eval('return redis.call(unpack(ARGV))', 0, *command) == expected
            # All the reads above left the worker-only hook armed. One more match uses the lane.
            with pytest.raises(ResponseError, match='internal error'):
                large.execute_command(*command)
            assert large.execute_command(*command) == expected
            assert large.ping()
        finally:
            small.close()
            large.close()

    def test_expensive_selectors_are_sized_by_database_before_planning(self):
        small = Valkey(host=self.server.bind_ip, port=self.server.port, db=1, socket_timeout=10)
        large = Valkey(host=self.server.bind_ip, port=self.server.port, db=0, socket_timeout=10)
        try:
            populate(small, count=12)
            populate(large)
            self.arm_analysis_job_panic(large)
            command = ('TS.MGET', 'FILTER', 'instance=~"host000[12]+"')
            assert reply_keys(small.execute_command(*command)) == keys([1, 2])
            with pytest.raises(ResponseError, match='internal error'):
                large.execute_command(*command)
            assert reply_keys(large.execute_command(*command)) == keys([1, 2])
        finally:
            small.close()
            large.close()

    def test_clients_that_disconnect_leave_nothing_behind(self):
        """Their reads are queued or running when the connection closes."""
        populate(self.client)
        command = ('TS.MGET', 'WITHLABELS', 'FILTER', 'service=api')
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
        """TS.MGET was never refused for load before it used the lane, and still is not."""
        populate(self.client)
        pipe = self.client.pipeline(transaction=False)
        for i in range(1200):
            pipe.execute_command('TS.ADD', 'slow', 1000 + i * 1000, i % 24)
        pipe.execute()
        # Two seasonal periods cost O(n^2): about 50 ms each, long enough to keep the lane full
        # and short enough for the queue to drain after the test.
        slow_job = ('TS.OUTLIERS', 'slow', '-', '+', 'METHOD', 'zscore', 'SEASONALITY', 24, 168)
        packed = b''.join(self.client.connection_pool.get_connection('_').pack_command(*slow_job))
        mget = ('TS.MGET', 'FILTER', 'service=api')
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
            # outlier job shows the lane was full when TS.MGET arrived.
            pipe = self.client.pipeline(transaction=False)
            pipe.execute_command(*slow_job)
            pipe.execute_command(*mget)
            refused, reply = pipe.execute(raise_on_error=False)
            if not (isinstance(refused, ResponseError) and 'too many queued' in str(refused)):
                return False
            assert isinstance(reply, list), reply
            assert reply_keys(reply) == keys(range(1300))
            return True

        try:
            wait_for_true(full_lane_still_answers)
        finally:
            for filler in fillers:
                filler.close()
