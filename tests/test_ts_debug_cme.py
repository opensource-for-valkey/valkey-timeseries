"""
TS._DEBUG in cluster mode. Every subcommand reports the connected node unless given CLUSTER: then
STRINGPOOLSTATS sums every primary's string pool, INDEXMEMORY sums one node per shard's label
index, preferring replicas, and METRICS and CLEAR_QUERY_CACHE cover every node.
"""

import threading
import time

import pytest
from valkey import ResponseError, Valkey, ValkeyCluster
from valkey.exceptions import TimeoutError as ValkeyTimeoutError

from common import SERVER_VERSION, bytes_to_human
from valkey_timeseries_test_case import ValkeyTimeSeriesClusterTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_true


def bucket_fields(bucket):
    """Flat [key, value, ...] array -> dict keyed by field name."""
    return {bucket[i].decode(): bucket[i + 1] for i in range(0, len(bucket), 2)}


def top_k_entries(entries):
    return {e['value'].decode(): e for e in map(bucket_fields, entries)}


class TestStringPoolStatsCME(ValkeyTimeSeriesClusterTestCaseDebugMode):

    def tag_per_primary(self, cluster_client: ValkeyCluster):
        """One hash tag per primary, discovered at runtime since the slot split varies."""
        by_node = {}
        for i in range(1000):
            tag = f'tag{i}'
            node = cluster_client.get_node_from_key('{%s}' % tag)
            by_node.setdefault((node.host, node.port), tag)
            if len(by_node) == self.CLUSTER_SIZE:
                break
        assert len(by_node) == self.CLUSTER_SIZE
        ports = [self.get_primary_port(i) for i in range(self.CLUSTER_SIZE)]
        return [next(tag for (_, port), tag in by_node.items() if port == p) for p in ports]

    def populate(self, cluster_client: ValkeyCluster):
        # Every primary holds `env=prod` twice, and one long label value unique to it.
        for i, tag in enumerate(self.tag_per_primary(cluster_client)):
            for j in range(2):
                cluster_client.execute_command(
                    'TS.CREATE', f'pool:{{{tag}}}:{j}',
                    'LABELS', 'env', 'prod', 'host', f'host-{i}-{"x" * (40 + i)}-{j}')

    def local_stats(self, k):
        return [self.client_for_primary(i).execute_command('TS._DEBUG', 'STRINGPOOLSTATS', k)
                for i in range(self.CLUSTER_SIZE)]

    def test_sums_every_primary(self):
        cluster_client = self.new_cluster_client()
        self.populate(cluster_client)

        locals_ = self.local_stats(0)
        merged = self.client_for_primary(0).execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 'CLUSTER')
        assert len(merged) == 4

        total = bucket_fields(merged[0])
        for field in ('count', 'bytes', 'allocated'):
            assert total[field] == sum(bucket_fields(r[0])[field] for r in locals_), field

        savings = bucket_fields(merged[3])
        for field in ('memorySavedBytes', 'holders', 'holderSlotBytes', 'totalStorageBytes'):
            assert savings[field] == sum(bucket_fields(r[3])[field] for r in locals_), field
        for field in ('memorySavedBytes', 'holderSlotBytes', 'totalStorageBytes'):
            assert savings[field + 'Human'].decode() == bytes_to_human(savings[field]), field
        # Ratios are recomputed from the sums, not summed.
        saved = savings['memorySavedBytes']
        expected_pct = saved / (saved + savings['totalStorageBytes']) * 100.0 if saved else 0.0
        assert float(savings['storageSavedPct']) == pytest.approx(expected_pct)

        # Buckets are summed by key.
        for index in (1, 2):
            expected = {}
            for r in locals_:
                for key, bucket in r[index]:
                    expected[key] = expected.get(key, 0) + bucket_fields(bucket)['count']
            assert {key: bucket_fields(b)['count'] for key, b in merged[index]} == expected

    def test_merges_top_k_across_primaries(self):
        cluster_client = self.new_cluster_client()
        self.populate(cluster_client)
        k = 50

        locals_ = self.local_stats(k)
        merged = self.client_for_primary(1).execute_command('TS._DEBUG', 'STRINGPOOLSTATS', k, 'CLUSTER')
        assert len(merged) == 6

        by_ref = top_k_entries(merged[4])
        assert by_ref['env=prod']['refCount'] == sum(
            top_k_entries(r[4])['env=prod']['refCount'] for r in locals_)

        # The longest strings are each held by one primary; all of them make the merged list,
        # longest first.
        by_size = [bucket_fields(e) for e in merged[5]]
        sizes = [e['bytes'] for e in by_size]
        assert sizes == sorted(sizes, reverse=True)
        longest = {e['value'].decode() for e in by_size if b'x' * 40 in e['value']}
        assert len(longest) == 2 * self.CLUSTER_SIZE

    def test_primary_and_hashtag_targets(self):
        cluster_client = self.new_cluster_client()
        self.populate(cluster_client)
        coordinator = self.client_for_primary(0)

        cluster = coordinator.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 'CLUSTER')
        assert coordinator.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 'PRIMARY') == cluster

        tags = self.tag_per_primary(cluster_client)
        totals = [bucket_fields(stats[0]) for stats in self.local_stats(0)]
        # Every primary holds the same number of strings, but the long host label differs in
        # length, so `bytes` tells the primaries apart.
        assert len({t['bytes'] for t in totals}) == self.CLUSTER_SIZE

        # HASHTAG always asks the owning shard's primary (the coordinator's own for tags[0]),
        # never a replica or another shard, so each answer is that primary's own and does not
        # change from one run to the next.
        for _ in range(5):
            for i, tag in enumerate(tags):
                one = bucket_fields(
                    coordinator.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 'HASHTAG', tag)[0])
                assert (one['count'], one['bytes']) == (totals[i]['count'], totals[i]['bytes']), i

    def test_default_reports_one_node(self):
        cluster_client = self.new_cluster_client()
        self.populate(cluster_client)

        local = self.client_for_primary(0).execute_command('TS._DEBUG', 'STRINGPOOLSTATS')
        merged = self.client_for_primary(0).execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 'CLUSTER')
        assert bucket_fields(local[0])['count'] < bucket_fields(merged[0])['count']

    def test_peer_with_debug_mode_off_fails_the_command(self):
        peer = self.client_for_primary(1)
        peer.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'no')
        try:
            with pytest.raises(ResponseError):
                self.client_for_primary(0).execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 'CLUSTER')
        finally:
            peer.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'yes')


def index_memory(client, *args):
    return bucket_fields(client.execute_command('TS._DEBUG', 'INDEXMEMORY', *args))


class TestIndexMemoryCME(ValkeyTimeSeriesClusterTestCaseDebugMode):
    REPLICAS_COUNT = 1

    # Every field a replica's index shares exactly with its primary's. `bookkeepingBytes`
    # includes the stale-id tombstones, which each node sweeps on its own schedule.
    EXACT_FIELDS = ('termsBytes', 'postingsBytes', 'idToKeyBytes', 'terms', 'series', 'databases')

    def populate(self):
        cluster_client = self.new_cluster_client()
        for i in range(60):
            cluster_client.execute_command(
                'TS.CREATE', f'idxmem:{i}', 'LABELS', 'env', 'prod', 'uniq', f'series-{i}')
        for i in range(self.CLUSTER_SIZE):
            self.get_replication_group(i).wait_for_replica_offset_to_sync_up(0)

    def replica(self, shard):
        return self.get_replication_group(shard).get_replica_connection(0)

    def test_sums_one_node_per_shard(self):
        self.populate()

        locals_ = [index_memory(self.client_for_primary(i)) for i in range(self.CLUSTER_SIZE)]
        merged = index_memory(self.client_for_primary(0), 'CLUSTER')

        assert merged['nodes'] == self.CLUSTER_SIZE
        assert merged['series'] == 60
        for field in ('termsBytes', 'postingsBytes', 'idToKeyBytes', 'series'):
            assert merged[field] == sum(r[field] for r in locals_), field
        # Terms are summed per shard, under a name that says so; `env=prod` is on every shard.
        assert 'terms' not in merged
        assert merged['shardTerms'] == sum(r['terms'] for r in locals_)
        assert merged['shardTerms'] == 60 + self.CLUSTER_SIZE
        # Every shard holds db 0: it counts once.
        assert merged['databases'] == 1
        assert merged['totalBytes'] == (
            merged['termsBytes'] + merged['postingsBytes']
            + merged['idToKeyBytes'] + merged['bookkeepingBytes'])
        # The human renderings are of the merged sums, not merged themselves.
        for field in ('totalBytes', 'termsBytes', 'postingsBytes', 'idToKeyBytes', 'bookkeepingBytes'):
            assert merged[field + 'Human'].decode() == bytes_to_human(merged[field]), field

    def test_replica_mirrors_its_primary(self):
        self.populate()
        for i in range(self.CLUSTER_SIZE):
            primary = index_memory(self.client_for_primary(i))
            replica = index_memory(self.replica(i))
            for field in self.EXACT_FIELDS:
                assert replica[field] == primary[field], (i, field)

    def test_reads_from_replicas(self):
        """With debug-mode off on every other primary, only their replicas can answer."""
        self.populate()
        peers = [self.client_for_primary(i) for i in range(1, self.CLUSTER_SIZE)]
        for peer in peers:
            peer.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'no')
        try:
            merged = index_memory(self.client_for_primary(0), 'CLUSTER')
            assert merged['nodes'] == self.CLUSTER_SIZE
            assert merged['series'] == 60
        finally:
            for peer in peers:
                peer.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'yes')

    def test_replica_with_debug_mode_off_fails_the_command(self):
        replica = self.replica(1)
        replica.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'no')
        try:
            with pytest.raises(ResponseError):
                index_memory(self.client_for_primary(0), 'CLUSTER')
        finally:
            replica.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'yes')

    def test_default_reports_one_node(self):
        self.populate()
        local = index_memory(self.client_for_primary(0))
        merged = index_memory(self.client_for_primary(0), 'CLUSTER')
        assert local['nodes'] == 1
        assert local['series'] < merged['series']
        assert index_memory(self.client_for_primary(0), 'LOCAL') == local

    def test_primary_target_reads_primaries(self):
        """With debug-mode off on a replica, PRIMARY still answers: it never asks a replica."""
        self.populate()
        replica = self.replica(1)
        replica.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'no')
        try:
            merged = index_memory(self.client_for_primary(0), 'ALLDBS', 'PRIMARY')
            assert merged['nodes'] == self.CLUSTER_SIZE
            assert merged['series'] == 60
        finally:
            replica.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'yes')

    def test_hashtag_target_reads_the_owning_primary(self):
        self.populate()
        locals_ = [index_memory(self.client_for_primary(i))['series'] for i in range(self.CLUSTER_SIZE)]
        owner = self.new_cluster_client().get_node_from_key('{idxmem}').port
        owner_shard = next(i for i in range(self.CLUSTER_SIZE) if self.get_primary_port(i) == owner)
        for _ in range(10):
            reply = index_memory(self.client_for_primary(0), 'HASHTAG', 'idxmem')
            assert reply['nodes'] == 1
            assert reply['series'] == locals_[owner_shard]

    def test_hashtag_target_never_asks_a_replica(self):
        """With debug-mode off on every replica, HASHTAG still answers: it asks the primary."""
        self.populate()
        replicas = [self.replica(i) for i in range(self.CLUSTER_SIZE)]
        for replica in replicas:
            replica.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'no')
        try:
            for _ in range(10):
                assert index_memory(self.client_for_primary(0), 'HASHTAG', 'idxmem')['nodes'] == 1
        finally:
            for replica in replicas:
                replica.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'yes')


def fanout_stats(client):
    """This node's own `fanout` section of TS._DEBUG METRICS, as a dict."""
    flat = client.execute_command('TS._DEBUG', 'METRICS', 'fanout')
    return {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}


class TestFanoutWireStatsCME(ValkeyTimeSeriesClusterTestCaseDebugMode):
    """Fanout messages and payload bytes are counted by the node that sends them."""

    def populate(self, samples):
        cluster_client = self.new_cluster_client()
        for i in range(30):
            key = f'wire:{i}'
            cluster_client.execute_command('TS.CREATE', key, 'LABELS', 'env', 'prod', 'uniq', f's{i}')
            for ts in range(1, samples + 1):
                cluster_client.execute_command('TS.ADD', key, ts, ts * 1.5)

    def primaries(self):
        return [self.client_for_primary(i) for i in range(self.CLUSTER_SIZE)]

    def reset_all(self):
        for client in self.primaries():
            assert client.execute_command('TS._DEBUG', 'METRICS', 'RESET') == b'OK'

    def mrange(self, *filters):
        """Runs TS.MRANGE with node 0 as coordinator; returns each node's fanout stats."""
        self.reset_all()
        self.client_for_primary(0).execute_command('TS.MRANGE', '-', '+', 'FILTER', *filters)
        return [fanout_stats(client) for client in self.primaries()]

    def test_requests_and_responses_are_counted_where_they_are_sent(self):
        self.populate(samples=5)
        coordinator, *peers = self.mrange('env=prod')

        # One request to each peer; the local share never touches the bus.
        assert coordinator['fanout_requests_sent_total'] == self.CLUSTER_SIZE - 1
        assert coordinator['fanout_request_sent_bytes_total'] > 0
        assert coordinator['fanout_request_sent_bytes_total_human'].decode() == bytes_to_human(
            coordinator['fanout_request_sent_bytes_total'])
        assert coordinator['fanout_responses_sent_total'] == 0
        assert coordinator['fanout_response_sent_bytes_total'] == 0

        for peer in peers:
            assert peer['fanout_requests_sent_total'] == 0
            assert peer['fanout_responses_sent_total'] == 1
            assert peer['fanout_response_sent_bytes_total'] > 0
            assert peer['fanout_error_responses_sent_total'] == 0

    def test_bytes_follow_the_payload(self):
        self.populate(samples=200)
        empty = self.mrange('env=nowhere')
        full = self.mrange('env=prod')

        # The same query shape costs the same to send, whatever it matches.
        assert full[0]['fanout_request_sent_bytes_total'] == pytest.approx(
            empty[0]['fanout_request_sent_bytes_total'], abs=16)
        # Answers carrying samples cost more than empty ones.
        for i in range(1, self.CLUSTER_SIZE):
            assert full[i]['fanout_response_sent_bytes_total'] > \
                empty[i]['fanout_response_sent_bytes_total'] + 100, i

    def test_error_responses_are_counted_apart(self):
        """A peer with debug-mode off answers TS._DEBUG INDEXMEMORY with an error."""
        self.reset_all()
        peer = self.client_for_primary(1)
        peer.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'no')
        try:
            with pytest.raises(ResponseError):
                self.client_for_primary(0).execute_command('TS._DEBUG', 'INDEXMEMORY', 'CLUSTER')
        finally:
            peer.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'yes')

        stats = fanout_stats(peer)
        assert stats['fanout_error_responses_sent_total'] == 1
        assert stats['fanout_error_response_sent_bytes_total'] > 0
        assert stats['fanout_responses_sent_total'] == 0


def debug_metrics(client, *sections):
    """This node's own TS._DEBUG METRICS for the given sections, as a dict."""
    flat = client.execute_command('TS._DEBUG', 'METRICS', *sections)
    return {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}


def histogram_count(value):
    return {value[i].decode(): value[i + 1] for i in range(0, len(value), 2)}['count']


def shard_errors(stats):
    """The non-zero per-kind shard error counters (not their sum, `fanout_errors_total`)."""
    return {name: value for name, value in stats.items()
            if name.startswith('fanout_errors_') and name != 'fanout_errors_total' and value}


class TestFanoutStatsCME(ValkeyTimeSeriesClusterTestCaseDebugMode):
    """Coordinator, serving and cluster-map metrics around real fanouts."""

    TIMEOUT_CONFIG = 'ts.ts-fanout-command-timeout'

    def primaries(self):
        return [self.client_for_primary(i) for i in range(self.CLUSTER_SIZE)]

    def reset_all(self):
        for client in self.primaries():
            assert client.execute_command('TS._DEBUG', 'METRICS', 'RESET') == b'OK'

    def tag_per_primary(self):
        """One hash tag per primary, in primary order."""
        cluster_client = self.new_cluster_client()
        by_port = {}
        for i in range(1000):
            node = cluster_client.get_node_from_key('{tag%d}' % i)
            by_port.setdefault(node.port, f'tag{i}')
            if len(by_port) == self.CLUSTER_SIZE:
                break
        return [by_port[self.get_primary_port(i)] for i in range(self.CLUSTER_SIZE)]

    def populate(self):
        cluster_client = self.new_cluster_client()
        tags = self.tag_per_primary()
        for tag in tags:
            for j in range(3):
                key = f'fo:{{{tag}}}:{j}'
                cluster_client.execute_command('TS.CREATE', key, 'LABELS', 'env', 'prod')
                cluster_client.execute_command('TS.ADD', key, 1000, j)
        return tags

    def test_one_operation_on_the_coordinator_one_request_served_per_peer(self):
        self.populate()
        self.reset_all()
        coordinator, *peers = self.primaries()

        coordinator.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'env=prod')

        stats = debug_metrics(coordinator, 'fanout')
        assert stats['fanout_operations_total'] == 1
        assert stats['fanout_targets_total'] == self.CLUSTER_SIZE
        assert stats['fanout_local_only_total'] == 0
        assert stats['fanout_inflight'] == 0
        assert histogram_count(stats['fanout_duration_seconds']) == 1
        assert shard_errors(stats) == {}
        assert stats['fanout_aborts_total'] == 0
        assert stats['fanout_generic_error_replies_total'] == 0
        assert stats['fanout_served_ok_total'] == 0
        for peer in peers:
            peer_stats = debug_metrics(peer, 'fanout')
            assert peer_stats['fanout_served_ok_total'] == 1
            assert peer_stats['fanout_operations_total'] == 0

    def test_a_hashtag_owned_by_the_coordinator_stays_local(self):
        tags = self.populate()
        self.reset_all()
        coordinator, *peers = self.primaries()

        assert coordinator.execute_command('TS.CARD', 'HASHTAG', tags[0], 'FILTER', 'env=prod') == 3

        stats = debug_metrics(coordinator, 'fanout')
        assert stats['fanout_operations_total'] == 1
        assert stats['fanout_local_only_total'] == 1
        assert stats['fanout_targets_total'] == 1
        assert stats['fanout_requests_sent_total'] == 0
        assert histogram_count(stats['fanout_duration_seconds']) == 1
        for peer in peers:
            assert debug_metrics(peer, 'fanout')['fanout_served_ok_total'] == 0

    def test_a_shard_failure_is_counted_by_kind_and_answered_generically(self):
        """A peer with debug-mode off fails its share of TS._DEBUG INDEXMEMORY."""
        self.reset_all()
        coordinator, peer = self.primaries()[:2]
        peer.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'no')
        try:
            with pytest.raises(ResponseError, match='Internal error in fanout operation'):
                coordinator.execute_command('TS._DEBUG', 'INDEXMEMORY', 'CLUSTER')
        finally:
            peer.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'yes')

        stats = debug_metrics(coordinator, 'fanout')
        assert sum(shard_errors(stats).values()) == 1, shard_errors(stats)
        assert stats['fanout_generic_error_replies_total'] == 1
        assert stats['fanout_aborts_total'] == 0
        assert debug_metrics(peer, 'fanout')['fanout_served_errors_total'] == 1

    def test_a_key_permission_denial_aborts_the_fanout(self):
        tags = self.populate()
        # ACLs are per node: the user exists everywhere, but may read only the coordinator's keys.
        for client in self.primaries():
            client.execute_command('ACL', 'SETUSER', 'fo_limited', 'on', 'nopass',
                                   f'~fo:{{{tags[0]}}}:*', '+@all')
        self.reset_all()
        coordinator = self.primaries()[0]
        limited = self.new_client_for_primary(0)
        limited.execute_command('AUTH', 'fo_limited', 'any')

        with pytest.raises(ResponseError):
            limited.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'env=prod')

        stats = debug_metrics(coordinator, 'fanout')
        assert stats['fanout_aborts_total'] == 1
        errors = shard_errors(stats)
        assert set(errors) <= {'fanout_errors_key_permissions_total',
                               'fanout_errors_permissions_total'}, errors
        assert sum(errors.values()) >= 1
        assert stats['fanout_errors_total'] == sum(errors.values())

    def test_an_aborted_fanout_cancels_the_shares_still_running(self):
        """One peer denies its share while another sleeps: the denial completes the fanout,
        and the sleeping peer is told to stop instead of being waited for."""
        tags = self.populate()
        for client in self.primaries():
            client.execute_command('ACL', 'SETUSER', 'fo_partial', 'on', 'nopass',
                                   f'~fo:{{{tags[0]}}}:*', f'~fo:{{{tags[1]}}}:*', '+@all')
        self.reset_all()
        coordinator, sleeping, denying = self.primaries()
        limited = self.new_client_for_primary(0)
        limited.execute_command('AUTH', 'fo_partial', 'any')

        sleeper = threading.Thread(
            target=lambda: self.new_client_for_primary(1).execute_command('DEBUG', 'SLEEP', 2))
        sleeper.start()
        try:
            time.sleep(0.2)
            started = time.monotonic()
            with pytest.raises(ResponseError):
                limited.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'env=prod')
            # Answered on the denial, not after the sleeping peer.
            assert time.monotonic() - started < 1.5
        finally:
            sleeper.join()

        stats = debug_metrics(coordinator, 'fanout')
        assert stats['fanout_aborts_total'] == 1
        assert stats['fanout_early_completions_total'] == 1
        assert stats['fanout_cancels_sent_total'] == 1
        assert stats['fanout_rpc_timeouts_total'] == 0
        assert stats['fanout_inflight'] == 0
        wait_for_true(
            lambda: debug_metrics(sleeping, 'fanout')['fanout_cancels_received_total'] == 1)

    def test_a_local_denial_cancels_the_remote_shares(self):
        """The coordinator's own share is denied while every peer sleeps: no remote answer
        arrives to end the fanout, so the local share must cancel the peers itself."""
        tags = self.populate()
        coordinator, *peers = self.primaries()
        for client in self.primaries():
            client.execute_command('ACL', 'SETUSER', 'fo_remote', 'on', 'nopass',
                                   *(f'~fo:{{{tag}}}:*' for tag in tags[1:]), '+@all')
        self.reset_all()
        limited = self.new_client_for_primary(0)
        limited.execute_command('AUTH', 'fo_remote', 'any')

        sleepers = [threading.Thread(
            target=lambda i=i: self.new_client_for_primary(i).execute_command('DEBUG', 'SLEEP', 2))
            for i in range(1, self.CLUSTER_SIZE)]
        for sleeper in sleepers:
            sleeper.start()
        try:
            time.sleep(0.2)
            started = time.monotonic()
            with pytest.raises(ResponseError):
                limited.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'env=prod')
            assert time.monotonic() - started < 1.5
            # Read while the peers still sleep: the request was dropped and the cancels sent
            # on the local denial, not on a later remote answer or the timer.
            stats = debug_metrics(coordinator, 'fanout')
        finally:
            for sleeper in sleepers:
                sleeper.join()

        assert stats['fanout_aborts_total'] == 1
        assert stats['fanout_early_completions_total'] == 1
        assert stats['fanout_cancels_sent_total'] == len(peers)
        assert stats['fanout_rpc_timeouts_total'] == 0
        assert stats['fanout_inflight'] == 0
        for peer in peers:
            wait_for_true(
                lambda peer=peer: debug_metrics(peer, 'fanout')['fanout_cancels_received_total'] == 1)

    def test_timeouts(self):
        """A sleeping peer runs the fanout into both deadlines; its late answer is dropped."""
        self.populate()
        coordinator, peer = self.primaries()[:2]
        coordinator.execute_command('CONFIG', 'SET', self.TIMEOUT_CONFIG, '500ms')
        self.reset_all()
        sleeper = threading.Thread(
            target=lambda: self.new_client_for_primary(1).execute_command('DEBUG', 'SLEEP', 2))
        sleeper.start()
        try:
            time.sleep(0.2)
            with pytest.raises(ResponseError, match='did not reply'):
                coordinator.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'env=prod')
        finally:
            sleeper.join()
            coordinator.execute_command('CONFIG', 'SET', self.TIMEOUT_CONFIG, '5000ms')

        stats = debug_metrics(coordinator, 'fanout')
        assert stats['fanout_rpc_timeouts_total'] == 1
        assert stats['fanout_errors_timeout_total'] == 1
        assert stats['fanout_errors_total'] == 1
        # The two deadlines race: the client's fires unless the RPC's result reached it first.
        assert stats['fanout_client_timeouts_total'] <= 1
        assert stats['fanout_inflight'] == 0
        assert stats['fanout_cancels_sent_total'] == 1
        # Once awake, the peer reads the request, then the cancel behind it. Whether the share
        # gets to run in between is a race, but it ends one way or another.
        def share_ended():
            peer_stats = debug_metrics(peer, 'fanout')
            return peer_stats['fanout_cancels_received_total'] == 1 and (
                peer_stats['fanout_served_ok_total']
                + peer_stats['fanout_dropped_expired_total']
                + peer_stats['fanout_abandoned_expired_total']
                + peer_stats['fanout_answers_discarded_total']) == 1
        wait_for_true(share_ended)

    def test_a_write_that_times_out_sends_no_cancel(self):
        """A write runs to the end on every shard, so telling a peer to stop would do nothing."""
        self.populate()
        coordinator, peer = self.primaries()[:2]
        coordinator.execute_command('CONFIG', 'SET', self.TIMEOUT_CONFIG, '500ms')
        self.reset_all()
        sleeper = threading.Thread(
            target=lambda: self.new_client_for_primary(1).execute_command('DEBUG', 'SLEEP', 2))
        sleeper.start()
        try:
            time.sleep(0.2)
            with pytest.raises(ResponseError, match='did not reply'):
                coordinator.execute_command('TS.MDEL', 'FILTER', 'env=prod')
        finally:
            sleeper.join()
            coordinator.execute_command('CONFIG', 'SET', self.TIMEOUT_CONFIG, '5000ms')

        assert debug_metrics(coordinator, 'fanout')['fanout_rpc_timeouts_total'] == 1
        assert debug_metrics(coordinator, 'fanout')['fanout_cancels_sent_total'] == 0
        # Once awake, the peer still deletes.
        wait_for_true(lambda: debug_metrics(peer, 'fanout')['fanout_served_ok_total'] == 1)
        assert debug_metrics(peer, 'fanout')['fanout_cancels_received_total'] == 0

    def hang_up_while_a_peer_sleeps(self, *command, sleep=2, while_asleep=None):
        """Send `command` to primary 0 and disconnect while its fan-out waits on primary 1,
        which is in DEBUG SLEEP. `while_asleep` runs once the server has dropped the client,
        before the peer wakes."""
        coordinator = self.primaries()[0]
        server = self.get_primary(0)
        leaver = Valkey(host=server.bind_ip, port=server.port, single_connection_client=True)
        leaver.client_setname('leaver')
        sleeper = threading.Thread(
            target=lambda: self.new_client_for_primary(1).execute_command('DEBUG', 'SLEEP', sleep))
        sleeper.start()
        try:
            time.sleep(0.2)
            leaver.connection.send_command(*command)

            def waiting_on_the_sleeper_only():
                entries = coordinator.execute_command('TS._DEBUG', 'INFLIGHT')
                if len(entries) != 1:
                    return False
                entry = entries[0]
                fields = {entry[i].decode(): entry[i + 1] for i in range(0, len(entry), 2)}
                return fields['outstanding'] == 1
            wait_for_true(waiting_on_the_sleeper_only)
            leaver.connection.disconnect()
            wait_for_true(lambda: all(c['name'] != 'leaver' for c in coordinator.client_list()))
            if while_asleep is not None:
                while_asleep()
        finally:
            sleeper.join()

    def test_a_client_that_disconnects_ends_its_fanout(self):
        """A client that hangs up while its fan-out waits on a sleeping peer ends the fan-out
        at once: the peer is sent a cancel and nothing waits for its answer."""
        self.populate()
        self.reset_all()
        coordinator, peer = self.primaries()[:2]

        def ended_before_the_peer_answers():
            stats = debug_metrics(coordinator, 'fanout')
            assert stats['fanout_client_disconnects_total'] == 1
            assert stats['fanout_cancels_sent_total'] == 1
            assert stats['fanout_early_completions_total'] == 1
            assert stats['fanout_inflight'] == 0
            assert coordinator.execute_command('TS._DEBUG', 'INFLIGHT') == []

        self.hang_up_while_a_peer_sleeps(
            'TS.MRANGE', '-', '+', 'FILTER', 'env=prod', while_asleep=ended_before_the_peer_answers)

        # Once awake, the peer reads the request, then the cancel behind it.
        def share_ended():
            peer_stats = debug_metrics(peer, 'fanout')
            return peer_stats['fanout_cancels_received_total'] == 1 and (
                peer_stats['fanout_served_ok_total']
                + peer_stats['fanout_dropped_expired_total']
                + peer_stats['fanout_abandoned_expired_total']
                + peer_stats['fanout_answers_discarded_total']) == 1
        wait_for_true(share_ended)
        stats = debug_metrics(coordinator, 'fanout')
        assert stats['fanout_reply_disconnected_total'] == 1
        assert stats['fanout_client_timeouts_total'] == 0
        assert stats['fanout_aborts_total'] == 0
        # The coordinator still answers the next client.
        reply = coordinator.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'env=prod')
        assert len(reply) == 3 * self.CLUSTER_SIZE

    def test_a_promql_query_whose_client_disconnects_ends_its_fanout(self):
        """A PromQL query's reads are fan-outs the query waits on, not the client's own: a
        client that hangs up while one waits on a sleeping peer still ends it at once, and the
        peer is sent a cancel. The query counts as abandoned, not failed."""
        self.populate()
        self.reset_all()
        coordinator, peer = self.primaries()[:2]

        def ended_before_the_peer_answers():
            stats = debug_metrics(coordinator, 'fanout')
            assert stats['fanout_client_disconnects_total'] == 1
            assert stats['fanout_cancels_sent_total'] == 1
            assert stats['fanout_inflight'] == 0
            assert coordinator.execute_command('TS._DEBUG', 'INFLIGHT') == []

        before = coordinator.info('ts_promql')
        self.hang_up_while_a_peer_sleeps(
            'TS.QUERY', '{env="prod"}', while_asleep=ended_before_the_peer_answers)

        def abandoned():
            info = coordinator.info('ts_promql')
            return (info['ts_promql_queries_cancelled_total']
                    == before['ts_promql_queries_cancelled_total'] + 1)
        wait_for_true(abandoned)
        after = coordinator.info('ts_promql')
        assert after['ts_promql_queries_failed_total'] == before['ts_promql_queries_failed_total']
        wait_for_true(lambda: debug_metrics(peer, 'fanout')['fanout_cancels_received_total'] == 1)
        # The coordinator still answers the next query.
        reply = coordinator.execute_command('TS.QUERY', 'count({env="prod"})')
        assert reply

    def test_a_write_whose_client_disconnects_runs_to_the_end(self):
        """TS.MDEL is not ended by its client hanging up: the sleeping peer still deletes."""
        self.populate()
        self.reset_all()
        coordinator, peer = self.primaries()[:2]

        def still_waiting_on_the_peer():
            assert debug_metrics(coordinator, 'fanout')['fanout_inflight'] == 1

        self.hang_up_while_a_peer_sleeps(
            'TS.MDEL', 'FILTER', 'env=prod', while_asleep=still_waiting_on_the_peer)

        wait_for_true(lambda: debug_metrics(coordinator, 'fanout')['fanout_inflight'] == 0)
        wait_for_true(lambda: debug_metrics(peer, 'fanout')['fanout_served_ok_total'] == 1)
        # Its reply is not built, though.
        wait_for_true(
            lambda: debug_metrics(coordinator, 'fanout')['fanout_reply_disconnected_total'] == 1)
        stats = debug_metrics(coordinator, 'fanout')
        assert stats['fanout_client_disconnects_total'] == 0
        assert stats['fanout_cancels_sent_total'] == 0
        assert coordinator.execute_command('TS.QUERYINDEX', 'env=prod') == []

    def test_inflight_lists_a_request_waiting_on_a_peer(self):
        self.populate()
        coordinator = self.primaries()[0]
        sleeper = threading.Thread(
            target=lambda: self.new_client_for_primary(1).execute_command('DEBUG', 'SLEEP', 1))
        result = {}

        def run_mrange():
            result['reply'] = self.new_client_for_primary(0).execute_command(
                'TS.MRANGE', '-', '+', 'FILTER', 'env=prod')

        sleeper.start()
        time.sleep(0.2)
        query = threading.Thread(target=run_mrange)
        query.start()
        try:
            wait_for_true(lambda: coordinator.execute_command('TS._DEBUG', 'INFLIGHT') != [])
            [entry] = coordinator.execute_command('TS._DEBUG', 'INFLIGHT')
            fields = {entry[i].decode(): entry[i + 1] for i in range(0, len(entry), 2)}
            assert list(fields) == [
                'id', 'command', 'db', 'ageMs', 'remoteTargets', 'outstanding']
            assert fields['command'] == b'cmd:mrange'
            assert fields['db'] == 0
            assert int(fields['id'])
            assert fields['remoteTargets'] == self.CLUSTER_SIZE - 1
            assert 1 <= fields['outstanding'] <= self.CLUSTER_SIZE - 1
            assert fields['ageMs'] >= 0
            assert debug_metrics(coordinator, 'fanout')['fanout_inflight'] == 1
        finally:
            sleeper.join()
            query.join()
        assert len(result['reply']) == 3 * self.CLUSTER_SIZE
        wait_for_true(lambda: coordinator.execute_command('TS._DEBUG', 'INFLIGHT') == [])
        assert debug_metrics(coordinator, 'fanout')['fanout_inflight'] == 0

    def assert_serving_nothing(self, node):
        assert node.execute_command('TS._DEBUG', 'PEER_REQUESTS') == 0
        assert node.execute_command('TS._DEBUG', 'PEER_REQUESTS', 'VERBOSE') == []
        assert debug_metrics(node, 'fanout')['fanout_serving'] == 0

    def test_peer_requests_drains_once_peers_have_answered(self):
        """TS._DEBUG PEER_REQUESTS counts the requests a node is serving for its peers, reads
        and writes alike. A request leaves once it is answered, so an idle node reports none,
        before and after serving a read (MRANGE) and a write (MDEL)."""
        self.populate()
        self.reset_all()
        coordinator, *peers = self.primaries()
        for node in self.primaries():
            self.assert_serving_nothing(node)

        coordinator.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'env=prod')
        coordinator.execute_command('TS.MDEL', 'FILTER', 'env=prod')

        for peer in peers:
            wait_for_true(lambda: debug_metrics(peer, 'fanout')['fanout_served_ok_total'] == 2)
            wait_for_true(lambda: peer.execute_command('TS._DEBUG', 'PEER_REQUESTS') == 0)
            self.assert_serving_nothing(peer)
        self.assert_serving_nothing(coordinator)

    def test_peer_requests_rejects_unknown_arguments(self):
        node = self.primaries()[0]
        assert node.execute_command('TS._DEBUG', 'PEER_REQUESTS', 'verbose') == []
        with pytest.raises(ResponseError, match="expected VERBOSE"):
            node.execute_command('TS._DEBUG', 'PEER_REQUESTS', 'bogus')
        with pytest.raises(ResponseError, match="wrong number of arguments"):
            node.execute_command('TS._DEBUG', 'PEER_REQUESTS', 'VERBOSE', 'extra')

    def test_cluster_map_metrics(self):
        coordinator = self.primaries()[0]
        coordinator.execute_command('TS._DEBUG', 'INDEXMEMORY', 'CLUSTER')

        stats = debug_metrics(coordinator, 'clustermap')
        assert stats['clustermap_refreshes_total'] >= 1
        assert stats['clustermap_refreshes_total'] == (
            stats['clustermap_refreshes_changed_total']
            + stats['clustermap_refreshes_unchanged_total']
            + stats['clustermap_refresh_failures_total'])
        assert stats['clustermap_refresh_failures_total'] == 0
        assert float(stats['clustermap_age_seconds']) >= 0
        assert float(stats['clustermap_refresh_interval_seconds']) > 0


def cluster_stats(client, *args):
    """TS._DEBUG METRICS across the cluster, as a dict."""
    flat = client.execute_command('TS._DEBUG', 'METRICS', *args, 'CLUSTER')
    return {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}


def per_node(gauge):
    """A cluster-view gauge: flat [address, value, ...] -> {address: value}."""
    return {gauge[i].decode(): gauge[i + 1] for i in range(0, len(gauge), 2)}


class TestStatsClusterViewCME(ValkeyTimeSeriesClusterTestCaseDebugMode):
    """TS._DEBUG METRICS CLUSTER: every node, replicas included, summed or listed per node."""

    REPLICAS_COUNT = 1

    def all_nodes(self):
        """A client and `host:port` address for every node, primaries and replicas."""
        nodes = []
        for i in range(self.CLUSTER_SIZE):
            group = self.get_replication_group(i)
            nodes.append(self.client_for_primary(i))
            nodes.append(group.get_replica_connection(0))
        return nodes

    def node_ports(self):
        ports = set()
        for line in self.client_for_primary(0).execute_command('CLUSTER', 'NODES').decode().splitlines():
            address = line.split()[1].split('@')[0]
            ports.add(int(address.rsplit(':', 1)[1]))
        return ports

    def test_counters_and_histograms_sum_over_every_node(self):
        coordinator = self.client_for_primary(0)
        # The optimizer's tick-zero run supplies a nonzero histogram observation on every node,
        # stable for the next 60 seconds.
        wait_for_true(lambda: all(debug_metrics(c, 'task')['task_optimize_index_completed_total'] >= 1
                                  for c in self.all_nodes()))
        local_tasks = [debug_metrics(client, 'task') for client in self.all_nodes()]
        cluster_tasks = cluster_stats(coordinator, 'task')
        assert histogram_count(cluster_tasks['task_optimize_index_duration_seconds']) == sum(
            histogram_count(stats['task_optimize_index_duration_seconds']) for stats in local_tasks)
        for client in self.all_nodes():
            client.execute_command('TS._DEBUG', 'METRICS', 'RESET')
        coordinator.execute_command('TS._DEBUG', 'INDEXMEMORY', 'CLUSTER')

        local = [debug_metrics(client, 'fanout', 'clustermap') for client in self.all_nodes()]
        cluster = cluster_stats(coordinator, 'fanout', 'clustermap')

        # INDEXMEMORY asked one node per shard, a replica where there is one, so never the
        # coordinator: every shard's answer was served remotely. The reading itself is served after
        # each node's snapshot, so it does not count itself.
        served = sum(stats['fanout_served_ok_total'] for stats in local)
        assert served == self.CLUSTER_SIZE
        assert cluster['fanout_served_ok_total'] == served
        # A byte counter's rendering is of the cluster-wide sum.
        sent = cluster['fanout_response_sent_bytes_total']
        assert sent >= sum(s['fanout_response_sent_bytes_total'] for s in local)
        assert cluster['fanout_response_sent_bytes_total_human'].decode() == bytes_to_human(sent)

    def test_gauges_are_listed_per_node(self):
        cluster = cluster_stats(self.client_for_primary(0), 'clustermap', 'exec')

        for name in ('clustermap_refresh_interval_seconds', 'exec_fanout_queued'):
            values = per_node(cluster[name])
            ports = {int(address.rsplit(':', 1)[1]) for address in values}
            assert ports == self.node_ports(), name
            assert list(values) == sorted(values), 'sorted by address'
        assert all(float(v) >= 0 for v in per_node(cluster['clustermap_refresh_interval_seconds']).values())

    def test_resp3_gauges_are_maps_of_nodes(self):
        server = self.replication_groups[0].primary.server
        resp3 = Valkey(host=server.bind_ip, port=server.port, protocol=3)
        cluster = resp3.execute_command('TS._DEBUG', 'METRICS', 'clustermap', 'CLUSTER')

        assert isinstance(cluster, dict)
        values = cluster[b'clustermap_refresh_interval_seconds']
        assert isinstance(values, dict)
        assert {int(address.decode().rsplit(':', 1)[1]) for address in values} == self.node_ports()
        assert all(isinstance(value, float) for value in values.values())

    def test_default_reports_one_node_in_the_single_node_layout(self):
        local = debug_metrics(self.client_for_primary(0), 'clustermap')
        assert float(local['clustermap_refresh_interval_seconds']) >= 0  # a scalar, not a per-node list

    def test_verbose_and_section_order_match_a_single_node(self):
        coordinator = self.client_for_primary(0)
        local_names = [n for n in debug_metrics(coordinator) if not n.endswith('_human')]
        entries = coordinator.execute_command('TS._DEBUG', 'METRICS', 'VERBOSE', 'CLUSTER')
        assert [e[1].decode() for e in entries] == local_names
        for entry in entries:
            fields = {entry[i].decode(): entry[i + 1] for i in range(0, len(entry), 2)}
            assert fields['description'], fields['name']
            if fields['name'].endswith(b'_bytes_total'):
                assert fields['valueHuman'].decode() == bytes_to_human(fields['value'])
            if fields['kind'] == b'gauge':
                assert len(per_node(fields['value'])) == len(self.node_ports()), fields['name']

    def test_reset_cluster_starts_every_node_over(self):
        coordinator = self.client_for_primary(0)
        wait_for_true(lambda: all(debug_metrics(c, 'task')['task_optimize_index_completed_total'] >= 1
                                  for c in self.all_nodes()))

        assert coordinator.execute_command('TS._DEBUG', 'METRICS', 'RESET', 'CLUSTER') == b'OK'

        for client in self.all_nodes():
            assert debug_metrics(client, 'task')['task_optimize_index_completed_total'] == 0

    def test_reset_starts_only_this_node_over(self):
        coordinator, peer = self.client_for_primary(0), self.client_for_primary(1)
        wait_for_true(lambda: all(debug_metrics(c, 'task')['task_optimize_index_completed_total'] >= 1
                                  for c in (coordinator, peer)))

        assert coordinator.execute_command('TS._DEBUG', 'METRICS', 'RESET') == b'OK'

        assert debug_metrics(coordinator, 'task')['task_optimize_index_completed_total'] == 0
        assert debug_metrics(peer, 'task')['task_optimize_index_completed_total'] >= 1

    def test_a_node_with_debug_mode_off_fails_the_command(self):
        replica = self.get_replication_group(1).get_replica_connection(0)
        replica.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'no')
        try:
            with pytest.raises(ResponseError):
                cluster_stats(self.client_for_primary(0))
            # Without CLUSTER, only this node is asked.
            assert debug_metrics(self.client_for_primary(0), 'clustermap')
            # PRIMARY never asks a replica.
            targeted = self.targeted_stats(self.client_for_primary(0), 'PRIMARY', 'clustermap')
            assert len(per_node(targeted['clustermap_refresh_interval_seconds'])) == self.CLUSTER_SIZE
        finally:
            replica.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'yes')

    @staticmethod
    def targeted_stats(client, *args):
        flat = client.execute_command('TS._DEBUG', 'METRICS', *args)
        return {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}

    def test_primary_target_lists_primaries_only(self):
        stats = self.targeted_stats(self.client_for_primary(0), 'clustermap', 'PRIMARY')
        ports = {int(a.rsplit(':', 1)[1]) for a in per_node(stats['clustermap_refresh_interval_seconds'])}
        assert ports == {self.get_primary_port(i) for i in range(self.CLUSTER_SIZE)}

    def test_hashtag_target_asks_the_owning_primary(self):
        owner = self.new_cluster_client().get_node_from_key('{stats}').port
        for _ in range(10):
            stats = self.targeted_stats(self.client_for_primary(0), 'HASHTAG', 'stats', 'clustermap')
            nodes = per_node(stats['clustermap_refresh_interval_seconds'])
            assert [int(a.rsplit(':', 1)[1]) for a in nodes] == [owner]

    def test_local_target_reports_this_node(self):
        local = debug_metrics(self.client_for_primary(0), 'clustermap', 'LOCAL')
        assert float(local['clustermap_refresh_interval_seconds']) >= 0  # the single-node layout

    def test_reset_primary_leaves_replicas_alone(self):
        coordinator = self.client_for_primary(0)
        replicas = [self.get_replication_group(i).get_replica_connection(0)
                    for i in range(self.CLUSTER_SIZE)]
        wait_for_true(lambda: all(debug_metrics(c, 'task')['task_optimize_index_completed_total'] >= 1
                                  for c in self.all_nodes()))

        assert coordinator.execute_command('TS._DEBUG', 'METRICS', 'RESET', 'PRIMARY') == b'OK'

        for i in range(self.CLUSTER_SIZE):
            assert debug_metrics(self.client_for_primary(i), 'task')['task_optimize_index_completed_total'] == 0
        for replica in replicas:
            assert debug_metrics(replica, 'task')['task_optimize_index_completed_total'] >= 1


def query_cache_entries(client):
    return client.info('ts_promql')['ts_promql_query_cache_entries']


class TestClearQueryCacheCME(ValkeyTimeSeriesClusterTestCaseDebugMode):
    """TS._DEBUG CLEAR_QUERY_CACHE: the parsed-query cache is per process, so CLUSTER clears
    every node, replicas included, and replies with the entries cleared summed over them."""

    REPLICAS_COUNT = 1

    def all_nodes(self):
        nodes = []
        for i in range(self.CLUSTER_SIZE):
            nodes.append(self.client_for_primary(i))
            nodes.append(self.get_replication_group(i).get_replica_connection(0))
        return nodes

    def fill(self):
        """Caches a different number of queries on each node: the k-th node holds k + 1."""
        counts = []
        for k, client in enumerate(self.all_nodes()):
            client.execute_command('TS._DEBUG', 'CLEAR_QUERY_CACHE')
            for i in range(k + 1):
                for _ in range(2):  # kept from the second sighting
                    client.execute_command('TS.QUERY', f'vector({i})', 'TIME', '1')
            assert query_cache_entries(client) == k + 1
            counts.append(k + 1)
        return counts

    def test_cluster_clears_every_node(self):
        counts = self.fill()
        reply = self.client_for_primary(0).execute_command('TS._DEBUG', 'CLEAR_QUERY_CACHE', 'CLUSTER')
        assert reply == sum(counts)
        assert [query_cache_entries(c) for c in self.all_nodes()] == [0] * len(counts)

    def test_default_clears_only_this_node(self):
        counts = self.fill()
        coordinator = self.client_for_primary(0)
        assert coordinator.execute_command('TS._DEBUG', 'CLEAR_QUERY_CACHE') == counts[0]
        assert coordinator.execute_command('TS._DEBUG', 'CLEAR_QUERY_CACHE', 'LOCAL') == 0
        assert [query_cache_entries(c) for c in self.all_nodes()] == [0] + counts[1:]

    def test_primary_leaves_replicas_alone(self):
        counts = self.fill()
        reply = self.client_for_primary(0).execute_command('TS._DEBUG', 'CLEAR_QUERY_CACHE', 'PRIMARY')
        # all_nodes alternates primary, replica.
        assert reply == sum(counts[0::2])
        assert [query_cache_entries(c) for c in self.all_nodes()] == \
            [0 if k % 2 == 0 else n for k, n in enumerate(counts)]

    def test_hashtag_clears_the_owning_primary(self):
        counts = self.fill()
        owner = self.new_cluster_client().get_node_from_key('{qcache}').port
        shard = next(i for i in range(self.CLUSTER_SIZE) if self.get_primary_port(i) == owner)
        reply = self.client_for_primary(0).execute_command('TS._DEBUG', 'CLEAR_QUERY_CACHE',
                                                           'HASHTAG', 'qcache')
        assert reply == counts[2 * shard]
        expected = list(counts)
        expected[2 * shard] = 0
        assert [query_cache_entries(c) for c in self.all_nodes()] == expected

    def test_a_node_with_debug_mode_off_fails_the_command(self):
        replica = self.get_replication_group(1).get_replica_connection(0)
        replica.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'no')
        try:
            with pytest.raises(ResponseError):
                self.client_for_primary(0).execute_command('TS._DEBUG', 'CLEAR_QUERY_CACHE', 'CLUSTER')
            # PRIMARY never asks a replica.
            self.client_for_primary(0).execute_command('TS._DEBUG', 'CLEAR_QUERY_CACHE', 'PRIMARY')
        finally:
            replica.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'yes')


def server_major_version():
    """`unstable` is ahead of every release."""
    head = SERVER_VERSION.split('.')[0]
    return int(head) if head.isdigit() else 1 << 30


@pytest.mark.skipif(server_major_version() < 9, reason='cluster-databases needs Valkey >= 9.0')
class TestIndexMemoryMultiDbCME(ValkeyTimeSeriesClusterTestCaseDebugMode):
    """Each node measures the coordinator's selected database, which travels with the request."""
    REPLICAS_COUNT = 1
    SERIES_PER_SHARD = {0: 4, 1: 9}

    def get_config_file_lines(self, test_dir, port):
        return super().get_config_file_lines(test_dir, port) + ['cluster-databases 16']

    def tag_for_shard(self, client, shard):
        start, end = self._split_range_pairs(0, 16384, self.CLUSTER_SIZE)[shard]
        for i in range(4096):
            tag = f't{i}'
            if start <= int(client.execute_command('CLUSTER KEYSLOT', tag)) < end:
                return tag
        raise AssertionError(f'no hash tag for shard {shard}')

    def populate(self):
        for shard in range(self.CLUSTER_SIZE):
            primary = self.new_client_for_primary(shard)
            tag = self.tag_for_shard(primary, shard)
            for db, count in self.SERIES_PER_SHARD.items():
                primary.select(db)
                for i in range(count):
                    primary.execute_command(
                        'TS.CREATE', f'idxmem:{{{tag}}}:{db}:{i}',
                        'LABELS', 'env', f'db{db}', 'uniq', f's{i}')
            self.get_replication_group(shard).wait_for_replica_offset_to_sync_up(0)

    def test_defaults_to_the_selected_db(self):
        self.populate()
        coordinator = self.new_client_for_primary(0)

        replies = {}
        for db in self.SERIES_PER_SHARD:
            coordinator.select(db)
            replies[db] = index_memory(coordinator, 'CLUSTER')
        all_dbs = index_memory(coordinator, 'ALLDBS', 'CLUSTER')

        for db, count in self.SERIES_PER_SHARD.items():
            assert replies[db]['series'] == count * self.CLUSTER_SIZE, db
            assert replies[db]['databases'] == 1, db
            assert replies[db]['nodes'] == self.CLUSTER_SIZE, db
        assert all_dbs['series'] == sum(self.SERIES_PER_SHARD.values()) * self.CLUSTER_SIZE
        assert all_dbs['databases'] == len(self.SERIES_PER_SHARD)
        for field in ('termsBytes', 'postingsBytes', 'idToKeyBytes', 'shardTerms', 'series'):
            assert sum(r[field] for r in replies.values()) == all_dbs[field], field

        # An empty database reports zero everywhere, and is not counted.
        coordinator.select(5)
        empty = index_memory(coordinator, 'CLUSTER')
        assert (empty['series'], empty['databases']) == (0, 0)

    def test_inflight_reports_the_selected_db(self):
        """A fan-out waiting on a peer is listed with the database its client selected."""
        self.populate()
        coordinator = self.client_for_primary(0)
        # A read may go to shard 1's primary or its replica, so both sleep. Connected up front,
        # so a thread only has the command left to send.
        group = self.get_replication_group(1)
        nodes = [group.primary, *group.replicas]
        clients = [Valkey(host=node.server.bind_ip, port=node.server.port) for node in nodes]
        for client in clients:
            client.ping()
        sleepers = [
            threading.Thread(target=lambda client=client: client.execute_command(
                'DEBUG', 'SLEEP', 2))
            for client in clients
        ]
        result = {}

        def asleep(node):
            probe = Valkey(host=node.server.bind_ip, port=node.server.port, socket_timeout=0.1)
            try:
                probe.ping()
                return False
            except ValkeyTimeoutError:
                return True
            finally:
                probe.close()

        def run_mrange():
            client = self.new_client_for_primary(0)
            client.select(1)
            result['reply'] = client.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'env=db1')

        for sleeper in sleepers:
            sleeper.start()
        # The query starts only once every node it may wait on is asleep.
        for node in nodes:
            wait_for_true(lambda node=node: asleep(node))
        query = threading.Thread(target=run_mrange)
        query.start()
        try:
            wait_for_true(lambda: coordinator.execute_command('TS._DEBUG', 'INFLIGHT') != [])
            [entry] = coordinator.execute_command('TS._DEBUG', 'INFLIGHT')
            fields = {entry[i].decode(): entry[i + 1] for i in range(0, len(entry), 2)}
            assert (fields['command'], fields['db']) == (b'cmd:mrange', 1)
        finally:
            for sleeper in sleepers:
                sleeper.join()
            query.join()
        assert len(result['reply']) == self.SERIES_PER_SHARD[1] * self.CLUSTER_SIZE


class TestRefreshClusterMapCME(ValkeyTimeSeriesClusterTestCaseDebugMode):
    """TS._DEBUG REFRESH_CLUSTERMAP: rebuilds the connected node's map from CLUSTER NODES now."""

    def refresh(self, client):
        flat = client.execute_command('TS._DEBUG', 'REFRESH_CLUSTERMAP')
        return {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}

    def test_refresh_reports_the_map_and_counts_as_a_refresh(self):
        node = self.client_for_primary(0)
        first = self.refresh(node)
        assert list(first) == ['outcome', 'consistent', 'shards', 'fingerprint']
        assert first['outcome'] in (b'changed', b'unchanged')
        assert first['consistent'] == 1
        assert first['shards'] == self.CLUSTER_SIZE
        assert int(first['fingerprint']) != 0

        before = debug_metrics(node, 'clustermap')
        second = self.refresh(node)
        # Nothing moved in between, so the published map is kept.
        assert second['outcome'] == b'unchanged'
        assert second['fingerprint'] == first['fingerprint']
        after = debug_metrics(node, 'clustermap')
        assert after['clustermap_refreshes_total'] == before['clustermap_refreshes_total'] + 1
        assert after['clustermap_refreshes_unchanged_total'] == (
            before['clustermap_refreshes_unchanged_total'] + 1)

    def test_every_node_agrees_on_the_fingerprint(self):
        replies = [self.refresh(self.client_for_primary(i)) for i in range(self.CLUSTER_SIZE)]
        assert len({r['fingerprint'] for r in replies}) == 1
