# tests/test_ts_fanout_probe_cme.py
"""The fan-out liveness probe, end to end on a three-primary cluster.

A coordinator's fan-out read probes each remote target that has not answered every
`ts-fanout-probe-interval`, and fails the read when a target does not answer a probe within
`ts-fanout-probe-timeout`. A paused node therefore fails a read in well under a second instead of
the whole command timeout, while a slow share on a healthy node, which keeps answering probes,
still completes. Writes (TS.MDEL) are never probed.

Roles are fixed: primary 0 coordinates every command, over a plain connection; primary 2 is the
node paused (SIGSTOP) or slowed (`TS._DEBUG FANOUT_SHARE_DELAY`), so the coordinator's own share
is never stalled and the delay always runs on a peer.
"""
import os
import signal
import threading
import time

import pytest
from valkey import ResponseError
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_true
from valkey_timeseries_test_case import ValkeyTimeSeriesClusterTestCaseDebugMode

PROBE_INTERVAL = 'ts.ts-fanout-probe-interval'
PROBE_TIMEOUT = 'ts.ts-fanout-probe-timeout'
COMMAND_TIMEOUT = 'ts.ts-fanout-command-timeout'
SHARE_DELAY_MS = 1200


def debug_metrics(client, *sections):
    """This node's own TS._DEBUG METRICS for the given sections, as a dict."""
    flat = client.execute_command('TS._DEBUG', 'METRICS', *sections)
    return {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}


class TestFanoutLivenessProbe(ValkeyTimeSeriesClusterTestCaseDebugMode):
    CLUSTER_SIZE = 3
    REPLICAS_COUNT = 0

    def get_config_file_lines(self, test_dir, port):
        # Keep a paused node out of the cluster's fail state for the whole test: only the probe
        # may notice it, not the cluster map.
        return super().get_config_file_lines(test_dir, port) + ["cluster-node-timeout 10000"]

    def _shard_index_for_slot(self, slot: int) -> int:
        for idx, (start, end) in enumerate(self._split_range_pairs(0, 16384, self.CLUSTER_SIZE)):
            if start <= slot < end:
                return idx
        raise AssertionError(f"slot {slot} is outside every shard range")

    def _hash_tag_for_shard(self, client, shard_index: int) -> str:
        for i in range(0, 4096):
            tag = f"t{i}"
            if self._shard_index_for_slot(int(client.execute_command("CLUSTER KEYSLOT", tag))) == shard_index:
                return tag
        raise AssertionError(f"no hash tag found for shard {shard_index}")

    @pytest.fixture(autouse=True)
    def probe_setup(self, setup, setup_test):
        """Probe every 100 ms with a 300 ms timeout under a 3 s command timeout, on every
        primary, and create one `suite=probe` series per shard. Requesting `setup_test` runs
        this after the cluster is up, and `setup` (named first) keeps the framework's own setup
        ahead of `setup_test`."""
        for shard in range(self.CLUSTER_SIZE):
            primary = self.new_client_for_primary(shard)
            primary.execute_command('CONFIG', 'SET', PROBE_INTERVAL, '100ms')
            primary.execute_command('CONFIG', 'SET', PROBE_TIMEOUT, '300ms')
            primary.execute_command('CONFIG', 'SET', COMMAND_TIMEOUT, '3000ms')
            tag = self._hash_tag_for_shard(primary, shard)
            primary.execute_command('TS.CREATE', f'probe:{{{tag}}}', 'LABELS', 'suite', 'probe')
            assert primary.execute_command('TS._DEBUG', 'METRICS', 'RESET') == b'OK'
        self.coord = self.new_client_for_primary(0)
        self.peer = self.new_client_for_primary(2)
        yield

    def coord_metric(self, name):
        return debug_metrics(self.coord, 'fanout')[name]

    def pause_peer(self):
        os.kill(self.get_primary(2).pid(), signal.SIGSTOP)

    def resume_peer(self):
        os.kill(self.get_primary(2).pid(), signal.SIGCONT)

    def set_share_delay(self, ms):
        assert self.peer.execute_command('TS._DEBUG', 'FANOUT_SHARE_DELAY', ms) == b'OK'

    def share_ended(self):
        """Primary 2 got the cancel and ended its share, whichever way it ended."""
        peer_stats = debug_metrics(self.peer, 'fanout')
        return peer_stats['fanout_cancels_received_total'] == 1 and (
            peer_stats['fanout_served_ok_total']
            + peer_stats['fanout_dropped_expired_total']
            + peer_stats['fanout_abandoned_expired_total']
            + peer_stats['fanout_answers_discarded_total']) == 1

    def test_a_paused_primary_fails_the_read_quickly(self):
        cancels_before = self.coord_metric('fanout_cancels_sent_total')
        self.pause_peer()
        try:
            started = time.monotonic()
            with pytest.raises(ResponseError) as failure:
                self.coord.execute_command('TS.CARD', 'FILTER', 'suite=probe')
            elapsed = time.monotonic() - started
            message = str(failure.value)
            assert elapsed < 1.0, elapsed
            assert 'did not answer a liveness probe within 300 ms' in message, message
            assert f':{self.get_primary_port(2)} ' in message, message

            stats = debug_metrics(self.coord, 'fanout')
            assert stats['fanout_probes_sent_total'] >= 1
            assert stats['fanout_probe_failures_silent_total'] == 1
            assert stats['fanout_inflight'] == 0
            # Primary 2 is cancelled; so is primary 1 if it has not answered by the abort.
            assert stats['fanout_cancels_sent_total'] - cancels_before >= 1
        finally:
            self.resume_peer()
        wait_for_true(self.share_ended)

    def test_mdel_is_not_probed(self):
        probes_before = self.coord_metric('fanout_probes_sent_total')
        self.pause_peer()
        try:
            started = time.monotonic()
            with pytest.raises(ResponseError, match='did not reply'):
                self.coord.execute_command('TS.MDEL', 'FILTER', 'suite=probe')
            elapsed = time.monotonic() - started
            assert elapsed >= 2.9, elapsed
            assert self.coord_metric('fanout_probes_sent_total') == probes_before
        finally:
            self.resume_peer()

    def test_interval_zero_disables_probing(self):
        self.coord.execute_command('CONFIG', 'SET', PROBE_INTERVAL, '0')
        probes_before = self.coord_metric('fanout_probes_sent_total')
        self.pause_peer()
        try:
            started = time.monotonic()
            with pytest.raises(ResponseError, match='did not reply'):
                self.coord.execute_command('TS.CARD', 'FILTER', 'suite=probe')
            elapsed = time.monotonic() - started
            assert elapsed >= 2.9, elapsed
            assert self.coord_metric('fanout_probes_sent_total') == probes_before
        finally:
            self.resume_peer()

    def test_a_long_healthy_share_answering_probes_succeeds(self):
        before = debug_metrics(self.coord, 'fanout')
        self.set_share_delay(SHARE_DELAY_MS)
        try:
            assert self.coord.execute_command('TS.CARD', 'FILTER', 'suite=probe') == 3
        finally:
            self.set_share_delay(0)

        after = debug_metrics(self.coord, 'fanout')
        assert after['fanout_probe_replies_received_total'] >= 2
        for name in ('fanout_probe_failures_silent_total',
                     'fanout_probe_failures_unknown_total',
                     'fanout_probe_send_failures_total'):
            assert after[name] - before[name] == 0, name

    def test_turning_debug_mode_off_ends_the_share_delay(self):
        """Debug mode off ends the delay, not only access to the command that sets it: a 60 s
        delay left in place would otherwise hold the read past the 3 s command timeout."""
        self.set_share_delay(60000)
        try:
            self.peer.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'no')
            assert self.coord.execute_command('TS.CARD', 'FILTER', 'suite=probe') == 3
        finally:
            self.peer.execute_command('CONFIG', 'SET', 'ts.debug-mode', 'yes')
            self.set_share_delay(0)

    def test_fast_fanout_sends_no_probe(self):
        # 1000 + 300 < 3000, so probing stays on, but even a slow CI fan-out ends before the
        # first probe is due.
        self.coord.execute_command('CONFIG', 'SET', PROBE_INTERVAL, '1000ms')
        probes_before = self.coord_metric('fanout_probes_sent_total')
        assert self.coord.execute_command('TS.CARD', 'FILTER', 'suite=probe') == 3
        assert self.coord_metric('fanout_probes_sent_total') == probes_before

    def test_disabling_probing_mid_read_applies_to_the_next_read(self):
        """A request keeps the probe settings it started with: turning probing off mid-read
        leaves that read probed, and only the next one unprobed."""
        self.set_share_delay(SHARE_DELAY_MS)
        try:
            probes_before = self.coord_metric('fanout_probes_sent_total')
            result = {}

            def run_card():
                try:
                    result['reply'] = self.new_client_for_primary(0).execute_command(
                        'TS.CARD', 'FILTER', 'suite=probe')
                except Exception as e:  # reported by the assertion below
                    result['error'] = e

            reader = threading.Thread(target=run_card)
            reader.start()
            try:
                wait_for_true(
                    lambda: self.coord_metric('fanout_probes_sent_total') > probes_before)
                self.coord.execute_command('CONFIG', 'SET', PROBE_INTERVAL, '0')
                after = self.coord_metric('fanout_probes_sent_total')
                # Probing went on after the change: only the read already running can still
                # send a probe once the interval is 0.
                wait_for_true(lambda: self.coord_metric('fanout_probes_sent_total') > after)
            finally:
                reader.join()
            assert result == {'reply': 3}, result

            probes_before = self.coord_metric('fanout_probes_sent_total')
            assert self.coord.execute_command('TS.CARD', 'FILTER', 'suite=probe') == 3
            assert self.coord_metric('fanout_probes_sent_total') == probes_before
        finally:
            self.set_share_delay(0)
