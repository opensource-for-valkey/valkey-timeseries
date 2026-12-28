"""Compaction rules link their two series by key name.

A source's rule names its destination's key and the destination names its source's key. A rule
is honoured only while the destination still names the source (the back-link), so a key that
is deleted and re-created, overwritten by RENAME, or re-pointed at another source never receives
compaction output meant for another series. RENAME re-points the partners of the renamed key.
"""

import pytest
from series_payload import Payload, set_token
from valkey.exceptions import ResponseError
from valkeytestframework.conftest import resource_port_tracker

from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase

BUCKET = 1000


def _decode(value):
    return value.decode('utf-8') if isinstance(value, bytes) else value


class TestCompactionLinks(ValkeyTimeSeriesTestCaseBase):

    def create_rule(self, source, dest, aggregation='sum', bucket=BUCKET):
        self.client.execute_command('TS.CREATERULE', source, dest, 'AGGREGATION', aggregation, bucket)

    def source_key(self, key):
        return _decode(self.ts_info(key).get('sourceKey'))

    def rule_dests(self, key):
        return [rule.dest_key for rule in self.ts_info(key)['rules']]

    def add(self, key, *samples):
        for ts, value in samples:
            self.client.execute_command('TS.ADD', key, ts, value)

    def raw_rule_dests(self, key):
        """Every rule `key` holds, from `TS.INFO DEBUG`'s `rulesState`. Unlike `TS.INFO`'s `rules`,
        it lists self-rules too."""
        flat = self.client.execute_command('TS.INFO', key, 'DEBUG')
        info = {flat[i]: flat[i + 1] for i in range(0, len(flat), 2)}
        return [_decode(state[0]) for state in info[b'rulesState']]

    def dest_samples(self, key):
        return [(int(ts), float(v)) for ts, v in self.client.execute_command('TS.RANGE', key, '-', '+')]

    def test_rename_source_keeps_rule(self):
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'dst')
        self.create_rule('src', 'dst')
        self.add('src', (0, 1), (500, 2))

        self.client.rename('src', 'src:renamed')

        assert self.source_key('dst') == 'src:renamed'
        assert self.rule_dests('src:renamed') == ['dst']
        # Closing the first bucket through the renamed key still reaches the destination.
        self.add('src:renamed', (1000, 5))
        assert self.dest_samples('dst') == [(0, 3.0)]

    @pytest.mark.parametrize('via', ['direct', 'multi', 'script'])
    def test_relink_is_refused_to_clients(self, via):
        """`TS._RELINK` is the module's own: it declares only the partner, so a client could
        sever a link to a series it may not write. Refused however a client sends it, and the
        pair keeps compacting. The module's own calls are covered by the forkless-save rename
        tests."""
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'dst')
        self.create_rule('src', 'dst')
        args = ('dst', 'src', 'elsewhere')

        if via == 'direct':
            with pytest.raises(ResponseError, match='internal command'):
                self.client.execute_command('TS._RELINK', *args)
        elif via == 'multi':
            pipe = self.client.pipeline(transaction=True)
            pipe.execute_command('TS._RELINK', *args)
            with pytest.raises(ResponseError, match='internal command'):
                pipe.execute()
        else:
            with pytest.raises(ResponseError, match='internal command'):
                self.client.execute_command(
                    'EVAL', "return redis.call('TS._RELINK', KEYS[1], ARGV[1], ARGV[2])",
                    1, *args)

        assert self.source_key('dst') == 'src'
        assert self.rule_dests('src') == ['dst']
        self.add('src', (0, 1), (1000, 2))
        assert self.dest_samples('dst') == [(0, 1.0)]

    def test_rename_destination_keeps_rule(self):
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'dst')
        self.create_rule('src', 'dst')
        self.add('src', (0, 1), (500, 2))

        self.client.rename('dst', 'dst:renamed')

        assert self.rule_dests('src') == ['dst:renamed']
        assert self.source_key('dst:renamed') == 'src'
        self.add('src', (1000, 5))
        assert self.dest_samples('dst:renamed') == [(0, 3.0)]
        # LATEST finds the open bucket through the renamed destination.
        latest = self.client.execute_command('TS.GET', 'dst:renamed', 'LATEST')
        assert (int(latest[0]), float(latest[1])) == (1000, 5.0)

    def test_recreated_destination_does_not_receive_output(self):
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'dst')
        self.create_rule('src', 'dst')
        self.add('src', (0, 1))

        self.client.delete('dst')
        self.client.execute_command('TS.CREATE', 'dst')

        # The new `dst` is not a compaction destination, so the old rule is dead.
        assert self.rule_dests('src') == []
        self.add('src', (1000, 2), (2000, 3))
        assert self.dest_samples('dst') == []
        assert self.source_key('dst') is None

    def test_destination_claimed_by_another_source(self):
        """A stale rule must not feed a destination that now belongs to another source."""
        for key in ('a', 'b', 'dst'):
            self.client.execute_command('TS.CREATE', key)
        self.create_rule('a', 'dst')
        self.add('a', (0, 100))

        self.client.delete('dst')
        self.client.execute_command('TS.CREATE', 'dst')
        self.create_rule('b', 'dst')

        self.add('a', (1000, 100), (2000, 100))
        self.add('b', (0, 1), (1000, 2), (2000, 3))

        assert self.dest_samples('dst') == [(0, 1.0), (1000, 2.0)]
        assert self.source_key('dst') == 'b'
        assert self.rule_dests('a') == []
        assert self.rule_dests('b') == ['dst']

    def test_deleterule_of_stale_rule_keeps_live_link(self):
        for key in ('a', 'b', 'dst'):
            self.client.execute_command('TS.CREATE', key)
        self.create_rule('a', 'dst')

        self.client.delete('dst')
        self.client.execute_command('TS.CREATE', 'dst')
        self.create_rule('b', 'dst')

        # `a` still holds its (stale) rule for `dst`; deleting it must not unlink `b`'s rule.
        self.client.execute_command('TS.DELETERULE', 'a', 'dst')

        assert self.source_key('dst') == 'b'
        self.add('b', (0, 1), (1000, 2))
        assert self.dest_samples('dst') == [(0, 1.0)]

    def test_rename_over_destination(self):
        """RENAME onto a destination replaces it with an unrelated series."""
        for key in ('src', 'dst', 'other'):
            self.client.execute_command('TS.CREATE', key)
        self.create_rule('src', 'dst')
        self.add('other', (0, 42))

        self.client.rename('other', 'dst')

        self.add('src', (0, 1), (1000, 2))
        assert self.dest_samples('dst') == [(0, 42.0)]
        assert self.rule_dests('src') == []

    def test_rename_source_onto_its_destination(self):
        """RENAME src onto its own destination must not leave a self-rule."""
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'dst')
        self.client.execute_command('TS.CREATE', 'top')
        self.create_rule('src', 'dst')
        self.create_rule('src', 'top')
        self.add('src', (0, 1), (500, 2))

        self.client.rename('src', 'dst')

        # The rule for the overwritten `dst` is gone; the one for `top` is re-pointed.
        assert self.rule_dests('dst') == ['top']
        assert self.source_key('dst') is None
        assert self.source_key('top') == 'dst'
        self.add('dst', (1000, 5))
        assert self.dest_samples('top') == [(0, 3.0)]
        # `dst` is an ordinary series again: it can be made the destination of a rule.
        self.client.execute_command('TS.CREATE', 'other')
        self.create_rule('other', 'dst')
        assert self.source_key('dst') == 'other'

    def test_rename_onto_destination_and_back_allows_new_rule(self):
        """A self-rule left by RENAME onto a destination is hidden from TS.INFO, but it
        survives renaming back and blocks re-creating the rule it came from."""
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'dst')
        self.create_rule('src', 'dst')

        self.client.rename('src', 'dst')
        # Checked before TS.CREATERULE runs: it drops a stale rule for the same destination
        # before adding the new one, which would hide a self-rule left behind.
        assert self.raw_rule_dests('dst') == []
        self.client.execute_command('DEBUG', 'RELOAD')
        assert self.raw_rule_dests('dst') == []
        self.client.rename('dst', 'src')
        assert self.raw_rule_dests('src') == []
        self.client.execute_command('TS.CREATE', 'dst')

        self.create_rule('src', 'dst')
        assert self.rule_dests('src') == ['dst']
        self.add('src', (0, 1), (1000, 2))
        assert self.dest_samples('dst') == [(0, 1.0)]

    def test_rename_destination_onto_its_source(self):
        """RENAME dst onto its own source must not leave a self source link."""
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'dst')
        self.client.execute_command('TS.CREATE', 'top')
        self.create_rule('src', 'dst')
        self.create_rule('dst', 'top')

        self.client.rename('dst', 'src')

        assert self.source_key('src') is None
        assert self.rule_dests('src') == ['top']
        assert self.source_key('top') == 'src'
        self.client.execute_command('TS.CREATE', 'other')
        self.create_rule('other', 'src')
        assert self.source_key('src') == 'other'

    def test_links_survive_reload(self):
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'mid')
        self.client.execute_command('TS.CREATE', 'top')
        self.create_rule('src', 'mid')
        self.create_rule('mid', 'top', bucket=2 * BUCKET)
        self.add('src', (0, 1), (500, 2))

        self.client.execute_command('DEBUG', 'RELOAD')

        assert self.rule_dests('src') == ['mid']
        assert self.source_key('mid') == 'src'
        assert self.rule_dests('mid') == ['top']
        assert self.source_key('top') == 'mid'
        self.add('src', (1000, 5), (2000, 7), (3000, 1))
        assert self.dest_samples('mid') == [(0, 3.0), (1000, 5.0), (2000, 7.0)]
        assert self.dest_samples('top') == [(0, 8.0)]


    def test_restore_under_another_key_does_not_adopt_rules(self):
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'dst')
        self.create_rule('src', 'dst')
        self.add('src', (0, 1))

        self.client.restore('src:copy', 0, self.client.dump('src'))

        # The copy is stored under its own key, which `dst` does not name as its source.
        assert self.rule_dests('src:copy') == []
        self.add('src:copy', (1000, 100), (2000, 100))
        self.add('src', (500, 2), (1000, 5))
        assert self.dest_samples('dst') == [(0, 3.0)]
        assert self.source_key('dst') == 'src'

    def test_createrule_replaces_a_stale_source_link(self):
        """`dst` still carries a link to its deleted source; that must not block a new rule."""
        for key in ('src', 'dst', 'other'):
            self.client.execute_command('TS.CREATE', key)
        self.create_rule('src', 'dst')
        self.client.delete('src')

        self.create_rule('other', 'dst', aggregation='max')

        assert self.source_key('dst') == 'other'
        self.add('other', (0, 5), (1000, 7))
        assert self.dest_samples('dst') == [(0, 5.0)]

    def test_restored_copy_of_a_destination_accepts_a_rule(self):
        for key in ('src', 'dst', 'other'):
            self.client.execute_command('TS.CREATE', key)
        self.create_rule('src', 'dst')
        self.client.restore('dst:copy', 0, self.client.dump('dst'))

        # The copy's link names `src`, which feeds `dst`, not the copy.
        self.create_rule('other', 'dst:copy', aggregation='max')

        assert self.source_key('dst:copy') == 'other'
        assert self.source_key('dst') == 'src'
        self.add('src', (0, 1), (1000, 2))
        self.add('other', (0, 10), (1000, 20))
        assert self.dest_samples('dst') == [(0, 1.0)]
        assert self.dest_samples('dst:copy') == [(0, 10.0)]

    def test_createrule_rejects_a_destination_with_a_live_source(self):
        for key in ('src', 'dst', 'other'):
            self.client.execute_command('TS.CREATE', key)
        self.create_rule('src', 'dst')
        try:
            self.create_rule('other', 'dst')
            assert False, 'expected the second source to be refused'
        except ResponseError as e:
            assert 'already has a src rule' in str(e)
        assert self.source_key('dst') == 'src'

    def test_stale_rule_does_not_close_a_cycle(self):
        """`a`'s rule for a deleted-and-recreated `b` is dead, so `b -> a` is not a cycle."""
        self.client.execute_command('TS.CREATE', 'a')
        self.client.execute_command('TS.CREATE', 'b')
        self.create_rule('a', 'b')

        self.client.delete('b')
        self.client.execute_command('TS.CREATE', 'b')
        # No write to `a` in between: its stale rule has not been pruned yet.
        self.create_rule('b', 'a')

        assert self.source_key('a') == 'b'
        assert self.rule_dests('b') == ['a']
        self.add('b', (0, 1), (500, 2), (1000, 5))
        assert self.dest_samples('a') == [(0, 3.0)]
        # A direct write to `a` must not feed its dead rule's old destination.
        self.add('a', (2000, 7), (3000, 9))
        assert self.dest_samples('b') == [(0, 1.0), (500, 2.0), (1000, 5.0)]

    def test_stale_rule_mid_chain_does_not_close_a_cycle(self):
        for key in ('a', 'b', 'c'):
            self.client.execute_command('TS.CREATE', key)
        self.create_rule('a', 'b')
        self.create_rule('b', 'c')

        self.client.delete('b')
        self.client.execute_command('TS.CREATE', 'b')
        self.create_rule('b', 'c')

        # The new `b` feeds `c`, but `a -> b` is dead, so `a` no longer reaches `c`.
        self.create_rule('c', 'a')
        assert self.source_key('a') == 'c'
        assert self.source_key('c') == 'b'

    def test_restored_destination_still_closes_a_cycle(self):
        """A destination restored under its own key names its source again, reviving the rule."""
        self.client.execute_command('TS.CREATE', 'a')
        self.client.execute_command('TS.CREATE', 'b')
        self.create_rule('a', 'b')
        dump = self.client.dump('b')

        self.client.delete('b')
        self.client.restore('b', 0, dump)

        try:
            self.create_rule('b', 'a')
            assert False, 'expected the cycle to be refused'
        except ResponseError as e:
            assert 'circular dependency' in str(e)
        assert self.source_key('a') is None

    def test_createrule_replaces_a_stale_rule_for_the_same_destination(self):
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'dst')
        self.create_rule('src', 'dst', aggregation='sum')

        self.client.delete('dst')
        self.client.execute_command('TS.CREATE', 'dst')
        # No write to `src` in between: its stale `sum` rule for `dst` is still stored.
        self.create_rule('src', 'dst', aggregation='max')

        assert self.rule_dests('src') == ['dst']
        assert self.source_key('dst') == 'src'
        # The new `max` rule feeds `dst`, not the stale `sum` one.
        self.add('src', (0, 1), (500, 5), (1000, 0))
        assert self.dest_samples('dst') == [(0, 5.0)]

    def test_createrule_still_rejects_a_live_duplicate(self):
        self.client.execute_command('TS.CREATE', 'src')
        self.client.execute_command('TS.CREATE', 'dst')
        self.create_rule('src', 'dst')
        try:
            self.create_rule('src', 'dst', aggregation='max')
            assert False, 'expected the duplicate rule to be refused'
        except ResponseError as e:
            assert 'already has a src rule' in str(e)
        assert self.rule_dests('src') == ['dst']

    def test_in_bucket_writes_leave_a_stale_destination_alone(self):
        """Appends that stay in a rule's open bucket update it without opening the destination,
        so a destination deleted, or re-created for another source, meanwhile is found stale only
        at the next bucket close. Nothing is written to it or re-created before or then, and the
        close drops the rule."""
        for key in ('a', 'b', 'gone', 'claimed'):
            self.client.execute_command('TS.CREATE', key)
        self.create_rule('a', 'gone')
        self.create_rule('a', 'claimed')
        self.add('a', (0, 1))

        self.client.delete('gone')
        self.client.delete('claimed')
        self.client.execute_command('TS.CREATE', 'claimed')
        self.create_rule('b', 'claimed')

        self.add('a', (300, 2), (600, 3))     # inside bucket 0
        self.client.execute_command('TS.MADD', 'a', 700, 4, 'a', 800, 5)
        assert self.client.exists('gone') == 0
        assert self.dest_samples('claimed') == []
        assert self.rule_dests('a') == []
        assert sorted(self.raw_rule_dests('a')) == ['claimed', 'gone']   # not opened yet

        self.add('a', (1000, 6))              # closes bucket 0
        assert self.client.exists('gone') == 0
        assert self.dest_samples('claimed') == []
        assert self.raw_rule_dests('a') == []
        assert self.source_key('claimed') == 'b'

    @pytest.mark.parametrize('live_first', [True, False])
    @pytest.mark.parametrize('delete_first', [True, False])
    def test_rename_onto_a_key_the_source_has_a_dead_rule_for(self, live_first, delete_first):
        """`src` feeds `a` and `b`, and `a` is renamed to `b`. The rule for the old `b` is dropped:
        both rules would otherwise name `b`, and the dead one would write its counts there."""
        for key in ('src', 'a', 'b'):
            self.client.execute_command('TS.CREATE', key)
        rules = [('a', 'sum', 10 * BUCKET), ('b', 'count', BUCKET)]
        for dest, aggregation, bucket in rules if live_first else reversed(rules):
            self.create_rule('src', dest, aggregation, bucket)
        self.add('src', (0, 5), (100, 5))

        if delete_first:
            self.client.delete('b')
        self.client.rename('a', 'b')

        assert self.raw_rule_dests('src') == ['b']
        assert self.source_key('b') == 'src'
        self.add('src', (BUCKET, 5))          # would close the count bucket only
        assert self.dest_samples('b') == []
        self.add('src', (10 * BUCKET, 5))     # closes the sum bucket
        assert self.dest_samples('b') == [(0, 15.0)]
        assert self.raw_rule_dests('src') == ['b']

    @pytest.mark.parametrize('first', ['sum', 'count'])
    def test_restored_duplicate_rules_write_only_the_first(self, first):
        """No command leaves two rules for one destination, but a restored payload can hold them.
        The first wins even while an append stays in its open bucket and closes the other's."""
        self.client.config_set('rdbcompression', 'no')
        for key in ('src', 'd1', 'd2'):
            self.client.execute_command('TS.CREATE', key)
        buckets = {'sum': 10 * BUCKET, 'count': BUCKET}
        second = 'count' if first == 'sum' else 'sum'
        self.create_rule('src', 'd1', first, buckets[first])
        self.create_rule('src', 'd2', second, buckets[second])
        self.add('src', (0, 5), (100, 5))

        payload = Payload(self.client.dump('src'))
        [link] = [i for i, (_, value) in enumerate(payload.tokens) if value == b'd2']
        self.client.restore('src', 0, set_token(payload, {link: b'd1'}), replace=True)
        assert self.raw_rule_dests('src') == ['d1', 'd1']

        self.add('src', (BUCKET, 5))
        assert self.dest_samples('d1') == ([] if first == 'sum' else [(0, 2.0)])
        self.add('src', (10 * BUCKET, 5))
        assert self.dest_samples('d1') == \
            ([(0, 15.0)] if first == 'sum' else [(0, 2.0), (BUCKET, 1.0)])
        assert self.raw_rule_dests('src') == ['d1']
