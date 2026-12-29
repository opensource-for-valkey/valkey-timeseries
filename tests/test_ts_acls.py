import os
from typing import List

import pytest
import time

from valkey import ResponseError, Valkey

from common import VALKEY_SERVER_PATH, parse_labelstats_totals
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase
from valkeytestframework.conftest import resource_port_tracker


class TestTimeSeriesACL(ValkeyTimeSeriesTestCaseBase):
    """Integration tests for TimeSeries ACL validation"""

    def _verify_user_permissions(
            self, client: Valkey, cmd: List[str], should_access: bool
    ):
        try:
            client.execute_command(*cmd)
        except ResponseError as e:
            if should_access:
                # Make sure the error is not related to permission issues
                assert "has no permissions to run" not in str(e)
        except Exception as e:
            # Any other error is acceptable. This is done to avoid errors
            # Of missing index
            assert True

    def create_test_user(self, username: str, password: str, acl_rules: list) -> None:
        """Create a test user with specific ACL permissions"""

        acl_command = ['ACL', 'SETUSER', username, 'ON', f'>{password}'] + acl_rules
        self.client.execute_command(*acl_command)

    def get_user_client(self, username: str, password: str):
        """Get a client authenticated as a specific user"""
        client = self.server.get_new_client()
        client.execute_command('AUTH', username, password)
        return client

    def test_ts_add_acl_permissions(self):
        """Test TS.ADD command with various ACL permissions"""
        # User with full TS permissions
        self.create_test_user('ts_full', 'password123', [
            '+@all', '+@timeseries', '+@keyspace', '~*'
        ])

        # User with only TS.ADD permission
        self.create_test_user('ts_add_only', 'password123', ['+@write', '+@timeseries', '+TS.ADD', '~*'])

        # User with no TS permissions
        self.create_test_user('no_ts', 'password123', [
            '+@read', '-@timeseries'
        ])

        # Test full permissions user
        ts_full_client = self.get_user_client('ts_full', 'password123')

        result = ts_full_client.execute_command('TS.ADD', 'ts:acl:full', '*', 100.5)
        assert result is not None

        # Test add-only user
        ts_add_client = self.get_user_client('ts_add_only', 'password123')
        result = ts_add_client.execute_command('TS.ADD', 'ts:acl:add_only', '*', 200.5)
        assert result is not None

        # Test user without TS permissions
        no_ts_client = self.get_user_client('no_ts', 'password123')

        with pytest.raises(Exception, match="no permissions to run the 'ts.add' command"):
            no_ts_client.execute_command('TS.ADD', 'ts:acl:denied', '*', 300.5)

    def test_ts_range_acl_permissions(self):
        """Test TS.RANGE command with various ACL permissions"""
        # Setup test data as admin
        self.client.execute_command('TS.CREATE', 'ts:acl:range_test')
        timestamp = int(time.time() * 1000)
        self.client.execute_command('TS.ADD', 'ts:acl:range_test', timestamp, 42.0)

        # User with read permissions
        self.create_test_user('ts_range_reader', 'password123', [
            '+@all', '+@read', '+ts.range', '~*', '&*'
        ])

        # User without read permissions
        self.create_test_user('range_no_read_user', 'password123', [
            '+@timeseries', '-@read', '+ts.range', '~non_existent', '&*'
        ])

        # Test reader can access TS.RANGE
        reader_client = self.get_user_client('ts_range_reader', 'password123')

        result = reader_client.execute_command('TS.RANGE', 'ts:acl:range_test', '-', '+')
        assert len(result) > 0

        # Test user without read permissions
        no_read_client = self.get_user_client('range_no_read_user', 'password123')

        with pytest.raises(Exception, match="No permissions to access a key"):
            no_read_client.execute_command('TS.RANGE', 'ts:acl:range_test', '-', '+')

    def test_key_spec_commands_are_denied_by_the_server(self):
        """The single-key read commands rely on the server's key-spec ACL check.

        TS.GET, TS.RANGE, TS.REVRANGE and TS.INFO declare a key spec, so the server
        refuses a denied key before the handler runs and the module skips its own
        per-request ACL resolve. This
        pins the server-side denial for every one of them, and that a command whose
        keys are only known at runtime (TS.MRANGE) still fails closed in the module.
        """
        self.client.execute_command('TS.CREATE', 'ts:acl:denied', 'LABELS', 'acl', 'ks')
        self.client.execute_command('TS.CREATE', 'ts:acl:allowed', 'LABELS', 'acl', 'ks')
        for key in ('ts:acl:denied', 'ts:acl:allowed'):
            self.client.execute_command('TS.ADD', key, 1000, 1.0)
        self.create_test_user('keyspec_user', 'password123', [
            '+@all', '~ts:acl:allowed', '&*'
        ])
        client = self.get_user_client('keyspec_user', 'password123')

        single_key = [
            ['TS.GET', '{}'],
            ['TS.GET', '{}', 'LATEST'],
            ['TS.RANGE', '{}', '-', '+'],
            ['TS.REVRANGE', '{}', '-', '+'],
            ['TS.INFO', '{}'],
        ]
        for template in single_key:
            allowed = [a.format('ts:acl:allowed') for a in template]
            assert client.execute_command(*allowed) is not None, allowed
            denied = [a.format('ts:acl:denied') for a in template]
            with pytest.raises(ResponseError, match="No permissions to access a key"):
                client.execute_command(*denied)

        # Runtime-key commands cannot lean on a key spec: the module's own check
        # stays, with its own error text.
        with pytest.raises(ResponseError, match="doesn't have read permission"):
            client.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'acl=ks')

    def test_ts_nrange_acl_permissions(self):
        """TS.NRANGE fails closed when the user cannot read *every* key it names."""
        # Two series under different prefixes, so a key pattern can cover one but not the other.
        for key in ('ts:acl:nrange:allowed', 'ts:acl:other:denied'):
            self.client.execute_command('TS.CREATE', key)
            self.client.execute_command('TS.ADD', key, 1000, 1.0)

        self.create_test_user('nrange_partial', 'password123', [
            '+@read', '+@timeseries', '~ts:acl:nrange:*', '&*'
        ])
        partial_client = self.get_user_client('nrange_partial', 'password123')

        # The permitted key on its own is fine.
        result = partial_client.execute_command('TS.NRANGE', 1, 'ts:acl:nrange:allowed', '-', '+')
        assert len(result) == 1

        # Adding a key the user cannot read fails the whole query, in either position and in
        # either direction.
        for command in ('TS.NRANGE', 'TS.NREVRANGE'):
            for argv in (
                    (2, 'ts:acl:nrange:allowed', 'ts:acl:other:denied', '-', '+'),
                    (2, 'ts:acl:other:denied', 'ts:acl:nrange:allowed', '-', '+'),
            ):
                with pytest.raises(ResponseError) as exc_info:
                    partial_client.execute_command(command, *argv)
                assert 'NOPERM' in str(exc_info.value) or 'permission' in str(exc_info.value).lower()

    def test_compaction_rule_acl_permissions(self):
        """Test compaction rule operations with ACL permissions"""
        # Setup source and destination series as admin
        self.client.execute_command('TS.CREATE', 'ts:acl:source')
        self.client.execute_command('TS.CREATE', 'ts:acl:dest')
        self.client.execute_command('TS.CREATE', 'ts:acl:dest2')
        timestamp = int(time.time() * 1000)
        self.client.execute_command('TS.ADD', 'ts:acl:source', timestamp, 100.0)

        # User with compaction permissions
        self.create_test_user('ts_compaction', 'password123', [
            '+@all', '+@timeseries', '+ts.createrule', '+ts.deleterule', '~ts:acl:*'
        ])

        # User without compaction permissions
        self.create_test_user('no_compaction', 'password123', [
            '+@read', '+ts.createrule', '-ts.deleterule'
        ])

        # Test user with compaction permissions
        compaction_client = self.get_user_client('ts_compaction', 'password123')
        result = compaction_client.execute_command(
            'TS.CREATERULE', 'ts:acl:source', 'ts:acl:dest',
            'AGGREGATION', 'avg', 60000
        )
        assert result == 'OK' or result == b'OK'

        # Test user without compaction permissions
        no_compaction_client = self.get_user_client('no_compaction', 'password123')
        with pytest.raises(Exception, match="No permissions to access a key"):
            no_compaction_client.execute_command(
                'TS.CREATERULE', 'ts:acl:source', 'ts:acl:dest2',
                'AGGREGATION', 'sum', 60000
            )

    def test_key_pattern_acl_restrictions(self):
        """Test ACL restrictions based on key patterns"""
        # User restricted to specific key patterns
        self.create_test_user('pattern_user', 'password123', [
            '+@all', '~ts:allowed:*', '+ts.add'
        ])

        pattern_client = self.get_user_client('pattern_user', 'password123')

        # Should succeed for an allowed pattern
        result = pattern_client.execute_command('TS.ADD', 'ts:allowed:metric1', '*', 100.0)
        assert result is not None

        # Should fail for a disallowed pattern
        with pytest.raises(Exception, match="No permissions to access a key"):
            pattern_client.execute_command('TS.ADD', 'ts:forbidden:metric1', '*', 100.0)

    def test_ts_add_key_refusals_come_from_the_server(self):
        """TS.ADD leaves its key check to the server, which checks the key its key spec
        declares before the handler runs. Pin every way a client reaches the handler: a
        refusal that went missing here would mean the key spec no longer covers the key."""
        self.client.execute_command('TS.CREATE', 'ts:forbidden:existing')
        self.client.execute_command('TS.CREATE', 'ts:readonly:existing')
        self.create_test_user('add_pattern_user', 'password123', [
            '+@all', '~ts:allowed:*', '%R~ts:readonly:*'
        ])
        client = self.get_user_client('add_pattern_user', 'password123')

        assert client.execute_command('TS.ADD', 'ts:allowed:m', 1000, 1.0) == 1000

        denied = "No permissions to access a key"
        # An existing series (no auto-create) and a missing one, outside the user's patterns.
        for key in ('ts:forbidden:existing', 'ts:forbidden:missing'):
            with pytest.raises(ResponseError, match=denied):
                client.execute_command('TS.ADD', key, 1000, 1.0)
        # A read-only grant does not cover a write.
        for key in ('ts:readonly:existing', 'ts:readonly:missing'):
            with pytest.raises(ResponseError, match=denied):
                client.execute_command('TS.ADD', key, 1000, 1.0)

        # Queued in a transaction: refused when queued, and the transaction is discarded.
        client.execute_command('MULTI')
        with pytest.raises(ResponseError, match=denied):
            client.execute_command('TS.ADD', 'ts:forbidden:existing', 2000, 1.0)
        with pytest.raises(ResponseError, match="Transaction discarded"):
            client.execute_command('EXEC')

        # Called from a script, with the key declared and not.
        with pytest.raises(ResponseError, match=denied):
            client.execute_command(
                'EVAL', "return redis.call('TS.ADD', KEYS[1], 3000, 1)", 1, 'ts:forbidden:existing')
        with pytest.raises(ResponseError, match=denied):
            client.execute_command(
                'EVAL', "return redis.call('TS.ADD', 'ts:forbidden:existing', 3000, 1)", 0)

        # Nothing was written or created by any of the refused calls.
        assert self.client.execute_command('TS.RANGE', 'ts:forbidden:existing', '-', '+') == []
        assert self.client.execute_command('TS.RANGE', 'ts:readonly:existing', '-', '+') == []
        assert self.client.execute_command(
            'EXISTS', 'ts:forbidden:missing', 'ts:readonly:missing') == 0

        # The key the server checks is the one the handler writes, as a write.
        # One command name, so the client hands back the reply as it came.
        keys = self.client.execute_command('COMMAND GETKEYSANDFLAGS', 'TS.ADD', 'k', 1, 1)
        assert len(keys) == 1
        assert keys[0][0] == b'k'
        assert {bytes(flag).lower() for flag in keys[0][1]} == {b'rw', b'update'}

    def test_ts_madd_key_refusals_come_from_the_server(self):
        """TS.MADD leaves its key checks to the server too: its key spec names every key in the
        command (every third argument), and one key the caller may not write refuses the whole
        command before the handler runs, so no item of it is stored."""
        for key in ('ts:allowed:a', 'ts:allowed:b', 'ts:forbidden:c', 'ts:readonly:d'):
            self.client.execute_command('TS.CREATE', key)
        self.create_test_user('madd_pattern_user', 'password123', [
            '+@all', '~ts:allowed:*', '%R~ts:readonly:*'
        ])
        client = self.get_user_client('madd_pattern_user', 'password123')

        assert client.execute_command(
            'TS.MADD', 'ts:allowed:a', 1000, 1.0, 'ts:allowed:b', 1000, 1.0) == [1000, 1000]

        denied = "No permissions to access a key"
        # The refused key last, in the middle and first; then a key granted for reads only.
        for args in (
            ('ts:allowed:a', 2000, 1.0, 'ts:allowed:b', 2000, 1.0, 'ts:forbidden:c', 2000, 1.0),
            ('ts:allowed:a', 2000, 1.0, 'ts:forbidden:c', 2000, 1.0, 'ts:allowed:b', 2000, 1.0),
            ('ts:forbidden:c', 2000, 1.0, 'ts:allowed:a', 2000, 1.0),
            ('ts:allowed:a', 2000, 1.0, 'ts:readonly:d', 2000, 1.0),
            # A key that does not exist is refused the same way, not reported per item.
            ('ts:allowed:a', 2000, 1.0, 'ts:forbidden:missing', 2000, 1.0),
        ):
            with pytest.raises(ResponseError, match=denied):
                client.execute_command('TS.MADD', *args)

        # Queued in a transaction: refused when queued, and the transaction is discarded.
        client.execute_command('MULTI')
        with pytest.raises(ResponseError, match=denied):
            client.execute_command('TS.MADD', 'ts:allowed:a', 3000, 1.0, 'ts:forbidden:c', 3000, 1.0)
        with pytest.raises(ResponseError, match="Transaction discarded"):
            client.execute_command('EXEC')

        # Called from a script, with the keys declared and not.
        script = "return redis.call('TS.MADD', '%s', 4000, 1, '%s', 4000, 1)"
        with pytest.raises(ResponseError, match=denied):
            client.execute_command(
                'EVAL', "return redis.call('TS.MADD', KEYS[1], 4000, 1, KEYS[2], 4000, 1)",
                2, 'ts:allowed:a', 'ts:forbidden:c')
        with pytest.raises(ResponseError, match=denied):
            client.execute_command('EVAL', script % ('ts:allowed:a', 'ts:forbidden:c'), 0)

        # Only the first, fully permitted command stored anything.
        for key in ('ts:allowed:a', 'ts:allowed:b'):
            assert self.client.execute_command('TS.RANGE', key, '-', '+') == [[1000, b'1']]
        for key in ('ts:forbidden:c', 'ts:readonly:d'):
            assert self.client.execute_command('TS.RANGE', key, '-', '+') == []
        assert self.client.execute_command('EXISTS', 'ts:forbidden:missing') == 0

        # The keys the server checks are the ones the handler writes, each as a write.
        keys = self.client.execute_command(
            'COMMAND GETKEYSANDFLAGS', 'TS.MADD', 'a', 1, 1, 'b', 1, 1, 'c', 1, 1)
        assert [entry[0] for entry in keys] == [b'a', b'b', b'c']
        for entry in keys:
            assert {bytes(flag).lower() for flag in entry[1]} == {b'rw', b'update'}

    # Every command whose key spec names its keys and that leaves the key check to the server:
    # the access it needs and its argument list, with `@` for the key under test. A command that
    # takes two keys appears once per position, its other key one the user may use. TS.ADD and
    # TS.MADD have tests of their own above.
    KEY_SPEC_COMMANDS = [
        ('write', ['TS.CREATE', '@:created']),
        ('write', ['TS.ALTER', '@:a', 'RETENTION', 0]),
        ('write', ['TS.ADDBULK', '@:a', '{"timestamps":[5000],"values":[5]}']),
        ('write', ['TS.ADDBULK', '@:bulk', '{"timestamps":[5000],"values":[5]}']),
        ('write', ['TS.DEL', '@:a', 5000, 5000]),
        ('read+write', ['TS.CREATERULE', 'rw:a', '@:b', 'AGGREGATION', 'avg', 1000]),
        ('read+write', ['TS.CREATERULE', '@:a', 'rw:b', 'AGGREGATION', 'avg', 1000]),
        ('write', ['TS.DELETERULE', 'w:a', '@:b']),
        ('write', ['TS.DELETERULE', '@:a', 'w:b']),
        ('read+write', ['TS.INCRBY', '@:a', 1]),
        ('read+write', ['TS.INCRBY', '@:incr', 1]),
        ('read+write', ['TS.DECRBY', '@:a', 1]),
        ('read+write', ['TS.DECRBY', '@:decr', 1]),
        ('read', ['TS.READ', '@:a', '-']),
        ('read', ['TS.OUTLIERS', '@:a', '-', '+']),
        ('read', ['TS.JOIN', 'r:a', '@:b', '-', '+']),
        ('read', ['TS.JOIN', '@:a', 'r:b', '-', '+']),
        ('read', ['TS.NRANGE', 2, 'r:a', '@:b', '-', '+']),
        ('read', ['TS.NRANGE', 2, '@:a', 'r:b', '-', '+']),
        ('read', ['TS.NREVRANGE', 2, 'r:a', '@:b', '-', '+']),
        ('read', ['TS.NREVRANGE', 2, '@:a', 'r:b', '-', '+']),
    ]

    def _key_spec_user(self):
        """A client allowed to read `r:*`, write `w:*` and do both to `rw:*`, with two series
        under each of those prefixes and under `none:*`, which it may not touch."""
        for prefix in ('r', 'w', 'rw', 'none'):
            for key in (f'{prefix}:a', f'{prefix}:b'):
                # Enough samples for TS.OUTLIERS to run.
                for ts in range(1000, 2000, 100):
                    self.client.execute_command('TS.ADD', key, ts, 1.0)
        self.create_test_user('keyspec_split_user', 'password123', [
            '+@all', '%R~r:*', '%W~w:*', '~rw:*'
        ])
        return self.get_user_client('keyspec_split_user', 'password123')

    def _keyspace(self):
        return {
            key: (self.client.execute_command('TS.RANGE', key, '-', '+'),
                  self.client.execute_command('TS.INFO', key))
            for key in sorted(self.client.keys('*'))
        }

    def test_key_refusals_come_from_the_server(self):
        """The handlers do not check the keys their key specs name, so a key the caller may not
        use must be refused by the server, with its own error, and leave nothing changed."""
        client = self._key_spec_user()
        before = self._keyspace()

        refused = {
            'read': ('w', 'none'),
            'write': ('r', 'none'),
            'read+write': ('r', 'w', 'none'),
        }
        for access, template in self.KEY_SPEC_COMMANDS:
            for prefix in refused[access]:
                argv = [str(arg).replace('@', prefix) for arg in template]
                with pytest.raises(ResponseError) as exc_info:
                    client.execute_command(*argv)
                assert "No permissions to access a key" in str(exc_info.value), argv

        assert self._keyspace() == before

    def test_key_spec_commands_need_no_more_than_they_declare(self):
        """The same commands run for a caller with exactly the access they need."""
        client = self._key_spec_user()
        granted = {'r': ('read',), 'w': ('write',), 'rw': ('read', 'write', 'read+write')}
        for prefix, accesses in granted.items():
            for access, template in self.KEY_SPEC_COMMANDS:
                if access not in accesses:
                    continue
                argv = [str(arg).replace('@', prefix) for arg in template]
                # A rule to delete, and none left over: a pair of keys can hold only one.
                if argv[0] == 'TS.DELETERULE':
                    self.client.execute_command('TS.CREATERULE', *argv[1:], 'AGGREGATION', 'avg', 1000)
                client.execute_command(*argv)
                if argv[0] == 'TS.CREATERULE':
                    self.client.execute_command('TS.DELETERULE', *argv[1:3])

    def test_key_refusals_hold_in_transactions_and_scripts(self):
        """The other ways a client reaches these handlers are checked by the server as well."""
        client = self._key_spec_user()
        before = self._keyspace()
        denied = "No permissions to access a key"
        for _, template in self.KEY_SPEC_COMMANDS:
            argv = [str(arg).replace('@', 'none') for arg in template]
            client.execute_command('MULTI')
            with pytest.raises(ResponseError, match=denied):
                client.execute_command(*argv)
            with pytest.raises(ResponseError, match="Transaction discarded"):
                client.execute_command('EXEC')
            with pytest.raises(ResponseError, match=denied):
                client.execute_command('EVAL', 'return redis.call(unpack(ARGV))', 0, *argv)
        assert self._keyspace() == before

    @pytest.mark.parametrize('command', ['TS.NRANGE', 'TS.NREVRANGE'])
    @pytest.mark.parametrize('numkeys', ['02', '+2', ' 2', '2 ', '2.0', '0x2', '-2', '0', '99', 'x'])
    def test_nrange_refuses_a_numkeys_the_server_cannot_resolve(self, command, numkeys):
        """With a numkeys it cannot read, the server finds no keys to check and dispatches the
        command. The handler must refuse the same spellings, or it would read unchecked keys."""
        client = self._key_spec_user()
        with pytest.raises(ResponseError, match="numkeys|wrong number of arguments"):
            client.execute_command(command, numkeys, 'r:a', 'none:b', '-', '+')

    @pytest.mark.parametrize('command', ['TS.INCRBY', 'TS.DECRBY'])
    def test_incrby_key_spec_declares_read_and_write(self, command):
        """The new value is computed from the stored one, so the spec declares both."""
        keys = self.client.execute_command('COMMAND GETKEYSANDFLAGS', command, 'k', 1)
        assert [entry[0] for entry in keys] == [b'k']
        assert {bytes(flag).lower() for flag in keys[0][1]} == {b'rw', b'access', b'update'}

    def test_createrule_key_spec_declares_read_and_write(self):
        """A rule reads its source on the caller's behalf, so the spec declares both."""
        keys = self.client.execute_command(
            'COMMAND GETKEYSANDFLAGS', 'TS.CREATERULE', 'src', 'dst', 'AGGREGATION', 'avg', 1000)
        assert [entry[0] for entry in keys] == [b'src', b'dst']
        for _, flags in keys:
            assert {bytes(flag).lower() for flag in flags} == {b'rw', b'access', b'update'}

    def test_createrule_needs_read_access_to_the_source(self):
        """A rule copies its source's data into the destination, so a caller who may write the
        source but not read it must not be able to create one."""
        self.client.execute_command('TS.CREATE', 'writeonly:src')
        self.client.execute_command('TS.CREATE', 'own:dst')
        self.create_test_user('rule_user', 'password123', ['+@all', '%W~writeonly:*', '~own:*'])
        client = self.get_user_client('rule_user', 'password123')

        with pytest.raises(ResponseError, match="No permissions to access a key"):
            client.execute_command(
                'TS.CREATERULE', 'writeonly:src', 'own:dst', 'AGGREGATION', 'sum', 1000)

        self.client.execute_command('TS.ADD', 'writeonly:src', 1000, 42)
        self.client.execute_command('TS.ADD', 'writeonly:src', 2000, 1)
        assert client.execute_command('TS.RANGE', 'own:dst', '-', '+') == []

    def test_acl_with_compaction_workflow(self):
        """Test ACL permissions in a complete compaction workflow"""

        # Setup users with specific roles
        self.create_test_user('data_producer', 'password123', [
            '+ts.add', '+ts.create', '~ts:acl:workflow*'
        ])

        self.create_test_user('rule_manager', 'password123', [
            '+ts.createrule', '+ts.deleterule', '+@read', '+@write', '+@timeseries', '~*'
        ])

        self.create_test_user('data_consumer', 'password123', [
            '+@read', '+ts.range', '~ts:acl:workflow*'
        ])

        # Producer creates series and adds data
        producer = self.get_user_client('data_producer', 'password123')
        producer.execute_command('TS.CREATE', 'ts:acl:workflow:source')
        producer.execute_command('TS.CREATE', 'ts:acl:workflow:dest')
        producer.execute_command('TS.CREATE', 'ts:acl:workflow:dest2')

        timestamp = int(time.time() * 1000)
        for i in range(5):
            producer.execute_command('TS.ADD', 'ts:acl:workflow:source', timestamp + i * 1000, i * 10.0)

        # Manager sets up compaction rule
        manager = self.get_user_client('rule_manager', 'password123')
        manager.execute_command(
            'TS.CREATERULE', 'ts:acl:workflow:source', 'ts:acl:workflow:dest',
            'AGGREGATION', 'avg', 5000
        )

        # Consumer reads aggregated data
        consumer = self.get_user_client('data_consumer', 'password123')
        result = consumer.execute_command('TS.RANGE', 'ts:acl:workflow:dest', '-', '+')

        # Verify the workflow succeeded (the result may be empty if the aggregation window not complete)
        assert isinstance(result, list)

        # Verify role separation - producer can't create rules
        producer = self.get_user_client('data_producer', 'password123')
        with pytest.raises(Exception, match="User data_producer has no permissions to run the 'ts.createrule' command"):
            producer.execute_command(
                'TS.CREATERULE', 'ts:acl:workflow:source', 'ts:acl:workflow:dest2',
                'AGGREGATION', 'sum', 5000
            )

        # Consumer can't delete rules
        consumer = self.get_user_client('data_consumer', 'password123')
        with pytest.raises(Exception, match="User data_consumer has no permissions to run the 'ts.deleterule' command"):
            consumer.execute_command('TS.DELETERULE', 'ts:acl:workflow:source', 'ts:acl:workflow:dest')

    def test_acl_command_category_restrictions(self):
        """Test ACL restrictions using command categories"""
        # Set up test data as admin first
        self.client.execute_command('TS.CREATE', 'ts:acl:categories')
        self.client.execute_command('TS.ADD', 'ts:acl:categories', '1000', 42.0)

        # User with only read category
        self.create_test_user('read_only', 'password123', [
            '+@read', '-@write', '+ts.range', '~*'
        ])

        self.create_test_user('ts_safe', 'password123', [
            '+@timeseries', '+ts.add', '+ts.range', '+@read', '~ts:acl:categories'
        ])

        # Read-only user can read but not write
        read_only_client = self.get_user_client('read_only', 'password123')
        result = read_only_client.execute_command('TS.RANGE', 'ts:acl:categories', '-', '+')
        assert len(result) > 0

        with pytest.raises(Exception, match="User read_only has no permissions to run the 'ts.add' command"):
            read_only_client.execute_command('TS.ADD', 'ts:acl:categories', '2000', 100.0)

        # TS safe user can use timeseries commands
        ts_safe_client = self.get_user_client('ts_safe', 'password123')
        result = ts_safe_client.execute_command('TS.ADD', 'ts:acl:categories', '3000', 200.0)
        assert result is not None

    def test_acl_with_multiple_series(self):
        """Test ACL validation with multiple timeseries operations"""
        # Create a user with limited permissions
        self.create_test_user('multi_user', 'password123', [
            '+ts.add', '+ts.range', '+ts.create', '+@timeseries', '~ts:acl:multi*'
        ])

        multi_client = self.get_user_client('multi_user', 'password123')

        # Create multiple series
        series_names = ['ts:acl:multi1', 'ts:acl:multi2', 'ts:acl:multi3']

        for series_name in series_names:
            multi_client.execute_command('TS.CREATE', series_name)

        # Add data to each series
        base_timestamp = int(time.time() * 1000)
        for i, series_name in enumerate(series_names):
            for j in range(10):
                timestamp = base_timestamp + j * 1000
                value = float(i * 10 + j)
                result = multi_client.execute_command('TS.ADD', series_name, timestamp, value)
                assert result is not None

        # Verify data can be read back
        for series_name in series_names:
            result = multi_client.execute_command('TS.RANGE', series_name, '-', '+')
            assert len(result) == 10

    def test_acl_info_command_permissions(self):
        """Test TS.INFO command with ACL permissions"""
        # Setup test data as admin
        self.client.execute_command('TS.CREATE', 'ts:acl:info_test',
                                    'RETENTION', 10000,
                                    'LABELS', 'sensor', 'temperature')
        self.client.execute_command('TS.ADD', 'ts:acl:info_test', '*', 25.5)

        # User with info permissions
        self.create_test_user('info_user', 'password123', ['+@read', '+@timeseries', '+ts.info', '~*'])

        # User without info permissions
        self.create_test_user('no_info', 'password123', ['-ts.info', '+@timeseries'])

        info_client = self.get_user_client('info_user', 'password123')

        # User with info permissions can access TS.INFO
        result = info_client.execute_command('TS.INFO', 'ts:acl:info_test')
        assert isinstance(result, list)
        assert len(result) > 0

        # User without key access gets denied. TS.INFO declares a key spec (key at
        # position 1), so the denial is enforced by the server's core ACL layer -- the same
        # "No permissions to access a key" path as the other keyed read commands above --
        # rather than by the module's own permission check.
        no_info_client = self.get_user_client('no_info', 'password123')
        with pytest.raises(Exception, match="No permissions to access a key"):
            no_info_client.execute_command('TS.INFO', 'ts:acl:info_test')

    def test_acl_queryindex_permissions(self):
        """Test TS.QUERYINDEX command with ACL permissions"""
        # Set up test data with labels
        self.client.execute_command('TS.CREATE', 'ts:acl:sensor1',
                                    'LABELS', 'type', 'temperature', 'location', 'room1')
        self.client.execute_command('TS.CREATE', 'ts:acl:sensor2',
                                    'LABELS', 'type', 'humidity', 'location', 'room1')

        # User with query permissions
        self.create_test_user('query_user', 'password123', [
            '+@read', '+ts.queryindex', '+@timeseries', '~*', '&*'
        ])

        # User without query permissions
        self.create_test_user('no_query', 'password123', [
            '+ts.add', '-ts.queryindex'
        ])

        query_client = self.get_user_client('query_user', 'password123')

        # User with query permissions can use TS.QUERYINDEX
        result = query_client.execute_command('TS.QUERYINDEX', 'location=room1')
        assert isinstance(result, list)
        assert len(result) >= 2  # Should find both sensors

        # User without query permissions gets denied
        no_query_client = self.get_user_client('no_query', 'password123')
        with pytest.raises(Exception) as exc_info:
            no_query_client.execute_command('TS.QUERYINDEX', 'location=room1')
        assert 'NOPERM' in str(exc_info.value) or 'permission' in str(exc_info.value).lower()

        ## TODO: for multi-key commands like MADD, MRANGE, MREVRANGE, MGET, JOIN we need to test with multiple keys
        ## We should throw an error if user does not have access to all keys in that case

    def test_timeseries_command_acl_categories(self):
        # Expected flags and ACL categories for every command the module registers, keyed by the
        # lowercase registered name. `ts._debug`/`ts._restore` come from the positional table in
        # src/lib.rs; the rest from the `acl_categories!` declaration beside each `#[command]`.
        #
        # The command set is discovered from the server rather than listed here, and compared
        # against this dict's keys with set equality, so a new command fails this test until its
        # categories are declared below. Categories are compared as exact sets, so an extra or
        # missing category fails too.
        expected = {
            'ts._debug': ([b'readonly', b'module'], {b'@read', b'@admin', b'@timeseries'}),
            'ts._restore': ([b'write', b'denyoom', b'module'], {b'@write', b'@admin', b'@timeseries'}),
            'ts.add': ([b'write', b'denyoom', b'module'], {b'@write', b'@timeseries'}),
            'ts.addbulk': ([b'write', b'denyoom', b'module'], {b'@write', b'@timeseries'}),
            'ts.alter': ([b'write', b'denyoom', b'module'], {b'@write', b'@timeseries'}),
            'ts.card': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.create': ([b'write', b'denyoom', b'module'], {b'@write', b'@fast', b'@timeseries'}),
            'ts.createrule': ([b'write', b'denyoom', b'module'], {b'@write', b'@timeseries'}),
            'ts.decrby': ([b'write', b'denyoom', b'module'], {b'@write', b'@timeseries'}),
            'ts.del': ([b'write', b'denyoom', b'module'], {b'@write', b'@timeseries'}),
            'ts.deleterule': ([b'write', b'denyoom', b'module'], {b'@write', b'@timeseries'}),
            'ts.get': ([b'readonly', b'module'], {b'@read', b'@fast', b'@timeseries'}),
            'ts.incrby': ([b'write', b'denyoom', b'module'], {b'@write', b'@timeseries'}),
            'ts.info': ([b'readonly', b'module'], {b'@read', b'@fast', b'@timeseries'}),
            'ts.join': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.labelnames': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.labelstats': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.labelvalues': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.madd': ([b'write', b'denyoom', b'module'], {b'@write', b'@timeseries'}),
            'ts.mdel': ([b'write', b'denyoom', b'module'], {b'@write', b'@timeseries'}),
            'ts.metricnames': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.mget': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.mrange': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.mrevrange': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            # movablekeys comes from the numkeys key spec: the key positions are not fixed.
            'ts.nrange': ([b'readonly', b'module', b'movablekeys'], {b'@read', b'@timeseries'}),
            'ts.nrevrange': ([b'readonly', b'module', b'movablekeys'], {b'@read', b'@timeseries'}),
            'ts.outliers': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.queryindex': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.querylabels': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.range': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.read': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
            'ts.revrange': ([b'readonly', b'module'], {b'@read', b'@timeseries'}),
        }

        registered = {
            name.decode().lower()
            for name in self.client.execute_command('COMMAND LIST FILTERBY MODULE ts')
        }
        assert registered == set(expected), (
            f"module command set changed; declare categories for "
            f"{sorted(registered - set(expected))} / drop {sorted(set(expected) - registered)}"
        )

        for name, (flags, categories) in expected.items():
            info = self.client.execute_command('COMMAND INFO', name)[0]
            actual_flags, actual_categories = info[2], set(info[6])
            assert actual_flags == flags, f"{name}: flags {actual_flags} != {flags}"
            assert actual_categories == categories, (
                f"{name}: categories {actual_categories} != {categories}"
            )
            # The flag decides the read/write category; the two must never disagree, or a
            # `-@write` user could run a writing command.
            assert (b'write' in actual_flags) == (b'@write' in actual_categories), name
            assert (b'readonly' in actual_flags) == (b'@read' in actual_categories), name
            assert b'@timeseries' in actual_categories, name

    def verify_valid_user_permissions(self, client, cmd):
        cmd_name = cmd[0].split()[0]
        try:
            result = client.execute_command(cmd[0])
            if cmd[0].startswith("BF.M"):
                assert len(result) == cmd[1]
                # The first add in a new bloom object should always return 1. For MEXISTS the first item we check will have been added as well so should exist
                assert result[0] == 1
            else:
                assert result == cmd[1], f"{cmd_name} should work for default user"
        except Exception as e:
            assert False, f"user should be able to execute {cmd_name}: {str(e)}"

    def test_labelstats_requires_read_access_to_all_keys(self):
        """TS.LABELSTATS reports every label and value in the keyspace, so it takes the same
        all-keys gate as TS.LABELNAMES; it used to have no ACL check at all."""
        self.client.execute_command("TS.CREATE", "abc:1", "LABELS", "team", "eng")
        self.client.execute_command("TS.CREATE", "hr:1", "LABELS", "salary", "yes")
        self.create_test_user("scoped_stats", "pw", ["+@all", "~abc*"])
        scoped = self.get_user_client("scoped_stats", "pw")
        with pytest.raises(ResponseError, match="read permission"):
            scoped.execute_command("TS.LABELSTATS")
        assert self.client.execute_command("TS.LABELSTATS") is not None

    def test_restricted_users_get_only_the_series_count_from_totals(self):
        """Without read access to every key, unfiltered TOTALS report the series count alone:
        the label and pair totals would let a writer probe for other tenants' label values.
        With FILTER, and for the full report, the all-keys gate refuses."""
        self.client.execute_command("TS.CREATE", "abc:1", "LABELS", "team", "eng")
        self.client.execute_command("TS.CREATE", "hr:1", "LABELS", "salary", "yes")
        self.create_test_user("scoped_totals", "pw", ["+@all", "~abc*"])
        scoped = self.get_user_client("scoped_totals", "pw")
        totals = parse_labelstats_totals(scoped.execute_command("TS.LABELSTATS", "TOTALS"))
        assert totals == {"totalSeries": 2, "approximate": 0}
        with pytest.raises(ResponseError, match="read permission"):
            scoped.execute_command("TS.LABELSTATS", "TOTALS", "FILTER", "salary=yes")
        with pytest.raises(ResponseError, match="read permission"):
            scoped.execute_command("TS.LABELSTATS")
        full = parse_labelstats_totals(self.client.execute_command("TS.LABELSTATS", "TOTALS"))
        assert full == {"totalSeries": 2, "totalLabels": 2, "totalLabelValuePairs": 2, "approximate": 0}

    @pytest.mark.parametrize("pattern", ["~?", "~[*]", "~\\*"])
    def test_metadata_gate_needs_every_key_not_just_star(self, pattern):
        """The metadata gate used to probe only the literal key `*`, which these patterns match."""
        self.client.execute_command("TS.CREATE", "meta:1", "LABELS", "secret", "yes")
        self.create_test_user("star_only", "pw", ["+@all", pattern])
        client = self.get_user_client("star_only", "pw")
        with pytest.raises(ResponseError):
            client.execute_command("TS.LABELNAMES")
        with pytest.raises(ResponseError):
            client.execute_command("TS.LABELSTATS")

    def test_metadata_gate_rejects_pattern_matching_the_old_probes(self):
        """The gate once probed `*` and a 33-byte \\x01/\\xff key; this pattern matches both
        but not `meta:1`, and used to be handed every label and every series.
        The two-probe test is gone; only a literal `*` grant counts."""
        self.client.execute_command("TS.CREATE", "meta:1", "LABELS", "secret", "yes")
        self.create_test_user("probe_match", "pw", ["+@all", b"~[*\x01]*"])
        client = self.get_user_client("probe_match", "pw")
        for cmd in (["TS.LABELNAMES"], ["TS.LABELSTATS"], ["TS.CARD"]):
            with pytest.raises(ResponseError):
                client.execute_command(*cmd)
        # The same test gates per-key checks: it used to skip them for this user.
        with pytest.raises(ResponseError, match="read permission"):
            client.execute_command("TS.MGET", "FILTER", "secret=yes")

    @pytest.mark.parametrize("rules", [
        ["+@all", "%R~*"],
        ["+@all", "~abc*", "(%R~* +@all)"],
    ])
    def test_metadata_gate_admits_read_all_grants(self, rules):
        self.client.execute_command("TS.CREATE", "meta:1", "LABELS", "secret", "yes")
        self.create_test_user("read_all", "pw", rules)
        client = self.get_user_client("read_all", "pw")
        assert client.execute_command("TS.LABELNAMES")[1] == [b"secret"]
        assert client.execute_command("TS.QUERYINDEX", "secret=yes") == [b"meta:1"]
        assert client.execute_command("TS.CARD", "FILTER", "secret=yes") == 1
        # A rule change must not be answered from the cached grant.
        self.client.execute_command("ACL", "SETUSER", "read_all", "clearselectors", "resetkeys", "~abc*")
        with pytest.raises(ResponseError):
            client.execute_command("TS.LABELNAMES")
        for command in [("TS.QUERYINDEX",), ("TS.CARD", "FILTER")]:
            with pytest.raises(ResponseError, match="read permission"):
                client.execute_command(*command, "secret=yes")

    # Reads the index answers without opening a series, with the reply for one match and for none.
    INDEX_ONLY_READS = [
        (("TS.QUERYINDEX",), [b"mine:1"], []),
        (("TS.CARD", "FILTER"), 1, 0),
    ]

    @pytest.mark.parametrize("command,readable,nothing", INDEX_ONLY_READS)
    def test_index_only_reads_need_read_access_to_every_match(self, command, readable, nothing):
        for key, tenant in [("secret:1", "acme"), ("mine:1", "bob"),
                            ("mine:2", "mixed"), ("secret:2", "mixed")]:
            self.client.execute_command("TS.CREATE", key, "LABELS", "tenant", tenant)
        self.create_test_user("scoped", "pw", ["+@all", "%R~mine:*"])
        self.create_test_user("writer", "pw", ["+@all", "%W~*"])
        scoped = self.get_user_client("scoped", "pw")
        for tenant in ("acme", "mixed"):
            query = (*command, f"tenant={tenant}")
            with pytest.raises(ResponseError, match="read permission"):
                scoped.execute_command(*query)
            tx = scoped.pipeline(transaction=True)
            tx.execute_command(*query)
            with pytest.raises(ResponseError, match="read permission"):
                tx.execute()
            with pytest.raises(ResponseError, match="read permission"):
                scoped.eval("return redis.call(unpack(ARGV))", 0, *query)
        assert scoped.execute_command(*command, "tenant=bob") == readable
        assert scoped.execute_command(*command, "tenant=other") == nothing
        with pytest.raises(ResponseError, match="read permission"):
            self.get_user_client("writer", "pw").execute_command(*command, "tenant=bob")

    @pytest.mark.parametrize("command,readable,nothing", INDEX_ONLY_READS)
    def test_index_only_reads_check_the_whole_binary_key_name(self, command, readable, nothing):
        self.client.execute_command("TS.CREATE", b"bin:\x00\xff", "LABELS", "kind", "readable")
        # Cut at the NUL, this name would match the grant on "mine".
        self.client.execute_command("TS.CREATE", b"mine\x00x", "LABELS", "kind", "denied")
        self.create_test_user("binary", "pw", ["+@all", "%R~bin:*", "%R~mine"])
        client = self.get_user_client("binary", "pw")
        expected = [b"bin:\x00\xff"] if command[0] == "TS.QUERYINDEX" else 1
        assert client.execute_command(*command, "kind=readable") == expected
        with pytest.raises(ResponseError, match="read permission"):
            client.execute_command(*command, "kind=denied")

    # 600 matching series: over the 512-series inline budget for TS.CARD, TS.QUERYINDEX and
    # TS.QUERYLABELS, and 600 `instance` values over the 256-entry budget for a SEARCH.
    NON_UTF8_READS = [
        ("TS.CARD", "FILTER", "service=api"),
        ("TS.QUERYINDEX", "service=api"),
        ("TS.QUERYLABELS", "VALUES", "instance", "FILTER", "service=api"),
        ("TS.LABELVALUES", "instance", "SEARCH", "host", "LIMIT", 3),
    ]

    @pytest.mark.parametrize("series", [3, 600])
    def test_non_utf8_user_name_reads_the_same_at_any_size(self, series):
        """A user name that is not UTF-8 cannot be carried to the analysis lane, so that
        user's reads stay inline instead of failing once the data outgrows the inline
        budget. Each answer matches the admin's, and the inline answer inside MULTI."""
        pipe = self.client.pipeline(transaction=False)
        for i in range(series):
            pipe.execute_command("TS.CREATE", f"series:{i}", "LABELS",
                                 "service", "api", "instance", f"host{i:04}")
        pipe.execute()
        name = b"al\xffce"
        self.client.execute_command("ACL", "SETUSER", name, "on", ">pw",
                                    "+@timeseries", "+@read", "+multi", "+exec", "~*")
        client = self.server.get_new_client()
        client.execute_command("AUTH", name, "pw")

        for cmd in self.NON_UTF8_READS:
            got = client.execute_command(*cmd)
            assert got == self.client.execute_command(*cmd), cmd
            tx = client.pipeline(transaction=True)
            tx.execute_command(*cmd)
            assert tx.execute() == [got], cmd


class TestTimeSeriesACLCommandRenamed(ValkeyTimeSeriesTestCaseBase):
    """With `ACL` renamed, the module cannot confirm a `~*` grant through `ACL GETUSER`."""

    ACL = "acl-renamed-by-test"

    @pytest.fixture(autouse=True)
    def setup_test(self, request):
        args = {
            "enable-debug-command": "yes",
            "loadmodule": self.resolve_module_path(),
            "rename-command": f"ACL {self.ACL}",
        }
        self.server, self.client = self.create_server(
            testdir=self.testdir, server_path=VALKEY_SERVER_PATH, args=args
        )

    def warnings_logged(self) -> list:
        logfile = os.path.join(self.server.cwd, self.server.args["logfile"])
        with open(logfile, encoding="latin-1") as f:
            return [line for line in f if "ACL GETUSER failed" in line]

    def test_failed_getuser_refuses_metadata_and_is_logged_once(self):
        """A failed `ACL GETUSER` refuses the all-keys gate for everyone, `default` included
        (a failed call is cached, not repeated per request: see the unit tests), while
        per-key commands fall back to per-key checks. The failure is logged once."""
        self.client.execute_command("TS.CREATE", "meta:1", "LABELS", "secret", "yes")
        for _ in range(5):
            with pytest.raises(ResponseError, match="permissions to query labels"):
                self.client.execute_command("TS.LABELNAMES")
        assert len(self.client.execute_command("TS.MGET", "FILTER", "secret=yes")) == 1
        # TS.QUERYLABELS has no such gate: it reads the series, checking each key.
        assert self.client.execute_command("TS.QUERYLABELS", "LABELS") == [b"secret"]
        # Nor have TS.QUERYINDEX and a filtered TS.CARD: they check each matching key.
        assert self.client.execute_command("TS.QUERYINDEX", "secret=yes") == [b"meta:1"]
        assert self.client.execute_command("TS.CARD", "FILTER", "secret=yes") == 1

        # A rule change is a new rule set, asked again, and refused the same way.
        self.client.execute_command(self.ACL, "SETUSER", "default", "+@all")
        with pytest.raises(ResponseError, match="permissions to query labels"):
            self.client.execute_command("TS.LABELNAMES")
        warnings = self.warnings_logged()
        assert len(warnings) == 1
        # The warning says why: here the server's own error for the renamed command.
        assert "error reply" in warnings[0] and "unknown command" in warnings[0], warnings[0]
