import pytest
from valkey import ResponseError, Valkey
from valkeytestframework.util.waiters import *
from valkeytestframework.conftest import resource_port_tracker
from common import bytes_to_human
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseDebugMode


class TestTimeSeriesDebug(ValkeyTimeSeriesTestCaseDebugMode):
    """Test suite for TS._DEBUG command"""

    def set_debug_mode(self, value: bool = True):
        """Override to set debug mode before each test"""
        config_value = 'yes' if value else 'no'
        self.client.execute_command('CONFIG', 'SET', 'ts.debug-mode', config_value)

    def test_debug_help(self):
        """Test TS._DEBUG HELP subcommand"""
        self.set_debug_mode()

        result = self.client.execute_command('TS._DEBUG', 'HELP')

        # The result should be a flat array of command-description pairs
        assert isinstance(result, list)
        assert len(result) % 2 == 0  # Even number of elements
        assert len(result) >= 2  # At least one help entry

        # Check for expected subcommands in help text
        commands = [result[i] for i in range(0, len(result), 2)]
        assert any(b'STRINGPOOLSTATS' in cmd for cmd in commands)
        assert any(b'LIST_CONFIGS' in cmd for cmd in commands)
        assert any(b'INDEXMEMORY' in cmd for cmd in commands)
        assert b'TS._DEBUG METRICS [section ...] [VERBOSE] [LOCAL|PRIMARY|CLUSTER|HASHTAG <tags>]' in commands
        assert b'TS._DEBUG METRICS RESET [LOCAL|PRIMARY|CLUSTER|HASHTAG <tags>]' in commands
        assert b'TS._DEBUG INFLIGHT' in commands
        assert b'TS._DEBUG REFRESH_CLUSTERMAP' in commands
        assert b'TS._DEBUG PEER_REQUESTS [VERBOSE]' in commands
        assert b'TS._DEBUG OPTIMIZE_PROMQL <query> [RANGE]' in commands
        # Every advertised subcommand is implemented: HELP once listed a SHOW_INFO that wasn't,
        # and LIST_CONFIGS arguments it rejects.
        assert not any(b'SHOW_INFO' in cmd for cmd in commands)
        assert not any(b'HIDDEN' in cmd for cmd in commands)

    def test_debug_help_no_extra_args(self):
        """Test TS._DEBUG HELP rejects extra arguments"""
        with pytest.raises(ResponseError, match="wrong number of arguments"):
            self.client.execute_command('TS._DEBUG', 'HELP', 'extra')

    def _optimize_promql(self, *args):
        return self.client.execute_command('TS._DEBUG', 'OPTIMIZE_PROMQL', *args)

    def _set_config(self, name, value):
        self.client.execute_command('CONFIG', 'SET', name, value)

    def test_debug_optimize_promql(self):
        """OPTIMIZE_PROMQL replies with the rewrite evaluation applies under the live config"""
        self.set_debug_mode()
        query = 'foo{x="y"} + baz{a="b"} * (1 + 2)'
        pushed = b'foo{a="b",x="y"} + baz{a="b",x="y"} * 3'
        folded = b'foo{x="y"} + baz{a="b"} * 3'
        try:
            # The optimizer is off by default: the query comes back as parsed, nothing folded.
            self._set_config('ts.ts-promql-optimize-queries', 'no')
            unchanged = self._optimize_promql(query)
            assert unchanged == self._optimize_promql(query, 'RANGE')
            assert b'1 + 2' in unchanged

            self._set_config('ts.ts-promql-optimize-queries', 'yes')
            # An instant query pushes the filters down across the binary operation.
            assert self._optimize_promql(query) == pushed
            # A range query leaves that to the data-derived pass while it is on...
            self._set_config('ts.ts-promql-derived-filter-pushdown', 'yes')
            assert self._optimize_promql(query, 'RANGE') == folded
            # ...and pushes them statically, as an instant query does, while it is off.
            self._set_config('ts.ts-promql-derived-filter-pushdown', 'no')
            assert self._optimize_promql(query, 'range') == pushed
        finally:
            self._set_config('ts.ts-promql-optimize-queries', 'no')
            self._set_config('ts.ts-promql-derived-filter-pushdown', 'yes')

    def test_debug_optimize_promql_rejects_bad_input(self):
        """A missing or unparseable query, or a stray argument, is an error reply"""
        self.set_debug_mode()
        with pytest.raises(ResponseError, match="wrong number of arguments"):
            self._optimize_promql()
        with pytest.raises(ResponseError, match="wrong number of arguments"):
            self._optimize_promql('up', 'RANGE', 'extra')
        with pytest.raises(ResponseError, match="expected RANGE"):
            self._optimize_promql('up', 'INSTANT')
        # Parsed as TS.QUERY parses, so refused with its error.
        with pytest.raises(ResponseError, match="could not be parsed"):
            self._optimize_promql('foo{')

        self.set_debug_mode(False)
        with pytest.raises(ResponseError, match="debug"):
            self._optimize_promql('up')

    def test_debug_stringpoolstats(self):
        """Test TS._DEBUG STRINGPOOLSTATS subcommand"""
        self.set_debug_mode()
        # Create some time series with labels to populate the string pool
        self.client.execute_command('TS.CREATE', 'ts1', 'LABELS', 'sensor', 'temp', 'room', 'A')
        self.client.execute_command('TS.CREATE', 'ts2', 'LABELS', 'sensor', 'humidity', 'room', 'B')

        result = self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS')

        # Result should be an array with 4 elements: [GlobalStats, ByRefcount, BySize, <reserved>]
        assert isinstance(result, list)
        assert len(result) == 4

        print(result)

        # First element: GlobalStats - should be a bucket stats array
        global_stats = result[0]
        print(global_stats)
        assert isinstance(global_stats, list)
        assert len(global_stats) == 12  # 6 key-value pairs

        # Check that expected stat keys are present
        stat_keys = [global_stats[i].decode('utf-8') for i in range(0, len(global_stats), 2)]
        assert 'count' in stat_keys
        assert 'bytes' in stat_keys
        assert 'avgSize' in stat_keys
        assert 'allocated' in stat_keys
        assert 'avgAllocated' in stat_keys
        assert 'utilizationPct' in stat_keys

        # Second element: ByRefcount - array of (refcount, bucket) pairs
        by_refcount = result[1]
        assert isinstance(by_refcount, list)

        # Third element: BySize - array of (size, bucket) pairs
        by_size = result[2]
        assert isinstance(by_size, list)

    def test_debug_stringpoolstats_no_extra_args(self):
        """Test TS._DEBUG STRINGPOOLSTATS rejects extra arguments"""
        with pytest.raises(ResponseError, match="wrong number of arguments"):
            self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 10, 'bah')

    def test_debug_stringpoolstats_cluster_needs_cluster_mode(self):
        """CLUSTER is refused outside cluster mode, alone or after k"""
        self.set_debug_mode()
        # The error names the keyword that was given.
        for args, keyword in ((('CLUSTER',), 'CLUSTER'), (('cluster',), 'CLUSTER'),
                              ((3, 'CLUSTER'), 'CLUSTER'), (('PRIMARY',), 'PRIMARY'),
                              ((3, 'HASHTAG', 'a,b'), 'HASHTAG')):
            with pytest.raises(ResponseError, match=f"{keyword} requires cluster mode"):
                self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', *args)
        # LOCAL reports this node, as the default does.
        local = self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 'LOCAL')
        assert len(local) == 4
        assert len(self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 3, 'local')) == 6
        for args in (('LOCAL', 'CLUSTER'), ('CLUSTER', 'CLUSTER'), (3, 'PRIMARY', 'HASHTAG', 'a')):
            with pytest.raises(ResponseError, match="only one node target"):
                self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', *args)
        for args in (('HASHTAG',), ('HASHTAG', 'ALLDBS'), ('HASHTAG', 'cluster')):
            with pytest.raises(ResponseError, match="missing HASHTAG argument"):
                self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', *args)
        with pytest.raises(ResponseError):
            self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 'LOCAL', 3)

    @pytest.mark.parametrize('k', ['abc', '-1', '1.5', '99999999999999999999'])
    def test_debug_stringpoolstats_malformed_k_is_a_parse_error(self, k):
        """A k that is neither a number nor a node target reports itself, not the arity"""
        self.set_debug_mode()
        with pytest.raises(ResponseError) as err:
            self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', k)
        assert 'wrong number of arguments' not in str(err.value)

    def test_debug_replies_are_not_followed_by_a_stray_null(self):
        """Each subcommand writes its own reply; the handler must not add a Null after it"""
        self.set_debug_mode()
        for args in (('STRINGPOOLSTATS',), ('STRINGPOOLSTATS', 2), ('HELP',), ('LIST_CONFIGS',),
                     ('METRICS',), ('METRICS', 'rdb', 'VERBOSE'), ('METRICS', 'RESET'),
                     ('OPTIMIZE_PROMQL', 'up'), ('OPTIMIZE_PROMQL', 'up', 'RANGE')):
            self.client.execute_command('TS._DEBUG', *args)
            # A stray Null would be read as the reply to the next command.
            assert self.client.execute_command('PING') is True, args

    def test_debug_resp3_named_fields_are_maps(self):
        """Named-field replies are RESP3 maps; RESP2 gets the same pairs as a flat array"""
        self.set_debug_mode()
        self.client.execute_command('TS.ADD', 'resp3:a', 1, 1.0, 'LABELS', 'host', 'a')
        resp3 = Valkey(host=self.server.bind_ip, port=self.server.port, protocol=3)

        def same_keys(map_reply, flat_reply):
            assert isinstance(map_reply, dict), map_reply
            assert list(map_reply) == flat_reply[0::2]

        for args in (('HELP',), ('INDEXMEMORY',), ('METRICS', 'rdb')):
            same_keys(resp3.execute_command('TS._DEBUG', *args),
                      self.client.execute_command('TS._DEBUG', *args))

        # STRINGPOOLSTATS' sections are positional, so the top level stays an array.
        pool3 = resp3.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 2)
        pool2 = self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS', 2)
        assert isinstance(pool3, list) and len(pool3) == 6
        same_keys(pool3[0], pool2[0])  # GlobalStats
        same_keys(pool3[3], pool2[3])  # MemorySavings
        for section in (1, 2):  # [key, BucketStats] pairs
            assert pool3[section]
            for (_, bucket3), (_, bucket2) in zip(pool3[section], pool2[section]):
                same_keys(bucket3, bucket2)
        for section in (4, 5):  # TopKEntry lists
            assert pool3[section]
            for entry3, entry2 in zip(pool3[section], pool2[section]):
                same_keys(entry3, entry2)

        configs = resp3.execute_command('TS._DEBUG', 'LIST_CONFIGS', 'VERBOSE')
        assert all(isinstance(config, dict) for config in configs)
        assert list(configs[0]) == [b'name', b'type', b'default', b'min', b'max', b'value',
                                    b'description', b'mutable']

        verbose = {m[b'name']: m for m in resp3.execute_command('TS._DEBUG', 'METRICS', 'fanout', 'VERBOSE')}
        assert list(verbose[b'fanout_operations_total']) == [b'name', b'section', b'kind', b'value',
                                                      b'description']
        histogram = verbose[b'fanout_duration_seconds'][b'value']
        assert list(histogram) == [b'count', b'sum', b'buckets']
        assert isinstance(histogram[b'sum'], float)

    def test_debug_list_configs_compact(self):
        """Test TS._DEBUG LIST_CONFIGS in compact mode (default)"""
        result = self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS')

        # Should return a flat array of config names
        assert isinstance(result, list)
        assert len(result) > 0

        # Check for expected config names
        config_names = [name.decode() if isinstance(name, bytes) else name for name in result]
        assert 'ts-chunk-size-bytes' in config_names
        assert 'ts-encoding' in config_names
        assert 'ts-duplicate-policy' in config_names
        assert 'ts-retention-policy' in config_names
        assert 'ts-num-threads' in config_names

    def test_debug_list_configs_verbose(self):
        """Test TS._DEBUG LIST_CONFIGS VERBOSE"""

        self.set_debug_mode()

        result = self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS', 'VERBOSE')

        # Should return an array of config detail arrays
        assert isinstance(result, list)
        assert len(result) > 0

        # Each config should have 16 elements (8 key-value pairs)
        for config_entry in result:
            assert isinstance(config_entry, list)
            assert len(config_entry) == 16

            # Convert to dict for easier assertion
            config_dict = {}
            for i in range(0, len(config_entry), 2):
                key = config_entry[i].decode() if isinstance(config_entry[i], bytes) else config_entry[i]
                value = config_entry[i + 1]
                config_dict[key] = value

            # Check required keys
            assert 'name' in config_dict
            assert 'type' in config_dict
            assert 'default' in config_dict
            assert 'min' in config_dict
            assert 'max' in config_dict
            assert 'value' in config_dict
            assert 'description' in config_dict
            assert 'mutable' in config_dict

            # Every config documents itself
            description = config_dict['description']
            if isinstance(description, bytes):
                description = description.decode()
            assert description.strip()

            # Validate type values
            config_type = config_dict['type'].decode() if isinstance(config_dict['type'], bytes) else config_dict[
                'type']
            assert config_type in ['integer', 'float', 'boolean', 'string', 'duration', 'enum']

    def test_debug_list_configs_verbose_case_insensitive(self):
        """Test TS._DEBUG LIST_CONFIGS with case-insensitive VERBOSE keyword"""
        result_upper = self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS', 'VERBOSE')
        result_lower = self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS', 'verbose')
        result_mixed = self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS', 'VeRbOsE')

        # All should return the same structure
        assert len(result_upper) == len(result_lower) == len(result_mixed)

    def test_debug_list_configs_specific_configs(self):
        """Test that LIST_CONFIGS includes all expected configuration parameters"""
        self.set_debug_mode()

        result = self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS', 'VERBOSE')

        config_names = []
        for config_entry in result:
            name_value = config_entry[1]  # Value after 'name' key
            name = name_value.decode() if isinstance(name_value, bytes) else name_value
            config_names.append(name)

        expected_configs = [
            'ts-chunk-size-bytes',
            'ts-encoding',
            'ts-duplicate-policy',
            'ts-retention-policy',
            'ts-compaction-policy',
            'ts-compatibility-mode',
            'ts-decimal-digits',
            'ts-significant-digits',
            'ts-ignore-max-time-diff',
            'ts-ignore-max-val-diff',
            'ts-num-threads',
            'ts-promql-max-concurrent-queries',
            'ts-promql-max-queued-queries',
            'ts-promql-query-cache-max-entries',
            'ts-promql-query-cache-max-bytes',
            'ts-fanout-command-timeout',
            'ts-cluster-map-expiration-ms',
            'ts-fanout-rollup-pushdown',
            'ts-outliers-max-samples',
            'ts-index-persist',
            'debug-mode',
            'ts-promql-set-lookback-to-step',
            'ts-promql-optimize-queries',
            'ts-promql-derived-filter-pushdown',
            'ts-promql-enable-experimental-functions',
            'ts-promql-max-query-len',
            'ts-promql-max-response-series',
            'ts-promql-max-series-per-selector',
            'ts-promql-max-points-per-timeseries',
            'ts-promql-max-samples-per-query',
            'ts-promql-max-samples-in-flight',
            'ts-promql-max-memory-percent',
            'ts-promql-max-reply-bytes',
            'ts-promql-max-subquery-steps',
            'ts-promql-lookback-delta',
            'ts-promql-max-lookback',
            'ts-promql-max-query-duration',
        ]

        for expected in expected_configs:
            assert expected in config_names, f"Expected config '{expected}' not found"

        # LIST_CONFIGS reports from the module's configuration registry, so it must cover every
        # registered parameter and nothing else.
        assert sorted(config_names) == sorted(expected_configs)

    def test_debug_refresh_clustermap_needs_cluster_mode(self):
        """REFRESH_CLUSTERMAP is refused outside cluster mode and takes no arguments"""
        self.set_debug_mode()
        with pytest.raises(ResponseError, match="REFRESH_CLUSTERMAP requires cluster mode"):
            self.client.execute_command('TS._DEBUG', 'REFRESH_CLUSTERMAP')
        with pytest.raises(ResponseError, match="wrong number of arguments"):
            self.client.execute_command('TS._DEBUG', 'REFRESH_CLUSTERMAP', 'extra')

    def test_debug_peer_requests_needs_cluster_mode(self):
        """PEER_REQUESTS is refused outside cluster mode and takes only VERBOSE"""
        self.set_debug_mode()
        for args in ((), ('VERBOSE',)):
            with pytest.raises(ResponseError, match="PEER_REQUESTS requires cluster mode"):
                self.client.execute_command('TS._DEBUG', 'PEER_REQUESTS', *args)
        with pytest.raises(ResponseError, match="expected VERBOSE"):
            self.client.execute_command('TS._DEBUG', 'PEER_REQUESTS', 'bogus')
        with pytest.raises(ResponseError, match="wrong number of arguments"):
            self.client.execute_command('TS._DEBUG', 'PEER_REQUESTS', 'VERBOSE', 'extra')

    def test_debug_unknown_subcommand(self):
        """Test TS._DEBUG with an unknown subcommand"""
        with pytest.raises(ResponseError, match="Unknown subcommand.*try HELP"):
            self.client.execute_command('TS._DEBUG', 'INVALID_SUBCOMMAND')

    def test_debug_no_subcommand(self):
        """Test TS._DEBUG without any subcommand"""
        with pytest.raises(ResponseError):
            self.client.execute_command('TS._DEBUG')

    def test_debug_case_insensitive_subcommands(self):
        """Test that TS._DEBUG subcommands are case-insensitive"""
        # These should all work without errors
        self.client.execute_command('TS._DEBUG', 'help')
        self.client.execute_command('TS._DEBUG', 'HELP')
        self.client.execute_command('TS._DEBUG', 'HeLp')

        self.client.execute_command('TS._DEBUG', 'stringpoolstats')
        self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS')

        self.client.execute_command('TS._DEBUG', 'list_configs')
        self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS')

    def test_debug_list_configs_invalid_argument(self):
        """Test TS._DEBUG LIST_CONFIGS with an invalid argument"""
        with pytest.raises(ResponseError, match="Syntax error"):
            self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS', 'INVALID')

    def test_debug_stringpoolstats_with_data(self):
        """Test that STRINGPOOLSTATS reflects actual string pool usage"""
        # Get baseline stats
        self.set_debug_mode()

        baseline = self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS')
        baseline_count = baseline[0][1]  # Count from GlobalStats

        # Create multiple series with labels to increase string pool usage
        for i in range(10):
            self.client.execute_command(
                'TS.CREATE', f'ts_pool_{i}',
                'LABELS', 'sensor', f'sensor_{i}', 'location', f'loc_{i}'
            )

        # Get new stats
        new_stats = self.client.execute_command('TS._DEBUG', 'STRINGPOOLSTATS')
        new_count = new_stats[0][1]  # Count from GlobalStats

        # Should have more strings in the pool
        assert new_count > baseline_count

    def test_debug_config_values_match_defaults(self):
        """Test that LIST_CONFIGS VERBOSE shows correct default values"""
        result = self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS', 'VERBOSE')

        # Find ts-duplicate-policy config
        dup_policy_config = None
        for config_entry in result:
            config_dict = {}
            for i in range(0, len(config_entry), 2):
                key = config_entry[i].decode() if isinstance(config_entry[i], bytes) else config_entry[i]
                value = config_entry[i + 1]
                if isinstance(value, bytes):
                    value = value.decode()
                config_dict[key] = value

            if config_dict.get('name') == 'ts-duplicate-policy':
                dup_policy_config = config_dict
                break

        assert dup_policy_config is not None
        # Lowercase: LIST_CONFIGS reports the default the module actually registers with the
        # server, which is what CONFIG GET ts.ts-duplicate-policy returns.
        assert dup_policy_config['default'] == 'block'
        assert dup_policy_config['type'] == 'enum'

    def test_debug_requires_debug_mode(self):
        """TS._DEBUG is rejected unless ts.debug-mode is enabled."""
        try:
            self.set_debug_mode(False)

            # Every subcommand is gated, including HELP and unknown ones: the gate is checked
            # before the arguments are looked at.
            for args in (
                ('HELP',),
                ('LIST_CONFIGS',),
                ('LIST_CONFIGS', 'VERBOSE'),
                ('STRINGPOOLSTATS',),
                ('METRICS',),
                ('METRICS', 'RESET'),
                ('REFRESH_CLUSTERMAP',),
                ('PEER_REQUESTS',),
                ('PEER_REQUESTS', 'VERBOSE'),
                ('INVALID_SUBCOMMAND',),
                (),
            ):
                with pytest.raises(ResponseError, match="disabled"):
                    self.client.execute_command('TS._DEBUG', *args)
        finally:
            self.set_debug_mode(True)

        # Re-enabling at runtime takes effect immediately.
        assert self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS')

    def test_debug_mode_value_is_reported(self):
        """The debug-mode parameter reports its live value like any other."""
        self.set_debug_mode(True)
        assert self._verbose_configs()['debug-mode']['value'] == 'yes'

    def _verbose_configs(self) -> dict:
        """LIST_CONFIGS VERBOSE as {name: {field: value}}, with bytes decoded."""
        configs = {}
        for entry in self.client.execute_command('TS._DEBUG', 'LIST_CONFIGS', 'VERBOSE'):
            fields = {}
            for i in range(0, len(entry), 2):
                key = entry[i].decode() if isinstance(entry[i], bytes) else entry[i]
                value = entry[i + 1]
                fields[key] = value.decode() if isinstance(value, bytes) else value
            configs[fields['name']] = fields
        return configs

    def test_debug_list_configs_reports_live_values(self):
        """LIST_CONFIGS reports each parameter's current value, not its default."""
        self.set_debug_mode()

        before = self._verbose_configs()
        assert before['ts-chunk-size-bytes']['value'] == 4096
        assert before['ts-index-persist']['value'] == 'yes'
        assert before['ts-compaction-policy']['value'] == ''
        assert before['ts-decimal-digits']['value'] == 'none'

        # ts-num-threads cannot be changed after startup; everything else can
        assert before['ts-num-threads']['mutable'] == 'no'
        assert before['ts-chunk-size-bytes']['mutable'] == 'yes'

        self.client.config_set('ts.ts-chunk-size-bytes', 8192)
        self.client.config_set('ts.ts-index-persist', 'no')
        self.client.config_set('ts.ts-compaction-policy', 'max:1m:1h')
        self.client.config_set('ts.ts-decimal-digits', '3')
        self.client.config_set('ts.ts-retention-policy', '5000')

        after = self._verbose_configs()
        assert after['ts-chunk-size-bytes']['value'] == 8192
        assert after['ts-index-persist']['value'] == 'no'
        assert after['ts-compaction-policy']['value'] == 'max:1m:1h'
        assert after['ts-decimal-digits']['value'] == 3
        assert after['ts-retention-policy']['value'] == '5s'

        # Defaults are fixed metadata and must not follow the live value
        assert after['ts-chunk-size-bytes']['default'] == 4096
        assert after['ts-retention-policy']['default'] == '0ms'

        # Clearing the compaction policy must clear what is reported
        self.client.config_set('ts.ts-compaction-policy', '')
        assert self._verbose_configs()['ts-compaction-policy']['value'] == ''

        # Rounding is mutually exclusive: setting decimal digits leaves significant unset
        assert after['ts-significant-digits']['value'] == 'none'


def _parse_top_k_entry(entry: list) -> dict:
    """Parse a flat 8-element TopKEntry array into a dict."""
    assert len(entry) == 8, f"Expected 8 elements in TopKEntry, got {len(entry)}: {entry}"
    result = {}
    for i in range(0, len(entry), 2):
        key = entry[i].decode() if isinstance(entry[i], bytes) else entry[i]
        val = entry[i + 1]
        if isinstance(val, bytes):
            val = val.decode()
        result[key] = val
    return result


class TestStringPoolStatsTopK(ValkeyTimeSeriesTestCaseDebugMode):
    """Tests for STRINGPOOLSTATS top-k entries (Reply[4]=TopKByRef, Reply[5]=TopKBySize)."""

    # ── helpers ──────────────────────────────────────────────────────────────

    def _stats(self, k: int) -> list:
        return self.client.execute_command("TS._DEBUG", "STRINGPOOLSTATS", str(k))

    def _top_k_by_ref(self, k: int) -> list[dict]:
        return [_parse_top_k_entry(e) for e in self._stats(k)[4]]

    def _top_k_by_size(self, k: int) -> list[dict]:
        return [_parse_top_k_entry(e) for e in self._stats(k)[5]]

    # ── response shape ────────────────────────────────────────────────────────

    def test_topk_response_has_six_elements_when_k_gt_zero(self):
        self.client.execute_command("TS.CREATE", "ts_shape", "LABELS", "x", "y")
        result = self._stats(1)
        assert len(result) == 6, f"Expected 6 reply elements with k>0, got {len(result)}"

    def test_no_topk_without_k_argument(self):
        self.client.execute_command("TS.CREATE", "ts_nok", "LABELS", "a", "b")
        result = self.client.execute_command("TS._DEBUG", "STRINGPOOLSTATS")
        assert len(result) == 4, f"Expected 4 reply elements without k, got {len(result)}"

    def test_topk_entry_has_expected_keys(self):
        self.client.execute_command("TS.CREATE", "ts_keys", "LABELS", "env", "prod")
        entries = self._top_k_by_size(1)
        assert len(entries) >= 1
        assert set(entries[0].keys()) == {"value", "refCount", "bytes", "allocated"}

    # ── top-k by size ─────────────────────────────────────────────────────────

    def test_topk_by_size_count_equals_k(self):
        for i in range(5):
            label = f"label_topk_size_{i}" + ("x" * i)  # ascending lengths
            self.client.execute_command("TS.CREATE", f"ts_sz_{i}", "LABELS", "k", label)
        entries = self._top_k_by_size(3)
        assert len(entries) == 3

    def test_topk_by_size_sorted_descending(self):
        for i in range(5):
            label = "a" * (i + 1)
            self.client.execute_command("TS.CREATE", f"ts_desc_{i}", "LABELS", "k", label)
        entries = self._top_k_by_size(4)
        sizes = [e["bytes"] for e in entries]
        assert sizes == sorted(sizes, reverse=True), f"Not sorted descending: {sizes}"

    def test_topk_by_size_largest_string_is_first(self):
        long_label = "z" * 40
        self.client.execute_command("TS.CREATE", "ts_long", "LABELS", "k", long_label)
        self.client.execute_command("TS.CREATE", "ts_short", "LABELS", "k", "tiny")
        entries = self._top_k_by_size(1)
        assert len(entries) == 1
        assert entries[0]["value"] == "k=" + long_label

    def test_topk_by_size_bytes_field_matches_string_length(self):
        label = "exactlength"
        self.client.execute_command("TS.CREATE", "ts_exact", "LABELS", "mykey", label)
        entries = self._top_k_by_size(5)
        expected = "mykey=" + label
        matched = [e for e in entries if e["value"] == expected]
        assert matched, f"'{label}' not found in top-k by size"
        assert matched[0]["bytes"] == len(expected)

    def test_topk_by_size_allocated_gte_bytes(self):
        self.client.execute_command("TS.CREATE", "ts_alloc", "LABELS", "k", "some_value")
        for entry in self._top_k_by_size(5):
            assert entry["allocated"] >= entry["bytes"], (
                f"allocated ({entry['allocated']}) < bytes ({entry['bytes']}) "
                f"for '{entry['value']}'"
            )

    def test_topk_by_size_k_larger_than_pool_returns_all(self):
        # 3 distinct labels with unique names to guarantee pool presence
        for v in ("uniq_alpha", "uniq_beta", "uniq_gamma"):
            self.client.execute_command("TS.CREATE", f"ts_{v}", "LABELS", "k", v)
        entries = self._top_k_by_size(1000)
        values = [e["value"] for e in entries]
        for v in ("k=uniq_alpha", "k=uniq_beta", "k=uniq_gamma"):
            assert v in values

    # ── top-k by ref count ────────────────────────────────────────────────────

    def test_topk_by_ref_count_equals_k(self):
        for i in range(4):
            self.client.execute_command(
                "TS.CREATE", f"ts_ref_cnt_{i}", "LABELS", "sensor", f"ref_sensor_{i}"
            )
        entries = self._top_k_by_ref(2)
        assert len(entries) == 2

    def test_topk_by_ref_sorted_descending(self):
        # Re-use the same label across multiple series to drive up its ref count
        shared = "shared_label_ref_sort"
        for i in range(5):
            self.client.execute_command(
                "TS.CREATE", f"ts_refsort_{i}", "LABELS", "k", shared
            )
        # Add some unique labels with lower ref counts
        for i in range(3):
            self.client.execute_command(
                "TS.CREATE", f"ts_uniqref_{i}", "LABELS", "k", f"unique_ref_sort_{i}"
            )
        entries = self._top_k_by_ref(5)
        ref_counts = [e["refCount"] for e in entries]
        assert ref_counts == sorted(ref_counts, reverse=True), (
            f"top_k_by_ref not sorted descending: {ref_counts}"
        )

    def test_topk_by_ref_most_referenced_label_is_first(self):
        shared = "hottest_label_ref"
        # Create many series sharing the same label value → high ref count
        for i in range(8):
            self.client.execute_command(
                "TS.CREATE", f"ts_hot_{i}", "LABELS", "k", shared
            )
        self.client.execute_command("TS.CREATE", "ts_cold", "LABELS", "k", "cold_label_ref")
        entries = self._top_k_by_ref(2)
        assert entries[0]["value"] == "k=" + shared, (
            f"Expected '{shared}' to be most-referenced, got '{entries[0]['value']}'"
        )
        assert entries[0]["refCount"] > entries[1]["refCount"]

    def test_topk_by_ref_ref_count_field_is_positive(self):
        self.client.execute_command("TS.CREATE", "ts_posref", "LABELS", "k", "posref_val")
        for entry in self._top_k_by_ref(5):
            assert entry["refCount"] >= 1, (
                f"refCount should be >= 1, got {entry['refCount']} for '{entry['value']}'"
            )

    def test_topk_by_ref_low_ref_label_excluded_when_k_is_small(self):
        shared = "multi_ref_excl"
        for i in range(6):
            self.client.execute_command(
                "TS.CREATE", f"ts_mref_{i}", "LABELS", "k", shared
            )
        # This unique label will have a much lower ref count
        self.client.execute_command("TS.CREATE", "ts_rare", "LABELS", "k", "rare_label_excl")
        entries = self._top_k_by_ref(1)
        assert len(entries) == 1
        assert entries[0]["value"] == "k=" + shared
        assert all(e["value"] != "k=rare_label_excl" for e in entries)

    # ── entry field cross-checks ──────────────────────────────────────────────

    def test_topk_entry_value_is_non_empty_string(self):
        self.client.execute_command("TS.CREATE", "ts_nonempty", "LABELS", "k", "nonempty_val")
        for entry in self._top_k_by_size(5):
            assert isinstance(entry["value"], str) and len(entry["value"]) > 0

    def test_topk_by_size_and_by_ref_same_k_consistent_pool(self):
        """Both lists must reflect the same pool snapshot: no unknown values."""
        for i in range(3):
            self.client.execute_command(
                "TS.CREATE", f"ts_cross_{i}", "LABELS", "k", f"cross_val_{i}"
            )
        result = self._stats(3)
        by_ref_values = {_parse_top_k_entry(e)["value"] for e in result[4]}
        by_size_values = {_parse_top_k_entry(e)["value"] for e in result[5]}
        # Both sets must be non-empty and contain only strings
        assert all(isinstance(v, str) for v in by_ref_values | by_size_values)


def _parse_bucket_stats(bucket: list) -> dict:
    """Parse a flat 12-element BucketStats array into a dict."""
    assert len(bucket) == 12, f"Expected 12 elements in BucketStats, got {len(bucket)}: {bucket}"
    floats = {"avgSize", "avgAllocated"}
    parsed = {}
    for i in range(0, len(bucket), 2):
        key = bucket[i].decode() if isinstance(bucket[i], bytes) else bucket[i]
        parsed[key] = float(bucket[i + 1]) if key in floats else int(bucket[i + 1])
    return parsed


def _parse_memory_savings(result: list) -> dict:
    """Parse the flat 18-element MemorySavings array (result[3]) into a dict. Each `*Human`
    field is checked against the byte count it renders and kept as a str."""
    savings = result[3]
    assert len(savings) == 18, f"Expected 18 elements in MemorySavings, got {len(savings)}"
    floats = {"memorySavedPct", "storageSavedPct"}
    parsed = {}
    for i in range(0, len(savings), 2):
        key = savings[i].decode()
        if key.endswith("Human"):
            parsed[key] = savings[i + 1].decode()
        else:
            parsed[key] = float(savings[i + 1]) if key in floats else int(savings[i + 1])
    for key, value in parsed.items():
        if key.endswith("Human"):
            assert value == bytes_to_human(parsed[key[:-len("Human")]]), key
    return parsed


class TestStringPoolStatsLargeScale(ValkeyTimeSeriesTestCaseDebugMode):
    """Large-scale top-k and memory-savings tests for STRINGPOOLSTATS."""

    # Number of series / unique label values used throughout these tests.
    NUM_SERIES = 200
    # How many distinct label values are shared across all series (drives ref counts up).
    NUM_SHARED_VALUES = 5
    # k used for top-k requests.
    K = 10

    def _stats(self, k: int) -> list:
        return self.client.execute_command("TS._DEBUG", "STRINGPOOLSTATS", str(k))

    def _setup_large_pool(self):
        """
        Create NUM_SERIES time-series so that:
        - 'region' label cycles over NUM_SHARED_VALUES values  → high ref counts
        - 'uid'    label is unique per series                  → large pool size
        - 'descr'  label has a long value on every 10th series → large strings in pool
        """
        shared_regions = [f"large_region_{r}" for r in range(self.NUM_SHARED_VALUES)]
        for i in range(self.NUM_SERIES):
            region = shared_regions[i % self.NUM_SHARED_VALUES]
            uid = f"large_uid_{i:04d}"
            labels = ["region", region, "uid", uid]
            if i % 10 == 0:
                # Long unique description to populate top-k-by-size
                labels += ["descr", f"large_description_series_{i:04d}_" + "x" * 30]
            self.client.execute_command("TS.CREATE", f"ts_large_{i}", "LABELS", *labels)

    # ── top-k correctness at scale ────────────────────────────────────────────

    def test_large_topk_by_ref_returns_exactly_k(self):
        self._setup_large_pool()
        result = self._stats(self.K)
        by_ref = [_parse_top_k_entry(e) for e in result[4]]
        assert len(by_ref) == self.K, f"Expected {self.K} entries, got {len(by_ref)}"

    def test_large_topk_by_size_returns_exactly_k(self):
        self._setup_large_pool()
        result = self._stats(self.K)
        by_size = [_parse_top_k_entry(e) for e in result[5]]
        assert len(by_size) == self.K, f"Expected {self.K} entries, got {len(by_size)}"

    def test_large_topk_by_ref_sorted_descending(self):
        self._setup_large_pool()
        result = self._stats(self.K)
        ref_counts = [_parse_top_k_entry(e)["refCount"] for e in result[4]]
        assert ref_counts == sorted(ref_counts, reverse=True), (
            f"top_k_by_ref not sorted descending: {ref_counts}"
        )

    def test_large_topk_by_size_sorted_descending(self):
        self._setup_large_pool()
        result = self._stats(self.K)
        sizes = [_parse_top_k_entry(e)["bytes"] for e in result[5]]
        assert sizes == sorted(sizes, reverse=True), (
            f"top_k_by_size not sorted descending: {sizes}"
        )

    def test_large_topk_by_ref_top_entries_are_shared_region_labels(self):
        """The most-referenced strings must be the shared region label values."""
        self._setup_large_pool()
        result = self._stats(self.K)
        top_values = [_parse_top_k_entry(e)["value"] for e in result[4]]

        expected = {f"region=large_region_{r}" for r in range(self.NUM_SHARED_VALUES)}
        actual = set(top_values)

        missing = expected - actual
        assert not missing, (
            f"Missing shared region labels from top-k by ref. Missing={sorted(missing)} "
            f"TopValues={top_values}"
        )

    def test_large_topk_by_ref_top_entry_ref_count_reflects_sharing(self):
        """The highest ref count must be >= NUM_SERIES / NUM_SHARED_VALUES."""
        self._setup_large_pool()
        result = self._stats(self.K)
        top_ref_count = _parse_top_k_entry(result[4][0])["refCount"]
        min_expected = self.NUM_SERIES // self.NUM_SHARED_VALUES
        assert top_ref_count >= min_expected, (
            f"Top refCount {top_ref_count} < expected minimum {min_expected}"
        )

    def test_large_topk_by_size_top_entries_are_long_descriptions(self):
        """Long 'descr' label values must dominate the top-k-by-size list."""
        self._setup_large_pool()
        result = self._stats(self.K)
        by_size = [_parse_top_k_entry(e) for e in result[5]]

        # Every long description is > 40 bytes; uid / region labels are < 20 bytes.
        assert by_size[0]["bytes"] > 40, (
            f"Expected a long description at position 0, got {by_size[0]}"
        )

    def test_large_topk_all_entry_fields_valid(self):
        """Every entry across both top-k lists must have internally consistent fields."""
        self._setup_large_pool()
        result = self._stats(self.K)
        for entry_raw in result[4] + result[5]:
            e = _parse_top_k_entry(entry_raw)
            assert isinstance(e["value"], str) and len(e["value"]) > 0
            assert e["bytes"] == len(e["value"].encode()), (
                f"bytes field mismatch for '{e['value']}': "
                f"reported {e['bytes']}, actual {len(e['value'].encode())}"
            )
            assert e["allocated"] >= e["bytes"], (
                f"allocated ({e['allocated']}) < bytes ({e['bytes']}) for '{e['value']}'"
            )
            assert e["refCount"] >= 1

    # ── memory savings assertions ─────────────────────────────────────────────

    def test_memory_savings_structure(self):
        self._setup_large_pool()
        result = self._stats(self.K)
        savings = _parse_memory_savings(result)
        assert list(savings.keys()) == [
            "memorySavedBytes",
            "memorySavedBytesHuman",
            "memorySavedPct",
            "holders",
            "holderSlotBytes",
            "holderSlotBytesHuman",
            "totalStorageBytes",
            "totalStorageBytesHuman",
            "storageSavedPct",
        ], f"Unexpected keys: {savings.keys()}"

    def test_holder_slots_are_eight_bytes_each(self):
        """Every live reference pays for one pointer-sized slot, shared bytes or not."""
        self._setup_large_pool()
        result = self._stats(self.K)
        savings = _parse_memory_savings(result)
        assert savings["holders"] > 0, "Expected live holders after creating series"
        assert savings["holderSlotBytes"] == savings["holders"] * 8, (
            f"holderSlotBytes {savings['holderSlotBytes']} != 8 bytes x "
            f"{savings['holders']} holders"
        )

    def test_total_storage_is_pool_plus_slots(self):
        """totalStorageBytes must account for the slots as well as the pool."""
        self._setup_large_pool()
        result = self._stats(self.K)
        savings = _parse_memory_savings(result)
        pool_allocated = _parse_bucket_stats(result[0])["allocated"]
        assert savings["totalStorageBytes"] == pool_allocated + savings["holderSlotBytes"], (
            f"totalStorageBytes {savings['totalStorageBytes']} != pool {pool_allocated} + "
            f"slots {savings['holderSlotBytes']}"
        )

    def test_storage_saved_pct_trails_pool_only_pct(self):
        """
        The slot each holder keeps either way is in the denominator of storageSavedPct and
        not in memorySavedPct, so the honest figure can never be the higher of the two.
        """
        self._setup_large_pool()
        result = self._stats(self.K)
        savings = _parse_memory_savings(result)
        assert 0.0 <= savings["storageSavedPct"] <= savings["memorySavedPct"], (
            f"storageSavedPct {savings['storageSavedPct']:.1f}% should trail "
            f"memorySavedPct {savings['memorySavedPct']:.1f}%"
        )

    def test_memory_savings_positive_when_labels_shared(self):
        """Shared label values must produce non-zero savings."""
        self._setup_large_pool()
        result = self._stats(self.K)
        savings = _parse_memory_savings(result)
        assert savings["memorySavedBytes"] > 0, (
            "Expected memorySavedBytes > 0 with shared labels"
        )
        assert savings["memorySavedPct"] > 0.0, (
            "Expected memorySavedPct > 0 with shared labels"
        )

    def test_memory_savings_pct_between_0_and_100(self):
        self._setup_large_pool()
        result = self._stats(self.K)
        savings = _parse_memory_savings(result)
        assert 0.0 <= savings["memorySavedPct"] <= 100.0, (
            f"memorySavedPct out of range: {savings['memorySavedPct']}"
        )

    def test_memory_savings_pct_significant_with_high_sharing(self):
        """
        With NUM_SERIES series sharing only NUM_SHARED_VALUES region labels,
        savings should be substantial (> 30 %).
        """
        self._setup_large_pool()
        result = self._stats(self.K)
        savings = _parse_memory_savings(result)
        assert savings["memorySavedPct"] > 30.0, (
            f"Expected >30% memory savings with high label sharing, "
            f"got {savings['memorySavedPct']:.1f}%"
        )

    def test_memory_savings_zero_when_no_sharing(self):
        """Series with entirely unique labels must report zero savings."""
        for i in range(20):
            self.client.execute_command(
                "TS.CREATE", f"ts_nosave_{i}",
                "LABELS", "uid_nosave", f"nosave_unique_value_{i:04d}"
            )
        result = self._stats(self.K)
        savings = _parse_memory_savings(result)
        assert savings["memorySavedBytes"] == 0, (
            f"Expected memorySavedBytes == 0 with unique-only labels, "
            f"got {savings['memorySavedBytes']}"
        )
        assert savings["memorySavedPct"] == 0.0, (
            f"Expected memorySavedPct == 0.0, got {savings['memorySavedPct']}"
        )

    def test_memory_savings_increases_with_more_sharing(self):
        """Adding more series that share the same label value increases saved bytes."""
        shared = "savings_growth_label"

        # Baseline: a few series sharing the label
        for i in range(5):
            self.client.execute_command(
                "TS.CREATE", f"ts_sg_base_{i}", "LABELS", "k", shared
            )
        baseline = _parse_memory_savings(self._stats(self.K))

        # Add many more series with the same shared label
        for i in range(5, 50):
            self.client.execute_command(
                "TS.CREATE", f"ts_sg_extra_{i}", "LABELS", "k", shared
            )
        after = _parse_memory_savings(self._stats(self.K))

        assert after["memorySavedBytes"] > baseline["memorySavedBytes"], (
            f"Savings did not increase: baseline={baseline['memorySavedBytes']}, "
            f"after={after['memorySavedBytes']}"
        )
        assert after["memorySavedPct"] >= baseline["memorySavedPct"]

    def test_memory_savings_consistent_with_top_k_ref_counts(self):
        """
        The saved bytes reported must be >= the savings implied by the top-k-by-ref
        entries alone (since top-k is only a subset of the full pool).
        """
        self._setup_large_pool()
        result = self._stats(self.K)
        savings = _parse_memory_savings(result)

        # Lower-bound savings from top-k-by-ref entries only
        topk_implied_savings = sum(
            _parse_top_k_entry(e)["allocated"] * (_parse_top_k_entry(e)["refCount"] - 1)
            for e in result[4]
            if _parse_top_k_entry(e)["refCount"] > 1
        )
        assert savings["memorySavedBytes"] >= topk_implied_savings, (
            f"Total savings ({savings['memorySavedBytes']}) < "
            f"implied by top-k entries alone ({topk_implied_savings})"
        )


class TestIndexMemory(ValkeyTimeSeriesTestCaseDebugMode):

    INFO_FIELDS = (
        ('totalBytes', 'ts_index_bytes'),
        ('termsBytes', 'ts_index_terms_bytes'),
        ('postingsBytes', 'ts_index_postings_bytes'),
        ('idToKeyBytes', 'ts_index_id_to_key_bytes'),
        ('bookkeepingBytes', 'ts_index_bookkeeping_bytes'),
        ('terms', 'ts_index_terms'),
        ('series', 'ts_index_series'),
        ('databases', 'ts_index_databases'),
    )
    # The fields that add up across databases; `nodes` stays 1.
    SUMMED_FIELDS = tuple(field for field, _ in INFO_FIELDS)

    @staticmethod
    def index_memory(client, *args):
        flat = client.execute_command('TS._DEBUG', 'INDEXMEMORY', *args)
        return {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}

    @staticmethod
    def populate(client, db, count):
        client.select(db)
        for i in range(count):
            client.execute_command(
                'TS.CREATE', f'idxmem:{db}:{i}', 'LABELS', 'env', f'db{db}', 'uniq', f's{i}')

    def test_alldbs_matches_info_ts_index(self):
        client = self.server.get_new_client()
        empty = self.index_memory(client, 'ALLDBS')
        # An index with no series holds only its empty bookkeeping bitmaps.
        assert empty['series'] == 0 and empty['terms'] == 0
        assert empty['totalBytes'] == empty['bookkeepingBytes']

        self.populate(client, 0, 50)
        self.populate(client, 1, 20)

        reply = self.index_memory(client, 'ALLDBS')
        info = client.execute_command('INFO', 'ts_index')
        for field, info_field in self.INFO_FIELDS:
            assert reply[field] == int(info[info_field]), field
            if field.endswith('Bytes'):
                human = bytes_to_human(reply[field])
                assert reply[field + 'Human'].decode() == human, field
                assert info[info_field + '_human'] == human, info_field
        assert reply['series'] == 70
        assert reply['databases'] == 2
        assert reply['nodes'] == 1
        # CLUSTER is refused on a standalone server, in either order.
        for args in (('ALLDBS', 'CLUSTER'), ('cluster', 'alldbs')):
            with pytest.raises(ResponseError, match="CLUSTER requires cluster mode"):
                client.execute_command('TS._DEBUG', 'INDEXMEMORY', *args)

    def test_defaults_to_the_selected_db(self):
        client = self.server.get_new_client()
        self.populate(client, 0, 50)
        self.populate(client, 1, 20)

        client.select(0)
        db0 = self.index_memory(client)
        client.select(1)
        db1 = self.index_memory(client)
        all_dbs = self.index_memory(client, 'ALLDBS')

        assert (db0['series'], db0['databases']) == (50, 1)
        assert (db1['series'], db1['databases']) == (20, 1)
        for field in self.SUMMED_FIELDS:
            assert db0[field] + db1[field] == all_dbs[field], field

    def test_db_without_an_index_reports_zero(self):
        client = self.server.get_new_client()
        self.populate(client, 0, 5)
        client.select(7)
        reply = self.index_memory(client)
        assert all(reply[field] == 0 for field in self.SUMMED_FIELDS), reply
        # Asking did not create an index there.
        assert self.index_memory(client, 'ALLDBS')['databases'] == 1

    @pytest.mark.parametrize('args', [
        ('CLUSTER', 'extra'),
        ('ALLDBS', 'ALLDBS'),
        ('HASHTAG', ''),
        ('HASHTAG', 'a,,b'),
        ('NODES',),
    ])
    def test_rejects_bad_arguments(self, args):
        client = self.server.get_new_client()
        with pytest.raises(ResponseError):
            client.execute_command('TS._DEBUG', 'INDEXMEMORY', *args)

    @pytest.mark.parametrize('args', [
        ('CLUSTER', 'CLUSTER'),
        ('LOCAL', 'CLUSTER'),
        ('PRIMARY', 'LOCAL'),
        ('ALLDBS', 'PRIMARY', 'HASHTAG', 'a'),
    ])
    def test_rejects_a_second_target(self, args):
        client = self.server.get_new_client()
        with pytest.raises(ResponseError, match="only one node target"):
            client.execute_command('TS._DEBUG', 'INDEXMEMORY', *args)

    @pytest.mark.parametrize('args', [
        ('HASHTAG',),
        ('HASHTAG', 'ALLDBS'),
        ('hashtag', 'alldbs'),
        ('HASHTAG', 'LOCAL'),
        ('ALLDBS', 'HASHTAG', 'CLUSTER'),
    ])
    def test_hashtag_value_is_never_an_option_keyword(self, args):
        """`HASHTAG ALLDBS` is a missing tag; it must not hash "ALLDBS" and drop the option"""
        client = self.server.get_new_client()
        with pytest.raises(ResponseError, match="missing HASHTAG argument"):
            client.execute_command('TS._DEBUG', 'INDEXMEMORY', *args)

    def test_local_target_answers_alone(self):
        client = self.server.get_new_client()
        self.populate(client, 0, 50)
        self.populate(client, 1, 20)
        client.select(0)
        assert self.index_memory(client, 'LOCAL') == self.index_memory(client)
        assert self.index_memory(client, 'local', 'alldbs') == self.index_memory(client, 'ALLDBS')

    @pytest.mark.parametrize('args, keyword', [
        (('PRIMARY',), 'PRIMARY'),
        (('ALLDBS', 'primary'), 'PRIMARY'),
        (('HASHTAG', 'a,b'), 'HASHTAG'),
        (('HASHTAG', 'a', 'ALLDBS'), 'HASHTAG'),
    ])
    def test_cluster_targets_need_cluster_mode(self, args, keyword):
        """The refusal names the keyword that was given, not CLUSTER"""
        client = self.server.get_new_client()
        with pytest.raises(ResponseError, match=f"{keyword} requires cluster mode"):
            client.execute_command('TS._DEBUG', 'INDEXMEMORY', *args)


class TestDebugMetrics(ValkeyTimeSeriesTestCaseDebugMode):
    """TS._DEBUG METRICS: the module metrics registries."""

    SECTIONS = ['asm', 'chunk', 'clustermap', 'exec', 'fanout', 'index_reconciliation', 'promql',
                'rdb', 'blocked_read', 'string_interning', 'task']
    # Within a section, metrics are sorted by family name (a counter's name before `_total`).
    RDB_METRICS = ['rdb_load_failures_total', 'rdb_load_repairs_total',
                   'rdb_load_tolerated_total', 'rdb_loads_total',
                   'rdb_save_failures_total', 'rdb_saves_total']
    EXEC_METRICS = ['exec_analysis_queued', 'exec_analysis_rejected_total', 'exec_analysis_running',
                    'exec_fanout_queued', 'exec_fanout_rejected_total', 'exec_fanout_reply_queued',
                    'exec_fanout_reply_rejected_total', 'exec_fanout_reply_running', 'exec_fanout_running',
                    'exec_mrange_queued', 'exec_mrange_rejected_total', 'exec_mrange_running']
    TASKS = ['retention_trim', 'tombstone_sweep', 'optimize_index', 'measure_index_memory']
    ASM_TASKS = ['optimize']
    TASK_FIELDS = ('started_total', 'completed_total', 'skipped_inflight_total',
                   'spawn_failures_total', 'running', 'duration_seconds',
                   'last_completed_timestamp_seconds')
    HISTOGRAMS = {'fanout_duration_seconds'} | {
        f'task_{task}_duration_seconds' for task in TASKS
    } | {f'asm_{task}_duration_seconds' for task in ASM_TASKS} | {
        'index_reconciliation_duration_seconds'} | {
        f'promql_{name}_seconds' for name in ('queue_wait', 'parse_duration', 'eval_duration')}
    DOUBLE_GAUGES = {'clustermap_refresh_interval_seconds',
                     'clustermap_age_seconds'}
    DURATION_BUCKETS = 24

    @classmethod
    def section_of(cls, name):
        """The longest section name `name` starts with: `string_interning` has a `_` of its own."""
        return max((s for s in cls.SECTIONS if name.startswith(s + '_')), key=len)

    @staticmethod
    def family(name):
        name = name.removesuffix('_human')
        return name[:-len('_total')] if name.endswith('_total') else name

    @staticmethod
    def histogram(value):
        """Parses a histogram reply. Doubles arrive as bulk strings over RESP2."""
        fields = {value[i].decode(): value[i + 1] for i in range(0, len(value), 2)}
        assert sorted(fields) == ['buckets', 'count', 'sum'], fields
        return {
            'count': fields['count'],
            'sum': float(fields['sum']),
            'buckets': [(float(le), count) for le, count in fields['buckets']],
        }

    def test_reports_sections_in_order_and_metrics_by_name(self):
        names = list(self.debug_metrics())
        sections = [self.section_of(name) for name in names]
        assert sorted(set(sections), key=sections.index) == self.SECTIONS
        assert sections == sorted(sections, key=self.SECTIONS.index), 'a section is split'
        for section in self.SECTIONS:
            families = [self.family(n) for n in names if self.section_of(n) == section]
            assert families == sorted(families), section

    def test_section_filter(self):
        assert list(self.debug_metrics('rdb')) == self.RDB_METRICS
        assert list(self.debug_metrics('EXEC')) == self.EXEC_METRICS
        for section in self.SECTIONS:
            names = list(self.debug_metrics(section))
            assert names and all(n.startswith(section + '_') for n in names), section
        # Request order and repeats don't change the reply.
        assert list(self.debug_metrics('exec', 'rdb', 'exec')) == self.EXEC_METRICS + self.RDB_METRICS

    def test_unknown_section_lists_valid_ones(self):
        with pytest.raises(ResponseError,
                           match="unknown METRICS section 'bogus'.*asm, chunk, clustermap, exec, fanout, index_reconciliation, promql, rdb, blocked_read, string_interning, task"):
            self.client.execute_command('TS._DEBUG', 'METRICS', 'rdb', 'bogus')

    def test_string_interning(self):
        before = self.debug_metrics('string_interning')
        assert list(before) == ['string_interning_bytes', 'string_interning_bytes_human',
                                'string_interning_strings']
        for i in range(20):
            self.client.execute_command('TS.CREATE', f'intern:{i}', 'LABELS', 'uniq', f'never_seen_{i}')
        after = self.debug_metrics('string_interning')
        assert after['string_interning_strings'] >= before['string_interning_strings'] + 20
        assert after['string_interning_bytes'] > before['string_interning_bytes']

    @pytest.mark.parametrize('section', ['rdb', 'blocked_read', 'string_interning', 'task', 'asm',
                                         'index_reconciliation', 'chunk'])
    def test_info_mirrors_the_section(self, section):
        """`INFO ts_<section>` carries the section's counters and gauges (and `_human` twins)
        under the same names with a `ts_` prefix; INFO has no shape for a histogram."""
        stats = [name for name in self.debug_metrics(section) if name not in self.HISTOGRAMS]
        info = self.client.execute_command('INFO', f'ts_{section}')
        assert [name.removeprefix('ts_') for name in info] == stats

    def test_value_types(self):
        stats = self.debug_metrics()
        for name, value in stats.items():
            if name.endswith('_human'):
                assert value.decode() == bytes_to_human(stats[name.removesuffix('_human')]), name
            elif name in self.HISTOGRAMS:
                self.histogram(value)
            elif name in self.DOUBLE_GAUGES:
                float(value)
            else:
                assert isinstance(value, int), (name, value)
                assert value >= 0, (name, value)
        # Nothing has been sent to any lane, and a standalone server never fans out or
        # builds a cluster map.
        assert stats['exec_fanout_rejected_total'] == 0
        assert stats['exec_fanout_reply_rejected_total'] == 0
        assert stats['exec_analysis_rejected_total'] == 0
        for name, value in stats.items():
            if name.startswith('fanout_') and name not in self.HISTOGRAMS:
                assert value == (b'0B' if name.endswith('_human') else 0), name
        assert self.histogram(stats['fanout_duration_seconds'])['count'] == 0
        assert float(stats['clustermap_age_seconds']) == -1
        assert float(stats['clustermap_refresh_interval_seconds']) == 0

    def test_fanout_metrics_cover_every_error_kind(self):
        stats = self.debug_metrics('fanout')
        errors = [n for n in stats
                  if n.startswith('fanout_errors_') and n != 'fanout_errors_total']
        assert len(errors) == 16, errors
        assert stats['fanout_errors_total'] == sum(stats[n] for n in errors)
        assert 'fanout_errors_timeout_total' in errors
        assert 'fanout_errors_database_swapped_total' in errors
        assert 'fanout_errors_key_permissions_total' in errors
        assert 'fanout_errors_query_limit_total' in errors

    def test_asm_section(self):
        """The ASM optimize task carries the full task lifecycle under `asm_`, next to its work
        counter. A standalone server never migrates slots, so everything is zero."""
        stats = self.debug_metrics('asm')
        expected = {f'asm_{task}_{suffix}' for task in self.ASM_TASKS for suffix in self.TASK_FIELDS}
        expected |= {'asm_keys_published_total'}
        assert set(stats) == expected
        for name, value in stats.items():
            if name in self.HISTOGRAMS:
                assert self.histogram(value)['count'] == 0, name
            else:
                assert value == 0, name

    def test_task_lifecycle_and_progress_metrics(self):
        stats = self.debug_metrics('task')
        for task in self.TASKS:
            for suffix in self.TASK_FIELDS:
                assert f'task_{task}_{suffix}' in stats
        assert not any(name.startswith(('task_asm_', 'task_post_migration_')) for name in stats), \
            'ASM tasks report in the asm section'
        # Tick zero schedules all four periodic tasks, so no long cron interval is needed.
        def completed():
            values = self.debug_metrics('task')
            return values['task_trim_unused_dbs_passes_total'] > 0 and all(
                values[f'task_{task}_completed_total'] > 0
                and values[f'task_{task}_last_completed_timestamp_seconds'] > 0
                for task in ('retention_trim', 'tombstone_sweep', 'optimize_index'))
        wait_for_true(completed)
        stats = self.debug_metrics('task')
        for task in ('retention_trim', 'tombstone_sweep', 'optimize_index'):
            assert stats[f'task_{task}_last_completed_timestamp_seconds'] > 0
            assert self.histogram(stats[f'task_{task}_duration_seconds'])['count'] > 0
        # Empty-db cleanup is not a lifecycle task: only its pass and removal counts. It runs
        # inline on the main thread, where every reader runs too, so it has no running gauge.
        trim_dbs = sorted(n for n in stats if n.startswith('task_trim_unused_dbs_'))
        assert trim_dbs == ['task_trim_unused_dbs_passes_total', 'task_trim_unused_dbs_removed_total']
        assert 'task_retention_trim_samples_deleted_total' in stats
        assert 'task_tombstones_retired_total' in stats
        # Counts passes of every cleanup path, so it carries no task identity.
        assert 'task_tombstone_passes_completed_total' in stats
        assert 'task_tombstone_sweep_passes_completed_total' not in stats
        # No name from before the renames survives (`task_trim_unused_dbs_*` is not one).
        retired = ('task_stale_ids', 'task_retention_sweep', 'task_retention_full_sweep',
                   'task_tombstone_full_sweep')
        assert not any(name.startswith(retired) for name in stats)
        assert not any(name.startswith('task_trim_') and not name.startswith('task_trim_unused_dbs_')
                       for name in stats)
        assert 'task_optimize_index_passes_completed_total' in stats

    def test_index_reconciliation_section(self):
        """The section is one task, so its lifecycle metrics carry no task name; nothing about
        it is left in `task`."""
        stats = self.debug_metrics('index_reconciliation')
        assert set(stats) == {f'index_reconciliation_{suffix}' for suffix in self.TASK_FIELDS}
        assert not any('reconcil' in name for name in self.debug_metrics('task'))

    def reconciliation_finished(self, before):
        values = self.debug_metrics('index_reconciliation')
        return (values['index_reconciliation_completed_total']
                > before['index_reconciliation_completed_total']
                and values['index_reconciliation_running'] == 0)

    def test_index_reconciliation_lifecycle_on_digest_fast_path(self):
        self.client.execute_command('TS.CREATE', 'task:keep', 'LABELS', 'service', 'api')
        before = self.debug_metrics('index_reconciliation')
        self.client.execute_command('DEBUG', 'RELOAD')
        wait_for_true(lambda: self.reconciliation_finished(before))
        after = self.debug_metrics('index_reconciliation')
        assert after['index_reconciliation_started_total'] > before['index_reconciliation_started_total']
        assert self.histogram(after['index_reconciliation_duration_seconds'])['count'] > 0

    def test_index_reconciliation_lifecycle_on_dangling_id_sweep(self):
        self.client.execute_command('TS.CREATE', 'task:keep', 'LABELS', 'service', 'api')
        self.client.execute_command('TS.CREATE', 'task:gone', 'LABELS', 'service', 'api')
        self.client.pexpire('task:gone', 1000)
        self.client.save()
        wait_for_true(lambda: self.client.pttl('task:gone') < 0)
        before = self.debug_metrics('index_reconciliation')
        self.client.execute_command('DEBUG', 'RELOAD', 'NOSAVE')
        wait_for_true(lambda: self.reconciliation_finished(before))
        assert self.client.execute_command('TS.QUERYINDEX', 'service=api') == [b'task:keep']

    def test_histogram_shape(self):
        task_duration = lambda: self.histogram(self.debug_metrics('task')['task_retention_trim_duration_seconds'])
        wait_for_true(lambda: task_duration()['count'] > 0)
        hist = task_duration()
        buckets = hist['buckets']
        assert len(buckets) == self.DURATION_BUCKETS
        # Powers of two from 1 us, in seconds.
        for i, (le, _) in enumerate(buckets):
            assert le == pytest.approx((1 << i) / 1e6), (i, le)
        counts = [count for _, count in buckets]
        assert counts == sorted(counts), 'bucket counts must be cumulative'
        # Observations above the last bound make up the difference from count.
        assert counts[-1] <= hist['count']
        assert hist['sum'] >= 0

    def test_reset_starts_counters_and_histograms_over_but_not_gauges(self):
        # The optimizer runs on tick zero and then only every 60 seconds.
        wait_for_true(lambda: self.debug_metrics('task')['task_optimize_index_completed_total'] > 0)
        before = self.debug_metrics('task')
        assert self.client.execute_command('TS._DEBUG', 'METRICS', 'RESET') == b'OK'
        after = self.debug_metrics('task')
        assert after['task_optimize_index_completed_total'] == 0
        assert self.histogram(after['task_optimize_index_duration_seconds'])['count'] == 0
        assert after['task_optimize_index_last_completed_timestamp_seconds'] == (
            before['task_optimize_index_last_completed_timestamp_seconds'])

    def test_reset_takes_no_arguments(self):
        with pytest.raises(ResponseError, match="no further arguments but a node target"):
            self.client.execute_command('TS._DEBUG', 'METRICS', 'RESET', 'rdb')

    def test_verbose(self):
        stats = self.debug_metrics()
        names = [n for n in stats if not n.endswith('_human')]
        entries = self.client.execute_command('TS._DEBUG', 'METRICS', 'VERBOSE')
        assert [e[1].decode() for e in entries] == names
        for entry in entries:
            fields = {entry[i].decode(): entry[i + 1] for i in range(0, len(entry), 2)}
            name = fields['name'].decode()
            # A byte metric renders its value as the flat reply's `<name>_human` entry does.
            if name + '_human' in stats:
                assert list(fields) == ['name', 'section', 'kind', 'value', 'valueHuman',
                                        'description'], name
                assert fields['valueHuman'] == stats[name + '_human'], name
            else:
                assert list(fields) == ['name', 'section', 'kind', 'value', 'description'], name
            section = fields['section'].decode()
            kind = fields['kind'].decode()
            assert name.startswith(section + '_')
            assert kind in ('counter', 'gauge', 'histogram')
            assert name.endswith('_total') == (kind == 'counter'), name
            assert fields['description'], name
            if kind == 'histogram':
                self.histogram(fields['value'])
            elif name in self.DOUBLE_GAUGES:
                float(fields['value'])
            else:
                assert isinstance(fields['value'], int), name

        # VERBOSE combines with a section filter, in either position.
        rdb = self.client.execute_command('TS._DEBUG', 'METRICS', 'verbose', 'rdb')
        assert [e[1].decode() for e in rdb] == self.RDB_METRICS
        assert self.client.execute_command('TS._DEBUG', 'METRICS', 'rdb', 'VERBOSE')[0][1] == b'rdb_load_failures_total'

    def test_cluster_needs_cluster_mode(self):
        # The error names the keyword that was given.
        for args, keyword in ((('CLUSTER',), 'CLUSTER'), (('rdb', 'cluster'), 'CLUSTER'),
                              (('VERBOSE', 'CLUSTER'), 'CLUSTER'), (('RESET', 'CLUSTER'), 'CLUSTER'),
                              (('PRIMARY',), 'PRIMARY'), (('rdb', 'HASHTAG', 'a,b'), 'HASHTAG'),
                              (('RESET', 'primary'), 'PRIMARY'), (('RESET', 'HASHTAG', 'a'), 'HASHTAG')):
            with pytest.raises(ResponseError, match=f"{keyword} requires cluster mode"):
                self.client.execute_command('TS._DEBUG', 'METRICS', *args)

    def test_local_target_reports_this_node(self):
        assert list(self.debug_metrics('LOCAL', 'rdb')) == self.RDB_METRICS
        assert list(self.debug_metrics('rdb', 'local')) == self.RDB_METRICS
        assert self.client.execute_command('TS._DEBUG', 'METRICS', 'RESET', 'LOCAL') == b'OK'

    @pytest.mark.parametrize('args', [
        ('CLUSTER', 'CLUSTER'),
        ('LOCAL', 'CLUSTER'),
        ('PRIMARY', 'HASHTAG', 'a'),
        ('rdb', 'LOCAL', 'VERBOSE', 'primary'),
    ])
    def test_rejects_a_second_target(self, args):
        """The second target is reported as such, not as an unknown METRICS section"""
        with pytest.raises(ResponseError, match="only one node target") as err:
            self.client.execute_command('TS._DEBUG', 'METRICS', *args)
        assert 'unknown METRICS section' not in str(err.value)

    @pytest.mark.parametrize('args', [
        ('HASHTAG',),
        ('rdb', 'HASHTAG', ''),
        ('HASHTAG', 'VERBOSE'),
        ('hashtag', 'verbose', 'rdb'),
        ('HASHTAG', 'CLUSTER'),
        ('rdb', 'HASHTAG', 'RESET'),
    ])
    def test_hashtag_value_is_never_an_option_keyword(self, args):
        """`HASHTAG VERBOSE` is a missing tag; it must not hash "VERBOSE" and drop the option"""
        with pytest.raises(ResponseError, match="missing HASHTAG argument"):
            self.client.execute_command('TS._DEBUG', 'METRICS', *args)

    def test_reset_takes_only_a_target(self):
        for args in (('CLUSTER', 'CLUSTER'), ('LOCAL', 'rdb')):
            with pytest.raises(ResponseError, match="no further arguments but a node target"):
                self.client.execute_command('TS._DEBUG', 'METRICS', 'RESET', *args)

    def test_inflight_is_empty_on_a_standalone_server(self):
        assert self.client.execute_command('TS._DEBUG', 'INFLIGHT') == []

    def test_inflight_takes_no_arguments(self):
        with pytest.raises(ResponseError):
            self.client.execute_command('TS._DEBUG', 'INFLIGHT', 'extra')
