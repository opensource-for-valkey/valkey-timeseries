import pytest
from valkey import ResponseError
from valkeytestframework.util.waiters import *
from valkeytestframework.conftest import resource_port_tracker
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase
from common import LabelSearchResponse, LabelValue


class TestTsLabelNames(ValkeyTimeSeriesTestCaseBase):

    def setup_test_data(self, client):
        """Create a set of time series with different label combinations for testing"""
        # Create multi series with various labels
        client.execute_command('TS.CREATE', 'ts1', 'LABELS', 'name', 'cpu', 'type', 'usage', 'node', 'node1', "ts1",
                               "1")
        client.execute_command('TS.CREATE', 'ts2', 'LABELS', 'name', 'cpu', 'type', 'usage', 'node', 'node2', "ts2",
                               "1")
        client.execute_command('TS.CREATE', 'ts3', 'LABELS', 'name', 'memory', 'type', 'usage', 'node', 'node1', "ts3",
                               "1")
        client.execute_command('TS.CREATE', 'ts4', 'LABELS', 'name', 'memory', 'type', 'usage', 'node', 'node2', "ts4",
                               "1")
        client.execute_command('TS.CREATE', 'ts5', 'LABELS', 'name', 'cpu', 'type', 'temperature', 'node', 'node1',
                               "ts5", "1")
        client.execute_command('TS.CREATE', 'ts6', 'LABELS', 'name', 'cpu', 'node', 'node3', "ts6",
                               "1")  # No type label
        client.execute_command('TS.CREATE', 'ts7', 'LABELS', 'name', 'disk', 'type', 'usage', 'node', 'node3', "ts7",
                               "1")
        client.execute_command('TS.CREATE', 'ts8', 'LABELS', 'type', 'usage', "ts8", "1")  # No name label
        client.execute_command('TS.CREATE', 'ts9', 'LABELS', 'location', 'datacenter', 'rack', 'rack1', "ts9",
                               "1")  # Different labels

    def exec_sorted_values(self, *args):
        """Helper method to execute a command and return a LabelValuesResponse"""
        result = self.client.execute_command('TS.LABELNAMES', *args)
        result = LabelSearchResponse.parse(result)
        values = sorted([lv.value for lv in result.results])
        return values

    def test_labelnames_with_filter(self):
        """Test TS.LABELNAMES with FILTER parameter"""
        self.setup_test_data(self.client)

        # Get label names for CPU series
        result = self.exec_sorted_values('FILTER', 'name=cpu')
        assert result == [b'name', b'node', b'ts1', b'ts2', b'ts5', b'ts6', b'type']

        # Get label names for node1 series
        result = self.exec_sorted_values('FILTER', 'node=node1')
        assert result == [b'name', b'node', b'ts1', b'ts3', b'ts5', b'type']

    def test_labelnames_with_multiple_filters(self):
        """Test TS.LABELNAMES with multiple filter conditions"""
        self.setup_test_data(self.client)

        # Get label names for CPU usage series
        result = self.exec_sorted_values('FILTER', 'name=cpu', 'type=usage')
        assert result == [b'name', b'node', b'ts1', b'ts2', b'type']

        # Get label names for series with location label
        result = self.exec_sorted_values('FILTER', 'location=datacenter')
        assert result == [b'location', b'rack', b'ts9']

    def test_labelnames_with_regex_filters(self):
        """Test TS.LABELNAMES with regex filter expressions"""
        self.setup_test_data(self.client)

        # Get label names for series where name matches regex
        result = self.exec_sorted_values('FILTER', 'name=~"c.*"')
        assert result == [b'name', b'node', b'ts1', b'ts2', b'ts5', b'ts6', b'type']

        # Get label names for series where node matches a pattern
        result = self.exec_sorted_values('FILTER', 'node=~"node[12]"')
        assert result == [b'name', b'node', b'ts1', b'ts2', b'ts3', b'ts4', b'ts5', b'type']

    def test_labelnames_with_time_range(self):
        """Test TS.LABELNAMES with time range filters"""
        self.setup_test_data(self.client)

        now = 1000

        # From setup_test_data, these series have name=cpu:
        # ts1: name=cpu, node=node1, type=user
        # ts2: name=cpu, node=node1, type=system
        # ts5: name=cpu, node=node2, type=user
        # ts6: name=cpu, node=node2, type=system

        # Add samples at different timestamps to series with name=cpu
        self.client.execute_command('TS.ADD', 'ts1', now, 10)
        self.client.execute_command('TS.ADD', 'ts2', now + 100, 20)
        self.client.execute_command('TS.ADD', 'ts5', now + 200, 30)
        self.client.execute_command('TS.ADD', 'ts6', now + 500, 40)

        # Query from timestamp 150 onwards - should only include ts5 and ts6
        # (ts1 at now=1000, ts2 at now+100=1100, ts5 at now+200=1200, ts6 at now+500=1500)
        result = self.exec_sorted_values('FILTER_BY_RANGE', now + 150, "+", 'FILTER', 'name=cpu')

        # Should return label names from ts5 (now+200) and ts6 (now+500)
        assert b'name' in result
        assert b'node' in result
        assert b'type' in result
        assert b'ts5' in result
        assert b'ts6' in result

        # Verify we're not getting labels from series outside the range
        # Both ts5 and ts6 have node=node2, so we should see that
        assert len(result) == 5  # name, node, ts5, ts6, type

        # Query with both START and END - should only include ts2 and ts5
        result = self.exec_sorted_values('FILTER_BY_RANGE', now + 50, now + 250, 'FILTER', 'name=cpu')

        # Should return labels from ts2 (now+100) and ts5 (now+200)
        assert b'name' in result
        assert b'node' in result
        assert b'type' in result
        assert b'ts2' in result
        assert b'ts5' in result
        assert len(result) == 5

        # Query that matches only one series
        result = self.exec_sorted_values('FILTER_BY_RANGE', now + 400, "+", 'FILTER', 'name=cpu')

        # Should only include ts6 (now+500)
        assert b'name' in result
        assert b'node' in result
        assert b'ts6' in result
        assert len(result) == 3

        # Test negative date range filtering with NOT
        # Exclude ts1 (now) and ts2 (now+100) - should return ts5 and ts6
        result = self.exec_sorted_values('FILTER_BY_RANGE', 'NOT', now, now + 150, 'FILTER', 'name=cpu')
        assert b'name' in result
        assert b'node' in result
        assert b'ts5' in result
        assert b'ts6' in result
        assert b'ts1' not in result
        assert b'ts2' not in result
        assert len(result) == 5  # name, node, ts5, ts6, type

        # Exclude middle series (ts2 and ts5) - should return ts1 and ts6
        result = self.exec_sorted_values('FILTER_BY_RANGE', 'NOT', now + 50, now + 250, 'FILTER', 'name=cpu')
        assert b'name' in result
        assert b'node' in result
        assert b'type' in result
        assert b'ts1' in result
        assert b'ts6' in result
        assert b'ts2' not in result
        assert b'ts5' not in result
        assert len(result) == 5

        # Exclude ts6 (now+500) - should return ts1, ts2, ts5
        result = self.exec_sorted_values('FILTER_BY_RANGE', 'NOT', now + 400, "+", 'FILTER', 'name=cpu')
        assert b'name' in result
        assert b'node' in result
        assert b'type' in result
        assert b'ts1' in result
        assert b'ts2' in result
        assert b'ts5' in result
        assert b'ts6' not in result
        assert len(result) == 6

        # Exclude early data - should only include ts6
        result = self.exec_sorted_values('FILTER_BY_RANGE', 'NOT', "-", now + 250, 'FILTER', 'name=cpu')
        assert b'name' in result
        assert b'node' in result
        assert b'ts6' in result
        assert b'ts1' not in result
        assert b'ts2' not in result
        assert b'ts5' not in result
        assert len(result) == 3

        # Exclude late data (ts6) - should return ts1, ts2, ts5
        result = self.exec_sorted_values('FILTER_BY_RANGE', 'NOT', now + 400, "+", 'FILTER', 'name=cpu')
        assert b'name' in result
        assert b'node' in result
        assert b'type' in result
        assert b'ts1' in result
        assert b'ts2' in result
        assert b'ts5' in result
        assert b'ts6' not in result
        assert len(result) == 6

    def test_labelnames_with_combined_parameters(self):
        """Test TS.LABELNAMES with combined filter and time range parameters"""
        self.setup_test_data(self.client)

        # Add samples with different timestamps
        now = 1000

        # Add samples to different series at different times
        self.client.execute_command('TS.ADD', 'ts1', now, 10)
        self.client.execute_command('TS.ADD', 'ts2', now + 100, 20)
        self.client.execute_command('TS.ADD', 'ts3', now + 200, 30)
        self.client.execute_command('TS.ADD', 'ts9', now + 500, 40)

        # Query with filter and time range
        result = self.exec_sorted_values('FILTER_BY_RANGE', now, now + 150, 'FILTER', 'name=~"c.*"')

        assert result == [b'name', b'node', b'ts1', b'ts2', b'type']

    def test_labelnames_empty_result(self):
        """Test TS.LABELNAMES when no series match the criteria"""
        self.setup_test_data(self.client)

        # Filter that doesn't match any series
        result = self.exec_sorted_values('FILTER', 'nonexistent=value')
        assert result == []

        # Time range that doesn't match any samples
        now = 1000
        self.client.execute_command('TS.ADD', 'ts1', now, 10)
        result = self.exec_sorted_values('FILTER_BY_RANGE', now + 2000, "+", 'FILTER', 'name=cpu')
        assert result == []

    def test_labelnames_with_limit(self):
        """Test TS.LABELNAMES with LIMIT parameter"""
        self.setup_test_data(self.client)

        # Get top 2 label names
        result = self.exec_sorted_values('LIMIT', 2, 'FILTER', 'name=cpu')
        assert len(result) == 2

        # Verify sorted order (alphabetical)
        all_labels = [b'name', b'node', b'ts1', b'ts2', b'ts5', b'ts6', b'type']
        assert result == all_labels[:2]

        expected = all_labels[:5]
        result = self.exec_sorted_values('LIMIT', 5, 'FILTER', 'name=cpu')
        assert result == expected

    def test_labelnames_error_cases(self):
        """Test error conditions for TS.LABELNAMES"""
        self.setup_test_data(self.client)

        # Invalid filter format
        # This is invalid in redis, but this is a valid Prometheus filter (equivalent to {__name__="invalid_filter"})
        # or invalid_filter{}
        # self.verify_error_response(self.client, 'TS.LABELNAMES FILTER invalid_filter',
        #                            "Invalid filter: invalid_filter")

        # Invalid time format
        self.verify_error_response(self.client, 'TS.LABELNAMES FILTER_BY_RANGE invalid_time',
                                   "TSDB: wrong fromTimestamp")

        # Invalid limit format
        self.verify_error_response(self.client, 'TS.LABELNAMES LIMIT invalid_limit',
                                   "TSDB: invalid LIMIT value")

    def test_labelnames_after_series_deletion(self):
        """Test TS.LABELNAMES after deleting time series"""
        self.setup_test_data(self.client)

        # Delete series with unique labels
        self.client.execute_command('DEL', 'ts9')

        # Verify unique labels are no longer returned
        result = self.exec_sorted_values('FILTER', 'location=datacenter')
        assert result == []

    def test_labelnames_with_complex_filters(self):
        """Test TS.LABELNAMES with complex filter combinations"""
        self.setup_test_data(self.client)

        # Complex filter: CPU metrics that are not a usage type
        result = self.exec_sorted_values('FILTER', 'name=cpu', 'type!=usage')

        assert result == [b'name', b'node', b'ts5', b'ts6', b'type']

        # A lone negative regex matcher is unbounded and rejected.
        self.assert_filters_rejected('TS.LABELNAMES', 'FILTER', 'node!~"node[12]"')

        # Complex filter with regex: nodes that don't match the pattern. 'name=~"[a-z]+"' supplies
        # the positive matcher, which also excludes ts8 and ts9 -- neither has a 'name' label.
        result = self.exec_sorted_values('FILTER', 'name=~"[a-z]+"', 'node!~"node[12]"')
        assert result == [b'name', b'node', b'ts6', b'ts7', b'type']

    def test_labelnames_with_empty_database(self):
        """Test TS.LABELNAMES with an empty database"""
        # Ensure that the database is empty
        self.client.execute_command('FLUSHALL')

        # Verify no labels are returned
        result = self.exec_sorted_values('FILTER', 'name=cpu')
        assert result == []

    # -------------------------------------------------------------------------
    # Fuzzy search tests
    # -------------------------------------------------------------------------

    def setup_fuzzy_test_data(self, client):
        """Create series whose label names exercise fuzzy / prefix matching."""
        # label names: metric, metrics, meta, node, node_id, type, team, env
        client.execute_command(
            'TS.CREATE', 'fts1',
            'LABELS',
            'metric', 'cpu',
            'node', 'n1',
            'type', 'gauge',
            'env', 'prod',
        )
        client.execute_command(
            'TS.CREATE', 'fts2',
            'LABELS',
            'metrics', 'disk',
            'node_id', '42',
            'team', 'infra',
            'env', 'staging',
        )
        client.execute_command(
            'TS.CREATE', 'fts3',
            'LABELS',
            'meta', 'extra',
            'node', 'n2',
            'type', 'counter',
        )

    def _exec_fuzzy(self, *args):
        """Run TS.LABELNAMES and return a LabelSearchResponse."""
        raw = self.client.execute_command('TS.LABELNAMES', *args)
        return LabelSearchResponse.parse(raw)

    def test_labelnames_search_exact_term(self):
        """SEARCH with an exact match should return labels that equal (or
        score highly for) the search term."""
        self.setup_fuzzy_test_data(self.client)

        result = self._exec_fuzzy('SEARCH', 'node', 'FILTER', 'env=prod')
        values = [lv.value for lv in result.results]
        # 'node' should be in the results; it is an exact label name in fts1
        assert b'node' in values

    def test_labelnames_search_prefix(self):
        """SEARCH with a prefix should match labels that start with that prefix."""
        self.setup_fuzzy_test_data(self.client)

        # 'met' is a common prefix of 'metric', 'metrics', 'meta'
        result = self._exec_fuzzy('SEARCH', 'met')
        values = [lv.value for lv in result.results]
        # at least one of the 'met*' label names must appear
        assert any(v in values for v in [b'metric', b'metrics', b'meta']), (
            f"Expected at least one 'met*' label name in {values}"
        )

    def test_labelnames_search_unscoped_by_label_name(self):
        """Unscoped SEARCH (no FILTER) should find label names across the entire index."""
        # Create a small set of series with label names that share a common prefix
        self.client.execute_command(
            'TS.CREATE', 'ls1', 'LABELS', 'region', 'us', 'service', 'api'
        )
        self.client.execute_command(
            'TS.CREATE', 'ls2', 'LABELS', 'reg', 'abc', 'region_code', 'us-east'
        )
        self.client.execute_command(
            'TS.CREATE', 'ls3', 'LABELS', 'meta', 'x'
        )

        # Search for the prefix 'reg' without any FILTER — this exercises the unscoped code path
        result = self._exec_fuzzy('SEARCH', 'reg')
        values = [lv.value for lv in result.results]

        # Expect at least one of the label names that start with 'reg' to be present
        assert any(v in values for v in [b'reg', b'region', b'region_code']), (
            f"Expected at least one 'reg*' label name in {values}"
        )

    def test_labelnames_unscoped_no_args(self):
        """TS.LABELNAMES with no arguments should return all label names in the index."""
        # Create series with several distinct label names
        self.client.execute_command('TS.CREATE', 'ua1', 'LABELS', 'aaa', '1', 'bbb', '2')
        self.client.execute_command('TS.CREATE', 'ua2', 'LABELS', 'ccc', '3', 'aaa', '4')

        # Call TS.LABELNAMES with no args (unscoped) and collect sorted values
        result = self.exec_sorted_values()

        # Ensure all label names created are present
        assert b'aaa' in result
        assert b'bbb' in result
        assert b'ccc' in result

    def test_labelnames_search_defaults_to_value_order(self):
        """Without SORTBY, a SEARCH orders by value, as in the Prometheus search API."""
        self.setup_fuzzy_test_data(self.client)

        result = self._exec_fuzzy('SEARCH', 'met', 'INCLUDE_METADATA')
        values = [lv.value for lv in result.results]
        assert values == sorted(values)
        assert set(values) >= {b'meta', b'metric', b'metrics'}

    def test_labelnames_search_sortby_score_returns_highest_scores_first(self):
        """SORTBY score orders by relevance score descending."""
        self.setup_fuzzy_test_data(self.client)

        # 'node' exactly matches the label name 'node'; 'node_id' is close
        result = self._exec_fuzzy(
            'SEARCH', 'node',
            'SORTBY', 'score',
            'INCLUDE_METADATA',
        )
        print(f"SEARCH 'node' results with scores: {[(lv.value, lv.score) for lv in result.results]}")
        assert len(result.results) >= 1
        # Results must be ordered score DESC (each score <= previous)
        scores = [lv.score for lv in result.results if lv.score is not None]
        assert scores == sorted(scores, reverse=True), (
            f"Results not sorted by score desc: {scores}"
        )
        # The exact match 'node' must have the highest score
        top = result.results[0]
        assert top.value == b'node', (
            f"Expected 'node' as top match, got {top.value!r}"
        )

    def test_labelnames_search_include_metadata(self):
        """INCLUDE_METADATA should include score and cardinality fields."""
        self.setup_fuzzy_test_data(self.client)

        result = self._exec_fuzzy(
            'SEARCH', 'type',
            'INCLUDE_METADATA',
        )
        assert len(result.results) >= 1
        for lv in result.results:
            assert lv.score is not None, f"score missing for {lv.value!r}"
            assert lv.cardinality is not None, (
                f"cardinality missing for {lv.value!r}"
            )
            assert isinstance(lv.cardinality, int)
            assert lv.cardinality >= 1

    def test_labelnames_search_fuzz_threshold_strict(self):
        """A high FUZZ_THRESHOLD should restrict results to very close matches."""
        self.setup_fuzzy_test_data(self.client)

        # threshold=99 should only accept near-perfect matches for 'metric'
        result_strict = self._exec_fuzzy(
            'SEARCH', 'metric',
            'THRESHOLD', '99',
        )
        values_strict = {lv.value for lv in result_strict.results}

        # A lenient threshold should return more results
        result_lenient = self._exec_fuzzy(
            'SEARCH', 'metric',
            'THRESHOLD', '50',
        )
        values_lenient = {lv.value for lv in result_lenient.results}

        # Strict should be a subset of (or equal to) lenient results
        assert values_strict.issubset(values_lenient), (
            f"Strict results {values_strict} not a subset of lenient {values_lenient}"
        )

    def test_labelnames_search_algorithm_jarowinkler(self):
        """ALGORITHM jarowinkler should produce results for a close typo."""
        self.setup_fuzzy_test_data(self.client)

        # 'metirc' is a transposition of 'metric' — JaroWinkler handles it well
        result = self._exec_fuzzy(
            'SEARCH', 'metirc',
            'ALGORITHM', 'jarowinkler',
            'THRESHOLD', '50',
        )
        values = [lv.value for lv in result.results]
        assert b'metric' in values or b'metrics' in values, (
            f"Expected 'metric'/'metrics' in JaroWinkler results, got {values}"
        )

    def test_labelnames_search_algorithm_subsequence(self):
        """ALGORITHM subsequence should match labels containing the term
        as a subsequence."""
        self.setup_fuzzy_test_data(self.client)

        # 'nde' is a subsequence of 'node' and 'node_id'
        result = self._exec_fuzzy(
            'SEARCH', 'nde',
            'ALGORITHM', 'subsequence',
            'THRESHOLD', '30',
        )
        values = [lv.value for lv in result.results]
        assert any(v in values for v in [b'node', b'node_id']), (
            f"Expected 'node' or 'node_id' in subsequence results, got {values}"
        )

    def test_labelnames_search_defaults_to_subsequence(self):
        """Without ALGORITHM, SEARCH matches by subsequence, as Prometheus's search does."""
        self.setup_fuzzy_test_data(self.client)

        # 'nde' is not a substring of 'node', only a subsequence.
        default = {lv.value for lv in self._exec_fuzzy('SEARCH', 'nde', 'SORTBY', 'value').results}
        explicit = {lv.value for lv in self._exec_fuzzy(
            'SEARCH', 'nde', 'ALGORITHM', 'subsequence', 'SORTBY', 'value').results}
        assert b'node' in default
        assert default == explicit

        jaro_winkler = {lv.value for lv in self._exec_fuzzy(
            'SEARCH', 'nde', 'ALGORITHM', 'jarowinkler', 'SORTBY', 'value').results}
        assert b'node' not in jaro_winkler

    def _search_scores(self, *args):
        """Run a TS.LABELNAMES search with INCLUDE_METADATA and return (value, score) pairs."""
        result = self._exec_fuzzy(*args, 'INCLUDE_METADATA')
        return [(lv.value, lv.score) for lv in result.results]

    def test_labelnames_search_algorithm_substring(self):
        """ALGORITHM substring accepts only values that contain the term, each scoring 1,
        and ignores THRESHOLD."""
        self.setup_fuzzy_test_data(self.client)

        for threshold in ('0', '100'):
            assert self._search_scores(
                'SEARCH', 'ode', 'ALGORITHM', 'substring', 'THRESHOLD', threshold,
                'SORTBY', 'value',
            ) == [(b'node', 1.0), (b'node_id', 1.0)], threshold

        # 'nde' is a subsequence of 'node' but not a substring, and 'mtric' is only a typo.
        for term in ('nde', 'mtric'):
            assert self._exec_fuzzy(
                'SEARCH', term, 'ALGORITHM', 'substring', 'THRESHOLD', '50',
            ).results == [], term

        # Case matters unless IGNORE_CASE is given.
        assert self._exec_fuzzy('SEARCH', 'NODE', 'ALGORITHM', 'substring').results == []
        assert self._search_scores(
            'SEARCH', 'NODE', 'ALGORITHM', 'substring', 'IGNORE_CASE', 'SORTBY', 'value',
        ) == [(b'node', 1.0), (b'node_id', 1.0)]

    def test_labelnames_search_algorithm_substring_left(self):
        """ALGORITHM substring_left accepts only values that contain the term and scores
        them by where the term starts: 1 for a prefix, down to 0.1 at the far right."""
        self.setup_fuzzy_test_data(self.client)

        def position_score(value, term):
            pos = value.index(term)
            return 1.0 if pos == 0 else 1.0 - 0.9 * pos / (len(value) - len(term))

        names = ['env', 'meta', 'metric', 'metrics', 'node', 'node_id', 'team', 'type']
        expected = sorted(
            ((name.encode(), position_score(name, 'e')) for name in names),
            key=lambda pair: (-pair[1], pair[0]),
        )
        # The threshold is ignored, so 100 accepts every value containing the term.
        actual = self._search_scores(
            'SEARCH', 'e', 'ALGORITHM', 'substring_left', 'THRESHOLD', '100',
            'SORTBY', 'score',
        )
        assert [value for value, _ in actual] == [value for value, _ in expected]
        for (value, score), (_, want) in zip(actual, expected):
            assert score == pytest.approx(want), value

        # No fuzzy match: Jaro-Winkler accepts the typo at 80, substring_left does not.
        assert self._exec_fuzzy(
            'SEARCH', 'mertic', 'ALGORITHM', 'jarowinkler', 'THRESHOLD', '80',
        ).results
        assert self._exec_fuzzy(
            'SEARCH', 'mertic', 'ALGORITHM', 'substring_left', 'THRESHOLD', '80',
        ).results == []

        assert self._search_scores(
            'SEARCH', 'NODE_', 'ALGORITHM', 'SUBSTRING_LEFT', 'IGNORE_CASE',
        ) == [(b'node_id', 1.0)]

    def test_labelnames_search_with_substring(self):
        """Positive SEARCH terms honour the substring algorithms."""
        self.setup_fuzzy_test_data(self.client)

        # 'mta' is a subsequence of 'meta' and 'metric', but not a substring of any name.
        assert self._exec_fuzzy(
            'SEARCH', 'mta AND NOT node', 'ALGORITHM', 'substring',
        ).results == []
        assert self._search_scores(
            'SEARCH', 'met AND NOT ric', 'ALGORITHM', 'substring', 'SORTBY', 'value',
        ) == [(b'meta', 1.0)]

    def test_labelnames_fuzzy_threshold_is_a_whole_percentage(self):
        """THRESHOLD takes a whole percentage in [0, 100]; scores stay in [0.0, 1.0]."""
        self.setup_fuzzy_test_data(self.client)

        for threshold in ('0', '80', '100'):
            result = self._exec_fuzzy(
                'SEARCH', 'metric', 'THRESHOLD', threshold, 'INCLUDE_METADATA',
            )
            assert result.results, threshold
            for lv in result.results:
                assert 0.0 <= lv.score <= 1.0, (threshold, lv.value, lv.score)

        out_of_range = r'TSDB: THRESHOLD must be a whole number in \[0\.\.100\]'
        for threshold in ('0.5', '1.0', '101', '-1', 'high'):
            with pytest.raises(Exception, match=out_of_range):
                self.client.execute_command(
                    'TS.LABELNAMES', 'SEARCH', 'metric', 'THRESHOLD', threshold,
                )

    def test_labelnames_caps_search_terms(self):
        """A SEARCH expression may have at most 32 terms."""
        self.setup_fuzzy_test_data(self.client)

        terms = [f'zz{i}' for i in range(32)]
        terms[0] = 'node'
        result = self._exec_fuzzy('SEARCH', ' OR '.join(terms), 'SORTBY', 'value')
        assert b'node' in [lv.value for lv in result.results]

        with pytest.raises(Exception, match='search expression'):
            self.client.execute_command(
                'TS.LABELNAMES', 'SEARCH', ' OR '.join([*terms, 'extra']),
            )

    def test_labelnames_takes_one_search(self):
        """SEARCH takes one expression, given once; a second argument is not another term."""
        self.setup_fuzzy_test_data(self.client)

        with pytest.raises(Exception, match="TSDB: unrecognized argument 'type'"):
            self.client.execute_command('TS.LABELNAMES', 'SEARCH', 'node', 'type')
        # Two words are not an expression: an operator must join them.
        with pytest.raises(Exception, match='search expression'):
            self.client.execute_command('TS.LABELNAMES', 'SEARCH', 'node type')
        for args in (('SEARCH', 'a', 'SEARCH', 'b'), ('SEARCH', '', 'SEARCH', 'b')):
            with pytest.raises(Exception, match='SEARCH may be given only once'):
                self.client.execute_command('TS.LABELNAMES', *args)

    def test_labelnames_rejects_noop_algorithm(self):
        """`noop` is an internal default, not an ALGORITHM a client may choose."""
        self.setup_fuzzy_test_data(self.client)

        for algorithm in ('noop', 'NOOP', 'bogus'):
            with pytest.raises(Exception, match=f'Unknown search algorithm: {algorithm}'):
                self.client.execute_command(
                    'TS.LABELNAMES', 'SEARCH', 'node',
                    'ALGORITHM', algorithm, 'THRESHOLD', '50',
                )
        # Without a search, the algorithm is still parsed and refused.
        with pytest.raises(Exception, match='Unknown search algorithm: noop'):
            self.client.execute_command('TS.LABELNAMES', 'ALGORITHM', 'noop')

    def test_labelnames_rejects_the_old_search_keywords(self):
        """ALGORITHM replaced FUZZY_ALGORITHM and its FUZZY_ALGO alias, THRESHOLD replaced
        FUZZY_THRESHOLD, and SEARCH replaced SEARCH_EXPR. The old keywords are unknown."""
        self.setup_fuzzy_test_data(self.client)

        for keyword, value in (('FUZZY_ALGORITHM', 'substring'), ('FUZZY_ALGO', 'substring'),
                               ('fuzzy_algorithm', 'substring'), ('FUZZY_THRESHOLD', '50'),
                               ('SEARCH_EXPR', 'node')):
            for args in ((keyword, value, 'SEARCH', 'node'), ('SEARCH', 'node', keyword, value)):
                with pytest.raises(Exception, match=f"TSDB: unrecognized argument '{keyword}'"):
                    self.client.execute_command('TS.LABELNAMES', *args)

    def test_search_may_spell_a_keyword(self):
        """SEARCH's argument is always its expression, so a keyword such as ALGORITHM can be
        searched for."""
        self.client.execute_command(
            'TS.CREATE', 'kw1', 'LABELS', '__name__', 'algorithm', 'algorithm', 'limit', 'x', 'y',
        )

        def values(cmd, *args):
            raw = self.client.execute_command(cmd, *args, 'ALGORITHM', 'substring')
            return {lv.value for lv in LabelSearchResponse.parse(raw).results}

        assert values('TS.LABELNAMES', 'SEARCH', 'algorithm') == {b'algorithm'}
        assert values('TS.LABELNAMES', 'SEARCH', 'ALGORITHM', 'IGNORE_CASE') == {b'algorithm'}
        assert values('TS.LABELVALUES', 'algorithm', 'SEARCH', 'limit') == {b'limit'}
        assert values('TS.METRICNAMES', 'SEARCH', 'algorithm') == {b'algorithm'}
        assert values('TS.LABELNAMES', 'SEARCH', 'x OR algorithm') == {b'x', b'algorithm'}

        # After the expression, ALGORITHM is the option again and takes the next argument as its
        # value.
        with pytest.raises(Exception, match='Unknown search algorithm: x'):
            self.client.execute_command('TS.LABELNAMES', 'SEARCH', 'y', 'algorithm', 'x')
        with pytest.raises(Exception, match='TSDB: missing SEARCH value'):
            self.client.execute_command('TS.LABELNAMES', 'SEARCH')

    def test_labelnames_search_ignore_case(self):
        """IGNORE_CASE true should match label names regardless of case."""
        self.setup_fuzzy_test_data(self.client)

        result_no_ignore = self._exec_fuzzy(
            'SEARCH', 'NODE',
            'THRESHOLD', '90',
        )
        result_ignore = self._exec_fuzzy(
            'SEARCH', 'NODE',
            'IGNORE_CASE', 
            'THRESHOLD', '90',
        )
        values_ignore = [lv.value for lv in result_ignore.results]
        values_no_ignore = [lv.value for lv in result_no_ignore.results]

        # Case-insensitive must find 'node'; case-sensitive may miss it
        assert b'node' in values_ignore, (
            f"'node' not found with IGNORE_CASE true; got {values_ignore}"
        )
        # case-sensitive with all-uppercase 'NODE' should score lower /
        # potentially not match exact label 'node' — it must have fewer
        # high-confidence matches than the case-insensitive search
        assert len(values_ignore) >= len(values_no_ignore)

    def test_labelnames_search_sortby_value(self):
        """SORTBY value ASC should return results in alphabetical order."""
        self.setup_fuzzy_test_data(self.client)

        result = self._exec_fuzzy(
            'SEARCH', 'me',
            'THRESHOLD', '30',
            'SORTBY', 'value', 'ASC',
        )
        values = [lv.value for lv in result.results]
        assert values == sorted(values), (
            f"Results not sorted alphabetically: {values}"
        )

    def test_labelnames_search_sortby_value_desc(self):
        """SORTBY value DESC should return results in reverse alphabetical order."""
        self.setup_fuzzy_test_data(self.client)

        result = self._exec_fuzzy(
            'SEARCH', 'me',
            'THRESHOLD', '30',
            'SORTBY', 'value', 'DESC',
        )
        values = [lv.value for lv in result.results]
        assert values == sorted(values, reverse=True), (
            f"Results not sorted reverse-alphabetically: {values}"
        )

    def test_labelnames_search_sortby_cardinality(self):
        """SORTBY cardinality with INCLUDE_METADATA should order by cardinality."""
        self.setup_fuzzy_test_data(self.client)

        result = self._exec_fuzzy(
            'SEARCH', 'n',
            'THRESHOLD', '10',
            'SORTBY', 'cardinality', 'ASC',
            'INCLUDE_METADATA',
        )
        cards = [lv.cardinality for lv in result.results if lv.cardinality is not None]
        assert cards == sorted(cards), (
            f"Results not sorted by cardinality ASC: {cards}"
        )

    def test_labelnames_search_with_filter(self):
        """SEARCH combined with FILTER should restrict candidates before scoring."""
        self.setup_fuzzy_test_data(self.client)

        # Only fts2 has env=staging; its label names are metrics, node_id, team, env
        result = self._exec_fuzzy(
            'SEARCH', 'node',
            'THRESHOLD', '50',
            'FILTER', 'env=staging',
        )
        values = [lv.value for lv in result.results]
        # 'node_id' is in fts2's labels and should match 'node' fuzzily
        assert b'node_id' in values, (
            f"Expected 'node_id' in results for env=staging search, got {values}"
        )
        # 'node' belongs only to fts1/fts3 which are excluded by the filter
        assert b'node' not in values, (
            f"'node' should be excluded when filtered to env=staging, got {values}"
        )

    def test_labelnames_search_with_limit(self):
        """LIMIT should cap the number of fuzzy-search results returned."""
        self.setup_fuzzy_test_data(self.client)

        result = self._exec_fuzzy(
            'SEARCH', 'e',
            'THRESHOLD', '10',
            'LIMIT', '2',
        )
        assert len(result.results) <= 2, (
            f"Expected at most 2 results with LIMIT 2, got {len(result.results)}"
        )

    def test_labelnames_search_no_match(self):
        """A SEARCH term with zero matching labels should return an empty result."""
        self.setup_fuzzy_test_data(self.client)

        # 'zzzzzzzzz' is very unlikely to match any label name fuzzily at a
        # high threshold
        result = self._exec_fuzzy(
            'SEARCH', 'zzzzzzzzz',
            'THRESHOLD', '99',
        )
        assert result.results == [], (
            f"Expected empty results for nonsense term, got {result.results}"
        )

    def test_labelnames_search_or_terms(self):
        """Terms joined with OR aggregate matches from all terms."""
        self.setup_fuzzy_test_data(self.client)

        # 'node' matches node/node_id; 'type' matches type
        result = self._exec_fuzzy(
            'SEARCH', 'node OR type',
            'THRESHOLD', '80',
            'SORTBY', 'value', 'ASC',
        )
        values = [lv.value for lv in result.results]
        assert b'node' in values, f"'node' not found in multi-term results: {values}"
        assert b'type' in values, f"'type' not found in multi-term results: {values}"

    def test_labelnames_value_order_follows_names_not_index_keys(self):
        """`job2=…` sorts before `job=…` in the index, but `job` before `job2` by name. A value
        order, and the names a LIMIT keeps, must follow the names, scoped or not."""
        self.client.execute_command('TS.CREATE', 's1', 'LABELS',
                                    'job', 'api', 'job2', 'worker', 'scope', 'selected')

        def names(*args):
            parsed = LabelSearchResponse.parse(self.client.execute_command('TS.LABELNAMES', *args))
            return [lv.value for lv in parsed.results], parsed.has_more

        for scope in [(), ('FILTER', 'scope=selected')]:
            assert names(*scope) == ([b'job', b'job2', b'scope'], False)
            assert names('LIMIT', 1, *scope) == ([b'job'], True)
            assert names('SORTBY', 'value', 'DESC', 'LIMIT', 1, *scope) == ([b'scope'], True)
            assert names('SEARCH', 'job', 'SORTBY', 'value', 'ASC', 'LIMIT', 1, *scope) == ([b'job'], True)
            assert names('SEARCH', 'job', 'SORTBY', 'value', 'DESC', 'LIMIT', 1, *scope) == ([b'job2'], True)

    def test_scoped_cardinality_counts_only_selected_series(self):
        """With FILTER, names and values alike count only the selected series that carry them."""
        self.client.execute_command('TS.CREATE', 'picked', 'LABELS', 'job', 'api', 'pick', 'yes')
        self.client.execute_command('TS.CREATE', 'other', 'LABELS', 'job', 'worker')

        names = LabelSearchResponse.parse(self.client.execute_command(
            'TS.LABELNAMES', 'FILTER', 'pick=yes', 'INCLUDE_METADATA'))
        assert {lv.value: lv.cardinality for lv in names.results} == {b'job': 1, b'pick': 1}

        values = LabelSearchResponse.parse(self.client.execute_command(
            'TS.LABELVALUES', 'job', 'FILTER', 'pick=yes', 'INCLUDE_METADATA'))
        assert [(lv.value, lv.cardinality) for lv in values.results] == [(b'api', 1)]

    # -------------------------------------------------------------------------
    # Search expression tests
    # -------------------------------------------------------------------------

    def test_labelnames_search_and_not(self):
        """A SEARCH expression combines terms with AND/OR/NOT."""
        self.setup_fuzzy_test_data(self.client)

        result = self._exec_fuzzy('SEARCH', 'node AND NOT id', 'SORTBY', 'value')
        assert [lv.value for lv in result.results] == [b'node']

        result = self._exec_fuzzy('SEARCH', '(node OR team) AND NOT id', 'SORTBY', 'value')
        assert [lv.value for lv in result.results] == [b'node', b'team']

        result = self._exec_fuzzy('SEARCH', 'met AND NOT (metric OR meta)', 'SORTBY', 'value')
        assert result.results == []

    def test_labelnames_search_expression_defaults_to_value_order(self):
        """Without SORTBY, a SEARCH expression orders by value."""
        self.setup_fuzzy_test_data(self.client)

        result = self._exec_fuzzy('SEARCH', 'metric OR meta', 'INCLUDE_METADATA')
        assert [lv.value for lv in result.results] == [b'meta', b'metric', b'metrics']

        result = self._exec_fuzzy('SEARCH', 'metric OR meta', 'SORTBY', 'score', 'INCLUDE_METADATA')
        scores = [lv.score for lv in result.results]
        assert scores == sorted(scores, reverse=True)

    def test_labelnames_search_expression_ignore_case(self):
        self.setup_fuzzy_test_data(self.client)

        result = self._exec_fuzzy('SEARCH', 'NODE AND NOT ID', 'SORTBY', 'value')
        assert result.results == []

        result = self._exec_fuzzy('SEARCH', 'NODE AND NOT ID', 'IGNORE_CASE', 'SORTBY', 'value')
        assert [lv.value for lv in result.results] == [b'node']

    def test_labelnames_search_expression_errors(self):
        self.setup_fuzzy_test_data(self.client)

        # Every accepting path must require a positive term.
        for expr in ('NOT node', 'node AND', '(node', '   '):
            with pytest.raises(Exception, match='search expression'):
                self.client.execute_command('TS.LABELNAMES', 'SEARCH', expr)

    def test_labelnames_empty_search_is_no_search(self):
        """SEARCH "" is no search, as an empty search is in Prometheus."""
        self.setup_fuzzy_test_data(self.client)

        unfiltered = self._exec_fuzzy('SORTBY', 'value')
        assert self._exec_fuzzy('SEARCH', '', 'SORTBY', 'value').results == unfiltered.results

    def test_label_searches_report_a_selector_parse_error(self):
        """A FILTER that does not parse reports the parser's error, as TS.QUERYINDEX does,
        on every label search command; a filter with no positive matcher keeps its own error."""
        self.setup_test_data(self.client)
        malformed = '{name="cpu"'

        with pytest.raises(ResponseError) as excinfo:
            self.client.execute_command('TS.QUERYINDEX', malformed)
        expected = str(excinfo.value)
        assert 'please provide at least one matcher' not in expected

        for command in (
            ('TS.LABELNAMES',),
            ('TS.LABELVALUES', 'name'),
            ('TS.METRICNAMES',),
        ):
            with pytest.raises(ResponseError) as excinfo:
                self.client.execute_command(*command, 'FILTER', malformed)
            assert str(excinfo.value) == expected, command

            with pytest.raises(ResponseError, match='please provide at least one matcher'):
                self.client.execute_command(*command, 'FILTER', 'name!=cpu')
