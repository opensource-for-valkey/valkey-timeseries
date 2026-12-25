import time
from typing import List

import pytest
from valkey import ResponseError
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import *

from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase, CompactionRule


class TestTSCreateRule(ValkeyTimeSeriesTestCaseBase):
    """Integration tests for TS.CREATERULE command"""

    def create_test_series(self, key: str, **kwargs) -> None:
        """Helper to create a test time series"""
        args = ["TS.CREATE", key]
        for k, v in kwargs.items():
            args.extend([k.upper(), str(v)])
        self.client.execute_command(*args)

    def add_samples(self, key: str, samples: List[tuple]) -> None:
        """Helper to add multiple samples to a series"""
        for timestamp, value in samples:
            self.client.execute_command("TS.ADD", key, timestamp, value)

    def validate_rule_info(self, source_key: str, expected) -> None:
        # Verify rule was created by checking TS.INFO
        info = self.ts_info(source_key)
        assert "rules" in info
        assert len(info["rules"]) == 1
        rule = info["rules"][0]
        assert expected, rule

    def validate_rules_info(self, source_key: str, expected_rules: List[tuple]) -> None:
        """Helper to validate the rules info for a source key"""
        info = self.ts_info(source_key)
        assert "rules" in info
        rules = info["rules"]
        assert len(rules) == len(expected_rules), f"Expected {len(expected_rules)} rules, got {len(rules)}"
        for i, actual in rules:
            expected = expected_rules[i]
            assert expected == actual, f"Rule {i} mismatch: expected {expected}, got {actual}"

    def test_create_rule_basic_success(self):
        """Test basic successful rule creation"""
        source_key = "test:source1"
        dest_key = "test:dest1"

        # Create source and destination series
        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        # Create compaction rule
        result = self.client.execute_command(
            "TS.CREATERULE", source_key, dest_key,
            "AGGREGATION", "avg", "60000"  # 60 second buckets
        )
        assert result == b"OK"
        info = self.ts_info(source_key)
        rules = info["rules"]
        assert len(rules) == 1
        expected_rule = CompactionRule(dest_key, 60000, "avg", None)
        assert expected_rule == rules[0]

    def test_create_rule_between_keys_containing_nul(self):
        """Key names are binary-safe. The rule-graph walk rebuilt each partner's key through a
        C string, so a rule touching a key with a NUL byte aborted the server."""
        src, mid, dst = b"nul:\x00src", b"nul:\x00mid", b"nul:dst\x00"
        for key in (src, mid, dst):
            self.client.execute_command("TS.CREATE", key)
        assert self.client.execute_command("TS.CREATERULE", src, mid, "AGGREGATION", "sum", 10) == b"OK"
        # The second rule walks the chain through `mid`'s back-link to `src`.
        assert self.client.execute_command("TS.CREATERULE", mid, dst, "AGGREGATION", "sum", 20) == b"OK"
        for t, v in [(0, 1), (5, 2), (10, 3), (20, 4), (40, 5)]:
            self.client.execute_command("TS.ADD", src, t, v)
        assert self.client.ping()
        assert self.client.execute_command("TS.RANGE", mid, "-", "+") == [[0, b"3"], [10, b"3"], [20, b"4"]]
        assert self.client.execute_command("TS.RANGE", dst, "-", "+") == [[0, b"6"]]
        # Re-creating the reverse edge is a cycle and must be refused, not crash.
        with pytest.raises(ResponseError):
            self.client.execute_command("TS.CREATERULE", dst, src, "AGGREGATION", "sum", 10)
        assert self.client.ping()

    def test_create_rule_with_align_timestamp(self):
        """Test rule creation with alignment timestamp"""
        source_key = "test:source2"
        dest_key = "test:dest2"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        align_ts = int(time.time() * 1000)
        result = self.client.execute_command(
            "TS.CREATERULE", source_key, dest_key,
            "AGGREGATION", "sum", "30000", str(align_ts)
        )
        assert result == b"OK"

        info = self.ts_info(source_key)
        rules = info["rules"]
        assert len(rules) == 1
        expected_rule = CompactionRule(dest_key, 30000, "sum", align_ts)
        assert expected_rule == rules[0]

    def test_create_rule_various_aggregators(self):
        """Test rule creation with different aggregation types"""
        aggregators = [
            "avg", "sum", "min", "max", "count", "first", "increase", "last",
            "std.p", "std.s", "var.p", "var.s", "range", "rate"
        ]

        for i, agg in enumerate(aggregators):
            source_key = f"test:source_agg_{i}"
            dest_key = f"test:dest_agg_{i}"

            self.create_test_series(source_key)
            self.create_test_series(dest_key)

            result = self.client.execute_command(
                "TS.CREATERULE", source_key, dest_key,
                "AGGREGATION", agg, "60000"
            )
            assert result == b"OK"

            info = self.ts_info(source_key)
            rules = info["rules"]
            assert len(rules) == 1
            expected_rule = CompactionRule(dest_key, 60000, agg, None)
            assert expected_rule == rules[0], f"Failed for aggregator: {agg}"

    def test_create_rule_with_aggregation_filters(self):
        """Test rule creation with filters (if supported)"""
        source_key = "test:source_filters"
        dest_key = "test:dest_filters"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        for agg in ["sum", "count", "all", "any", "none", "share"]:
            key = f"{dest_key}_{agg}"

            self.client.execute_command("TS.CREATE", key, "ENCODING", "COMPRESSED")

            result = self.client.execute_command(
                "TS.CREATERULE", source_key, key,
                "AGGREGATION", f"{agg}<100", "60000"
            )

            assert result == b"OK"

            info = self.ts_info(source_key)
            rules = info["rules"]
            # find the rule we just created
            found = False
            for rule in rules:
                if rule.dest_key == key:
                    found = True
                    break
            assert found, f"Rule for {key} not found"

    def test_create_rule_missing_required_condition(self):
        """Filtered aggregators (countif, sumif, all, any, none, share) require
        an inline op value condition; omitting it is an error."""
        source_key = "test:source_missing_cond"
        dest_key = "test:dest_missing_cond"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        with pytest.raises(ResponseError, match="TSDB: missing condition for aggregator"):
            self.client.execute_command(
                "TS.CREATERULE", source_key, dest_key,
                "AGGREGATION", "countif", "60000"
            )

    def test_create_rule_disallowed_condition(self):
        """Aggregators that don't support conditions (e.g. avg) must not
        carry an inline op value."""
        source_key = "test:source_bad_cond"
        dest_key = "test:dest_bad_cond"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        with pytest.raises(ResponseError, match="TSDB: aggregation type does not support a filter condition"):
            self.client.execute_command(
                "TS.CREATERULE", source_key, dest_key,
                "AGGREGATION", "avg>5", "60000"
            )

    def test_disallow_replace_existing(self):
        """Test replacing an existing rule"""
        source_key = "test:source_replace"
        dest_key = "test:dest_replace"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        # Create an initial rule
        self.client.execute_command(
            "TS.CREATERULE", source_key, dest_key,
            "AGGREGATION", "avg", "60000"
        )

        with pytest.raises(ResponseError, match="TSDB: the destination key already has a src rule"):
            # Try replacing with a different aggregation
            self.client.execute_command(
                "TS.CREATERULE", source_key, dest_key,
                "AGGREGATION", "sum", "30000"
            )

    def test_create_rule_wrong_arity(self):
        """Test error handling for the wrong number of arguments"""
        with pytest.raises(ResponseError, match="wrong number of arguments"):
            self.client.execute_command("TS.CREATERULE")

        with pytest.raises(ResponseError, match="wrong number of arguments"):
            self.client.execute_command("TS.CREATERULE", "key1")

        with pytest.raises(ResponseError, match="wrong number of arguments"):
            self.client.execute_command("TS.CREATERULE", "key1", "key2", "AGGREGATION", "avg")

    def test_create_rule_same_source_dest(self):
        """Test error when source and destination are the same"""
        key = "test:same_key"
        self.create_test_series(key)

        with pytest.raises(ResponseError, match="TSDB: the source key and destination key should be different"):
            self.client.execute_command(
                "TS.CREATERULE", key, key,
                "AGGREGATION", "avg", "60000"
            )

    def test_create_rule_nonexistent_source(self):
        """Test error when the source series doesn't exist"""
        dest_key = "test:dest_nonexist"
        self.create_test_series(dest_key)

        with pytest.raises(ResponseError, match="TSDB: the key does not exist"):
            self.client.execute_command(
                "TS.CREATERULE", "test:nonexistent", dest_key,
                "AGGREGATION", "avg", "60000"
            )

    def test_create_rule_nonexistent_dest(self):
        """Test error when destination series doesn't exist"""
        source_key = "test:source_nonexist"
        self.create_test_series(source_key)

        with pytest.raises(ResponseError, match="TSDB: the key does not exist"):
            self.client.execute_command(
                "TS.CREATERULE", source_key, "test:nonexistent",
                "AGGREGATION", "avg", "60000"
            )

    def test_create_rule_dest_is_compaction(self):
        """Test error when the destination is already a compaction destination"""
        source1_key = "test:source1_comp"
        source2_key = "test:source2_comp"
        dest_key = "test:dest_comp"

        self.create_test_series(source1_key)
        self.create_test_series(source2_key)
        self.create_test_series(dest_key)

        # Create first rule
        self.client.execute_command(
            "TS.CREATERULE", source1_key, dest_key,
            "AGGREGATION", "avg", "60000"
        )

        # Try to create second rule to same destination
        with pytest.raises(ResponseError,
                           match="TSDB: the destination key already has a src rule"):
            self.client.execute_command(
                "TS.CREATERULE", source2_key, dest_key,
                "AGGREGATION", "sum", "60000"
            )

    def test_create_rule_invalid_aggregation_keyword(self):
        """Test error with a missing or invalid AGGREGATION keyword"""
        source_key = "test:source_invalid_agg"
        dest_key = "test:dest_invalid_agg"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        with pytest.raises(ResponseError, match="TSDB: Couldn't parse AGGREGATION"):
            self.client.execute_command(
                "TS.CREATERULE", source_key, dest_key,
                "INVALID", "avg", "60000"
            )

    def test_create_rule_invalid_aggregation_type(self):
        """Test error with an invalid aggregation type"""
        source_key = "test:source_invalid_type"
        dest_key = "test:dest_invalid_type"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        with pytest.raises(ResponseError, match="Unknown aggregation type"):
            self.client.execute_command(
                "TS.CREATERULE", source_key, dest_key,
                "AGGREGATION", "invalid_agg", "60000"
            )

    def test_create_rule_invalid_duration(self):
        """Test error with invalid bucket duration"""
        source_key = "test:source_invalid_dur"
        dest_key = "test:dest_invalid_dur"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        with pytest.raises(ResponseError, match="Couldn't parse AGGREGATION"):
            self.client.execute_command(
                "TS.CREATERULE", source_key, dest_key,
                "AGGREGATION", "avg", "invalid"
            )

        # A non-positive bucket duration is its own error: zero would reach the
        # bucket-boundary modulo in the aggregation iterator, and a rule carries
        # its duration into the RDB.
        for duration in ("-1000", "0"):
            with pytest.raises(ResponseError, match="bucketDuration must be greater than zero"):
                self.client.execute_command(
                    "TS.CREATERULE", source_key, dest_key,
                    "AGGREGATION", "avg", duration
                )

    def test_create_rule_invalid_align_timestamp(self):
        """Test error with invalid alignment timestamp"""
        source_key = "test:source_invalid_align"
        dest_key = "test:dest_invalid_align"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        with pytest.raises(ResponseError, match="Couldn't parse alignTimestamp"):
            self.client.execute_command(
                "TS.CREATERULE", source_key, dest_key,
                "AGGREGATION", "avg", "60000", "invalid_timestamp"
            )

    def test_create_rule_missing_bucket_duration(self):
        """Test error when bucket duration is missing"""
        source_key = "test:source_missing_dur"
        dest_key = "test:dest_missing_dur"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        with pytest.raises(ResponseError, match="wrong number of arguments for 'ts.createrule' command"):
            self.client.execute_command(
                "TS.CREATERULE", source_key, dest_key,
                "AGGREGATION", "avg"
            )

    def test_create_rule_duration_formats(self):
        """Test various duration formats"""
        duration_formats = [
            ("60000", "milliseconds as integer"),
            ("60s", "seconds"),
            ("1m", "minutes"),
            ("1h", "hours"),
            ("1d", "days"),
        ]

        for i, (duration, desc) in enumerate(duration_formats):
            source_key = f"test:source_dur_{i}"
            dest_key = f"test:dest_dur_{i}"

            self.create_test_series(source_key)
            self.create_test_series(dest_key)

            result = self.client.execute_command(
                "TS.CREATERULE", source_key, dest_key,
                "AGGREGATION", "avg", duration
            )
            assert result == b"OK", f"Failed for duration format: {desc}"

    def test_create_rule_functional_verification(self):
        """Test that the rule actually works for aggregation"""
        source_key = "test:source_functional"
        dest_key = "test:dest_functional"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        # Create rule with 1-second buckets
        self.client.execute_command(
            "TS.CREATERULE", source_key, dest_key,
            "AGGREGATION", "avg", "1000"
        )

        # Add some test data
        base_ts = int(time.time() * 1000)
        samples = [
            (base_ts, 10),
            (base_ts + 100, 20),
            (base_ts + 200, 30),
            (base_ts + 1100, 40),  # Next bucket
            (base_ts + 1200, 50),
        ]

        for timestamp, value in samples:
            self.client.execute_command("TS.ADD", source_key, timestamp, value)

        # Verify aggregated data exists in destination
        dest_range = self.client.execute_command("TS.RANGE", dest_key, "-", "+")
        assert len(dest_range) > 0, "Expected aggregated data in destination series"

    def test_create_rule_case_insensitive_aggregator(self):
        """Test that aggregator names are case-insensitive"""
        source_key = "test:source_agg_case"
        dest_key = "test:dest_agg_case"

        self.create_test_series(source_key)
        self.create_test_series(dest_key)

        # Test uppercase aggregator
        result = self.client.execute_command(
            "TS.CREATERULE", source_key, dest_key,
            "AGGREGATION", "AVG", "60000"
        )
        assert result == b"OK"

    MAX_CHAIN = 8

    def chain(self, prefix, rules):
        """`rules` rules in a row: prefix:0 -> prefix:1 -> ... -> prefix:<rules>."""
        keys = [f"{prefix}:{i}" for i in range(rules + 1)]
        for key in keys:
            self.create_test_series(key)
        for source, dest in zip(keys, keys[1:]):
            assert self.client.execute_command(
                "TS.CREATERULE", source, dest, "AGGREGATION", "sum", 1000) == b"OK"
        return keys

    def test_chain_length_is_capped_at_eight_rules(self):
        """A chain may hold 8 rules; a 9th is refused at either end, and when joining two
        chains, and the refusal leaves both series untouched."""
        keys = self.chain("cap", self.MAX_CHAIN)
        self.create_test_series("cap:tail")
        self.create_test_series("cap:head")
        for source, dest in ((keys[-1], "cap:tail"), ("cap:head", keys[0])):
            with pytest.raises(ResponseError, match="chain of 9 rules; at most 8"):
                self.client.execute_command("TS.CREATERULE", source, dest, "AGGREGATION", "sum", 1000)
        assert self.ts_info(keys[-1])["rules"] == []
        assert self.ts_info("cap:head")["rules"] == []

        # Joining: 4 rules above, the new one, 4 below is 9; 3 + 1 + 4 is 8.
        upper = self.chain("cap:up", 4)
        lower = self.chain("cap:low", 4)
        with pytest.raises(ResponseError, match="chain of 9 rules"):
            self.client.execute_command("TS.CREATERULE", upper[-1], lower[0], "AGGREGATION", "sum", 1000)
        assert self.client.execute_command(
            "TS.CREATERULE", upper[-2], lower[0], "AGGREGATION", "sum", 1000) == b"OK"

    MAX_RULES_PER_SOURCE = 8
    MAX_TREE_RULES = 64

    def test_rules_per_source_are_capped(self):
        """A source may hold 8 live rules; a 9th is refused and leaves both series untouched.
        Stale rules (the destination was deleted) do not count, and a destination's own rules
        are not its source's."""
        self.create_test_series("fan:src")
        dests = [f"fan:d{i}" for i in range(self.MAX_RULES_PER_SOURCE)]
        for dest in dests:
            self.create_test_series(dest)
            assert self.client.execute_command(
                "TS.CREATERULE", "fan:src", dest, "AGGREGATION", "sum", 1000) == b"OK"

        self.create_test_series("fan:over")
        with pytest.raises(ResponseError, match="already has 8 compaction rules; at most 8"):
            self.client.execute_command("TS.CREATERULE", "fan:src", "fan:over", "AGGREGATION", "sum", 1000)
        assert len(self.ts_info("fan:src")["rules"]) == self.MAX_RULES_PER_SOURCE
        assert self.ts_info("fan:over").get("sourceKey") is None

        # A destination may still hold rules of its own.
        assert self.client.execute_command(
            "TS.CREATERULE", dests[0], "fan:over", "AGGREGATION", "sum", 1000) == b"OK"

        # Deleting a destination frees its slot, before any write prunes the stale rule.
        self.client.execute_command("DEL", dests[1])
        self.create_test_series("fan:next")
        assert self.client.execute_command(
            "TS.CREATERULE", "fan:src", "fan:next", "AGGREGATION", "sum", 1000) == b"OK"

    def test_rules_per_tree_are_capped(self):
        """Every rule fed by one top series, at any depth, counts toward 64: 8 under the top and
        7 under each of those fill it. A 65th is refused anywhere in the tree, including by a
        rule that joins another tree to it, whose rules count too."""
        self.create_test_series("tree:top")
        mids = [f"tree:m{i}" for i in range(self.MAX_RULES_PER_SOURCE)]
        for mid in mids:
            self.create_test_series(mid)
            self.client.execute_command("TS.CREATERULE", "tree:top", mid, "AGGREGATION", "sum", 1000)
        leaves = []
        for i, mid in enumerate(mids):
            for j in range(self.MAX_TREE_RULES // self.MAX_RULES_PER_SOURCE - 1):
                leaf = f"tree:l{i}:{j}"
                self.create_test_series(leaf)
                assert self.client.execute_command(
                    "TS.CREATERULE", mid, leaf, "AGGREGATION", "sum", 1000) == b"OK"
                leaves.append(leaf)

        self.create_test_series("tree:over")
        with pytest.raises(ResponseError, match="tree of 65 rules; at most 64"):
            self.client.execute_command("TS.CREATERULE", leaves[-1], "tree:over", "AGGREGATION", "sum", 1000)
        assert self.ts_info(leaves[-1])["rules"] == []

        other = self.chain("tree:other", 2)
        with pytest.raises(ResponseError, match="tree of 67 rules"):
            self.client.execute_command("TS.CREATERULE", leaves[0], other[0], "AGGREGATION", "sum", 1000)
        assert self.ts_info(other[0]).get("sourceKey") is None

        # Deleting a leaf frees its rule for use elsewhere in the tree.
        self.client.execute_command("DEL", leaves[0])
        assert self.client.execute_command(
            "TS.CREATERULE", leaves[-1], "tree:over", "AGGREGATION", "sum", 1000) == b"OK"

    def test_chain_cap_counts_the_longest_branch_below(self):
        """A fan-out below the destination counts its longest branch, not its width."""
        lower = self.chain("fan:low", 6)
        for i in range(3):
            self.create_test_series(f"fan:side{i}")
            self.client.execute_command("TS.CREATERULE", lower[0], f"fan:side{i}", "AGGREGATION", "sum", 1000)
        self.create_test_series("fan:a")
        self.create_test_series("fan:b")
        assert self.client.execute_command(
            "TS.CREATERULE", "fan:b", lower[0], "AGGREGATION", "sum", 1000) == b"OK"   # 1 + 6 = 7
        assert self.client.execute_command(
            "TS.CREATERULE", "fan:a", "fan:b", "AGGREGATION", "sum", 1000) == b"OK"    # 8
        self.create_test_series("fan:c")
        with pytest.raises(ResponseError, match="chain of 9 rules"):
            self.client.execute_command("TS.CREATERULE", "fan:c", "fan:a", "AGGREGATION", "sum", 1000)

    def test_a_stale_link_does_not_count_toward_the_cap(self):
        """Re-creating a key in the middle of a full chain cuts it there: keys[3]'s rule for the
        new keys[4] is stale, and so is keys[5]'s back-link to it. A rule at either end is then
        measured against its own half only."""
        keys = self.chain("stale", self.MAX_CHAIN)
        self.create_test_series("stale:head")
        self.create_test_series("stale:tail")
        with pytest.raises(ResponseError, match="chain of 9 rules"):
            self.client.execute_command("TS.CREATERULE", "stale:head", keys[0], "AGGREGATION", "sum", 1000)

        self.client.execute_command("DEL", keys[4])
        self.create_test_series(keys[4])
        # head -> keys[0..3]: 1 + 3 rules below (keys[3] -> keys[4] is not an edge).
        assert self.client.execute_command(
            "TS.CREATERULE", "stale:head", keys[0], "AGGREGATION", "sum", 1000) == b"OK"
        # keys[5..8] -> tail: 3 rules above (keys[5]'s source no longer feeds it) + 1.
        assert self.client.execute_command(
            "TS.CREATERULE", keys[-1], "stale:tail", "AGGREGATION", "sum", 1000) == b"OK"

    def test_a_link_to_an_overwritten_key_is_stale(self):
        """A rule partner overwritten with a non-series value is a stale link, like a deleted
        one: the walks above the source and below the destination skip it instead of failing
        the new rule with WRONGTYPE."""
        for key in ("wt:a", "wt:b", "wt:c", "wt:d", "wt:e", "wt:f"):
            self.create_test_series(key)
        self.client.execute_command("TS.CREATERULE", "wt:a", "wt:b", "AGGREGATION", "sum", 1000)
        self.client.execute_command("TS.CREATERULE", "wt:e", "wt:f", "AGGREGATION", "sum", 1000)
        self.client.execute_command("SET", "wt:a", "not a series")
        self.client.execute_command("SET", "wt:f", "not a series")

        # Upstream: wt:b's back-link names wt:a, now a string.
        assert self.client.execute_command(
            "TS.CREATERULE", "wt:b", "wt:c", "AGGREGATION", "sum", 1000) == b"OK"
        # Downstream: wt:e's rule names wt:f, now a string.
        assert self.client.execute_command(
            "TS.CREATERULE", "wt:d", "wt:e", "AGGREGATION", "sum", 1000) == b"OK"

    def test_create_compaction_chain_success(self):
        """Test creating a valid chain of compactions (A -> B -> C)"""
        raw_key = "test:raw_data"
        minute_key = "test:minute_data"
        hour_key = "test:hour_data"

        # Create all series
        self.create_test_series(raw_key)
        self.create_test_series(minute_key)
        self.create_test_series(hour_key)

        # Create first compaction rule: raw -> minute (60s buckets)
        result = self.client.execute_command(
            "TS.CREATERULE", raw_key, minute_key,
            "AGGREGATION", "avg", "60000"
        )
        assert result == b"OK"

        # Create a second compaction rule: minute -> hour (60min buckets)
        result = self.client.execute_command(
            "TS.CREATERULE", minute_key, hour_key,
            "AGGREGATION", "avg", "3600000"
        )
        assert result == b"OK"

        # Verify both rules were created
        raw_info = self.ts_info(raw_key)
        assert len(raw_info["rules"]) == 1
        assert raw_info["rules"][0] == CompactionRule(minute_key, 60000, "avg", None)

        minute_info = self.ts_info(minute_key)
        assert len(minute_info["rules"]) == 1
        assert minute_info["rules"][0] == CompactionRule(hour_key, 3600000, "avg", None)

    def test_create_multi_level_compaction_tree(self):
        """Test creating a tree-like compaction structure"""
        source_key = "test:source"
        branch1_key = "test:branch1"
        branch2_key = "test:branch2"
        leaf1_key = "test:leaf1"
        leaf2_key = "test:leaf2"

        # Create all series
        for key in [source_key, branch1_key, branch2_key, leaf1_key, leaf2_key]:
            self.create_test_series(key)

        # Create first level: source -> branch1, source -> branch2
        self.client.execute_command(
            "TS.CREATERULE", source_key, branch1_key,
            "AGGREGATION", "avg", "60000"
        )
        self.client.execute_command(
            "TS.CREATERULE", source_key, branch2_key,
            "AGGREGATION", "sum", "60000"
        )

        # Create the second level: branch1 -> leaf1, branch2 -> leaf2
        self.client.execute_command(
            "TS.CREATERULE", branch1_key, leaf1_key,
            "AGGREGATION", "max", "3600000"
        )
        self.client.execute_command(
            "TS.CREATERULE", branch2_key, leaf2_key,
            "AGGREGATION", "min", "3600000"
        )

        # Verify the structure
        source_info = self.ts_info(source_key)
        assert len(source_info["rules"]) == 2

        branch1_info = self.ts_info(branch1_key)
        assert len(branch1_info["rules"]) == 1
        assert branch1_info["rules"][0] == CompactionRule(leaf1_key, 3600000, "max", None)

        branch2_info = self.ts_info(branch2_key)
        assert len(branch2_info["rules"]) == 1
        assert branch2_info["rules"][0] == CompactionRule(leaf2_key, 3600000, "min", None)

    def test_prevent_self_compaction(self):
        """Test preventing a series from being its own compaction destination"""
        key = "test:self_compact"
        self.create_test_series(key)

        with pytest.raises(ResponseError, match="the source key and destination key should be different"):
            self.client.execute_command(
                "TS.CREATERULE", key, key,
                "AGGREGATION", "avg", "60000"
            )

    def test_prevent_direct_circular_dependency(self):
        """Test preventing direct circular dependency (A -> B -> A)"""
        key_a = "test:circular_a"
        key_b = "test:circular_b"

        # Create both series
        self.create_test_series(key_a)
        self.create_test_series(key_b)

        # Create the first rule: A -> B
        result = self.client.execute_command(
            "TS.CREATERULE", key_a, key_b,
            "AGGREGATION", "avg", "60000"
        )
        assert result == b"OK"
        info = self.ts_info(key_a)
        assert len(info["rules"]) == 1
        print(info["rules"])

        # Try to create a circular rule while B has no rules of its own. This
        # used to bypass the cycle check's early return.
        with pytest.raises(ResponseError, match="TSDB: circular dependency in compaction rules"):
            self.client.execute_command(
                "TS.CREATERULE", key_b, key_a,
                "AGGREGATION", "sum", "60000"
            )

        assert self.ts_info(key_b)["rules"] == []

    def test_prevent_indirect_circular_dependency(self):
        """Test preventing indirect circular dependency (A -> B -> C -> A)"""
        key_a = "test:indirect_a"
        key_b = "test:indirect_b"
        key_c = "test:indirect_c"

        # Create all series
        for key in [key_a, key_b, key_c]:
            self.create_test_series(key)

        # Create chain: A -> B -> C
        self.client.execute_command(
            "TS.CREATERULE", key_a, key_b,
            "AGGREGATION", "avg", "60000"
        )
        self.client.execute_command(
            "TS.CREATERULE", key_b, key_c,
            "AGGREGATION", "sum", "120000"
        )

        # Try to create a circular rule: C -> A (should fail, closes the A -> B -> C -> A cycle)
        with pytest.raises(ResponseError, match="TSDB: circular dependency in compaction rules"):
            self.client.execute_command(
                "TS.CREATERULE", key_c, key_a,
                "AGGREGATION", "max", "300000"
            )

    def test_prevent_complex_circular_dependency(self):
        """Test preventing circular dependency in a more complex graph"""
        keys = [f"test:complex_{i}" for i in range(5)]

        # Create all series
        for key in keys:
            self.create_test_series(key)

        # Create a complex dependency graph:
        # 0 -> 1, 0 -> 2
        # 2 -> 3, 2 -> 4
        self.client.execute_command(
            "TS.CREATERULE", keys[0], keys[1],
            "AGGREGATION", "avg", "60000"
        )
        self.client.execute_command(
            "TS.CREATERULE", keys[0], keys[2],
            "AGGREGATION", "sum", "60000"
        )

        info = self.ts_info(keys[2])
        print(info["rules"])

        self.client.execute_command(
            "TS.CREATERULE", keys[2], keys[3],
            "AGGREGATION", "min", "120000"
        )
        self.client.execute_command(
            "TS.CREATERULE", keys[2], keys[4],
            "AGGREGATION", "count", "120000"
        )

        # 4 -> 1 would create a cycle through 0
        with pytest.raises(ResponseError, match="TSDB: the destination key already has a src rule"):
            self.client.execute_command(
                "TS.CREATERULE", keys[4], keys[1],
                "AGGREGATION", "sum", "300000"
            )

    def test_allow_valid_diamond_dependency(self):
        """Test that diamond-shaped dependencies are allowed (no cycles)"""
        source_key = "test:diamond_source"
        left_key = "test:diamond_left"
        right_key = "test:diamond_right"
        sink_key = "test:diamond_sink"

        # Create all series
        for key in [source_key, left_key, right_key, sink_key]:
            self.create_test_series(key)

        # Create a diamond structure:
        # source -> left, source -> right
        # left -> sink, right -> sink
        self.client.execute_command(
            "TS.CREATERULE", source_key, left_key,
            "AGGREGATION", "avg", "60000"
        )
        self.client.execute_command(
            "TS.CREATERULE", source_key, right_key,
            "AGGREGATION", "sum", "60000"
        )
        self.client.execute_command(
            "TS.CREATERULE", left_key, sink_key,
            "AGGREGATION", "max", "120000"
        )

        # This should fail because sink already has a compaction rule
        with pytest.raises(ResponseError, match="TSDB: the destination key already has a src rule"):
            self.client.execute_command(
                "TS.CREATERULE", right_key, sink_key,
                "AGGREGATION", "min", "120000"
            )

    def test_allow_multiple_source_same_destination_fail(self):
        """Test that multiple sources cannot point to the same destination"""
        source1_key = "test:multi_src1"
        source2_key = "test:multi_src2"
        dest_key = "test:multi_dest"

        # Create all series
        for key in [source1_key, source2_key, dest_key]:
            self.create_test_series(key)

        # Create first rule
        self.client.execute_command(
            "TS.CREATERULE", source1_key, dest_key,
            "AGGREGATION", "avg", "60000"
        )

        # Try to create second rule to same destination (should fail)
        with pytest.raises(ResponseError, match="TSDB: the destination key already has a src rule"):
            self.client.execute_command(
                "TS.CREATERULE", source2_key, dest_key,
                "AGGREGATION", "sum", "60000"
            )

    def test_multilevel_compaction(self):
        """Test that multi-level compactions actually work functionally"""
        raw_key = "test:func_raw"
        minute_key = "test:func_minute"
        hour_key = "test:func_hour"

        # Create all series
        self.create_test_series(raw_key)
        self.create_test_series(minute_key)
        self.create_test_series(hour_key)

        # Create a compaction chain
        self.client.execute_command(
            "TS.CREATERULE", raw_key, minute_key,
            "AGGREGATION", "avg", "60000"  # 1 minute buckets
        )
        self.client.execute_command(
            "TS.CREATERULE", minute_key, hour_key,
            "AGGREGATION", "avg", "3600000"  # 1 hour buckets
        )

        # Add test data spanning multiple minutes and hours
        base_ts = int(time.time() * 1000)
        base_ts = (base_ts // 60000) * 60000  # Align to the minute boundary

        # Add samples across 3 minutes (3 buckets for minute compaction)
        samples = []
        for minute in range(3):
            for second in range(0, 60, 10):  # Every 10 seconds
                ts = base_ts + (minute * 60000) + (second * 1000)
                value = minute * 10 + second  # Predictable values
                samples.append((ts, value))

        for ts, value in samples:
            self.client.execute_command("TS.ADD", raw_key, ts, value)

        # Verify raw data exists
        raw_range = self.client.execute_command("TS.RANGE", raw_key, "-", "+")
        assert len(raw_range) == len(samples), "All raw samples should be present"

        # Verify minute compaction created data
        minute_range = self.client.execute_command("TS.RANGE", minute_key, "-", "+")
        assert len(minute_range) > 0, "Minute compaction should have created aggregated data"

        # Verify hour compaction created data. The bucket is not closed yet, so we should see the latest data
        latest = self.client.execute_command("TS.GET", hour_key, "LATEST")
        assert latest is not None, "Latest hour compaction data should exist"

    def test_backfill_that_retracts_a_bucket_retracts_it_downstream(self):
        """A back-fill can leave a bucket with no counted sample, so it is removed from the
        destination. The destination's own rules must see that removal: `dst` aggregates `mid`,
        and `mid@0` disappearing must take `dst@0` with it. Here the back-filled NaN is the only
        sample of bucket 0 inside the retention window (floor 5), and NaN is not counted."""
        c = self.client
        c.execute_command("TS.CREATE", "rtr:src", "RETENTION", 15)
        c.execute_command("TS.CREATE", "rtr:mid")
        c.execute_command("TS.CREATE", "rtr:dst")
        c.execute_command("TS.CREATERULE", "rtr:src", "rtr:mid", "AGGREGATION", "sum", 10)
        c.execute_command("TS.CREATERULE", "rtr:mid", "rtr:dst", "AGGREGATION", "sum", 10)
        for ts, value in ((0, 5), (10, 7), (20, 8)):
            c.execute_command("TS.ADD", "rtr:src", ts, value)
        assert c.execute_command("TS.RANGE", "rtr:mid", "-", "+") == [[0, b"5"], [10, b"7"]]
        assert c.execute_command("TS.RANGE", "rtr:dst", "-", "+") == [[0, b"5"]]

        c.execute_command("TS.ADD", "rtr:src", 5, "nan")
        assert c.execute_command("TS.RANGE", "rtr:mid", "-", "+") == [[10, b"7"]]
        assert c.execute_command("TS.RANGE", "rtr:dst", "-", "+") == []
        assert c.execute_command("TS.RANGE", "rtr:dst", "-", "+", "LATEST") == [[10, b"7"]]

    def test_retractions_at_two_levels_resync_parent_before_child(self):
        """One back-fill batch retracts a bucket at two levels: `a@0` (its only counted sample,
        `s@0`, is below the retention floor of 3, and NaN is not counted) and, through the NaN
        `a@150` the batch writes, `b@100`. Both levels' resyncs must reach the bottom: `b` must
        lose `b@0` as well, and `cc@0` must go with both. When `b` was resynced before `a`, it was
        then left out of `a`'s resync as already visited, and kept `b@0` with `cc@0` built on it."""
        c = self.client
        c.execute_command("TS.CREATE", "rt2:s", "RETENTION", 1197)
        for key in ("rt2:a", "rt2:b", "rt2:cc"):
            c.execute_command("TS.CREATE", key)
        c.execute_command("TS.CREATERULE", "rt2:s", "rt2:a", "AGGREGATION", "sum", 10)
        c.execute_command("TS.CREATERULE", "rt2:a", "rt2:b", "AGGREGATION", "sum", 100)
        c.execute_command("TS.CREATERULE", "rt2:b", "rt2:cc", "AGGREGATION", "sum", 1000)
        for ts, value in ((0, "1"), (150, "inf"), (1050, "1"), (1110, "1"), (1200, "1")):
            c.execute_command("TS.ADD", "rt2:s", ts, value)
        assert c.execute_command("TS.RANGE", "rt2:b", "-", "+") == [
            [0, b"1"], [100, b"inf"], [1000, b"1"]
        ]
        assert c.execute_command("TS.RANGE", "rt2:cc", "-", "+") == [[0, b"inf"]]

        c.execute_command("TS.MADD", "rt2:s", 5, "nan", "rt2:s", 155, "-inf")
        assert c.execute_command("TS.RANGE", "rt2:a", "-", "+") == [
            [150, b"nan"], [1050, b"1"], [1110, b"1"]
        ]
        assert c.execute_command("TS.RANGE", "rt2:b", "-", "+") == [[1000, b"1"]]
        assert c.execute_command("TS.RANGE", "rt2:cc", "-", "+") == []

    @pytest.mark.parametrize("aggregator,expected", [
        ("avg", [4, 4, 3, 4, 3]),
        ("sum", [8, 8, 9, 12, 6]),
        ("count", [2, 2, 3, 3, 2]),
        ("min", [2, 2, 1, 1, 1]),
        ("max", [6, 6, 6, 6, 5]),
        ("first", [2, 2, 2, 5, 5]),
        ("last", [6, 6, 6, 6, 1]),
    ])
    def test_writes_in_the_last_bucket_keep_its_aggregate(self, aggregator, expected):
        """The last bucket of the timestamp range ends at i64::MAX, not at a next bucket."""
        start, backfilled, end = 9223372036854775800, 9223372036854775805, 9223372036854775807
        c = self.client
        c.execute_command("TS.CREATE", "src", "DUPLICATE_POLICY", "LAST")
        c.execute_command("TS.CREATE", "dst")
        c.execute_command("TS.CREATERULE", "src", "dst", "AGGREGATION", aggregator, 10)
        self.add_samples("src", [(start, 2), (end, 6)])

        def open_bucket():
            timestamp, value = c.execute_command("TS.GET", "dst", "LATEST")
            assert timestamp == start
            return float(value)

        replies = [open_bucket()]
        for command in (
            ("TS.ADD", "src", start, 2),  # the same value again
            ("TS.ADD", "src", backfilled, 1),
            ("TS.ADD", "src", start, 5),
            ("TS.DEL", "src", end, end),
        ):
            c.execute_command(*command)
            replies.append(open_bucket())
        assert replies == expected
