"""A series and its index entry share one allocation for the key name.

`TS._DEBUG KEYSHARING <key>` is `Arc::ptr_eq` between `TimeSeries::key` and the directory entry
for the series' id; without a key it replies `[indexed, shared]` for the selected db. These tests
walk every way a series gets its name: creation, RENAME, COPY, RESTORE, MOVE and an RDB load.
"""
import pytest
from valkey import ResponseError
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_equal, TEST_MAX_WAIT_TIME_SECONDS

from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseDebugMode

# One directory entry with a shared name: the id and the handle, no key bytes.
SHARED_ENTRY_BYTES = 8 + 16


class TestKeySharing(ValkeyTimeSeriesTestCaseDebugMode):

    def shares(self, key, client=None):
        return (client or self.client).execute_command("TS._DEBUG", "KEYSHARING", key)

    def counts(self, client=None):
        return (client or self.client).execute_command("TS._DEBUG", "KEYSHARING")

    def index_memory(self, client=None):
        flat = (client or self.client).execute_command("TS._DEBUG", "INDEXMEMORY")
        return {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}

    def assert_all_shared(self, expected, client=None):
        """Every indexed series shares its name, and the index reports no key bytes."""
        wait_for_equal(lambda: self.counts(client), [expected, expected],
                       timeout=TEST_MAX_WAIT_TIME_SECONDS)
        assert self.index_memory(client)["idToKeyBytes"] == expected * SHARED_ENTRY_BYTES

    def test_not_a_series(self):
        self.client.execute_command("SET", "plain", "x")
        with pytest.raises(ResponseError, match="WRONGTYPE"):
            self.shares("plain")
        assert self.shares("missing") is None
        assert self.counts() == [0, 0]

    def test_a_key_the_caller_may_not_read_is_refused(self):
        """`TS._DEBUG` has no key spec, so the handler checks the key. The refusal must not tell
        a series from a string from a missing key."""
        self.client.execute_command("TS.CREATE", "open:ts")
        self.client.execute_command("TS.CREATE", "closed:ts")
        self.client.execute_command("SET", "closed:plain", "x")
        self.client.execute_command(
            "ACL", "SETUSER", "prober", "ON", ">pw", "~open:*", "+ts._debug", "+auth")
        prober = self.server.get_new_client()
        prober.execute_command("AUTH", "prober", "pw")

        for key in ("closed:ts", "closed:plain", "closed:missing"):
            with pytest.raises(ResponseError, match="doesn't have read permission"):
                self.shares(key, prober)
        assert self.shares("open:ts", prober) == 1
        assert self.shares("open:missing", prober) is None
        assert self.counts(prober) == [2, 2]

    def test_creation(self):
        client = self.client
        client.execute_command("TS.CREATE", "created", "LABELS", "how", "create")
        client.execute_command("TS.ADD", "added", 1000, 1.0, "LABELS", "how", "add")
        client.execute_command("TS.INCRBY", "counted", 1, "TIMESTAMP", 1000, "LABELS", "how", "incrby")
        # A compaction destination the rule's source feeds, and one a policy creates.
        client.execute_command("TS.CREATE", "dest", "LABELS", "how", "dest")
        client.execute_command("TS.CREATERULE", "created", "dest", "AGGREGATION", "avg", 60000)

        for key in ("created", "added", "counted", "dest"):
            assert self.shares(key) == 1, key
        self.assert_all_shared(4)

    def test_rename(self):
        client = self.client
        client.execute_command("TS.CREATE", "old", "LABELS", "n", "1")
        client.execute_command("TS.ADD", "old", 1000, 1.0)
        client.execute_command("RENAME", "old", "a-rather-longer-new-name")

        assert self.shares("a-rather-longer-new-name") == 1
        assert self.shares("old") is None
        self.assert_all_shared(1)
        assert client.execute_command("TS.QUERYINDEX", "n=1") == [b"a-rather-longer-new-name"]

        # Onto an existing series: the overwritten one leaves, the renamed one still shares.
        client.execute_command("TS.CREATE", "victim", "LABELS", "n", "2")
        client.execute_command("RENAME", "a-rather-longer-new-name", "victim")
        assert self.shares("victim") == 1
        self.assert_all_shared(1)
        assert client.execute_command("TS.QUERYINDEX", "n=1") == [b"victim"]

    def test_copy(self):
        client = self.client
        client.execute_command("TS.CREATE", "src", "LABELS", "n", "1")
        client.execute_command("TS.ADD", "src", 1000, 1.0)
        assert client.execute_command("COPY", "src", "copy") == 1

        assert self.shares("src") == 1
        assert self.shares("copy") == 1
        self.assert_all_shared(2)

        # Into another db: that db's directory shares the copy's name.
        assert client.execute_command("COPY", "src", "copy", "DB", 1) == 1
        other = self.server.get_new_client()
        other.execute_command("SELECT", 1)
        assert self.shares("copy", other) == 1
        self.assert_all_shared(1, other)
        self.assert_all_shared(2)

    def test_restore(self):
        client = self.client
        client.execute_command("TS.CREATE", "a", "LABELS", "n", "1")
        client.execute_command("TS.ADD", "a", 1000, 1.0)
        payload = client.execute_command("DUMP", "a")

        # Under another name while the original is live: the payload carries `a`'s id, so the
        # copy is the id-collision case and must still end up with an entry of its own.
        client.execute_command("RESTORE", "b", 0, payload)
        assert self.shares("a") == 1
        assert self.shares("b") == 1
        self.assert_all_shared(2)
        assert sorted(client.execute_command("TS.QUERYINDEX", "n=1")) == [b"a", b"b"]

        # Over itself.
        client.execute_command("RESTORE", "a", 0, payload, "REPLACE")
        assert self.shares("a") == 1
        assert self.shares("b") == 1
        self.assert_all_shared(2)

        # After the original is gone.
        client.execute_command("DEL", "a", "b")
        self.assert_all_shared(0)
        client.execute_command("RESTORE", "a", 0, payload)
        assert self.shares("a") == 1
        self.assert_all_shared(1)

    def test_move_and_swapdb(self):
        client = self.client
        client.execute_command("TS.CREATE", "m", "LABELS", "n", "1")
        client.execute_command("TS.CREATE", "stays", "LABELS", "n", "2")
        assert client.execute_command("MOVE", "m", 1) == 1
        other = self.server.get_new_client()
        other.execute_command("SELECT", 1)

        assert self.shares("m", other) == 1
        self.assert_all_shared(1, other)
        self.assert_all_shared(1)

        # SWAPDB swaps the indexes and leaves the series alone: each pair stays together.
        client.execute_command("SWAPDB", 0, 1)
        assert self.shares("m") == 1
        assert self.shares("stays", other) == 1
        self.assert_all_shared(1)
        self.assert_all_shared(1, other)

    def _fleet(self, client, count):
        keys = [f"fleet:some_metric_name_total:ts:{i}" for i in range(count)]
        for i, key in enumerate(keys):
            client.execute_command("TS.CREATE", key, "LABELS", "job", "fleet", "i", str(i))
            client.execute_command("TS.ADD", key, 1000 + i, float(i))
        return keys

    def test_rdb_reload_restart(self):
        """The aux index loads first; each series then adopts the directory's allocation."""
        client = self.client
        keys = self._fleet(client, 200)
        self.assert_all_shared(200)

        client.bgsave()
        self.server.wait_for_save_done()
        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        wait_for_equal(lambda: self.server.is_rdb_done_loading(), True)
        assert self.server.verify_string_in_logfile("Preloaded postings index")
        client = self.server.get_new_client()

        self.assert_all_shared(200, client)
        for key in keys:
            assert self.shares(key, client) == 1, key
        assert client.execute_command("TS.CARD", "FILTER", "job=fleet") == 200

    def test_rdb_reload_without_the_aux_index(self):
        """No preloaded index: the per-key rebuild indexes each series under its own name."""
        client = self.client
        client.execute_command("CONFIG", "SET", "ts.ts-index-persist", "no")
        keys = self._fleet(client, 50)
        client.execute_command("DEBUG", "RELOAD")

        self.assert_all_shared(50)
        for key in keys:
            assert self.shares(key) == 1, key

    def test_debug_reload(self):
        """Freeing the old series can race the aux install; the repair pass must leave every
        series sharing its name whichever way it went."""
        client = self.client
        keys = self._fleet(client, 200)
        for _ in range(3):
            client.execute_command("DEBUG", "RELOAD")
            wait_for_equal(lambda: client.execute_command("TS.CARD", "FILTER", "job=fleet"),
                           200, timeout=TEST_MAX_WAIT_TIME_SECONDS)
            self.assert_all_shared(200)
            for key in keys:
                assert self.shares(key) == 1, key

    def test_memory_usage_counts_the_name_once(self):
        """`MEMORY USAGE` (the series) reports the key bytes; the index reports none of them."""
        client = self.client
        short, long = "s", "l" * 200
        client.execute_command("TS.CREATE", short, "LABELS", "n", "1")
        client.execute_command("TS.CREATE", long, "LABELS", "n", "2")
        short_usage = client.execute_command("MEMORY", "USAGE", short)
        long_usage = client.execute_command("MEMORY", "USAGE", long)

        # The server adds the key object itself; the series adds its own copy of the name.
        assert long_usage - short_usage >= 2 * (len(long) - len(short)) - 64
        assert self.index_memory()["idToKeyBytes"] == 2 * SHARED_ENTRY_BYTES
