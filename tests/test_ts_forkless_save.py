"""Forkless BGSAVE (Valkey 9.2+) against writes made while the save runs.

A forkless disk save is a point-in-time snapshot taken by a background iterator: each key is
saved as it was when the save started. The server keeps that true for the keys a write command
declares, saving any it has not reached yet before the command runs. A module write to a key
the command did *not* declare is not coordinated: closing the writable key marks it modified,
and the iterator then skips it as if it had been created after the save started.

Compaction is such a write: `TS.ADD src` declares only `src`, and the rule writes `dst`.

These tests need a module built with the `experimental-forkless` feature (it declares
`VALKEYMODULE_OPTIONS_HANDLE_FORKLESS`); without it the server falls back to a fork-based save
and the tests skip:

    cargo build --release --features experimental-forkless --target-dir target/forkless
    MODULE_PATH=$PWD/target/forkless/release/libvalkey_timeseries.dylib SERVER_VERSION=unstable \
        uv run python3 -m pytest tests/test_ts_forkless_save.py -v

(`./build.sh` exports its own `MODULE_PATH`, so it always tests the default build.)
"""
import pytest
from valkeytestframework.util.waiters import wait_for_equal

from common import SERVER_VERSION
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase, VALKEY_SERVER_PATH

# `forkless-infrastructure-enabled` is a startup-only server config that older servers reject.
pytestmark = pytest.mark.skipif(
    SERVER_VERSION != "unstable", reason="forkless saves need Valkey 9.2+ (unstable)"
)

SERIES = 100
BUCKET_MS = 10
# Per-key delay (µs) of the save, so the iterator is still running while the test writes.
SAVE_DELAY_US = 20_000


class TestForklessSave(ValkeyTimeSeriesTestCaseBase):

    @pytest.fixture(autouse=True)
    def setup_test(self, request):
        args = {
            "enable-debug-command": "yes",
            "loadmodule": self.resolve_module_path(),
            "forkless-infrastructure-enabled": "yes",
            "forkless-policy": "prefer-forkless",
            "save": "",
        }
        self.server, self.client = self.create_server(
            testdir=self.testdir, server_path=VALKEY_SERVER_PATH, args=args
        )

    def start_slow_forkless_save(self):
        """Start a BGSAVE slowed to SAVE_DELAY_US per key, and skip unless it is forkless."""
        client = self.client
        client.config_set("rdb-key-save-delay", SAVE_DELAY_US)
        client.bgsave()
        wait_for_equal(lambda: client.info("persistence")["rdb_bgsave_in_progress"], 1)
        save_type = client.info("persistence").get("rdb_current_bgsave_type")
        if save_type != "forkless":
            client.config_set("rdb-key-save-delay", 0)
            self.server.wait_for_save_done()
            pytest.skip(
                f"BGSAVE ran as {save_type!r}: build the module with --features experimental-forkless"
            )

    def finish_save_and_reload(self):
        """Let the save run out, then reload the dataset from the file it wrote."""
        self.client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()
        assert self.client.info("persistence")["rdb_last_bgsave_type"] == "forkless"
        self.client.execute_command("DEBUG", "RELOAD", "NOSAVE")

    def range_of(self, key):
        return self.client.execute_command("TS.RANGE", key, "-", "+")

    def test_declared_writes_during_the_save_are_not_in_the_snapshot(self):
        """Control: with no rules, every write is to a key the command declares. The snapshot
        holds every series as it was when the save started."""
        client = self.client
        for i in range(SERIES):
            client.execute_command("TS.ADD", f"plain:{i}", 0, i)
        before = {f"plain:{i}": self.range_of(f"plain:{i}") for i in range(SERIES)}

        self.start_slow_forkless_save()
        for i in range(SERIES):
            client.execute_command("TS.ADD", f"plain:{i}", 1, i)
        self.finish_save_and_reload()

        assert client.dbsize() == SERIES
        after = {key: self.range_of(key) for key in before}
        assert after == before

    def create_rules_and_start_save(self):
        """SERIES sources, each with a SUM rule into its own destination holding the closed
        buckets 0 and 10. Starts the slow forkless save, then adds to every source a sample
        that closes bucket 20: a write to the destination, which `TS.ADD` does not declare.
        Returns every key and its contents as of the start of the save."""
        client = self.client
        for i in range(SERIES):
            client.execute_command("TS.CREATE", f"src:{i}")
            client.execute_command("TS.CREATE", f"dst:{i}")
            client.execute_command(
                "TS.CREATERULE", f"src:{i}", f"dst:{i}", "AGGREGATION", "SUM", BUCKET_MS
            )
            for ts in (0, BUCKET_MS, 2 * BUCKET_MS):
                client.execute_command("TS.ADD", f"src:{i}", ts, 1)
        keys = [f"{side}:{i}" for i in range(SERIES) for side in ("src", "dst")]
        at_start = {key: self.range_of(key) for key in keys}
        assert all(len(at_start[f"dst:{i}"]) == 2 for i in range(SERIES))

        self.start_slow_forkless_save()
        for i in range(SERIES):
            client.execute_command("TS.ADD", f"src:{i}", 3 * BUCKET_MS, 1)
        return at_start

    @pytest.mark.xfail(
        strict=True,
        reason="a compaction write to a destination the iterator holds is refused (INUSE): "
        "the rule is left dirty, but the bucket it would have closed is lost",
    )
    def test_compaction_writes_during_the_save_reach_their_destinations(self):
        """Every rule's write during the save reaches its destination: once the save ends,
        each destination holds the bucket its source closed."""
        self.create_rules_and_start_save()
        self.client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()

        short = [
            f"dst:{i}"
            for i in range(SERIES)
            if self.range_of(f"dst:{i}")[-1][0] != 2 * BUCKET_MS
        ]
        assert not short, f"{len(short)} of {SERIES} destinations lack bucket 20: {short[:10]}"

    @pytest.mark.xfail(
        strict=True,
        reason="a compaction write to a destination the iterator has not reached marks it "
        "modified, and the point-in-time iterator then skips it: the key is not saved",
    )
    def test_compaction_writes_during_the_save_keep_every_destination(self):
        """A rule's write during the save does not drop its destination from the snapshot:
        after a reload, every key is there as it was when the save started."""
        at_start = self.create_rules_and_start_save()
        self.finish_save_and_reload()

        missing = [key for key in at_start if not self.client.exists(key)]
        assert not missing, (
            f"{len(missing)} of {len(at_start)} keys missing after reload: {missing[:10]}"
        )
        assert {key: self.range_of(key) for key in at_start} == at_start
