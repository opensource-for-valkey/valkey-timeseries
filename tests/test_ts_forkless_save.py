"""Forkless BGSAVE (Valkey 9.2+) against writes made while the save runs.

A forkless disk save is a point-in-time snapshot taken by a background iterator: each key is
saved as it was when the save started. The server keeps that true for the keys a write command
declares, saving any it has not reached yet before the command runs. A module write to a key
the command did *not* declare is not coordinated: closing the writable key marks it modified,
and the iterator then skips it as if it had been created after the save started.

Compaction is such a write: `TS.ADD src` declares only `src`, and the rule writes `dst`. So
before writing, a command has the save capture every series it may write (`TS._EXPEDITE`), and
replies TRYAGAIN until the save has; inside MULTI it can't, and refuses the write outright.
Background tasks that open series for writing (retention trim) declare no keys at all, so they
hold off until the save ends.

The module declares `VALKEYMODULE_OPTIONS_HANDLE_FORKLESS` only with `ts-forkless-saves yes`,
which these tests load it with. On a server before 9.2 the save forks and the tests skip.
"""
import os
import random
import shutil
import time

import pytest
from valkey import ConnectionError, ResponseError, Valkey
from valkeytestframework.util.waiters import wait_for_equal, wait_for_true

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
# Retention trim runs every 10 s. A save of TRIM_SERIES keys at this delay (16 s) outlasts a
# tick and still has keys it hasn't reached when the tick comes.
TRIM_SERIES = 800
TRIM_SAVE_DELAY_US = 20_000
# A full sync of SYNC_SERIES keys at this delay (4 s) has most keys past the feed window while
# the test relabels them.
SYNC_SERIES = 800
SYNC_SAVE_DELAY_US = 5_000
# TS.MDEL queues every key it writes at once, and the save writes them at its per-key delay.
MDEL_SERIES = 300
MDEL_SAVE_DELAY_US = 2_000
# Renames during the save: enough pairs that most partners are past the feed window.
RENAME_SERIES = 300
RENAME_SAVE_DELAY_US = 5_000


def retrying(command, *args, client, timeout=30):
    """Runs a command, retrying while it replies TRYAGAIN. Returns the reply and the retries.
    A retry succeeds once the save has written the keys the first attempt queued, which takes
    the save's per-key delay for each of them."""
    deadline = time.monotonic() + timeout
    retries = 0
    while True:
        try:
            return client.execute_command(command, *args), retries
        except ResponseError as err:
            if not str(err).startswith("TRYAGAIN") or time.monotonic() > deadline:
                raise
            retries += 1
            time.sleep(0.002)


class TestForklessSave(ValkeyTimeSeriesTestCaseBase):

    @pytest.fixture(autouse=True)
    def setup_test(self, request):
        args = {
            "enable-debug-command": "yes",
            "loadmodule": f"{self.resolve_module_path()} debug-mode yes ts-forkless-saves yes",
            "forkless-infrastructure-enabled": "yes",
            "forkless-policy": "prefer-forkless",
            "save": "",
        }
        self.server, self.client = self.create_server(
            testdir=self.testdir, server_path=VALKEY_SERVER_PATH, args=args
        )

    def start_slow_forkless_save(self, delay_us=SAVE_DELAY_US):
        """Start a BGSAVE slowed to `delay_us` per key, and skip unless it is forkless."""
        client = self.client
        client.config_set("rdb-key-save-delay", delay_us)
        client.bgsave()
        wait_for_equal(lambda: client.info("persistence")["rdb_bgsave_in_progress"], 1)
        save_type = client.info("persistence").get("rdb_current_bgsave_type")
        if save_type != "forkless":
            client.config_set("rdb-key-save-delay", 0)
            self.server.wait_for_save_done()
            pytest.skip(
                f"BGSAVE ran as {save_type!r}: forkless saves need Valkey 9.2+"
            )

    def finish_save_and_reload(self):
        """Let the save run out, then reload the dataset from the file it wrote."""
        self.client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()
        assert self.client.info("persistence")["rdb_last_bgsave_type"] == "forkless"
        self.client.execute_command("DEBUG", "RELOAD", "NOSAVE")

    def range_of(self, key):
        return self.client.execute_command("TS.RANGE", key, "-", "+")

    def task_metrics(self):
        flat = self.client.execute_command("TS._DEBUG", "METRICS", "task")
        return {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}

    def test_retention_trim_waits_for_the_save(self):
        """Retention trim opens for writing every series with expired samples it still stores,
        and declares none of them. Run during the save, it would leave the series the iterator
        had not reached out of the snapshot. It defers instead, and every series is saved."""
        client = self.client
        keys = [f"ret:{i}" for i in range(TRIM_SERIES)]
        pipe = client.pipeline(transaction=False)
        for i, key in enumerate(keys):
            pipe.execute_command("TS.CREATE", key, "RETENTION", 1000)
            for ts in range(0, 100, 10):
                pipe.execute_command("TS.ADD", key, ts, i)
            # The floor moves to 50, but the write path leaves the head chunk alone until a
            # quarter of its span has expired: samples 0..40 stay stored for the trim to drop.
            pipe.execute_command("TS.ADD", key, 1050, i)
        pipe.execute()
        at_start = {key: self.range_of(key) for key in keys}

        # Start the save just after a trim run, so the next one comes due ~10 s in, while the
        # iterator still has keys it hasn't been fed (it is fed ~100 keys ahead of the save).
        started = self.task_metrics()["task_retention_trim_started_total"]
        wait_for_true(
            lambda: self.task_metrics()["task_retention_trim_completed_total"] > started,
            timeout=15,
        )
        deferred = self.task_metrics()["task_retention_trim_forkless_deferrals_total"]
        self.start_slow_forkless_save(TRIM_SAVE_DELAY_US)
        wait_for_true(
            lambda: self.task_metrics()["task_retention_trim_forkless_deferrals_total"]
            > deferred,
            timeout=15,
        )
        assert client.info("persistence")["rdb_bgsave_in_progress"] == 1
        self.finish_save_and_reload()

        missing = [key for key in keys if not client.exists(key)]
        assert not missing, (
            f"{len(missing)} of {TRIM_SERIES} series missing after reload: {missing[:10]}"
        )
        assert {key: self.range_of(key) for key in keys} == at_start

    def rdb_info(self):
        parsed = self.client.execute_command("INFO", "ts_rdb")
        return {name.removeprefix("ts_"): int(value) for name, value in parsed.items()}

    def test_the_index_is_left_out_and_rebuilt_from_the_keys(self):
        """A forkless save writes no index aux field: `aux_save` runs on the main thread, where
        the server wants only limited data. The reload indexes each series as it loads."""
        client = self.client
        for i in range(SERIES):
            client.execute_command(
                "TS.CREATE", f"idx:{i}", "LABELS", "group", i % 3, "id", i
            )
        before = self.rdb_info()

        self.start_slow_forkless_save()
        self.finish_save_and_reload()

        after = self.rdb_info()
        assert after["rdb_save_forkless_skips_total"] == before["rdb_save_forkless_skips_total"] + 1
        assert after["rdb_saves_total"] == before["rdb_saves_total"]
        # No aux field in the RDB, so the load had none to read.
        assert after["rdb_loads_total"] == before["rdb_loads_total"]
        for group in range(3):
            expected = {f"idx:{i}".encode() for i in range(SERIES) if i % 3 == group}
            found = client.execute_command("TS.QUERYINDEX", f"group={group}")
            assert set(found) == expected
        assert client.execute_command("TS.CARD") == SERIES

    def start_slow_full_sync(self):
        """Attaches a replica and holds the diskless full sync open at SYNC_SAVE_DELAY_US per
        key. Skips unless the sync is forkless. Returns the replica's client."""
        client = self.client
        client.config_set("repl-diskless-sync", "yes")
        client.config_set("repl-diskless-sync-delay", 0)
        client.config_set("rdb-key-save-delay", SYNC_SAVE_DELAY_US)
        _, replica_client = self.create_server(
            testdir=self.testdir,
            server_path=VALKEY_SERVER_PATH,
            args={
                "loadmodule": f"{self.resolve_module_path()} debug-mode yes ts-forkless-saves yes",
                "forkless-infrastructure-enabled": "yes",
                "forkless-policy": "prefer-forkless",
                "save": "",
                "dbfilename": "replica.rdb",
            },
        )
        replica_client.execute_command("REPLICAOF", self.server.bind_ip, self.server.port)
        wait_for_equal(lambda: client.info("persistence")["rdb_bgsave_in_progress"], 1)
        save_type = client.info("persistence").get("rdb_current_bgsave_type")
        if save_type != "forkless":
            pytest.skip(f"full sync ran as {save_type!r}")
        return replica_client

    def finish_full_sync(self, replica_client):
        """Lets the full sync run out and waits until the replica has every write so far."""
        self.client.config_set("rdb-key-save-delay", 0)
        wait_for_equal(
            lambda: replica_client.info("replication")["master_link_status"], "up", timeout=30
        )
        assert self.client.execute_command("WAIT", 1, 10_000) == 1

    def test_a_full_sync_indexes_the_labels_each_series_arrives_with(self):
        """A diskless full sync sends each key as it is when the iterator reaches it, so an
        index written at the start would be stale for any series relabelled before it is sent.
        The replica installed such an index and skipped indexing the keys it covered: the
        relabelled series stayed under their old labels. With no aux field, each series is
        indexed with the labels it arrives with."""
        client = self.client
        keys = [f"lbl:{i}" for i in range(SYNC_SERIES)]
        pipe = client.pipeline(transaction=False)
        for key in keys:
            pipe.execute_command("TS.CREATE", key, "LABELS", "color", "red")
        pipe.execute()
        replica_client = self.start_slow_full_sync()

        # Most keys are past the iterator's feed window, so the server neither saves them first
        # nor forwards the ALTER: they arrive later, relabelled.
        pipe = client.pipeline(transaction=False)
        for key in keys:
            pipe.execute_command("TS.ALTER", key, "LABELS", "color", "blue")
        pipe.execute()
        self.finish_full_sync(replica_client)

        still_red = replica_client.execute_command("TS.QUERYINDEX", "color=red")
        assert not still_red, (
            f"{len(still_red)} of {SYNC_SERIES} series indexed under their old labels"
        )
        blue = replica_client.execute_command("TS.QUERYINDEX", "color=blue")
        assert set(blue) == {key.encode() for key in keys}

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
        retries = sum(
            retrying("TS.ADD", f"src:{i}", 3 * BUCKET_MS, 1, client=client)[1]
            for i in range(SERIES)
        )
        assert retries > 0, "no write had to wait for the save: the test proves nothing"
        return at_start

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

    @pytest.mark.parametrize("dst_value", ["bad", 5], ids=["rejected", "accepted"])
    def test_a_batch_naming_the_middle_of_a_chain_keeps_its_end(self, dst_value):
        """In `src -> dst -> leaf`, a TS.MADD to `src` that also names `dst` still writes `leaf`,
        which it doesn't declare. That holds when `dst`'s own item is rejected: the batch then
        doesn't write `dst` itself, but the rule of `src` does, and `leaf` through it."""
        client = self.client
        for i in range(SERIES):
            for key in ("csrc", "cdst", "leaf"):
                client.execute_command("TS.CREATE", f"{key}:{i}")
            for source, dest in (("csrc", "cdst"), ("cdst", "leaf")):
                client.execute_command(
                    "TS.CREATERULE", f"{source}:{i}", f"{dest}:{i}", "AGGREGATION", "SUM", BUCKET_MS
                )
            for ts in (0, BUCKET_MS, 2 * BUCKET_MS):
                client.execute_command("TS.ADD", f"csrc:{i}", ts, 1)
        keys = [f"{key}:{i}" for i in range(SERIES) for key in ("csrc", "cdst", "leaf")]
        at_start = {key: self.range_of(key) for key in keys}
        assert all(at_start[f"leaf:{i}"] == [[0, b"1"]] for i in range(SERIES))

        self.start_slow_forkless_save()
        retries = 0
        for i in range(SERIES):
            (added, dst_reply), waited = retrying(
                "TS.MADD", f"csrc:{i}", 3 * BUCKET_MS, 1, f"cdst:{i}", 5, dst_value, client=client
            )
            assert added == 3 * BUCKET_MS
            assert isinstance(dst_reply, ResponseError) == (dst_value == "bad"), dst_reply
            retries += waited
        short = [i for i in range(SERIES) if self.range_of(f"leaf:{i}")[-1][0] != BUCKET_MS]
        assert not short, f"{len(short)} of {SERIES} leaves lack bucket 10: {short[:10]}"
        self.finish_save_and_reload()

        missing = [key for key in keys if not client.exists(key)]
        assert not missing, f"{len(missing)} of {len(keys)} keys missing after reload: {missing[:10]}"
        assert {key: self.range_of(key) for key in keys} == at_start
        assert retries > 0, "no write had to wait for the save: the test proves nothing"

    def test_a_write_with_a_stale_rule_keeps_the_series_it_names(self):
        """A restored copy of a source keeps the original's rule, whose destination names the
        original: compaction drops such a rule and writes nothing. Opening that destination for
        writing just to find that out left it out of the snapshot."""
        client = self.client
        for i in range(SERIES):
            client.execute_command("TS.CREATE", f"src:{i}")
            client.execute_command("TS.CREATE", f"dst:{i}")
            client.execute_command(
                "TS.CREATERULE", f"src:{i}", f"dst:{i}", "AGGREGATION", "SUM", BUCKET_MS
            )
            for ts in (0, BUCKET_MS):
                client.execute_command("TS.ADD", f"src:{i}", ts, 1)
            client.execute_command("RESTORE", f"copy:{i}", 0, client.dump(f"src:{i}"))
        keys = [f"{name}:{i}" for name in ("src", "dst", "copy") for i in range(SERIES)]
        at_start = {key: self.range_of(key) for key in keys}

        self.start_slow_forkless_save()
        for i in range(SERIES):
            retrying("TS.ADD", f"copy:{i}", 2 * BUCKET_MS, 1, client=client)
        assert client.info("persistence")["rdb_bgsave_in_progress"] == 1
        self.finish_save_and_reload()

        missing = [key for key in keys if not client.exists(key)]
        assert not missing, f"{len(missing)} series missing after reload: {missing[:10]}"
        assert {key: self.range_of(key) for key in keys} == at_start

    @pytest.mark.parametrize("saving", [False, True], ids=["no save", "save"])
    def test_a_copy_renamed_over_its_original_takes_its_rule(self, saving):
        """A restored copy of a destination names the original's source, which has no rule for
        it. Renamed over the original, it takes that one's place under the source's rule. While
        the relink waited, the rule was taken for one the rename had ended: TS.INFO left it out,
        and TS.CREATERULE gave the destination a second source and let it feed its own."""
        client = self.client
        for i in range(SERIES):
            for name in ("src", "dst", "other"):
                client.execute_command("TS.CREATE", f"{name}:{i}")
            client.execute_command(
                "TS.CREATERULE", f"src:{i}", f"dst:{i}", "AGGREGATION", "SUM", BUCKET_MS
            )
            client.execute_command("RESTORE", f"copy:{i}", 0, client.dump(f"dst:{i}"))
        if saving:
            self.start_slow_forkless_save()

        wrong = {}
        for i in range(SERIES):
            src, dst = f"src:{i}", f"dst:{i}"
            # In one transaction, so the relink waits for all of it.
            pipe = client.pipeline(transaction=True)
            pipe.execute_command("RENAME", f"copy:{i}", dst)
            pipe.execute_command("TS.INFO", src)
            pipe.execute_command("TS.CREATERULE", f"other:{i}", dst, "AGGREGATION", "SUM", 100)
            pipe.execute_command("TS.CREATERULE", dst, src, "AGGREGATION", "SUM", 100)
            _, info, second, cycle = pipe.execute(raise_on_error=False)
            rules = [rule[0] for rule in dict(zip(info[::2], info[1::2]))[b"rules"]]
            if rules != [dst.encode()] or "already has a src rule" not in str(second) \
                    or "circular dependency" not in str(cycle):
                wrong[i] = (rules, second, cycle)
        if saving:
            client.config_set("rdb-key-save-delay", 0)
            self.server.wait_for_save_done()
        assert not wrong, f"{len(wrong)} of {SERIES}: {next(iter(wrong.values()))}"

    def test_a_transaction_is_refused_a_compaction_write(self):
        """Inside MULTI the command can't have the save capture its destinations first (that
        would reset the transaction's replication decision), so it refuses the write. A write
        with no rules in the same transaction goes ahead."""
        client = self.client
        self.create_rules_and_start_save()
        client.execute_command("TS.CREATE", "plain")
        pipe = client.pipeline(transaction=True)
        pipe.execute_command("TS.ADD", "src:0", 4 * BUCKET_MS, 1)
        pipe.execute_command("TS.ADD", "plain", 1, 1)
        refused, accepted = pipe.execute(raise_on_error=False)
        assert isinstance(refused, ResponseError) and str(refused).startswith("TRYAGAIN")
        assert accepted == 1
        assert self.range_of("src:0")[-1][0] == 3 * BUCKET_MS

    @pytest.mark.parametrize("via", ["direct", "multi", "script"])
    def test_expedite_is_refused_to_clients(self, via):
        """`TS._EXPEDITE` is the module's own (its calls are what the compaction tests above
        rely on): a client gets an error however it sends it, during a save or not."""
        client = self.client

        def assert_refused(key):
            with pytest.raises(ResponseError, match="internal command"):
                if via == "direct":
                    client.execute_command("TS._EXPEDITE", key)
                elif via == "multi":
                    pipe = client.pipeline(transaction=True)
                    pipe.execute_command("TS._EXPEDITE", key)
                    pipe.execute()
                else:
                    client.execute_command(
                        "EVAL", "return redis.call('TS._EXPEDITE', KEYS[1])", 1, key
                    )

        self.create_rules_and_start_save()
        assert_refused(f"dst:{SERIES - 1}")
        client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()
        assert_refused("dst:0")

    def test_a_range_mdel_during_the_save_keeps_every_series(self):
        """TS.MDEL declares no keys and writes every series it matches and their destinations.
        The save captures them all first: the snapshot holds every key as it was at the start."""
        client = self.client
        for i in range(MDEL_SERIES):
            client.execute_command("TS.CREATE", f"msrc:{i}", "LABELS", "kind", "src")
            client.execute_command("TS.CREATE", f"mdst:{i}")
            client.execute_command(
                "TS.CREATERULE", f"msrc:{i}", f"mdst:{i}", "AGGREGATION", "SUM", BUCKET_MS
            )
            for ts in (0, BUCKET_MS, 2 * BUCKET_MS):
                client.execute_command("TS.ADD", f"msrc:{i}", ts, 1)
        keys = [f"{side}:{i}" for i in range(MDEL_SERIES) for side in ("msrc", "mdst")]
        at_start = {key: self.range_of(key) for key in keys}

        self.start_slow_forkless_save(MDEL_SAVE_DELAY_US)
        deleted, retries = retrying("TS.MDEL", 0, BUCKET_MS - 1, "FILTER", "kind=src", client=client)
        assert deleted == MDEL_SERIES
        assert retries > 0, "TS.MDEL never had to wait for the save: the test proves nothing"
        self.finish_save_and_reload()

        missing = [key for key in keys if not client.exists(key)]
        assert not missing, f"{len(missing)} of {len(keys)} keys missing after reload: {missing[:10]}"
        assert {key: self.range_of(key) for key in keys} == at_start

    def restricted_client(self):
        """A client that may run anything, on keys under `mine:` only."""
        self.client.execute_command("ACL", "SETUSER", "alice", "on", ">pw", "~mine:*", "+@all")
        return Valkey(host="localhost", port=self.server.port, username="alice", password="pw")

    def test_a_save_reveals_no_match_the_caller_may_not_delete(self):
        """TS.MDEL skips a range of a series the caller may not delete, and refuses to delete
        such a series whole. A save must change neither answer: asked about every match, it had
        the command reply TRYAGAIN for a hidden series and 0 for none, which told a caller
        whether a guessed label value exists."""
        client = self.client
        for i in range(SERIES):
            client.execute_command("TS.CREATE", f"hidden:{i}", "LABELS", "secret", "right")
            client.execute_command("TS.ADD", f"hidden:{i}", 1, 1)
        alice = self.restricted_client()

        def answers():
            replies = {}
            for guess in ("right", "wrong"):
                for bounds in ((0, 5), ()):
                    command = ("TS.MDEL", *bounds, "FILTER", f"secret={guess}")
                    for transaction in (False, True):
                        pipe = alice.pipeline(transaction=transaction)
                        pipe.execute_command(*command)
                        reply = pipe.execute(raise_on_error=False)[0]
                        replies[guess, bounds, transaction] = str(reply)
            return replies

        without = answers()
        assert without["right", (0, 5), False] == without["wrong", (0, 5), False] == "0"
        assert "permission" in without["right", (), False].lower()
        expedites = self.rdb_info()["rdb_forkless_expedites_total"]

        self.start_slow_forkless_save()
        assert answers() == without
        assert client.info("persistence")["rdb_bgsave_in_progress"] == 1
        assert self.rdb_info()["rdb_forkless_expedites_total"] == expedites
        self.finish_save_and_reload()
        assert client.dbsize() == SERIES

    def test_a_range_mdel_captures_destinations_the_caller_may_not_touch(self):
        """Compaction writes a rule's destination whoever writes its source, so the save must
        capture it for a caller with no access to it too. A match the caller may not delete is
        left as it is, unless a permitted source feeds it."""
        client = self.client
        for i in range(SERIES):
            src, dst, other = f"mine:{i}", f"hidden:dst:{i}", f"hidden:other:{i}"
            for key in (src, dst, other):
                client.execute_command("TS.CREATE", key, "LABELS", "group", "all")
            client.execute_command("TS.CREATERULE", src, dst, "AGGREGATION", "SUM", BUCKET_MS)
            for ts in (0, 5, BUCKET_MS, 2 * BUCKET_MS):
                client.execute_command("TS.ADD", src, ts, 1)
            client.execute_command("TS.ADD", other, 5, 1)
        names = ("mine", "hidden:dst", "hidden:other")
        keys = [f"{name}:{i}" for name in names for i in range(SERIES)]
        at_start = {key: self.range_of(key) for key in keys}
        alice = self.restricted_client()

        self.start_slow_forkless_save(MDEL_SAVE_DELAY_US)
        deleted, _ = retrying("TS.MDEL", 5, 5, "FILTER", "group=all", client=alice)
        assert deleted == SERIES
        for i in range(SERIES):
            assert self.range_of(f"hidden:dst:{i}")[0] == [0, b"1"]
            assert self.range_of(f"hidden:other:{i}") == at_start[f"hidden:other:{i}"]
        self.finish_save_and_reload()
        missing = [key for key in keys if not client.exists(key)]
        assert not missing, f"{len(missing)} series missing after reload: {missing[:10]}"
        assert {key: self.range_of(key) for key in keys} == at_start

    def test_a_full_sync_forwards_compaction_writes_to_the_replica(self):
        """During a diskless full sync, a write is forwarded to the replica only if the sync
        has already sent some key it touches. A rule's destination is one of those keys: with
        the destination sent and its source not, the source arrives later carrying the sample,
        but nothing would bring the destination its new bucket. Having the save capture every
        key a write touches makes the server decide over all of them."""
        client = self.client
        pipe = client.pipeline(transaction=False)
        for i in range(SYNC_SERIES):
            pipe.execute_command("TS.CREATE", f"ssrc:{i}")
            pipe.execute_command("TS.CREATE", f"sdst:{i}")
            pipe.execute_command(
                "TS.CREATERULE", f"ssrc:{i}", f"sdst:{i}", "AGGREGATION", "SUM", BUCKET_MS
            )
            for ts in (0, BUCKET_MS, 2 * BUCKET_MS):
                pipe.execute_command("TS.ADD", f"ssrc:{i}", ts, 1)
        pipe.execute()

        replica_client = self.start_slow_full_sync()
        for i in range(SYNC_SERIES):
            retrying("TS.ADD", f"ssrc:{i}", 3 * BUCKET_MS, 1, client=client)
        self.finish_full_sync(replica_client)

        keys = [f"{side}:{i}" for i in range(SYNC_SERIES) for side in ("ssrc", "sdst")]
        differ = [
            key for key in keys
            if replica_client.execute_command("TS.RANGE", key, "-", "+") != self.range_of(key)
        ]
        assert not differ, f"{len(differ)} of {len(keys)} series differ on the replica: {differ[:10]}"

    def info(self, key, client=None):
        reply = (client or self.client).execute_command("TS.INFO", key)
        return {reply[i].decode(): reply[i + 1] for i in range(0, len(reply), 2)}

    def create_rule_pairs(self, prefix, count):
        """`count` sources `{prefix}src:i`, each with a SUM rule into `{prefix}dst:i` holding the
        closed buckets 0 and 10."""
        pipe = self.client.pipeline(transaction=False)
        for i in range(count):
            pipe.execute_command("TS.CREATE", f"{prefix}src:{i}")
            pipe.execute_command("TS.CREATE", f"{prefix}dst:{i}")
            pipe.execute_command(
                "TS.CREATERULE", f"{prefix}src:{i}", f"{prefix}dst:{i}", "AGGREGATION", "SUM",
                BUCKET_MS,
            )
            for ts in (0, BUCKET_MS, 2 * BUCKET_MS):
                pipe.execute_command("TS.ADD", f"{prefix}src:{i}", ts, 1)
        pipe.execute()

    def assert_renamed_pairs_compact(self, prefix, count, client=None):
        """Every renamed source `{prefix}new:i` is linked both ways with `{prefix}dst:i`."""
        client = client or self.client
        for i in range(count):
            assert self.info(f"{prefix}dst:{i}", client)["sourceKey"] == f"{prefix}new:{i}".encode()
            rules = self.info(f"{prefix}new:{i}", client)["rules"]
            assert [rule[0] for rule in rules] == [f"{prefix}dst:{i}".encode()]

    def test_a_rename_during_the_save_relinks_without_dropping_partners(self):
        """RENAME relinks the renamed series' partners, which it doesn't declare. During the save
        the relink waits until the save has each partner: the snapshot keeps every key as it was
        at the start, and once the save ends the links name the new key and compaction works."""
        client = self.client
        self.create_rule_pairs("r", RENAME_SERIES)
        keys = [f"r{side}:{i}" for i in range(RENAME_SERIES) for side in ("src", "dst")]
        at_start = {key: self.range_of(key) for key in keys}

        self.start_slow_forkless_save(RENAME_SAVE_DELAY_US)
        for i in range(RENAME_SERIES):
            client.execute_command("RENAME", f"rsrc:{i}", f"rnew:{i}")
        client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()

        wait_for_true(
            lambda: self.info(f"rdst:{RENAME_SERIES - 1}")["sourceKey"]
            == f"rnew:{RENAME_SERIES - 1}".encode()
        )
        self.assert_renamed_pairs_compact("r", RENAME_SERIES)
        for i in range(RENAME_SERIES):
            client.execute_command("TS.ADD", f"rnew:{i}", 3 * BUCKET_MS, 1)
        short = [i for i in range(RENAME_SERIES) if self.range_of(f"rdst:{i}")[-1][0] != 2 * BUCKET_MS]
        assert not short, f"{len(short)} of {RENAME_SERIES} destinations lack bucket 20"

        client.execute_command("DEBUG", "RELOAD", "NOSAVE")
        missing = [key for key in keys if not client.exists(key)]
        assert not missing, f"{len(missing)} of {len(keys)} keys missing after reload: {missing[:10]}"
        assert {key: self.range_of(key) for key in keys} == at_start
        for i in range(RENAME_SERIES):
            assert self.info(f"rdst:{i}")["sourceKey"] == f"rsrc:{i}".encode()

    @pytest.mark.parametrize("renamed", ["dst", "src"])
    def test_info_lists_a_rule_while_its_relink_waits(self, renamed):
        """While the save holds back the relink of a rule pair one end of which was renamed,
        one link still names the old key. TS.INFO lists the rule under the names compaction
        follows instead of dropping it. One transaction renames that end of every pair, so the
        relinks all wait together, behind the save's per-key delay.

        Only a rule shows its stored name (`rulesState`), so the renamed-destination case
        checks that relinks were still waiting; the renamed-source case runs the same timing."""
        client = self.client
        self.create_rule_pairs("i", RENAME_SERIES)
        source = (lambda i: f"inew:{i}") if renamed == "src" else (lambda i: f"isrc:{i}")
        dest = (lambda i: f"inew:{i}") if renamed == "dst" else (lambda i: f"idst:{i}")
        self.start_slow_forkless_save(RENAME_SAVE_DELAY_US)
        pipe = client.pipeline(transaction=True)
        for i in range(RENAME_SERIES):
            pipe.execute_command("RENAME", f"i{renamed}:{i}", f"inew:{i}")
        pipe.execute()

        waiting = 0
        for i in range(RENAME_SERIES):
            rules = [rule[0] for rule in self.info(source(i))["rules"]]
            # Read after TS.INFO: a rule still naming the old key now did then too.
            flat = client.execute_command("TS.INFO", source(i), "DEBUG")
            stored = [state[0] for state in dict(zip(flat[::2], flat[1::2]))[b"rulesState"]]
            assert rules == [dest(i).encode()], (i, stored)
            waiting += stored == [f"idst:{i}".encode()]
        if renamed == "dst":
            assert waiting, "every relink had run: the test saw none waiting"
        client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()

    def assert_both_ends_renamed(self, prefix, count):
        """Each `{prefix}nsrc:i` and `{prefix}ndst:i` name each other, and the rule compacts."""
        client = self.client
        broken = [
            i for i in range(count)
            if self.info(f"{prefix}ndst:{i}")["sourceKey"] != f"{prefix}nsrc:{i}".encode()
            or [rule[0] for rule in self.info(f"{prefix}nsrc:{i}")["rules"]]
            != [f"{prefix}ndst:{i}".encode()]
        ]
        assert not broken, f"{len(broken)} of {count} renamed pairs lost their link: {broken[:10]}"
        for i in range(count):
            client.execute_command("TS.ADD", f"{prefix}nsrc:{i}", 3 * BUCKET_MS, 1)
        short = [
            i for i in range(count)
            if self.range_of(f"{prefix}ndst:{i}")[-1][0] != 2 * BUCKET_MS
        ]
        assert not short, f"{len(short)} of {count} destinations lack bucket 20"

    def rename_both_ends_during_the_save(self, prefix, transaction):
        """Renames both ends of every rule pair while the save runs, the source first in odd
        pairs and the destination first in even ones, then checks the links and the snapshot."""
        client = self.client
        self.create_rule_pairs(prefix, RENAME_SERIES)
        keys = [f"{prefix}{side}:{i}" for i in range(RENAME_SERIES) for side in ("src", "dst")]
        at_start = {key: self.range_of(key) for key in keys}

        self.start_slow_forkless_save(RENAME_SAVE_DELAY_US)
        for i in range(RENAME_SERIES):
            renames = [(f"{prefix}src:{i}", f"{prefix}nsrc:{i}"),
                       (f"{prefix}dst:{i}", f"{prefix}ndst:{i}")]
            pipe = client.pipeline(transaction=transaction)
            for old, new in renames if i % 2 else reversed(renames):
                pipe.execute_command("RENAME", old, new)
            pipe.execute()
        client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()
        assert client.info("persistence")["rdb_last_bgsave_type"] == "forkless"

        self.assert_both_ends_renamed(prefix, RENAME_SERIES)
        client.execute_command("DEBUG", "RELOAD", "NOSAVE")
        assert {key: self.range_of(key) for key in keys} == at_start
        for i in range(RENAME_SERIES):
            assert self.info(f"{prefix}dst:{i}")["sourceKey"] == f"{prefix}src:{i}".encode()

    def test_renaming_both_ends_in_a_transaction_keeps_the_rule(self):
        """The relinks of a transaction's renames run only after EXEC. By then the first
        rename's partner has been renamed too, and the second rename found its partner under
        the old name: each relink has to be brought up to date by the renames after it."""
        self.rename_both_ends_during_the_save("t", transaction=True)

    def test_renaming_both_ends_back_to_back_keeps_the_rule(self):
        """Without a transaction, the first rename's relink can still be waiting for the save
        to release its partner when the second rename moves that partner."""
        self.rename_both_ends_during_the_save("b", transaction=False)

    @pytest.mark.parametrize("renamed", ["dst", "src"])
    def test_renaming_back_during_the_save_keeps_the_rule(self, renamed):
        """A transaction renames one end of every rule pair and renames it back, so the first
        rename's relink still waits at the second. The partner names the right key all along:
        a relink of that key to itself dropped the source's rule."""
        client = self.client
        self.create_rule_pairs("u", RENAME_SERIES)
        self.start_slow_forkless_save(RENAME_SAVE_DELAY_US)
        for i in range(RENAME_SERIES):
            pipe = client.pipeline(transaction=True)
            pipe.execute_command("RENAME", f"u{renamed}:{i}", f"utmp:{i}")
            pipe.execute_command("RENAME", f"utmp:{i}", f"u{renamed}:{i}")
            pipe.execute()
        client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()
        assert client.info("persistence")["rdb_last_bgsave_type"] == "forkless"

        broken = [
            i for i in range(RENAME_SERIES)
            if self.info(f"udst:{i}")["sourceKey"] != f"usrc:{i}".encode()
            or [rule[0] for rule in self.info(f"usrc:{i}")["rules"]] != [f"udst:{i}".encode()]
        ]
        assert not broken, f"{len(broken)} of {RENAME_SERIES} pairs lost their link: {broken[:10]}"
        for i in range(RENAME_SERIES):
            client.execute_command("TS.ADD", f"usrc:{i}", 3 * BUCKET_MS, 1)
        short = [
            i for i in range(RENAME_SERIES) if self.range_of(f"udst:{i}")[-1][0] != 2 * BUCKET_MS
        ]
        assert not short, f"{len(short)} of {RENAME_SERIES} destinations lack bucket 20"

    # Each case runs in one transaction on a source with a SUM/10 rule to `a` and a MAX/50 rule to
    # `b`, and gives the rules it must leave, as (destination, bucket, aggregator).
    RELINK_ORDER = {
        # The rename onto `b` drops its rule; the one after it must move `a`'s, not `b`'s.
        "back": ([("RENAME", "a", "b"), ("RENAME", "b", "a")], [("a", 10, "SUM")]),
        "onward": ([("RENAME", "a", "b"), ("RENAME", "b", "c")], [("c", 10, "SUM")]),
        "swap": (
            [("RENAME", "a", "tmp"), ("RENAME", "b", "a"), ("RENAME", "tmp", "b")],
            [("a", 50, "MAX"), ("b", 10, "SUM")],
        ),
        # A rule made after a rename, under a name its relink mentions, is no part of it.
        "new rule under the old name": (
            [("RENAME", "a", "c"), ("TS.CREATE", "a"),
             ("TS.CREATERULE", "s", "a", "AGGREGATION", "MIN", 20)],
            [("a", 20, "MIN"), ("b", 50, "MAX"), ("c", 10, "SUM")],
        ),
        "new rule under the new name": (
            [("RENAME", "a", "b"), ("DEL", "b"), ("TS.CREATE", "b"),
             ("TS.CREATERULE", "s", "b", "AGGREGATION", "MIN", 20), ("RENAME", "b", "c")],
            [("c", 20, "MIN")],
        ),
        "deleted rule": (
            [("RENAME", "a", "b"), ("TS.DELETERULE", "s", "b")], [],
        ),
    }

    @pytest.mark.parametrize("saving", [False, True], ids=["no save", "save"])
    @pytest.mark.parametrize("case", RELINK_ORDER)
    def test_renames_during_the_save_leave_the_rules_they_leave_without_one(self, case, saving):
        """Relinks held back by a save run later, together, and must still act in the order of
        the renames. Folding two renames of a series into one relink forgot that the first had
        overwritten a destination, whose rule then replaced the live one."""
        client = self.client
        count = 50
        commands, expected = self.RELINK_ORDER[case]
        for i in range(count):
            for key in "sab":
                client.execute_command("TS.CREATE", f"{key}:{i}")
            client.execute_command("TS.CREATERULE", f"s:{i}", f"a:{i}", "AGGREGATION", "SUM", 10)
            client.execute_command("TS.CREATERULE", f"s:{i}", f"b:{i}", "AGGREGATION", "MAX", 50)
        if saving:
            self.start_slow_forkless_save()

        def rules_of(i):
            rules = self.info(f"s:{i}")["rules"]
            return sorted((r[0].decode().split(":")[0], r[1], r[2].decode()) for r in rules)

        keys = {"s", "a", "b", "c", "tmp"}
        during = []
        for i in range(count):
            pipe = client.pipeline(transaction=True)
            for command in commands:
                pipe.execute_command(*(f"{arg}:{i}" if arg in keys else arg for arg in command))
            # Inside the transaction no relink has run yet: TS.INFO has to follow them.
            pipe.execute_command("TS.INFO", f"s:{i}")
            flat = pipe.execute()[-1]
            rules = dict(zip(flat[::2], flat[1::2]))[b"rules"]
            during.append(
                sorted((r[0].decode().split(":")[0], r[1], r[2].decode()) for r in rules)
            )
        if saving:
            client.config_set("rdb-key-save-delay", 0)
            self.server.wait_for_save_done()
            assert client.info("persistence")["rdb_last_bgsave_type"] == "forkless"
        wrong = {i: during[i] for i in range(count) if during[i] != expected}
        assert not wrong, f"{len(wrong)} of {count} wrong inside the transaction: {wrong}"
        # The last retry comes up to 160 ms after the save ends.
        wait_for_true(lambda: all(rules_of(i) == expected for i in range(count)))
        for i in range(count):
            client.execute_command("TS.ADD", f"s:{i}", 1, 7)
            client.execute_command("TS.ADD", f"s:{i}", 1000, 1)
            assert rules_of(i) == expected, i
            for dest, _, _ in expected:
                assert self.range_of(f"{dest}:{i}") == [[0, b"7"]], (i, dest)

    def client_of(self, db):
        """A client of its own for `db`: the shared one stays in database 0."""
        return Valkey(host=self.server.bind_ip, port=self.server.port, db=db, socket_timeout=30)

    def assert_rules_feed(self, client, expected):
        """Once no relink waits, each `source: [destinations]` of `expected` lists exactly those
        rules, each destination names the source, and a closed bucket reaches it."""
        def actual():
            return {
                source: sorted(rule[0].decode() for rule in self.info(source, client)["rules"])
                for source in expected
            }

        # The last retry comes up to 160 ms after the save ends. A wrong relink runs then too, so
        # the links are compared only after it has had its turn.
        time.sleep(0.4)
        found = actual()
        wrong = {s: found[s] for s in expected if found[s] != sorted(expected[s])}
        assert not wrong, f"{len(wrong)} of {len(expected)} sources have wrong rules: " \
                          f"{dict(list(wrong.items())[:4])}"
        for source, dests in expected.items():
            for dest in dests:
                assert self.info(dest, client)["sourceKey"] == source.encode(), dest
            client.execute_command("TS.ADD", source, 3 * BUCKET_MS, 1)
            client.execute_command("TS.ADD", source, 100 * BUCKET_MS, 1)
            for dest in dests:
                reply = client.execute_command("TS.RANGE", dest, "-", "+")
                assert reply and reply[-1][0] == 3 * BUCKET_MS, (source, dest, reply)

    def finish_forkless_save(self):
        self.client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()
        assert self.client.info("persistence")["rdb_last_bgsave_type"] == "forkless"

    @pytest.mark.parametrize("saving", [False, True], ids=["no save", "save"])
    @pytest.mark.parametrize("how", ["swapdb", "move", "move in the transaction"])
    def test_a_relink_follows_its_partner_to_another_database(self, how, saving):
        """A transaction renames every destination, then both ends of each rule go to database 1.
        The source's relink waits under the database it was in, and has to go along: the rule
        would keep naming the old key, and the next write drop it. Database 1's own pairs, under
        the same names, come to database 0 with SWAPDB, where no relink may touch them."""
        client, other = self.client, self.client_of(1)
        count = RENAME_SERIES
        self.create_rule_pairs("x", count)
        if how == "swapdb":
            for i in range(count):
                for key in ("xsrc", "xdst"):
                    other.execute_command("TS.CREATE", f"{key}:{i}")
                other.execute_command(
                    "TS.CREATERULE", f"xsrc:{i}", f"xdst:{i}", "AGGREGATION", "SUM", BUCKET_MS
                )
        if saving:
            self.start_slow_forkless_save(RENAME_SAVE_DELAY_US)
        pipe = client.pipeline(transaction=True)
        for i in range(count):
            pipe.execute_command("RENAME", f"xdst:{i}", f"xnew:{i}")
            if how == "move in the transaction":
                pipe.move(f"xsrc:{i}", 1)
                pipe.move(f"xnew:{i}", 1)
        if how == "swapdb":
            pipe.execute_command("SWAPDB", 0, 1)
        pipe.execute()
        if how == "move":
            for i in range(count):
                client.move(f"xsrc:{i}", 1)
                client.move(f"xnew:{i}", 1)
        if saving:
            self.finish_forkless_save()

        self.assert_rules_feed(other, {f"xsrc:{i}": [f"xnew:{i}"] for i in range(count)})
        if how == "swapdb":
            self.assert_rules_feed(client, {f"xsrc:{i}": [f"xdst:{i}"] for i in range(count)})

    @pytest.mark.parametrize("saving", [False, True], ids=["no save", "save"])
    @pytest.mark.parametrize("how", ["restore", "policy source", "policy destination"])
    def test_a_relink_ends_with_the_partner_it_was_for(self, how, saving):
        """A transaction renames one end of every rule pair, then puts another series, with links
        of its own, under the other end's key. The relink waiting for that key was for the series
        that is gone: run on the new one, it takes a rule from the destination that rule names."""
        client = self.client
        count = 100
        if how == "restore":
            for i in range(count):
                for key in ("osrc", "odst"):
                    client.execute_command("TS.CREATE", f"{key}:{i}")
                client.execute_command(
                    "TS.CREATERULE", f"osrc:{i}", f"odst:{i}", "AGGREGATION", "SUM", BUCKET_MS
                )
            rollup = "odst:{}".format
        else:
            client.config_set("ts.ts-compaction-policy", "sum:10ms:0ms")
            for i in range(count):
                client.execute_command("TS.ADD", f"osrc:{i}", 0, 1)
            suffix = self.info("osrc:0")["rules"][0][0].decode().removeprefix("osrc:0")
            rollup = f"osrc:{{}}{suffix}".format
        payloads = [(client.dump(f"osrc:{i}"), client.dump(rollup(i))) for i in range(count)]

        if saving:
            self.start_slow_forkless_save(RENAME_SAVE_DELAY_US)
        for i in range(count):
            pipe = client.pipeline(transaction=True)
            if how == "policy destination":
                # The new `osrc` makes a new rollup under the key the relink waits for.
                pipe.execute_command("RENAME", f"osrc:{i}", f"oold:{i}")
                pipe.execute_command("DEL", rollup(i))
                pipe.execute_command("TS.ADD", f"osrc:{i}", 0, 1)
            else:
                pipe.execute_command("RENAME", rollup(i), f"oold:{i}")
                if how == "restore":
                    # Both ends of the pair, as they were dumped.
                    pipe.execute_command("RESTORE", rollup(i), 0, payloads[i][1])
                    pipe.execute_command("RESTORE", f"osrc:{i}", 0, payloads[i][0], "REPLACE")
                else:
                    pipe.execute_command("DEL", f"osrc:{i}")
                    pipe.execute_command("TS.ADD", f"osrc:{i}", 0, 1)
            pipe.execute()
        if saving:
            self.finish_forkless_save()
        self.assert_rules_feed(client, {f"osrc:{i}": [rollup(i)] for i in range(count)})

    @pytest.mark.parametrize("saving", [False, True], ids=["no save", "save"])
    def test_a_relink_ends_with_the_dataset_it_was_for(self, saving):
        """Loading another dataset empties this one first. A relink that still waits is not for
        the series of the same names the load brings."""
        client = self.client
        self.create_rule_pairs("l", RENAME_SERIES)
        client.execute_command("SAVE")
        if saving:
            self.start_slow_forkless_save(RENAME_SAVE_DELAY_US)
        pipe = client.pipeline(transaction=True)
        for i in range(RENAME_SERIES):
            pipe.execute_command("RENAME", f"ldst:{i}", f"lnew:{i}")
        pipe.execute()
        client.execute_command("DEBUG", "RELOAD", "NOSAVE")
        client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()
        self.assert_rules_feed(client, {f"lsrc:{i}": [f"ldst:{i}"] for i in range(RENAME_SERIES)})

    def restart_after(self, *shutdown):
        """Stops the server with the `shutdown` command and starts it on the file that left."""
        with pytest.raises(ConnectionError):
            self.client.execute_command(*shutdown)
        self.server.server.wait(30)
        self.server.server = None
        self.server.start()
        self.client = self.server.get_new_client()
        wait_for_equal(lambda: self.client.info("persistence")["loading"], 0)

    @pytest.mark.parametrize("saving", [False, True], ids=["no save", "save"])
    @pytest.mark.parametrize("renamed", ["dst", "src"])
    @pytest.mark.parametrize("how", ["shutdown", "dump"])
    def test_a_series_is_written_out_with_the_links_its_relinks_leave(self, how, renamed, saving):
        """The relinks of a rename that wait for one save are in memory only. Whatever else
        writes a series out meanwhile holds the renamed end under its new name, so it has to
        write the partner's link with that name too: nothing repairs it once it is loaded."""
        client = self.client
        self.create_rule_pairs("w", RENAME_SERIES)
        partner = "wdst" if renamed == "src" else "wsrc"
        if saving:
            self.start_slow_forkless_save(RENAME_SAVE_DELAY_US)
        pipe = client.pipeline(transaction=True)
        for i in range(RENAME_SERIES):
            pipe.execute_command("RENAME", f"w{renamed}:{i}", f"wnew:{i}")
        if how == "dump":
            for i in range(RENAME_SERIES):
                pipe.dump(f"{partner}:{i}")
        reply = pipe.execute()

        if how == "shutdown":
            self.restart_after("SHUTDOWN", "SAVE")
        else:
            if saving:
                self.finish_forkless_save()
            for i, payload in enumerate(reply[RENAME_SERIES:]):
                client.restore(f"{partner}:{i}", 0, payload, replace=True)

        client = self.client
        client.config_set("rdb-key-save-delay", 0)
        assert client.dbsize() == 2 * RENAME_SERIES
        source, dest = ("wnew", "wdst") if renamed == "src" else ("wsrc", "wnew")
        self.assert_rules_feed(
            client, {f"{source}:{i}": [f"{dest}:{i}"] for i in range(RENAME_SERIES)}
        )

    def test_a_rename_during_a_full_sync_relinks_on_the_replica(self):
        """During a full sync, every destination ends up naming the renamed source on both
        sides. The primary relinks a destination the save holds only once it's sent; the
        replica relinks what it has from its own rename event, and `TS._RELINK` is replicated in
        case it has a partner the forwarded RENAME didn't reach. Half the renames go onto
        existing keys, half onto new names."""
        client = self.client
        self.create_rule_pairs("f", SYNC_SERIES)
        for i in range(0, SYNC_SERIES, 2):
            client.execute_command("SET", f"fnew:{i}", "placeholder")
        replica_client = self.start_slow_full_sync()
        for i in range(SYNC_SERIES):
            client.execute_command("RENAME", f"fsrc:{i}", f"fnew:{i}")
        self.finish_full_sync(replica_client)
        wait_for_true(
            lambda: self.info(f"fdst:{SYNC_SERIES - 1}")["sourceKey"]
            == f"fnew:{SYNC_SERIES - 1}".encode()
        )
        assert client.execute_command("WAIT", 1, 10_000) == 1

        self.assert_renamed_pairs_compact("f", SYNC_SERIES)
        stale = [
            i for i in range(SYNC_SERIES)
            if self.info(f"fdst:{i}", replica_client)["sourceKey"] != f"fnew:{i}".encode()
        ]
        assert not stale, f"{len(stale)} of {SYNC_SERIES} replica destinations name the old source"

    # Case -> (renames, the rules left, as `holder: [(destination, bucket, aggregation)]`), for a
    # source `s` with a rule for `a` (SUM, 10 ms) and one for `b` (MAX, 50 ms), and `a` with one
    # for `d` (SUM, 100 ms).
    RENAMES = {
        "onto a destination": (["a b"], {"s": [("b", 10, "SUM")], "b": [("d", 100, "SUM")]}),
        "there and back": (["a b", "b a"], {"s": [("a", 10, "SUM")], "a": [("d", 100, "SUM")]}),
        # These two take a name again that an earlier rename freed.
        "rotated": (
            ["a c", "b a"],
            {"s": [("a", 50, "MAX"), ("c", 10, "SUM")], "c": [("d", 100, "SUM")]},
        ),
        "swapped": (
            ["a c", "b a", "c b"],
            {"s": [("a", 50, "MAX"), ("b", 10, "SUM")], "b": [("d", 100, "SUM")]},
        ),
        "source": (
            ["s t"], {"t": [("a", 10, "SUM"), ("b", 50, "MAX")], "a": [("d", 100, "SUM")]},
        ),
        # The source is renamed while its own relink may still wait.
        "destination, then source": (
            ["a b", "s t"], {"t": [("b", 10, "SUM")], "b": [("d", 100, "SUM")]},
        ),
        "end of the chain": (
            ["d e"], {"s": [("a", 10, "SUM"), ("b", 50, "MAX")], "a": [("e", 100, "SUM")]},
        ),
    }
    RENAME_KEYS = "sabcdet"

    def create_chains(self, count):
        """`count` chains per case of RENAMES. Returns their (case, suffix) pairs, shuffled."""
        pipe = self.client.pipeline(transaction=False)
        chains = [(case, f"{n}:{i}") for n, case in enumerate(self.RENAMES) for i in range(count)]
        for _, i in chains:
            for key in "sabd":
                pipe.execute_command("TS.CREATE", f"{key}:{i}")
            for source, dest, agg, bucket in (
                ("s", "a", "SUM", 10), ("s", "b", "MAX", 50), ("a", "d", "SUM", 100)
            ):
                pipe.execute_command(
                    "TS.CREATERULE", f"{source}:{i}", f"{dest}:{i}", "AGGREGATION", agg, bucket
                )
        pipe.execute()
        # Keys nothing writes, so the save outlasts the commands, which wait for the keys they name.
        self.client.execute_command("DEBUG", "POPULATE", 3_000, "filler")
        random.Random(7).shuffle(chains)
        return chains

    def chain_states(self, chains, client):
        """For each chain, what each of its keys holds: its rules, its source and its samples."""
        pipe = client.pipeline(transaction=False)
        for _, i in chains:
            for key in self.RENAME_KEYS:
                pipe.execute_command("TS.INFO", f"{key}:{i}")
                pipe.execute_command("TS.RANGE", f"{key}:{i}", "-", "+")
        replies = iter(pipe.execute(raise_on_error=False))
        states = []
        for _ in chains:
            state = {}
            for key in self.RENAME_KEYS:
                info, samples = next(replies), next(replies)
                if isinstance(info, Exception):
                    continue
                info = dict(zip(info[::2], info[1::2]))
                source = info[b"sourceKey"]
                state[key] = (
                    sorted((r[0].decode()[0], r[1], r[2].decode()) for r in info[b"rules"]),
                    source and source.decode()[0],
                    samples,
                )
            states.append(state)
        return states

    def assert_copy_matches(self, chains, primary, copy_states):
        """The primary holds the rules RENAMES names, and the copy all that the primary does."""
        wrong_primary, wrong_copy = {}, {}
        for (case, i), here, there in zip(chains, primary, copy_states):
            rules = {key: rules for key, (rules, _, _) in here.items() if rules}
            sources = {dest: key for key, held in rules.items() for dest, _, _ in held}
            linked = {key: source for key, (_, source, _) in here.items() if source}
            if rules != self.RENAMES[case][1] or linked != sources:
                wrong_primary.setdefault(case, []).append(here)
            if there != here:
                wrong_copy.setdefault(case, []).append((here, there))
        for where, wrong in (("primary", wrong_primary), ("copy", wrong_copy)):
            counts = {case: len(chains) for case, chains in wrong.items()}
            assert not wrong, f"wrong on the {where}: {counts}, e.g. {next(iter(wrong.values()))[0]}"

    def start_replica(self):
        _, replica_client = self.create_server(
            testdir=self.testdir,
            server_path=VALKEY_SERVER_PATH,
            args={
                "loadmodule": f"{self.resolve_module_path()} debug-mode yes ts-forkless-saves yes",
                "forkless-infrastructure-enabled": "yes",
                "forkless-policy": "prefer-forkless",
                "save": "",
                "dbfilename": "replica.rdb",
            },
        )
        replica_client.execute_command("REPLICAOF", self.server.bind_ip, self.server.port)
        return replica_client

    def rename_chains(self, chains, transaction):
        for case, i in chains:
            pipe = self.client.pipeline(transaction=transaction)
            for rename in self.RENAMES[case][0]:
                old, new = rename.split()
                pipe.execute_command("RENAME", f"{old}:{i}", f"{new}:{i}")
            pipe.execute()

    @pytest.mark.parametrize("transaction", [True, False], ids=["multi", "single"])
    @pytest.mark.parametrize("copy", ["online replica", "aof", "disk sync", "diskless sync"])
    def test_renames_during_the_save_reach_every_copy(self, copy, transaction):
        """Every copy made from the primary's commands ends up with the primary's rules. All of
        them relink from the RENAME they replay. `TS._RELINK` follows, for a diskless sync that
        had sent a partner but not the renamed series: it must do no harm where the relink has
        already run, also when a later rename took the old name again. And a diskless sync must
        not send a partner, relinked, ahead of the RENAME that relinks it."""
        client = self.client
        count = 40
        chains = self.create_chains(count)
        client.config_set("repl-diskless-sync", "yes" if copy != "disk sync" else "no")
        client.config_set("repl-diskless-sync-delay", 0)
        replica_client = None
        if copy == "online replica":
            replica_client = self.start_replica()
            wait_for_equal(
                lambda: replica_client.info("replication")["master_link_status"], "up", timeout=30
            )
            self.start_slow_forkless_save(2_000)
        elif copy == "aof":
            client.config_set("appendonly", "yes")
            wait_for_equal(
                lambda: client.info("persistence")["aof_rewrite_in_progress"]
                + client.info("persistence")["aof_rewrite_scheduled"], 0, timeout=30
            )
            self.start_slow_forkless_save(2_000)
        else:
            client.config_set("rdb-key-save-delay", 2_000)
            replica_client = self.start_replica()
            wait_for_equal(lambda: client.info("persistence")["rdb_bgsave_in_progress"], 1)
            assert client.info("persistence")["rdb_current_bgsave_type"] == "forkless"

        self.rename_chains(chains, transaction)
        assert client.info("persistence")["rdb_bgsave_in_progress"] == 1, "the save ended early"
        client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()
        # The last retry comes up to 160 ms after the save ends; nothing shows a pending relink.
        time.sleep(0.5)
        for _, i in chains:
            source = "s" if client.exists(f"s:{i}") else "t"
            client.execute_command("TS.ADD", f"{source}:{i}", 1, 7)
            client.execute_command("TS.ADD", f"{source}:{i}", 1000, 1)
            client.execute_command("TS.ADD", f"{source}:{i}", 2000, 1)

        if copy == "aof":
            primary = self.chain_states(chains, client)
            client.execute_command("DEBUG", "LOADAOF")
            self.assert_copy_matches(chains, primary, self.chain_states(chains, client))
            return
        wait_for_equal(
            lambda: replica_client.info("replication")["master_link_status"], "up", timeout=30
        )
        assert client.execute_command("WAIT", 1, 10_000) == 1
        self.assert_copy_matches(
            chains, self.chain_states(chains, client), self.chain_states(chains, replica_client)
        )

    @pytest.mark.parametrize("write", ["TS.ADD", "TS.MADD", "TS.INCRBY", "TS.ADDBULK", "TS.DEL",
                                       "TS.MDEL"])
    def test_a_write_right_after_a_rename_reaches_a_syncing_replica(self, write):
        """A write can come before the relink a rename left waiting has run. The primary follows
        the new names meanwhile, but the replica applies the write to the links it was sent: a
        rule whose destination it can't find is dropped, and the bucket is lost. So the relinks
        of every series the write reaches go first, down the chain too."""
        client = self.client
        count = 40
        chains = self.create_chains(count)
        for _, i in chains:
            client.execute_command("TS.ADD", f"s:{i}", 1, 7)
            client.execute_command("TS.ADD", f"s:{i}", 11, 7)
            client.execute_command("TS.ALTER", f"s:{i}", "LABELS", "chain", i)
        client.config_set("repl-diskless-sync", "yes")
        client.config_set("repl-diskless-sync-delay", 0)
        client.config_set("rdb-key-save-delay", 2_000)
        replica_client = self.start_replica()
        wait_for_equal(lambda: client.info("persistence")["rdb_bgsave_in_progress"], 1)
        assert client.info("persistence")["rdb_current_bgsave_type"] == "forkless"

        for case, i in chains:
            self.rename_chains([(case, i)], False)
            source = f"{'t' if 's t' in self.RENAMES[case][0] else 's'}:{i}"
            args = {
                "TS.ADD": (source, 1000, 1),
                "TS.MADD": (source, 1000, 1, source, 2000, 1),
                "TS.INCRBY": (source, 1, "TIMESTAMP", 1000),
                "TS.ADDBULK": (source, '{"values":[1,1],"timestamps":[1000,2000]}'),
                "TS.DEL": (source, 0, 5),
                "TS.MDEL": (0, 5, "FILTER", f"chain={i}"),
            }[write]
            retrying(write, *args, client=client)
        assert client.info("persistence")["rdb_bgsave_in_progress"] == 1, "the sync ended early"
        self.finish_full_sync(replica_client)
        time.sleep(0.5)
        assert client.execute_command("WAIT", 1, 10_000) == 1
        self.assert_copy_matches(
            chains, self.chain_states(chains, client), self.chain_states(chains, replica_client)
        )

    def test_a_batch_right_after_a_rename_keeps_its_order(self):
        """A batch into a rule whose destination has IGNORE is applied in parts, to leave the
        buckets its single writes would. That has to hold while the relink of a renamed
        destination waits: looked up by its old name, the destination was missing, and the batch
        was applied at once."""
        client = self.client
        count = 100
        batch = [(21, 1), (5, 100), (31, 1)]
        for i in range(count):
            client.execute_command("TS.CREATE", f"s:{i}")
            client.execute_command(
                "TS.CREATE", f"a:{i}", "DUPLICATE_POLICY", "LAST", "IGNORE", 1000, 5
            )
            client.execute_command("TS.CREATERULE", f"s:{i}", f"a:{i}", "AGGREGATION", "SUM", 10)
            client.execute_command("TS.MADD", f"s:{i}", 1, 1, f"s:{i}", 11, 1)
        # The first series is the control: the same samples, one at a time.
        for timestamp, value in batch:
            client.execute_command("TS.ADD", "s:0", timestamp, value)
        expected = self.range_of("a:0")
        assert expected == [[0, b"101"], [20, b"1"]]

        self.start_slow_forkless_save(5_000)
        for i in range(1, count):
            client.execute_command("RENAME", f"a:{i}", f"c:{i}")
            items = [arg for timestamp, value in batch for arg in (f"s:{i}", timestamp, value)]
            retrying("TS.MADD", *items, client=client)
        client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()
        wrong = {i: self.range_of(f"c:{i}") for i in range(1, count)}
        wrong = {i: samples for i, samples in wrong.items() if samples != expected}
        assert not wrong, f"{len(wrong)} of {count - 1} differ from single writes: {wrong}"

    def rdb_metric(self, name):
        flat = self.client.execute_command("TS._DEBUG", "METRICS", "rdb")
        return int({flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}[name])

    AUTO_CREATES = [
        ("TS.ADD", "auto:add", 1000, 1),
        ("TS.INCRBY", "auto:incr", 1, "TIMESTAMP", 1000),
        ("TS.ADDBULK", "auto:bulk", '{"values":[1],"timestamps":[1000]}'),
    ]

    def test_a_full_sync_refuses_writes_that_create_a_series(self):
        """Creating a series propagates several commands (the resolved TS.CREATE, the write, and
        a TS.CREATE and TS.CREATERULE for each policy destination). During a diskless forkless
        full sync the server re-checks the keys a command created on every one of them and
        aborts (valkey-io/valkey#6001). So for as long as the sync runs, a write that would
        create a series replies TRYAGAIN, and creates nothing. TS.CREATE propagates once and
        writes to existing series aren't affected. Once the sync ends, the same writes create
        their series, policy destinations included, on both sides."""
        client = self.client
        keys = [f"have:{i}" for i in range(SYNC_SERIES)]
        pipe = client.pipeline(transaction=False)
        for key in keys:
            pipe.execute_command("TS.ADD", key, 1, 1)
        pipe.execute()
        client.execute_command("CONFIG", "SET", "ts.ts-compaction-policy", "avg:1M:1d")
        refusals = self.rdb_metric("rdb_forkless_create_refusals_total")
        replica_client = self.start_slow_full_sync()

        for command, key, *args in self.AUTO_CREATES:
            with pytest.raises(ResponseError) as refused:
                client.execute_command(command, key, *args)
            assert str(refused.value).startswith("TRYAGAIN"), (command, refused.value)
            assert "full sync" in str(refused.value)
            assert not client.exists(key)
        assert client.execute_command("TS.ADD", keys[0], 2, 2) == 2
        assert client.execute_command("TS.CREATE", "explicit") == b"OK"
        assert client.info("persistence")["rdb_bgsave_in_progress"] == 1
        assert self.rdb_metric("rdb_forkless_create_refusals_total") == refusals + 3
        self.finish_full_sync(replica_client)

        for command, key, *args in self.AUTO_CREATES:
            client.execute_command(command, key, *args)
            assert [rule[0] for rule in self.info(key)["rules"]] == [f"{key}_AVG_60000".encode()]
        assert client.execute_command("WAIT", 1, 10_000) == 1
        for command, key, *args in self.AUTO_CREATES:
            assert replica_client.execute_command("TS.RANGE", key, "-", "+") == [[1000, b"1"]]
            assert replica_client.exists(f"{key}_AVG_60000")
        assert replica_client.exists("explicit")

    def test_a_disk_save_lets_writes_create_series(self):
        """A forkless disk save keeps the snapshot consistent another way and doesn't trip that
        check: with no replica waiting for a full sync, a write creates its series as usual."""
        client = self.client
        for i in range(SERIES):
            client.execute_command("TS.ADD", f"have:{i}", 1, 1)
        refusals = self.rdb_metric("rdb_forkless_create_refusals_total")
        self.start_slow_forkless_save()
        for command, key, *args in self.AUTO_CREATES:
            client.execute_command(command, key, *args)
            assert client.exists(key), command
        assert self.rdb_metric("rdb_forkless_create_refusals_total") == refusals
        self.client.config_set("rdb-key-save-delay", 0)
        self.server.wait_for_save_done()

    def server_without_forkless_saves(self, dbfilename):
        """A second server that loads the module without `ts-forkless-saves`."""
        return self.create_server(
            testdir=self.testdir,
            server_path=VALKEY_SERVER_PATH,
            args={
                "loadmodule": f"{self.resolve_module_path()} debug-mode yes",
                "forkless-infrastructure-enabled": "yes",
                "forkless-policy": "prefer-forkless",
                "save": "",
                "dbfilename": dbfilename,
            },
        )

    def test_without_the_config_a_save_forks(self):
        """`ts-forkless-saves` is off by default: the module doesn't declare forkless support,
        so the server falls back to a fork even with `forkless-policy prefer-forkless`."""
        server, client = self.server_without_forkless_saves("off.rdb")
        client.execute_command("TS.CREATE", "k")
        assert client.config_get("ts.ts-forkless-saves") == {"ts.ts-forkless-saves": "no"}
        before = client.info("debug")["forkless_fallbacks_module"]
        client.bgsave()
        server.wait_for_save_done()
        assert client.info("persistence")["rdb_last_bgsave_type"] == "fork"
        assert client.info("debug")["forkless_fallbacks_module"] == before + 1

    def test_a_replica_without_the_config_gets_a_forked_full_sync(self):
        """A forkless full sync streams commands inline, which a replica takes only if all its
        modules handle forkless. A replica that loads this one without the config doesn't
        advertise it, so the primary forks for it, and the replica gets every series."""
        client = self.client
        for i in range(SERIES):
            client.execute_command("TS.ADD", f"r6:{i}", 1, i)
        before = client.info("debug")["forkless_fallbacks_missing_inband_repl"]
        client.config_set("repl-diskless-sync", "yes")
        client.config_set("repl-diskless-sync-delay", 0)
        _, replica_client = self.server_without_forkless_saves("replica-off.rdb")
        replica_client.execute_command("REPLICAOF", self.server.bind_ip, self.server.port)
        wait_for_equal(
            lambda: replica_client.info("replication")["master_link_status"], "up", timeout=30
        )
        assert client.execute_command("WAIT", 1, 10_000) == 1
        assert client.info("debug")["forkless_fallbacks_missing_inband_repl"] == before + 1
        assert replica_client.dbsize() == SERIES



# The replica's own save: enough pairs, slowed enough, that the primary's writes run through
# most of it (about 6 s).
REPLICA_SERIES = 300
REPLICA_SAVE_DELAY_US = 10_000


class TestForklessSaveOnReplica(ValkeyTimeSeriesTestCaseBase):
    """A replica that runs its own forkless save (`docs/topics/forkless-saves.md`, "Replicas").

    The server coordinates the keys a replicated command declares: the primary's link waits
    while the save holds one. The module's writes to keys the command doesn't declare can't be
    coordinated there, since a replica can neither refuse nor delay its primary's writes. They
    are applied as they come: a series the save hasn't reached takes the write and drops out of
    the snapshot, and one the save holds at that moment misses it. These tests pin that the
    replica keeps up, that what it misses is exactly what it counts and logs, and that its
    snapshot holds every series it does hold as it was when the save started.

    The primary doesn't take part in forkless saves, so the replica's full sync forks."""

    @pytest.fixture(autouse=True)
    def setup_test(self, request):
        self.server, self.client = self.create_server(
            testdir=self.testdir,
            server_path=VALKEY_SERVER_PATH,
            args={
                "enable-debug-command": "yes",
                "loadmodule": f"{self.resolve_module_path()} debug-mode yes",
                "save": "",
            },
        )
        self.replica, self.replica_client = self.create_server(
            testdir=self.testdir,
            server_path=VALKEY_SERVER_PATH,
            args={
                "enable-debug-command": "yes",
                "loadmodule": f"{self.resolve_module_path()} debug-mode yes ts-forkless-saves yes",
                "forkless-infrastructure-enabled": "yes",
                "forkless-policy": "prefer-forkless",
                "save": "",
                "dbfilename": "replica-own.rdb",
            },
        )

    def info(self, key, client):
        reply = client.execute_command("TS.INFO", key)
        return {reply[i].decode(): reply[i + 1] for i in range(0, len(reply), 2)}

    def metric(self, section, name):
        flat = self.replica_client.execute_command("TS._DEBUG", "METRICS", section)
        return int({flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}[name])

    def replica_log(self):
        with open(os.path.join(self.replica.cwd, self.replica.args["logfile"])) as log:
            return log.read()

    def create_pairs_and_sync(self):
        """REPLICA_SERIES sources `src:i`, each with a SUM rule into `dst:i` holding the closed
        buckets 0 and 10, then a replica that has them all."""
        pipe = self.client.pipeline(transaction=False)
        for i in range(REPLICA_SERIES):
            pipe.execute_command("TS.CREATE", f"src:{i}")
            pipe.execute_command("TS.CREATE", f"dst:{i}")
            pipe.execute_command(
                "TS.CREATERULE", f"src:{i}", f"dst:{i}", "AGGREGATION", "SUM", BUCKET_MS
            )
            for ts in (0, BUCKET_MS, 2 * BUCKET_MS):
                pipe.execute_command("TS.ADD", f"src:{i}", ts, 1)
        pipe.execute()
        self.replica_client.execute_command("REPLICAOF", self.server.bind_ip, self.server.port)
        wait_for_equal(
            lambda: self.replica_client.info("replication")["master_link_status"], "up",
            timeout=30,
        )
        assert self.client.execute_command("WAIT", 1, 10_000) == 1

    def start_replica_save(self):
        """Starts the replica's own BGSAVE, slowed per key, and skips unless it is forkless."""
        replica = self.replica_client
        replica.config_set("rdb-key-save-delay", REPLICA_SAVE_DELAY_US)
        replica.bgsave()
        wait_for_equal(lambda: replica.info("persistence")["rdb_bgsave_in_progress"], 1)
        save_type = replica.info("persistence").get("rdb_current_bgsave_type")
        if save_type != "forkless":
            replica.config_set("rdb-key-save-delay", 0)
            self.replica.wait_for_save_done()
            pytest.skip(f"BGSAVE ran as {save_type!r}: forkless saves need Valkey 9.2+")
        assert "a forkless save started on a replica" in self.replica_log()

    def finish_replica_save(self):
        self.replica_client.config_set("rdb-key-save-delay", 0)
        self.replica.wait_for_save_done()
        assert self.replica_client.info("persistence")["rdb_last_bgsave_type"] == "forkless"
        assert self.client.execute_command("WAIT", 1, 10_000) == 1

    def load_replica_snapshot(self):
        """A client of a fresh server loaded from the file the replica's save wrote."""
        snapshot = os.path.join(self.replica.cwd, "replica-own-copy.rdb")
        shutil.copyfile(os.path.join(self.replica.cwd, "replica-own.rdb"), snapshot)
        _, client = self.create_server(
            testdir=self.testdir,
            server_path=VALKEY_SERVER_PATH,
            args={
                "loadmodule": f"{self.resolve_module_path()} debug-mode yes",
                "save": "",
                "dbfilename": "replica-own-copy.rdb",
            },
        )
        return client

    def test_compaction_on_a_replica_counts_every_bucket_it_misses(self):
        """While the replica's save runs, the primary closes a bucket on every source, round
        after round. The replica takes every source write. A destination the save holds at that
        moment misses the bucket for good, and each one missed is one compaction failure: the
        replica's destinations hold the primary's buckets less exactly that many. The snapshot
        holds every source as it was when the save started; a destination is there as it was,
        or left out, since the module wrote it before the save reached it."""
        self.create_pairs_and_sync()
        replica = self.replica_client
        sources = [f"src:{i}" for i in range(REPLICA_SERIES)]
        dests = [f"dst:{i}" for i in range(REPLICA_SERIES)]
        at_start = {key: range_of(replica, key) for key in sources + dests}
        failures = self.metric("compaction", "compaction_failures_total")
        unguarded = self.metric("rdb", "rdb_forkless_replicated_unguarded_total")

        self.start_replica_save()
        ts = 3 * BUCKET_MS
        while replica.info("persistence")["rdb_bgsave_in_progress"] == 1 and ts < 2000 * BUCKET_MS:
            pipe = self.client.pipeline(transaction=False)
            for key in sources:
                pipe.execute_command("TS.ADD", key, ts, 1)
            pipe.execute()
            ts += BUCKET_MS
            time.sleep(0.005)
        assert ts > 4 * BUCKET_MS, "the save ended before the primary wrote"
        self.finish_replica_save()

        assert self.metric("rdb", "rdb_forkless_replicated_unguarded_total") > unguarded
        lagging = [key for key in sources if range_of(replica, key) != range_of(self.client, key)]
        assert not lagging, f"{len(lagging)} replica sources differ from the primary's"
        missed = 0
        for key in dests:
            primary_buckets = range_of(self.client, key)
            replica_buckets = range_of(replica, key)
            extra = [bucket for bucket in replica_buckets if bucket not in primary_buckets]
            assert not extra, f"{key} holds buckets the primary's doesn't: {extra[:5]}"
            missed += len(primary_buckets) - len(replica_buckets)
        failed = self.metric("compaction", "compaction_failures_total") - failures
        assert missed == failed, f"missed {missed} buckets, counted {failed} failures"

        snapshot = self.load_replica_snapshot()
        for key in sources:
            assert range_of(snapshot, key) == at_start[key], key
        for key in dests:
            if snapshot.exists(key):
                assert range_of(snapshot, key) == at_start[key], key

    def test_a_rename_on_a_replica_relinks_or_warns(self):
        """The primary renames every source while the replica's save runs. A replica runs no
        post-notification jobs, so it relinks each destination at once: one the save holds at
        that moment keeps naming the old source, with a warning naming it, and loses the rule.
        Every other pair is linked both ways. After the save, each relinked destination gets
        the next bucket its source closes, and each one left stale doesn't."""
        self.create_pairs_and_sync()
        replica = self.replica_client
        unguarded = self.metric("rdb", "rdb_forkless_replicated_unguarded_total")

        self.start_replica_save()
        pipe = self.client.pipeline(transaction=False)
        for i in range(REPLICA_SERIES):
            pipe.execute_command("RENAME", f"src:{i}", f"new:{i}")
        pipe.execute()
        self.finish_replica_save()

        assert (
            self.metric("rdb", "rdb_forkless_replicated_unguarded_total") - unguarded
            >= REPLICA_SERIES
        )
        log = self.replica_log()
        stale = []
        for i in range(REPLICA_SERIES):
            linked = self.info(f"dst:{i}", replica)["sourceKey"] == f"new:{i}".encode()
            rules = [rule[0] for rule in self.info(f"new:{i}", replica)["rules"]]
            # TS.INFO lists a rule only while its destination names the source back.
            assert rules == ([f"dst:{i}".encode()] if linked else []), (i, rules)
            warned = f"could not relink 'dst:{i}' after a rename" in log
            assert linked != warned, (i, linked, warned)
            if not linked:
                stale.append(i)

        for i in range(REPLICA_SERIES):
            self.client.execute_command("TS.ADD", f"new:{i}", 3 * BUCKET_MS, 1)
        assert self.client.execute_command("WAIT", 1, 10_000) == 1
        compacted = [
            i for i in range(REPLICA_SERIES)
            if range_of(replica, f"dst:{i}")[-1][0] == 2 * BUCKET_MS
        ]
        assert sorted(set(range(REPLICA_SERIES)) - set(compacted)) == stale


def range_of(client, key):
    return [[int(t), float(v)] for t, v in client.execute_command("TS.RANGE", key, "-", "+")]
