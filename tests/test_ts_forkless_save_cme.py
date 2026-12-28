"""Forkless BGSAVE (Valkey 9.2+) in cluster mode.

`test_ts_forkless_save.py` covers what a running save does to one node's writes. This file
covers what only a cluster reaches:

- the per-shard part of a fanned-out `TS.MDEL`, which runs outside the server's `call()` and so
  refuses for as long as that shard's save runs, and how the refusal reaches the client;
- a `TS.MDEL` whose matches span several hash slots of the saving node: the module asks the save
  to capture them one slot at a time, since `ValkeyModule_Call` refuses keys of several slots,
  and so can't keep a full sync's replication decision right across slots;
- compaction writes, fanned-out reads, an atomic slot migration and a rename in another database
  on a node whose save is running. (The server can't start a slot migration's snapshot during a
  forkless save; the test pins that nothing is lost when it fails, and that a retry works.)

Only shard 0 saves, slowed with `rdb-key-save-delay`, so the other shards answer as usual. Plain
filler keys on shard 0 make its save last several seconds.
"""
import time

import pytest
from valkey import ResponseError, Valkey, ValkeyCluster
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_equal, wait_for_true

from common import SERVER_VERSION
from valkey_timeseries_test_case import (
    Node,
    VALKEY_SERVER_PATH,
    ValkeyTimeSeriesClusterTestCaseDebugMode,
)

pytestmark = pytest.mark.skipif(
    SERVER_VERSION != "unstable", reason="forkless saves need Valkey 9.2+ (unstable)"
)

# The shard whose save runs.
SAVING = 0
# A shard that doesn't save, to send fanned-out commands from.
COORDINATOR = 1
BUCKET_MS = 10
# Plain keys on the saving shard, and the per-key delay (µs): the save lasts about 6 s.
FILLERS = 300
SAVE_DELAY_US = 20_000


def retrying(command, *args, client, timeout=30):
    """Runs a command, retrying while it replies TRYAGAIN. Returns the reply and the retries."""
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


def range_of(client, key):
    return [[int(t), float(v)] for t, v in client.execute_command("TS.RANGE", key, "-", "+")]


def local_index(client, matcher):
    """The keys one node's own index matches: `TS.QUERYINDEX` fans out to every shard."""
    return set(client.execute_command("TS._DEBUG", "QUERYINDEX", matcher))


def cluster_nodes(client):
    """The lines of `CLUSTER NODES`, unparsed."""
    reply = client.execute_command("CLUSTER", "NODES")
    if isinstance(reply, dict):
        return list(map(repr, reply.values()))
    return reply.decode().splitlines()


def info(client, key):
    reply = client.execute_command("TS.INFO", key)
    return dict(zip(reply[::2], reply[1::2]))


class TestForklessSaveCluster(ValkeyTimeSeriesClusterTestCaseDebugMode):

    def get_config_file_lines(self, test_dir, port):
        lines = super().get_config_file_lines(test_dir, port)
        lines = [
            line + " ts-forkless-saves yes" if line.startswith("loadmodule ") else line
            for line in lines
        ]
        return lines + [
            "forkless-infrastructure-enabled yes",
            "forkless-policy prefer-forkless",
            'save ""',
            "cluster-databases 16",
        ]

    def cluster(self) -> ValkeyCluster:
        if getattr(self, "_cluster", None) is None:
            self._cluster = self.new_cluster_client()
        return self._cluster

    def node(self, shard=SAVING) -> Valkey:
        return self.client_for_primary(shard)

    def tags_on(self, shard, prefix, count):
        """`count` hash tags whose slots `shard` owns, each in a slot of its own."""
        start, end = self._split_range_pairs(0, 16384, self.CLUSTER_SIZE)[shard]
        tags, slots = [], set()
        i = 0
        while len(tags) < count:
            tag = f"{prefix}{i}"
            i += 1
            slot = self.cluster().keyslot(f"{{{tag}}}")
            if start <= slot < end and slot not in slots:
                slots.add(slot)
                tags.append(tag)
        return tags

    def fill(self):
        """Plain keys on the saving shard, so its save lasts FILLERS × the per-key delay."""
        start, end = self._split_range_pairs(0, 16384, self.CLUSTER_SIZE)[SAVING]
        pipe = self.node().pipeline(transaction=False)
        added, i = 0, 0
        while added < FILLERS:
            key = f"{{fill{i}}}"
            i += 1
            if start <= self.cluster().keyslot(key) < end:
                pipe.set(key, "x")
                added += 1
        pipe.execute()

    def metric(self, shard, section, name):
        flat = self.node(shard).execute_command("TS._DEBUG", "METRICS", section)
        metrics = {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}
        return int(metrics[name])

    def start_slow_save(self):
        """Start a BGSAVE on the saving shard, slowed per key, and skip unless it is forkless."""
        client = self.node()
        client.config_set("rdb-key-save-delay", SAVE_DELAY_US)
        client.bgsave()
        wait_for_equal(lambda: client.info("persistence")["rdb_bgsave_in_progress"], 1)
        save_type = client.info("persistence").get("rdb_current_bgsave_type")
        if save_type != "forkless":
            self.finish_save()
            pytest.skip(f"BGSAVE ran as {save_type!r}: forkless saves need Valkey 9.2+")

    def finish_save(self):
        self.node().config_set("rdb-key-save-delay", 0)
        self.get_primary(SAVING).wait_for_save_done()

    def start_slow_full_sync(self) -> Valkey:
        """Attach a replica to the saving shard over a diskless full sync slowed per key, and
        skip unless it is forkless. Returns the replica's client once the sync has sent some
        keys: it goes slot by slot, so the lowest slots' first."""
        client = self.node()
        client.config_set("repl-diskless-sync", "yes")
        client.config_set("repl-diskless-sync-delay", 0)
        group = self.get_replication_group(SAVING)
        server, replica, logfile = self.start_server(
            self.get_bind_port(),
            group.primary.server.cwd.rsplit("/", 1)[-1],
            self.resolve_module_path(),
            is_primary=False,
        )
        group.replicas.append(Node(server=server, client=replica, logfile=logfile))
        primary = self.get_primary(SAVING)
        node_id = client.execute_command("CLUSTER", "MYID").decode()
        replica.execute_command("CLUSTER", "MEET", primary.bind_ip, primary.port)
        wait_for_true(lambda: any(node_id in line for line in cluster_nodes(replica)))
        client.config_set("rdb-key-save-delay", SAVE_DELAY_US)
        replica.execute_command("CLUSTER", "REPLICATE", node_id)
        wait_for_equal(lambda: client.info("persistence")["rdb_bgsave_in_progress"], 1, timeout=30)
        save_type = client.info("persistence").get("rdb_current_bgsave_type")
        if save_type != "forkless":
            client.config_set("rdb-key-save-delay", 0)
            pytest.skip(f"full sync ran as {save_type!r}")
        wait_for_true(
            lambda: client.info("persistence")["current_save_keys_processed"] >= FILLERS // 6
        )
        return replica

    def finish_full_sync(self, replica):
        """Let the full sync run out and wait until the replica has every write so far."""
        client = self.node()
        client.config_set("rdb-key-save-delay", 0)
        wait_for_equal(
            lambda: replica.info("replication")["master_link_status"], "up", timeout=30
        )
        assert client.execute_command("WAIT", 1, 10_000) == 1

    def create_rule_pairs(self, client, tags, label):
        """A source `{tag}:src` with a SUM rule into `{tag}:dst` per tag, holding the closed
        buckets 0 and 10 and a sample in bucket 20. Returns every key."""
        keys = []
        for tag in tags:
            src, dst = f"{{{tag}}}:src", f"{{{tag}}}:dst"
            client.execute_command("TS.CREATE", src, "LABELS", "group", label)
            client.execute_command("TS.CREATE", dst)
            client.execute_command(
                "TS.CREATERULE", src, dst, "AGGREGATION", "SUM", BUCKET_MS
            )
            for ts in (0, 5, BUCKET_MS, 2 * BUCKET_MS):
                client.execute_command("TS.ADD", src, ts, 1)
            keys += [src, dst]
        return keys

    def test_a_shard_mid_save_refuses_its_mdel_share_with_tryagain(self):
        """A fanned-out TS.MDEL runs each shard's share outside the server's `call()`, so the
        saving shard refuses its share for as long as its save runs. The client gets that
        shard's `TRYAGAIN`, which cluster clients retry, not an aggregate internal error that no
        client retries. The other shards delete their matches all the same, maybe after that reply;
        a retry after the save deletes the rest, and counts only those."""
        cluster = self.cluster()
        keys_on = {}
        for shard in range(self.CLUSTER_SIZE):
            keys_on[shard] = [f"{{{tag}}}:del" for tag in self.tags_on(shard, f"d{shard}_", 5)]
            for key in keys_on[shard]:
                cluster.execute_command("TS.CREATE", key, "LABELS", "group", "del")
                cluster.execute_command("TS.ADD", key, 1, 1)
        self.fill()
        retries = self.metric(SAVING, "rdb", "rdb_forkless_retries_total")
        refusals = self.metric(COORDINATOR, "fanout", "fanout_errors_forkless_save_total")

        self.start_slow_save()
        with pytest.raises(ResponseError) as refused:
            self.node(COORDINATOR).execute_command("TS.MDEL", "FILTER", "group=del")
        assert str(refused.value).startswith("TRYAGAIN"), refused.value
        assert "forkless save" in str(refused.value)
        assert self.metric(SAVING, "rdb", "rdb_forkless_retries_total") > retries
        assert self.metric(COORDINATOR, "fanout", "fanout_errors_forkless_save_total") > refusals
        # The refusal ends the command without waiting for the other shards. Each still runs the
        # share it was sent, but a retry that overtook one would delete and count its keys.
        others = [key for shard, keys in keys_on.items() if shard != SAVING for key in keys]
        wait_for_true(lambda: not any(cluster.exists(key) for key in others))
        assert all(cluster.exists(key) for key in keys_on[SAVING])
        self.finish_save()

        deleted = self.node(COORDINATOR).execute_command("TS.MDEL", "FILTER", "group=del")
        assert deleted == len(keys_on[SAVING])
        left = [key for keys in keys_on.values() for key in keys if cluster.exists(key)]
        assert not left, left

    def test_a_local_mdel_has_each_slot_of_its_matches_captured(self):
        """`TS.MDEL ... LOCAL` deletes inside the server's `call()`, so it has the save capture
        everything it writes first, and replies TRYAGAIN until the save has. Its matches and
        their destinations span many hash slots, and `ValkeyModule_Call` refuses keys of several
        slots in one call: the module asks once per slot. The snapshot keeps every key as it was
        when the save started."""
        client = self.node()
        tags = self.tags_on(SAVING, "m", 40)
        keys = self.create_rule_pairs(client, tags, "ranged")
        self.fill()
        at_start = {key: range_of(client, key) for key in keys}
        expedites = self.metric(SAVING, "rdb", "rdb_forkless_expedites_total")

        self.start_slow_save()
        deleted, retries = retrying(
            "TS.MDEL", 0, 5, "FILTER", "group=ranged", "LOCAL", client=client
        )
        assert deleted == 2 * len(tags)
        assert retries >= 1, "the save had captured every series already: nothing was checked"
        # One call per slot on each attempt, so at least one attempt's worth.
        assert self.metric(SAVING, "rdb", "rdb_forkless_expedites_total") - expedites >= len(tags)
        for tag in tags:
            assert range_of(client, f"{{{tag}}}:src") == [[BUCKET_MS, 1.0], [2 * BUCKET_MS, 1.0]]
        self.finish_save()

        client.execute_command("DEBUG", "RELOAD", "NOSAVE")
        assert {key: range_of(client, key) for key in keys} == at_start

    @pytest.mark.parametrize(
        "bounds, slots, waits",
        [((0, 5), 40, True), ((0, 5), 1, False), ((), 40, False)],
        ids=["range-of-many-slots", "range-of-one-slot", "whole-series"],
    )
    def test_a_local_mdel_during_a_full_sync_reaches_the_replica(self, bounds, slots, waits):
        """A full sync forwards a command's effects only if the command's keys were already sent,
        and the server settles that anew in every nested call: with one call per hash slot, the
        last slot decided for all of them. When it was one the sync hadn't reached, the replica
        never got the `TS.DEL`s of the slots it had, and kept what the primary deleted. Such a
        deletion is refused until the sync ends. One slot's matches, and whole series (the
        server decides each `DEL` by its key), are deleted while it runs."""
        client = self.node()
        # In slot order, which is the order of the sync and, as the ids', of the deletion.
        tags = sorted(
            self.tags_on(SAVING, "f", slots), key=lambda tag: self.cluster().keyslot(f"{{{tag}}}")
        )
        keys = self.create_rule_pairs(client, tags, "synced")
        self.fill()
        before = {key: range_of(client, key) for key in keys}
        replica = self.start_slow_full_sync()

        mdel = ("TS.MDEL", *bounds, "FILTER", "group=synced", "LOCAL")
        if waits:
            with pytest.raises(ResponseError, match="^TRYAGAIN"):
                client.execute_command(*mdel)
            assert {key: range_of(client, key) for key in keys} == before
        deleted, _ = retrying(*mdel, client=client)
        assert deleted == len(tags) * (2 if bounds else 1)
        assert client.info("persistence")["rdb_bgsave_in_progress"] == (0 if waits else 1)
        self.finish_full_sync(replica)

        replica.execute_command("READONLY")
        on_primary = {key: range_of(client, key) for key in keys if client.exists(key)}
        on_replica = {key: range_of(replica, key) for key in keys if replica.exists(key)}
        assert len(on_primary) == (len(keys) if bounds else len(tags))
        differ = [key for key in keys if on_primary.get(key) != on_replica.get(key)]
        assert not differ, f"{len(differ)} of {len(keys)} series differ on the replica: {differ}"

    def outermost_tags(self):
        """Two tags on the saving shard: one whose slot a full sync sends first, and one whose
        slot it sends last."""
        by_slot = sorted(
            self.tags_on(SAVING, "x", 40), key=lambda tag: self.cluster().keyslot(f"{{{tag}}}")
        )
        return by_slot[0], by_slot[-1]

    @pytest.mark.parametrize("write", ["TS.ADD", "TS.MDEL"])
    def test_a_stale_rule_naming_another_slot_loses_no_write(self, write):
        """A series restored under another name keeps the original's rules, and their
        destinations can be in another slot. Nothing is written there, but asking the save about
        such a key as well gave its slot the last word on whether a syncing replica gets the
        write. It is left out, so the write isn't held up either."""
        client = self.node()
        first, last = self.outermost_tags()
        self.create_rule_pairs(client, [last], "original")
        copy = f"{{{first}}}:copy"
        client.execute_command("RESTORE", copy, 0, client.dump(f"{{{last}}}:src"))
        client.execute_command("TS.ALTER", copy, "LABELS", "group", "copy")
        self.fill()
        replica = self.start_slow_full_sync()

        if write == "TS.ADD":
            retrying("TS.ADD", copy, 3 * BUCKET_MS, 1, client=client)
        else:
            retrying("TS.MDEL", 0, 5, "FILTER", "group=copy", "LOCAL", client=client)
        assert client.info("persistence")["rdb_bgsave_in_progress"] == 1
        self.finish_full_sync(replica)

        replica.execute_command("READONLY")
        assert len(range_of(client, copy)) == (5 if write == "TS.ADD" else 2)
        assert range_of(replica, copy) == range_of(client, copy)

    def test_a_stale_rule_naming_another_shard_fails_no_write(self):
        """As above, with a destination another shard has. The save can't be asked about a key
        this node doesn't serve, and the write failed with an error no client retries."""
        client = self.node()
        first, _ = self.outermost_tags()
        elsewhere = self.tags_on(COORDINATOR, "x", 1)[0]
        self.create_rule_pairs(self.node(COORDINATOR), [elsewhere], "original")
        copy = f"{{{first}}}:copy"
        client.execute_command(
            "RESTORE", copy, 0, self.node(COORDINATOR).dump(f"{{{elsewhere}}}:src")
        )
        self.fill()

        self.start_slow_save()
        assert retrying("TS.ADD", copy, 3 * BUCKET_MS, 1, client=client)[0] == 3 * BUCKET_MS
        self.finish_save()

    @pytest.mark.parametrize("sync", [True, False], ids=["full sync", "disk save"])
    def test_a_rule_between_slots_loses_no_write(self, sync):
        """Series moved from a standalone server can hold a working rule whose ends are in two
        slots of one node. The save is asked about each slot in turn, and in a full sync the
        last would decide for both: such a write is refused until the sync ends. A disk save
        forwards nothing, and lets it through."""
        client = self.node()
        first, last = self.outermost_tags()
        src, dst = f"{{{first}}}:src", f"{{{last}}}:dst"
        _, standalone = self.create_server(
            testdir=".",
            server_path=VALKEY_SERVER_PATH,
            args={"loadmodule": self.resolve_module_path(), "save": ""},
        )
        for key in (src, dst):
            standalone.execute_command("TS.CREATE", key)
        standalone.execute_command("TS.CREATERULE", src, dst, "AGGREGATION", "SUM", BUCKET_MS)
        for ts in (0, BUCKET_MS):
            standalone.execute_command("TS.ADD", src, ts, 1)
        for key in (dst, src):
            client.execute_command("RESTORE", key, 0, standalone.dump(key))
        self.fill()
        write = ("TS.ADD", src, 2 * BUCKET_MS, 1)

        if sync:
            replica = self.start_slow_full_sync()
            with pytest.raises(ResponseError, match="^TRYAGAIN"):
                client.execute_command(*write)
            retrying(*write, client=client)
            self.finish_full_sync(replica)
            replica.execute_command("READONLY")
            assert range_of(replica, src) == range_of(client, src)
            assert range_of(replica, dst) == range_of(client, dst)
        else:
            self.start_slow_save()
            retrying(*write, client=client)
            assert client.info("persistence")["rdb_bgsave_in_progress"] == 1
            self.finish_save()
        assert range_of(client, dst) == [[0, 1.0], [BUCKET_MS, 1.0]]

    def test_a_relink_outlasts_an_outage_of_the_cluster(self):
        """A relink that waits for the save is retried, and while the cluster is down every
        attempt fails: a node refuses its own module's writes then. Given up on, the partner
        named the old key for good, and compaction dropped the rule."""
        client = self.node()
        tags = self.tags_on(SAVING, "o", 40)
        self.create_rule_pairs(client, tags, "outage")
        self.fill()

        self.start_slow_save()
        pipe = client.pipeline(transaction=False)
        for tag in tags:
            pipe.execute_command("RENAME", f"{{{tag}}}:src", f"{{{tag}}}:new")
        # One slot nobody serves takes the cluster down for this node, until the slot's owner
        # is heard from again.
        pipe.execute_command("CLUSTER", "DELSLOTS", 16383)
        pipe.execute()
        self.finish_save()
        log = self.get_replication_group(SAVING).primary.logfile
        self.wait_for_logfile(log, "could not relink")
        if client.cluster("INFO")["cluster_state"] != "ok":
            owner = self.node(self.CLUSTER_SIZE - 1).execute_command("CLUSTER", "MYID").decode()
            client.execute_command("CLUSTER", "SETSLOT", 16383, "NODE", owner)
        wait_for_equal(lambda: client.cluster("INFO")["cluster_state"], "ok", timeout=30)

        wait_for_true(
            lambda: all(
                info(client, f"{{{tag}}}:dst")[b"sourceKey"] == f"{{{tag}}}:new".encode()
                for tag in tags
            ),
            timeout=15,
        )
        for tag in tags:
            client.execute_command("TS.ADD", f"{{{tag}}}:new", 3 * BUCKET_MS, 1)
        short = [tag for tag in tags if range_of(client, f"{{{tag}}}:dst")[-1][0] != 2 * BUCKET_MS]
        assert not short, f"{len(short)} of {len(tags)} destinations lack bucket 20"

    def test_compaction_on_the_saving_shard_reaches_its_destinations(self):
        """A source write that closes a bucket writes the rule's destination, which `TS.ADD`
        doesn't name: the save captures it first. Every destination gets its bucket, a series
        auto-created with `ts-compaction-policy` gets its rule, and the snapshot holds every key
        as it was at the start, without the series created after it."""
        client = self.node()
        tags = self.tags_on(SAVING, "c", 30)
        keys = self.create_rule_pairs(client, tags, "compact")
        self.fill()
        at_start = {key: range_of(client, key) for key in keys}
        client.execute_command("CONFIG", "SET", "ts.ts-compaction-policy", "avg:1M:1d")
        auto = f"{{{tags[0]}}}:auto"

        self.start_slow_save()
        for tag in tags:
            retrying("TS.ADD", f"{{{tag}}}:src", 3 * BUCKET_MS, 1, client=client)
        retrying("TS.ADD", auto, 1000, 1, client=client)
        self.finish_save()

        short = [tag for tag in tags if range_of(client, f"{{{tag}}}:dst")[-1][0] != 2 * BUCKET_MS]
        assert not short, f"{len(short)} of {len(tags)} destinations lack bucket 20"
        assert [rule[0] for rule in info(client, auto)[b"rules"]] == [f"{auto}_AVG_60000".encode()]

        client.execute_command("DEBUG", "RELOAD", "NOSAVE")
        assert {key: range_of(client, key) for key in keys} == at_start
        assert not client.exists(auto)

    def test_fanned_out_reads_answer_during_the_save(self):
        """Fanned-out reads run each shard's share outside `call()` too, but read only: a shard
        whose save runs answers them in full, whichever node coordinates."""
        cluster = self.cluster()
        for shard in range(self.CLUSTER_SIZE):
            for tag in self.tags_on(shard, f"r{shard}_", 5):
                key = f"{{{tag}}}:read"
                cluster.execute_command("TS.CREATE", key, "LABELS", "group", "read")
                for ts in range(0, 50, 10):
                    cluster.execute_command("TS.ADD", key, ts, ts)
        self.fill()
        reads = [
            ("TS.MRANGE", "-", "+", "FILTER", "group=read"),
            ("TS.MGET", "FILTER", "group=read"),
            ("TS.QUERYINDEX", "group=read"),
        ]

        def answers(shard):
            return [sorted(map(repr, self.node(shard).execute_command(*read))) for read in reads]

        expected = answers(COORDINATOR)
        assert len(expected[-1]) == 5 * self.CLUSTER_SIZE
        self.start_slow_save()
        assert answers(COORDINATOR) == expected
        assert answers(SAVING) == expected
        assert self.node().info("persistence")["rdb_bgsave_in_progress"] == 1
        self.finish_save()

    def slot_job(self, client, slot):
        """This slot's latest migration job on `client`, as a dict of str to str/int."""
        jobs = []
        for entry in client.execute_command("CLUSTER", "GETSLOTMIGRATIONS") or []:
            job = {
                k.decode() if isinstance(k, bytes) else k: v.decode() if isinstance(v, bytes) else v
                for k, v in zip(entry[::2], entry[1::2])
            }
            if job.get("slot_ranges") == f"{slot}-{slot}":
                jobs.append(job)
        return max(jobs, key=lambda job: job["create_time"], default=None)

    def migrate(self, source, target_id, slot):
        """Migrate one slot and wait for the job to end. Returns the job."""
        source.execute_command(
            "CLUSTER", "MIGRATESLOTS", "SLOTSRANGE", slot, slot, "NODE", target_id
        )
        wait_for_true(
            lambda: (self.slot_job(source, slot) or {}).get("state")
            in ("success", "failed", "cancelled"),
            timeout=60,
        )
        return self.slot_job(source, slot)

    def test_a_slot_migration_waits_out_the_saving_shard(self):
        """An atomic slot migration started while the source node's forkless save runs. The
        server can't fork the migration's snapshot child while any save runs: today the job
        fails at once ("Failed to start snapshot") rather than waiting, as it does for a forked
        save (https://github.com/valkey-io/valkey/issues/6116). Once that is fixed the job
        waits and succeeds, which this test accepts too. Either way, nothing of the slot is lost
        or left half-imported: the source keeps serving it, and a migration once the save has
        ended moves every series intact and indexed."""
        source = self.node()
        help_reply = " ".join(
            item.decode() if isinstance(item, bytes) else str(item)
            for item in source.execute_command("CLUSTER", "HELP")
        ).upper()
        if "MIGRATESLOTS" not in help_reply or "GETSLOTMIGRATIONS" not in help_reply:
            pytest.skip("atomic slot migration isn't available in this server build")
        tag = self.tags_on(SAVING, "asm", 1)[0]
        keys = [f"{{{tag}}}:s{i}" for i in range(5)]
        for i, key in enumerate(keys):
            source.execute_command("TS.CREATE", key, "LABELS", "group", "migrated", "i", i)
            for ts in range(0, 100, 10):
                source.execute_command("TS.ADD", key, ts, ts + i)
        expected = {key: range_of(source, key) for key in keys}
        slot = self.cluster().keyslot(f"{{{tag}}}")
        target = self.node(COORDINATOR)
        target_id = target.execute_command("CLUSTER", "MYID")
        target_id = target_id.decode() if isinstance(target_id, bytes) else target_id
        self.fill()

        self.start_slow_save()
        job = self.migrate(source, target_id, slot)
        if job["state"] != "success":
            assert job["state"] == "failed", job
            assert source.info("persistence")["rdb_bgsave_in_progress"] == 1
            assert {key: range_of(source, key) for key in keys} == expected
            assert target.execute_command("CLUSTER", "COUNTKEYSINSLOT", slot) == 0
            assert local_index(target, "group=migrated") == set()
        self.finish_save()
        if job["state"] != "success":
            assert self.migrate(source, target_id, slot)["state"] == "success"

        assert {key: range_of(target, key) for key in keys} == expected
        wait_for_true(
            lambda: local_index(target, "group=migrated") == {key.encode() for key in keys},
            timeout=30,
        )
        wait_for_true(lambda: local_index(source, "group=migrated") == set(), timeout=30)

    def test_a_rename_in_another_database_relinks_after_the_save(self):
        """RENAME relinks the renamed series' partners through the module's own `TS._RELINK`
        call, in the database the rename ran in. While the save holds a partner back, TS.INFO
        lists the rule under the new name; once it lets the partner through, both ends name
        each other and the rule compacts."""
        server = self.get_primary(SAVING)
        db3 = Valkey(host=server.bind_ip, port=server.port, db=3)
        tags = self.tags_on(SAVING, "n", 20)
        self.create_rule_pairs(db3, tags, "renamed")
        self.fill()

        self.start_slow_save()
        for tag in tags:
            db3.execute_command("RENAME", f"{{{tag}}}:src", f"{{{tag}}}:new")
        listed = [
            tag for tag in tags
            if [rule[0] for rule in info(db3, f"{{{tag}}}:new")[b"rules"]]
            != [f"{{{tag}}}:dst".encode()]
        ]
        assert not listed, f"{len(listed)} renamed sources lost their rule in TS.INFO"
        self.finish_save()

        wait_for_true(
            lambda: all(
                info(db3, f"{{{tag}}}:dst")[b"sourceKey"] == f"{{{tag}}}:new".encode()
                for tag in tags
            )
        )
        for tag in tags:
            db3.execute_command("TS.ADD", f"{{{tag}}}:new", 3 * BUCKET_MS, 1)
        short = [tag for tag in tags if range_of(db3, f"{{{tag}}}:dst")[-1][0] != 2 * BUCKET_MS]
        assert not short, f"{len(short)} of {len(tags)} destinations lack bucket 20"
        assert self.node().dbsize() == FILLERS
