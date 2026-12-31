# tests/test_ts_memory_reporting.py
"""`MEMORY USAGE`, `TS.INFO memoryUsage` and `INFO ts_index` must be usable for capacity
planning (MEM-1).

Three separate accounting defects made them not so:

  * `MetricName` implemented `GetSize::get_size`, but a containing type's derived impl calls
    `get_heap_size_with_tracker`, which was left on its default of zero. A series' labels
    therefore cost nothing at all: `TS.INFO memoryUsage` for a seven-label series reported
    exactly `size_of::<TimeSeries>()`.
  * the compressed chunk encodings reported the bit stream's `Vec` *capacity* plus the encoder
    struct as their `size`. The stream grows by doubling, so `TS.INFO DEBUG` reported ~2x the
    bytes actually encoded -- a chunk created with `CHUNK_SIZE 4096` reported 8288 -- and
    `bytesPerSample` with it.
  * the label index hangs off no key at all, so neither `MEMORY USAGE` nor `TS.INFO` could ever
    see it, and nothing else reported it either.

The per-key assertions here are deliberately structural (A costs more than B, X is bounded by
Y) rather than pinned to byte counts, which are a function of struct layout.
"""
import pytest
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_true
from common import bytes_to_human
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase

CHUNK_SIZE = 4096
# A chunk is sealed once its payload reaches CHUNK_SIZE, so it can overshoot by at most the
# encoding of one sample. Generous next to the ~2x the capacity-based figure reported.
CHUNK_SIZE_SLACK = 256

LONG_LABELS = [
    "instance", "host-0000000000.prod.example.internal",
    "job", "node_exporter_with_a_long_job_name",
    "region", "us-east-1-availability-zone-alpha",
    "service", "checkout_api_backend_service",
    "team", "platform_reliability_engineering",
]


class TestModuleInfoSections(ValkeyTimeSeriesTestCaseBase):
    SECTIONS = [
        "ts_index", "ts_compaction", "ts_rdb", "ts_blocked_read", "ts_string_interning",
        "ts_task", "ts_asm", "ts_index_reconciliation", "ts_fanout", "ts_chunk",
    ]

    def _raw_info(self, section):
        client = self.server.get_new_client()
        client.set_response_callback("INFO", lambda response: response)
        return client.execute_command("INFO", section).decode().splitlines()

    @pytest.mark.parametrize("section", SECTIONS)
    def test_info_reports_only_requested_section(self, section):
        lines = self._raw_info(section)
        assert [line for line in lines if line.startswith("# ")] == [f"# {section}"]
        assert any(line.startswith("ts_") for line in lines), "section has no fields"

    @pytest.mark.parametrize("selector", ["modules", "everything"])
    def test_info_reports_all_module_sections_once(self, selector):
        sections = [line[2:] for line in self._raw_info(selector) if line.startswith("# ts_")]
        assert sections == self.SECTIONS

    def test_info_all_excludes_module_sections(self):
        assert not any(line.startswith("# ts_") for line in self._raw_info("all"))


class TestMemoryReporting(ValkeyTimeSeriesTestCaseBase):
    @staticmethod
    def _ts_info(client, key: str) -> dict:
        flat = client.execute_command("TS.INFO", key)
        return {flat[i]: flat[i + 1] for i in range(0, len(flat), 2)}

    @staticmethod
    def _chunks(client, key: str) -> list:
        flat = client.execute_command("TS.INFO", key, "DEBUG")
        info = {flat[i]: flat[i + 1] for i in range(0, len(flat), 2)}
        return [{c[i]: c[i + 1] for i in range(0, len(c), 2)} for c in info[b"Chunks"]]

    @staticmethod
    def _info_ints(client, section="ts_index") -> dict:
        """An INFO section's integer fields (`ts_index` by default). The client parses INFO
        for us, but only into `str -> str`; an absent section comes back as an empty mapping."""
        parsed = client.execute_command("INFO", section)
        return {
            k: int(v)
            for k, v in parsed.items()
            if k.startswith("ts_") and str(v).lstrip("-").isdigit()
        }

    @staticmethod
    def _measure_index(client):
        """Measures every database's index now. `INFO ts_index` reports the last measurement,
        which the module takes every 30 s; `TS._DEBUG INDEXMEMORY ALLDBS` takes one on demand."""
        client.execute_command("CONFIG", "SET", "ts.debug-mode", "yes")
        try:
            client.execute_command("TS._DEBUG", "INDEXMEMORY", "ALLDBS")
        finally:
            client.execute_command("CONFIG", "SET", "ts.debug-mode", "no")

    def _fill(self, client, key: str, samples: int):
        pipe = client.pipeline(transaction=False)
        for i in range(samples):
            pipe.execute_command("TS.ADD", key, 1600000000000 + i * 1000, i * 1.37)
        pipe.execute()

    # ---- labels -----------------------------------------------------------------

    def test_labels_are_counted_in_memory_usage(self):
        """The headline symptom: a labelled series used to report the same bytes as a bare one."""
        client = self.server.get_new_client()
        client.execute_command("TS.CREATE", "mem:bare")
        client.execute_command("TS.CREATE", "mem:labelled", "LABELS", *LONG_LABELS)

        bare = self._ts_info(client, "mem:bare")[b"memoryUsage"]
        labelled = self._ts_info(client, "mem:labelled")[b"memoryUsage"]

        label_bytes = sum(len(x) for x in LONG_LABELS)
        assert labelled >= bare + label_bytes, (
            f"a series carrying {label_bytes} bytes of label text reported {labelled} against "
            f"{bare} for an identical series with no labels"
        )

    def test_memory_usage_grows_with_label_count(self):
        client = self.server.get_new_client()
        client.execute_command("TS.CREATE", "mem:few", "LABELS", *LONG_LABELS[:2])
        client.execute_command("TS.CREATE", "mem:many", "LABELS", *LONG_LABELS)

        few = client.execute_command("MEMORY", "USAGE", "mem:few")
        many = client.execute_command("MEMORY", "USAGE", "mem:many")
        assert many > few

    def test_shared_labels_are_not_counted_once_per_series(self):
        """Interned pairs are shared, so each holder reports a share rather than the whole thing.

        Charging every holder the full allocation would make the sum of `MEMORY USAGE` over a
        keyspace exceed what the module actually holds, by the sharing factor.
        """
        client = self.server.get_new_client()
        client.execute_command("TS.CREATE", "mem:sole", "LABELS", *LONG_LABELS, "uniq", "sole")
        sole = client.execute_command("MEMORY", "USAGE", "mem:sole")

        for i in range(8):
            client.execute_command(
                "TS.CREATE", f"mem:shared{i}", "LABELS", *LONG_LABELS, "uniq", f"s{i}"
            )
        shared = client.execute_command("MEMORY", "USAGE", "mem:shared0")

        assert shared < sole, (
            f"a series sharing its labels nine ways reported {shared}, no less than the {sole} "
            f"reported when it held them alone"
        )

    def test_copied_series_split_their_shared_labels(self):
        """`COPY` clones a series, and the clone shares the original's label slice.

        Both keys used to report the whole slice and the whole string share, so a copy doubled
        the label memory `MEMORY USAGE` claimed. Each now reports half, and the original goes
        back to the full charge once the copy is deleted.
        """
        client = self.server.get_new_client()
        client.execute_command("TS.CREATE", "mem:orig", "LABELS", *LONG_LABELS, "uniq", "copy")
        alone = client.execute_command("MEMORY", "USAGE", "mem:orig")

        assert client.execute_command("COPY", "mem:orig", "mem:copy") == 1
        shared = client.execute_command("MEMORY", "USAGE", "mem:orig")
        copy = client.execute_command("MEMORY", "USAGE", "mem:copy")

        label_bytes = sum(len(x) for x in LONG_LABELS)
        assert shared == copy
        assert shared <= alone - label_bytes // 2, (
            f"after COPY the original reported {shared} against {alone} alone: the shared "
            f"labels (~{label_bytes} bytes of text) are still charged to both keys in full"
        )

        client.execute_command("DEL", "mem:copy")
        assert client.execute_command("MEMORY", "USAGE", "mem:orig") == alone

    # ---- chunks -----------------------------------------------------------------

    @pytest.mark.parametrize("encoding", ["COMPRESSED", "UNCOMPRESSED"])
    def test_chunk_size_is_bounded_by_the_configured_chunk_size(self, encoding):
        """`size` is the encoded payload, not the bit stream's doubled `Vec` capacity."""
        client = self.server.get_new_client()
        key = f"mem:chunks:{encoding}"
        client.execute_command(
            "TS.CREATE", key, "CHUNK_SIZE", CHUNK_SIZE, "ENCODING", encoding
        )
        self._fill(client, key, 20000)

        chunks = self._chunks(client, key)
        assert len(chunks) > 1, "series never filled a chunk, the bound is untested"
        for chunk in chunks:
            assert chunk[b"size"] <= CHUNK_SIZE + CHUNK_SIZE_SLACK, (
                f"{encoding}: a chunk configured at {CHUNK_SIZE} bytes reports "
                f"{chunk[b'size']} -- the reported size is counting allocator slack"
            )

    def test_bytes_per_sample_is_bounded_by_the_uncompressed_size(self):
        """A compressed sample cannot cost more than the 16 raw bytes it replaces."""
        client = self.server.get_new_client()
        client.execute_command("TS.CREATE", "mem:bps", "CHUNK_SIZE", CHUNK_SIZE)
        self._fill(client, "mem:bps", 20000)

        for chunk in self._chunks(client, "mem:bps"):
            if chunk[b"samples"] < 16:
                continue  # header overhead dominates; the estimate is documented as unreliable
            assert 0 < float(chunk[b"bytesPerSample"]) <= 16.0, chunk

    def test_memory_usage_covers_the_encoded_payload(self):
        """The allocation is still reported in full -- `size` shrinking must not shrink this."""
        client = self.server.get_new_client()
        client.execute_command("TS.CREATE", "mem:cover", "CHUNK_SIZE", CHUNK_SIZE)
        self._fill(client, "mem:cover", 20000)

        payload = sum(c[b"size"] for c in self._chunks(client, "mem:cover"))
        reported = self._ts_info(client, "mem:cover")[b"memoryUsage"]
        assert reported >= payload, f"memoryUsage {reported} is below {payload} bytes of payload"

    def test_sealed_chunks_do_not_hold_double_their_payload(self):
        """A chunk that is no longer the append target hands its spare capacity back.

        The bit stream is a `Vec` grown by doubling, so a chunk that has just filled to
        `CHUNK_SIZE` sits on up to twice that in allocation, for the life of the series.
        Measured over this series before the seal was wired in: 208,069 bytes reported for
        109,537 bytes of encoded data. Only the tail chunk may still carry slack.
        """
        client = self.server.get_new_client()
        client.execute_command("TS.CREATE", "mem:sealed", "CHUNK_SIZE", CHUNK_SIZE)
        self._fill(client, "mem:sealed", 20000)

        chunks = self._chunks(client, "mem:sealed")
        assert len(chunks) > 4, "series barely chunked, the seal path is untested"

        payload = sum(c[b"size"] for c in chunks)
        reported = self._ts_info(client, "mem:sealed")[b"memoryUsage"]
        # One tail chunk of slack, plus per-chunk struct overhead.
        budget = payload + CHUNK_SIZE * 2 + len(chunks) * 256
        assert reported <= budget, (
            f"memoryUsage {reported} against {payload} bytes of payload in {len(chunks)} "
            f"chunks: sealed chunks are still holding their doubled buffers"
        )

    # ---- the index --------------------------------------------------------------

    def test_info_reports_index_memory(self):
        client = self.server.get_new_client()
        empty = self._info_ints(client)
        assert empty, "the module publishes no ts_index INFO section"
        # An index with no series holds only its empty bookkeeping bitmaps.
        assert empty["ts_index_series"] == 0 and empty["ts_index_terms"] == 0
        assert empty["ts_index_postings_bytes"] == 0
        assert empty["ts_index_bytes"] == empty["ts_index_bookkeeping_bytes"]

        for i in range(200):
            client.execute_command(
                "TS.CREATE", f"mem:idx{i}", "LABELS", *LONG_LABELS, "uniq", f"series_{i}"
            )

        self._measure_index(client)
        filled = self._info_ints(client)
        assert filled["ts_index_series"] == 200
        assert filled["ts_index_terms"] > 0
        assert filled["ts_index_bytes"] > 0
        assert filled["ts_index_bytes"] == (
            filled["ts_index_terms_bytes"]
            + filled["ts_index_postings_bytes"]
            + filled["ts_index_id_to_key_bytes"]
            + filled["ts_index_bookkeeping_bytes"]
        )

        # Every byte field has a `_human` twin rendering it as `used_memory_human` does.
        for section in ("ts_index", "ts_string_interning"):
            ints = self._info_ints(client, section)
            info = client.execute_command("INFO", section)
            byte_fields = [k for k in ints if k.endswith("_bytes")]
            assert byte_fields, section
            for field in byte_fields:
                assert info[field + "_human"] == bytes_to_human(ints[field]), field
        assert not any("interned" in k for k in filled), "interning is in ts_string_interning"

    @pytest.mark.parametrize("flush", ["FLUSHALL", "FLUSHDB"])
    def test_flush_frees_the_index(self, flush):
        """A flushed index is freed, not held until the index map reclaims a batch of them
        (about 30 flushes later): its posting lists were most of what `used_memory` lost."""
        client = self.server.get_new_client()
        before = client.info("memory")["used_memory"]
        pipe = client.pipeline(transaction=False)
        for i in range(20_000):
            pipe.execute_command(
                "TS.CREATE", f"mem:flush{i}", "LABELS",
                "job", f"j{i % 8}", "pod", f"p{i // 40}", "uniq", f"u{i}",
            )
        pipe.execute()
        added = client.info("memory")["used_memory"] - before

        client.execute_command(flush, "SYNC")

        # Large contents are freed on a background thread.
        residue = lambda: client.info("memory")["used_memory"] - before
        wait_for_true(lambda: residue() < added // 4)

    def test_info_reports_the_roaring_heap(self):
        """`ts_index_roaring_bytes` is CRoaring's heap, counted by its allocator."""
        client = self.server.get_new_client()
        roaring = lambda: self._info_ints(client)["ts_index_roaring_bytes"]
        before = roaring()

        # A short posting list is an array of ids, not a bitmap: 200 lists of one id each cost
        # CRoaring less than 200 empty bitmaps (232 bytes each) would.
        for i in range(200):
            client.execute_command("TS.CREATE", f"mem:short{i}", "LABELS", "uniq", f"series_{i}")
        short = roaring()
        assert short - before < 200 * 232, (before, short)

        # A list of 200 ids is a bitmap: 50 of them.
        shared = [part for n in range(50) for part in (f"shared{n}", "all")]
        for i in range(200):
            client.execute_command("TS.CREATE", f"mem:long{i}", "LABELS", *shared)
        filled = roaring()
        assert filled - short >= 50 * 232, (short, filled)

        # A flush frees the flushed index's bitmaps (a small one on the spot).
        client.execute_command("FLUSHALL", "SYNC")
        wait_for_true(lambda: roaring() <= filled - 50 * 232)

    def test_info_reports_string_interning(self):
        client = self.server.get_new_client()
        before = self._info_ints(client, "ts_string_interning")
        assert set(before) == {"ts_string_interning_strings", "ts_string_interning_bytes"}

        for i in range(50):
            client.execute_command(
                "TS.CREATE", f"mem:intern{i}", "LABELS", "uniq_label_value", f"never_seen_{i}"
            )

        after = self._info_ints(client, "ts_string_interning")
        assert after["ts_string_interning_strings"] >= before["ts_string_interning_strings"] + 50
        assert after["ts_string_interning_bytes"] > before["ts_string_interning_bytes"]

    def test_index_memory_is_released_on_flush(self):
        client = self.server.get_new_client()
        for i in range(200):
            client.execute_command(
                "TS.CREATE", f"mem:drop{i}", "LABELS", *LONG_LABELS, "uniq", f"series_{i}"
            )
        self._measure_index(client)
        assert self._info_ints(client)["ts_index_bytes"] > 0

        client.execute_command("FLUSHALL")

        after = self._info_ints(client)
        assert after["ts_index_bytes"] == 0
        assert after["ts_index_series"] == 0

    def test_index_memory_is_reported_across_databases(self):
        client = self.server.get_new_client()
        for db in (0, 1):
            client.execute_command("SELECT", db)
            for i in range(50):
                client.execute_command(
                    "TS.CREATE", f"mem:db{db}:{i}", "LABELS", *LONG_LABELS, "uniq", f"s{i}"
                )

        totals = self._info_ints(client)
        assert totals["ts_index_series"] == 100
        assert totals["ts_index_databases"] >= 2

    def test_reads_of_an_unused_database_create_no_index(self):
        """A read of a database with no series leaves no index behind: `ts_index_databases`
        counts only databases that hold, or held, series."""
        client = self.server.get_new_client()
        client.execute_command("TS.CREATE", "mem:reads:db0", "LABELS", "env", "prod")
        before = self._info_ints(client)["ts_index_databases"]

        client.execute_command("SELECT", 1)
        assert client.execute_command("TS.CARD") == 0
        assert client.execute_command("TS.CARD", "FILTER", "env=prod") == 0
        assert client.execute_command("TS.QUERYINDEX", "env=prod") == []
        assert client.execute_command("TS.MGET", "FILTER", "env=prod") == []
        assert client.execute_command("TS.MRANGE", "-", "+", "FILTER", "env=prod") == []
        client.execute_command("TS.LABELSTATS")
        client.execute_command("TS.LABELNAMES")
        client.execute_command("CONFIG", "SET", "ts.debug-mode", "yes")
        try:
            flat = client.execute_command("TS._DEBUG", "INDEXMEMORY")
            memory = {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}
        finally:
            client.execute_command("CONFIG", "SET", "ts.debug-mode", "no")
        assert (memory["series"], memory["databases"], memory["totalBytes"]) == (0, 0, 0)

        assert self._info_ints(client)["ts_index_databases"] == before

        # A write still creates the database's index.
        client.execute_command("TS.CREATE", "mem:reads:db1", "LABELS", "env", "prod")
        assert self._info_ints(client)["ts_index_databases"] == before + 1
        assert client.execute_command("TS.CARD", "FILTER", "env=prod") == 1

    def test_info_reports_each_database_on_its_own_line(self):
        """`ts_index_db<N>:series=..,terms=..,bytes=..`, one per database holding an index, each
        counting what `TS.CARD` and `TS.LABELSTATS` see on that database, with its share of
        `ts_index_bytes` as last measured."""
        client = self.server.get_new_client()
        for db, count in ((0, 30), (1, 7)):
            client.execute_command("SELECT", db)
            for i in range(count):
                client.execute_command(
                    "TS.CREATE", f"mem:perdb{db}:{i}", "LABELS", "env", f"db{db}", "uniq", f"s{i}"
                )

        info = client.execute_command("INFO", "ts_index")
        for db, count in ((0, 30), (1, 7)):
            line = info[f"ts_index_db{db}"]
            client.execute_command("SELECT", db)
            stats = client.execute_command("TS.LABELSTATS")
            stats = {stats[i]: stats[i + 1] for i in range(0, len(stats), 2)}
            assert line.keys() == {"series", "terms", "bytes"}, db
            assert line["series"] == count, db
            assert line["terms"] == stats[b"totalLabelValuePairs"], db
            assert line["series"] == client.execute_command("TS.CARD")
            # `env` once, plus one `uniq` value per series.
            assert line["terms"] == count + 1
        assert "ts_index_db2" not in info
        assert info["ts_index_series"] == 37

        # Bytes are as last measured: a measurement fills in each database's share, and the
        # shares add up to the total.
        self._measure_index(client)
        info = client.execute_command("INFO", "ts_index")
        lines = {db: info[f"ts_index_db{db}"] for db in (0, 1)}
        assert all(line["bytes"] > 0 for line in lines.values()), lines
        assert lines[0]["bytes"] > lines[1]["bytes"]
        assert sum(line["bytes"] for line in lines.values()) == int(info["ts_index_bytes"])

        # One database measured on demand reports what its line then reads.
        client.execute_command("SELECT", 1)
        client.execute_command("CONFIG", "SET", "ts.debug-mode", "yes")
        try:
            flat = client.execute_command("TS._DEBUG", "INDEXMEMORY")
        finally:
            client.execute_command("CONFIG", "SET", "ts.debug-mode", "no")
        memory = {flat[i].decode(): flat[i + 1] for i in range(0, len(flat), 2)}
        line = client.execute_command("INFO", "ts_index")["ts_index_db1"]
        assert line["bytes"] == memory["totalBytes"]
        # That a database recreated since its last measurement reads `bytes=0` is a unit test
        # (`a_measurement_counts_only_while_its_index_stands`): here the scheduled measurement
        # could land between the write and the `INFO`.

    def test_info_reports_the_last_measurement_without_walking(self):
        """`INFO ts_index` reports the bytes the last measurement found, and when it finished;
        its counts are live. The module measures every 30 s on its own."""
        client = self.server.get_new_client()
        wait_for_true(lambda: self._info_ints(client)["ts_index_memory_measured_timestamp_seconds"] > 0)
        for i in range(100):
            client.execute_command("TS.CREATE", f"mem:measure{i}", "LABELS", "uniq", f"s{i}")

        info = self._info_ints(client)
        # The counts don't wait for a measurement.
        assert info["ts_index_series"] == 100
        assert info["ts_index_terms"] == 100

        # The next scheduled measurement sees the new series.
        wait_for_true(lambda: self._info_ints(client)["ts_index_id_to_key_bytes"] > 0, timeout=45)
        measured = self._info_ints(client)
        assert measured["ts_index_memory_measured_timestamp_seconds"] >= (
            info["ts_index_memory_measured_timestamp_seconds"]
        )

        # A flushed database stops counting at once, without waiting for one.
        client.execute_command("FLUSHALL")
        after = self._info_ints(client)
        assert after["ts_index_bytes"] == 0 and after["ts_index_series"] == 0

