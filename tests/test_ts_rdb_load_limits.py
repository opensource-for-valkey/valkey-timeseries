"""Whatever a write command accepts, an RDB load must accept back.

A series `rdb_load` that returns an error aborts the whole RDB load (or the RESTORE), so a
load-side limit tighter than the write path turns an accepted write into a server that cannot
start. The postings-index aux body is softer — a rejected body falls back to a per-key rebuild —
but that rebuild then runs on every restart. These cases pin the shapes the write path accepts
that the loaders once refused.
"""
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_equal

from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase

PRELOADED_LOG = "Preloaded postings index"
DISCARDED_LOG = "Discarding persisted postings index"

# More than MAX_LABELS_PER_SERIES (128). Writes refuse that many, but older builds did not, so
# such a series is built by splicing labels into a DUMP payload (see `restore_over_cap_series`).
MAX_LABELS = 128
MANY_LABELS = 200
# Past the index body's former 64 KiB per-key ceiling.
LONG = 100 * 1024


def labels_of(client, key):
    info = client.execute_command("TS.INFO", key)
    as_map = dict(zip(info[::2], info[1::2]))
    labels = as_map.get(b"labels") or as_map.get("labels")
    return {
        (k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
        for k, v in labels
    }


def crc64(data):
    """The CRC-64 (Jones, reflected) that ends a DUMP payload."""
    crc = 0
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x95AC9329AC4BC9B5 if crc & 1 else 0)
    return crc


def module_string(text):
    """A short string as module RDB writes it: the string opcode, a 6-bit length, the bytes."""
    data = text.encode()
    assert len(data) < 64
    return b"\x05" + bytes([len(data)]) + data


def module_uint(value):
    """An unsigned as module RDB writes it: the uint opcode, then a 14-bit length."""
    assert 64 <= value < 16384
    return b"\x02" + bytes([0x40 | (value >> 8), value & 0xFF])


def restore_over_cap_series(client, key):
    """Create `key` with MANY_LABELS labels `lN=vN` and one sample, as an older build could.

    Writes refuse more than MAX_LABELS labels, so this DUMPs a series at the cap, appends the
    rest to its label list, raises the count and re-signs the payload, then RESTOREs it."""
    pairs = []
    for i in range(MAX_LABELS):
        pairs += [f"l{i:03}", f"v{i:03}"]
    client.execute_command("TS.CREATE", key, "LABELS", *pairs)
    client.execute_command("TS.ADD", key, 1000, 1.0)
    payload = client.execute_command("DUMP", key)
    assert crc64(payload[:-8]).to_bytes(8, "little") == payload[-8:]

    head = module_uint(MAX_LABELS) + module_string("l000")
    assert payload.count(head) == 1
    last = module_string(f"v{MAX_LABELS - 1:03}")
    end = payload.index(last) + len(last)
    extra = b"".join(module_string(f"l{i}") + module_string(f"v{i}")
                     for i in range(MAX_LABELS, MANY_LABELS))
    body = payload[:end] + extra + payload[end:-8]
    body = body.replace(head, module_uint(MANY_LABELS) + module_string("l000"))

    client.execute_command("DEL", key)
    assert client.execute_command(
        "RESTORE", key, 0, body + crc64(body).to_bytes(8, "little")) == b"OK"


class TestRdbLoadAcceptsWhatWritesAccept(ValkeyTimeSeriesTestCaseBase):

    def _restart(self, client):
        client.bgsave()
        self.server.wait_for_save_done()
        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.is_rdb_done_loading(), True)
        return self.server.get_new_client()

    def test_series_with_more_labels_than_the_per_series_cap_survives_restart(self):
        client = self.server.get_new_client()
        restore_over_cap_series(client, "many")

        client = self._restart(client)

        assert client.execute_command("EXISTS", "many") == 1
        labels = labels_of(client, "many")
        assert len(labels) == MANY_LABELS
        assert labels["l199"] == "v199"
        assert client.execute_command("TS.QUERYINDEX", "l199=v199") == [b"many"]

    def test_series_with_more_labels_than_the_per_series_cap_survives_dump_restore(self):
        client = self.server.get_new_client()
        restore_over_cap_series(client, "many")
        assert len(labels_of(client, "many")) == MANY_LABELS

        # The series the server now holds round-trips as well.
        payload = client.execute_command("DUMP", "many")
        client.execute_command("DEL", "many")
        assert client.execute_command("RESTORE", "many", 0, payload) == b"OK"
        assert len(labels_of(client, "many")) == MANY_LABELS

    def test_long_label_value_and_key_name_preload_the_index(self):
        client = self.server.get_new_client()
        long_value = "v" * LONG
        long_key = "k" * LONG
        client.execute_command("TS.CREATE", "short", "LABELS", "blob", long_value, "job", "api")
        client.execute_command("TS.CREATE", long_key, "LABELS", "job", "api")

        client = self._restart(client)

        # The persisted index was used, not thrown away for a rebuild.
        assert self.server.verify_string_in_logfile(PRELOADED_LOG)
        assert not self.server.verify_string_in_logfile(DISCARDED_LOG)
        assert client.execute_command("TS.QUERYINDEX", f"blob={long_value}") == [b"short"]
        assert sorted(client.execute_command("TS.QUERYINDEX", "job=api")) == sorted(
            [b"short", long_key.encode()]
        )
