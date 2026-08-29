import pytest
from valkeytestframework.util.waiters import *
from valkey import ResponseError
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase
from valkeytestframework.conftest import resource_port_tracker


class TestTimeSeriesBasic(ValkeyTimeSeriesTestCaseBase):
    def test_create_basic(self):
        """Test basic TS.CREATE functionality"""
        client = self.server.get_new_client()
        # Basic create with no parameters
        assert client.execute_command("TS.CREATE", "ts1") == b'OK'

        # Create with retention
        assert client.execute_command("TS.CREATE", "ts2", "RETENTION", "60000") == b'OK'
        info = self.ts_info("ts2")
        assert info['retentionTime'] == 60000

        # Create with labels
        assert client.execute_command("TS.CREATE", "ts3", "LABELS", "sensor_id", "2", "area_id", "32") == b'OK'
        info = self.ts_info("ts3")
        print(info)
        labels = info['labels']
        assert labels['sensor_id'] == '2'
        assert labels['area_id'] == '32'

    def test_create_with_labels(self):
        client = self.server.get_new_client()
        assert client.execute_command("ts.create time-series-2 labels hello world") == b'OK'
        info = self.ts_info("time-series-2")
        labels = info['labels']
        print(labels)
        assert "world" == labels["hello"]

    def test_create_with_duplicate_policy(self):
        """Test creating time series with different duplicate policies"""
        client = self.server.get_new_client()

        policies = ["BLOCK", "FIRST", "LAST", "MIN", "MAX", "SUM"]
        for i, policy in enumerate(policies):
            key = f"ts_policy_{i}"
            assert client.execute_command("TS.CREATE", key, "DUPLICATE_POLICY", policy) == b'OK'
            info = self.ts_info(key)
            assert info['duplicatePolicy'] == policy.lower()

    def test_create_with_encoding(self):
        """Test creating time series with different encoding options"""
        client = self.server.get_new_client()

        encodings = ["UNCOMPRESSED", "COMPRESSED"]
        for i, encoding in enumerate(encodings):
            key = f"ts_encoding_{i}"
            assert client.execute_command("TS.CREATE", key, "ENCODING", encoding) == b'OK'
            info = self.ts_info(key)
            # Check encoding in info response
            if encoding == "UNCOMPRESSED":
                assert info['chunkType'] == 'uncompressed'
            else:
                assert info['chunkType'] == 'compressed'

    def test_info_reflects_encoding(self):
        """Test that TS.INFO reflects the chunk encoding and compression type."""
        client = self.server.get_new_client()

        # Cases: (ENCODING arg, expected encoding name in TS.INFO, expected chunkType)
        cases = [
            ("UNCOMPRESSED", "uncompressed", "uncompressed"),
            # COMPRESSED maps to the default compressed encoding (currently chimp)
            ("COMPRESSED", "chimp", "compressed"),
            ("GORILLA", "gorilla", "compressed"),
            ("CHIMP", "chimp", "compressed"),
            ("ALP", "alp", "compressed"),
            ("PCO", "pco", "compressed"),
        ]

        for i, (encoding, expected_name, expected_chunk_type) in enumerate(cases):
            key = f"ts_info_encoding_{i}"
            # Create time series with the requested encoding
            assert client.execute_command("TS.CREATE", key, "ENCODING", encoding) == b'OK'

            # Retrieve info and assert the encoding fields
            info = self.ts_info(key)
            assert info['encoding'] == expected_name
            assert info['chunkType'] == expected_chunk_type

    def test_create_with_chunk_size(self):
        """Test creating time series with different chunk sizes"""
        client = self.server.get_new_client()

        # Test with valid chunk sizes (must be multiples of 2)
        chunk_sizes = [128, 256, 512, 1024]
        for i, size in enumerate(chunk_sizes):
            key = f"ts_chunk_{i}"
            assert client.execute_command("TS.CREATE", key, "CHUNK_SIZE", size) == b'OK'
            info = self.ts_info(key)
            assert info['chunkSize'] == size

    def test_create_with_rounding(self):
        """Test creating time series with rounding options"""
        client = self.server.get_new_client()

        # Test DECIMAL_DIGITS
        assert client.execute_command("TS.CREATE", "ts_decimal", "DECIMAL_DIGITS", 2) == b'OK'
        info = self.ts_info("ts_decimal")
        assert info['rounding'] == [b'decimalDigits', 2]

        # Test SIGNIFICANT_DIGITS
        assert client.execute_command("TS.CREATE", "ts_significant", "SIGNIFICANT_DIGITS", 3) == b'OK'
        info = self.ts_info("ts_significant")
        assert info['rounding'] == [b'significantDigits', 3]

    def test_create_metric_name(self):
        """Test creating time series with metric name"""
        client = self.server.get_new_client()

        assert client.execute_command("TS.CREATE", "ts_metric", "METRIC", 'temperature{city="CDMX"}') == b'OK'
        info = self.ts_info("ts_metric")
        # The metric should be parsed into labels
        labels = info['labels']
        assert '__name__' in labels
        assert 'city' in labels
        assert labels['__name__'] == 'temperature'
        assert labels['city'] == 'CDMX'

    def test_create_errors(self):
        """Test error cases for TS.CREATE"""
        client = self.server.get_new_client()

        # Create a time series first
        assert client.execute_command("TS.CREATE", "ts_error") == b'OK'

        # Attempt to create with the same key should fail
        with pytest.raises(ResponseError) as excinfo:
            client.execute_command("TS.CREATE", "ts_error")
        assert "key already exists" in str(excinfo.value).lower()

        # Invalid chunk size (not a multiple of 2)
        with pytest.raises(ResponseError) as excinfo:
            client.execute_command("TS.CREATE", "ts_invalid_chunk", "CHUNK_SIZE", 123)
        assert "chunk_size" in str(excinfo.value).lower()

        # Invalid duplicate policy
        with pytest.raises(ResponseError) as excinfo:
            client.execute_command("TS.CREATE", "ts_invalid_policy", "DUPLICATE_POLICY", "INVALID")
        assert "unknown duplicate_policy" in str(excinfo.value).lower()

        # Both DECIMAL_DIGITS and SIGNIFICANT_DIGITS (only one allowed)
        with pytest.raises(ResponseError) as excinfo:
            client.execute_command("TS.CREATE", "ts_both_roundings",
                                   "DECIMAL_DIGITS", 2, "SIGNIFICANT_DIGITS", 3)
        assert "rounding" in str(excinfo.value).lower()

    def test_create_with_ignore_options(self):
        """Test creating time series with IGNORE options"""
        client = self.server.get_new_client()

        assert client.execute_command("TS.CREATE", "ts_ignore",
                                      "IGNORE", "1000", "0.5") == b'OK'
        info = self.ts_info("ts_ignore")
        print(info)
        assert info['ignoreMaxTimeDiff'] == 1000
        assert info['ignoreMaxValDiff'] == '0.5'

    def test_create_multiple_series(self):
        """Test creating many time series and verify they all exist"""
        client = self.server.get_new_client()

        # Create 10 time series
        for i in range(10):
            assert client.execute_command("TS.CREATE", f"multi_ts_{i}",
                                          "LABELS", "idx", str(i)) == b'OK'

        # Verify all time series exist
        for i in range(10):
            key = f"multi_ts_{i}"
            assert client.execute_command("EXISTS", key) == 1
            info = self.ts_info(key)
            labels = info['labels']
            assert labels['idx'] == str(i)

        # Verify count in database
        assert client.execute_command("DBSIZE") == 10

    def test_create_label_named_or_valued_labels(self):
        """The label list starts at the first LABELS keyword; a later `labels` is label data."""
        self.client.execute_command("TS.CREATE", "lbl:value", "LABELS", "type", "labels")
        assert self.ts_info("lbl:value")["labels"] == {"type": "labels"}

        self.client.execute_command("TS.CREATE", "lbl:name", "LABELS", "labels", "x")
        assert self.ts_info("lbl:name")["labels"] == {"labels": "x"}

    def test_duplicate_series_needs_the_exact_label_set(self):
        """With a `__name__` label, a series is its label set: a second series with exactly the
        same labels is refused, but one whose labels are a subset or superset of an existing
        series' is a different series, however many such series exist."""
        self.client.execute_command("TS.CREATE", "dup:a", "LABELS", "__name__", "cpu", "host", "a")
        with pytest.raises(ResponseError, match="duplicate series"):
            self.client.execute_command("TS.CREATE", "dup:a2", "LABELS", "host", "a", "__name__", "cpu")
        assert self.client.exists("dup:a2") == 0

        # one superset exists
        assert self.client.execute_command("TS.CREATE", "dup:cpu", "LABELS", "__name__", "cpu") == b'OK'
        with pytest.raises(ResponseError, match="duplicate series"):
            self.client.execute_command("TS.CREATE", "dup:cpu2", "LABELS", "__name__", "cpu")

        # a superset of existing series
        assert self.client.execute_command(
            "TS.CREATE", "dup:ab", "LABELS", "__name__", "cpu", "host", "a", "dc", "b") == b'OK'

        # several supersets exist, none of them exact
        self.client.execute_command("FLUSHALL")
        for host in ("a", "b"):
            self.client.execute_command("TS.CREATE", f"dup:{host}", "LABELS", "__name__", "mem", "host", host)
        assert self.client.execute_command("TS.CREATE", "dup:mem", "LABELS", "__name__", "mem") == b'OK'

        # TS.ADD auto-creation takes the same path
        with pytest.raises(ResponseError, match="duplicate series"):
            self.client.execute_command("TS.ADD", "dup:auto", 1, 1, "LABELS", "__name__", "mem")
        assert self.client.execute_command("TS.ADD", "dup:auto", 1, 1, "LABELS", "__name__", "mem", "x", "1") == 1

    def test_label_names_containing_equals_are_rejected(self):
        """DIV-0063: a label name may not contain `=`, since no filter could select it
        (`a=b=2` does not parse). Every write command that applies LABELS rejects it, creates
        nothing, and leaves an existing series' labels alone; values may still contain `=`.
        TS.ADD/TS.INCRBY/TS.DECRBY on an existing series ignore LABELS unchecked (RTS parity)."""
        bulk = '{"values":[1.0],"timestamps":[100]}'
        writes = [
            ("TS.CREATE", "eq:create"),
            ("TS.ADD", "eq:add", 100, 1),
            ("TS.INCRBY", "eq:incr", 1),
            ("TS.DECRBY", "eq:decr", 1),
            ("TS.ADDBULK", "eq:bulk", bulk),
        ]
        for name in ("a=b", "=", "a="):
            for command in writes:
                with pytest.raises(ResponseError, match="must not contain '='"):
                    self.client.execute_command(*command, "LABELS", "ok", "1", name, "2")
                assert self.client.exists(command[1]) == 0, (command, name)

        self.client.execute_command("TS.CREATE", "eq:alter", "LABELS", "a", "1")
        with pytest.raises(ResponseError, match="must not contain '='"):
            self.client.execute_command("TS.ALTER", "eq:alter", "LABELS", "a=b", "2")
        assert self.ts_info("eq:alter")["labels"] == {"a": "1"}

        for command in (("TS.ADD", "eq:alter", 200, 1), ("TS.INCRBY", "eq:alter", 1),
                        ("TS.DECRBY", "eq:alter", 1)):
            self.client.execute_command(*command, "LABELS", "a=b", "2")
        assert self.ts_info("eq:alter")["labels"] == {"a": "1"}

        self.client.execute_command("TS.CREATE", "eq:value", "LABELS", "a", "b=c")
        assert self.ts_info("eq:value")["labels"] == {"a": "b=c"}

    def test_label_values_containing_nul_are_rejected(self):
        """DIV-0068: a label value may not contain a NUL byte. The label index keys
        `name=value` with a NUL terminator, so `b` and `b\\0c` made one key a prefix of the
        other, which the radix tree's insert does not survive. Every write that applies LABELS
        or METRIC rejects it and creates nothing; an existing series' labels are left alone."""
        bulk = '{"values":[1.0],"timestamps":[100]}'
        writes = [
            ("TS.CREATE", "nul:create"),
            ("TS.ADD", "nul:add", 100, 1),
            ("TS.INCRBY", "nul:incr", 1),
            ("TS.DECRBY", "nul:decr", 1),
            ("TS.ADDBULK", "nul:bulk", bulk),
        ]
        for value in (b"b\x00c", b"\x00", b"b\x00"):
            for command in writes:
                with pytest.raises(ResponseError, match="must not contain a NUL"):
                    self.client.execute_command(*command, "LABELS", "ok", "1", "a", value)
                assert self.client.exists(command[1]) == 0, (command, value)

        # METRIC's quoted values decode `\x00` escapes, so they reach the same rule.
        with pytest.raises(ResponseError, match="must not contain a NUL"):
            self.client.execute_command("TS.CREATE", "nul:metric", "METRIC", 'm{a="b\\x00c"}')
        assert self.client.exists("nul:metric") == 0

        self.client.execute_command("TS.CREATE", "nul:alter", "LABELS", "a", "b")
        with pytest.raises(ResponseError, match="must not contain a NUL"):
            self.client.execute_command("TS.ALTER", "nul:alter", "LABELS", "a", b"b\x00c")
        assert self.ts_info("nul:alter")["labels"] == {"a": "b"}

        # The pair that broke the index: `nul:alter` already holds `a=b`.
        with pytest.raises(ResponseError, match="must not contain a NUL"):
            self.client.execute_command("TS.CREATE", "nul:sibling", "LABELS", "a", b"b\x00c")
        assert self.client.ping()
        assert self.client.execute_command("TS.QUERYINDEX", "a=b") == [b"nul:alter"]

        # Other control bytes stay legal.
        self.client.execute_command("TS.CREATE", "nul:ctl", "LABELS", "a", b"b\x01c")
        assert self.client.execute_command("TS.QUERYINDEX", "a=b") == [b"nul:alter"]

    def test_label_names_containing_nul_are_rejected(self):
        """DIV-0068: a label name may not contain a NUL byte either. RTS stores one but indexes
        the name cut at the NUL (`a=v` matches a series labelled `a\\0b`) and fails to parse a
        filter naming it, so here labels hold no NUL at all. Creating such a series used to abort
        the server: its replicated TS.CREATE was built through a C string."""
        bulk = '{"values":[1.0],"timestamps":[100]}'
        writes = [
            ("TS.CREATE", "nuln:create"),
            ("TS.ADD", "nuln:add", 100, 1),
            ("TS.INCRBY", "nuln:incr", 1),
            ("TS.DECRBY", "nuln:decr", 1),
            ("TS.ADDBULK", "nuln:bulk", bulk),
        ]
        for name in (b"a\x00b", b"\x00", b"a\x00"):
            for command in writes:
                with pytest.raises(ResponseError, match="label name must not contain a NUL"):
                    self.client.execute_command(*command, "LABELS", "ok", "1", name, "v")
                assert self.client.exists(command[1]) == 0, (command, name)
        with pytest.raises(ResponseError, match="label name must not contain a NUL"):
            self.client.execute_command("TS.CREATE", "nuln:metric", "METRIC", 'm{"a\\x00b"="v"}')
        assert self.client.exists("nuln:metric") == 0

        self.client.execute_command("TS.CREATE", "nuln:alter", "LABELS", "a", "v")
        with pytest.raises(ResponseError, match="label name must not contain a NUL"):
            self.client.execute_command("TS.ALTER", "nuln:alter", "LABELS", b"a\x00b", "v")
        assert self.ts_info("nuln:alter")["labels"] == {"a": "v"}
        assert self.client.ping()

    def test_filters_holding_a_nul_are_rejected(self):
        """DIV-0068: no label holds a NUL, so a filter holding one, in a label name or a value, is
        a parse error on every command that takes FILTER. RTS fails to parse a NUL in a name and
        cuts a value at the NUL; here a value is refused too, because a negated one
        (`a!=b\\0c`) would otherwise select every series, TS.MDEL included."""
        self.client.execute_command("TS.CREATE", "nulf:1", "LABELS", "a", "b", "host", "h")
        self.client.execute_command("TS.CREATE", "nulf:2", "LABELS", "a", "c", "host", "h")
        commands = (("TS.QUERYINDEX",), ("TS.MGET", "FILTER"), ("TS.MRANGE", "-", "+", "FILTER"),
                    ("TS.CARD", "FILTER"), ("TS.MDEL", "FILTER"))
        for matchers in ((b"a\x00b=v",), (b"a=b\x00c",), ("host=h", b"a!=b\x00c"),
                         ("host=h", b"a!=(x,\x00)"), ('{host="h",a!="b\\x00c"}',)):
            for command in commands:
                with pytest.raises(ResponseError, match="NUL"):
                    self.client.execute_command(*command, *matchers)
        assert sorted(self.client.execute_command("TS.QUERYINDEX", "host=h")) == [b"nulf:1", b"nulf:2"]

    def test_option_operand_named_labels_is_not_the_keyword(self):
        """An option's operand spelled `labels` is that option's value, not the LABELS
        keyword: `METRIC labels` used to split there and leave METRIC with no operand."""
        self.client.execute_command("TS.CREATE", "op:metric", "METRIC", "labels")
        assert self.ts_info("op:metric")["labels"] == {"__name__": "labels"}

        self.client.execute_command(
            "TS.CREATE", "op:metric_then_opts", "METRIC", "LABELS", "RETENTION", 1000)
        info = self.ts_info("op:metric_then_opts")
        assert info["labels"] == {"__name__": "LABELS"}
        assert info["retentionTime"] == 1000

        # A real LABELS list after such an operand still conflicts with METRIC.
        with pytest.raises(ResponseError):
            self.client.execute_command(
                "TS.CREATE", "op:both", "METRIC", "labels", "LABELS", "a", "b")
        assert self.client.exists("op:both") == 0

    def test_add_key_named_labels_is_not_a_label_list(self):
        """`TS.ADD labels <ts> <v>` names a key; it must not start a label list."""
        self.client.execute_command("TS.ADD", "labels", 1, 2)
        assert self.ts_info("labels")["labels"] == {}

    def test_retention_nan_rejected(self):
        """`f64::parse` accepts `nan`, which slipped past every range check as a 0 duration."""
        for value in ("nan", "NaNms", "inf"):
            with pytest.raises(ResponseError):
                self.client.execute_command("TS.CREATE", f"nanret:{value}", "RETENTION", value)

    def test_create_metric_with_name_label_rejected(self):
        """The measurement is the metric's `__name__`, so a `__name__` label beside it is an
        error. Accepted, it overrode the measurement and could leave a name (`""`, `9cpu`) that
        the replicated TS.CREATE cannot express, so replicas never created the key."""
        for i, metric in enumerate(('cpu{__name__="other"}', 'cpu{__name__=""}',
                                    'cpu{__name__="9cpu",a=""}', 'cpu{a="1",__name__="cpu"}')):
            with pytest.raises(ResponseError, match="invalid metric name"):
                self.client.execute_command("TS.CREATE", f"metric:name:{i}", "METRIC", metric)
            assert self.client.exists(f"metric:name:{i}") == 0

    def test_create_metric_with_quoted_names(self):
        """Names that are not identifiers are quoted, as Prometheus writes them, and TS.INFO's
        `metric` writes them back the same way, so the text can be fed to METRIC again."""
        cases = [
            ('m{"a b"="v"}', {"__name__": "m", "a b": "v"}),
            ('{"my metric", "9x"="1"}', {"__name__": "my metric", "9x": "1"}),
        ]
        for i, (metric, labels) in enumerate(cases):
            key = f"metric:quoted:{i}"
            assert self.client.execute_command("TS.CREATE", key, "METRIC", metric) == b"OK"
            info = self.ts_info(key)
            assert info["labels"] == labels, metric
            rendered = info["metric"].decode() if isinstance(info["metric"], bytes) else info["metric"]
            # A series with `__name__` is identified by its label set, so the original must go
            # before the same labels can be created again.
            self.client.execute_command("DEL", key)
            again = f"{key}:again"
            assert self.client.execute_command("TS.CREATE", again, "METRIC", rendered) == b"OK"
            assert self.ts_info(again)["labels"] == labels, rendered

        # A quoted name may not hold `=` (as with LABELS), and trailing text is an error.
        for i, metric in enumerate(('m{"a=b"="1"}', 'm{a="1"} junk', '{a="1"}')):
            with pytest.raises(ResponseError):
                self.client.execute_command("TS.CREATE", f"metric:bad:{i}", "METRIC", metric)
            assert self.client.exists(f"metric:bad:{i}") == 0

    def test_create_metric_given_twice_rejected(self):
        """A second METRIC used to replace the first silently; it is rejected like a second
        rounding option."""
        with pytest.raises(ResponseError):
            self.client.execute_command("TS.CREATE", "metric:twice", "METRIC", "a", "METRIC", "b")
        assert self.client.exists("metric:twice") == 0

    def test_create_metric_is_validated_like_labels(self):
        """METRIC is held to LABELS' rules and must be consumed whole: trailing text used to be
        ignored and an empty value was stored, which no LABELS replay could express."""
        for i, metric in enumerate(('cpu garbage', 'cpu{} x', 'cpu{a="1"}x', 'cpu{a=""}',
                                    'cpu{a="1",a="2"}', 'cpu{,a="1"}', 'cpu{a="1",,}',
                                    'cpu{"a=b"="1"}')):
            with pytest.raises(ResponseError, match="invalid metric name"):
                self.client.execute_command("TS.CREATE", f"metric:bad:{i}", "METRIC", metric)
            assert self.client.exists(f"metric:bad:{i}") == 0

    def test_create_metric_label_limit(self):
        """At most 128 labels, `__name__` included; past that the operand is rejected without
        being parsed to the end (the duplicate check is linear per label)."""
        def metric(n):
            return "cpu{" + ",".join(f'l{i}="v"' for i in range(n)) + "}"

        self.client.execute_command("TS.CREATE", "metric:limit", "METRIC", metric(127))
        assert len(self.ts_info("metric:limit")["labels"]) == 128
        for key, operand in (("metric:over", metric(128)), ("metric:huge", metric(50_000))):
            with pytest.raises(ResponseError, match="too many labels"):
                self.client.execute_command("TS.CREATE", key, "METRIC", operand)
            assert self.client.exists(key) == 0

    def test_labels_list_limit(self):
        """LABELS takes at most 128 pairs, like METRIC. Every write command that applies LABELS
        refuses more, creates nothing, and leaves an existing series' labels alone. TS.ADD,
        TS.INCRBY and TS.DECRBY on an existing series ignore LABELS unchecked (RTS parity)."""
        def labels(n):
            return [arg for i in range(n) for arg in (f"l{i}", "v")]

        bulk = '{"values":[1.0],"timestamps":[100]}'
        writes = [
            ("TS.CREATE", "lim:create"),
            ("TS.ADD", "lim:add", 100, 1),
            ("TS.INCRBY", "lim:incr", 1),
            ("TS.DECRBY", "lim:decr", 1),
            ("TS.ADDBULK", "lim:bulk", bulk),
        ]
        for count in (129, 20_000):
            for command in writes:
                with pytest.raises(ResponseError, match="too many labels"):
                    self.client.execute_command(*command, "LABELS", *labels(count))
                assert self.client.exists(command[1]) == 0, (command, count)

        self.client.execute_command("TS.CREATE", "lim:max", "LABELS", *labels(128))
        assert len(self.ts_info("lim:max")["labels"]) == 128

        with pytest.raises(ResponseError, match="too many labels"):
            self.client.execute_command("TS.ALTER", "lim:max", "LABELS", *labels(129))
        assert len(self.ts_info("lim:max")["labels"]) == 128

        self.client.execute_command("TS.CREATE", "lim:existing", "LABELS", "a", "1")
        for command in (("TS.ADD", "lim:existing", 200, 1), ("TS.INCRBY", "lim:existing", 1),
                        ("TS.DECRBY", "lim:existing", 1)):
            self.client.execute_command(*command, "LABELS", *labels(129))
        assert self.ts_info("lim:existing")["labels"] == {"a": "1"}

    def test_create_metric_named_or(self):
        """`or` is a keyword only between selectors; a metric can be called that, as a filter
        on it already allowed."""
        self.client.execute_command("TS.CREATE", "metric:or", "METRIC", 'or{host="a"}')
        assert self.ts_info("metric:or")["labels"] == {"__name__": "or", "host": "a"}
        assert self.client.execute_command("TS.QUERYINDEX", 'or{host="a"}') == [b"metric:or"]

    def test_create_metric_trailing_comma_and_quoted_names(self):
        self.client.execute_command("TS.CREATE", "metric:ok", "METRIC", 'cpu{"host.name"="a",}')
        assert self.ts_info("metric:ok")["labels"] == {"__name__": "cpu", "host.name": "a"}
