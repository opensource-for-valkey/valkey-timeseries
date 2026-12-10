# TS.CREATE

create a timeseries.

```
TS.CREATE key
  [RETENTION retentionPeriod]
  [ENCODING <CHIMP|GORILLA|PCO|ALP|UNCOMPRESSED|COMPRESSED>]
  [CHUNK_SIZE chunkSize]
  [DUPLICATE_POLICY policy]
  [IGNORE ignoreMaxTimediff ignoreMaxValDiff]
  [SIGNIFICANT_DIGITS significantDigits | DECIMAL_DIGITS <decimalDigits|none>]
  [METRIC metricName | LABELS [label value ...]]
```
#### Options
- **ENCODING**: The encoding to use for the timeseries: `CHIMP`, `GORILLA`, `PCO`, `ALP`,
  `UNCOMPRESSED`, or `COMPRESSED` (an alias for `CHIMP`). Names are case-insensitive. The bare keywords
  `COMPRESSED` / `UNCOMPRESSED` without `ENCODING` are also accepted. Default is the `ts-encoding`
  configuration, `CHIMP` unless configured otherwise. `PCO` and `ALP` are block encodings: they compress
  and read well but cost far more per single-sample append, so see
  [chunk encodings](../topics/encodings.md) before choosing one. The encoding is fixed at creation;
  [`TS.ALTER`](ts.alter.md) does not change it. `CHIMP`, `GORILLA`, `PCO` and `ALP` are extensions
  that RedisTimeSeries rejects.
- **DUPLICATE_POLICY**: The policy to use for duplicate samples: `BLOCK`, `FIRST`, `LAST`, `MIN`, `MAX`,
  or `SUM`. Default is the `ts-duplicate-policy` configuration, `BLOCK` unless configured otherwise.
- **IGNORE**: Ignore a sample whose timestamp is at most `ignoreMaxTimediff` after the latest sample's
  and whose value differs from it by at most `ignoreMaxValDiff`. Applies only when the duplicate policy
  is `LAST`. Defaults are the `ts-ignore-max-time-diff` / `ts-ignore-max-val-diff` configuration.
- **SIGNIFICANT_DIGITS** / **DECIMAL_DIGITS**: Round sample values to 1-16 significant digits, or to 0-16
  decimal places (`0` rounds to whole numbers). The two are mutually exclusive. `DECIMAL_DIGITS none` means
  *no rounding*, and takes precedence over a configured `ts-decimal-digits` / `ts-significant-digits` default:
  a series created without either option takes the configured default, which is rounding off unless configured.

### Required arguments

<details open><summary><code>key</code></summary>
is key name for the time series.
</details>

### Optional Arguments

<details open><summary><code>metric</code></summary> 
The metric name in Prometheus format, e.g. `node_memory_used_bytes{hostname="host1.domain.com"}`.
See https://prometheus.io/docs/concepts/data_model/#metric-names-and-labels

The metric name (`node_memory_used_bytes`) is required and becomes the series' `__name__` label,
so a `__name__` label inside the braces is rejected with `TSDB: invalid metric name`.

The braces are optional and hold `name="value"` pairs separated by commas, with one trailing comma
allowed. A label name is an identifier or a quoted string (`"host.name"="a"`); a value is a quoted
string. Each label must satisfy the same rules as `LABELS`: the name non-empty and without `=`, the
value non-empty. A repeated label name, an empty item (`{,a="1"}`), and any text after the metric
name or the closing brace are rejected with `TSDB: invalid metric name`.

A metric name that is not an identifier is written as a quoted string inside the braces, as
Prometheus 3 writes UTF-8 names: `{"node.memory used", "host name"="host1"}`. It must be given
exactly once. `TS.INFO` reports the series' `metric` in this same form, so it can be passed back to
`METRIC`.
</details>

<details open><summary><code>LABELS [label value ...]</code></summary>
Label name-value pairs for the series. `LABELS` must be the last option: every argument after it is
a label name or value. `METRIC` and `LABELS` are mutually exclusive (`TSDB: metric already set`). Names and values must be non-empty, and a name must not
contain `=` (`TSDB: label name must not contain '='`): no filter could select such a label.
Values may contain `=`. RedisTimeSeries stores such
names; see [COMPATIBILITY.md](../../COMPATIBILITY.md) (DIV-0063). Neither a name nor a value may
contain a NUL byte (`TSDB: label name must not contain a NUL byte`, `TSDB: label value must not
contain a NUL byte`, DIV-0068), whether it comes from `LABELS` or from an escape such as `\x00` in
`METRIC`.

A series holds at most **128 labels**: a longer `LABELS` list, or a `METRIC` with more than 128
labels counting `__name__`, is refused with `TSDB: too many labels` and nothing is created.
RedisTimeSeries 8.12 refused none of up to 100,000 labels.

When the labels include `__name__` (including via `METRIC`), the series is identified by its
full label set, as in Prometheus: creating a second series with exactly the same labels fails
with `TSDB: duplicate series`. A series whose labels are a subset or superset of an existing
series' labels is a different series and is created normally.
</details>

<details open><summary><code>retentionPeriod</code></summary>
The period of time for which to keep series samples. Retention can be specified as an integer indication
the duration as milliseconds, or a duration expression like `3wk`
</details>

<details open><summary><code>chunkSize</code></summary>
The chunk size for the timeseries, in bytes: a multiple of 8 between `48` and `1048576`. Default is the
`ts-chunk-size-bytes` configuration, `4096` unless configured otherwise.
</details>

```sh
127.0.0.1:6379> TS.CREATE req_total:post:handler:{us-east-1} CHUNK_SIZE 8192 DUPLICATE_POLICY SUM METRIC api_http_requests_total{method="POST",handler="/messages"}
```