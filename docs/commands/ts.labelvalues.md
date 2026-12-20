### TS.LABELVALUES

#### Syntax

```
TS.LABELVALUES label
  [FILTER_BY_RANGE [NOT] fromTimestamp toTimestamp]
  [SEARCH expression]
  [THRESHOLD threshold]
  [ALGORITHM subsequence|jarowinkler|substring|substring_left]
  [INCLUDE_METADATA]
  [IGNORE_CASE]
  [SORTBY <value|score|cardinality> [ASC|DESC]]
  [LIMIT limit]
  [HASHTAG hash_tag,... | LOCAL]
  [FILTER selector ...]

TS.LABELVALUES CURSOR cursor
```

returns a list of label values for a provided label name.

For a guide to searching, fuzzy matching and boolean search expressions shared by `TS.LABELNAMES`,
`TS.LABELVALUES` and `TS.METRICNAMES`, see [Label and Metric Discovery](../topics/label-discovery.md).

### Required Arguments

<details open><summary><code>label</code></summary>
The label name for which to retrieve values.
</details>

### Optional Arguments

<details open><summary><code>fromTimestamp</code></summary>
If specified along with `toTimestamp`, this limits the result to only labels from series which
have data in the date range [`fromTimestamp` .. `toTimestamp`]
</details>

<details open><summary><code>toTimestamp</code></summary>
If specified along with `fromTimestamp`, this limits the result to only labels from series which
have data in the date range [`fromTimestamp` .. `toTimestamp`]. `FILTER_BY_RANGE` requires `FILTER`.
</details>

<details open><summary><code>CURSOR cursor</code></summary>
Continues a search from the `next_cursor` of its previous page, and must be the only option. See
[Paging with Cursors](../topics/label-discovery.md#6-paging-with-cursors).
</details>

<details open><summary><code>HASHTAG hash_tag,...</code></summary>
In cluster mode, restricts fan-out to the nodes owning the comma-separated hash tags. It has no effect on a
standalone server and does not filter label values or series keys.
</details>

<details open><summary><code>LOCAL</code></summary>
In cluster mode, answers from the series held by the node that receives the command, without fanning out. Mutually
exclusive with `HASHTAG`; no effect on a standalone server.
</details>

### Notes

- `SEARCH` takes one search expression: terms combined with `AND`, `OR`, `NOT` and parentheses, for example
  `"cpu AND NOT (idle OR steal)"`. One term, such as `cpu`, is an expression too. `NOT` binds tighter than `AND`,
  which binds tighter than `OR`. Operators are case-insensitive, and each must be written: `cpu idle` is refused,
  `cpu OR idle` is not. Double-quote a term that holds spaces or spells an operator, such as `"web server"` or
  `"and"`; inside quotes, escape `"` and `\` with a backslash. Positive terms honour `ALGORITHM`, `THRESHOLD` and
  `IGNORE_CASE`; negated terms match as plain substrings. Every accepting path must require a positive term, so
  `NOT cpu` alone is refused. A match scores the best mean of its positive terms' scores. An expression is limited
  to 4096 bytes, 32 terms and 16 levels of nesting. An empty expression is no search, as in Prometheus. `SEARCH`
  may be given once, and its argument is always the expression, so `SEARCH algorithm` searches for `algorithm`.
  See [Boolean Search Expressions](../topics/label-discovery.md#3-boolean-search-expressions).
- `ALGORITHM` accepts `subsequence`, `jarowinkler`, `substring` and
  `substring_left`. Defaults to `subsequence`.
- `THRESHOLD` is a whole percentage in `[0, 100]` and defaults to `0`; a threshold of `N` requires a fuzzy
  score of at least `N / 100`, and scores stay in `[0.0, 1.0]`. With `jarowinkler`, a value that contains a term
  always matches, and a threshold above `0` also accepts values whose Jaro-Winkler similarity to the term reaches
  it. With `subsequence`, a value that starts with a term always matches, and others must contain the term's
  characters in order and score at least the threshold. `substring` and `substring_left` accept only values that
  contain a term and ignore the threshold: with `substring` every match scores `1.0`, and with `substring_left` a
  value that starts with the term scores `1.0`, falling to `0.1` for one that ends with it, the results and scores of
  `jarowinkler` at a threshold of `0`. Position is relative to
  the value's length, so for `foo`, `xxfoo____` (`0.7`) outranks `xfoo` (`0.1`). A
  threshold of `100` is not an exact match. See
  [Label and Metric Discovery](../topics/label-discovery.md).
- Without `SORTBY`, results are ordered by value ascending, with or without `SEARCH`, as in
  the Prometheus search API. To rank matches by relevance, pass `SORTBY score`; `score` sorts best first.
- `LIMIT` is between `1` and `1000`, and `100` when omitted.
- `SORTBY score DESC` and `SORTBY cardinality DESC` select the highest-ranked values before
  applying `LIMIT`. Equal scores or cardinalities are ordered by value ascending.
- A value's `cardinality` (reported with `INCLUDE_METADATA`, and ranked by `SORTBY cardinality`) is the number of
  series carrying it: of every series in the database without `FILTER`, and of the selected series with `FILTER`
  (and `FILTER_BY_RANGE`). In cluster mode it is summed over the shards.
- On standalone servers, a search that would read many index entries runs on a bounded pool of
  background workers, shared with `TS.OUTLIERS`, and gives the index back to writers between
  batches. Small searches, and any search inside `MULTI`, a script or a module call, run inline.
  A background search is not a snapshot: it can observe changes made while it runs. When the
  workers' queue is full, the search fails with `TSDB: label search: too many queued jobs (limit 256)`.

#### Return

Map reply with the following fields:

- `results`: the matching label values; with `INCLUDE_METADATA`, each is `[value, score, cardinality]`.
- `has_more`: whether more results are available.
- `next_cursor`: present when `has_more` is `true` and the results are ordered by value or score. Pass it as
  `TS.LABELVALUES CURSOR next_cursor` for the next page.

#### Error

Return an error reply in the following cases:

- No label name is given — wrong number of arguments.
- An unknown option — `TSDB: unrecognized argument '<arg>'`.
- `SEARCH` is given twice — `TSDB: SEARCH may be given only once`; an invalid expression is refused with a `TSDB:`
  error naming the problem.
- `THRESHOLD` is not a whole number in `[0, 100]` — `TSDB: THRESHOLD must be a whole number in [0..100]`.
- An unknown `ALGORITHM` — `Unknown search algorithm: <name>`.
- An unknown `SORTBY` key — `TSDB: SORTBY must be value, score, or cardinality`; `SORTBY score ASC` —
  `TSDB: SORTBY score ASC is not supported`.
- `LIMIT` is not a whole number in `[1, 1000]` — `TSDB: invalid LIMIT value`.
- `FILTER` with no selector, or only negative or unbounded selectors —
  `TSDB: please provide at least one matcher`; a selector that does not parse — the parser's
  error, as on `TS.QUERYINDEX`.
- `FILTER_BY_RANGE` without `FILTER` — `TSDB: at least one FILTER is required when filtering by date range`.
- `LOCAL` and `HASHTAG` both given — `TSDB: LOCAL and HASHTAG are mutually exclusive`.
- The caller cannot read every key — a permissions error.
- A cursor that cannot be decoded — `TSDB: invalid cursor`; `CURSOR` with other options —
  `TSDB: CURSOR must be the only argument`; a cursor from another command —
  `TSDB: the cursor belongs to another command`.

#### Examples

This example queries for all values of the `job` label:
```
TS.LABELVALUES job HASHTAG tenant-a FILTER service=api
```
```
1) "results"
2) 1) "node"
   2) "prometheus"
3) "has_more"
4) (integer) 0
```
