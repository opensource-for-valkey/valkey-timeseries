### TS.LABELVALUES

#### Syntax

```
TS.LABELVALUES label
  [FILTER_BY_RANGE [NOT] fromTimestamp toTimestamp]
  [SEARCH term [term ...] | SEARCH_EXPR expression]
  [FUZZY_THRESHOLD threshold]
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
have data in the date range [`fromTimestamp` .. `toTimestamp`]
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

- `SEARCH` terms are ORed together. A request may carry at most 32 terms, counting every `SEARCH`; more fail with
  `TSDB: too many SEARCH terms (maximum 32)`. `SEARCH` reads terms up to the next keyword, but its first term is
  always a term: `SEARCH algorithm` searches for `algorithm`. To search for a keyword after another term, give it its
  own `SEARCH`, as in `SEARCH cpu SEARCH limit`.
- `SEARCH_EXPR` takes one boolean search expression in place of `SEARCH` terms (the two are mutually exclusive):
  terms combined with `AND`, `OR`, `NOT` and parentheses, for example `"cpu AND NOT (idle OR steal)"`. `NOT` binds
  tighter than `AND`, which binds tighter than `OR`. Operators are case-insensitive; a double-quoted term such as
  `"and"` is searched for literally. Positive terms match as `SEARCH` terms do, honouring `ALGORITHM`,
  `FUZZY_THRESHOLD` and `IGNORE_CASE`; negated terms match as plain substrings. Every accepting path must require a
  positive term, so `NOT cpu` alone is refused. A match scores the best mean of its positive terms' scores. An
  expression is limited to 4096 bytes, 32 terms and 16 levels of nesting. An empty expression is no
  expression, as in Prometheus. See
  [Boolean Search Expressions](../topics/label-discovery.md#3-boolean-search-expressions).
- `ALGORITHM` accepts `subsequence`, `jarowinkler`, `substring` and
  `substring_left`. Defaults to `subsequence`.
- `FUZZY_THRESHOLD` is a whole percentage in `[0, 100]` and defaults to `0`; a threshold of `N` requires a fuzzy
  score of at least `N / 100`, and scores stay in `[0.0, 1.0]`. With `jarowinkler`, a value that contains a term
  always matches, and a threshold above `0` also accepts values whose Jaro-Winkler similarity to the term reaches
  it. With `subsequence`, a value that starts with a term always matches, and others must contain the term's
  characters in order and score at least the threshold. `substring` and `substring_left` accept only values that
  contain a term and ignore the threshold: with `substring` every match scores `1.0`, and with `substring_left` a
  value that starts with the term scores `1.0`, falling to `0.1` for one that ends with it. Position is relative to
  the value's length, so for `foo`, `xxfoo____` (`0.7`) outranks `xfoo` (`0.1`). A
  threshold of `100` is not an exact match. See
  [Label and Metric Discovery](../topics/label-discovery.md).
- Without `SORTBY`, results are ordered by value ascending, with or without `SEARCH` or `SEARCH_EXPR`, as in
  the Prometheus search API. To rank matches by relevance, pass `SORTBY score`; `score` sorts best first.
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

- Invalid options.
- TODO.

#### Examples

This example queries for all label mut values for the job label:
```
TS.LABELVALUES job HASHTAG tenant-a FILTER service=api
```
```json
{
   "status" : "success",
   "data" : [
      "node",
      "prometheus"
   ]
}
```
