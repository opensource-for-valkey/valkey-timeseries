# Label and Metric Discovery

## Overview

As time-series datasets grow in cardinality and complexity, finding the right metrics and labels can become a challenge.
Traditional approaches often force client applications (such as UI dashboards or autocomplete widgets) to download
large, unfiltered datasets just to find a few relevant label names or values. This results in slow load times, high
bandwidth consumption, and degraded user experiences.

Valkey TimeSeries provides a set of discovery commands—`TS.METRICNAMES`, `TS.LABELNAMES`, and `TS.LABELVALUES`—designed
specifically to solve these problems. Inspired by the need for better high-cardinality exploration in modern
observability platforms, these commands push filtering, fuzzy matching, and sorting down to the server. For the
motivation behind these features, see the CNCF talk
[Finding the Right Metric Among Millions of Series](https://www.youtube.com/watch?v=nbh1isvGkQk) by Ismail Simsek and
Arve Knudsen.

This can drastically improve DX by allowing users and UI components to find exactly what they need instantly, without
transferring unnecessary data over the network.

## The Discovery Commands

Valkey TimeSeries offers three primary commands for metadata discovery:

1. **`TS.METRICNAMES`**: Searches for metric names (i.e., the `__name__` label).
2. **`TS.LABELNAMES`**: Searches for all available label keys across your series.
3. **`TS.LABELVALUES`**: Searches for all available values for a specific label key.

All three commands share a common set of search, filtering, and sorting capabilities.

## Key Features

### 1. Server-Side Filtering and Limits

Instead of returning every label in the database, you can restrict your search space using series selectors (the
`FILTER` argument) and time ranges (`FILTER_BY_RANGE`). You can also cap the number of results returned using `LIMIT`.
This eliminates the need to download unnecessary label data to the client just to populate a dropdown menu.

### 2. Fuzzy Matching and Typo Tolerance

The `SEARCH` argument takes one or more search terms, and a value matches if it matches any of them. Matching is
fuzzy by default: without `ALGORITHM`, terms match by `subsequence`, as in the Prometheus search API. Choose
`jarowinkler` instead with `ALGORITHM` (`fuzz_alg` in the Prometheus API), or `substring` or `substring_left` for plain
"contains" matching, and tune how strict a fuzzy match should be with `FUZZY_THRESHOLD`. Users frequently mistype metric names or only remember
parts of a label (e.g., typing "mem" when searching for "memory_usage"). Fuzzy matching provides highly relevant
autocomplete suggestions instantly.

`SEARCH` reads terms up to the next keyword, such as `ALGORITHM` or `LIMIT`, but the first argument after it is always a
term, so `SEARCH algorithm` searches for `algorithm`. To search for a keyword after another term, give it its own
`SEARCH`: `SEARCH cpu SEARCH limit` searches for `cpu` or `limit`.

A request may carry at most 32 `SEARCH` terms, counting every `SEARCH` keyword in it. To require or exclude terms
rather than accept any of them, use a [boolean search expression](#3-boolean-search-expressions) instead.

#### Supported Algorithms

* **Subsequence (`subsequence`, the default)**: Matches results where the search term exists as a subsequence (the
  characters appear in the target string in the same relative order, but not necessarily contiguously). For example,
  searching `nde` would match `node`. This is useful for "fuzzy" shorthand typing. At the default threshold of `0` it
  is permissive: `cpu` also matches `c_p_u_total`. Raise `FUZZY_THRESHOLD` to prefer contiguous matches.
* **Jaro-Winkler (`jarowinkler`)**: Specifically designed for short strings like names and labels. It measures the edit
  distance between strings, giving more weight to strings that match from the beginning. This is ideal for handling
  typos or character transpositions. At the default threshold of `0` it matches only values that contain the term.
* **Substring (`substring`, `substring_left`)**: Not fuzzy at all: a value matches only if it contains the term. These
  suit callers that know the text they want, such as agents exploring an unfamiliar dataset, better than fuzzy
  matching does. `substring` scores every match `1.0`. `substring_left` scores a value that starts with the term `1.0`
  and one that contains it further right less, relative to the value's length (see below), so with `SORTBY score`
  prefix matches come first. Without `SORTBY`, results are ordered by value, as for every algorithm.

How a term matches depends on the algorithm and on `FUZZY_THRESHOLD`, a whole percentage from `0` to `100` (default
`0`), as in the Prometheus search API. Scores are always between `0.0` and `1.0`, and a threshold of `N` requires a
fuzzy score of at least `N / 100`: `80` requires `0.8`.

* `jarowinkler`: a value that contains the term always matches, scoring by position: `1.0` when it starts with the
  term, falling linearly to `0.1` when it ends with it. The score is `1 − 0.9 × p / (n − m)`, where `p` is the offset
  at which the term starts and `n` and `m` are the lengths of the value and the term, in characters. Position is
  relative to the room the value leaves after the term, not absolute: for `foo`, `xfoo` scores `0.1` (the term ends
  the value) while `xxfoo____` scores `0.7`, so the later absolute match ranks higher. With a threshold above `0`, a
  value that does not contain the term also matches when its Jaro-Winkler similarity to the term is at least the
  threshold, and scores that similarity. At `0`, only values that contain the term match.
* `subsequence`: a value that starts with the term always matches, scoring `1.0`. Any other value must contain the
  term's characters in order and have a subsequence score of at least the threshold. At `0`, any such value matches.
* `substring`: a value matches only if it contains the term, and every match scores `1.0`. The threshold is ignored.
* `substring_left`: a value matches only if it contains the term, scoring by position as `jarowinkler` scores a value
  that contains the term: `1.0` when it starts with the term, down to `0.1` when it ends with it, relative to the
  value's length. The threshold is ignored, so `substring_left` matches as `jarowinkler` does at `0` at any threshold.

The threshold only narrows the fuzzy matches. `100` is not an exact match: a value that contains the term
(`jarowinkler`) or starts with it (`subsequence`) matches at any threshold. A threshold that is not a whole number in
that range, such as `0.8` or `101`, fails with `TSDB: FUZZY_THRESHOLD must be a whole number in [0..100]`.

### 3. Boolean Search Expressions

`SEARCH_EXPR` takes one expression in place of `SEARCH` terms. It combines terms with `AND`, `OR`, `NOT` and
parentheses, so a single request can require several terms and exclude others:

```text
TS.METRICNAMES SEARCH_EXPR "cpu AND NOT (idle OR steal)"
```

This returns metric names that match `cpu` but contain neither `idle` nor `steal`, such as `node_cpu_seconds_total`,
while leaving out `node_cpu_idle_seconds`. With the default `subsequence` algorithm, `cpu` need not be contiguous, so
`compute_usage_total` matches too. Add `ALGORITHM substring` to match only names that contain `cpu`.

#### Syntax

* `NOT` binds more tightly than `AND`, which binds more tightly than `OR`: `a OR b AND NOT c` means `a OR (b AND (NOT
  c))`. Use parentheses to group terms differently.
* Operators are case-insensitive: `and`, `And` and `AND` are the same operator.
* Every pair of terms needs an operator between them. There is no implied `AND`, so `cpu idle` is an error; write
  `cpu AND idle`.
* Quote a term to search for text that would otherwise be read as an operator or split at a space, such as `"and"` or
  `"node cpu"`. Inside quotes, `\"` and `\\` are the only escapes.
* The whole expression is a single command argument, so quote it as your client requires, as in the example above.

#### Matching

* Positive terms match the way `SEARCH` terms do, honouring `ALGORITHM`, `FUZZY_THRESHOLD` and `IGNORE_CASE`.
* Negated terms match as plain substrings, honouring `IGNORE_CASE` only. A fuzzy `NOT` would also exclude values that
  merely resemble the term.
* Every way an expression can accept a value must require at least one positive term. An expression that could accept
  a value on negations alone is refused, for example `NOT cpu` or `cpu OR NOT idle`.

#### Scoring

A match scores the mean of the scores of the positive terms it matched. When an `OR` leaves more than one way to
match, the value gets the best of those means. Negated terms do not contribute to the score.

#### Limits and errors

* An expression is limited to 4096 bytes, 32 terms and 16 levels of nesting, where each `NOT` and each parenthesised
  group adds one level.
* `SEARCH` and `SEARCH_EXPR` are mutually exclusive, and `SEARCH_EXPR` may be given only once.
* An empty expression, `SEARCH_EXPR ""`, is treated as no expression at all, as in the Prometheus search API: the
  request is not filtered by a search, or is filtered by its `SEARCH` terms if it has any. An expression of only
  spaces is an error.
* An invalid expression fails with an error that starts with `TSDB: search expression:` and gives the byte position of
  the problem, for example `TSDB: search expression: unterminated quoted term at position 4`.
* In a cluster, the coordinator checks the expression before fanning out, so an invalid expression fails once instead
  of on every shard.

### 4. Relevance Sorting

Results can be sorted alphabetically (`value`), by occurrence (`cardinality`), or by how well they matched the search
terms (`score`). Without `SORTBY`, every request sorts by `value`, ascending, even one with `SEARCH` or
`SEARCH_EXPR`, as in the Prometheus search API. Pass `SORTBY score` to put the best matches first.
When building drill-down menus or autocomplete fields, the most relevant or most frequently used labels should appear at
the top, so ask for `score` or `cardinality` explicitly.

### 5. Rich Metadata

By including the `INCLUDE_METADATA` flag, the commands return not just the string names, but also the relevance
`score` and the `cardinality` (the number of times that label/value appears).
UI clients and AI/ML query assistants can use this metadata to make informed decisions about which queries to run next
or how to render exploration paths.

### 6. Paging with Cursors

When a page has more results (`has_more` is `true`) and is ordered by value or by score, the reply also carries
`next_cursor`. Send it back as the only option to get the next page:

```text
TS.LABELVALUES instance SEARCH api LIMIT 100
TS.LABELVALUES CURSOR eyJ2IjoxLCJjbWQiOiJsYWJlbF92YWx1ZXMiLC...
```

A page from a cursor has the same form as the first, with its own `next_cursor` until the last page, which has none.

- The cursor holds every option of the search, including the label of `TS.LABELVALUES`, `FILTER`, `HASHTAG` and
  `LOCAL`, and the last result of its page: the value, and under `SORTBY score` also its exact score. A page
  resumes after that point, so a cursor stays valid as the data changes. A value added before the resume point is
  not seen; one added after it is.
- `FILTER_BY_RANGE` is resolved once, when the first page is read: every page covers the same time range.
- `CURSOR` must be the only option. A cursor belongs to the command that issued it; another command refuses it.
- The cursor is base64url JSON, not signed. The server checks each of its fields as it checks a fresh request, and
  refuses unknown fields, so a cursor cannot ask for more than the request it stands for. It is at most 16384
  bytes; a page whose cursor would be longer has none.
- `SORTBY cardinality` has no cursor: a series count changes with every write, so it cannot mark a fixed place.
- For `TS.LABELVALUES`, `CURSOR` takes the place of the label: `TS.LABELVALUES CURSOR c` reads a cursor, but
  `TS.LABELVALUES CURSOR` alone, or followed by an option such as `LIMIT 5`, still reads a label named `CURSOR`.
- In cluster mode, any node can continue a cursor. Each shard resumes after the same point, so a cursor also
  reaches values beyond the 1000 a shard returns for one page. The exception is a cursor from a `LOCAL` search,
  which read only the node that received it: only that node continues it, and other nodes refuse it with
  `TSDB: a LOCAL cursor continues only on the node that issued it`.

### 7. Cluster-Aware Fanout

In a Valkey cluster, these commands automatically fan out to all nodes. The coordinator node merges the results,
recalculates global cardinalities, and applies the final sorts and limits before returning a unified response to the
client.

## Command Syntax Summary

All discovery commands share a similar syntax profile:

```text
TS.<COMMAND> [label]
  [SEARCH term [term ...] | SEARCH_EXPR expression]
  [FUZZY_THRESHOLD threshold]
  [ALGORITHM subsequence|jarowinkler|substring|substring_left]
  [IGNORE_CASE]
  [INCLUDE_METADATA]
  [SORTBY <value|score|cardinality> [ASC|DESC]]
  [FILTER_BY_RANGE [NOT] fromTimestamp toTimestamp]
  [LIMIT limit]
  [FILTER selector ...]

TS.<COMMAND> CURSOR cursor
```

*(Note: `TS.LABELVALUES` requires a `label` name as its first argument, except with `CURSOR`).*

## Practical Examples

### Autocomplete for a Metric Name

A user is typing "cpu" into an explorer UI. You want to provide the top 5 closest matching metric names,
case-insensitively, sorting the best matches first:

```text
TS.METRICNAMES SEARCH cpu IGNORE_CASE ALGORITHM jarowinkler SORTBY score DESC LIMIT 5
```

### Excluding Noise with a Boolean Expression

A user wants CPU metrics but not the idle or steal counters, which would otherwise fill much of the list. The
expression requires names that contain `cpu` and excludes both, case-insensitively. `ALGORITHM substring`
keeps `cpu` contiguous; the default `subsequence` would also accept names such as `compute_usage_total`:

```text
TS.METRICNAMES SEARCH_EXPR "cpu AND NOT (idle OR steal)" ALGORITHM substring IGNORE_CASE LIMIT 20
```

### Drill-down by Environment

You want to see all the different regions where your `api_server` is running, but only for the `production` environment:

```text
TS.LABELVALUES region FILTER service=api_server env=production
```

### Finding High-Cardinality Labels

You want to find the most frequently used label names in your dataset to understand your cardinality distribution,
including the exact counts (`INCLUDE_METADATA`):

```text
TS.LABELNAMES INCLUDE_METADATA SORTBY cardinality DESC LIMIT 10
```