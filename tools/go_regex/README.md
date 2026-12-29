# Label regexes against Go

`=~` and `!~` promise [RE2 syntax as Go reads it](../../docs/topics/filter-syntax.md#regular-expression-syntax),
because Prometheus runs label patterns through Go's `regexp` package. The module runs Rust's regex
engine, so [`src/labels/regex.rs`](../../src/labels/regex.rs) translates one syntax to the other.
This directory checks the translation against real Go, as [`tests/compat`](../../tests/compat/README.md)
checks replies against a real Redis.

## How it works

| Piece | Role |
|---|---|
| `main.go` | asks Go which of a list of values each pattern matches, anchored as Prometheus does |
| `src/labels/fixtures/go_regex.txt` | Go's recorded answers. Generated: never edit it by hand |
| `test_answers_are_gos` in `src/labels/regex.rs` | compares the compiled regex and the matcher that queries use, for `=~` and `!~`, with the record. Runs in `cargo test`, needs no Go |
| CI job `go-regex-answers` | regenerates the record with the Go version in `go.mod` and fails if it changed |

The first line of the record is the list of values. Each other line is a pattern, a tab, and a hex
bit mask of the values it matches (bit 0 is the first value), or `error` if Go rejects the pattern.

## Regenerating the record

Needs the Go version in `go.mod`, which the CI job uses too. From the repository root:

```sh
go run -C tools/go_regex . > src/labels/fixtures/go_regex.txt
cargo test --features enable-system-alloc --lib labels::regex
```

## Common changes

- **A pattern was read wrongly.** Add it to `extra` in `main.go`, regenerate, see the test fail, then
  fix the translator. If no value tells the right reading from the wrong one, add a value too (at
  most 64: the mask is 64 bits).
- **The translator handles a new construct.** Add its shortest piece to `tokens`. Every pair of tokens
  is tried, bare and inside `[...]`.
- **A new Go version.** Change it in `go.mod` and regenerate in the same pull request. Say
  in it which answers moved; a new Unicode version can move `\p{...}`.

## When the module and Go differ

Fix the translator. If the difference is intended, add the pattern to `rejected_here` in the test and
its kind to `docs/topics/filter-syntax.md`. The test holds that list to two rules:

- It only takes patterns that Go accepts and the module rejects: the client sees an error. A pattern
  that matches other values than in Go can not be listed, because it would select the wrong series,
  and `TS.MDEL` deletes what it selects.
- An entry that no longer differs, or that the record does not hold, fails the test. Remove it.

A pattern that Go rejects must be rejected too. The one exception is `extensions` in the test: property
names that only Rust has. Document any new one in `docs/topics/filter-syntax.md`.

Do not add a value that only a recent Unicode version assigns: Go and `regex-syntax` follow different
versions, so `\p{...}` can differ on it. No translation can fix that.

## A wider check

Run this after a larger change to the translator. It tries every sequence of three tokens (about
87,000 patterns, one minute) and is too large to check in:

```sh
go run -C tools/go_regex . -depth 3 > src/labels/fixtures/go_regex.txt
cargo test --features enable-system-alloc --lib labels::regex
git checkout src/labels/fixtures/go_regex.txt
```

Add each pattern it finds to `extra`.
