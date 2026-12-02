# Agent instructions for redb

This file tells coding agents how to work productively in this repository.

## Setup

`just` is required.
Several of the justfile targets need rootless Podman. Their Rust toolchain and Linux build
dependencies are installed in the sandbox image automatically. Other recipes
run on the host and may require their corresponding Rust tools, targets, and
system packages locally.

The CI workflow pins specific versions; prefer those versions if you hit incompatibilities. See
`.github/workflows/ci.yml` for the exact list CI uses.

Python tests (`just test_py`) additionally need `maturin` and Python; only
install these if you are touching `crates/redb-python`.

## Before completing a task

**Always run `just test` and confirm it passes before telling the user you are done with a code change --
this is NOT necessary for non-code changes or when generating a report or analysis that did not involve committing a change.**
This target runs `cargo deny check licenses` during network-enabled dependency
preparation, then disables networking and runs `cargo fmt --check`,
`cargo clippy --all-targets --all-features`, and `cargo test --all-features` with
`RUST_BACKTRACE=1`. If any of those fail, fix the underlying issue — do not bypass
checks.

If you are touching workspace crates beyond the main `redb` crate, run
`just test_all` instead, which also builds and tests the full workspace.

## Style guide
- Comments should be brief and focus on important invariants, architectural details, or other
  long-term relevant information. They should not contain minor implementation details of the current
  commit.

## Git commits
1) git commits should use your human's name and email address for authorship. Add "Assisted-by:" and
   your agent name at the end of the commit message. In the same style as the
   [Linux Kernel's coding assistant guidelines](https://github.com/torvalds/linux/blob/master/Documentation/process/coding-assistants.rst).
   Do not add "Co-authored-by:" trailers naming an agent; CI rejects them.
2) Make one commit per feature / bug fix when opening a PR. Multiple commits or "fixup" commits are
   should not be merged to master.

## Release notes

Changes that are significant to users should be documented in `CHANGELOG.md`. Entries should be
brief and focus on the user-facing impact of the change, not on implementation details. For bugs
which are not present in a released version (i.e. they are only a regression on master), do not add
a changelog entry.

## Fuzzing

`just fuzz` runs the libFuzzer-based harness under `fuzz/` (`fuzz_redb`) with
`-max_len=10000` and no sanitizer. Use it (with an appropriate time limit) when
changing on-disk format, B-tree logic, transaction/savepoint code, or anything else
where corner cases matter. Related targets: `just fuzz_ci` (60s
smoke run), `just fuzz_coverage` (HTML coverage report).

`just fuzz_corruption` runs `fuzz_corruption`, which mutates the bytes of a committed database and
checks that opening it with `Builder::set_check_integrity_on_open(true)`, read-only and then
writable, calling `check_integrity()`, restoring its persistent savepoints, and reading and writing
after a successful repair return `Ok` or `Err` without panicking. Run it when changing repair,
`check_integrity()`, or any code that decodes bytes read from the file.

## Benchmarks

`just bench` runs `redb-bench`'s default benchmark (`redb_benchmark`). Pass a
different bench name to compare against other engines, e.g.
`just bench lmdb_benchmark`. `just bench_containerized` runs benchmarks inside
a memory-limited Docker container (see `Dockerfile.bench`).

The benchmarks are split across two crates. `redb-bench` holds the shared harness
(`src/lib.rs`: the `BenchDatabase` trait family, the workloads, and the redb
adapter) plus the benchmarks that only exercise redb. `redb-bench-compare` holds
the benchmarks that compare against other engines, and is the only crate that
depends on lmdb, RocksDB, fjall, or SQLite. Cargo builds every dev-dependency of
a package whenever any of its bench targets is built, so keeping those engines
out of `redb-bench` is what stops `cargo bench --bench redb_benchmark` from
compiling RocksDB's vendored C++ sources. Add new engine comparisons to
`redb-bench-compare`, not `redb-bench`.

## Design / architecture

The design doc lives at `docs/design.md` — read it before making non-trivial
changes to the storage format, transaction layer, or B-tree code. The main
crate source is in `src/`, additional workspace crates (bench harness, Python
bindings, derive macro) are under `crates/`, integration tests in `tests/`,
and fuzz targets in `fuzz/`.

## Other notes

- The repo enforces ASCII-only source: CI fails on non-ASCII characters in
  `*.rs` and `*.toml` files. Keep new code ASCII-only.
- `RUSTFLAGS=--deny warnings` is set in CI, so any new warning will break the
  build. Fix warnings rather than silencing them.
- The file format is stable; changes that affect on-disk layout require an
  upgrade path and usually a `CHANGELOG.md` entry.
