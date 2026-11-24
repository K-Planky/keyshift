# Keyshift

Keyshift is a Rust project for an in-memory Redis-compatible cluster. The
planned Tokio cluster has separate storage nodes, routers and one coordinator,
with key placement on a consistent hash ring. Clients will use RESP2 via
unmodified `redis-cli`.

This baseline contains only the shared library target and build configuration.
It has no cluster processes, Redis commands or behavior tests yet.

## Prerequisites

- [rustup](https://rustup.rs/) and a native linker. The repository pins stable
  Rust **1.99.0**, including Cargo, rustfmt and Clippy. Run Cargo from the
  repository root to use that pin.
- For cluster testing once the processes are available: `redis-cli` and the
  course's [`mrc-check`](https://github.com/cs-muic/goms-2026-t1-tools/tree/main/mrc-check).
  Follow the checker's README to build or install it separately. Neither tool is
  required for the Cargo checks below.

## Development

```sh
cargo build --locked
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

Keyshift is one Cargo package. Shared placement, framing and cluster logic
belong in the library (`src/lib.rs` and its modules). The storage node, router,
coordinator and `cluster-ctl` will get separate entry points in `src/bin/` as
they are implemented. Keep the entry points focused on configuration and
process startup. Keep `Cargo.lock` in Git and keep build outputs (`target/`)
and local runtime files (`run/`) out of Git.

Keep keys and values as bytes, validate inputs at protocol and configuration
boundaries, and return explicit errors with enough context to diagnose failures
without logging raw keys or values. Put unit tests next to their modules and
integration tests for public behavior in `tests/`. Use real TCP for
cross-process checks.

## Mini 2 starting point

[Keyper, the Mini 2 submission](https://github.com/K-Planky/keyper/tree/ac9b59d1f6c3424bfff8a08cae28e344430d1539),
has a self-contained binary-safe RESP2 request reader and reply encoder in
`src/resp.rs`. Adapt that module and its framing tests for the router. Use
Keyper's byte-keyed map and deque-backed lists as a reference for the new local
store, including push ordering and counting repeated keys in `EXISTS`.
Keyper already covers bare `SET`, `GET`, `LPUSH`, `RPUSH`, `LLEN` and
`EXISTS`; implement `LRANGE` against the
[Redis command reference](https://redis.io/docs/latest/commands/lrange/).
Do not carry over Mini 2's process-wide state owner, transactions, scripting,
blocking pops, pipelining or multiple databases. Keyshift does not require
a Keyper checkout or the course reference server.

## Scope

The cluster will support live joins and drains, protect acknowledged writes
across a move, and prevent two nodes from serving the same key. Reads during
a move may be stale; linearizability is not a goal. The failure model assumes
no process crashes and eventual message delivery, with slow messages and
paused routers allowed. Replication, persistence and crash recovery are out
of scope.
