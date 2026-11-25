# Keyshift

Keyshift is a Rust project for an in-memory Redis-compatible cluster. The
planned Tokio cluster has separate storage nodes, routers and one coordinator,
with key placement on a consistent hash ring. Clients will use RESP2 via
unmodified `redis-cli`.

The shared library implements ring placement, RESP2 request framing and reply
encoding, and local Redis data commands. There are no runnable cluster
processes yet.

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

## Ring placement

`src/ring.rs` builds an immutable ring from unique, nonempty, case-sensitive
node IDs and a positive vnode count per node. IDs identify nodes independently
of address resolution. Keep each surviving node's ID and count unchanged when
adding or removing another node; its vnode positions then stay fixed.

A key's position is seed-0 64-bit XXH3 of its raw bytes. Vnode positions use
seed-0 XXH3 of the node ID's UTF-8 bytes followed by the zero-based vnode
ordinal as four big-endian bytes. If positions collide, the smallest
`(node ID, ordinal)` wins at that point. Rebuilding the ring after a removal
can reveal a previously shadowed vnode.

Lookup takes the first vnode at or clockwise from the key position, wrapping
to the first point as needed. Each point covers `(previous, point]`; a single
point covers the whole ring, and an empty ring returns no owner. The ownership
diff partitions the ring at the vnode positions from both views and returns
only intervals where the owner changes. With unchanged survivor configs, a
join can move keys only to the joiner; a removal can move keys only from the
leaver. The diff describes placement, not permission to serve or a transfer of
data.

## Mini 2 starting point

[Keyper, the Mini 2 submission](https://github.com/K-Planky/keyper/tree/ac9b59d1f6c3424bfff8a08cae28e344430d1539),
provided the RESP2 codec and framing tests adapted in `src/resp.rs` and
its tests, and informed the byte-keyed map and deque-backed lists in
`src/store.rs`. Keyshift does not require a Keyper checkout or the course
reference server.

## Local data and RESP2

The codec accepts arrays of non-null bulk strings, up to 1,024 arguments,
8 MiB per bulk string and 16 MiB per request (including framing). Keys and
values may be empty or contain arbitrary bytes. `src/command.rs` validates
`GET`, bare `SET`, `LPUSH`, `RPUSH`, `LLEN`, inclusive `LRANGE` with negative
indices, and `EXISTS` (including repeated keys) before dispatch.
`src/store.rs` only executes local operations; network callers must check
serving rights for every key before access. No storage listener is exposed.
`PING` and `SELECT` will be router-local. The data commands follow the
[Redis command reference](https://redis.io/docs/latest/commands/).

## Where AI got it wrong

The initial RESP2 adaptation waited for both bytes of the bulk terminator
before validating either. A loopback test sent a complete payload followed
by `x` instead of `\r` and kept the connection open. The test timed out:
the decoder was waiting for another byte even though the request was
already invalid. It now checks `\r` before reading `\n`; the test verifies
immediate rejection and still distinguishes a valid but truncated prefix.

## Scope

The cluster will support live joins and drains, protect acknowledged writes
across a move, and prevent two nodes from serving the same key. Reads during
a move may be stale; linearizability is not a goal. The failure model assumes
no process crashes and eventual message delivery, with slow messages and
paused routers allowed. Replication, persistence and crash recovery are out
of scope.
