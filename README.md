# Keyshift

Keyshift is an in-memory Redis-compatible service built with Rust and Tokio. Clients connect to any router using RESP2. A coordinator manages the consistent hash ring; storage nodes hold the data and enforce ownership. You can add or drain a node without disconnecting clients or pausing the whole cluster.

## Prerequisites

- **Build:** [rustup](https://rustup.rs/) and a native linker. The repository pins Rust 1.99.0.
- **Local cluster:** Linux 5.3+ with `/proc` mounted, Python 3.9+, and `redis-cli` for the examples. Run commands from the repository root.
- **Black-box tests only:** install [`mrc-check`](https://github.com/cs-muic/goms-2026-t1-tools/tree/main/mrc-check) on your `PATH`.

## Quick start

```sh
cargo build --locked --release
./scripts/cluster.py start
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
```

The launcher starts two routers (6379, 6380), three storage nodes (7001–7003), and one coordinator (7000), all on loopback. Expect `epoch 1`, `change idle`, and zero keys on each node. Logs and PID files are in `run/`.

Write through one router and read through the other:

```sh
redis-cli -p 6379 SET greeting:5 hello
redis-cli -p 6380 GET greeting:5             # hello
redis-cli -p 6380 RPUSH tasks:1 first second
redis-cli -p 6379 LRANGE tasks:1 0 -1        # first, second
```

The client API supports `GET`, plain `SET`, `LPUSH`, `RPUSH`, `LRANGE`, `LLEN`, multi-key `EXISTS`, `PING`, and `SELECT 0`. Keys and values are binary-safe. Only database 0 exists. Listeners have no authentication or encryption; use a trusted network.

## Change membership

```sh
ctl() { ./target/release/cluster-ctl --coordinator 127.0.0.1:7000 "$@"; }
node=$(MRC_NODE_SEQ=1 ./scripts/cluster.py start-node)  # start empty; not yet a member
ctl add-node "$node"
ctl status                                   # epoch 2; extra-1 now owns both example keys
ctl remove-node "$node"
ctl status                                   # epoch 3; back to three members
redis-cli -p 6380 LRANGE tasks:1 0 -1        # still first, second
```

Only one change runs at a time. `status` shows its phase, range progress, and physical key counts (which may include staged copies). **Wait for `remove-node` to succeed before stopping a node.** Success means the data has moved and the node is safe to stop; the CLI does not terminate it. Use a fresh empty process for the next join.

Stop the local cluster with `./scripts/cluster.py stop`. This also stops nodes created by `start-node` and **discards all in-memory data**. For alternate ports and vnode counts (default: 128 per node), see `./scripts/cluster.py start --help`. For a guided live run, see [DEMO.md](DEMO.md).

## Run the checker

To install the tested checker revision and verify it is on your `PATH`:

```sh
cargo install --locked --git https://github.com/cs-muic/goms-2026-t1-tools.git \
  --rev c61a64f1c4a60bca14fe0a2e27ded21c0a670bf6 mrc-check
mrc-check --help
```

Start with the walkthrough cluster **stopped** and the release binaries built. The default schedule pauses the second router, adds a node while it is paused, resumes it, then drains a node under traffic.

```sh
(
  set -e
  ./scripts/cluster.py start
  trap './scripts/cluster.py stop' EXIT
  mrc-check run \
    --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
    --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003 \
    --start-node './scripts/cluster.py start-node' \
    --ctl './target/release/cluster-ctl --coordinator 127.0.0.1:7000' \
    --router-pid @run/router-6380.pid \
    --seed 11 --history run/checker.jsonl
  ./target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
)
```

Look for `PASS` and idle epoch 3. Inspect a saved history with `mrc-check check run/checker.jsonl`. To drive changes yourself, replace `--history run/checker.jsonl` with `--schedule '' --duration 90s --history run/checker-manual.jsonl`. Issue the membership commands in a second terminal while the workload runs. Do not mix manual changes with the default schedule.

If the checker targets a cluster already started by `scripts/demo start`, skip the launcher commands above. Use `--start-node './scripts/cluster.py --run-dir run/demo start-node'` and `--router-pid @run/demo/router-6380.pid`.

## How ownership moves

The ring hashes raw key bytes with 64-bit XXH3 (seed 0) and picks the first virtual node clockwise, wrapping at the end. Virtual node positions depend on the node ID and ordinal, not the cluster size. On a join, only ranges gained by the new node move; on a drain, only the departing node's ranges move.

A router's cached ring is a **routing hint, not permission to serve**. Storage checks its local grant on every read and write, even for an absent key. To move from epoch *E* to *E+1*, the coordinator prepares the new ring and hands off one changed range at a time:

1. **Fence and drain.** The donor refuses new commands for the range and waits for already admitted operations to finish locally. It does not wait for their replies to reach a router. Other ranges remain open.
2. **Copy.** The donor streams the frozen keys, preserving string bytes and list order. The receiver stages them without serving them. Neither side admits a command for the range during the copy.
3. **Activate and publish.** Only after the donor has drained and the complete image is acknowledged does the coordinator grant the receiver access. It publishes the new route for that range, then has the donor delete its copy. After all ranges are active and cleaned, it installs and commits the new ring.

Every write that finished on the donor is therefore in the receiver's starting state, even if its reply is still in flight. Later writes execute only on the receiver.

After an ownership refusal or a connection failure **before submission**, the router refreshes its view. It retries if the routing version advanced; otherwise it returns an error. A `Moving` refusal is the exception: the command did not execute, so the router can wait and retry even with the same view. It never replays a write with an unknown outcome: a late `RPUSH` reply must not become a second push. No handoff waits for routers to acknowledge the new view.

These guarantees assume no crashes and eventual message delivery. A moving key can stall for its range's transfer; unrelated keys do not wait on that fence. There is no fixed latency bound, linearizability guarantee, replication, persistence, or crash recovery.

## Experiment results

**Placement.** We wrote 8,192 distinct keys, added a fourth node, then drained one of the original three. Movement is the fraction of keys whose observed owner changed; the ideal equal-share move is 25% in either direction.

| Virtual nodes per member | Fullest / mean before join | Moved on join | Moved on drain |
| ---: | ---: | ---: | ---: |
| 1 | 2.432 | 0.92% | 12.67% |
| 10 | 1.053 | 27.44% | 29.59% |
| 100 | 1.021 | 26.35% | 24.23% |
| 1,000 | 1.032 | 25.52% | 24.17% |

One vnode moved few keys because the ring was skewed, not because placement was better. At 100 vnodes, the fullest node held just 2.1% more than the mean. On the same keys, `hash % N` moved 74.54% on join and 75.27% on drain.

**Live join latency.** With 128 vnodes per member, eight clients per group repeatedly read 4 KiB values through one router. The table shows median run percentiles across three loopback runs. The join took 146–149 ms; its effect was concentrated in the tail for moving keys.

| GET latency (ms) | Baseline p50 | Baseline p99 | During join p50 | During join p99 |
| --- | ---: | ---: | ---: | ---: |
| Moving keys | 0.755 | 1.115 | 0.606 | 12.586 |
| Unchanged keys | 0.754 | 1.111 | 0.572 | 0.968 |

**Router throughput.** With 16 clients, one hot 1 KiB value, and no pipelining, direct Micro-Redis served 189.8k SET/s and 186.6k GET/s. One Keyshift router and one storage node served 25.6k SET/s and 27.0k GET/s (86.5% and 85.5% lower, three-run medians). This is an end-to-end comparison, not an isolated router benchmark: Keyshift opens an internal TCP connection and waits for readiness on every request, and the storage implementations differ.

![Moving and unchanged key latency during a join, and direct versus routed throughput](benchmarks/performance.svg)

[Reproduce the measurements](benchmarks/README.md) for all four experiments.

## Development checks

```sh
cargo build --locked
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

For launcher and cleanup checks, build with `cargo build --locked --release` and run `python3 tests/operator_smoke.py` with ports 6379–6380 and 7000–7005 free.

## Where AI got it wrong

The first router retry implementation treated “same address” as “same routing view.” A [TCP regression test](tests/cluster_tcp/remove.rs) delayed a router's refresh until a join and drain had moved a list away and back. The original owner was correct again, but the router returned an error instead of retrying the refused push. The fix compares routing versions rather than addresses. The test reads the list through both routers and checks the retried item appears exactly once.
