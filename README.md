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

## Proposed ownership and migration protocol

This is the design for the cluster processes, not behavior implemented by the
current library. The coordinator serializes changes and computes disjoint
`Ring::changes_to` intervals from committed epoch `E` to pending epoch `E+1`.
It bootstraps a nonempty ring on empty nodes and publishes the initial view
only after those nodes acknowledge their grants. Uninitialized nodes cannot
serve. A join needs a reachable, empty node without serving grants; a drain
needs a remaining owner. Invalid and overlapping requests have no effect.

### Placement is not permission

A router's view tells it where to *try*. At the storage node, hash each key
(including one that does not exist) and check the **local serving grant** before
any data access. The installed ring grants its owner each interval by default;
explicit per-range fences and activations override that default during a move.
Preparing `E+1` changes no grants. A data request carries the router's chosen
epoch for diagnostics, not as authority: a stale epoch is harmless if the node
still serves the key, and a matching epoch is no excuse to serve a fenced or
staged range. For `EXISTS`, the router sums guarded single-key counts, including
repeated keys, without promising a multi-key snapshot.

### Move one interval at a time

1. **Prepare.** Install the same pending view on old and new participants,
   including the exact donor/receiver pairs. The coordinator advances ranges in
   diff order. Range messages name the pending epoch, exact interval and
   participants. Reject out-of-phase control messages: a late prepare, install
   or finalize cannot reopen a fence, reinstall data over a serving copy, or
   move the epoch backward.
2. **Fence the donor.** Checking the grant and registering an admitted command
   are atomic with respect to closing the fence. Execute local operations on
   each key serially. A command admitted before the fence remains registered
   until it finishes its local operation and captures its reply; commands
   checking after the fence are refused before execution. The donor
   acknowledges the fence after admitted operations on that interval finish,
   not after their replies reach the routers. The fence stays closed for the
   rest of the change.
3. **Stage the image.** Stream the frozen interval from donor to receiver.
   Include every key present once draining finishes, exact string bytes, and
   every list item in order. The receiver acknowledges a complete image
   (including an empty one); partial or complete staged data is invisible to
   commands until activation. Stream bounded binary records rather than
   requiring a whole range or arbitrarily long list to fit in one client frame.
4. **Activate, publish, clean up.** Only after both the drained-fence and
   complete-image acknowledgements may the coordinator tell the receiver to
   activate. The staged image becomes live atomically with granting admission
   at the receiver. Once it acknowledges activation, the coordinator advertises
   that interval at its new owner and tells the donor to delete its frozen
   copy. Deletion is not a grant change. Repeat for the next interval. Once
   all intervals are active and donor cleanup is acknowledged, install the
   final ring on all participants (including the leaver, if any). Fold the
   overrides into the base view without changing who serves. After those
   acknowledgements the coordinator publishes committed `E+1` and the CLI can
   report success. A drained node then owns and holds no keys.

For a key moving from A to B, “finish” below means a previously admitted local
operation may complete, not that its reply must already be on the wire:

| Phase | A (donor) | B (receiver) | Where a fresh routing view sends the key |
| --- | --- | --- | --- |
| Prepared, even if only B knows `E+1` yet | Admit and execute | Refuse | A |
| Fenced, admitted operations draining | Finish admitted only; refuse new | Refuse | A |
| Drained; image in transit or staged | Refuse, even with data and epoch `E` | Refuse, even with image and epoch `E+1` | A |
| Activated, acknowledgement not yet published | Refuse | Admit and execute | A |
| Range advertised; cleanup or finalization underway | Refuse | Admit and execute | B |
| `E+1` committed | Refuse if still running | Admit and execute | B |

No activation can overlap donor execution. The receiver starts from the
complete state left by the last admitted donor operation on each key. Later
writes run only on the receiver. A write reply is produced only after local
execution and can arrive after cutover without losing the write. For lists,
this preserves the order and multiplicity of pushes, not just the length.

The coordinator can expose a coherent routing snapshot as the committed ring
plus the pending ring and the ready prefix of ordered changed intervals. Only
that prefix routes to the pending owners. Routers cache their own snapshots and
never replace one with an older `(committed epoch, ready prefix length)`.
Keep routing and status available while waiting on transfer RPCs. The fence
covers a diff interval, not a node or all ranges in the change. Track admitted
operations by hash so the fence can wait only for those in its interval. Index
stored keys by hash (with raw keys distinguishing collisions) so the copy and
cleanup need not scan unrelated data. Stage and clean up in bounded batches;
activation should open a gate, not copy data under a shared lock. Keep shared
admission/index sections short; never hold a shared guard while waiting for
commands to drain, streaming, or waiting on TCP. Use independent exchanges for
unrelated requests so a slow moving-key reply cannot block traffic to the same
node. Freeze-and-copy stalls only that interval, but a large list, skewed
interval, or slow link can stretch the stall. Small vnode intervals help, but
there is no fixed latency bound. Measure both moving and unaffected keys.

### TCP and retry rules

Clients speak RESP2 to routers; control and guarded data exchanges use a
small typed, framed protocol on trusted internal TCP endpoints. A storage
response is either the command's Redis reply (including Redis errors) or a
separate `NotServing` refusal, which guarantees the command did not execute.
On refusal, fetch a routing snapshot and try the indicated owner again. If the
range is still frozen, back off briefly and refresh again. A connection failure
before submission (such as a stopped leaver's address) also permits a refresh
and retry. Once a request may have reached a node, wait for its reply: slowness
or a timeout is not permission to replay it. An unexpected transport failure
with no definitive reply is an unknown outcome, not a redirect or success.
Likewise, a missing control acknowledgement does not advance a phase; on an
unexpected transfer failure after fencing, report the phase and leave the
change incomplete (no new membership change) rather than reopening the donor
or discarding the image. Include the epoch, phase and peer in diagnostics,
not the raw keys or values.

Use one data RPC per internal TCP connection. The router sends only
once an accepted handler signals it is ready, so a connection closed before
that signal has submitted nothing. Removing a node does not terminate it or
wait for routers. On orderly shutdown, stop accepting connections and let
ready handlers finish their exchanges, including any old replies or new
refusals. A paused peer can delay handler shutdown, not membership completion.
Forcibly killing a node mid-RPC is outside the no-crash model and does not
make an ambiguous write retryable.

### Cutover traces to turn into tests

- **Push reply in flight.** A applies `RPUSH k x`, then the reply stalls. The
  fence waits for local execution, not the reply. B starts with `x` already in
  the list and can append `y`. The late reply succeeds without replay;
  quiescent reads see `x` once, before `y`. Likewise, a late `SET` reply does
  not cause a replay that overwrites a newer value on B.
- **Creation while copying.** `k` is absent when A fences its interval. A
  delayed `SET k v` arriving during copy is refused even though there is no
  entry to lock. B refuses it until activation. The refreshed retry creates
  `k` on B. If A had admitted the `SET` before the fence instead, it would
  drain into the image, and that request would not be replayed.
- **Delayed old-owner request.** After activation, send to A with epoch `E`
  while A still has the bytes. A refuses both reads and mutations. Refresh
  locates B; a refused push applied nothing at A and applies once at B. A probe
  to B before activation also refuses, even with `E+1` and a full image.
- **Router paused through cutover.** Pause a router with an old snapshot. No
  phase needs its participation. On resume, a fresh request to the old owner
  gets a refusal or fails before submission if the leaver has stopped. Refresh
  finds the new owner. If an admitted reply was already in flight, wait for it
  instead. Both routers read the final values once writes and the move settle.
- **Same node, unrelated key.** Hold a transfer after fencing. A separate
  request on an unchanged interval at the donor still completes before the
  hold is released; a moving-key request cannot execute there. Release the
  transfer, then verify the moving request finishes and check exact bytes and
  list contents, not just placement or key counts.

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
