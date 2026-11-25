# Keyshift

Keyshift is an in-memory Redis-compatible cluster built with Rust and Tokio.
Separate storage nodes, routers and one coordinator use a consistent hash ring
for placement. Clients use unmodified `redis-cli` against any router.
`cluster-ctl` can add or drain a node live and report membership, key counts
and change progress.

## Prerequisites

- [rustup](https://rustup.rs/) and a native linker. The repository pins stable
  Rust **1.99.0**, including Cargo, rustfmt and Clippy. Run Cargo from the
  repository root to use that pin.
- The local demo scripts require Linux 5.3+ with `/proc` mounted and Python
  3.9+ (standard library only). Install `redis-cli` for the walkthrough.
  For black-box migration testing, follow the course's
  [`mrc-check` README](https://github.com/cs-muic/goms-2026-t1-tools/tree/main/mrc-check)
  to build or install the checker. Neither tool is required for Cargo checks.

## Live demo cue card

Follow [DEMO.md](DEMO.md) for the two-key warm-up, live checker cues,
optional audience display, and cleanup.

If the grader drives the checker, use their workload instead of starting a
second one. Only trigger manual changes with an empty checker schedule.
For this launcher, the local PID argument is
`--router-pid @run/demo/router-6380.pid` and the hook is
`--start-node './scripts/cluster.py --run-dir run/demo start-node'`.
On a failure, don't repeat a membership command blindly. Show
`scripts/demo status` and keep `run/demo/cues.log` (CLI replies), the printed
`workload.*/` directory (progress and checker history), and the process logs
before starting over. Use `mrc-check check <history-file>` to recheck a completed
history. For the automated paused-router scenario and full underlying commands,
see [Run the course checker](#run-the-course-checker).

## Development

```sh
cargo build --locked
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

Keyshift is one Cargo package. Shared placement, framing and cluster logic
belong in the library (`src/lib.rs` and its modules). Each role and the
`cluster-ctl` CLI have separate entry points in `src/bin/`, focused on
configuration and process startup. Keep `Cargo.lock` in Git and keep build
outputs (`target/`) and local runtime files (`run/`) out of Git.

Keep keys and values as bytes, validate inputs at protocol and configuration
boundaries, and return explicit errors with enough context to diagnose failures
without logging raw keys or values. Put unit tests next to their modules and
integration tests for public behavior in `tests/`. Use real TCP for
cross-process checks.

## Run a cluster

From the repository root, build and start the single-machine demo:

```sh
cargo build --locked --release
./scripts/cluster.py start
```

The launcher starts three empty storage nodes (ports 7001–7003), waits for
coordinator bootstrap and `status` (port 7000), then waits for both routers
(6379 and 6380) to load a view and listen. All addresses are on `127.0.0.1`
by default. `run/` contains each process's log and a PID file containing only
its PID, for example `run/router-6380.pid`. A failed start stops any processes
it launched and leaves their logs to diagnose the failure.

Check epoch 1 and zero keys per node, then try both routers:

```sh
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
# epoch 1, change idle, alpha/beta/gamma each keys=0
redis-cli -p 6379 SET greeting:5 hello
redis-cli -p 6380 GET greeting:5
redis-cli -p 6380 RPUSH tasks:1 first second
redis-cli -p 6379 LRANGE tasks:1 0 -1
redis-cli -p 6379 EXISTS greeting:5 tasks:1 tasks:1 missing  # 3
redis-cli -p 6380 PING 'hello router'
redis-cli -p 6380 SELECT 0
```

### Add a node while clients are connected

Use the same hook the checker will use. It starts an empty node but does not
add it to the ring. Its last stdout line is the address; logs go to `run/`.

```sh
joiner=$(MRC_NODE_SEQ=1 ./scripts/cluster.py start-node)
# joiner is 127.0.0.1:7004
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 add-node "$joiner"
# added 127.0.0.1:7004 at epoch 2
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
# epoch 2, extra-1 keys=2
redis-cli -p 6380 GET greeting:5
redis-cli -p 6379 LRANGE tasks:1 0 -1
```

With the default IDs and 128 vnodes per node, `greeting:5` moves from
`alpha` to `extra-1`, and `tasks:1` moves from `beta` to `extra-1`.

For a join, the coordinator discovers the new node's ID and `--vnodes` (128
if omitted); the initial members' vnode counts still come from
`coordinator --node`. Exit 0 means the ring is installed and donor copies
are cleaned up, not just that the join was accepted.

### Drain a node before stopping it

Use the node's advertised address. Leave it running until the removal
command succeeds:

```sh
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 remove-node "$joiner"
# removed 127.0.0.1:7004 at epoch 3
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
# epoch 3, alpha and beta each keys=1, gamma keys=0
redis-cli -p 6379 LRANGE tasks:1 0 -1
redis-cli -p 6380 GET greeting:5
```

Exit 0 means all moved ranges have been activated, the donor copies have
been cleaned up, and all participants have installed the new ring. The
removed process is not stopped by the CLI. It's safe to leave it for the
launcher's cleanup. If running it by hand, you can now press Ctrl-C in its
terminal (or send SIGTERM). It stops listening and finishes already accepted
exchanges, so shutdown can wait on a paused router without delaying the
drain itself. To join again, start a fresh process: the removed process retains
its installed epoch. Removal rejects unknown addresses and the last member.

### Monitor membership changes

Only one add or remove runs at a time; an overlapping request returns a
busy error. A disconnected CLI does not cancel a change already in progress.
Run `status` in a separate terminal. Once read-only preflight passes, it
reports the committed and target epochs, the phase, ranges published
(`ready`) and ranges cleaned. Until commit, node rows cover all participants,
including the joining or departing node. A drained node no longer appears
once the new view commits. Counts are physical keys (a whole list counts as
one); staged and retained copies can be included during a move. Progress is
a snapshot, while counts are independent per-node samples taken afterward.
Counts have a one-second diagnostic deadline: status reports an unavailable
count during a change, or exits nonzero if a count fails while idle. Join
preflight also requires the empty node to answer discovery within one second
so a misaddressed operator command cannot hold the membership permit
indefinitely. This can reject a slow but valid join without changing grants;
retry once the node is responsive. Data and transfer RPCs have no such deadline.

`cargo test --locked --test cluster_tcp` exercises the RESP2 API, joins and
drains across separate processes. After a release build, with the default
ports free, run `python3 tests/operator_smoke.py` to check the launcher, CLI,
and cleanup across two fresh starts.

### Run the course checker

Start from a fresh cluster so membership and node sequence numbers match the
command below. With `mrc-check` on `PATH`, run from the repository root:

```sh
(
  set -e
  ./scripts/cluster.py stop
  ./scripts/cluster.py start
  trap './scripts/cluster.py stop || exit 1' EXIT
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

In the schedule summary, check that `add-node` finished between `SIGSTOP`
and `SIGCONT` on the second router, and that the later `remove-node`
succeeded. Final status should show an idle epoch 3.

For a manual run, start a fresh cluster with `./scripts/cluster.py start`.
Run just the `mrc-check run` command above, replacing its last line with
`--schedule '' --duration 90s --seed 12 --history run/checker-manual.jsonl`.
Keep the cluster running. After the checker reports its first workload
progress line, run this in a second terminal:

```sh
joiner=$(MRC_NODE_SEQ=1 ./scripts/cluster.py start-node)
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 add-node "$joiner"
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
# Expect idle epoch 2 with the joiner present.
```

Wait for the next progress line with a higher operation count, then drain
from the same terminal:

```sh
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 remove-node "$joiner"
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
# Expect idle epoch 3 without the joiner.
```

Confirm that the workload was still running when both commands finished.
The empty schedule does not record manual changes in the history, so keep
the CLI replies and progress lines alongside it. After the final reads and
`PASS`, confirm idle epoch 3 again, then run `./scripts/cluster.py stop`.
If a run fails, keep the history and use `mrc-check check <history-file>`
to replay the analysis.

With `mrc-check` 0.1.0 (course tools commit `c61a64f`), the two scenarios
passed on loopback with the release build, 128 vnodes/member, two routers,
16 clients and a target of 2,000 requests/s:

| Scenario | Changes observed | Successful workload ops |
| --- | --- | ---: |
| Default, 60 s | Add finished during the pause at 5.17 s; drain finished after resume at 12.27 s | 117,852 |
| Manual, 90 s | Added at epoch 2 just after 5 s; drained that populated node at epoch 3 just after 10 s | 180,014 |

Neither history had client errors, timeouts, malformed replies or safety
violations. In each, both routers returned identical quiescent values for
all 100 strings and 50 lists, with all 15,000 acknowledged pushes present
exactly once. These runs are evidence for the tested schedules, not a proof.

### Cleanup and alternate ports

`./scripts/cluster.py stop` discards all in-memory data. It stops the initial
cluster and every node started by the hook, even if a node was never added or
was already drained. It resumes stopped processes for termination and force
stops tracked processes that do not exit within three seconds. It verifies
ownership and signals through Linux process handles (pidfds), not raw PIDs
from files that might now refer to unrelated processes. Logs are left in
place (overwritten by the next start for that process); PID files and cluster
state are removed. Run `start` again for a new, empty epoch 1 cluster. This
is a demo lifecycle tool, not a monitor or crash-recovery service. Stop the
checker and any operators before tearing down the cluster.

If the defaults are in use, choose another set of ports and a dedicated,
private runtime directory. Pass `--run-dir` **before** the subcommand in
all launcher commands, including the checker hook:

```sh
./scripts/cluster.py --run-dir run/alternate start \
  --coordinator-port 17000 --node-base-port 17001 --router-base-port 16379 \
  --join-base-port 17004 --vnodes 64
MRC_NODE_SEQ=2 ./scripts/cluster.py --run-dir run/alternate start-node
# prints 127.0.0.1:17005; does not join the cluster
./scripts/cluster.py --run-dir run/alternate stop
```

The hook uses the saved launch configuration. `MRC_NODE_SEQ` defaults to 1;
port = join base port + sequence − 1. Use an unused sequence for each new
node in a run. For alternate settings update the checker's router and initial
node addresses, `--ctl` coordinator and binary path, and PID file path (e.g.
`@run/alternate/router-16380.pid`). See `./scripts/cluster.py start --help`
for `--host` and `--bin-dir` (e.g. `target/debug`). The configured ports must be
free, and the host must be a reachable local IPv4 address. Keep one run per
runtime directory; use the launcher to stop it instead of deleting PID files.

### Run roles by hand or across hosts

For example, run these in separate terminals, waiting for the storage nodes
first, then the coordinator, then the routers:

```sh
./target/release/storage-node --listen 127.0.0.1:7001 --id alpha
./target/release/storage-node --listen 127.0.0.1:7002 --id beta
./target/release/coordinator --listen 127.0.0.1:7000 \
  --node alpha 127.0.0.1:7001 128 --node beta 127.0.0.1:7002 128
./target/release/router --listen 127.0.0.1:6379 --coordinator 127.0.0.1:7000
./target/release/router --listen 127.0.0.1:6380 --coordinator 127.0.0.1:7000
```

A node's `--listen` is its bind address; `coordinator --node` takes an ID,
a reachable advertised IP and port, and a positive vnode count. Across
hosts, advertise their internal IPs, not loopback or a wildcard. Use IPv4
`ip:port` or IPv6 `[ip]:port` literals. IDs are case-sensitive (1–64 ASCII
letters, digits, `_`, `.`, or `-`); use distinct, stable IDs and distinct
advertised addresses. The limits are 341 nodes and 1,000,000 total vnodes.
All listeners are unauthenticated and unencrypted: only expose them to
trusted clients, peers and operators. Connect Redis clients to the routers.

Each role prints its `listening` line when ready. A bound storage node starts
with no serving rights. Run only one coordinator: it publishes epoch 1 only
after every initial node acknowledges its grant. A TCP connect during
bootstrap is not a readiness check. On failed bootstrap no view is published
and earlier grants are not rolled back: retry the identical configuration or
stop all processes and start fresh. If bootstrap waits indefinitely, check
that every `--node` address points to a listening storage node, not a RESP
router waiting for a client request. Each router fetches its initial view
before listening and must be able to reach the coordinator and all advertised
nodes. The coordinator must reach all storage nodes, and storage nodes must
reach one another for range handoffs. Stop roles run by hand with Ctrl-C in
their respective terminals.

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
`src/store.rs` only executes local operations. `src/node.rs` is the network
boundary: it checks the local grant before admitting a command. Existing-key
operations hold only their own value lock during execution, and release their
admission before sending the reply. Network storage accepts only single-key
commands, including single-key `EXISTS`. `src/router.rs` validates client commands and
sums single-key `EXISTS` replies from the respective owners. Each argument counts,
including repeat occurrences; the result is not a multi-key snapshot. `PING`
(with or without a message) and `SELECT` (only DB 0) are router-local. The
commands follow the [Redis command reference](https://redis.io/docs/latest/commands/).

### Router retries

Each router caches its own immutable snapshot and refreshes on a typed
ownership refusal or a connection failure before request submission. Either
means the command did not run. After an ordinary refusal or pre-submission
failure, retry only if the routing version advanced. This can be safe even at
the same address: a key may have moved away and back while the refresh was
pending. Only a typed fence refusal makes the router back off (10 ms) and
refresh repeatedly without version progress. After attempting to submit a
command, the router waits for a definitive reply with no application deadline.
Storage command errors are returned as-is. A transport failure after submission
was attempted returns an unknown-outcome error without replaying the request.
Other client connections can make progress while one waits.

## Ownership and migration protocol

`src/coordinator.rs` serializes membership changes. It either verifies a
reachable, empty joiner without serving grants or identifies a current
member to drain. It computes the disjoint `Ring::changes_to` intervals
from committed epoch `E` to pending epoch `E+1`. For a drain, the leaver
donates all its intervals to their respective new owners and receives
none. `src/node/handoff.rs` enforces change-scoped grants and transfers
each interval over TCP. The cluster process tests hold transfer and
finalization RPCs while real routers, the CLI and the coordinator continue
running.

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

1. **Prepare.** Give every participant the same base and pending views once
   per change. Each node checks its base grant (or that it is fresh), derives
   its local intervals, and makes no grant changes. The coordinator advances
   ranges in diff order. Range messages name the pending epoch, exact interval
   and participants. Out-of-phase messages cannot reopen a fence, reinstall
   data over a serving copy, or move the epoch backward.
2. **Fence the donor.** Checking the grant and registering an admitted command
   are atomic with respect to closing the fence. Execute local operations on
   each key serially. A command admitted before the fence remains registered
   until it finishes its local operation and captures its reply; commands
   checking after the fence are refused before execution. The donor
   acknowledges the fence after admitted operations on that interval finish,
   not after their replies reach the routers. The fence stays closed for the
   rest of the change.
3. **Stage the image.** Stream the frozen interval from donor to receiver.
   The receiver opens a separate copy exchange with the drained donor.
   The donor streams every key present once draining finishes, exact string
   bytes, and every list item in order. It sends one bounded RESP2 record at
   a time (including one per list item). The receiver acknowledges only after
   the image terminator arrives; partial or complete staged bytes in its store
   remain invisible to commands until activation.
4. **Activate, publish, clean up.** Only after both the drained-fence and
   complete-image acknowledgements may the coordinator tell the receiver to
   activate. The staged image becomes live atomically with granting admission
   at the receiver. Once it acknowledges activation, the coordinator advertises
   that interval at its new owner and tells the donor to delete its frozen
   copy. The donor also checks the receiver's active grant before deleting.
   Deletion is not a grant change. Repeat for the next interval. Once
   all intervals are active and donor cleanup is acknowledged, install the
   final ring on all participants (including the leaver, if any). Fold the
   overrides into the base view without changing who serves. After those
   acknowledgements the coordinator publishes committed `E+1` and the CLI can
   report success. The leaver checks that its store is empty before
   acknowledging finalization; its installed view gives it no serving rights.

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

The coordinator publishes a coherent routing snapshot: the committed ring
plus, once any range is ready, the pending ring and the ready prefix of ordered
changed intervals. A single clockwise arc represents that prefix because the
gaps between its ranges have unchanged owners. Only keys in the arc consult
the pending ring. Routers never replace a cached snapshot with an older
`(committed epoch, ready prefix length)`. Routing and status remain independent
of waiting on transfer RPCs. The fence
covers a diff interval, not a node or all ranges in the change. Track admitted
operations by hash so the fence can wait only for those in its interval. Index
stored keys by hash (with raw keys distinguishing collisions) so the copy and
cleanup need not scan unrelated data. Stream bounded records, detach one key at a
time during cleanup, and yield between batches when reclaiming a large donor
list. Activation opens a gate rather than copying data under a shared lock.
No shared admission/index guard spans draining, streaming, or waiting on TCP.
Unrelated requests use independent exchanges. Only the moving interval waits
for the handoff; other traffic still shares CPU, memory and network bandwidth.
A large list, skewed interval, or slow link can stretch moving-key stalls.
Small vnode intervals help, but there is no fixed latency bound.

### TCP and retry rules

Internal control fields and data commands are framed as RESP2 arrays of
bulk strings. Each exchange starts with a role-specific readiness marker.
Data reply tags distinguish a length-prefixed Redis reply (including Redis
errors), `NotServing` with the node's installed epoch (zero before bootstrap),
and `Moving` with the pending epoch at a fenced donor. Either refusal means
the command did not execute. A connection failure before submission (such as
a stopped leaver's address) also permits a refresh and retry. Once a request
may have reached a node, wait for its reply: slowness or a timeout is not
permission to replay it. An unexpected transport failure with no definitive
reply is an unknown outcome, not a redirect or success.
Likewise, a missing control acknowledgement does not advance a phase. If an
unexpected error occurs after preflight, the CLI fails and status reports the
stopped phase and peer. The coordinator keeps its published prefix and blocks
further membership changes. It does not reopen a fence or discard the image;
clients on a still-fenced interval may keep waiting. Recovery from a failed
transfer is outside the no-crash, eventual-delivery model.

Use one data RPC per internal TCP connection. The router sends only
once an accepted handler signals it is ready, so a connection closed before
that signal has submitted nothing. Removing a node does not terminate it or
wait for routers. On orderly shutdown the storage process drops its listener
before waiting for accepted handlers, allowing them to send old replies or
new refusals. A paused peer can delay process exit, not membership completion.
Forcibly killing a node mid-RPC is outside the no-crash model and does not
make an ambiguous write retryable.

### Cutover traces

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

## Experiments

### Placement: balance and movement

Each run seeded 8,192 distinct keys through a router: the eight-byte big-endian
encodings of 0 through 8,191, with each key's own bytes as its value. All
hashes use seed-0 XXH3; no random generator was used. Each run started with
`alpha`, `beta`, and `gamma`, added `extra-1`, then drained `alpha`. All
participants used the same vnode count within a run. There was no background
traffic. The example uses the same coordinator calls as `cluster-ctl`.

At each idle epoch, the example sends a guarded `GET` for every key to all
four storage processes, including the unjoined or drained node. It requires
one exact value and three explicit ownership refusals, checks the serving ID
against the ring prediction, and reconciles observed owner totals with idle
`status` counts. Movement counts come from comparing each key's observed IDs
in consecutive epochs, not from differences in node totals.

| Vnodes per node | Initial keys (alpha / beta / gamma) | Fullest / mean | Ring moved on add | Ring moved on drain |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1,038 / 513 / 6,641 | 2.432 | 75 (0.92%) | 1,038 (12.67%) |
| 10 | 2,876 / 2,498 / 2,818 | 1.053 | 2,248 (27.44%) | 2,424 (29.59%) |
| 100 | 2,709 / 2,787 / 2,696 | 1.021 | 2,159 (26.35%) | 1,985 (24.23%) |
| 1,000 | 2,673 / 2,819 / 2,700 | 1.032 | 2,091 (25.52%) | 1,980 (24.17%) |

The initial mean is 8,192 / 3. All movement percentages divide by 8,192;
the equal-share ideal is 25% for both the 3→4 join and the 4→3 drain. On the
same keys, `hash(key) % N` moved **6,106 (74.54%)** on the join and **6,166
(75.27%)** on the drain, appending the joiner and deleting the leaver from
the initial order without otherwise reordering survivors.

One vnode gave `gamma` 81% of the initial keys. The small movement in that
row reflects skew: `extra-1` gained very little of the ring, and `alpha`
already held far less than a quarter before the drain. With 100 or 1,000
vnodes the ring moved close to the ideal share. Balance improved sharply
from one vnode, but these are single fixed placements, not averages across
node IDs: more vnodes did not improve every observed ratio.

To reproduce on a Linux machine with the demo's default ports free, run
from the repository root in Bash. Use a fresh cluster for each row and do
not send other traffic during the run. The loop stops each cluster and
keeps the per-key `owners.csv` (including the modulo owners) and role logs.

```bash
(
  set -e
  cargo build --locked --release --bins --example placement
  mkdir -p run
  output=$(mktemp -d run/placement.XXXXXX)
  echo "Placement results: $output"
  for vnodes in 1 10 100 1000; do
    (
      dir=$output/$vnodes
      trap './scripts/cluster.py --run-dir "$dir" stop' EXIT
      ./scripts/cluster.py --run-dir "$dir" start --vnodes "$vnodes"
      joiner=$(MRC_NODE_SEQ=1 ./scripts/cluster.py --run-dir "$dir" start-node)
      ./target/release/examples/placement \
        127.0.0.1:7000 127.0.0.1:6379 "$joiner" "$vnodes" > "$dir/owners.csv"
    )
  done
)
```

### Latency during a live join

On the same loopback topology as the placement experiment, with 128 vnodes
per node, we added `extra-1` to `alpha/beta/gamma`. The same 8,192 binary keys
held 4 KiB strings (key bytes followed by `v` padding). Comparing the two rings
classified 1,981 keys as moving and 6,211 as unaffected. Through one router,
eight persistent clients per group cycled through their keys with one GET in
flight per client. There was no concurrent write workload or artificial delay.
The other router was idle.

Each of three fresh clusters ran a one-second no-change baseline, then an
add, with a separate 500 ms warmup before each window. The add window was
146.2–148.6 ms, from invoking the same coordinator RPC as `cluster-ctl add-node`
through its epoch 2 reply. Latency is client wall time from just before sending
to receipt of the full reply. A request goes in a window by its **start** time;
we still read and verify its reply after the window closes (including 48 add
samples across the three runs). Each percentile is nearest rank within a run;
the table reports the median of three runs, not pooled percentiles.

| Window | Keys | Samples per run | p50 (ms) | p99 (ms) |
| --- | --- | ---: | ---: | ---: |
| No change | Moving | 10,390–10,421 | 0.755 | 1.115 |
| No change | Unaffected | 10,381–10,424 | 0.754 | 1.111 |
| During add | Moving | 1,177–1,246 | 0.606 | 12.586 |
| During add | Unaffected | 1,968–2,057 | 0.572 | 0.968 |

No client errors, timeouts, or reply mismatches occurred. The add completed
with the predicted idle epoch and counts each time. The moving-key p99 was
12.483–12.715 ms (max 13.559 ms), consistent with some requests encountering
a range fence and the router's 10 ms retry delay. Most requests to moving
keys didn't hit a fence: only 38–40 per run took at least 10 ms. Unaffected
p99 stayed below 1 ms during all three adds. The two groups share the router
and some donors, so moving clients waiting instead of issuing more requests
can reduce contention for unaffected clients in this closed-loop workload.
These timings are not latency bounds for larger values or slower links.

### Direct versus routed throughput

We compared the course's standalone Micro-Redis with one Keyshift router and
one storage node (128 vnodes, no membership changes). Both were release builds
with Rust 1.99.0; the reference ran with one Tokio worker. We ran both experiments
on the same Intel Core i5-12500H machine under Linux 6.18.33.2 (WSL2), using
loopback in an isolated network namespace and no CPU affinity. Python 3.12.3
and Matplotlib 3.6.3 summarized and plotted the data.

`redis-benchmark` 7.0.15 ran SET and GET separately on one resident key with a
1 KiB string, 16 persistent RESP2 clients and no pipelining (`-P 1`). Each of
three runs per path and command warmed up with 5,000 requests, then measured
100,000. We alternated which path ran first. All runs completed, and
`redis-cli` 7.0.15 returned the full expected value after each run. The only
benchmark warning was an unsupported diagnostic CONFIG probe, not a workload
error. Throughput below is median (min–max), in thousands of ops/s. Loss is
`1 − routed median / direct median`.

| Operation | Direct Micro-Redis | Through Keyshift | Throughput loss |
| --- | ---: | ---: | ---: |
| SET | 189.8 (185.5–190.5) | 25.6 (25.5–25.6) | 86.5% |
| GET | 186.6 (182.8–188.3) | 27.0 (26.7–27.0) | 85.5% |

The extra TCP hop, fresh internal connection and readiness handshake on
**every** routed request are costs the direct path does not pay. To check
whether rapid connection turnover was hitting a port limit, we repeated the
comparison with the ephemeral range widened from `32768–60999` to
`15000–64000` in a disposable namespace. Routed SET and GET medians changed
by less than 2%. These are **end-to-end gaps**, not isolated estimates of
router overhead: the two systems also differ in framing, execution, and
storage, and this workload tests a single hot key on one machine.

![Live join and one-node performance. Bars show three-run medians; whiskers span the observed range.](benchmarks/performance.svg)

### Reproduce the performance experiments

Use the launcher prerequisites above, Bash, GNU `timeout`, `redis-cli`,
`redis-benchmark` (tested with version 7.0.15), and Python with Matplotlib
(tested with 3.6.3; for example, install `python3-matplotlib` on Debian/Ubuntu).
Use a quiet machine and free loopback ports 6379, 6380, 6399 and 7000–7004.
The reference checkout under `run/` is needed only for the direct baseline;
it is not a dependency of Keyshift. Run from the repository root:

```bash
(
  set -euo pipefail
  cargo build --locked --release --bins --example migration_latency
  mkdir -p run
  output=$(mktemp -d run/perf.XXXXXX)
  echo "Performance results: $output"
  git clone https://github.com/cs-muic/goms-2026-t1-tools.git "$output/tools"
  git -C "$output/tools" checkout --detach c61a64f1c4a60bca14fe0a2e27ded21c0a670bf6
  cargo +1.99.0 build --locked --release --manifest-path "$output/tools/Cargo.toml" -p micro-redis

  for rep in 1 2 3; do
    (
      dir=$output/latency-$rep
      trap './scripts/cluster.py --run-dir "$dir" stop' EXIT
      ./scripts/cluster.py --run-dir "$dir" start
      joiner=$(MRC_NODE_SEQ=1 ./scripts/cluster.py --run-dir "$dir" start-node)
      ./target/release/examples/migration_latency 127.0.0.1:7000 127.0.0.1:6379 "$joiner" \
        > "$dir/requests.csv" 2> "$dir/measure.log"
    )
  done
  bash scripts/measure-throughput.sh "$output/tools/target/release/micro-redis" "$output/throughput"
  python3 scripts/plot-performance.py "$output" "$output/performance.svg" | tee "$output/summary.txt"
)
```

Successful runs stop all experiment processes and keep the raw CSVs and
logs. A malformed reply, failed join, failed benchmark or timeout invalidates
the run; inspect its logs rather than summarizing partial output.

## Where AI got it wrong

The initial RESP2 adaptation waited for both bytes of the bulk terminator
before validating either. A loopback test sent a complete payload followed
by `x` instead of `\r` and kept the connection open. The test timed out:
the decoder was waiting for another byte even though the request was
already invalid. It now checks `\r` before reading `\n`; the test verifies
immediate rejection and still distinguishes a valid but truncated prefix.

The first coordinator implementation bound its socket but didn't accept
connections until bootstrap finished. During review, a test advertised that
socket as a storage node. The coordinator connected to itself and waited for
a storage readiness marker it would never send; the test timed out. It now
closes incoming connections while bootstrapping, so the same configuration
fails with the offending node's address instead of hanging.

The first handoff implementation marked the receiver `Receiving` before
asking the donor to copy. An out-of-order stage request was refused by the
unfenced donor, but a later valid stage got stuck on that receiver state.
The TCP phase test reproduced the failure. The receiver now changes phase
only after the donor accepts the copy, and the test checks that the same
handoff can proceed after the early refusal.

The first live-join preflight waited indefinitely for a storage readiness
marker. The invalid-join test pointed it at a router's RESP port: both sides
waited for the other to send first, and the membership permit stayed busy.
Read-only discovery now has a deadline; the test verifies the request fails
without changing the epoch or grants. Transfer writes still have no such
deadline or implied permission to retry.

The original router retry treated an unchanged destination as an unchanged
view. A TCP regression paused a view refresh after a real refusal, then
finished a second membership change that moved the list back to the original
owner. The router returned an error instead of retrying the refused push.
It now checks whether the routing version advanced, and the test verifies
that both routers read the exact resulting list, with the push applied once.

## Scope

Live joins and drains protect acknowledged writes across a move and prevent
two nodes from serving the same key. Reads during a move may be stale;
linearizability is not a goal. The failure model assumes
no process crashes and eventual message delivery, with slow messages and
paused routers allowed. Replication, persistence and crash recovery are out
of scope.
