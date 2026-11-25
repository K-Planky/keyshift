# Run the Keyshift demo

Open terminals at the repo root: **A = presenter**, **B = checker**, **C = audience display** (optional). Install the [prerequisites](README.md#prerequisites). Only the warm-up needs `redis-cli`; only the local checker needs `mrc-check` on `PATH`.

## Before the audience arrives · A

```sh
cargo build --locked --release --bins
scripts/demo preflight                 # release binaries, runtime state and default ports
```

Optional warm-up: follow a string and a list through a join and drain. Run one line at a time.

```sh
scripts/demo start
redis-cli -p 6379 SET greeting:5 hello
redis-cli -p 6380 RPUSH tasks:1 first second
scripts/demo status                   # alpha and beta: one key each
scripts/demo join                     # extra-1 now holds both keys
redis-cli -p 6380 GET greeting:5      # hello, through the other router
redis-cli -p 6379 LRANGE tasks:1 0 -1 # first, second
scripts/demo drain                    # keys return to alpha and beta
redis-cli -p 6380 GET greeting:5      # still hello
redis-cli -p 6379 LRANGE tasks:1 0 -1 # still first, second
scripts/demo stop                     # discard warm-up data before the live run
```

## Live run · follow the cues in order

If the grader runs the checker, skip `scripts/demo workload`. Agree on who changes membership: use `--schedule ''` for presenter-driven cues; with an automated schedule, **skip both `join` and `drain`** and watch the grader’s changes instead.

| When | Terminal | Command | Look for |
| --- | --- | --- | --- |
| Ready | A | `scripts/demo start` | Epoch 1, three empty nodes. Don't seed any keys. |
| Cluster ready | C | `scripts/demo watch` | Project this terminal. Epoch, membership and per-node key counts refresh every second; changes are highlighted. |
| Begin | B | `scripts/demo workload` | Progress from the 90-second checker. |
| Add cue, after the first progress line | A | `scripts/demo join` | Idle epoch 2; `extra-1` is serving keys. |
| Remove cue, after the operation count advances | A | `scripts/demo drain` | Idle epoch 3; `extra-1` is gone and safe to stop. |
| Checker finishes | B | — | Show the verdict: expect `PASS`. |
| Wrap up | A | `scripts/demo status` | Confirm epoch 3 is idle. |
| After showing epoch 3 | C | `Ctrl-C` | Close the display without stopping the cluster. |
| Done | A | `scripts/demo stop` | Stop the demo processes; this discards in-memory data. |

The display uses `watch` (procps) to poll read-only status. A fast move may finish between refreshes: point out `extra-1` appearing at epoch 2 and disappearing at epoch 3, rather than waiting for a migration animation.

**What to say:** “The owner changed, but the clients kept using the same two routers.”

If a command fails, inspect `scripts/demo status` rather than retrying the change. Save `run/demo/cues.log`, the process logs and the checker's printed evidence directory before restarting. To recheck a completed history: `mrc-check check <history-file>`.
