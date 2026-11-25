# Reproduce the measurements

Run these commands from the repository root after stopping the demo cluster. See the [results](../README.md#experiment-results) for the workloads and interpretation.

## Placement and movement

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

## Migration latency and router throughput

Use the [launcher prerequisites](../README.md#prerequisites), Bash, GNU `timeout`, `redis-cli`,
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
