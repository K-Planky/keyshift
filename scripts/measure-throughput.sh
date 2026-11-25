#!/usr/bin/env bash
# Run from the repository root. See README.md for the pinned reference build.
set -euo pipefail
if [[ $# != 2 || ! -x $1 ]]; then
  echo 'usage: bash scripts/measure-throughput.sh <micro-redis executable> <new output directory>' >&2
  exit 2
fi
reference=$1
out=$2
mkdir "$out"
pids=()
cleanup() {
  if ((${#pids[@]})); then
    kill "${pids[@]}" 2>/dev/null || true
    wait "${pids[@]}" || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

launch() {
  local marker=$1 log=$2 i pid
  shift 2
  "$@" > "$log" 2>&1 &
  pid=$!
  pids+=("$pid")
  for ((i=0; i<100; i++)); do
    kill -0 "$pid" 2>/dev/null || break
    if [[ -f $log ]] && grep -Fxq "$marker" "$log"; then return; fi
    sleep 0.05
  done
  echo "Not ready: $marker; see $log" >&2
  return 1
}

bin=./target/release
launch 'storage-node listening 127.0.0.1:7001' "$out/storage.log" \
  "$bin/storage-node" --listen 127.0.0.1:7001 --id alpha
launch 'coordinator listening 127.0.0.1:7000' "$out/coordinator.log" \
  "$bin/coordinator" --listen 127.0.0.1:7000 --node alpha 127.0.0.1:7001 128
launch 'router listening 127.0.0.1:6379' "$out/router.log" \
  "$bin/router" --listen 127.0.0.1:6379 --coordinator 127.0.0.1:7000
launch 'micro-redis listening on 127.0.0.1:6399' "$out/direct.log" \
  env TOKIO_WORKER_THREADS=1 "$reference" --bind 127.0.0.1 --port 6399

value=$(printf '%1024s' '' | tr ' ' v)
for rep in 1 2 3; do
  paths=(direct routed)
  if ((rep % 2 == 0)); then paths=(routed direct); fi
  for path in "${paths[@]}"; do
    port=6399
    if [[ $path == routed ]]; then port=6379; fi
    for op in SET GET; do
      args=("$op" bench-key)
      if [[ $op == SET ]]; then args+=("$value"); fi
      file=$out/$rep-$path-$op
      bench=(timeout 60s redis-benchmark -h 127.0.0.1 -p "$port" -c 16 -P 1 -k 1 --csv)
      "${bench[@]}" -n 5000 "${args[@]}" > "$file.warmup.csv" 2> "$file.warmup.log"
      "${bench[@]}" -n 100000 "${args[@]}" > "$file.csv" 2> "$file.log"
      actual=$(timeout 5s redis-cli -e --raw -p "$port" GET bench-key)
      if [[ $actual != "$value" ]]; then
        echo "$path $op run $rep: incorrect value after benchmark" >&2
        exit 1
      fi
    done
  done
done
