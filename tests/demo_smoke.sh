#!/usr/bin/env bash
# Linux; release binaries built and default demo ports free. Use isolated state.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD
tmp=$(mktemp -d)
mkdir -p "$tmp/scripts" "$tmp/target"
cp scripts/{demo,demo-check.py,cluster.py} "$tmp/scripts/"
ln -s "$root/target/release" "$tmp/target/release"
cd "$tmp"
launcher=(scripts/cluster.py --run-dir run/demo)
cleanup() {
    if [[ -f coordinator.saved ]]; then mv coordinator.saved run/demo/coordinator.pid; fi
    "${launcher[@]}" stop && rm -rf "$tmp"
}
trap cleanup EXIT

# Same state directory, wrong topology: refuse before spawning a joiner.
"${launcher[@]}" start --vnodes 64
if scripts/demo join; then exit 1; fi
test ! -e run/demo/node-extra-1.pid
"${launcher[@]}" stop

scripts/demo start
# A configured address and a ready marker are not proof of process ownership.
cp run/demo/coordinator.pid coordinator.saved
printf '%s\n' "$$" > run/demo/coordinator.pid
result=0
scripts/demo join || result=$?
mv coordinator.saved run/demo/coordinator.pid
test "$result" -ne 0
test ! -e run/demo/node-extra-1.pid
scripts/demo join
scripts/demo drain
scripts/demo stop
scripts/demo preflight
