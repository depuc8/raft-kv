#!/usr/bin/env bash
# Run a client workload against the docker cluster while scripts/docker-faults.sh chaos runs,
# then verify that every acknowledged write is still readable.
set -euo pipefail
cd "$(dirname "$0")/.."
export RAFTKV_MEMBERS=127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003,127.0.0.1:7004
JAR=$(ls build/libs/raft-kv-*-all.jar)
scripts/docker-faults.sh chaos "${1:-60}" &
acked=()
for i in $(seq 1 "${2:-300}"); do
  if java -cp "$JAR" raftkv.client.KvCli put "chaos-$i" "v$i" >/dev/null 2>&1; then acked+=("$i"); fi
done
wait
lost=0
for i in "${acked[@]}"; do
  [[ "$(java -cp "$JAR" raftkv.client.KvCli get "chaos-$i")" == "v$i" ]] || { echo "LOST chaos-$i"; lost=$((lost+1)); }
done
echo "acknowledged ${#acked[@]} writes under real network faults, lost $lost"
[[ $lost -eq 0 ]]
