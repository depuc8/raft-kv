#!/usr/bin/env bash
# Inject real network faults into the docker compose cluster (containers need NET_ADMIN).
#
#   scripts/docker-faults.sh partition n0 n1        # cut n0,n1 off from the others
#   scripts/docker-faults.sh loss 15                # 15% packet loss on every node
#   scripts/docker-faults.sh delay 50               # +50ms +-25ms latency on every node
#   scripts/docker-faults.sh kill n2 | start n2     # SIGKILL / restart one node
#   scripts/docker-faults.sh heal                   # undo partitions, loss and delay
#   scripts/docker-faults.sh chaos 120              # random faults for 120 s, then heal
set -euo pipefail
NODES=(n0 n1 n2 n3 n4)
dc() { docker compose "$@"; }
ex() { dc exec -T "$1" sh -c "$2" >/dev/null 2>&1 || true; }
ip_of() { dc exec -T "$1" hostname -i | awk '{print $1}'; }

heal() {
  for n in "${NODES[@]}"; do
    ex "$n" "iptables -F INPUT; iptables -F OUTPUT; tc qdisc del dev eth0 root"
  done
}

partition() {
  local minority=("$@") majority=()
  for n in "${NODES[@]}"; do [[ " ${minority[*]} " == *" $n "* ]] || majority+=("$n"); done
  for a in "${minority[@]}"; do
    for b in "${majority[@]}"; do
      ex "$a" "iptables -A INPUT -s $(ip_of "$b") -j DROP; iptables -A OUTPUT -d $(ip_of "$b") -j DROP"
      ex "$b" "iptables -A INPUT -s $(ip_of "$a") -j DROP; iptables -A OUTPUT -d $(ip_of "$a") -j DROP"
    done
  done
  echo "partitioned [${minority[*]}] | [${majority[*]}]"
}

netem() { for n in "${NODES[@]}"; do ex "$n" "tc qdisc replace dev eth0 root netem $1"; done; echo "netem $1"; }

case "${1:-}" in
  partition) shift; partition "$@" ;;
  loss) netem "loss ${2:-15}%" ;;
  delay) netem "delay ${2:-50}ms $(( ${2:-50} / 2 ))ms distribution normal" ;;
  kill) dc kill -s KILL "$2" ;;
  start) dc start "$2" ;;
  heal) heal; echo healed ;;
  chaos)
    end=$(( $(date +%s) + ${2:-60} ))
    while (( $(date +%s) < end )); do
      heal
      case $(( RANDOM % 4 )) in
        0) partition "${NODES[RANDOM % 5]}" "${NODES[RANDOM % 5]}" ;;
        1) netem "loss $(( 10 + RANDOM % 11 ))%" ;;
        2) v=${NODES[RANDOM % 5]}; dc kill -s KILL "$v"; sleep 2; dc start "$v" ;;
        3) netem "delay 40ms 20ms distribution normal" ;;
      esac
      sleep $(( 2 + RANDOM % 5 ))
    done
    heal; echo "chaos done, healed" ;;
  *) sed -n '2,10p' "$0"; exit 2 ;;
esac
