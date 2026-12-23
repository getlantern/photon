#!/bin/bash
# Runs a command with every CPU kept from halting, for measuring small latency
# changes on a virtual machine (docs/RPC_LATENCY.md). Linux only.
#
#	sudo scripts/rpc-awake.sh COMMAND [ARGS...]
#
# One SCHED_IDLE spinner per CPU keeps it busy, giving way at once to anything
# else that wants to run.
set -u
[ $# -gt 0 ] || { echo "usage: $0 COMMAND [ARGS...]" >&2; exit 2; }
spinners=()
trap 'kill "${spinners[@]}" 2>/dev/null' EXIT
for ((cpu = 0; cpu < $(nproc); cpu++)); do
	taskset -c "$cpu" chrt -i 0 sh -c 'while :; do :; done' &
	spinners+=($!)
done
sleep 0.2
for pid in "${spinners[@]}"; do
	kill -0 "$pid" 2>/dev/null || { echo "$0: couldn't start a spinner on every CPU" >&2; exit 1; }
done
"$@"
