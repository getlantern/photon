#!/bin/bash
# Runs a command with every CPU kept from halting, for measuring small latency
# changes on a virtual machine (docs/RPC_LATENCY.md). Linux only.
#
#	sudo scripts/rpc-awake.sh COMMAND [ARGS...]
#
# One SCHED_IDLE spinner per CPU this process may use keeps it busy, giving way
# at once to anything else that wants to run. A spinner ends when this script
# does, however it ends; it checks a few times a second, since a system call
# each time round slows the work being measured.
set -u
[ $# -gt 0 ] || { echo "usage: $0 COMMAND [ARGS...]" >&2; exit 2; }
fail() { echo "$0: $1" >&2; exit 1; }
# "0-3,6" becomes 0 1 2 3 6.
allowed=$(sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' /proc/self/status) || fail "can't read this process's CPUs"
cpus=()
for range in ${allowed//,/ }; do
	for ((cpu = ${range%-*}; cpu <= ${range#*-}; cpu++)); do cpus+=("$cpu"); done
done
[ ${#cpus[@]} -gt 0 ] || fail "can't read this process's CPUs"
spinners=()
# jobs, not spinners: a signal can land before a new one is recorded.
command=
trap 'kill $(jobs -p) 2>/dev/null; [ -z "$command" ] || kill -- "-$command" 2>/dev/null; wait' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
for cpu in "${cpus[@]}"; do
	taskset -c "$cpu" chrt -i 0 sh -c 'while kill -0 "$1" 2>/dev/null; do i=0; while [ $i -lt 300000 ]; do i=$((i+1)); done; done' sh $$ &
	spinners+=($!)
done
sleep 0.2
for pid in "${spinners[@]}"; do
	kill -0 "$pid" 2>/dev/null || fail "couldn't start a spinner on every CPU"
done
# As a job, so that a signal to this script ends it at once, and in a process
# group of its own, so that its subprocesses end too.
setsid "$@" <&0 &
command=$!
wait "$command"
