#!/usr/bin/env bash
# Runs a Ballot cluster split across two machines.
#
# Run the same commands on both machines with the same settings. Each machine
# starts only its own nodes. See docs/two-machine-demo.md for the full steps.
#
#   scripts/two-machine-demo.sh layout
#
# Settings, all through environment variables:
#
#   BALLOT_HOST_A     address machine A is reached at (required)
#   BALLOT_HOST_B     address machine B is reached at (required)
#   BALLOT_LAYOUT     3 (default) or 5 nodes. With 3, A runs nodes 1 and 2 and
#                     B runs node 3. With 5, A runs 1, 2 and 3 and B runs 4, 5.
#   BALLOT_NODES_A    node ids on machine A, to override the layout
#   BALLOT_NODES_B    node ids on machine B, to override the layout
#   BALLOT_BASE_PORT  node N listens on this port plus N (default 7000)
#   BALLOT_BIN        directory holding ballot-node and ballot-client
#   BALLOT_RUN        directory for the cluster file, data, logs and pids

set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(dirname "$here")"

BALLOT_LAYOUT="${BALLOT_LAYOUT:-3}"
BALLOT_BASE_PORT="${BALLOT_BASE_PORT:-7000}"
BALLOT_BIN="${BALLOT_BIN:-$root/target/release}"
BALLOT_RUN="${BALLOT_RUN:-$root/demo-run}"

die() {
  echo "two-machine-demo: $*" >&2
  exit 1
}

usage() {
  sed -n '2,/^$/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

# Fills nodes_a and nodes_b from the layout, unless the caller listed them.
pick_layout() {
  case "$BALLOT_LAYOUT" in
    3) default_a="1 2" default_b="3" ;;
    5) default_a="1 2 3" default_b="4 5" ;;
    *) die "BALLOT_LAYOUT must be 3 or 5, got $BALLOT_LAYOUT" ;;
  esac
  nodes_a="${BALLOT_NODES_A:-$default_a}"
  nodes_b="${BALLOT_NODES_B:-$default_b}"
}

# Prints the cluster file: one ID=HOST:PORT line per node.
print_layout() {
  [[ -n "${BALLOT_HOST_A:-}" ]] || die "set BALLOT_HOST_A to the address of machine A"
  [[ -n "${BALLOT_HOST_B:-}" ]] || die "set BALLOT_HOST_B to the address of machine B"
  pick_layout
  local id
  for id in $nodes_a; do
    echo "$id=$BALLOT_HOST_A:$((BALLOT_BASE_PORT + id))"
  done
  for id in $nodes_b; do
    echo "$id=$BALLOT_HOST_B:$((BALLOT_BASE_PORT + id))"
  done
}

main() {
  local command="${1:-}"
  shift || true
  case "$command" in
    layout) print_layout | sort -n ;;
    "" | help | -h | --help) usage ;;
    *) die "unknown command $command, try --help" ;;
  esac
}

main "$@"
