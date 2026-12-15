#!/usr/bin/env bash
# Runs a Ballot cluster split across two machines.
#
# Run the same commands on both machines with the same settings. Each machine
# starts only its own nodes. See docs/two-machine-demo.md for the full steps.
#
#   scripts/two-machine-demo.sh layout     print the cluster file
#   scripts/two-machine-demo.sh start a    start the nodes that belong on machine A
#   scripts/two-machine-demo.sh start b    start the nodes that belong on machine B
#   scripts/two-machine-demo.sh local      run the whole demo on this machine, on loopback
#   scripts/two-machine-demo.sh check a   check machine A has its binaries and free ports
#   scripts/two-machine-demo.sh stop       stop every node started from this checkout
#   scripts/two-machine-demo.sh status     show each node and whether it answers
#   scripts/two-machine-demo.sh kill N     kill node N hard, as if its machine lost power
#   scripts/two-machine-demo.sh restart N  start node N again on its old data
#   scripts/two-machine-demo.sh put KEY VALUE
#   scripts/two-machine-demo.sh get KEY           read through the leader
#   scripts/two-machine-demo.sh local-get N KEY   read node N's own copy
#   scripts/two-machine-demo.sh del KEY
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
#   BALLOT_TIMEOUT_SECS  how long a client command waits for the cluster (15)
#   BALLOT_STORAGE    disk (default) or bedrock, which needs a build made with
#                     --features bedrock

set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(dirname "$here")"

BALLOT_LAYOUT="${BALLOT_LAYOUT:-3}"
BALLOT_BASE_PORT="${BALLOT_BASE_PORT:-7000}"
BALLOT_BIN="${BALLOT_BIN:-$root/target/release}"
BALLOT_RUN="${BALLOT_RUN:-$root/demo-run}"
BALLOT_TIMEOUT_SECS="${BALLOT_TIMEOUT_SECS:-15}"
BALLOT_STORAGE="${BALLOT_STORAGE:-disk}"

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

conf() {
  echo "$BALLOT_RUN/cluster.conf"
}

# Writes the cluster file for this run.
write_cluster() {
  mkdir -p "$BALLOT_RUN"
  print_layout | sort -n >"$(conf)"
}

# Prints the node ids that run on machine $1, which is a or b.
nodes_on() {
  pick_layout
  case "$1" in
    a | A) echo "$nodes_a" ;;
    b | B) echo "$nodes_b" ;;
    *) die "the machine is a or b, got $1" ;;
  esac
}

pid_of() {
  local file="$BALLOT_RUN/n$1.pid"
  [[ -f "$file" ]] && cat "$file"
}

# True when node $1 has a live ballot-node process.
node_running() {
  local pid
  pid="$(pid_of "$1")" || return 1
  [[ "$(ps -p "$pid" -o comm= 2>/dev/null)" == ballot-node ]]
}

start_node() {
  local id="$1" log="$BALLOT_RUN/n$1.log" seen
  if node_running "$id"; then
    echo "n$id is already running (pid $(pid_of "$id"))"
    return
  fi
  seen=0
  [[ -f "$log" ]] && seen="$(wc -l <"$log")"
  echo "--- start $(date)" >>"$log"
  nohup "$BALLOT_BIN/ballot-node" --id "$id" --cluster "$(conf)" \
    --data-dir "$BALLOT_RUN/data/n$id" --storage "$BALLOT_STORAGE" >>"$log" 2>&1 &
  echo $! >"$BALLOT_RUN/n$id.pid"
  disown
  local waited
  for waited in $(seq 1 50); do
    if tail -n +"$((seen + 1))" "$log" | grep -q '^listening '; then
      echo "n$id started: $(tail -n +"$((seen + 1))" "$log" | grep '^advertise ')"
      return
    fi
    node_running "$id" || break
    sleep 0.1
  done
  tail -n 5 "$log" >&2
  die "n$id did not start, see $log"
}

cmd_start() {
  [[ -x "$BALLOT_BIN/ballot-node" ]] ||
    die "no ballot-node in $BALLOT_BIN, run cargo build --release first"
  write_cluster
  local id
  for id in $(nodes_on "${1:?start needs a machine, a or b}"); do
    start_node "$id"
  done
}

stop_node() {
  local id="$1" pid
  if node_running "$id"; then
    pid="$(pid_of "$id")"
    kill "$pid"
    while kill -0 "$pid" 2>/dev/null; do sleep 0.05; done
    echo "n$id stopped"
  fi
  rm -f "$BALLOT_RUN/n$id.pid"
}

cmd_stop() {
  pick_layout
  local id
  for id in $nodes_a $nodes_b; do
    stop_node "$id"
  done
}

# True when something accepts connections at $1:$2 within two seconds.
reachable() {
  timeout 2 bash -c 'exec 3<>"/dev/tcp/$0/$1"' "$1" "$2" 2>/dev/null
}

# What node $1 last said about its role, from its log on this machine.
last_role() {
  local log="$BALLOT_RUN/n$1.log"
  [[ -f "$log" ]] && grep '^role ' "$log" | tail -n 1
}

cmd_status() {
  write_cluster
  local line id addr host port role
  while IFS== read -r id addr; do
    host="${addr%:*}"
    port="${addr##*:}"
    if node_running "$id"; then
      role="$(last_role "$id")"
      echo "n$id $addr running here, ${role:-no role yet}"
    elif reachable "$host" "$port"; then
      echo "n$id $addr up on the other machine"
    else
      echo "n$id $addr down or unreachable"
    fi
  done <"$(conf)"
}

client() {
  [[ -x "$BALLOT_BIN/ballot-client" ]] ||
    die "no ballot-client in $BALLOT_BIN, run cargo build --release first"
  write_cluster
  "$BALLOT_BIN/ballot-client" --cluster "$(conf)" \
    --timeout-secs "$BALLOT_TIMEOUT_SECS" "$@"
}

# The machine node $1 is on, a or b.
side_of() {
  pick_layout
  local id
  for id in $nodes_a; do
    [[ "$id" == "$1" ]] && { echo a; return; }
  done
  for id in $nodes_b; do
    [[ "$id" == "$1" ]] && { echo b; return; }
  done
  die "there is no node $1, the nodes are: $nodes_a $nodes_b"
}

cmd_kill() {
  local id="${1:?kill needs a node id}" pid
  side_of "$id" >/dev/null
  node_running "$id" || die "n$id is not running on this machine"
  pid="$(pid_of "$id")"
  kill -9 "$pid"
  while kill -0 "$pid" 2>/dev/null; do sleep 0.05; done
  rm -f "$BALLOT_RUN/n$id.pid"
  echo "n$id killed"
}

cmd_restart() {
  local id="${1:?restart needs a node id}"
  side_of "$id" >/dev/null
  write_cluster
  start_node "$id"
}

# Checks that machine $1 is ready to start its nodes.
cmd_check() {
  local side="${1:?check needs a machine, a or b}" ok=0 id host port
  [[ -x "$BALLOT_BIN/ballot-node" ]] || { echo "missing $BALLOT_BIN/ballot-node, run cargo build --release"; ok=1; }
  [[ -x "$BALLOT_BIN/ballot-client" ]] || { echo "missing $BALLOT_BIN/ballot-client, run cargo build --release"; ok=1; }
  write_cluster
  case "$side" in
    a | A) host="$BALLOT_HOST_A" ;;
    *) host="$BALLOT_HOST_B" ;;
  esac
  if [[ "$host" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ && "$host" != 127.* ]] &&
    command -v hostname >/dev/null && hostname -I >/dev/null 2>&1; then
    case " $(hostname -I) 127.0.0.1 " in
      *" $host "*) ;;
      *) echo "warning: this machine has no address $host (it has: $(hostname -I))" ;;
    esac
  fi
  for id in $(nodes_on "$side"); do
    port=$((BALLOT_BASE_PORT + id))
    if node_running "$id"; then
      echo "n$id is already running"
    elif reachable "$host" "$port"; then
      echo "port $port for n$id is already in use"
      ok=1
    else
      echo "n$id can use port $port"
    fi
  done
  [[ "$ok" == 0 ]] && echo "ready"
  return "$ok"
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# Waits until node $1's own copy of key $2 is $3, for up to 20 seconds.
wait_for_copy() {
  local got="" try
  for try in $(seq 1 100); do
    got="$(BALLOT_TIMEOUT_SECS=5 client local-get "$1" "$2" 2>/dev/null || true)"
    [[ "$got" == "$3" ]] && return
    sleep 0.2
  done
  fail "n$1 has \"$got\" for $2, wanted \"$3\""
}

# Runs the whole demo on this one machine, with the two "machines" as the
# loopback addresses 127.0.0.1 and 127.0.0.2. It uses the same cluster file,
# commands and processes as a run across two machines.
cmd_local() {
  export BALLOT_HOST_A=127.0.0.1 BALLOT_HOST_B=127.0.0.2
  BALLOT_RUN="$(mktemp -d)"
  trap 'cmd_stop >/dev/null 2>&1; rm -rf "$BALLOT_RUN"' EXIT
  pick_layout
  local first_a="${nodes_a%% *}" first_b="${nodes_b%% *}" got id

  echo "== start machine A ($nodes_a) and machine B ($nodes_b)"
  cmd_start a
  cmd_start b

  echo "== write on A, read on B"
  BALLOT_TIMEOUT_SECS=20 client put greeting hello >/dev/null
  for id in $nodes_b; do
    wait_for_copy "$id" greeting hello
  done
  got="$(client get greeting)"
  [[ "$got" == hello ]] || fail "a read through the leader gave \"$got\""
  echo "B's nodes hold greeting=hello"

  echo "== kill n$first_a on A"
  cmd_kill "$first_a"
  BALLOT_TIMEOUT_SECS=20 client put after kill >/dev/null
  got="$(client get greeting)"
  [[ "$got" == hello ]] || fail "greeting is \"$got\" after the kill"
  for id in $nodes_a $nodes_b; do
    [[ "$id" == "$first_a" ]] && continue
    wait_for_copy "$id" after kill
  done
  echo "the other nodes still serve and agree"

  echo "== restart n$first_a"
  cmd_restart "$first_a"
  wait_for_copy "$first_a" after kill
  echo "n$first_a caught up"
  echo "PASS"
}

main() {
  local command="${1:-}"
  shift || true
  case "$command" in
    layout) print_layout | sort -n ;;
    start) cmd_start "$@" ;;
    stop) cmd_stop ;;
    check) cmd_check "$@" ;;
    local) cmd_local ;;
    status) cmd_status ;;
    kill) cmd_kill "$@" ;;
    restart) cmd_restart "$@" ;;
    put | get | del | local-get) client "$command" "$@" ;;
    "" | help | -h | --help) usage ;;
    *) die "unknown command $command, try --help" ;;
  esac
}

main "$@"
