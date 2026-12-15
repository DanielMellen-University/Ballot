#!/usr/bin/env bash
# Rehearses the two-machine demo on one Linux box with two network namespaces.
#
# Each namespace has its own network stack and its own address, joined by a
# virtual cable, so the nodes really cross a network and nothing is shared
# between the two "machines" except the disk. It needs no root: it makes the
# namespaces inside a user namespace.
#
#   scripts/netns-rehearsal.sh
#
# Exits 0 when the demo passes, 77 when this machine cannot make namespaces.

set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(dirname "$here")"

if [[ "${1:-}" != inner ]]; then
  command -v ip >/dev/null || { echo "netns-rehearsal: the ip command is missing" >&2; exit 77; }
  unshare -Urnm bash -c 'mount -t tmpfs none /run && ip netns add probe' 2>/dev/null || {
    echo "netns-rehearsal: cannot make network namespaces here" >&2
    exit 77
  }
  exec unshare -Urnm bash "${BASH_SOURCE[0]}" inner
fi

addr_a=10.77.0.1
addr_b=10.77.0.2

# Machine A is the namespace ma and machine B is mb.
make_machines() {
  mount -t tmpfs none /run
  ip netns add ma
  ip netns add mb
  ip link add va type veth peer name vb
  ip link set va netns ma
  ip link set vb netns mb
  ip netns exec ma ip addr add "$addr_a/24" dev va
  ip netns exec mb ip addr add "$addr_b/24" dev vb
  ip netns exec ma ip link set va up
  ip netns exec mb ip link set vb up
  ip netns exec ma ip link set lo up
  ip netns exec mb ip link set lo up
}

work="$(mktemp -d)"
mkdir -p "$work/a" "$work/b"

# Runs the demo script as machine A or machine B, each with its own run folder.
on_a() {
  ip netns exec ma env BALLOT_RUN="$work/a" BALLOT_HOST_A="$addr_a" BALLOT_HOST_B="$addr_b" \
    "$here/two-machine-demo.sh" "$@"
}
on_b() {
  ip netns exec mb env BALLOT_RUN="$work/b" BALLOT_HOST_A="$addr_a" BALLOT_HOST_B="$addr_b" \
    "$here/two-machine-demo.sh" "$@"
}

cleanup() {
  on_a stop >/dev/null 2>&1 || true
  on_b stop >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# Waits until `$1 local-get NODE KEY` prints WANT, for up to 20 seconds.
wait_for_copy() {
  local machine="$1" node="$2" key="$3" want="$4" got="" try
  for try in $(seq 1 100); do
    got="$(BALLOT_TIMEOUT_SECS=5 "$machine" local-get "$node" "$key" 2>/dev/null || true)"
    [[ "$got" == "$want" ]] && return
    sleep 0.2
  done
  fail "n$node has \"$got\" for $key, wanted \"$want\""
}

make_machines
echo "two machines: A $addr_a, B $addr_b"

echo "== check and start"
on_a check a
on_b check b
on_a start a
on_b start b

echo "== write on A, read on B"
on_a put greeting hello >/dev/null
wait_for_copy on_b 3 greeting hello
[[ "$(on_b get greeting)" == hello ]] || fail "B read the wrong value through the leader"
echo "B holds greeting=hello"

echo "== kill n1 on A, then write from B"
on_a kill 1
on_b put after kill >/dev/null
[[ "$(on_a get greeting)" == hello ]] || fail "greeting was lost with n1"
wait_for_copy on_a 2 after kill
wait_for_copy on_b 3 after kill
echo "n2 and n3 serve and agree without n1"

echo "== restart n1"
on_a restart 1
wait_for_copy on_a 1 after kill
echo "n1 caught up"

echo "== pull the cable to B"
ip netns exec mb ip link set vb down
on_a put during cut >/dev/null
[[ "$(on_a get during)" == cut ]] || fail "A lost its majority when B went away"
if BALLOT_TIMEOUT_SECS=3 on_b put refused no >/dev/null 2>&1; then
  fail "B accepted a write with no majority"
fi
echo "A's two nodes keep serving and B refuses writes"

echo "== plug the cable back in"
ip netns exec mb ip link set vb up
wait_for_copy on_b 3 during cut
wait_for_copy on_b 3 after kill
echo "n3 caught up"
echo PASS
