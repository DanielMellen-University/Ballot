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
  unshare -Urnm true 2>/dev/null || {
    echo "netns-rehearsal: cannot make a user namespace here" >&2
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

make_machines
echo "two machines: A $addr_a, B $addr_b"
