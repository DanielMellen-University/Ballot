# Two-machine demo

Ballot runs as separate processes that talk over TCP. This demo splits one
cluster across two machines and shows three things:

1. A write made through one machine is read on the other.
2. Killing a node leaves a majority that keeps serving.
3. A node that comes back catches up on what it missed.

`scripts/two-machine-demo.sh` does the starting, stopping, writing and killing,
so both machines run the same few commands.

## Layout

The cluster is the same list of nodes on both machines. Node N listens on port
7000 + N. Each machine starts only the nodes that belong to it.

| Layout | Machine A | Machine B | Survives |
| --- | --- | --- | --- |
| 3 nodes (default) | 1, 2 | 3 | any one node, or all of machine B |
| 5 nodes (`BALLOT_LAYOUT=5`) | 1, 2, 3 | 4, 5 | any two nodes, or all of machine B |

A write commits once a majority of the nodes has it. With two machines one of
them always holds the majority, so losing that one stops writes until it comes
back. This is true of any two-machine split, not of this setup. Reads from a
node's own copy (`local-get`) still answer from what it already applied.

## What you need

- The same Ballot checkout on both machines, built with `cargo build --release`.
- `bash`, plus `ps` and `timeout` from the usual system tools. Nothing else.
- A network path between the machines: a home LAN, a VPN or a tailnet.
- No authentication or encryption exists, so use a network you trust. Nodes
  listen on every interface.

## Addresses and ports

Pick one address for each machine that the other machine can reach, for
example `192.168.1.10` for A and `192.168.1.11` for B. A host name works too
if both machines resolve it. Every node uses one TCP port for both its peers
and its clients.

| Node | Port |
| --- | --- |
| 1 | 7001 |
| 2 | 7002 |
| 3 | 7003 |
| 4 | 7004 |
| 5 | 7005 |

Change the starting point with `BALLOT_BASE_PORT` if 7000 is taken.

Nodes keep their state in Ballot's own files by default. To use Bedrock's raft
log instead, build with `cargo build --release --features bedrock` on both
machines and set `BALLOT_STORAGE=bedrock` in `demo.env`.

### Firewall

Each machine must accept inbound TCP on the ports of its own nodes from the
other machine. Nothing has to be opened outward, and the nodes on one machine
reach each other through that machine's own address.

With `ufw`, on machine A (nodes 1 and 2), allowing only machine B:

```sh
sudo ufw allow from 192.168.1.11 to any port 7001:7002 proto tcp
```

and on machine B (node 3):

```sh
sudo ufw allow from 192.168.1.10 to any port 7003 proto tcp
```

With `firewalld`, open the same ports in the zone of the network the machines
share, for example `sudo firewall-cmd --add-port=7001-7003/tcp`. For a 5 node
layout, open 7001 to 7003 on A and 7004 to 7005 on B. Cloud machines also need
the rule in their security group.

## Steps

Run these on both machines unless a step says which one.

### 1. Build and configure

```sh
git clone https://github.com/DanielMellen-University/Ballot.git
cd Ballot
cargo build --release
```

Use the same commit on both. Then set the two addresses the same way on both
machines. Putting them in a file keeps them for later shells:

```sh
cat > demo.env <<'EOF'
export BALLOT_HOST_A=192.168.1.10
export BALLOT_HOST_B=192.168.1.11
EOF
source demo.env
scripts/two-machine-demo.sh layout
```

`layout` prints the cluster file. It must be identical on both machines:

```
1=192.168.1.10:7001
2=192.168.1.10:7002
3=192.168.1.11:7003
```

### 2. Check each machine

On machine A run `scripts/two-machine-demo.sh check a`, and on machine B run
`scripts/two-machine-demo.sh check b`. Each looks for the binaries, warns if
the machine does not own the address you gave it, and tests that its ports are
free. Both should end with `ready`.

### 3. Start the nodes

On machine A:

```sh
scripts/two-machine-demo.sh start a
```

On machine B:

```sh
scripts/two-machine-demo.sh start b
```

Each node prints the address it tells the others to dial, for example
`n3 started: advertise 192.168.1.11:7003`. The order does not matter, because
a node keeps retrying peers that are not up yet. Within a second or so the
cluster elects a leader. `status` shows which node is where:

```sh
scripts/two-machine-demo.sh status
```

```
n1 192.168.1.10:7001 running here, role leader term 1 leader n1
n2 192.168.1.10:7002 running here, role follower term 1 leader n1
n3 192.168.1.11:7003 up on the other machine
```

### 4. Write on A, read on B

On machine A:

```sh
scripts/two-machine-demo.sh put greeting hello
```

It prints `OK` once a majority of the nodes has the write. On machine B, read
it two ways:

```sh
scripts/two-machine-demo.sh get greeting          # through the leader
scripts/two-machine-demo.sh local-get 3 greeting  # node 3's own copy
```

Both print `hello`. The second one proves the value was copied onto machine B
and is not being fetched from machine A. `local-get` can lag the leader by a
moment, so run it again if it prints `(nil)` right after the write.

Writing the other way round works the same. A key that is not there prints
`(nil)` and exits with 3.

### 5. Kill a node, keep serving

On machine A, kill node 1 hard, which is what a power loss looks like:

```sh
scripts/two-machine-demo.sh kill 1
```

Nodes 2 and 3 are two of three, so they elect a new leader if needed and carry
on. From either machine:

```sh
scripts/two-machine-demo.sh put after kill
scripts/two-machine-demo.sh get greeting
```

The write prints `OK` and the read still prints `hello`. Kill node 3 on
machine B instead and the same holds, since nodes 1 and 2 are a majority.

### 6. Bring it back

```sh
scripts/two-machine-demo.sh restart 1
scripts/two-machine-demo.sh local-get 1 after
```

Node 1 reads its old state from disk, hears from the leader and receives what
it missed, so the second command prints `kill`. Allow a moment for it.

### 7. Stop

`scripts/two-machine-demo.sh stop` stops every node this machine started.
Data and logs stay in `demo-run/` (set `BALLOT_RUN` to move it). Delete that
folder to start over with an empty store.

## How to tell it worked

| Check | Expected |
| --- | --- |
| `layout` on both machines | The same three or five lines |
| `status` after both starts | One node says `role leader`, the rest name it |
| `put` on A, `local-get 3` on B | `hello`, read from node 3's own copy |
| `kill 1`, then `put` and `get` | `OK` and the old value, with node 1 gone |
| `restart 1`, then `local-get 1` | The write made while it was down |

Each node's log is `demo-run/nN.log`. It shows `role leader term T leader nN`
lines as leadership changes. A kill makes the survivors print a new term a
fraction of a second to a few seconds later.

## Rehearse it on one machine first

Two commands run the same scripts without a second machine:

```sh
scripts/two-machine-demo.sh local
scripts/netns-rehearsal.sh
```

`local` puts the two machines on the loopback addresses 127.0.0.1 and
127.0.0.2 and runs every step above, ending in `PASS`. `netns-rehearsal.sh`
gives each machine its own Linux network namespace and address with a virtual
cable between them, so traffic crosses a real network stack. It also pulls the
cable to machine B and plugs it back in. It needs no root, and exits with 77
where the system does not allow unprivileged namespaces. Both run as part of
`cargo test`.

On December 15, 2026, the demo passed on two virtual machines running on one
host, at commit f90a1c97. A write on the first VM was read on the second, and
killing a node left a majority serving.

## When it does not work

| Symptom | Likely cause |
| --- | --- |
| `status` shows the other machine's nodes as down | Firewall, wrong `BALLOT_HOST_*`, or that machine has not started yet. Test with `bash -c 'exec 3<>/dev/tcp/192.168.1.11/7003'` |
| `check` warns that the machine has no such address | `BALLOT_HOST_A` or `BALLOT_HOST_B` is not an address of this machine, or the two are swapped |
| `port 7001 for n1 is already in use` | Something else holds the port. Set `BALLOT_BASE_PORT` the same way on both machines |
| A node logs a warning about advertising | The cluster file and the listening port disagree. Both machines need the same `BALLOT_*` settings |
| `put` hangs and then fails with `no node answered in time` | No majority is reachable. Run `status` on both machines. Losing the machine that holds the majority does this |
| `get` works but `local-get` prints `(nil)` | The node has not applied the write yet, or it is behind after a restart. Try again |

Both machines must run the same build and the same layout settings. A node
started with a different list of nodes will not agree with the others about who
is in the cluster.
