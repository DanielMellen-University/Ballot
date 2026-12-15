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
| 5 nodes (`BALLOT_LAYOUT=5`) | 1, 2, 3 | 4, 5 | any two nodes on one machine, or all of machine B |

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
