# TCP client and cluster setup

[Back to Ballot](../README.md).

## Client commands

Pass the complete address list of a cluster you started as `--nodes`, or
give the same cluster file to the client and nodes with `--cluster`.
The disposable [Linux launcher](loopback-demo.py) gathers its own dynamic
list. It uses Python selectors on subprocess pipes, which native Windows
selectors do not support.

| Command | What it asks for |
| --- | --- |
| `put KEY VALUE` | Create or replace a key through the leader. |
| `get KEY` | Ask the leader for a linearizable read. |
| `del KEY` | Remove a key through the leader. |
| `local-get NODE KEY` | Read one node's own copy for debugging; it can lag. |
| `shell` | Read one command per line. On a terminal it shows a prompt. |

A successful write prints `OK`. A missing read prints `(nil)` and exits 3.
Exit 2 means a bad command line; exit 1 means the request did not get a
usable answer. A request that times out can still commit. The shell supports
quoted keys or values containing spaces and includes `help` and `exit`.

## TCP transport details

Each node keeps its state in `--data-dir` with `DiskStorage` (or Bedrock, with
`--storage bedrock` on a build made with `--features bedrock`), so stopping a
node and starting it again with the same arguments picks up where it left
off. A node prints its role and term as they change, for example `role leader
term 1 leader n1`.

- `put`, `get` and `del` go to the leader. The client follows a "not the
  leader" answer to the node it names and tries the next node when one does
  not answer. `get` is a ReadIndex read. `local-get N` reads node N's own
  state, which can trail the leader. A missing key exits with 3.
- Messages are length-prefixed binary frames on a plain TCP stream, in the
  same byte layout the disk files use. Log entries, membership lists and
  whole snapshots all travel in them.
- Every node dials its peers itself and reconnects with a growing pause when
  a connection breaks. Messages queued for an unreachable peer are dropped,
  which Raft already tolerates, instead of piling up.
- One node loop drives Raft, separate from the TCP transport workers: a tick clock (`--tick-ms`, default 20, so
  elections take 200 to 400 ms) and the messages that arrive.
  `--snapshot-every` sets how many applied entries trigger a snapshot.
  `--buffered` skips fsync, for tests that only kill the process.

## Across machines

Nodes on different machines read one cluster file, with a line `ID=HOST:PORT`
for each node. The following example assumes a private, controlled network:

```
1=192.168.1.10:7001
2=192.168.1.10:7002
3=192.168.1.11:7003
```

```sh
ballot-node --id 3 --listen 192.168.1.11:7003 --cluster cluster.conf --data-dir /var/lib/ballot/n3
ballot-client --cluster cluster.conf put greeting hello
```

The address in the file is the one the other nodes dial. Without `--listen` a
node binds every interface at its own port, and prints `advertise HOST:PORT`
so you can check it matches. [two-machine-demo.md](two-machine-demo.md)
has the full steps for two machines, including ports and firewall rules, with
`scripts/two-machine-demo.sh` to start, kill and read from each side.

The member list is fixed by `--peers` or `--cluster` when the cluster first starts. Adding
and removing members over the network is not wired up yet. There is no
authentication or encryption, so bind to a trusted network.

`tests/two_machine.rs` starts the same layout the demo uses, split over two
loopback addresses from one cluster file. It writes through one side and reads
from the other, kills each node in turn, loses a whole side and brings it back,
and runs a five node split. `tests/two_machine_script.rs` and
`tests/two_machine_netns.rs` run the demo scripts, the second inside two Linux
network namespaces joined by a virtual cable.

`tests/tcp_cluster.rs` starts three node processes on port zero, hands them
each other's ports over standard input, waits for a leader, replicates a
write and reads it on the other nodes. It also kills the leader, checks the
others elect a new one and keep accepting writes, and restarts the old leader
from its data directory.

## Reading a timeout

A timed-out write is ambiguous: it may have reached the leader but its reply
may have been lost. Read the key through the leader before deciding what to
do next. A lagging `local-get` is not evidence that a committed write
disappeared. If a disposable run fails repeatedly, verify matching peer
lists, separate data directories, and loopback bindings before changing
ports or starting new nodes.
