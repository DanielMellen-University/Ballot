# Ballot

Ballot is a distributed key-value store written in Rust. It keeps several copies of the data on different nodes and uses the Raft consensus algorithm to keep them in sync. A write counts only once a majority of nodes has stored it, so the store keeps serving reads and writes when a minority of nodes crash or the network drops, delays or reorders messages.

It is written in stable Rust with no dependencies by default. An optional feature stores node state in [Bedrock](https://github.com/DanielMellen-University/Bedrock) instead of Ballot's own files.

## Features

- **Leader election and log replication.** Nodes elect one leader per term, and the leader copies each write to the other nodes.
- **Key-value store.** `put`, `get` and `delete`, with client ids and sequence numbers so a retried request is applied once.
- **Linearizable reads.** Reads go through ReadIndex, so a read never returns a value older than a write that already finished.
- **Persistence.** Each node saves its term, vote and log before replying, and recovers from its files after a restart.
- **Snapshots and log compaction.** Nodes fold old log entries into snapshots and send snapshots to followers that fell behind.
- **Membership changes.** Nodes can be added and removed one at a time while the cluster runs (in the simulator; see [Known limits](#known-limits)).
- **Real TCP.** Nodes run as separate processes and talk over TCP, on one machine or across machines.
- **Deterministic simulation.** A seeded simulated network with drops, delay, reordering, duplicates, partitions, crashes and restarts.
- **Chaos tests.** Many seeds of random faults, checking Raft's safety rules after every tick.

## Requirements

- Rust 1.88 or newer. Ballot uses let chains, which need 1.88.
- `bash` and the usual system tools for the demo scripts.
- For the Bedrock feature, network access to fetch Bedrock from GitHub on the first build.

## Build and test

```sh
git clone https://github.com/DanielMellen-University/Ballot.git
cd Ballot
cargo build --release
cargo test
```

The programs are `target/release/ballot-sim`, `target/release/ballot-node` and `target/release/ballot-client`. Every program prints its options with `--help`.

## Run the simulation

`ballot-sim` runs a cluster on the simulated network in one process and prints what happens: an election, writes and reads, a leader crash and restart, and a network split that heals. Time is counted in ticks. The same options always print the same story.

```sh
cargo run --release --bin ballot-sim
```

```text
ballot simulation: 3 nodes, seed 1, reliable network

== elect a leader
tick 10: n1 is a follower in term 1
tick 10: n2 became leader of term 1
tick 10: n3 is a follower in term 1
  n1 follower term 1 commit 0 keys 0 | n2 leader term 1 commit 1 keys 0 | n3 follower term 1 commit 0 keys 0

== write three keys and read them back
tick 11: put greeting hello
tick 12: put color blue
tick 13: put count 3
tick 14: get greeting = hello
tick 15: get missing = (nil)
  n1 follower term 1 commit 4 keys 3 | n2 leader term 1 commit 4 keys 3 | n3 follower term 1 commit 4 keys 3

== crash the leader
tick 15: crashed n2
tick 27: n1 became leader of term 2
tick 27: n3 is a follower in term 2
  n1 leader term 2 commit 5 keys 3 | n2 down | n3 follower term 2 commit 4 keys 3
tick 28: put after-crash still here
tick 29: get greeting = hello

== restart n2
tick 29: restarted n2
tick 30: n2 stepped down, now a follower in term 2
  n1 leader term 2 commit 6 keys 4 | n2 follower term 2 commit 6 keys 4 | n3 follower term 2 commit 6 keys 4

== cut one follower off from the rest
tick 89: n2 is cut off from n1, n3
tick 90: put during-split written
tick 105: n2 started an election for term 3
  n1 leader term 2 commit 7 keys 5 | n2 candidate term 3 commit 6 keys 4 | n3 follower term 2 commit 7 keys 5

== heal the split
tick 110: all links restored
tick 111: n1 stepped down, now a follower in term 3
tick 121: n2 is a follower in term 3
tick 121: n3 became leader of term 3
  n1 follower term 3 commit 8 keys 5 | n2 follower term 3 commit 8 keys 5 | n3 leader term 3 commit 8 keys 5

== delete a key
tick 191: del color (removed blue)
tick 192: get color = (nil)

== final state
  n1 follower term 3 commit 9 keys 4 | n2 follower term 3 commit 9 keys 4 | n3 leader term 3 commit 9 keys 4
all 3 nodes agree on 4 keys: after-crash=still here count=3 during-split=written greeting=hello
done: 232 ticks, 10 client requests
```

The cut-off follower starts an election because it stops hearing from the leader, but it cannot win without the others. When the split heals, its newer term makes the old leader step down and a new election follows.

Options:

| Option | Meaning |
| --- | --- |
| `--nodes N` | Nodes in the cluster, 3 to 9 (default 3) |
| `--seed N` | Seed for elections and the network (default 1) |
| `--lossy` | Drop, delay, duplicate and reorder some messages |
| `--no-crash` | Skip crashing and restarting the leader |
| `--no-partition` | Skip the network split |

```sh
cargo run --release --bin ballot-sim -- --nodes 5 --seed 7 --lossy
```

While the leader is down and the network is lossy, the other nodes can keep splitting the vote. If no new leader appears within 400 ticks, the simulation brings the crashed leader back early and says so in the output.

## Run three nodes on one machine

Each `ballot-node` is one cluster member. Start three of them in one terminal:

```sh
PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
for id in 1 2 3; do
  target/release/ballot-node --id $id --peers $PEERS --data-dir /tmp/ballot/n$id &
done
```

Then use `ballot-client` from another terminal:

```sh
target/release/ballot-client --nodes $PEERS put greeting hello
target/release/ballot-client --nodes $PEERS get greeting
target/release/ballot-client --nodes $PEERS local-get 2 greeting
target/release/ballot-client --nodes $PEERS del greeting
```

`put` and `del` print `OK`. `get` prints the value, or `(nil)` and exit code 3 when the key does not exist. `local-get N KEY` reads node N's own copy, which can trail the leader for a moment.

Stop one node and the other two keep working, since two of three is a majority:

```sh
kill %1
target/release/ballot-client --nodes $PEERS put after kill
target/release/ballot-client --nodes $PEERS get greeting
```

Stop the rest with `kill` or `pkill ballot-node`. Each node keeps its state in its `--data-dir`, so starting it again with the same arguments picks up where it left off. Delete `/tmp/ballot` to start over.

### Client shell

`shell` reads commands from standard input, one per line, which is handy for typing several commands or piping a script:

```sh
target/release/ballot-client --nodes $PEERS shell
```

```text
ballot> put greeting "hello there"
OK
ballot> get greeting
hello there
ballot> exit
```

The prompt appears only when input is a terminal. Quotes keep spaces inside a key or value, and `help` lists the commands.

### Client exit codes

| Code | Meaning |
| --- | --- |
| 0 | Done |
| 1 | No node answered in time, or a node sent a bad reply |
| 2 | The command line is wrong |
| 3 | The key does not exist (`get` and `local-get`) |

A request that times out may still commit later.

## Two-machine demo

The demo splits one cluster across two machines: two nodes on machine A and one on machine B. It shows that a write made on one machine is read on the other, that killing a node leaves a majority serving, and that a restarted node catches up.

The short version, with the full steps, ports and firewall rules in [docs/two-machine-demo.md](docs/two-machine-demo.md):

1. Build the same commit with `cargo build --release` on both machines.
2. Set `BALLOT_HOST_A` and `BALLOT_HOST_B` to the two addresses, the same way on both machines.
3. Run `scripts/two-machine-demo.sh check a` on A and `check b` on B.
4. Start the nodes with `scripts/two-machine-demo.sh start a` on A and `start b` on B.
5. Write on A with `scripts/two-machine-demo.sh put greeting hello`, and read on B with `get greeting` and `local-get 3 greeting`.
6. Kill a node with `scripts/two-machine-demo.sh kill 1`, check that writes still work, then bring it back with `restart 1`.
7. Stop with `scripts/two-machine-demo.sh stop` on each machine.

Without a second machine, the same steps run on one machine:

```sh
scripts/two-machine-demo.sh local
scripts/netns-rehearsal.sh
```

`local` puts the two sides on 127.0.0.1 and 127.0.0.2. `netns-rehearsal.sh` gives each side its own Linux network namespace joined by a virtual cable. Both end in `PASS` and run as part of `cargo test`. On December 15, 2026, the demo passed on two virtual machines running on one host, at commit f90a1c97. A write on the first VM was read on the second, and killing a node left a majority serving.

## Bedrock storage

`ballot::storage::BedrockStorage` keeps a node's term, vote, log and snapshots in [Bedrock](https://github.com/DanielMellen-University/Bedrock)'s raft log, one checksummed journal per node. It is behind the `bedrock` feature, so a default build still has no dependencies:

```sh
cargo test --features bedrock
cargo build --release --features bedrock
target/release/ballot-node --storage bedrock --id 1 --peers $PEERS --data-dir /var/lib/ballot/n1
```

The feature pulls Bedrock 1.0.0 as a Git dependency pinned to its `v1.0.0` tag. Each log entry goes into Bedrock as an opaque payload that carries Ballot's own entry encoding, so membership changes and client sessions in the log need nothing from Bedrock. Snapshots keep their member list. Bedrock holds the log in memory and has no file lock, so one process should own a data directory at a time.

The election, replication, membership, snapshot, read-index and key-value tests have copies that run on Bedrock-backed nodes (`tests/bedrock_*.rs`), `tests/storage.rs` runs the storage suite on it, and `tests/bedrock_recovery.rs` covers torn, damaged and failed writes.

## Chaos tests

`tests/chaos` runs the Raft nodes through random faults on the simulated network and checks Raft's safety rules after every tick: election safety, log matching, leader completeness, state machine safety, terms that never go down, one vote per term, and leaders that only append. Each seed combines partitions, lost, delayed, reordered and duplicated messages, crashes and restarts, membership changes, snapshots and client writes. At the end the network heals and every member must hold the same committed log.

The seeds are fixed in `tests/chaos/suites.rs`, so a green run always means the same seeds passed. A failure prints the seed, the backend, the tick, the rule and the last faults, plus the command that replays it:

```sh
CHAOS_SEED=2017 cargo test --test chaos memory_five -- --nocapture
CHAOS_SEEDS=5000..5200 cargo test --test chaos memory_five
```

The default suites take about 15 seconds in a debug build. A longer run over fresh seeds is ignored by default:

```sh
cargo test --release --features bedrock --test chaos -- --ignored --nocapture
```

## Known limits

- The member list of a TCP cluster is fixed by `--peers` or `--cluster` when the cluster first starts. Adding and removing members works in the simulator, but is not wired up over the network.
- There is no authentication or encryption. Run nodes on a trusted network.
- Keys and values are text on the command line. The store itself handles arbitrary bytes.

## How it works

The sections below describe the main modules. [DESIGN.md](DESIGN.md) explains the design decisions, [ROADMAP.md](ROADMAP.md) lists the milestones, and [BACKLOG.md](BACKLOG.md) is the ranked feature list.

### Raft roles and terms

`ballot::consensus::Node` starts as a follower and loads the saved term and
vote from its storage backend. A new campaign increments the term and
persists a self-vote before making the node a candidate. An observed
higher term is saved before any candidate or leader steps down, and
clears the old vote. Stale terms do not affect the role or vote.

`confirm_campaign` accepts only the node's current candidate term. The
caller is responsible for verifying a quorum first; this module does not
implement network messages, elections, replication or leader timers.

### Deterministic network simulator

`ballot::sim_network::SimNetwork` takes owned messages with sender and
receiver IDs. Drive it from a test: `send` queues a message, `advance`
moves simulated time, and `pop_ready` delivers one due message at a time.
A healthy network delivers immediately in send order. Pass a seed to
reproduce the same loss, delay and delivery order for the same operations.

Tests can set a loss rate, add random delay, shuffle equal-tick deliveries,
or block links in either direction. Partition changes affect messages sent
or polled while their link is blocked. Pending messages on a blocked link
are dropped when polled; healing it does not replay messages already lost.

This transport uses no sockets, threads or wall clock. Raft timers,
elections and TCP are separate work.

### Log replication

`ballot::raft::Raft` is a full Raft node: it runs elections with RequestVote and
replicates the log with AppendEntries. Call `propose` on the leader to append a
command. The leader sends new entries to each follower, tracks the next and
matching index per follower, and commits an entry once a majority stores it.
Committed entries are applied in log order.

- A new leader appends a no-op from its own term. It only commits by
  counting replicas for entries from its current term, so an older entry
  commits along with that no-op and never on its own (Figure 8 in the Raft
  paper).
- A follower accepts entries only when the entry just before them matches
  its log. On a mismatch it tells the leader where to retry, skipping a
  whole conflicting term at once. It cuts its log only at the first real
  conflict and saves new entries before it replies.
- The leader sends heartbeats every few ticks, well inside the election
  timeout, so a healthy leader keeps its term.

`ballot::raft::RaftCluster` runs nodes over the simulated network and can crash
and restart them. `tests/replication.rs` checks after every tick that no term
has two leaders, logs that share an index and term share the whole prefix
before it, and a committed entry never changes, across seeds with drops,
delay, reordering, partitions and crashes.

### Key-value store and clients

`ballot::kv::KvStore` is the state machine. Every node applies the committed
log to its own store in log order, so stores that reach the same index hold
the same data. Put, get and delete each answer with a value: the value read,
or the value a put replaced or a delete removed.

- Each client request carries a client id and a sequence number. The store
  remembers the latest request and answer per client. When a retry lands in
  the log a second time, after a timeout or a leader change, the store skips
  it and the client gets the first answer back, so a write is never applied
  twice.
- Only the leader takes requests. Any other node answers with
  `KvError::NotLeader { leader_hint }`, and `KvClient` goes to that node next.
  A node that takes a request but never answers, such as an old leader cut
  off from the majority, is skipped after `RETRY_TICKS`.
- Gets skip the log and use ReadIndex, described below.
- `KvStore::snapshot` and `KvStore::restore` turn the store, client
  sessions included, into `Storage` snapshot bytes and back.

`ballot::kv::KvCluster` puts a store on every node of a `RaftCluster`.
`tests/kv.rs` runs several clients at once across seeds with drops, delay,
reordering, partitions, crashes and restarts. It checks that every answer
matches a replay of the committed log, that a write that finished before
another started sits earlier in the log, that every get fits a point in the
log consistent with real time, and the Raft safety rules.

### Linearizable reads

Gets never touch the log. The leader serves them with ReadIndex
(`Raft::read_index`), so a read never returns a value older than a write
that already finished.

- The leader notes its commit index as the read index, then sends a fresh
  round of AppendEntries. Every message carries a round number and every
  reply echoes it.
- Once a majority, counting the leader, has replied in the leader's term to
  that round or a later one, no newer leader can exist, so nothing past the
  read index can have committed elsewhere. The leader answers from its store
  as soon as the store has applied up to the read index.
- A new leader does not know everything older leaders committed until its
  own no-op commits. Until then a read waits and only picks its read index
  after that.
- A leader that steps down, crashes or restarts drops its pending reads, and
  the client gets `Poll::Lost` and retries on the new leader. A leader cut
  off from the majority never confirms a read, so the client gives up on it
  after `RETRY_TICKS`.
- A single node is its own majority and answers at once.

`tests/read_index.rs` checks that gets add nothing to the log, that a new
leader waits for its no-op, that cut-off, crashed and restarted leaders fail
their reads, and that reads during leader changes, snapshots and full disk
restarts never go back in time. `ReadCheck::SkipQuorum` turns the majority
check off; `tests/kv.rs` uses it to show an old leader then serves a stale
read and the history checker rejects it.

### Snapshots and log compaction

`KvCluster::take_snapshot` saves a node's store, client sessions included,
as a snapshot and trims its log up to there. `KvCluster::set_snapshot_threshold`
does the same on every node once it has applied that many entries past its
last snapshot.

- `Raft::compact` only takes a snapshot of applied entries, with the term
  the log has for its last one, so a snapshot never holds anything
  uncommitted.
- When a follower needs an entry the leader has already folded away, the
  leader sends its whole snapshot with InstallSnapshot. The follower saves
  it, keeps any log entries after it that still agree, and loads its store
  from it. A snapshot that does not reach past the follower's commit index,
  late or duplicated, changes nothing.
- AppendEntries that start inside a follower's snapshot skip ahead to it,
  since everything there is committed. Votes compare against the snapshot's
  last index and term when the log after it is empty.
- A restarted node counts its snapshot as committed, loads its store from
  it and replays only the entries after it.

`tests/snapshot.rs` has a partitioned follower install a snapshot and catch
up, a crashed follower do the same on disk, stale and duplicate
InstallSnapshot messages, and a whole cluster restarting from snapshots plus
log tails. `tests/kv.rs` runs the fault workloads with snapshots every one
to eight entries, in memory and on disk, and checks every answer is still
linearizable.

### Persistence and restart

`ballot::storage::DiskStorage` keeps a node's term, vote, log, snapshot and
key-value data in files in one directory. Each storage call writes and syncs
before it returns, and a node only replies after its storage calls finish,
so a vote or an accepted entry is always on disk before anyone hears about
it. Files are lists of checksummed records. A crash in the middle of an
append leaves a torn last record, which opening the store drops; damage a
crash can't explain is reported as corrupt.

`RaftCluster::on_disk` and `KvCluster::on_disk` give every node its own
directory. `restart` closes a crashed node's files and opens them again, and
calling `on_disk` on the same directory brings a whole stopped cluster back.
A restarted node keeps its term, vote, snapshot and log, loads its KV store
from the snapshot, then relearns the commit index from the leader and
replays the committed entries after the snapshot.

#### Bedrock storage

`ballot::storage::BedrockStorage` keeps the same state in [Bedrock](https://github.com/DanielMellen-University/Bedrock)'s raft log, one checksummed journal per node. It is behind the `bedrock` feature, so a default build still has no dependencies:

```sh
cargo test --features bedrock
cargo build --release --features bedrock
target/release/ballot-node --storage bedrock --id 1 --cluster cluster.conf --data-dir /var/lib/ballot/n1
```

The feature pulls Bedrock 1.0.0 as a Git dependency pinned to its `v1.0.0` tag. Each log entry goes into Bedrock as an opaque payload that carries Ballot's own entry encoding, so membership changes and client sessions in the log need nothing from Bedrock. Snapshots keep their member list. Bedrock holds the log in memory and has no file lock, so one process should own a data directory at a time.

The election, replication, membership, snapshot, read-index and key-value tests have copies that run on Bedrock-backed nodes (`tests/bedrock_*.rs`), `tests/storage.rs` runs the storage suite on it, and `tests/bedrock_recovery.rs` covers torn, damaged and failed writes. Run them with `cargo test --features bedrock`.

`tests/disk.rs` checks reopening, torn and damaged files, and a crash
between saving a snapshot and trimming the log. `tests/restart.rs` crashes
leaders, followers, majorities and whole clusters on disk, checking after
every tick that no node votes twice in a term, no term has two leaders,
logs match, and no committed entry is lost. `tests/kv.rs` also runs the
client workload on disk with full cluster restarts and checks every answer
is linearizable.

### Membership changes

`Raft::add_server` and `Raft::remove_server` change the cluster one node at a
time while it runs. On a `RaftCluster`, `add_node` first puts a new node on
the network and `add_server` and `remove_server` ask the current leader.

- The member list is a `Command::Membership` log entry. A node uses the
  latest one in its log as soon as it is appended, and counts votes and
  acknowledgements against that list.
- The leader runs one change at a time. It refuses a new one with
  `ChangeError::Busy` until the last entry has committed, and a new leader
  first needs an entry from its own term to commit. `Raft::propose` refuses
  Membership commands so every change goes through these checks.
- A new node starts as a learner. The leader sends it the log, or a snapshot,
  without counting it, and adds it once it holds everything committed. A
  learner that stops answering is dropped after `CATCH_UP_TIMEOUT` ticks.
  `Raft::joining` builds a node with no members, which never campaigns until
  a Membership entry names it.
- A snapshot carries the member list as of its last entry, so a node that
  loads it or restarts from it knows its members without the replaced log
  entries. `DiskStorage` reads snapshots written before this field existed.
- A leader that removes itself keeps leading without counting itself, then
  steps down once the change commits. A node that is not in its own list never
  campaigns.
- A node that heard from a leader within the minimum election timeout, and a
  leader, ignore vote requests. A removed node that never heard about its
  removal cannot depose the leader by campaigning.

`tests/membership.rs` adds and removes nodes while writes, snapshots, drops,
delay, partitions, crashes and restarts go on, across 300 seeds. After every
tick it checks that no term has two leaders and that every node agrees on every
committed entry, and at the end that each committed change moved the cluster by
exactly one node and that the healed cluster still commits writes. It also
covers a leader removing itself, a removed node that never hears about it, a
new node catching up from a snapshot, and members surviving a restart from
disk.

#### TCP transport details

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
- One thread drives each node: a tick clock (`--tick-ms`, default 20, so
  elections take 200 to 400 ms) and the messages that arrive.
  `--snapshot-every` sets how many applied entries trigger a snapshot.
  `--buffered` skips fsync, for tests that only kill the process.

#### Across machines

Nodes on different machines read one cluster file, with a line `ID=HOST:PORT`
for each node, and no `--listen`:

```
1=192.168.1.10:7001
2=192.168.1.10:7002
3=192.168.1.11:7003
```

```sh
ballot-node --id 3 --cluster cluster.conf --data-dir /var/lib/ballot/n3
ballot-client --cluster cluster.conf put greeting hello
```

The address in the file is the one the other nodes dial. Without `--listen` a
node binds every interface at its own port, and prints `advertise HOST:PORT`
so you can check it matches. [docs/two-machine-demo.md](docs/two-machine-demo.md)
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

## License

MIT
