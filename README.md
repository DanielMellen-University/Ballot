# Ballot

**Status: in development.**

Ballot is a key-value store written in Rust that runs several copies on different machines and keeps them in sync with the Raft consensus algorithm. A write only counts once a majority of nodes has it, so the store keeps working if one machine dies or the network drops messages. Tests run on a simulated network with a fixed random seed, and nodes also run as separate processes over real TCP.

- [DESIGN.md](DESIGN.md) explains the locked decisions and how Raft works here.
- [ROADMAP.md](ROADMAP.md) lists the milestones.
- [BACKLOG.md](BACKLOG.md) is the ranked list of features to build.

## Build and test

```sh
cargo build
cargo test
```

## Raft roles and terms

`ballot::consensus::Node` starts as a follower and loads the saved term and
vote from its storage backend. A new campaign increments the term and
persists a self-vote before making the node a candidate. An observed
higher term is saved before any candidate or leader steps down, and
clears the old vote. Stale terms do not affect the role or vote.

`confirm_campaign` accepts only the node's current candidate term. The
caller is responsible for verifying a quorum first; this module does not
implement network messages, elections, replication or leader timers.

## Deterministic network simulator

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

## Log replication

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

## Key-value store and clients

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

## Linearizable reads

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

## Snapshots and log compaction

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

## Persistence and restart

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

### Bedrock storage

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

## Membership changes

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

## Chaos tests

`tests/chaos` runs the Raft nodes through random faults on the simulated network and checks Raft's safety rules after every tick. Each seed builds a cluster and runs 1200 to 2000 ticks of faults and client writes: partitions (one node cut off, a minority split off, a single link blocked one way), lost, delayed, reordered and duplicated messages, crashes and restarts, nodes joining and leaving, and snapshots. Then it heals the network, restarts every node, and requires one leader, every join finished and the same committed log on every member.

The rules it checks:

- Election safety: no term ever has two leaders.
- Log matching: two logs with the same index and term hold the same entry, and the same entries before it.
- Leader completeness: a new leader holds every entry committed in an earlier term.
- State machine safety: no index is ever committed or applied with two different entries, on any node, at any time.
- Terms never go down, a node votes once per term, and a leader only appends to its log.

The checks are plain functions over a summary of each node, and `tests/chaos/checker.rs` has a test with a hand-built violation for each one. Everything random comes from the seed, so a failure prints the seed, the backend, the tick, the rule and the last faults, plus the command that replays it. This is the shape of the report (made up, nothing has failed):

```text
seed 2017 on memory broke a safety rule at tick 912: election safety: n2 and n4 both lead term 31
recent faults:
  t871 Split([n1, n2])
  ...
replay: CHAOS_SEED=2017 cargo test --test chaos memory_five -- --nocapture
```

`CHAOS_SEEDS=5000..5200` runs a different range of a suite.

The seeds in `cargo test` are fixed in `tests/chaos/suites.rs`:

| Suite | Nodes | Backend | Faults | Seeds |
| --- | --- | --- | --- | --- |
| `memory_three` | 3 | memory | partitions, loss, delay, reorder, duplicates, crashes | 1000..1040 |
| `memory_five` | 5 | memory | same | 2000..2030 |
| `memory_compaction` | 3 | memory | same, plus snapshots | 3000..3030 |
| `memory_membership` | 3 | memory | same, plus joins and leaves | 4000..4030 |
| `memory_everything` | 5 | memory | all of the above | 5000..5025 |
| `disk_three` | 3 | disk | crashes reopen the files | 6000..6024 |
| `disk_everything` | 3 | disk | all of the above | 7000..7024 |
| `bedrock_three` | 3 | Bedrock | crashes reopen the journal | 8000..8012 |
| `bedrock_everything` | 3 | Bedrock | all of the above | 9000..9012 |

The Bedrock suites need `--features bedrock`. The whole set takes about 15 seconds in a debug build. For a longer run over fresh seeds (200 five-node memory runs and 60 each on disk and Bedrock, 4000 ticks apiece), use a release build:

```text
cargo test --release --features bedrock --test chaos -- --ignored --nocapture
```

## Running over TCP

The same Raft messages run over real sockets. `ballot-node` is one cluster
member and `ballot-client` talks to the cluster. Three nodes on one machine:

```sh
cargo build --release
PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
for id in 1 2 3; do
  target/release/ballot-node --id $id --listen 127.0.0.1:700$id \
    --peers $PEERS --data-dir /tmp/ballot/n$id &
done

target/release/ballot-client --nodes $PEERS put color blue
target/release/ballot-client --nodes $PEERS get color
target/release/ballot-client --nodes $PEERS local-get 2 color
target/release/ballot-client --nodes $PEERS del color
```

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

### Across machines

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
