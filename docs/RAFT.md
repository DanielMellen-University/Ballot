# Raft engine

[Back to Ballot](../README.md).

## Raft roles and terms

`ballot::consensus::Node` starts as a follower and loads the saved term and
vote from its storage backend. A new campaign increments the term and
persists a self-vote before making the node a candidate. An observed
higher term is saved before any candidate or leader steps down, and
clears the old vote. Stale terms do not affect the role or vote.

`confirm_campaign` accepts only the node's current candidate term. The
caller is responsible for verifying a quorum first; this module does not
implement network messages, elections, replication or leader timers.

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
