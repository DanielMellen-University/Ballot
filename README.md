# Ballot

**Status: in development.**

Ballot is a key-value store written in Rust that runs several copies on different machines and keeps them in sync with the Raft consensus algorithm. A write only counts once a majority of nodes has it, so the store keeps working if one machine dies or the network drops messages. Tests run on a simulated network with a fixed random seed, and real TCP is there for demos across two machines.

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

## License

MIT
