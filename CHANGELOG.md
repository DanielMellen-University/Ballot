# Changelog

All notable changes to Ballot are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [1.0.0] - 2026-12-15

First release. Ballot is a distributed key-value store written in Rust that
uses the Raft consensus algorithm. It has no dependencies by default. An
optional `bedrock` feature stores node state in Bedrock instead of Ballot's
own files.

### Added

- Storage trait for the term, vote, log, snapshots and key-value data, with
  an in-memory backend for tests.
- Seeded simulated network with message loss, delay, reordering, duplicates
  and partitions, so the same seed replays the same run.
- Roles and terms: followers, candidates and leaders, and stepping down on a
  higher term.
- Leader election with randomized timeouts and RequestVote.
- Log replication with AppendEntries, committing once a majority has the
  entry.
- Key-value state machine with put, get and delete, and client ids and
  sequence numbers so a retried request is applied once.
- Disk storage with checksummed records that drops a torn last record after
  a crash, and recovery of term, vote, log and data after a restart.
- Snapshots and log compaction, with InstallSnapshot for followers that fell
  behind.
- Linearizable reads with ReadIndex.
- Membership changes that add or remove one node at a time while the cluster
  runs.
- TCP transport with the `ballot-node` and `ballot-client` programs, a client
  shell, and cluster files for nodes on different machines.
- Two-machine demo with `scripts/two-machine-demo.sh` and a one-machine
  rehearsal in network namespaces. On December 15, 2026 the demo passed on
  two virtual machines at commit f90a1c97.
- Bedrock storage backend behind the `bedrock` feature, using Bedrock 1.0.0.
- Chaos tests over many seeds with partitions, crashes and restarts, checking
  Raft's safety rules after every tick.
- `ballot-sim`, which runs a scripted cluster on the simulated network and
  prints what happens.

### Known limits

- The member list of a TCP cluster is fixed when the cluster first starts.
  Adding and removing members works in the simulator, but not over the
  network.
- There is no authentication or encryption. Run nodes on a trusted network.
- Keys and values are text on the command line. The store itself handles
  arbitrary bytes.
- The Bedrock backend holds the log in memory and takes no file lock, so one
  process should own a data directory at a time.
