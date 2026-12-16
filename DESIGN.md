# Ballot design

This doc explains what Ballot is, the decisions that are locked, and the ideas you need to understand to follow the code.

## What it is

Ballot runs several copies of a key-value store on different machines. The copies use the Raft algorithm to agree on every write, so the store keeps working when one machine dies or the network drops messages. Every write goes to a leader, the leader copies it to the other nodes, and the write counts as committed once a majority of nodes has stored it.

It covers the full Raft scope: leader election, log replication, snapshots, adding and removing nodes while the cluster runs, and reads that are always up to date.

## Locked decisions

| Decision | Choice |
| --- | --- |
| Language | Rust |
| Network | Deterministic simulated network for tests (seeded drop, delay, reorder) plus real TCP for demos |
| Storage | Bedrock behind a storage trait; starts on an in-memory stand-in |
| Scope | Leader election, log replication, snapshots, membership changes, linearizable reads |

These decisions only change if Daniel changes them. The order of backlog items can change.

## How it works

1. **Roles and terms.** Each node is a follower, a candidate or a leader. Time is split into numbered terms. A node that sees a higher term than its own becomes a follower.
2. **Leader election.** Followers expect to hear from a leader regularly. If a follower hears nothing before its election timeout runs out, it becomes a candidate, starts a new term and asks the others for votes with RequestVote. It becomes leader if it gets votes from a majority. Timeouts are randomized so nodes usually don't all start an election at once, which avoids split votes. Split votes are retried in a new term.
3. **Log replication.** Clients send writes to the leader. The leader appends each write to its log and sends it to followers with AppendEntries. Once a majority has the entry, it is committed, and committed entries are applied in log order.
4. **KV state machine.** Put, get and delete are applied from the committed log. If a client talks to a follower, the follower points it to the leader. Each request carries a client id and sequence number so a retry is applied once. Gets do not go through the log; see linearizable reads below.
5. **Persistence.** Each node saves its current term, who it voted for and its log before replying, so a restarted node keeps its vote and log.
   - Every storage call finishes writing before it returns, and a node builds its replies only after those calls. So a vote or an AppendEntries success is never sent for something that is not saved yet.
   - A restarted node loads its term, vote, snapshot and log and starts as a follower. The KV store is saved only inside snapshots. The node loads its store from the snapshot, relearns the commit index past it from the next leader and replays the committed entries after the snapshot.
6. **Snapshots.** The log would grow forever, so a node periodically saves a snapshot of its state and trims the log before it. A follower that has fallen far behind gets the snapshot instead of old log entries.
   - Each node snapshots on its own, once it has applied a set number of entries past its last snapshot. A snapshot holds the KV data and the client sessions, so retries are still dropped after a restore.
   - Only applied entries go into a snapshot, so it only ever holds committed state. A node counts its snapshot as committed when it starts.
   - When a follower's next entry is inside the leader's snapshot, the leader sends the whole snapshot with InstallSnapshot. The follower saves it before replying, keeps log entries after it only if its log agrees with the snapshot's last entry, and loads its store from it.
   - A snapshot that does not reach past the follower's commit index is late or duplicated. The follower already matches the leader that far, so it changes nothing.
7. **Linearizable reads.** A plain read from a node that thinks it is leader can be stale if that node lost leadership without noticing. ReadIndex makes the leader confirm it is still leader before answering, so a read never returns a value older than a finished write.
   - The leader records its commit index as the read index and sends a new round of AppendEntries. A majority replying to that round in the leader's term proves no newer leader exists, so the read index covers every finished write.
   - The leader answers once its store has applied up to the read index. Reads add no log entries.
   - A new leader waits until its own no-op commits before it picks a read index, because until then its commit index may lag what older leaders committed.
   - Reads held by a leader that steps down, crashes or restarts fail, and the client retries on the new leader.
8. **Membership changes.** Nodes are added or removed one at a time while the cluster runs. Changing several at once can split the cluster into two groups that each think they have a majority, which can elect two leaders.
   - The member list is a log entry, `Command::Membership`, that holds the whole new list. A node uses the latest one in its log as soon as the entry is appended, before it commits, and counts majorities, votes and acknowledgements against that list. If a leader's uncommitted entry is cut from a follower's log, the follower goes back to the list before it.
   - One change at a time. The leader refuses a change until the last Membership entry has committed. A new leader also waits until an entry from its own term has committed, because until then it cannot tell whether an older leader's change is already committed.
   - Every single-node change keeps the old and new majorities overlapping, so no two groups can win an election in the same term.
   - A new node first joins as a learner. The leader sends it the log, or a snapshot, without counting it. It is added once it holds everything committed. A learner that stops making progress is dropped so it cannot block later changes.
   - A snapshot records the member list as of its last entry, since the entry may be inside the part of the log it replaced.
   - A removed leader keeps leading but does not count itself in any majority. It steps down after the change commits, and the remaining nodes elect a new leader. A node that is not in its own list never campaigns.
   - A removed node may never hear that it was removed and keep campaigning. A node that heard from a leader less than one minimum election timeout ago ignores vote requests, and a leader ignores them while it leads, so the stray node cannot depose a working leader.
9. **Networks.**
   - Simulated network: one process passes messages between nodes and can drop, delay and reorder them or split the cluster into partitions, using a fixed random seed. The same seed replays the same message order every run, so a failure can be reproduced exactly.
   - Real TCP: the same messages over TCP sockets, for running nodes as separate processes, on one machine or across machines.
10. **Storage.** A storage trait covers the log, saved term and vote, snapshots and KV data. It has an in-memory stand-in, a file-based backend and a Bedrock backend.
   - `Storage` in `src/storage` is the only way node code touches saved data. It has four groups of calls: the hard state (term and vote), the log (append, read, look up a term, cut off a tail), the snapshot (save and load) and the KV data (get, put, delete, list, replace).
   - The log starts at index 1. Index 0 has term 0, and the last index a snapshot covers keeps the snapshot's term, so the entry before any batch a leader sends always has a known term.
   - Appends must follow the last entry with no gaps, and terms in the log never go down. Bad input is rejected before anything changes.
   - Saving a snapshot drops the entries it covers. If the log has the snapshot's last entry with the same term, the entries after it stay; otherwise the whole log is cleared, because it no longer agrees with the snapshot.
   - `MemStorage` keeps all of this in memory. The tests in `tests/storage.rs` only call the trait, so every backend runs the same checks by adding one line.
   - `DiskStorage` keeps the same data in files in one directory per node: `state` (term and vote), `log`, `snapshot` and `kv`. Each file is a list of records, and each record carries its length and a CRC-32 checksum.
   - `BedrockStorage` is the same trait on Bedrock's raft store, behind the `bedrock` feature. Hard state, snapshots with their member lists and KV data map straight onto Bedrock's calls. Each log entry is stored with its index and term and its full Ballot encoding as the payload, and a read checks the payload agrees with the index and term. Bedrock's errors map one to one onto `StorageError`.
   - The term and vote, the snapshot and any rewritten file go to a temporary file that is then renamed over the old one, so a crash leaves the old file or the new one and never half of each. Log entries and KV changes are appended. Writes are synced to disk before the call returns.
   - A crash during an append can leave a short or damaged last record. Opening the store drops it, because that entry was never acknowledged. A bad record anywhere before the last one can't come from a crash, so opening reports the file as corrupt instead of guessing.
   - Saving a snapshot renames the snapshot file in before rewriting the log. If a crash lands between the two, opening the store sees a snapshot ahead of the log and trims the log again.

## Dependencies

- Starts on the in-memory stand-in, so it does not wait for Bedrock.
- The Bedrock storage backend (backlog item 14) uses Bedrock's raft log (Bedrock backlog item 19, released in 1.0.0). It is optional, so Ballot has no dependencies unless the `bedrock` feature is on.

## Concepts to understand

- How a leader gets elected, and why election timeouts are randomized.
- Why a write counts as committed only after a majority stores it.
- What a snapshot is and why the log gets trimmed.
- Why adding or removing nodes can cause two leaders, and how one-at-a-time changes prevent it.
- What linearizable means, and why a plain read from the leader can still be stale.

## Main risks

- Raft bugs are subtle and show up only under failures. The seeded simulator and safety checks are the main defense.
- Membership changes are the hardest part of the full scope. Keep to one node at a time.
- Two machines over real TCP adds firewall and address setup. Test TCP on one machine first.
