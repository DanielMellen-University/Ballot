# Key-value state machine

[Back to Ballot](../README.md).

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
