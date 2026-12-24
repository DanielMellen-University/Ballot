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
