# Ballot backlog

Items are ranked from highest priority. Pick the lowest-numbered open item, one item per PR. Each PR is made of small working commits and is merged with a normal merge, never a squash.

1. **Repo setup and design doc (done).** Cargo project, CI and this plain-English Raft design doc. Done when CI is green and the design doc explains terms, votes and the log.
2. **Storage trait and in-memory stand-in (done).** Trait for the log, saved term and vote, snapshots and KV data. Done when tests use only the trait, backed by memory.
3. **Simulated network (done).** One process passes messages between nodes, with seeded drop, delay, reorder and partitions. Done when the same seed replays the same message order every run.
4. **Roles and terms (done).** Follower, candidate and leader states; term numbers; stepping down on a higher term. Done when a node with an older term steps down when it sees a newer one.
5. **Leader election (done).** Randomized election timeouts and RequestVote. Done when 3 and 5 node clusters elect exactly one leader, and split votes retry.
6. **Log replication (done).** AppendEntries, commit once a majority has the entry. Done when a client write is committed on a majority and applied in log order.
7. **KV state machine and client API (done).** Put, get and delete applied from the committed log; followers point clients to the leader. Done when committed puts show up in get, and a follower returns the leader's address.
8. **Persistence and restart (done).** Save term, vote and log before replying. Done when a restarted node keeps its vote and log.
9. **Snapshots and log compaction (done).** Snapshot the state, trim the log, send snapshots to lagging followers. Done when a lagging follower installs a snapshot and catches up.
10. **Linearizable reads (done).** ReadIndex so a read never returns a value older than a finished write. Done when reads during leader changes never return stale values in seeded tests.
11. **Membership changes (done).** Add or remove one node at a time while the cluster runs. Done when nodes are added and removed with never two leaders in one term.
12. **Real TCP transport (done).** Same messages over TCP sockets. Done when three processes on one machine elect a leader and replicate a write.
13. **Two-machine demo (done).** Nodes on two separate machines, which may be two virtual machines. Done when a write on one machine is read on the other, and killing one node keeps a majority serving.
14. **Bedrock storage backend (done, #15).** Implements the storage trait with Bedrock. Done when election and replication tests pass on Bedrock storage.
15. **Chaos tests and safety checks (done, #16).** Many seeds with partitions and restarts, checking Raft's safety rules. Done when every recorded seed keeps at most one leader per term and identical committed logs.
16. **CLI client and docs (done, #17).** Command-line client, README, demo steps. Done when a new reader can run the simulation and the two-machine demo from the README.
