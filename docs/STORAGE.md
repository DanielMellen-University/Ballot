# Storage and restart

[Back to Ballot](../README.md).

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

`tests/disk.rs` checks reopening, torn and damaged files, and a crash
between saving a snapshot and trimming the log. `tests/restart.rs` crashes
leaders, followers, majorities and whole clusters on disk, checking after
every tick that no node votes twice in a term, no term has two leaders,
logs match, and no committed entry is lost. `tests/kv.rs` also runs the
client workload on disk with full cluster restarts and checks every answer
is linearizable.
