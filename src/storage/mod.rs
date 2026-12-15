//! The storage trait every Raft node writes through.
//!
//! Raft only needs a few things to survive: the current term, who the node
//! voted for, the log, the latest snapshot and the key-value data. This
//! module puts all of that behind one trait so the node code never knows
//! which backend it runs on. [`MemStorage`] keeps everything in memory for
//! tests, and [`DiskStorage`] keeps it in files so a node can restart from
//! them. With the `bedrock` feature, `BedrockStorage` keeps the same state in
//! Bedrock's raft log.

#[cfg(feature = "bedrock")]
mod bedrock;
pub(crate) mod codec;
mod disk;
mod error;
mod memory;

#[cfg(feature = "bedrock")]
pub use ::bedrock::raftlog::{FileMedium, Medium, MemMedium};
#[cfg(feature = "bedrock")]
pub use bedrock::BedrockStorage;
pub use disk::{DiskStorage, Durability};
pub use error::StorageError;
pub use memory::MemStorage;

use crate::log::Entry;
use crate::types::{LogIndex, NodeId, Term};

/// Result type for storage calls.
pub type Result<T> = std::result::Result<T, StorageError>;

/// The term and vote a node must save before it replies to anyone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HardState {
    /// The latest term this node has seen.
    pub term: Term,
    /// Who this node voted for in `term`, if anyone.
    pub voted_for: Option<NodeId>,
}

/// Where a snapshot ends in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotMeta {
    /// Index of the last entry the snapshot includes.
    pub last_index: LogIndex,
    /// Term of that entry.
    pub last_term: Term,
}

/// A saved copy of the state machine that replaces the log up to
/// `meta.last_index`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub meta: SnapshotMeta,
    /// The state machine contents, encoded by whoever made the snapshot.
    pub data: Vec<u8>,
    /// The cluster members as of `meta.last_index`, so a node that loads
    /// the snapshot knows its configuration without the log entries the
    /// snapshot replaced. Empty when the snapshot does not record them.
    pub members: Vec<NodeId>,
}

/// Everything a Raft node needs to keep.
pub trait Storage {
    /// Returns the saved term and vote. A fresh store returns term zero and no vote.
    fn hard_state(&self) -> Result<HardState>;

    /// Saves the term and vote, replacing what was there.
    fn save_hard_state(&mut self, state: HardState) -> Result<()>;

    /// Index of the first entry still in the log. When the log is empty this
    /// is one past [`Storage::last_index`].
    fn first_index(&self) -> Result<LogIndex>;

    /// Index of the last entry in the log, or zero when there are none.
    fn last_index(&self) -> Result<LogIndex>;

    /// Returns the term of the entry at `index`. Index zero has term zero,
    /// and the last index covered by the snapshot has the snapshot's term,
    /// so callers can always check the entry just before the ones they send.
    fn term_at(&self, index: LogIndex) -> Result<Term>;

    /// Returns the entries from `from` up to but not including `to`.
    fn entries(&self, from: LogIndex, to: LogIndex) -> Result<Vec<Entry>>;

    /// Adds entries to the end of the log. The first one must sit right
    /// after the current last entry and the rest must follow in order, with
    /// terms that never go down.
    fn append(&mut self, entries: &[Entry]) -> Result<()>;

    /// Removes the entry at `index` and everything after it. A follower does
    /// this when its log disagrees with the leader's. Entries inside the
    /// snapshot can't be removed.
    fn truncate_from(&mut self, index: LogIndex) -> Result<()>;

    /// Returns the latest saved snapshot, if there is one.
    fn snapshot(&self) -> Result<Option<Snapshot>>;

    /// Saves a snapshot and drops the log entries it covers. If the log has
    /// the snapshot's last entry with the same term, the entries after it
    /// stay. Otherwise the log no longer agrees with the snapshot and is
    /// cleared.
    fn save_snapshot(&mut self, snapshot: Snapshot) -> Result<()>;

    /// Returns the value stored for `key`.
    fn kv_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;

    /// Sets `key` to `value`.
    fn kv_put(&mut self, key: &[u8], value: &[u8]) -> Result<()>;

    /// Removes `key`. Removing a missing key is fine.
    fn kv_delete(&mut self, key: &[u8]) -> Result<()>;

    /// Returns every key and value, sorted by key. Used to build snapshots.
    fn kv_pairs(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;

    /// Replaces all key-value data with `pairs`. Used when a node installs
    /// a snapshot.
    fn kv_replace(&mut self, pairs: Vec<(Vec<u8>, Vec<u8>)>) -> Result<()>;
}

/// A backend a crashed node can be brought back from.
pub trait Reopen: Storage + Sized {
    /// Gives back the store as a restarted process would find it.
    fn reopen(self) -> Result<Self>;
}

/// Memory is never lost in the simulator: a crashed node keeps its store
/// and a restart reads it back.
impl Reopen for MemStorage {
    fn reopen(self) -> Result<Self> {
        Ok(self)
    }
}

/// Closes the files and opens the directory again, the way a new process
/// would. Anything not written through a storage call is gone.
impl Reopen for DiskStorage {
    fn reopen(self) -> Result<Self> {
        let dir = self.dir().to_path_buf();
        let durability = self.durability();
        drop(self);
        DiskStorage::open_with(dir, durability)
    }
}
