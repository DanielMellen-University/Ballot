//! A storage backend on Bedrock's raft log.
//!
//! Bedrock keeps a Raft node's term, vote, log, snapshot and key-value data
//! in one checksummed journal. This module is the thin layer that lets a
//! Ballot node use it through the [`Storage`] trait. It is compiled only with
//! the `bedrock` feature, so a default build still has no dependencies.

use std::path::Path;

use bedrock::raftlog::{
    self, FileMedium, HardState as RawHardState, LogEntry, Medium, MemMedium, RaftLogError,
    RaftStore, Snapshot as RawSnapshot, SnapshotMeta as RawSnapshotMeta,
};

use super::codec;
use super::{Durability, HardState, Reopen, Result, Snapshot, SnapshotMeta, Storage, StorageError};
use crate::log::Entry;
use crate::types::{LogIndex, NodeId, Term};

/// Ballot's [`Storage`](super::Storage) on a Bedrock [`RaftStore`].
///
/// `M` is where the journal lives: a directory with [`FileMedium`], or memory
/// with [`MemMedium`], which the tests use to crash a node on purpose. The
/// medium is kept so [`Reopen`](super::Reopen) can open the journal again the
/// way a restarted process would.
pub struct BedrockStorage<M: Medium + Clone = FileMedium> {
    store: RaftStore<M>,
    medium: M,
    durability: Durability,
}

fn bedrock_durability(durability: Durability) -> raftlog::Durability {
    match durability {
        Durability::Fsync => raftlog::Durability::Fsync,
        Durability::Buffered => raftlog::Durability::Buffered,
    }
}

impl<M: Medium + Clone> BedrockStorage<M> {
    /// Opens the journal on `medium`, replaying what it holds.
    pub fn open_on(medium: M, durability: Durability) -> Result<Self> {
        let store = RaftStore::open_medium(medium.clone(), bedrock_durability(durability))?;
        Ok(BedrockStorage {
            store,
            medium,
            durability,
        })
    }

    /// The Bedrock store underneath, for reading its journal size and settings.
    pub fn store(&self) -> &RaftStore<M> {
        &self.store
    }

    /// Where the journal lives. A test crashes an in-memory node through this.
    pub fn medium(&self) -> &M {
        &self.medium
    }

    pub fn durability(&self) -> Durability {
        self.durability
    }
}

impl BedrockStorage<FileMedium> {
    /// Opens or creates the journal in `dir`, syncing every write.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(dir, Durability::Fsync)
    }

    /// Opens or creates the journal in `dir`.
    pub fn open_with(dir: impl AsRef<Path>, durability: Durability) -> Result<Self> {
        let medium = FileMedium::new(dir.as_ref())
            .map_err(|err| StorageError::io("open the directory", err))?;
        Self::open_on(medium, durability)
    }
}

impl BedrockStorage<MemMedium> {
    /// A store whose journal lives in memory.
    pub fn in_memory() -> Self {
        Self::open_on(MemMedium::new(), Durability::Fsync).expect("an empty journal opens")
    }
}

impl From<RaftLogError> for StorageError {
    fn from(error: RaftLogError) -> Self {
        match error {
            RaftLogError::Compacted { index } => StorageError::Compacted {
                index: LogIndex::new(index),
            },
            RaftLogError::Unavailable { index } => StorageError::Unavailable {
                index: LogIndex::new(index),
            },
            RaftLogError::NotContiguous { expected, got } => StorageError::NotContiguous {
                expected: LogIndex::new(expected),
                got: LogIndex::new(got),
            },
            RaftLogError::TermWentBack {
                index,
                term,
                previous,
            } => StorageError::TermWentBack {
                index: LogIndex::new(index),
                term: Term::new(term),
                previous: Term::new(previous),
            },
            RaftLogError::StaleSnapshot { have, got } => StorageError::StaleSnapshot {
                have: LogIndex::new(have),
                got: LogIndex::new(got),
            },
            RaftLogError::Io { action, error } => StorageError::Io { action, error },
            RaftLogError::Corrupt { offset, reason } => StorageError::Corrupt {
                file: std::path::PathBuf::from("raftlog"),
                offset,
                reason,
            },
        }
    }
}

/// Closes the journal and opens it again, the way a restarted process would.
/// Anything not written through a storage call is gone.
impl<M: Medium + Clone> Reopen for BedrockStorage<M> {
    fn reopen(self) -> Result<Self> {
        let BedrockStorage {
            store,
            medium,
            durability,
        } = self;
        drop(store);
        BedrockStorage::open_on(medium, durability)
    }
}

/// A log entry as Bedrock stores it: its index and term, and the whole entry
/// as the opaque payload. The payload repeats the index and term, which is how
/// a read notices a journal that holds the wrong entry at a position.
fn to_raw(entry: &Entry) -> LogEntry {
    LogEntry::new(
        entry.index.get(),
        entry.term.get(),
        codec::encode_entry(entry),
    )
}

fn from_raw(raw: LogEntry) -> Result<Entry> {
    let bad = |reason: &str| StorageError::Corrupt {
        file: std::path::PathBuf::from("raftlog"),
        offset: raw.index,
        reason: reason.to_string(),
    };
    let entry =
        codec::decode_entry(&raw.payload).ok_or_else(|| bad("entry payload is not an entry"))?;
    if entry.index.get() != raw.index || entry.term.get() != raw.term {
        return Err(bad("entry payload disagrees with its index or term"));
    }
    Ok(entry)
}

impl<M: Medium + Clone> Storage for BedrockStorage<M> {
    fn hard_state(&self) -> Result<HardState> {
        let raw = self.store.hard_state();
        Ok(HardState {
            term: Term::new(raw.term),
            voted_for: raw.voted_for.map(NodeId::new),
        })
    }

    fn save_hard_state(&mut self, state: HardState) -> Result<()> {
        Ok(self.store.save_hard_state(RawHardState {
            term: state.term.get(),
            voted_for: state.voted_for.map(NodeId::get),
        })?)
    }

    fn first_index(&self) -> Result<LogIndex> {
        Ok(LogIndex::new(self.store.first_index()))
    }

    fn last_index(&self) -> Result<LogIndex> {
        Ok(LogIndex::new(self.store.last_index()))
    }

    fn term_at(&self, index: LogIndex) -> Result<Term> {
        Ok(Term::new(self.store.term_at(index.get())?))
    }

    fn entries(&self, from: LogIndex, to: LogIndex) -> Result<Vec<Entry>> {
        self.store
            .entries(from.get(), to.get())?
            .into_iter()
            .map(from_raw)
            .collect()
    }

    fn append(&mut self, entries: &[Entry]) -> Result<()> {
        let raw: Vec<LogEntry> = entries.iter().map(to_raw).collect();
        Ok(self.store.append(&raw)?)
    }

    fn truncate_from(&mut self, index: LogIndex) -> Result<()> {
        Ok(self.store.truncate_from(index.get())?)
    }

    fn snapshot(&self) -> Result<Option<Snapshot>> {
        Ok(self.store.snapshot().map(|raw| Snapshot {
            meta: SnapshotMeta {
                last_index: LogIndex::new(raw.meta.last_index),
                last_term: Term::new(raw.meta.last_term),
            },
            data: raw.data,
            members: raw.members.into_iter().map(NodeId::new).collect(),
        }))
    }

    fn save_snapshot(&mut self, snapshot: Snapshot) -> Result<()> {
        Ok(self.store.save_snapshot(RawSnapshot {
            meta: RawSnapshotMeta {
                last_index: snapshot.meta.last_index.get(),
                last_term: snapshot.meta.last_term.get(),
            },
            data: snapshot.data,
            members: snapshot.members.iter().map(|id| id.get()).collect(),
        })?)
    }

    fn kv_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.store.kv_get(key))
    }

    fn kv_put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        Ok(self.store.kv_put(key, value)?)
    }

    fn kv_delete(&mut self, key: &[u8]) -> Result<()> {
        Ok(self.store.kv_delete(key)?)
    }

    fn kv_pairs(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self.store.kv_pairs())
    }

    fn kv_replace(&mut self, pairs: Vec<(Vec<u8>, Vec<u8>)>) -> Result<()> {
        Ok(self.store.kv_replace(pairs)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_in_memory_store_opens_with_a_synced_journal() {
        let store = BedrockStorage::in_memory();
        assert_eq!(store.durability(), Durability::Fsync);
        assert_eq!(store.store().last_index(), 0);
    }

    #[test]
    fn opening_a_directory_creates_the_journal_there() {
        let dir = std::env::temp_dir().join(format!("ballot-bedrock-open-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BedrockStorage::open_with(&dir, Durability::Buffered).unwrap();
        assert_eq!(store.durability(), Durability::Buffered);
        assert!(dir.join("raftlog").exists());
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn put(index: u64, term: u64) -> Entry {
        Entry::new(
            LogIndex::new(index),
            Term::new(term),
            crate::log::Command::Put {
                key: vec![index as u8],
                value: b"v".to_vec(),
            },
        )
    }

    #[test]
    fn an_appended_entry_reads_back_whole() {
        let mut store = BedrockStorage::in_memory();
        store.append(&[put(1, 1), put(2, 1), put(3, 2)]).unwrap();
        assert_eq!(store.last_index().unwrap(), LogIndex::new(3));
        assert_eq!(store.term_at(LogIndex::new(3)).unwrap(), Term::new(2));
        let got = store.entries(LogIndex::new(2), LogIndex::new(4)).unwrap();
        assert_eq!(got, vec![put(2, 1), put(3, 2)]);
    }

    #[test]
    fn reopening_keeps_state_and_drops_nothing_that_was_synced() {
        let mut store = BedrockStorage::in_memory();
        store
            .save_hard_state(HardState {
                term: Term::new(3),
                voted_for: Some(NodeId::new(2)),
            })
            .unwrap();
        store.append(&[put(1, 3), put(2, 3)]).unwrap();
        store.kv_put(b"k", b"v").unwrap();
        let store = store.reopen().unwrap();
        assert_eq!(store.hard_state().unwrap().voted_for, Some(NodeId::new(2)));
        assert_eq!(store.last_index().unwrap(), LogIndex::new(2));
        assert_eq!(store.kv_get(b"k").unwrap(), Some(b"v".to_vec()));
    }

    #[test]
    fn a_payload_that_disagrees_with_its_index_is_corrupt() {
        let wrong = LogEntry::new(2, 1, codec::encode_entry(&put(1, 1)));
        assert!(matches!(
            from_raw(wrong),
            Err(StorageError::Corrupt { offset: 2, .. })
        ));
        let junk = LogEntry::new(1, 1, vec![0xff]);
        assert!(matches!(from_raw(junk), Err(StorageError::Corrupt { .. })));
    }

    #[test]
    fn each_bedrock_error_maps_to_the_same_ballot_error() {
        let mapped: StorageError = RaftLogError::NotContiguous {
            expected: 4,
            got: 6,
        }
        .into();
        assert_eq!(
            mapped,
            StorageError::NotContiguous {
                expected: LogIndex::new(4),
                got: LogIndex::new(6)
            }
        );
        let mapped: StorageError = RaftLogError::Compacted { index: 2 }.into();
        assert_eq!(
            mapped,
            StorageError::Compacted {
                index: LogIndex::new(2)
            }
        );
        let mapped: StorageError = RaftLogError::Corrupt {
            offset: 9,
            reason: "bad".into(),
        }
        .into();
        assert!(matches!(mapped, StorageError::Corrupt { offset: 9, .. }));
    }
}
