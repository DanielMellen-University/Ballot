//! A storage backend on Bedrock's raft log.
//!
//! Bedrock keeps a Raft node's term, vote, log, snapshot and key-value data
//! in one checksummed journal. This module is the thin layer that lets a
//! Ballot node use it through the [`Storage`] trait. It is compiled only with
//! the `bedrock` feature, so a default build still has no dependencies.

use std::path::Path;

use bedrock::raftlog::{self, FileMedium, Medium, MemMedium, RaftLogError, RaftStore};

use super::{Durability, Result, StorageError};
use crate::types::{LogIndex, Term};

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
