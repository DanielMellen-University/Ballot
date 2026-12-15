//! A storage backend on Bedrock's raft log.
//!
//! Bedrock keeps a Raft node's term, vote, log, snapshot and key-value data
//! in one checksummed journal. This module is the thin layer that lets a
//! Ballot node use it through the [`Storage`] trait. It is compiled only with
//! the `bedrock` feature, so a default build still has no dependencies.

use bedrock::raftlog::RaftLogError;

use super::StorageError;
use crate::types::{LogIndex, Term};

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
