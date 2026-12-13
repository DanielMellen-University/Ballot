use std::fmt;
use std::path::PathBuf;

use crate::types::{LogIndex, Term};

/// Why a storage call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    /// The entry was folded into a snapshot and is gone from the log.
    Compacted { index: LogIndex },
    /// The entry is past the end of the log.
    Unavailable { index: LogIndex },
    /// Appended entries must follow the last entry with no gaps.
    NotContiguous { expected: LogIndex, got: LogIndex },
    /// Terms in the log never go down, so an entry can't have a lower term
    /// than the one before it.
    TermWentBack {
        index: LogIndex,
        term: Term,
        previous: Term,
    },
    /// A snapshot must cover more of the log than the one already saved.
    StaleSnapshot { have: LogIndex, got: LogIndex },
    /// The disk call failed. Carries what was being done and the OS error.
    Io { action: String, error: String },
    /// A saved file holds something a crash can't explain, such as a bad
    /// checksum before the last record or a log that skips an index.
    Corrupt {
        file: PathBuf,
        offset: u64,
        reason: String,
    },
}

impl StorageError {
    /// Wraps an OS error with what was being done when it happened.
    pub fn io(action: impl Into<String>, error: std::io::Error) -> Self {
        StorageError::Io {
            action: action.into(),
            error: error.to_string(),
        }
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StorageError::Compacted { index } => {
                write!(f, "entry {index} is inside the snapshot")
            }
            StorageError::Unavailable { index } => {
                write!(f, "entry {index} is past the end of the log")
            }
            StorageError::NotContiguous { expected, got } => {
                write!(f, "expected entry {expected} next but got {got}")
            }
            StorageError::TermWentBack {
                index,
                term,
                previous,
            } => {
                write!(
                    f,
                    "entry {index} has term {term}, lower than the term {previous} before it"
                )
            }
            StorageError::StaleSnapshot { have, got } => {
                write!(
                    f,
                    "snapshot up to {got} is not newer than the saved one up to {have}"
                )
            }
            StorageError::Io { action, error } => write!(f, "could not {action}: {error}"),
            StorageError::Corrupt {
                file,
                offset,
                reason,
            } => {
                write!(
                    f,
                    "{} is damaged at byte {offset}: {reason}",
                    file.display()
                )
            }
        }
    }
}

impl std::error::Error for StorageError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_name_the_index() {
        let err = StorageError::Compacted {
            index: LogIndex::new(7),
        };
        assert_eq!(err.to_string(), "entry 7 is inside the snapshot");

        let err = StorageError::NotContiguous {
            expected: LogIndex::new(3),
            got: LogIndex::new(5),
        };
        assert_eq!(err.to_string(), "expected entry 3 next but got 5");
    }
}
