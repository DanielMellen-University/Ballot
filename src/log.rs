//! Entries in the replicated log.

use crate::types::{LogIndex, Term};

/// A change to the key-value store, carried by a log entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Does nothing. A new leader appends one to commit entries from older terms.
    Noop,
    /// Sets `key` to `value`.
    Put { key: Vec<u8>, value: Vec<u8> },
    /// Removes `key`.
    Delete { key: Vec<u8> },
}

/// One entry in the log: the term it was created in, its position and the
/// command it carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub index: LogIndex,
    pub term: Term,
    pub command: Command,
}

impl Entry {
    /// Makes an entry.
    pub fn new(index: LogIndex, term: Term, command: Command) -> Self {
        Entry {
            index,
            term,
            command,
        }
    }
}
