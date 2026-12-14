//! Entries in the replicated log.

use std::fmt;

use crate::types::{LogIndex, NodeId, Term};

/// Identifies one client, so the store can spot a request it has already
/// applied when the client sends it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(u64);

impl ClientId {
    /// Makes a client id from a raw number.
    pub const fn new(n: u64) -> Self {
        ClientId(n)
    }

    /// Returns the raw number.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ClientId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "c{}", self.0)
    }
}

/// Names one client request. A client numbers its requests 1, 2, 3 and so
/// on, and only sends the next one after the last one got an answer. A
/// retry after a timeout or a leader change keeps the same id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId {
    pub client: ClientId,
    pub seq: u64,
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}#{}", self.client, self.seq)
    }
}

/// What a client asks the key-value store to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientOp {
    /// Reads `key`. Answers with its value, or nothing when it is missing.
    Get { key: Vec<u8> },
    /// Sets `key` to `value`. Answers with the value it replaced, if any.
    Put { key: Vec<u8>, value: Vec<u8> },
    /// Removes `key`. Answers with the value it removed, if any.
    Delete { key: Vec<u8> },
}

/// A change to the key-value store, carried by a log entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Does nothing. A new leader appends one to commit entries from older terms.
    Noop,
    /// Sets `key` to `value`.
    Put { key: Vec<u8>, value: Vec<u8> },
    /// Removes `key`.
    Delete { key: Vec<u8> },
    /// A client request. The store applies each request id at most once,
    /// so a retried request that lands in the log twice changes nothing
    /// the second time. Reads go through the log too, which places them
    /// in one order with every write.
    Client { id: RequestId, op: ClientOp },
    /// The full list of cluster members after a membership change, sorted.
    /// A node uses it as soon as the entry is in its log, committed or not.
    /// Only [`crate::raft::Raft::add_server`] and
    /// [`crate::raft::Raft::remove_server`] append these, one member
    /// apart from the previous list.
    Membership { members: Vec<NodeId> },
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_ids_print_client_and_sequence() {
        let id = RequestId {
            client: ClientId::new(3),
            seq: 7,
        };
        assert_eq!(id.to_string(), "c3#7");
        assert_eq!(id.client.get(), 3);
    }

    #[test]
    fn request_ids_order_by_client_then_sequence() {
        let id = |client, seq| RequestId {
            client: ClientId::new(client),
            seq,
        };
        assert!(id(1, 9) < id(2, 1));
        assert!(id(2, 1) < id(2, 2));
    }
}
