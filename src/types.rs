//! Basic Raft values: terms, log indexes and node ids.
//!
//! Each one is its own type so a term can never be passed where a log index
//! is expected, even though all three are numbers underneath.

use std::fmt;

/// A Raft term. Terms start at zero and only go up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Term(u64);

impl Term {
    /// The term every node starts in, before any election.
    pub const ZERO: Term = Term(0);

    /// Makes a term from a raw number.
    pub const fn new(n: u64) -> Self {
        Term(n)
    }

    /// Returns the raw number.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the term after this one.
    pub fn next(self) -> Term {
        Term(self.0.checked_add(1).expect("term overflowed u64"))
    }
}

impl fmt::Display for Term {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The position of an entry in the Raft log. The first entry is at index 1,
/// so index 0 means "before the first entry".
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct LogIndex(u64);

impl LogIndex {
    /// The spot before the first entry.
    pub const ZERO: LogIndex = LogIndex(0);

    /// Makes an index from a raw number.
    pub const fn new(n: u64) -> Self {
        LogIndex(n)
    }

    /// Returns the raw number.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the index after this one.
    pub fn next(self) -> LogIndex {
        LogIndex(self.0.checked_add(1).expect("log index overflowed u64"))
    }

    /// Returns the index before this one, or `None` at zero.
    pub fn prev(self) -> Option<LogIndex> {
        self.0.checked_sub(1).map(LogIndex)
    }
}

impl fmt::Display for LogIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Identifies one node in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(u64);

impl NodeId {
    /// Makes a node id from a raw number.
    pub const fn new(n: u64) -> Self {
        NodeId(n)
    }

    /// Returns the raw number.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "n{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn term_next_goes_up_by_one() {
        assert_eq!(Term::ZERO.next(), Term::new(1));
        assert!(Term::new(4) < Term::new(4).next());
    }

    #[test]
    fn log_index_steps_both_ways() {
        let three = LogIndex::new(3);
        assert_eq!(three.next(), LogIndex::new(4));
        assert_eq!(three.prev(), Some(LogIndex::new(2)));
        assert_eq!(LogIndex::ZERO.prev(), None);
    }

    #[test]
    fn node_id_prints_with_prefix() {
        assert_eq!(NodeId::new(2).to_string(), "n2");
        assert_eq!(NodeId::new(2).get(), 2);
    }
}
