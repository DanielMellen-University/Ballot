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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn term_next_goes_up_by_one() {
        assert_eq!(Term::ZERO.next(), Term::new(1));
        assert!(Term::new(4) < Term::new(4).next());
    }
}
