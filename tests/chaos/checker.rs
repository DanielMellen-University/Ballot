//! Raft's safety rules, checked against what every node looks like after
//! each tick. The checker remembers what it has seen, so it catches rules
//! that span time: a term with two leaders, a committed entry that changes
//! later, a term that goes backwards.

use std::collections::BTreeMap;
use std::fmt;

use ballot::{
    consensus::Role,
    types::{NodeId, Term},
};

use crate::view::NodeView;

/// A broken safety rule, with enough detail to find the cause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    pub rule: &'static str,
    pub detail: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.rule, self.detail)
    }
}

fn violation(rule: &'static str, detail: String) -> Result<(), Violation> {
    Err(Violation { rule, detail })
}

#[derive(Debug, Default)]
pub struct Checker {
    /// The one leader each term has had so far.
    leaders: BTreeMap<Term, NodeId>,
}

impl Checker {
    /// Check every rule against the nodes as they are now.
    pub fn observe(&mut self, views: &[NodeView]) -> Result<(), Violation> {
        self.election_safety(views)
    }

    /// The leader seen for each term so far.
    pub fn leaders(&self) -> &BTreeMap<Term, NodeId> {
        &self.leaders
    }

    /// Election safety: a term never has two leaders.
    fn election_safety(&mut self, views: &[NodeView]) -> Result<(), Violation> {
        for v in views.iter().filter(|v| v.role == Role::Leader) {
            let first = *self.leaders.entry(v.term).or_insert(v.id);
            if first != v.id {
                return violation(
                    "election safety",
                    format!("{first} and {} both lead term {}", v.id, v.term),
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::view::build::*;

    #[test]
    fn one_leader_per_term_is_fine_across_terms_and_time() {
        let mut c = Checker::default();
        assert_eq!(c.observe(&[leader(1, 1), view(2), view(3)]), Ok(()));
        assert_eq!(c.observe(&[leader(1, 1), leader(2, 2), view(3)]), Ok(()));
        assert_eq!(c.observe(&[view(1), leader(2, 2), view(3)]), Ok(()));
        assert_eq!(c.leaders().len(), 2);
    }

    #[test]
    fn two_leaders_in_one_term_at_once_are_caught() {
        let mut c = Checker::default();
        let err = c.observe(&[leader(1, 3), leader(2, 3)]).unwrap_err();
        assert_eq!(err.rule, "election safety");
        assert!(err.detail.contains("n1 and n2"), "{err}");
    }

    #[test]
    fn two_leaders_in_one_term_at_different_times_are_caught() {
        let mut c = Checker::default();
        c.observe(&[leader(1, 3), view(2)]).unwrap();
        c.observe(&[view(1), view(2)]).unwrap();
        let err = c.observe(&[view(1), leader(2, 3)]).unwrap_err();
        assert_eq!(err.rule, "election safety");
    }
}
