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
    /// The latest term each node has been seen in.
    terms: BTreeMap<NodeId, Term>,
    /// Who each node voted for in each term, once it has voted.
    votes: BTreeMap<(NodeId, Term), NodeId>,
}

impl Checker {
    /// Check every rule against the nodes as they are now.
    pub fn observe(&mut self, views: &[NodeView]) -> Result<(), Violation> {
        for v in views {
            log_shape(v)?;
        }
        log_matching(views)?;
        self.term_monotonicity(views)?;
        self.vote_stability(views)?;
        self.election_safety(views)
    }

    /// The leader seen for each term so far.
    pub fn leaders(&self) -> &BTreeMap<Term, NodeId> {
        &self.leaders
    }

    /// A node's term never goes down, restarts included.
    fn term_monotonicity(&mut self, views: &[NodeView]) -> Result<(), Violation> {
        for v in views {
            let seen = *self.terms.entry(v.id).or_insert(v.term);
            if v.term < seen {
                return violation(
                    "term monotonicity",
                    format!("{} went from term {seen} back to {}", v.id, v.term),
                );
            }
            self.terms.insert(v.id, v.term);
        }
        Ok(())
    }

    /// A node casts at most one vote per term and never takes it back.
    fn vote_stability(&mut self, views: &[NodeView]) -> Result<(), Violation> {
        for v in views {
            let key = (v.id, v.term);
            match (self.votes.get(&key).copied(), v.voted_for) {
                (Some(old), Some(new)) if old != new => {
                    return violation(
                        "vote stability",
                        format!("{} voted for {old} then {new} in term {}", v.id, v.term),
                    );
                }
                (Some(old), None) => {
                    return violation(
                        "vote stability",
                        format!("{} forgot its vote for {old} in term {}", v.id, v.term),
                    );
                }
                (None, Some(new)) => {
                    self.votes.insert(key, new);
                }
                _ => {}
            }
        }
        Ok(())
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

/// Each log is contiguous, its terms never fall, none is newer than the
/// node's own term, and the commit point is inside the log.
fn log_shape(v: &NodeView) -> Result<(), Violation> {
    let mut expected = v.snapshot_index.next();
    let mut term = v.snapshot_term;
    for s in &v.log {
        if s.index != expected {
            return violation(
                "log shape",
                format!("{} has index {} where {expected} belongs", v.id, s.index),
            );
        }
        if s.term < term {
            return violation(
                "log shape",
                format!(
                    "{} has term {} after term {term} at index {}",
                    v.id, s.term, s.index
                ),
            );
        }
        term = s.term;
        expected = expected.next();
    }
    if term > v.term {
        return violation(
            "log shape",
            format!(
                "{} holds an entry from term {term} but is in term {}",
                v.id, v.term
            ),
        );
    }
    if v.commit > v.last_index() {
        return violation(
            "log shape",
            format!(
                "{} commits {} past its last index {}",
                v.id,
                v.commit,
                v.last_index()
            ),
        );
    }
    Ok(())
}

/// Log matching: if two logs hold an entry with the same index and term,
/// the entries are the same and so is everything before them.
fn log_matching(views: &[NodeView]) -> Result<(), Violation> {
    for (n, a) in views.iter().enumerate() {
        for b in &views[n + 1..] {
            let (Some(first_a), Some(first_b)) = (a.log.first(), b.log.first()) else {
                continue;
            };
            let low = first_a.index.max(first_b.index);
            let high = a.last_index().min(b.last_index());
            let mut matched_above = None;
            let mut index = high;
            while index >= low {
                let (Some(x), Some(y)) = (a.slot(index), b.slot(index)) else {
                    break;
                };
                let same_term = x.term == y.term;
                if same_term && x.digest != y.digest {
                    return violation(
                        "log matching",
                        format!(
                            "{} and {} disagree on the command at index {index}, both term {}",
                            a.id, b.id, x.term
                        ),
                    );
                }
                if let (Some(above), false) = (matched_above, same_term) {
                    return violation(
                        "log matching",
                        format!(
                            "{} and {} agree at index {above} but differ at {index}",
                            a.id, b.id
                        ),
                    );
                }
                if same_term {
                    matched_above.get_or_insert(index);
                }
                let Some(prev) = index.prev() else { break };
                index = prev;
            }
        }
    }
    Ok(())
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
        assert_eq!(c.observe(&[follower(1, 2), leader(2, 2), view(3)]), Ok(()));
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
        c.observe(&[follower(1, 4), follower(2, 3)]).unwrap();
        let err = c.observe(&[follower(1, 4), leader(2, 3)]).unwrap_err();
        assert_eq!(err.rule, "election safety");
    }

    fn in_term(mut v: NodeView, term: u64, vote: Option<u64>) -> NodeView {
        v.term = Term::new(term);
        v.voted_for = vote.map(node);
        v
    }

    #[test]
    fn terms_may_rise_or_hold_but_not_fall() {
        let mut c = Checker::default();
        c.observe(&[in_term(view(1), 2, None)]).unwrap();
        c.observe(&[in_term(view(1), 2, None)]).unwrap();
        c.observe(&[in_term(view(1), 5, None)]).unwrap();
        let err = c.observe(&[in_term(view(1), 4, None)]).unwrap_err();
        assert_eq!(err.rule, "term monotonicity");
        assert!(
            err.detail.contains("n1 went from term 5 back to 4"),
            "{err}"
        );
    }

    #[test]
    fn a_crashed_node_that_comes_back_in_an_older_term_is_caught() {
        let mut c = Checker::default();
        let mut down = in_term(view(2), 6, None);
        down.up = false;
        c.observe(&[down]).unwrap();
        let err = c.observe(&[in_term(view(2), 3, None)]).unwrap_err();
        assert_eq!(err.rule, "term monotonicity");
    }

    #[test]
    fn one_vote_per_term_is_fine_and_a_new_term_resets_it() {
        let mut c = Checker::default();
        c.observe(&[in_term(view(1), 1, Some(2))]).unwrap();
        c.observe(&[in_term(view(1), 1, Some(2))]).unwrap();
        c.observe(&[in_term(view(1), 2, None)]).unwrap();
        c.observe(&[in_term(view(1), 2, Some(3))]).unwrap();
    }

    #[test]
    fn a_second_vote_or_a_forgotten_vote_in_one_term_is_caught() {
        let mut c = Checker::default();
        c.observe(&[in_term(view(1), 4, Some(2))]).unwrap();
        let err = c.observe(&[in_term(view(1), 4, Some(3))]).unwrap_err();
        assert_eq!(err.rule, "vote stability");
        assert!(err.detail.contains("voted for n2 then n3"), "{err}");
        let err = c.observe(&[in_term(view(1), 4, None)]).unwrap_err();
        assert!(err.detail.contains("forgot its vote for n2"), "{err}");
    }

    #[test]
    fn logs_that_agree_or_only_differ_before_any_match_are_fine() {
        let mut c = Checker::default();
        let a = with_log(follower(1, 3), &[(1, 1), (2, 2), (3, 3)]);
        let b = with_log(follower(2, 3), &[(1, 1), (2, 2)]);
        let long = with_log(follower(3, 3), &[(1, 1), (3, 9), (3, 3)]);
        c.observe(&[a.clone(), b.clone()]).unwrap();
        let err = c.observe(&[a, b, long]).unwrap_err();
        assert_eq!(err.rule, "log matching");
        assert!(
            err.detail.contains("agree at index 3 but differ at 2"),
            "{err}"
        );
    }

    #[test]
    fn logs_that_differ_in_term_at_every_index_do_not_match_at_all() {
        let mut c = Checker::default();
        let a = with_log(follower(1, 4), &[(1, 1), (2, 2), (2, 3)]);
        let b = with_log(follower(2, 4), &[(1, 1), (3, 5), (4, 6)]);
        assert_eq!(c.observe(&[a, b]), Ok(()));
    }

    #[test]
    fn one_index_and_term_with_two_commands_is_caught() {
        let mut c = Checker::default();
        let a = with_log(follower(1, 2), &[(1, 1), (2, 7)]);
        let b = with_log(follower(2, 2), &[(1, 1), (2, 8)]);
        let err = c.observe(&[a, b]).unwrap_err();
        assert_eq!(err.rule, "log matching");
        assert!(err.detail.contains("index 2, both term 2"), "{err}");
    }

    #[test]
    fn logs_with_different_snapshots_are_compared_where_they_overlap() {
        let mut c = Checker::default();
        let mut a = with_log(follower(1, 2), &[(1, 1), (1, 2), (2, 3), (2, 4)]);
        a.snapshot_index = ballot::types::LogIndex::new(2);
        a.snapshot_term = Term::new(1);
        a.log.drain(..2);
        let b = with_log(follower(2, 2), &[(1, 1), (1, 2), (2, 3), (2, 9)]);
        let err = c.observe(&[a, b]).unwrap_err();
        assert_eq!(err.rule, "log matching");
    }

    #[test]
    fn a_malformed_log_is_caught() {
        let mut c = Checker::default();
        let mut gap = with_log(follower(1, 2), &[(1, 1), (1, 2)]);
        gap.log[1].index = ballot::types::LogIndex::new(3);
        assert_eq!(c.observe(&[gap]).unwrap_err().rule, "log shape");
        let falling = with_log(follower(1, 3), &[(2, 1), (1, 2)]);
        assert_eq!(c.observe(&[falling]).unwrap_err().rule, "log shape");
        let future = with_log(follower(1, 1), &[(2, 1)]);
        assert_eq!(c.observe(&[future]).unwrap_err().rule, "log shape");
        let mut early = with_log(follower(1, 1), &[(1, 1)]);
        early.commit = ballot::types::LogIndex::new(2);
        assert_eq!(c.observe(&[early]).unwrap_err().rule, "log shape");
    }
}
