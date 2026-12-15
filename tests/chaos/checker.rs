//! Raft's safety rules, checked against what every node looks like after
//! each tick. The checker remembers what it has seen, so it catches rules
//! that span time: a term with two leaders, a committed entry that changes
//! later, a term that goes backwards.

use std::collections::BTreeMap;
use std::fmt;

use ballot::{
    consensus::Role,
    types::{LogIndex, NodeId, Term},
};

use crate::view::{NodeView, Slot};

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
    /// The first committed entry seen at each index. Nothing may ever
    /// differ from it. The digest is unknown for entries only seen as the
    /// last entry of a snapshot.
    committed: BTreeMap<LogIndex, Committed>,
    /// The log each node had when last seen leading, and its term.
    leader_logs: BTreeMap<NodeId, (Term, Vec<Slot>)>,
}

#[derive(Debug, Clone, Copy)]
struct Committed {
    term: Term,
    digest: Option<u64>,
    seen_by: NodeId,
    /// The highest term any node was in when the entry was first seen
    /// committed. It was committed in this term or an earlier one.
    bound: Term,
}

impl Checker {
    /// Check every rule against the nodes as they are now.
    pub fn observe(&mut self, views: &[NodeView]) -> Result<(), Violation> {
        for v in views.iter().filter(|v| v.full) {
            log_shape(v)?;
        }
        log_matching(views)?;
        self.leader_append_only(views)?;
        self.leader_completeness(views)?;
        self.state_machine_safety(views)?;
        self.term_monotonicity(views)?;
        self.vote_stability(views)?;
        self.election_safety(views)
    }

    /// True for a leader of a term not seen before. Leader completeness can
    /// only be checked on a full view, so the caller reads one for it.
    pub fn needs_full(&self, v: &NodeView) -> bool {
        v.role == Role::Leader && !self.leaders.contains_key(&v.term)
    }

    /// The leader seen for each term so far.
    pub fn leaders(&self) -> &BTreeMap<Term, NodeId> {
        &self.leaders
    }

    /// A leader never overwrites or deletes entries in its own log, only
    /// appends. A snapshot may fold the front away.
    fn leader_append_only(&mut self, views: &[NodeView]) -> Result<(), Violation> {
        for v in views {
            if v.role != Role::Leader {
                self.leader_logs.remove(&v.id);
                continue;
            }
            if !v.full {
                continue;
            }
            if let Some((term, before)) = self.leader_logs.get(&v.id)
                && *term == v.term
            {
                if let Some(last) = before.last()
                    && v.last_index() < last.index
                {
                    return violation(
                        "leader append-only",
                        format!(
                            "{} shortened its log from {} to {} in term {}",
                            v.id,
                            last.index,
                            v.last_index(),
                            v.term
                        ),
                    );
                }
                for old in before.iter().filter(|s| s.index > v.snapshot_index) {
                    if v.slot(old.index) != Some(old) {
                        return violation(
                            "leader append-only",
                            format!(
                                "{} changed index {} while leading term {}",
                                v.id, old.index, v.term
                            ),
                        );
                    }
                }
            }
            self.leader_logs.insert(v.id, (v.term, v.log.clone()));
        }
        Ok(())
    }

    /// Leader completeness: a new leader holds every entry that was
    /// committed in an earlier term. Only entries seen committed while every
    /// node was still below the leader's term are held to this, because
    /// anything newer might have been committed by the leader itself.
    fn leader_completeness(&self, views: &[NodeView]) -> Result<(), Violation> {
        for v in views.iter().filter(|v| v.role == Role::Leader && v.full) {
            if self.leaders.contains_key(&v.term) {
                continue;
            }
            for (&index, c) in self.committed.iter().filter(|(_, c)| c.bound < v.term) {
                let have = v.term_at(index);
                let folded = index < v.snapshot_index;
                if folded {
                    continue;
                }
                if have != Some(c.term) {
                    return violation(
                        "leader completeness",
                        format!(
                            "{} leads term {} without index {index} (term {}, committed by {}), it has {}",
                            v.id,
                            v.term,
                            c.term,
                            c.seen_by,
                            have.map_or("nothing".to_string(), |t| format!("term {t}")),
                        ),
                    );
                }
                let digest = v.slot(index).map(|s| s.digest);
                if matches!((c.digest, digest), (Some(a), Some(b)) if a != b) {
                    return violation(
                        "leader completeness",
                        format!(
                            "{} leads term {} with another command at index {index}",
                            v.id, v.term
                        ),
                    );
                }
            }
        }
        Ok(())
    }

    /// State machine safety: once an entry is committed at an index, no
    /// node ever commits or applies a different one there.
    fn state_machine_safety(&mut self, views: &[NodeView]) -> Result<(), Violation> {
        let bound = views.iter().map(|v| v.term).max().unwrap_or_default();
        for v in views {
            if v.snapshot_index != LogIndex::ZERO {
                self.commit(v.id, v.snapshot_index, v.snapshot_term, None, bound)?;
            }
            if !v.full {
                continue;
            }
            for s in v.committed().chain(&v.applied) {
                self.commit(v.id, s.index, s.term, Some(s.digest), bound)?;
            }
            let applied = v.applied.len() as u64;
            if v.snapshot_index.get() + applied > v.commit.get() {
                return violation(
                    "state machine safety",
                    format!("{} applied past its commit index {}", v.id, v.commit),
                );
            }
        }
        Ok(())
    }

    fn commit(
        &mut self,
        node: NodeId,
        index: LogIndex,
        term: Term,
        digest: Option<u64>,
        bound: Term,
    ) -> Result<(), Violation> {
        let seen = self.committed.entry(index).or_insert(Committed {
            term,
            digest,
            seen_by: node,
            bound,
        });
        let digests_differ = matches!((seen.digest, digest), (Some(a), Some(b)) if a != b);
        if seen.term != term || digests_differ {
            return violation(
                "state machine safety",
                format!(
                    "index {index} is term {} on {} but term {term} on {node}{}",
                    seen.term,
                    seen.seen_by,
                    if seen.term == term {
                        " with another command"
                    } else {
                        ""
                    }
                ),
            );
        }
        seen.digest = seen.digest.or(digest);
        Ok(())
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
    for (n, a) in views.iter().enumerate().filter(|(_, v)| v.full) {
        for b in views[n + 1..].iter().filter(|v| v.full) {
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

    fn committing(mut v: NodeView, commit: u64) -> NodeView {
        v.commit = ballot::types::LogIndex::new(commit);
        v.applied = v.log.iter().take(commit as usize).copied().collect();
        v
    }

    #[test]
    fn nodes_that_commit_the_same_entries_agree() {
        let mut c = Checker::default();
        let a = committing(with_log(follower(1, 2), &[(1, 1), (2, 2), (2, 3)]), 3);
        let b = committing(with_log(follower(2, 2), &[(1, 1), (2, 2)]), 2);
        c.observe(&[a.clone(), b]).unwrap();
        let later = committing(with_log(follower(2, 2), &[(1, 1), (2, 2), (2, 3)]), 3);
        c.observe(&[a, later]).unwrap();
    }

    #[test]
    fn a_committed_entry_that_changes_later_is_caught() {
        let mut c = Checker::default();
        c.observe(&[committing(with_log(follower(1, 1), &[(1, 1), (1, 2)]), 2)])
            .unwrap();
        let rewritten = committing(with_log(follower(1, 3), &[(1, 1), (3, 5)]), 2);
        let err = c.observe(&[rewritten]).unwrap_err();
        assert_eq!(err.rule, "state machine safety");
        assert!(
            err.detail
                .contains("index 2 is term 1 on n1 but term 3 on n1"),
            "{err}"
        );
    }

    #[test]
    fn two_nodes_committing_different_commands_at_one_index_are_caught() {
        let mut c = Checker::default();
        let a = committing(with_log(follower(1, 1), &[(1, 7)]), 1);
        let b = committing(with_log(follower(2, 1), &[(1, 8)]), 1);
        c.observe(&[a]).unwrap();
        let err = c.observe(&[b]).unwrap_err();
        assert!(err.detail.contains("with another command"), "{err}");
    }

    #[test]
    fn an_applied_entry_that_differs_from_the_committed_one_is_caught() {
        let mut c = Checker::default();
        c.observe(&[committing(with_log(follower(1, 1), &[(1, 7)]), 1)])
            .unwrap();
        let mut b = committing(with_log(follower(2, 1), &[(1, 7)]), 1);
        b.applied[0].digest = 99;
        assert_eq!(c.observe(&[b]).unwrap_err().rule, "state machine safety");
    }

    #[test]
    fn a_snapshot_must_match_what_was_committed_and_cannot_apply_past_commit() {
        let mut c = Checker::default();
        c.observe(&[committing(with_log(follower(1, 2), &[(1, 1), (2, 2)]), 2)])
            .unwrap();
        let mut snap = view(2);
        snap.term = Term::new(2);
        snap.snapshot_index = ballot::types::LogIndex::new(2);
        snap.snapshot_term = Term::new(2);
        snap.commit = snap.snapshot_index;
        c.observe(&[snap.clone()]).unwrap();
        snap.snapshot_term = Term::new(1);
        assert_eq!(c.observe(&[snap]).unwrap_err().rule, "state machine safety");

        let mut ahead = with_log(follower(3, 1), &[(1, 1)]);
        ahead.applied = ahead.log.clone();
        let err = Checker::default().observe(&[ahead]).unwrap_err();
        assert!(err.detail.contains("applied past its commit"), "{err}");
    }

    #[test]
    fn a_new_leader_with_every_earlier_commit_is_fine() {
        let mut c = Checker::default();
        let old = committing(with_log(leader(1, 1), &[(1, 1), (1, 2)]), 2);
        c.observe(&[old.clone(), follower(2, 1)]).unwrap();
        let mut next = with_log(leader(2, 2), &[(1, 1), (1, 2), (2, 3)]);
        next.commit = ballot::types::LogIndex::new(2);
        c.observe(&[follower(1, 2), next]).unwrap();
    }

    #[test]
    fn a_new_leader_missing_a_committed_entry_is_caught() {
        let mut c = Checker::default();
        let old = committing(with_log(leader(1, 1), &[(1, 1), (1, 2)]), 2);
        c.observe(&[old, follower(2, 1)]).unwrap();
        let err = c
            .observe(&[follower(1, 2), with_log(leader(2, 2), &[(1, 1)])])
            .unwrap_err();
        assert_eq!(err.rule, "leader completeness");
        assert!(err.detail.contains("without index 2"), "{err}");
    }

    #[test]
    fn a_new_leader_with_a_different_entry_or_a_snapshot_is_checked_too() {
        let mut c = Checker::default();
        let old = committing(with_log(leader(1, 1), &[(1, 1), (1, 2)]), 2);
        c.observe(&[old, follower(2, 1)]).unwrap();
        let wrong = with_log(leader(2, 2), &[(1, 1), (2, 9)]);
        assert_eq!(c.observe(&[wrong]).unwrap_err().rule, "leader completeness");

        let mut folded = leader(3, 3);
        folded.snapshot_index = ballot::types::LogIndex::new(2);
        folded.snapshot_term = Term::new(1);
        folded.commit = folded.snapshot_index;
        c.observe(&[folded]).unwrap();
        let mut bad = leader(4, 4);
        bad.snapshot_index = ballot::types::LogIndex::new(2);
        bad.snapshot_term = Term::new(3);
        bad.commit = bad.snapshot_index;
        assert!(c.observe(&[bad]).is_err());
    }

    #[test]
    fn entries_committed_while_the_leaders_term_was_current_are_skipped() {
        let mut c = Checker::default();
        c.observe(&[committing(with_log(follower(1, 2), &[(2, 1)]), 1)])
            .unwrap();
        c.observe(&[follower(1, 2), leader(2, 2)]).unwrap();
    }

    #[test]
    fn a_leader_that_only_appends_or_compacts_is_fine() {
        let mut c = Checker::default();
        c.observe(&[with_log(leader(1, 1), &[(1, 1), (1, 2)])])
            .unwrap();
        c.observe(&[with_log(leader(1, 1), &[(1, 1), (1, 2), (1, 3)])])
            .unwrap();
        let mut folded = with_log(leader(1, 1), &[(1, 1), (1, 2), (1, 3)]);
        folded.snapshot_index = ballot::types::LogIndex::new(2);
        folded.snapshot_term = Term::new(1);
        folded.log.drain(..2);
        folded.commit = folded.snapshot_index;
        c.observe(&[folded]).unwrap();
    }

    #[test]
    fn a_leader_that_rewrites_or_truncates_its_log_is_caught() {
        let mut c = Checker::default();
        c.observe(&[with_log(leader(1, 1), &[(1, 1), (1, 2)])])
            .unwrap();
        let err = c
            .observe(&[with_log(leader(1, 1), &[(1, 1), (1, 5)])])
            .unwrap_err();
        assert_eq!(err.rule, "leader append-only");
        assert!(err.detail.contains("changed index 2"), "{err}");

        let mut c = Checker::default();
        c.observe(&[with_log(leader(1, 1), &[(1, 1), (1, 2)])])
            .unwrap();
        let err = c.observe(&[with_log(leader(1, 1), &[(1, 1)])]).unwrap_err();
        assert!(err.detail.contains("shortened"), "{err}");
    }

    #[test]
    fn a_follower_may_truncate_and_a_new_term_starts_fresh() {
        let mut c = Checker::default();
        c.observe(&[with_log(leader(1, 1), &[(1, 1), (1, 2)])])
            .unwrap();
        c.observe(&[with_log(follower(1, 2), &[(1, 1)])]).unwrap();
        c.observe(&[with_log(leader(1, 3), &[(1, 1), (3, 9)])])
            .unwrap();
    }

    #[test]
    fn light_views_skip_the_log_rules_but_still_check_terms_and_leaders() {
        let mut c = Checker::default();
        let light = |n: u64, term: u64| {
            let mut v = leader(n, term);
            v.full = false;
            v
        };
        assert!(c.needs_full(&light(1, 1)));
        c.observe(&[light(1, 1)]).unwrap();
        assert!(!c.needs_full(&light(1, 1)));
        assert!(c.needs_full(&light(2, 2)));
        let err = c.observe(&[light(1, 1), light(2, 1)]).unwrap_err();
        assert_eq!(err.rule, "election safety");
        let mut back = follower(1, 0);
        back.full = false;
        assert_eq!(c.observe(&[back]).unwrap_err().rule, "term monotonicity");
    }
}
