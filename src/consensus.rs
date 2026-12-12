//! Role and term transitions shared by future Raft message handlers.

use crate::{
    storage::{HardState, Storage, StorageError},
    types::{LogIndex, NodeId, Term},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Volatile role; it is reset to follower on every restart.
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Ordering of an incoming term relative to the saved local term.
pub enum TermObservation {
    Stale,
    Current,
    Advanced,
}

#[derive(Debug)]
pub enum CampaignError {
    TermExhausted,
    Storage(StorageError),
}

impl std::fmt::Display for CampaignError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TermExhausted => f.write_str("Raft term space exhausted"),
            Self::Storage(err) => write!(f, "could not save campaign: {err}"),
        }
    }
}

impl std::error::Error for CampaignError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::TermExhausted => None,
            Self::Storage(error) => Some(error),
        }
    }
}

/// A Raft node's role and persisted term/vote, without election or RPC policy.
pub struct Node<S: Storage> {
    id: NodeId,
    store: S,
    hard_state: HardState,
    role: Role,
}

impl<S: Storage> Node<S> {
    /// Recover the saved term and vote, always starting as a follower.
    pub fn open(id: NodeId, store: S) -> Result<Self, StorageError> {
        let hard_state = store.hard_state()?;
        Ok(Self {
            id,
            store,
            hard_state,
            role: Role::Follower,
        })
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn term(&self) -> Term {
        self.hard_state.term
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn voted_for(&self) -> Option<NodeId> {
        self.hard_state.voted_for
    }

    /// Start a campaign at a newer term and persist this node's self-vote.
    pub fn start_campaign(&mut self) -> Result<Term, CampaignError> {
        let next = self
            .term()
            .get()
            .checked_add(1)
            .ok_or(CampaignError::TermExhausted)?;
        let term = Term::new(next);
        self.persist(HardState {
            term,
            voted_for: Some(self.id),
        })
        .map_err(CampaignError::Storage)?;
        self.role = Role::Candidate;
        Ok(term)
    }

    /// Promote a candidate after the caller has verified a quorum for this term.
    ///
    /// An election result from an older term cannot change the role.
    pub fn confirm_campaign(&mut self, term: Term) -> bool {
        if self.role != Role::Candidate || self.term() != term {
            return false;
        }
        self.role = Role::Leader;
        true
    }

    /// Observe a message term. Persist a newer term before becoming a follower.
    pub fn observe_term(&mut self, incoming: Term) -> Result<TermObservation, StorageError> {
        use std::cmp::Ordering;
        Ok(match incoming.cmp(&self.term()) {
            Ordering::Less => TermObservation::Stale,
            Ordering::Equal => TermObservation::Current,
            Ordering::Greater => {
                self.persist(HardState {
                    term: incoming,
                    voted_for: None,
                })?;
                self.role = Role::Follower;
                TermObservation::Advanced
            }
        })
    }

    /// Return to follower in the current term, for a candidate that hears
    /// from this term's leader. The saved term and vote do not change.
    pub fn step_down(&mut self) {
        self.role = Role::Follower;
    }

    /// Index and term of the last log entry, for RequestVote freshness.
    pub fn last_log(&self) -> Result<(LogIndex, Term), StorageError> {
        let index = self.store.last_index()?;
        Ok((index, self.store.term_at(index)?))
    }

    /// Persist a vote for `candidate` in the current term. The caller
    /// checks term and log freshness first; this only records the vote
    /// before any reply is sent, as Raft requires.
    pub fn grant_vote(&mut self, candidate: NodeId) -> Result<(), StorageError> {
        self.persist(HardState {
            term: self.term(),
            voted_for: Some(candidate),
        })
    }

    fn persist(&mut self, state: HardState) -> Result<(), StorageError> {
        self.store.save_hard_state(state)?;
        self.hard_state = state;
        Ok(())
    }

    /// Read access to the storage backend, for log reads.
    pub fn storage(&self) -> &S {
        &self.store
    }

    /// Write access to the storage backend, for appending and truncating
    /// the log. Term and vote changes go through the methods above.
    pub fn storage_mut(&mut self) -> &mut S {
        &mut self.store
    }

    /// Give back the storage backend, for example to simulate reopening a node.
    pub fn into_storage(self) -> S {
        self.store
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemStorage;

    fn id(n: u64) -> NodeId {
        NodeId::new(n)
    }

    #[test]
    fn stale_and_current_terms_do_not_revoke_a_leader_or_its_vote() {
        let mut node = Node::open(id(1), MemStorage::default()).unwrap();
        let campaign = node.start_campaign().unwrap();
        assert!(node.confirm_campaign(campaign));
        assert_eq!(node.observe_term(Term::ZERO), Ok(TermObservation::Stale));
        assert_eq!(node.observe_term(campaign), Ok(TermObservation::Current));
        assert_eq!((node.role(), node.voted_for()), (Role::Leader, Some(id(1))));
    }

    #[test]
    fn term_exhaustion_does_not_change_the_role_or_vote() {
        let mut store = MemStorage::default();
        let end = HardState {
            term: Term::new(u64::MAX),
            voted_for: Some(id(9)),
        };
        store.save_hard_state(end).unwrap();
        let mut node = Node::open(id(1), store).unwrap();
        assert!(matches!(
            node.start_campaign(),
            Err(CampaignError::TermExhausted)
        ));
        assert_eq!(node.role(), Role::Follower);
        assert_eq!(node.into_storage().hard_state().unwrap(), end);
    }

    #[test]
    fn higher_terms_demote_candidates_and_leaders_and_clear_votes() {
        for leader in [false, true] {
            let mut node = Node::open(id(1), MemStorage::default()).unwrap();
            let election = node.start_campaign().unwrap();
            if leader {
                assert!(node.confirm_campaign(election));
            }
            assert_eq!(
                node.observe_term(Term::new(7)),
                Ok(TermObservation::Advanced)
            );
            assert_eq!((node.role(), node.voted_for()), (Role::Follower, None));
            assert!(!node.confirm_campaign(election));
            let mut store = node.into_storage();
            assert_eq!(
                store.hard_state().unwrap(),
                HardState {
                    term: Term::new(7),
                    voted_for: None
                }
            );
            store
                .save_hard_state(HardState {
                    term: Term::new(8),
                    voted_for: None,
                })
                .unwrap();
            assert_eq!(Node::open(id(1), store).unwrap().term(), Term::new(8));
        }
    }

    #[test]
    fn only_a_candidate_in_the_matching_term_can_be_promoted() {
        let mut node = Node::open(id(1), MemStorage::default()).unwrap();
        assert!(!node.confirm_campaign(Term::ZERO));
        let election = node.start_campaign().unwrap();
        assert!(!node.confirm_campaign(Term::new(2)));
        assert!(node.confirm_campaign(election));
        assert_eq!(node.role(), Role::Leader);
        assert!(!node.confirm_campaign(election));
    }

    #[test]
    fn a_candidate_persists_a_self_vote_before_campaigning() {
        let mut node = Node::open(id(1), MemStorage::default()).unwrap();
        assert_eq!(node.start_campaign().unwrap(), Term::new(1));
        assert_eq!(node.role(), Role::Candidate);
        let node = Node::open(id(1), node.into_storage()).unwrap();
        assert_eq!((node.term(), node.voted_for()), (Term::new(1), Some(id(1))));
        assert_eq!(node.role(), Role::Follower);
    }

    #[test]
    fn observes_higher_term_durably_without_rolling_back_on_stale_messages() {
        let mut store = MemStorage::default();
        store
            .save_hard_state(HardState {
                term: Term::new(5),
                voted_for: Some(id(9)),
            })
            .unwrap();
        let mut node = Node::open(id(1), store).unwrap();
        assert_eq!(node.observe_term(Term::new(4)), Ok(TermObservation::Stale));
        assert_eq!(
            node.observe_term(Term::new(5)),
            Ok(TermObservation::Current)
        );
        assert_eq!(node.voted_for(), Some(id(9)));
        assert_eq!(
            node.observe_term(Term::new(7)),
            Ok(TermObservation::Advanced)
        );
        let reopened = Node::open(id(1), node.into_storage()).unwrap();
        assert_eq!(
            (reopened.term(), reopened.voted_for()),
            (Term::new(7), None)
        );
    }

    #[test]
    fn a_candidate_steps_down_without_changing_term_or_vote() {
        let mut node = Node::open(id(1), MemStorage::default()).unwrap();
        let term = node.start_campaign().unwrap();
        node.step_down();
        assert_eq!(node.role(), Role::Follower);
        assert_eq!((node.term(), node.voted_for()), (term, Some(id(1))));
        assert!(!node.confirm_campaign(term));
    }

    #[test]
    fn restart_restores_term_and_vote_but_not_leadership() {
        let mut store = MemStorage::default();
        store
            .save_hard_state(HardState {
                term: Term::new(5),
                voted_for: Some(id(9)),
            })
            .unwrap();
        let node = Node::open(id(1), store).unwrap();
        assert_eq!(node.id(), id(1));
        assert_eq!(node.role(), Role::Follower);
        assert_eq!(node.term(), Term::new(5));
        assert_eq!(node.voted_for(), Some(id(9)));
    }
}
