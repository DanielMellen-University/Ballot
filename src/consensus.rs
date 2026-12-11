//! Role and term transitions shared by future Raft message handlers.

use crate::{
    storage::{HardState, Storage, StorageError},
    types::{NodeId, Term},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TermObservation {
    Stale,
    Current,
    Advanced,
}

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

    fn persist(&mut self, state: HardState) -> Result<(), StorageError> {
        self.store.save_hard_state(state)?;
        self.hard_state = state;
        Ok(())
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
