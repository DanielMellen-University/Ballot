//! What the safety checks see of a node: its role, term, vote, commit
//! point and the shape of its log, without the log's commands.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use ballot::{
    consensus::Role,
    log::Entry,
    raft::Raft,
    storage::Storage,
    types::{LogIndex, NodeId, Term},
};

/// One log entry reduced to where it sits, the term that made it and a
/// fingerprint of its command. Two entries with the same index and term
/// must have the same fingerprint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot {
    pub index: LogIndex,
    pub term: Term,
    pub digest: u64,
}

impl Slot {
    pub fn of(entry: &Entry) -> Self {
        let mut hasher = DefaultHasher::new();
        format!("{:?}", entry.command).hash(&mut hasher);
        Slot {
            index: entry.index,
            term: entry.term,
            digest: hasher.finish(),
        }
    }
}

/// A node's state at one moment.
#[derive(Debug, Clone)]
pub struct NodeView {
    pub id: NodeId,
    /// False while the node is crashed. Its state is whatever it had.
    pub up: bool,
    pub role: Role,
    pub term: Term,
    pub voted_for: Option<NodeId>,
    pub commit: LogIndex,
    /// Last index folded into the node's snapshot, zero without one.
    pub snapshot_index: LogIndex,
    /// Term of the entry at `snapshot_index`, zero without a snapshot.
    pub snapshot_term: Term,
    /// Whether `log` and `applied` were read. Reading them costs time
    /// proportional to the log, so most ticks only read the rest.
    pub full: bool,
    /// Entries after the snapshot, in index order.
    pub log: Vec<Slot>,
    /// Entries the node has applied after its snapshot, in index order.
    pub applied: Vec<Slot>,
}

impl NodeView {
    pub fn capture<S: Storage>(raft: &Raft<S>, up: bool, full: bool) -> Self {
        let snapshot_index = raft.snapshot_index();
        let snapshot_term = if snapshot_index == LogIndex::ZERO {
            Term::ZERO
        } else {
            raft.term_at(snapshot_index).expect("snapshot term")
        };
        NodeView {
            id: raft.id(),
            up,
            role: raft.role(),
            term: raft.term(),
            voted_for: raft.voted_for(),
            commit: raft.commit_index(),
            snapshot_index,
            snapshot_term,
            full,
            log: if full {
                raft.log().expect("read log").iter().map(Slot::of).collect()
            } else {
                Vec::new()
            },
            applied: if full {
                raft.applied().iter().map(Slot::of).collect()
            } else {
                Vec::new()
            },
        }
    }

    /// The last index this node has applied.
    pub fn applied_to(&self) -> LogIndex {
        LogIndex::new(self.snapshot_index.get() + self.applied.len() as u64)
    }

    /// The last index in the log, or the snapshot's when the log is empty.
    pub fn last_index(&self) -> LogIndex {
        self.log.last().map_or(self.snapshot_index, |s| s.index)
    }

    /// The entry at `index` if the log still holds it.
    pub fn slot(&self, index: LogIndex) -> Option<&Slot> {
        let first = self.log.first()?.index;
        let offset = usize::try_from(index.get().checked_sub(first.get())?).ok()?;
        self.log.get(offset)
    }

    /// The term at `index`, counting the snapshot's last entry.
    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == self.snapshot_index && index != LogIndex::ZERO {
            return Some(self.snapshot_term);
        }
        self.slot(index).map(|s| s.term)
    }

    /// The part of the log this node knows is committed.
    pub fn committed(&self) -> impl Iterator<Item = &Slot> {
        let commit = self.commit;
        self.log.iter().take_while(move |s| s.index <= commit)
    }
}

#[cfg(test)]
pub mod build {
    //! Hand-built views for tests of the checks.
    use super::*;

    pub fn node(n: u64) -> NodeId {
        NodeId::new(n)
    }

    pub fn slot(index: u64, term: u64, digest: u64) -> Slot {
        Slot {
            index: LogIndex::new(index),
            term: Term::new(term),
            digest,
        }
    }

    /// A follower in term 0 with an empty log.
    pub fn view(n: u64) -> NodeView {
        NodeView {
            id: node(n),
            up: true,
            role: Role::Follower,
            term: Term::ZERO,
            voted_for: None,
            commit: LogIndex::ZERO,
            snapshot_index: LogIndex::ZERO,
            snapshot_term: Term::ZERO,
            full: true,
            log: Vec::new(),
            applied: Vec::new(),
        }
    }

    pub fn follower(n: u64, term: u64) -> NodeView {
        NodeView {
            term: Term::new(term),
            ..view(n)
        }
    }

    pub fn leader(n: u64, term: u64) -> NodeView {
        NodeView {
            role: Role::Leader,
            term: Term::new(term),
            ..view(n)
        }
    }

    /// A node whose log holds `(term, digest)` entries from index 1.
    pub fn with_log(mut v: NodeView, entries: &[(u64, u64)]) -> NodeView {
        v.log = entries
            .iter()
            .enumerate()
            .map(|(i, &(term, digest))| slot(i as u64 + 1, term, digest))
            .collect();
        v
    }
}

#[cfg(test)]
mod tests {
    use super::build::*;
    use super::*;
    use ballot::{log::Command, raft::RaftCluster};

    #[test]
    fn slots_are_found_by_index_and_the_committed_prefix_stops_at_commit() {
        let mut v = with_log(view(1), &[(1, 10), (1, 11), (2, 12)]);
        v.commit = LogIndex::new(2);
        assert_eq!(v.slot(LogIndex::new(3)).unwrap().digest, 12);
        assert!(v.slot(LogIndex::new(4)).is_none());
        assert!(v.slot(LogIndex::ZERO).is_none());
        assert_eq!(v.committed().count(), 2);
        assert_eq!(v.last_index(), LogIndex::new(3));
    }

    #[test]
    fn a_snapshot_shifts_the_log_and_keeps_its_own_term() {
        let mut v = view(1);
        v.snapshot_index = LogIndex::new(4);
        v.snapshot_term = Term::new(2);
        v.log = vec![slot(5, 3, 1), slot(6, 3, 2)];
        assert_eq!(v.slot(LogIndex::new(6)).unwrap().digest, 2);
        assert!(v.slot(LogIndex::new(4)).is_none());
        assert_eq!(v.term_at(LogIndex::new(4)), Some(Term::new(2)));
        assert_eq!(v.term_at(LogIndex::new(5)), Some(Term::new(3)));
        assert_eq!(v.last_index(), LogIndex::new(6));
        assert_eq!(view(2).last_index(), LogIndex::ZERO);
    }

    #[test]
    fn capture_reads_a_live_leader_and_a_follower() {
        let mut cluster = RaftCluster::new(3, 4);
        let (leader, term) = cluster.run_until_leader(500).unwrap();
        cluster.propose(Command::Noop).unwrap();
        for _ in 0..50 {
            cluster.tick();
        }
        let views: Vec<NodeView> = cluster
            .nodes()
            .iter()
            .map(|n| NodeView::capture(n, !cluster.is_down(n.id()), true))
            .collect();
        let lead = views.iter().find(|v| v.id == leader).unwrap();
        assert!(lead.up);
        assert_eq!((lead.role, lead.term), (Role::Leader, term));
        assert!(lead.log.len() >= 2);
        assert_eq!(lead.commit, lead.last_index());
        let light = NodeView::capture(cluster.node(leader).unwrap(), true, false);
        assert!(!light.full && light.log.is_empty() && light.applied.is_empty());
        assert_eq!(
            (light.role, light.term, light.commit),
            (lead.role, lead.term, lead.commit)
        );
        for v in &views {
            assert_eq!(v.applied.len(), v.commit.get() as usize);
            assert_eq!(v.log, lead.log);
            assert!(v.voted_for.is_some());
        }
    }
}
