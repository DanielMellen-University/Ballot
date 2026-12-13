//! A KV store per Raft node, on the simulated network.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;

use super::{Answer, KvStore};
use crate::log::{ClientOp, Command, RequestId};
use crate::raft::{ProposeError, RaftCluster, RaftMessage};
use crate::sim_network::SimNetwork;
use crate::storage::{DiskStorage, Durability, MemStorage, Reopen, Storage, StorageError};
use crate::types::{LogIndex, NodeId, Term};

/// One client request: who sent it, its sequence number and what it asks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvRequest {
    pub id: RequestId,
    pub op: ClientOp,
}

/// Why a node turned a request away, or why a client gave up waiting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvError {
    /// Only the leader takes requests. Carries the leader this node knows,
    /// if any, so the client can go there next.
    NotLeader { leader_hint: Option<NodeId> },
    /// The node is down or not in the cluster.
    Unavailable { node: NodeId },
    /// The client ran out of ticks before the request committed. The
    /// request may still commit later.
    TimedOut { id: RequestId },
    /// The node could not write its log.
    Storage(StorageError),
}

impl fmt::Display for KvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLeader {
                leader_hint: Some(id),
            } => write!(f, "not the leader, try {id}"),
            Self::NotLeader { leader_hint: None } => f.write_str("not the leader, leader unknown"),
            Self::Unavailable { node } => write!(f, "{node} is unavailable"),
            Self::TimedOut { id } => write!(f, "request {id} timed out"),
            Self::Storage(err) => write!(f, "storage failed: {err}"),
        }
    }
}

impl std::error::Error for KvError {}

impl From<ProposeError> for KvError {
    fn from(err: ProposeError) -> Self {
        match err {
            ProposeError::NotLeader { leader } => Self::NotLeader {
                leader_hint: leader,
            },
            ProposeError::Storage(err) => Self::Storage(err),
        }
    }
}

/// Where a submitted request sits in one node's log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ticket {
    pub node: NodeId,
    pub index: LogIndex,
    pub term: Term,
    pub id: RequestId,
}

/// What a client learns by checking on a ticket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Poll {
    /// Not committed yet as far as the node knows.
    Pending,
    /// Committed and applied. Carries the request's answer.
    Done(Answer),
    /// The entry was replaced by a newer leader, or the node went down.
    /// The request may or may not have committed elsewhere; the client
    /// sends it again, and the store drops it if it already applied.
    Lost,
}

/// A [`RaftCluster`] with a [`KvStore`] on every node. Each tick runs Raft,
/// then every live node applies what it newly committed.
///
/// The store is rebuilt from the log, not saved: a node that starts or
/// restarts begins with an empty store and replays the committed log once
/// it learns the commit index from a leader.
pub struct KvCluster<S: Storage = MemStorage> {
    raft: RaftCluster<S>,
    stores: BTreeMap<NodeId, KvStore>,
}

impl KvCluster {
    /// Nodes `1..=size` on memory storage and a network seeded with `seed`.
    pub fn new(size: usize, seed: u64) -> Self {
        Self::from_raft(RaftCluster::new(size, seed))
    }
}

impl KvCluster<DiskStorage> {
    /// Nodes `1..=size` keeping their Raft state in `dir/n<id>`. Calling
    /// this again on the same `dir` restarts the whole cluster from disk.
    pub fn on_disk(
        dir: impl AsRef<Path>,
        size: usize,
        seed: u64,
        durability: Durability,
    ) -> Result<Self, StorageError> {
        Ok(Self::from_raft(RaftCluster::on_disk(
            dir, size, seed, durability,
        )?))
    }
}

impl<S: Reopen> KvCluster<S> {
    /// An empty store on every node of `raft`.
    pub fn from_raft(raft: RaftCluster<S>) -> Self {
        let stores = raft
            .nodes()
            .iter()
            .map(|n| (n.id(), KvStore::new()))
            .collect();
        Self { raft, stores }
    }

    /// The Raft nodes underneath, for reading roles, logs and terms.
    pub fn raft(&self) -> &RaftCluster<S> {
        &self.raft
    }

    /// Configure drops, delay, reorder or partitions on the network.
    pub fn net_mut(&mut self) -> &mut SimNetwork<RaftMessage> {
        self.raft.net_mut()
    }

    /// Every node id, in order.
    pub fn ids(&self) -> Vec<NodeId> {
        self.stores.keys().copied().collect()
    }

    /// The live leader with the highest term, if any.
    pub fn leader(&self) -> Option<NodeId> {
        self.raft.leader()
    }

    /// The KV store on one node.
    pub fn store(&self, id: NodeId) -> Option<&KvStore> {
        self.stores.get(&id)
    }

    pub fn is_down(&self, id: NodeId) -> bool {
        self.raft.is_down(id)
    }

    /// Stop a node. Its store stays as it was until it restarts.
    pub fn crash(&mut self, id: NodeId) {
        self.raft.crash(id);
    }

    /// Bring a crashed node back. Raft keeps its log but forgets what it
    /// applied, so the store starts empty and replays the committed log.
    pub fn restart(&mut self, id: NodeId) {
        if !self.raft.is_down(id) {
            return;
        }
        self.raft.restart(id);
        if let Some(store) = self.stores.get_mut(&id) {
            *store = KvStore::new();
        }
    }

    pub fn tick(&mut self) {
        self.raft.tick();
        self.apply_committed();
    }

    /// Hand a request to one node. A leader appends it to its log and
    /// returns a ticket to check on; any other node says who leads.
    pub fn submit(&mut self, to: NodeId, request: KvRequest) -> Result<Ticket, KvError> {
        if self.raft.is_down(to) || !self.stores.contains_key(&to) {
            return Err(KvError::Unavailable { node: to });
        }
        let command = Command::Client {
            id: request.id,
            op: request.op,
        };
        let index = self.raft.propose_to(to, command)?;
        let term = self.raft.node(to).expect("node exists").term();
        // A single node commits on its own, so apply right away.
        self.apply_committed();
        Ok(Ticket {
            node: to,
            index,
            term,
            id: request.id,
        })
    }

    /// Check whether the entry behind `ticket` has committed on its node.
    pub fn poll(&self, ticket: &Ticket) -> Poll {
        let (Some(node), Some(store)) = (self.raft.node(ticket.node), self.store(ticket.node))
        else {
            return Poll::Lost;
        };
        if self.raft.is_down(ticket.node) {
            return Poll::Lost;
        }
        if store.last_applied() < ticket.index {
            return Poll::Pending;
        }
        let applied = &node.applied()[ticket.index.get() as usize - 1];
        if applied.term != ticket.term {
            // Same index, different term: a newer leader replaced it.
            return Poll::Lost;
        }
        // The client waits for this answer before it sends anything newer,
        // so the session still holds it.
        match store.answer(ticket.id) {
            Some(answer) => Poll::Done(answer.clone()),
            None => Poll::Lost,
        }
    }

    fn apply_committed(&mut self) {
        for node in self.raft.nodes() {
            if self.raft.is_down(node.id()) {
                continue;
            }
            let store = self.stores.get_mut(&node.id()).expect("store per node");
            store.catch_up(node.applied());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::ClientId;

    fn id(n: u64) -> NodeId {
        NodeId::new(n)
    }

    fn put(client: u64, seq: u64, key: &str, value: &str) -> KvRequest {
        KvRequest {
            id: RequestId {
                client: ClientId::new(client),
                seq,
            },
            op: ClientOp::Put {
                key: key.into(),
                value: value.into(),
            },
        }
    }

    fn wait(cluster: &mut KvCluster, ticket: &Ticket, ticks: u64) -> Poll {
        for _ in 0..ticks {
            match cluster.poll(ticket) {
                Poll::Pending => cluster.tick(),
                done => return done,
            }
        }
        cluster.poll(ticket)
    }

    fn elect(cluster: &mut KvCluster) -> NodeId {
        cluster.raft.run_until_leader(500).expect("a leader").0
    }

    #[test]
    fn a_single_node_answers_at_once() {
        let mut cluster = KvCluster::new(1, 1);
        let leader = elect(&mut cluster);
        let ticket = cluster.submit(leader, put(1, 1, "k", "v")).unwrap();
        assert_eq!(cluster.poll(&ticket), Poll::Done(None));
        assert_eq!(cluster.store(leader).unwrap().get(b"k"), Some(&b"v"[..]));
    }

    #[test]
    fn followers_point_to_the_leader_and_down_nodes_are_unavailable() {
        let mut cluster = KvCluster::new(3, 4);
        let leader = elect(&mut cluster);
        for _ in 0..10 {
            cluster.tick();
        }
        for follower in cluster.ids().into_iter().filter(|&n| n != leader) {
            assert_eq!(
                cluster.submit(follower, put(1, 1, "k", "v")),
                Err(KvError::NotLeader {
                    leader_hint: Some(leader)
                })
            );
        }
        cluster.crash(leader);
        assert_eq!(
            cluster.submit(leader, put(1, 1, "k", "v")),
            Err(KvError::Unavailable { node: leader })
        );
        assert_eq!(
            cluster.submit(id(9), put(1, 1, "k", "v")),
            Err(KvError::Unavailable { node: id(9) })
        );
    }

    #[test]
    fn a_committed_put_reaches_every_store() {
        let mut cluster = KvCluster::new(3, 2);
        let leader = elect(&mut cluster);
        let ticket = cluster.submit(leader, put(1, 1, "k", "v")).unwrap();
        assert_eq!(cluster.poll(&ticket), Poll::Pending);
        assert_eq!(wait(&mut cluster, &ticket, 50), Poll::Done(None));
        for _ in 0..10 {
            cluster.tick();
        }
        for node in cluster.ids() {
            assert_eq!(cluster.store(node).unwrap().get(b"k"), Some(&b"v"[..]));
        }
    }

    #[test]
    fn an_entry_replaced_by_a_newer_leader_is_lost() {
        let mut cluster = KvCluster::new(3, 7);
        let old = elect(&mut cluster);
        let rest: Vec<NodeId> = cluster.ids().into_iter().filter(|&n| n != old).collect();
        cluster.net_mut().set_partition(&[old], &rest, true);
        let ticket = cluster.submit(old, put(1, 1, "k", "old")).unwrap();
        let mut new = None;
        for _ in 0..300 {
            cluster.tick();
            new = cluster.leader().filter(|&n| n != old);
            if new.is_some() {
                break;
            }
        }
        let new = new.expect("the majority elects a new leader");
        let other = cluster.submit(new, put(2, 1, "k", "new")).unwrap();
        assert_eq!(wait(&mut cluster, &other, 100), Poll::Done(None));
        assert_eq!(cluster.poll(&ticket), Poll::Pending, "stuck, not answered");
        cluster.net_mut().set_partition(&[old], &rest, false);
        assert_eq!(wait(&mut cluster, &ticket, 200), Poll::Lost);
        assert_eq!(cluster.store(old).unwrap().get(b"k"), Some(&b"new"[..]));
    }

    #[test]
    fn a_restarted_node_replays_the_committed_log() {
        let mut cluster = KvCluster::new(3, 3);
        let leader = elect(&mut cluster);
        let ticket = cluster.submit(leader, put(1, 1, "k", "v")).unwrap();
        assert_eq!(wait(&mut cluster, &ticket, 50), Poll::Done(None));
        let follower = cluster.ids().into_iter().find(|&n| n != leader).unwrap();
        cluster.crash(follower);
        cluster.restart(follower);
        assert!(cluster.store(follower).unwrap().is_empty());
        for _ in 0..20 {
            cluster.tick();
        }
        let store = cluster.store(follower).unwrap();
        assert_eq!(store.get(b"k"), Some(&b"v"[..]));
        assert_eq!(
            store.last_applied(),
            cluster.raft().node(follower).unwrap().last_applied()
        );
    }
}
