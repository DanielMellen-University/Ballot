//! A KV store per Raft node, on the simulated network.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;

use super::{Answer, KvStore};
use crate::log::{ClientOp, Command, RequestId};
use crate::raft::{
    CompactError, ProposeError, Raft, RaftCluster, RaftMessage, ReadCheck, ReadState,
};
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
    /// The node could not save a snapshot.
    Compact(CompactError),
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
            Self::Compact(err) => write!(f, "snapshot failed: {err}"),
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
            ProposeError::Membership => unreachable!("the store only proposes client requests"),
        }
    }
}

/// A request one node took, to check on with [KvCluster::poll].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ticket {
    pub node: NodeId,
    /// The node's term when it took the request.
    pub term: Term,
    pub id: RequestId,
    pub wait: Wait,
}

/// What a ticket waits on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wait {
    /// A put or delete at this index in the node's log.
    Entry(LogIndex),
    /// A get served by ReadIndex, under this read id.
    Read(u64),
}

/// A get waiting on its leader's ReadIndex.
#[derive(Debug, Clone)]
struct PendingGet {
    node: NodeId,
    id: RequestId,
    key: Vec<u8>,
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
/// The store is saved only in snapshots. A node that starts or restarts
/// loads its latest snapshot, or starts empty without one, and replays the
/// committed entries after it once it learns the commit index from a
/// leader. A follower that installs a snapshot from the leader swaps its
/// store for the one in the snapshot.
///
/// Puts and deletes go through the log. Gets do not: the leader serves them
/// with [Raft::read_index] and answers from its store once the read is
/// confirmed and the store has applied up to the read index.
pub struct KvCluster<S: Storage = MemStorage> {
    raft: RaftCluster<S>,
    stores: BTreeMap<NodeId, KvStore>,
    snapshot_threshold: Option<u64>,
    next_read: u64,
    /// Gets waiting on a leader, by read id.
    reads: BTreeMap<u64, PendingGet>,
    /// Gets that answered or failed, kept until their client sends its
    /// next request.
    finished: BTreeMap<u64, (RequestId, Poll)>,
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
    /// A store on every node of `raft`, loaded from the node's snapshot
    /// when it has one.
    pub fn from_raft(raft: RaftCluster<S>) -> Self {
        let stores = raft.nodes().iter().map(|n| (n.id(), restored(n))).collect();
        Self {
            raft,
            stores,
            snapshot_threshold: None,
            next_read: 1,
            reads: BTreeMap::new(),
            finished: BTreeMap::new(),
        }
    }

    /// Snapshot a node once it has applied `entries` entries past its last
    /// snapshot, or never with `None`. Checked at the start of each tick,
    /// so what a node applied on one tick can still be read from
    /// [`Raft::applied`] until the next tick starts.
    ///
    /// # Panics
    ///
    /// If `entries` is zero.
    pub fn set_snapshot_threshold(&mut self, entries: Option<u64>) {
        assert_ne!(entries, Some(0), "a snapshot needs at least one entry");
        self.snapshot_threshold = entries;
    }

    /// Snapshot everything `id` has applied and trim its log up to there.
    /// Returns the snapshot's last index, or `None` when nothing was
    /// applied since the last snapshot.
    pub fn take_snapshot(&mut self, id: NodeId) -> Result<Option<LogIndex>, KvError> {
        let (Some(node), Some(store)) = (self.raft.node(id), self.stores.get(&id)) else {
            return Err(KvError::Unavailable { node: id });
        };
        if self.raft.is_down(id) {
            return Err(KvError::Unavailable { node: id });
        }
        let index = store.last_applied();
        if index <= node.snapshot_index() {
            return Ok(None);
        }
        let term = node.term_at(index).map_err(KvError::Storage)?;
        let snapshot = store.snapshot(term);
        self.raft
            .node_mut(id)
            .expect("node exists")
            .compact(snapshot)
            .map_err(KvError::Compact)?;
        Ok(Some(index))
    }

    fn snapshot_due(&mut self) {
        let Some(threshold) = self.snapshot_threshold else {
            return;
        };
        for id in self.ids() {
            if self.raft.is_down(id) {
                continue;
            }
            let base = self.raft.node(id).expect("node exists").snapshot_index();
            let since = self.stores[&id]
                .last_applied()
                .get()
                .saturating_sub(base.get());
            if since >= threshold {
                self.take_snapshot(id).expect("save snapshot");
            }
        }
    }

    /// Choose how leaders confirm gets. Only [ReadCheck::Quorum] is safe.
    pub fn set_read_check(&mut self, check: ReadCheck) {
        self.raft.set_read_check(check);
    }

    /// Gets still waiting on a leader.
    pub fn pending_reads(&self) -> usize {
        self.reads.len()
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

    /// Bring a crashed node back. Raft keeps its snapshot and log but
    /// forgets what it applied past the snapshot, so the store is loaded
    /// from the snapshot and replays the committed entries after it.
    pub fn restart(&mut self, id: NodeId) {
        if !self.raft.is_down(id) {
            return;
        }
        self.raft.restart(id);
        let Some(node) = self.raft.node(id) else {
            return;
        };
        let store = restored(node);
        self.stores.insert(id, store);
    }

    pub fn tick(&mut self) {
        self.snapshot_due();
        self.raft.tick();
        self.apply_committed();
        self.resolve_reads();
    }

    /// Hand a request to one node. A leader appends a put or delete to its
    /// log, or starts a ReadIndex read for a get, and returns a ticket to
    /// check on; any other node says who leads.
    pub fn submit(&mut self, to: NodeId, request: KvRequest) -> Result<Ticket, KvError> {
        if self.raft.is_down(to) || !self.stores.contains_key(&to) {
            return Err(KvError::Unavailable { node: to });
        }
        // A client sends one request at a time, so anything left from its
        // earlier gets is no longer wanted.
        self.forget_reads(request.id);
        let op = match request.op {
            ClientOp::Get { key } => return self.submit_get(to, request.id, key),
            op => op,
        };
        let command = Command::Client { id: request.id, op };
        let index = self.raft.propose_to(to, command)?;
        let term = self.raft.node(to).expect("node exists").term();
        // A single node commits on its own, so apply right away.
        self.apply_committed();
        Ok(Ticket {
            node: to,
            term,
            id: request.id,
            wait: Wait::Entry(index),
        })
    }

    fn submit_get(&mut self, to: NodeId, id: RequestId, key: Vec<u8>) -> Result<Ticket, KvError> {
        let read = self.next_read;
        self.raft.read_index_on(to, read)?;
        self.next_read += 1;
        let term = self.raft.node(to).expect("node exists").term();
        self.reads.insert(read, PendingGet { node: to, id, key });
        // A single node confirms on its own, so answer right away.
        self.resolve_reads();
        Ok(Ticket {
            node: to,
            term,
            id,
            wait: Wait::Read(read),
        })
    }

    /// Drop every get from the client behind `id` other than `id` itself.
    fn forget_reads(&mut self, id: RequestId) {
        let other = |got: &RequestId| got.client == id.client && *got != id;
        self.finished.retain(|_, (got, _)| !other(got));
        let stale: Vec<u64> = self
            .reads
            .iter()
            .filter(|(_, get)| other(&get.id))
            .map(|(&read, _)| read)
            .collect();
        for read in stale {
            let get = self.reads.remove(&read).expect("listed above");
            if let Some(node) = self.raft.node_mut(get.node) {
                node.finish_read(read);
            }
        }
    }

    /// Answer every get whose leader confirmed it and whose store caught
    /// up to its read index, and fail those whose leader lost its place.
    fn resolve_reads(&mut self) {
        let mut done = Vec::new();
        for (&read, get) in &self.reads {
            let poll = match self.raft.node(get.node) {
                Some(node) if !self.raft.is_down(get.node) => match node.read_state(read) {
                    ReadState::Pending => continue,
                    ReadState::Failed => Poll::Lost,
                    ReadState::Ready(index) => {
                        let store = &self.stores[&get.node];
                        if store.last_applied() < index {
                            continue;
                        }
                        Poll::Done(store.get(&get.key).map(<[u8]>::to_vec))
                    }
                },
                _ => Poll::Lost,
            };
            done.push((read, poll));
        }
        for (read, poll) in done {
            let get = self.reads.remove(&read).expect("listed above");
            if let Some(node) = self.raft.node_mut(get.node) {
                node.finish_read(read);
            }
            self.finished.insert(read, (get.id, poll));
        }
    }

    /// Check whether the request behind `ticket` has finished on its node.
    pub fn poll(&self, ticket: &Ticket) -> Poll {
        let index = match ticket.wait {
            Wait::Entry(index) => index,
            Wait::Read(read) => return self.poll_read(ticket.node, read),
        };
        let (Some(node), Some(store)) = (self.raft.node(ticket.node), self.store(ticket.node))
        else {
            return Poll::Lost;
        };
        if self.raft.is_down(ticket.node) {
            return Poll::Lost;
        }
        if store.last_applied() < index {
            return Poll::Pending;
        }
        if let Some(applied) = node.applied_entry(index)
            && applied.term != ticket.term
        {
            // Same index, different term: a newer leader replaced it.
            return Poll::Lost;
        }
        // The client waits for this answer before it sends anything newer,
        // so the session still holds it if the request was applied. That
        // also covers an entry a snapshot has folded away, whose term is
        // gone: a session without this answer means it was replaced.
        match store.answer(ticket.id) {
            Some(answer) => Poll::Done(answer.clone()),
            None => Poll::Lost,
        }
    }

    fn poll_read(&self, node: NodeId, read: u64) -> Poll {
        if let Some((_, poll)) = self.finished.get(&read) {
            return poll.clone();
        }
        if self.reads.contains_key(&read) && !self.raft.is_down(node) {
            return Poll::Pending;
        }
        Poll::Lost
    }

    fn apply_committed(&mut self) {
        for node in self.raft.nodes() {
            if self.raft.is_down(node.id()) {
                continue;
            }
            let store = self.stores.get_mut(&node.id()).expect("store per node");
            if store.last_applied() < node.snapshot_index() {
                // The node installed a snapshot from the leader.
                *store = restored(node);
            }
            store.catch_up(node.applied());
        }
    }
}

/// The store a node starts from: its snapshot, or empty without one.
fn restored<S: Storage>(node: &Raft<S>) -> KvStore {
    match node.snapshot().expect("read snapshot") {
        Some(snapshot) => KvStore::restore(&snapshot).expect("snapshot holds a KV store"),
        None => KvStore::new(),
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

    /// Commit `n` puts from client 1, numbered from `first`.
    fn puts(cluster: &mut KvCluster, leader: NodeId, first: u64, n: u64) -> Vec<Ticket> {
        (first..first + n)
            .map(|seq| {
                let request = put(1, seq, &format!("k{}", seq % 3), &seq.to_string());
                let ticket = cluster.submit(leader, request).unwrap();
                assert!(matches!(wait(cluster, &ticket, 50), Poll::Done(_)));
                ticket
            })
            .collect()
    }

    #[test]
    fn a_snapshot_trims_the_log_and_the_store_keeps_serving() {
        let mut cluster = KvCluster::new(3, 5);
        let leader = elect(&mut cluster);
        let tickets = puts(&mut cluster, leader, 1, 6);
        let before = cluster.store(leader).unwrap().clone();
        let index = cluster.take_snapshot(leader).unwrap().expect("new entries");
        assert_eq!(index, before.last_applied());
        assert_eq!(cluster.take_snapshot(leader), Ok(None), "nothing new");
        let node = cluster.raft().node(leader).unwrap();
        assert_eq!(node.snapshot_index(), index);
        assert!(node.log().unwrap().is_empty());
        assert_eq!(cluster.store(leader).unwrap(), &before);

        // A folded ticket still answers from the session, and a retry of
        // the latest request is applied once with its first answer.
        assert_eq!(cluster.poll(&tickets[5]), Poll::Done(Some(b"3".to_vec())));
        let retry = cluster.submit(leader, put(1, 6, "k0", "again")).unwrap();
        assert_eq!(
            wait(&mut cluster, &retry, 50),
            Poll::Done(Some(b"3".to_vec()))
        );
        assert_eq!(cluster.store(leader).unwrap().get(b"k0"), Some(&b"6"[..]));
        puts(&mut cluster, leader, 7, 2);
        assert_eq!(cluster.store(leader).unwrap().get(b"k1"), Some(&b"7"[..]));
    }

    #[test]
    fn a_threshold_keeps_every_log_short() {
        let mut cluster = KvCluster::new(3, 6);
        cluster.set_snapshot_threshold(Some(4));
        let leader = elect(&mut cluster);
        puts(&mut cluster, leader, 1, 30);
        for _ in 0..10 {
            cluster.tick();
        }
        for node in cluster.raft().nodes() {
            assert!(node.snapshot_index() > LogIndex::new(20), "{}", node.id());
            assert!(node.log().unwrap().len() < 8, "{} trims its log", node.id());
            let store = cluster.store(node.id()).unwrap();
            assert_eq!(store.get(b"k0"), Some(&b"30"[..]));
            assert_eq!(store.last_seq(crate::log::ClientId::new(1)), 30);
        }
    }

    #[test]
    #[should_panic(expected = "at least one entry")]
    fn a_zero_threshold_panics() {
        KvCluster::new(1, 1).set_snapshot_threshold(Some(0));
    }

    #[test]
    fn a_restarted_node_loads_its_snapshot_before_any_tick() {
        let mut cluster = KvCluster::new(3, 8);
        let leader = elect(&mut cluster);
        puts(&mut cluster, leader, 1, 5);
        for _ in 0..10 {
            cluster.tick();
        }
        let follower = cluster.ids().into_iter().find(|&n| n != leader).unwrap();
        let index = cluster.take_snapshot(follower).unwrap().unwrap();
        let before = cluster.store(follower).unwrap().clone();
        assert_eq!(before.last_applied(), index);
        cluster.crash(follower);
        assert_eq!(
            cluster.take_snapshot(follower),
            Err(KvError::Unavailable { node: follower })
        );
        cluster.restart(follower);
        assert_eq!(cluster.store(follower).unwrap(), &before);
        puts(&mut cluster, leader, 6, 1);
        for _ in 0..10 {
            cluster.tick();
        }
        let store = cluster.store(follower).unwrap();
        assert_eq!(store.get(b"k0"), Some(&b"6"[..]));
        assert_eq!(
            store.last_applied(),
            cluster.store(leader).unwrap().last_applied()
        );
    }
}
