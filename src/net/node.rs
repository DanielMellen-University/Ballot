//! A Raft node that runs in real time on a [`Transport`].
//!
//! [`NetNode`] is the loop around a [`Raft`] node. It turns the clock into
//! ticks, hands every message that arrives to Raft, and sends what Raft
//! answers. The loop runs on one thread and owns the node, so Raft itself
//! needs no locks.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::time::{Duration, Instant};

use super::clock::TickClock;
use super::transport::{Inbound, Transport};
use super::wire::ClientReply;
use crate::consensus::Role;
use crate::kv::KvStore;
use crate::log::{ClientOp, Command, RequestId};
use crate::raft::{CompactError, ProposeError, Raft, RaftMessage, ReadState};
use crate::sim_network::Message;
use crate::storage::{Storage, StorageError};
use crate::types::{LogIndex, NodeId, Term};

/// How a [`NetNode`] runs.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    /// Real time per Raft tick. Elections wait 10 to 20 ticks and a leader
    /// sends a heartbeat every 3, so 20 ms gives 200 to 400 ms elections.
    pub tick: Duration,
    /// Ticks a client request may wait for its answer before the node tells
    /// the client to retry.
    pub request_ticks: u64,
    /// Fold the log into a snapshot once this many entries were applied
    /// since the last one, or never with `None`. Snapshots keep the log
    /// short and are how a node that fell far behind catches up.
    pub snapshot_every: Option<u64>,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            tick: Duration::from_millis(20),
            request_ticks: 150,
            snapshot_every: Some(1000),
        }
    }
}

/// Something worth telling the person running the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// The node's role, term or known leader changed.
    Role {
        role: Role,
        term: Term,
        leader: Option<NodeId>,
    },
    /// The node folded its log up to this index into a snapshot.
    Snapshot { index: LogIndex },
}

/// A client request the node has taken and not answered yet.
enum Pending {
    /// A put or delete at `index` in the log, appended in `term`.
    Write {
        id: RequestId,
        index: LogIndex,
        term: Term,
        deadline: u64,
        reply: Sender<ClientReply>,
    },
    /// A get waiting for ReadIndex to confirm this node still leads.
    Read {
        read: u64,
        key: Vec<u8>,
        deadline: u64,
        reply: Sender<ClientReply>,
    },
}

/// One node of a cluster, running against real time and real sockets.
///
/// It also holds the key-value state: every committed entry is applied to
/// a [`KvStore`], and clients talk to the node through the transport.
pub struct NetNode<S: Storage> {
    raft: Raft<S>,
    transport: Transport,
    clock: TickClock,
    config: NodeConfig,
    store: KvStore,
    pending: Vec<Pending>,
    ticks: u64,
    next_read: u64,
    events: Vec<Event>,
    seen: Option<(Role, Term, Option<NodeId>)>,
}

impl<S: Storage> NetNode<S> {
    /// Wraps `raft` and the `transport` it talks through. Add every peer
    /// to the transport before running.
    pub fn new(
        raft: Raft<S>,
        transport: Transport,
        config: NodeConfig,
    ) -> Result<Self, StorageError> {
        let store = restored(&raft)?;
        Ok(Self {
            clock: TickClock::new(config.tick, Instant::now()),
            raft,
            transport,
            config,
            store,
            pending: Vec::new(),
            ticks: 0,
            next_read: 1,
            events: Vec::new(),
            seen: None,
        })
    }

    pub fn raft(&self) -> &Raft<S> {
        &self.raft
    }

    pub fn transport(&self) -> &Transport {
        &self.transport
    }

    /// The key-value state this node has applied so far.
    pub fn store(&self) -> &KvStore {
        &self.store
    }

    /// Events since the last call.
    pub fn take_events(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.events)
    }

    /// Does everything that is due at `now` without waiting: ticks, then
    /// every message already received.
    pub fn step(&mut self, now: Instant) -> Result<(), StorageError> {
        for _ in 0..self.clock.due(now) {
            self.ticks += 1;
            let out = self.raft.tick()?;
            self.send_all(out);
        }
        while let Some(inbound) = self.transport.try_recv() {
            self.handle(inbound)?;
        }
        self.settle()?;
        self.note_role();
        Ok(())
    }

    /// Runs until `stop` says to, passing each event to `on_event`.
    pub fn run(
        &mut self,
        stop: &AtomicBool,
        mut on_event: impl FnMut(Event),
    ) -> Result<(), StorageError> {
        while !stop.load(Ordering::SeqCst) {
            let wait = self.clock.until_next(Instant::now());
            if let Some(inbound) = self.transport.recv_timeout(wait) {
                self.handle(inbound)?;
            }
            self.step(Instant::now())?;
            for event in self.take_events() {
                on_event(event);
            }
        }
        Ok(())
    }

    fn handle(&mut self, inbound: Inbound) -> Result<(), StorageError> {
        match inbound {
            Inbound::Raft(message) => {
                let out = self.raft.handle(message)?;
                self.send_all(out);
            }
            Inbound::Request { request, reply } => match request.op {
                ClientOp::Get { key } => self.start_read(key, reply)?,
                op => self.start_write(request.id, op, reply)?,
            },
            Inbound::LocalRead { key, reply } => {
                let _ = reply.send(ClientReply::Done(self.store.get(&key).map(<[u8]>::to_vec)));
            }
        }
        Ok(())
    }

    fn not_leader(&self) -> ClientReply {
        ClientReply::NotLeader {
            leader: self.raft.leader(),
        }
    }

    /// Appends a put or delete to the log. It is answered once it commits.
    fn start_write(
        &mut self,
        id: RequestId,
        op: ClientOp,
        reply: Sender<ClientReply>,
    ) -> Result<(), StorageError> {
        match self.raft.propose(Command::Client { id, op }) {
            Ok(proposal) => {
                self.send_all(proposal.messages);
                self.pending.push(Pending::Write {
                    id,
                    index: proposal.index,
                    term: proposal.term,
                    deadline: self.ticks + self.config.request_ticks,
                    reply,
                });
            }
            Err(ProposeError::NotLeader { .. }) => {
                let _ = reply.send(self.not_leader());
            }
            Err(ProposeError::Membership) => {
                let _ = reply.send(ClientReply::Retry);
            }
            Err(ProposeError::Storage(err)) => return Err(err),
        }
        Ok(())
    }

    /// Starts a ReadIndex read. It is answered once a majority confirms
    /// this node still leads and the store has caught up.
    fn start_read(&mut self, key: Vec<u8>, reply: Sender<ClientReply>) -> Result<(), StorageError> {
        let read = self.next_read;
        match self.raft.read_index(read) {
            Ok(messages) => {
                self.next_read += 1;
                self.send_all(messages);
                self.pending.push(Pending::Read {
                    read,
                    key,
                    deadline: self.ticks + self.config.request_ticks,
                    reply,
                });
            }
            Err(ProposeError::NotLeader { .. }) => {
                let _ = reply.send(self.not_leader());
            }
            Err(ProposeError::Membership) => {
                let _ = reply.send(ClientReply::Retry);
            }
            Err(ProposeError::Storage(err)) => return Err(err),
        }
        Ok(())
    }

    /// Applies what committed and answers the requests that finished.
    fn settle(&mut self) -> Result<(), StorageError> {
        self.apply()?;
        self.snapshot_due()?;
        for pending in std::mem::take(&mut self.pending) {
            let (reply, answer) = self.resolve(&pending);
            match answer {
                Some(answer) => {
                    let _ = reply.send(answer);
                }
                None => self.pending.push(pending),
            }
        }
        Ok(())
    }

    /// Takes a snapshot once enough entries were applied since the last.
    fn snapshot_due(&mut self) -> Result<(), StorageError> {
        let Some(every) = self.config.snapshot_every else {
            return Ok(());
        };
        let applied = self.store.last_applied();
        if applied.get() - self.raft.snapshot_index().get() < every {
            return Ok(());
        }
        let term = self.raft.term_at(applied)?;
        match self.raft.compact(self.store.snapshot(term)) {
            Ok(()) => {
                self.events.push(Event::Snapshot { index: applied });
                Ok(())
            }
            Err(CompactError::Storage(err)) => Err(err),
            // Only a snapshot that is not newer can be refused, and then
            // there is nothing to fold.
            Err(_) => Ok(()),
        }
    }

    /// Brings the store up to the node's commit point.
    fn apply(&mut self) -> Result<(), StorageError> {
        let snapshot_index = self.raft.snapshot_index();
        if self.store.last_applied() < snapshot_index {
            // The leader sent a snapshot that replaced our state.
            self.store = restored(&self.raft)?;
        }
        let applied = self.raft.applied();
        let done = self.store.last_applied().get() - snapshot_index.get();
        let skip = usize::try_from(done).map_or(applied.len(), |n| n.min(applied.len()));
        self.store.catch_up(&applied[skip..]);
        Ok(())
    }

    /// The answer for `pending`, or `None` while it still waits.
    fn resolve<'a>(
        &mut self,
        pending: &'a Pending,
    ) -> (&'a Sender<ClientReply>, Option<ClientReply>) {
        match pending {
            Pending::Write {
                id,
                index,
                term,
                deadline,
                reply,
            } => {
                let answer = if self.store.last_applied() >= *index {
                    let replaced = self
                        .raft
                        .applied_entry(*index)
                        .is_some_and(|entry| entry.term != *term);
                    match self.store.answer(*id) {
                        Some(answer) if !replaced => Some(ClientReply::Done(answer.clone())),
                        _ => Some(ClientReply::Retry),
                    }
                } else if self.raft.role() != Role::Leader {
                    Some(self.not_leader())
                } else if self.ticks >= *deadline {
                    Some(ClientReply::Retry)
                } else {
                    None
                };
                (reply, answer)
            }
            Pending::Read {
                read,
                key,
                deadline,
                reply,
            } => {
                let answer = match self.raft.read_state(*read) {
                    ReadState::Failed => Some(self.not_leader()),
                    ReadState::Ready(index) if self.store.last_applied() >= index => {
                        Some(ClientReply::Done(self.store.get(key).map(<[u8]>::to_vec)))
                    }
                    _ if self.ticks >= *deadline => Some(ClientReply::Retry),
                    _ => None,
                };
                if answer.is_some() {
                    self.raft.finish_read(*read);
                }
                (reply, answer)
            }
        }
    }

    fn send_all(&self, messages: Vec<Message<RaftMessage>>) {
        for message in messages {
            self.transport.send(message);
        }
    }

    fn note_role(&mut self) {
        let now = (self.raft.role(), self.raft.term(), self.raft.leader());
        if self.seen != Some(now) {
            self.seen = Some(now);
            self.events.push(Event::Role {
                role: now.0,
                term: now.1,
                leader: now.2,
            });
        }
    }
}

/// The store a node starts from: its snapshot, or empty without one.
fn restored<S: Storage>(raft: &Raft<S>) -> Result<KvStore, StorageError> {
    match raft.snapshot()? {
        Some(snapshot) => KvStore::restore(&snapshot).map_err(|err| StorageError::Corrupt {
            file: PathBuf::from("snapshot"),
            offset: 0,
            reason: err.to_string(),
        }),
        None => Ok(KvStore::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::Node;
    use crate::kv::KvRequest;
    use crate::log::ClientId;
    use crate::net::frame::{read_frame, write_frame};
    use crate::net::wire::{self, Frame};
    use crate::storage::MemStorage;
    use std::collections::BTreeSet;
    use std::net::{SocketAddr, TcpStream};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::thread::{self, JoinHandle};

    pub(super) fn any_port() -> SocketAddr {
        "127.0.0.1:0".parse().unwrap()
    }

    /// Nodes `1..=size` wired to each other over loopback.
    pub(super) fn cluster(size: u64) -> Vec<NetNode<MemStorage>> {
        cluster_with(size, |_| NodeConfig::default())
    }

    /// Like [`cluster`], with a config per node. The tick is always 10 ms.
    pub(super) fn cluster_with(
        size: u64,
        config: impl Fn(NodeId) -> NodeConfig,
    ) -> Vec<NetNode<MemStorage>> {
        let ids: Vec<NodeId> = (1..=size).map(NodeId::new).collect();
        let mut transports: Vec<Transport> = ids
            .iter()
            .map(|&id| Transport::bind(id, any_port()).unwrap())
            .collect();
        let addrs: Vec<SocketAddr> = transports.iter().map(Transport::local_addr).collect();
        for transport in &mut transports {
            for (&id, &addr) in ids.iter().zip(&addrs) {
                if id != transport.id() {
                    transport.add_peer(id, addr).unwrap();
                }
            }
        }
        let members: BTreeSet<NodeId> = ids.iter().copied().collect();
        transports
            .into_iter()
            .map(|transport| {
                let node = Node::open(transport.id(), MemStorage::default()).unwrap();
                let seed = transport.id().get();
                let raft = Raft::from_members(node, members.clone(), seed).unwrap();
                let config = NodeConfig {
                    tick: Duration::from_millis(10),
                    ..config(transport.id())
                };
                NetNode::new(raft, transport, config).unwrap()
            })
            .collect()
    }

    type Finished = (NetNode<MemStorage>, Result<(), StorageError>);

    /// A node running on its own thread.
    pub(super) struct Running {
        stop: Arc<AtomicBool>,
        thread: Option<JoinHandle<Finished>>,
        pub(super) events: mpsc::Receiver<Event>,
    }

    impl Running {
        pub(super) fn start(mut node: NetNode<MemStorage>) -> Self {
            let stop = Arc::new(AtomicBool::new(false));
            let (tx, events) = mpsc::channel();
            let flag = Arc::clone(&stop);
            let thread = thread::spawn(move || {
                let result = node.run(&flag, |event| {
                    let _ = tx.send(event);
                });
                (node, result)
            });
            Self {
                stop,
                thread: Some(thread),
                events,
            }
        }

        /// Stops the node and gives it back, or `None` if it already stopped.
        pub(super) fn stop(&mut self) -> Option<NetNode<MemStorage>> {
            self.stop.store(true, Ordering::SeqCst);
            let (node, result) = self.thread.take()?.join().unwrap();
            result.unwrap();
            Some(node)
        }
    }

    impl Drop for Running {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn three_nodes_over_tcp_elect_one_leader() {
        let mut running: Vec<Running> = cluster(3).into_iter().map(Running::start).collect();
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut leaders = BTreeSet::new();
        let mut views: Vec<Option<NodeId>> = vec![None; 3];
        while Instant::now() < deadline {
            for (n, node) in running.iter().enumerate() {
                while let Ok(Event::Role { role, leader, .. }) = node.events.try_recv() {
                    views[n] = leader;
                    if role == Role::Leader {
                        leaders.insert(n);
                    }
                }
            }
            if views.iter().all(Option::is_some) {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        for node in &mut running {
            node.stop();
        }
        assert_eq!(leaders.len(), 1, "exactly one node became leader");
        let leader = NodeId::new(*leaders.iter().next().unwrap() as u64 + 1);
        assert!(views.iter().all(|view| *view == Some(leader)), "{views:?}");
    }

    struct Harness {
        addrs: Vec<SocketAddr>,
        waiting: Vec<Option<NetNode<MemStorage>>>,
        running: Vec<Option<Running>>,
    }

    impl Harness {
        fn start(size: u64) -> Self {
            Self::with_nodes(cluster(size), &(0..size as usize).collect::<Vec<_>>())
        }

        /// Wires up `nodes` and runs the ones at the positions in `now`.
        /// The rest wait for [`Harness::launch`].
        fn with_nodes(nodes: Vec<NetNode<MemStorage>>, now: &[usize]) -> Self {
            let addrs = nodes.iter().map(|n| n.transport().local_addr()).collect();
            let count = nodes.len();
            let mut h = Self {
                addrs,
                waiting: nodes.into_iter().map(Some).collect(),
                running: (0..count).map(|_| None).collect(),
            };
            for &node in now {
                h.launch(node);
            }
            h
        }

        fn launch(&mut self, node: usize) {
            let waiting = self.waiting[node].take().expect("not launched yet");
            self.running[node] = Some(Running::start(waiting));
        }

        fn stop(&mut self) {
            for node in self.running.iter_mut().flatten() {
                node.stop();
            }
        }

        /// Sends `frame` on a new connection and reads the reply.
        fn call(&self, node: usize, frame: &Frame) -> std::io::Result<Frame> {
            let mut stream = TcpStream::connect_timeout(&self.addrs[node], Duration::from_secs(2))?;
            stream.set_read_timeout(Some(Duration::from_secs(10)))?;
            write_frame(&mut stream, &wire::encode(frame))?;
            let payload = read_frame(&mut stream)?.ok_or(std::io::ErrorKind::UnexpectedEof)?;
            Ok(wire::decode(&payload).unwrap())
        }

        /// Sends `request` until some node answers it, following leader hints.
        fn submit(&self, request: &KvRequest) -> Option<Vec<u8>> {
            let deadline = Instant::now() + Duration::from_secs(30);
            let mut target = 0;
            while Instant::now() < deadline {
                match self.call(target, &Frame::Request(request.clone())) {
                    Ok(Frame::Reply(ClientReply::Done(answer))) => return answer,
                    Ok(Frame::Reply(ClientReply::NotLeader {
                        leader: Some(leader),
                    })) => target = leader.get() as usize - 1,
                    _ => {
                        target = (target + 1) % self.addrs.len();
                        thread::sleep(Duration::from_millis(20));
                    }
                }
            }
            panic!("no node answered {request:?}");
        }

        /// Polls one node's own state until `key` holds `want`.
        fn wait_for(&self, node: usize, key: &[u8], want: Option<&[u8]>) {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let got = match self.call(node, &Frame::LocalRead(key.to_vec())) {
                    Ok(Frame::Reply(ClientReply::Done(value))) => value,
                    other => panic!("unexpected {other:?}"),
                };
                if got.as_deref() == want {
                    return;
                }
                assert!(Instant::now() < deadline, "node {node} holds {got:?}");
                thread::sleep(Duration::from_millis(20));
            }
        }
    }

    fn request(seq: u64, op: ClientOp) -> KvRequest {
        KvRequest {
            id: RequestId {
                client: ClientId::new(1),
                seq,
            },
            op,
        }
    }

    fn put(seq: u64, key: &str, value: &str) -> KvRequest {
        request(
            seq,
            ClientOp::Put {
                key: key.into(),
                value: value.into(),
            },
        )
    }

    #[test]
    fn a_write_reaches_every_node_and_a_get_reads_it_back() {
        let mut h = Harness::start(3);
        assert_eq!(h.submit(&put(1, "color", "blue")), None);
        for node in 0..3 {
            h.wait_for(node, b"color", Some(b"blue"));
        }
        let get = request(
            2,
            ClientOp::Get {
                key: b"color".to_vec(),
            },
        );
        assert_eq!(h.submit(&get), Some(b"blue".to_vec()));
        let delete = request(
            3,
            ClientOp::Delete {
                key: b"color".to_vec(),
            },
        );
        assert_eq!(h.submit(&delete), Some(b"blue".to_vec()));
        for node in 0..3 {
            h.wait_for(node, b"color", None);
        }
        h.stop();
    }

    #[test]
    fn a_retried_write_is_applied_once() {
        let mut h = Harness::start(3);
        assert_eq!(h.submit(&put(1, "k", "first")), None);
        assert_eq!(h.submit(&put(2, "k", "second")), Some(b"first".to_vec()));
        assert_eq!(
            h.submit(&put(2, "k", "second")),
            Some(b"first".to_vec()),
            "the retry gets the first answer"
        );
        let get = request(3, ClientOp::Get { key: b"k".to_vec() });
        assert_eq!(h.submit(&get), Some(b"second".to_vec()));
        h.stop();
    }

    #[test]
    fn a_follower_names_the_leader_and_a_single_node_leads_itself() {
        let mut h = Harness::start(3);
        h.submit(&put(1, "k", "v"));
        for node in 0..3 {
            h.wait_for(node, b"k", Some(b"v"));
        }
        let hints: Vec<Option<NodeId>> = (0..3)
            .map(
                |node| match h.call(node, &Frame::Request(put(2, "k", "v"))).unwrap() {
                    Frame::Reply(ClientReply::NotLeader { leader }) => leader,
                    Frame::Reply(ClientReply::Done(_)) => None,
                    other => panic!("unexpected {other:?}"),
                },
            )
            .collect();
        let leader = hints.iter().flatten().next().copied().expect("a hint");
        assert!(
            hints
                .iter()
                .all(|hint| hint.is_none() || *hint == Some(leader))
        );
        h.stop();

        let mut single = Harness::start(1);
        assert_eq!(single.submit(&put(1, "solo", "yes")), None);
        single.wait_for(0, b"solo", Some(b"yes"));
        single.stop();
    }

    fn snapshot_every(entries: Option<u64>) -> NodeConfig {
        NodeConfig {
            snapshot_every: entries,
            ..NodeConfig::default()
        }
    }

    #[test]
    fn a_node_snapshots_after_enough_entries() {
        let nodes = cluster_with(1, |_| snapshot_every(Some(5)));
        let mut h = Harness::with_nodes(nodes, &[0]);
        for seq in 1..=12 {
            h.submit(&put(seq, "k", &seq.to_string()));
        }
        let mut node = h.running[0].as_mut().unwrap().stop().unwrap();
        let snapshots =
            std::iter::from_fn(|| h.running[0].as_ref().unwrap().events.try_recv().ok())
                .filter(|event| matches!(event, Event::Snapshot { .. }))
                .count();
        assert!(snapshots >= 1);
        assert!(node.raft().snapshot_index() > LogIndex::ZERO);
        assert_eq!(node.store().get(b"k"), Some(&b"12"[..]));
        node.take_events();
    }

    #[test]
    fn a_node_that_missed_the_log_catches_up_from_a_snapshot() {
        let nodes = cluster_with(3, |id| snapshot_every((id.get() != 3).then_some(5)));
        let mut h = Harness::with_nodes(nodes, &[0, 1]);
        for seq in 1..=30 {
            h.submit(&put(seq, &format!("key{seq}"), "v"));
        }
        h.launch(2);
        h.wait_for(2, b"key30", Some(b"v"));
        h.wait_for(2, b"key1", Some(b"v"));
        let late = h.running[2].as_mut().unwrap().stop().unwrap();
        h.stop();
        // It never snapshots on its own, so this one came from the leader.
        assert!(late.raft().snapshot_index() > LogIndex::ZERO);
        assert_eq!(late.store().get(b"key30"), Some(&b"v"[..]));
    }
}
