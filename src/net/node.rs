//! A Raft node that runs in real time on a [`Transport`].
//!
//! [`NetNode`] is the loop around a [`Raft`] node. It turns the clock into
//! ticks, hands every message that arrives to Raft, and sends what Raft
//! answers. The loop runs on one thread and owns the node, so Raft itself
//! needs no locks.

use std::time::{Duration, Instant};

use super::clock::TickClock;
use super::transport::{Inbound, Transport};
use crate::consensus::Role;
use crate::raft::Raft;
use crate::sim_network::Message;
use crate::storage::{Storage, StorageError};
use crate::types::{NodeId, Term};

/// How a [`NetNode`] runs.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    /// Real time per Raft tick. Elections wait 10 to 20 ticks and a leader
    /// sends a heartbeat every 3, so 20 ms gives 200 to 400 ms elections.
    pub tick: Duration,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            tick: Duration::from_millis(20),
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
}

/// One node of a cluster, running against real time and real sockets.
pub struct NetNode<S: Storage> {
    raft: Raft<S>,
    transport: Transport,
    clock: TickClock,
    events: Vec<Event>,
    seen: Option<(Role, Term, Option<NodeId>)>,
}

impl<S: Storage> NetNode<S> {
    /// Wraps `raft` and the `transport` it talks through. Add every peer
    /// to the transport before running.
    pub fn new(raft: Raft<S>, transport: Transport, config: NodeConfig) -> Self {
        Self {
            raft,
            transport,
            clock: TickClock::new(config.tick, Instant::now()),
            events: Vec::new(),
            seen: None,
        }
    }

    pub fn raft(&self) -> &Raft<S> {
        &self.raft
    }

    pub fn transport(&self) -> &Transport {
        &self.transport
    }

    /// Events since the last call.
    pub fn take_events(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.events)
    }

    /// Does everything that is due at `now` without waiting: ticks, then
    /// every message already received.
    pub fn step(&mut self, now: Instant) -> Result<(), StorageError> {
        for _ in 0..self.clock.due(now) {
            let out = self.raft.tick()?;
            self.send_all(out);
        }
        while let Some(inbound) = self.transport.try_recv() {
            self.handle(inbound)?;
        }
        self.note_role();
        Ok(())
    }

    /// Runs until `stop` says to, passing each event to `on_event`.
    pub fn run(
        &mut self,
        stop: &std::sync::atomic::AtomicBool,
        mut on_event: impl FnMut(Event),
    ) -> Result<(), StorageError> {
        use std::sync::atomic::Ordering;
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
            // Dropping the reply tells the client to retry.
            Inbound::Request { .. } | Inbound::LocalRead { .. } => {}
        }
        Ok(())
    }

    fn send_all(&self, messages: Vec<Message<crate::raft::RaftMessage>>) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::Node;
    use crate::storage::MemStorage;
    use std::collections::BTreeSet;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::thread::{self, JoinHandle};

    pub(super) fn any_port() -> SocketAddr {
        "127.0.0.1:0".parse().unwrap()
    }

    /// Nodes `1..=size` wired to each other over loopback.
    pub(super) fn cluster(size: u64) -> Vec<NetNode<MemStorage>> {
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
                NetNode::new(
                    raft,
                    transport,
                    NodeConfig {
                        tick: Duration::from_millis(10),
                    },
                )
            })
            .collect()
    }

    /// A node running on its own thread.
    pub(super) struct Running {
        stop: Arc<AtomicBool>,
        thread: Option<JoinHandle<Result<(), StorageError>>>,
        pub(super) events: mpsc::Receiver<Event>,
    }

    impl Running {
        pub(super) fn start(mut node: NetNode<MemStorage>) -> Self {
            let stop = Arc::new(AtomicBool::new(false));
            let (tx, events) = mpsc::channel();
            let flag = Arc::clone(&stop);
            let thread = thread::spawn(move || {
                node.run(&flag, |event| {
                    let _ = tx.send(event);
                })
            });
            Self {
                stop,
                thread: Some(thread),
                events,
            }
        }

        pub(super) fn stop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            if let Some(thread) = self.thread.take() {
                thread.join().unwrap().unwrap();
            }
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
}
