//! Leader election: randomized timeouts and RequestVote.
//!
//! Each node waits a randomized election timeout; on expiry it campaigns
//! in a new term and asks peers for votes. A peer grants its vote only if
//! it has not voted for someone else in that term and the candidate's log
//! is at least as up to date as its own. A candidate with votes from a
//! majority becomes leader. Split votes resolve because every campaign
//! and every granted vote re-rolls the timeout, so nodes stop expiring
//! in lockstep.

use crate::types::{LogIndex, NodeId, Term};

/// RequestVote RPC arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestVote {
    pub term: Term,
    pub candidate: NodeId,
    pub last_log_index: LogIndex,
    pub last_log_term: Term,
}

/// RequestVote RPC reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestVoteReply {
    pub term: Term,
    pub granted: bool,
}

/// Election wire messages carried by the simulated network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElectionMessage {
    RequestVote(RequestVote),
    Reply(RequestVoteReply),
}

/// Whether a candidate log ending at (`cand_term`, `cand_index`) is at
/// least as up to date as a voter log ending at (`my_term`, `my_index`).
/// Raft compares last log term first, then length.
pub fn log_up_to_date(
    cand_term: Term,
    cand_index: LogIndex,
    my_term: Term,
    my_index: LogIndex,
) -> bool {
    cand_term > my_term || (cand_term == my_term && cand_index >= my_index)
}

/// Votes needed to win in a cluster of `cluster_size` nodes.
pub fn majority(cluster_size: usize) -> usize {
    cluster_size / 2 + 1
}

use std::collections::BTreeSet;

use crate::consensus::{Node, Role, TermObservation};
use crate::sim_network::{Message, SimNetwork};
use crate::storage::{MemStorage, Storage};

/// Election timeout bounds in ticks. The randomized span is what breaks
/// split votes: nodes re-roll on every campaign and every granted vote.
pub const TIMEOUT_MIN: u64 = 10;
pub const TIMEOUT_MAX: u64 = 20;

/// One node's election state machine, wrapping the consensus [`Node`].
pub struct Elector<S: Storage> {
    node: Node<S>,
    peers: Vec<NodeId>,
    rng: u64,
    elapsed: u64,
    timeout: u64,
    votes: BTreeSet<NodeId>,
    leader: Option<NodeId>,
}

impl<S: Storage> Elector<S> {
    pub fn new(node: Node<S>, peers: Vec<NodeId>, seed: u64) -> Self {
        let rng = seed ^ node.id().get().wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut elector = Self {
            node,
            peers,
            rng,
            elapsed: 0,
            timeout: TIMEOUT_MIN,
            votes: BTreeSet::new(),
            leader: None,
        };
        elector.reroll_timeout();
        elector
    }

    pub fn id(&self) -> NodeId {
        self.node.id()
    }

    pub fn role(&self) -> Role {
        self.node.role()
    }

    pub fn term(&self) -> Term {
        self.node.term()
    }

    /// Leader this node knows for its current term, if any.
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    fn random(&mut self) -> u64 {
        // SplitMix64, same family as the simulated network.
        self.rng = self.rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn reroll_timeout(&mut self) {
        self.timeout = TIMEOUT_MIN + self.random() % (TIMEOUT_MAX - TIMEOUT_MIN);
        self.elapsed = 0;
    }

    /// Force the next timeout to fire after `ticks`, for split-vote tests.
    pub fn set_timeout(&mut self, ticks: u64) {
        self.timeout = ticks;
        self.elapsed = 0;
    }

    fn cluster_size(&self) -> usize {
        self.peers.len() + 1
    }

    /// Advance one tick. Followers and candidates campaign when their
    /// randomized timeout expires; leaders do not time out.
    pub fn tick(&mut self) -> Vec<Message<ElectionMessage>> {
        if self.role() == Role::Leader {
            return Vec::new();
        }
        self.elapsed += 1;
        if self.elapsed < self.timeout {
            return Vec::new();
        }
        self.campaign()
    }

    fn campaign(&mut self) -> Vec<Message<ElectionMessage>> {
        let Ok(term) = self.node.start_campaign() else {
            self.reroll_timeout();
            return Vec::new();
        };
        self.leader = None;
        self.votes = BTreeSet::from([self.id()]);
        self.reroll_timeout();
        if self.votes.len() >= majority(self.cluster_size()) {
            self.become_leader(term);
            return Vec::new();
        }
        let (last_log_index, last_log_term) = self.node.last_log().unwrap_or_default();
        self.peers
            .iter()
            .map(|&to| Message {
                from: self.id(),
                to,
                payload: ElectionMessage::RequestVote(RequestVote {
                    term,
                    candidate: self.id(),
                    last_log_index,
                    last_log_term,
                }),
            })
            .collect()
    }

    fn become_leader(&mut self, term: Term) {
        if self.node.confirm_campaign(term) {
            self.leader = Some(self.id());
        }
    }

    /// Handle one incoming election message, returning any replies.
    pub fn handle(&mut self, message: Message<ElectionMessage>) -> Vec<Message<ElectionMessage>> {
        match message.payload {
            ElectionMessage::RequestVote(request) => {
                let reply = self.handle_request_vote(request);
                vec![Message {
                    from: self.id(),
                    to: message.from,
                    payload: ElectionMessage::Reply(reply),
                }]
            }
            ElectionMessage::Reply(reply) => {
                self.handle_reply(message.from, reply);
                Vec::new()
            }
        }
    }

    fn handle_request_vote(&mut self, request: RequestVote) -> RequestVoteReply {
        let reject = |term| RequestVoteReply {
            term,
            granted: false,
        };
        if request.term < self.term() {
            return reject(self.term());
        }
        match self.node.observe_term(request.term) {
            Ok(TermObservation::Advanced) => self.leader = None,
            Ok(_) => {}
            Err(_) => return reject(self.term()),
        }
        let already_voted =
            matches!(self.node.voted_for(), Some(other) if other != request.candidate);
        let (my_index, my_term) = self.node.last_log().unwrap_or_default();
        let fresh = log_up_to_date(
            request.last_log_term,
            request.last_log_index,
            my_term,
            my_index,
        );
        if already_voted || !fresh || self.role() == Role::Leader {
            return reject(self.term());
        }
        if self.node.grant_vote(request.candidate).is_err() {
            return reject(self.term());
        }
        // Granting a vote resets the election timer, so a live candidate
        // is not immediately challenged by its own voters.
        self.reroll_timeout();
        RequestVoteReply {
            term: self.term(),
            granted: true,
        }
    }

    fn handle_reply(&mut self, from: NodeId, reply: RequestVoteReply) {
        if reply.term > self.term() {
            if self.node.observe_term(reply.term).is_ok() {
                self.leader = None;
                self.votes.clear();
            }
            return;
        }
        if self.role() != Role::Candidate || reply.term != self.term() || !reply.granted {
            return;
        }
        self.votes.insert(from);
        if self.votes.len() >= majority(self.cluster_size()) {
            let term = self.term();
            self.become_leader(term);
        }
    }
}

/// A whole cluster of electors wired through the simulated network.
/// One [`Cluster::tick`] ticks every node, then delivers every ready
/// message (and replies to it) before simulated time advances.
pub struct Cluster {
    electors: Vec<Elector<MemStorage>>,
    net: SimNetwork<ElectionMessage>,
}

impl Cluster {
    /// Nodes `1..=size`, each seeded from `seed` and its own id.
    pub fn new(size: usize, seed: u64) -> Self {
        let ids: Vec<NodeId> = (1..=size as u64).map(NodeId::new).collect();
        let electors = ids
            .iter()
            .map(|&id| {
                let peers = ids.iter().copied().filter(|&p| p != id).collect();
                let node = Node::open(id, MemStorage::default()).expect("fresh storage");
                Elector::new(node, peers, seed)
            })
            .collect();
        Self {
            electors,
            net: SimNetwork::new(seed),
        }
    }

    pub fn electors(&self) -> &[Elector<MemStorage>] {
        &self.electors
    }

    pub fn elector_mut(&mut self, id: NodeId) -> Option<&mut Elector<MemStorage>> {
        self.electors.iter_mut().find(|e| e.id() == id)
    }

    /// Configure drops, delay, reorder or partitions on the network.
    pub fn net_mut(&mut self) -> &mut SimNetwork<ElectionMessage> {
        &mut self.net
    }

    /// Every node currently believing it leads, with its term.
    pub fn leaders(&self) -> Vec<(NodeId, Term)> {
        self.electors
            .iter()
            .filter(|e| e.role() == Role::Leader)
            .map(|e| (e.id(), e.term()))
            .collect()
    }

    pub fn tick(&mut self) {
        let mut outgoing = Vec::new();
        for elector in &mut self.electors {
            outgoing.extend(elector.tick());
        }
        for message in outgoing {
            self.net.send(message.from, message.to, message.payload);
        }
        while let Some(message) = self.net.pop_ready() {
            if let Some(elector) = self.elector_mut(message.to) {
                for reply in elector.handle(message) {
                    self.net.send(reply.from, reply.to, reply.payload);
                }
            }
        }
        self.net.advance(1);
    }

    /// Tick until some node leads or `max_ticks` pass. Returns the
    /// leader and term, if one emerged.
    pub fn run_until_leader(&mut self, max_ticks: u64) -> Option<(NodeId, Term)> {
        for _ in 0..max_ticks {
            if let Some(&leader) = self.leaders().first() {
                return Some(leader);
            }
            self.tick();
        }
        self.leaders().first().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_freshness_compares_term_before_length() {
        let t = Term::new;
        let i = LogIndex::new;
        assert!(log_up_to_date(t(3), i(1), t(2), i(9)));
        assert!(!log_up_to_date(t(2), i(9), t(3), i(1)));
        assert!(log_up_to_date(t(3), i(5), t(3), i(5)));
        assert!(!log_up_to_date(t(3), i(4), t(3), i(5)));
        assert!(log_up_to_date(t(0), i(0), t(0), i(0)));
    }

    #[test]
    fn majority_is_half_plus_one() {
        assert_eq!(majority(1), 1);
        assert_eq!(majority(3), 2);
        assert_eq!(majority(5), 3);
        assert_eq!(majority(4), 3);
    }
}
