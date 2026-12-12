//! Raft log replication.
//!
//! [`Raft`] is one node that runs both halves of Raft: elections with
//! RequestVote, and log replication with AppendEntries. A leader appends
//! client commands to its log, sends them to every follower, and commits an
//! entry once a majority stores it. Followers accept entries only when the
//! entry just before them matches their own log, and drop any conflicting
//! suffix the leader overwrites. Committed entries are applied in log order.
//!
//! The leader sends AppendEntries every [`HEARTBEAT_INTERVAL`] ticks, even
//! with nothing new, so followers keep resetting their election timers and a
//! healthy leader is never challenged.
//!
//! [`RaftCluster`] wires nodes through the simulated network, with crash
//! and restart, for tests.

use std::collections::BTreeSet;
use std::fmt;

use crate::consensus::{CampaignError, Node, Role, TermObservation};
use crate::election::{
    RequestVote, RequestVoteReply, TIMEOUT_MAX, TIMEOUT_MIN, log_up_to_date, majority,
};
use crate::log::{Command, Entry};
use crate::sim_network::Message;
use crate::storage::{Storage, StorageError};
use crate::types::{LogIndex, NodeId, Term};

/// AppendEntries RPC arguments. With no entries it is a heartbeat.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntries {
    pub term: Term,
    pub leader_id: NodeId,
    /// Index of the entry just before `entries`.
    pub prev_log_index: LogIndex,
    /// Term of the entry at `prev_log_index`.
    pub prev_log_term: Term,
    pub entries: Vec<Entry>,
    /// The leader's commit index.
    pub leader_commit: LogIndex,
}

/// AppendEntries RPC reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendEntriesReply {
    pub term: Term,
    pub success: bool,
    /// On success, the last index where the follower now matches the leader.
    pub match_index: LogIndex,
    /// On failure, the index the leader should try sending from next.
    pub conflict_index: LogIndex,
}

/// Every message a Raft node sends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftMessage {
    RequestVote(RequestVote),
    RequestVoteReply(RequestVoteReply),
    AppendEntries(AppendEntries),
    AppendEntriesReply(AppendEntriesReply),
}

/// Why a proposal was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProposeError {
    /// Only the leader takes writes. Carries the leader this node knows, if any.
    NotLeader {
        leader: Option<NodeId>,
    },
    Storage(StorageError),
}

impl fmt::Display for ProposeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLeader { leader: Some(id) } => write!(f, "not the leader, try {id}"),
            Self::NotLeader { leader: None } => f.write_str("not the leader, leader unknown"),
            Self::Storage(err) => write!(f, "could not append: {err}"),
        }
    }
}

impl std::error::Error for ProposeError {}

impl From<StorageError> for ProposeError {
    fn from(err: StorageError) -> Self {
        Self::Storage(err)
    }
}

type Outbox = Vec<Message<RaftMessage>>;

/// One Raft node: elections, replication and the commit index.
pub struct Raft<S: Storage> {
    node: Node<S>,
    peers: Vec<NodeId>,
    rng: u64,
    elapsed: u64,
    timeout: u64,
    votes: BTreeSet<NodeId>,
    leader: Option<NodeId>,
    commit_index: LogIndex,
    /// Committed entries applied so far, in log order.
    applied: Vec<Entry>,
}

impl<S: Storage> Raft<S> {
    /// Wrap a node that loaded its term, vote and log from storage. The
    /// commit index starts at zero and is relearned from the leader.
    pub fn new(node: Node<S>, peers: Vec<NodeId>, seed: u64) -> Self {
        let rng = seed ^ node.id().get().wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut raft = Self {
            node,
            peers,
            rng,
            elapsed: 0,
            timeout: TIMEOUT_MIN,
            votes: BTreeSet::new(),
            leader: None,
            commit_index: LogIndex::ZERO,
            applied: Vec::new(),
        };
        raft.reroll_timeout();
        raft
    }

    pub fn id(&self) -> NodeId {
        self.node.id()
    }

    pub fn peers(&self) -> &[NodeId] {
        &self.peers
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

    /// Highest log index known to be committed.
    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    /// Entries applied so far, in log order. Always the committed prefix.
    pub fn applied(&self) -> &[Entry] {
        &self.applied
    }

    /// Index of the last applied entry.
    pub fn last_applied(&self) -> LogIndex {
        LogIndex::new(self.applied.len() as u64)
    }

    /// Every entry in the log, in order.
    pub fn log(&self) -> Result<Vec<Entry>, StorageError> {
        let store = self.node.storage();
        store.entries(store.first_index()?, store.last_index()?.next())
    }

    /// Give back the storage backend, for example to restart the node.
    pub fn into_storage(self) -> S {
        self.node.into_storage()
    }

    /// Force the next election timeout to fire after `ticks`.
    pub fn set_timeout(&mut self, ticks: u64) {
        self.timeout = ticks;
        self.elapsed = 0;
    }

    fn random(&mut self) -> u64 {
        // SplitMix64, same as the election module.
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

    fn cluster_size(&self) -> usize {
        self.peers.len() + 1
    }

    fn message(&self, to: NodeId, payload: RaftMessage) -> Message<RaftMessage> {
        Message {
            from: self.id(),
            to,
            payload,
        }
    }

    /// Advance one tick. Followers and candidates campaign when their
    /// election timeout runs out; leaders send heartbeats.
    pub fn tick(&mut self) -> Result<Outbox, StorageError> {
        if self.role() == Role::Leader {
            return Ok(Vec::new());
        }
        self.elapsed += 1;
        if self.elapsed < self.timeout {
            return Ok(Vec::new());
        }
        self.campaign()
    }

    fn campaign(&mut self) -> Result<Outbox, StorageError> {
        let term = match self.node.start_campaign() {
            Ok(term) => term,
            Err(CampaignError::TermExhausted) => {
                self.reroll_timeout();
                return Ok(Vec::new());
            }
            Err(CampaignError::Storage(err)) => return Err(err),
        };
        self.leader = None;
        self.votes = BTreeSet::from([self.id()]);
        self.reroll_timeout();
        if self.votes.len() >= majority(self.cluster_size()) {
            return self.become_leader(term);
        }
        let (last_log_index, last_log_term) = self.node.last_log()?;
        let request = RequestVote {
            term,
            candidate: self.id(),
            last_log_index,
            last_log_term,
        };
        Ok(self
            .peers
            .iter()
            .map(|&to| self.message(to, RaftMessage::RequestVote(request)))
            .collect())
    }

    /// Take leadership for `term` and append a no-op from it, so entries
    /// left by older terms can commit once the no-op does.
    fn become_leader(&mut self, term: Term) -> Result<Outbox, StorageError> {
        if !self.node.confirm_campaign(term) {
            return Ok(Vec::new());
        }
        self.leader = Some(self.id());
        let index = self.node.storage().last_index()?.next();
        self.node
            .storage_mut()
            .append(&[Entry::new(index, term, Command::Noop)])?;
        Ok(Vec::new())
    }

    /// Handle one incoming message, returning any messages to send.
    pub fn handle(&mut self, message: Message<RaftMessage>) -> Result<Outbox, StorageError> {
        match message.payload {
            RaftMessage::RequestVote(request) => {
                let reply = self.handle_request_vote(request)?;
                Ok(vec![self.message(
                    message.from,
                    RaftMessage::RequestVoteReply(reply),
                )])
            }
            RaftMessage::RequestVoteReply(reply) => self.handle_vote_reply(message.from, reply),
            RaftMessage::AppendEntries(request) => {
                let reply = self.handle_append(request)?;
                Ok(vec![self.message(
                    message.from,
                    RaftMessage::AppendEntriesReply(reply),
                )])
            }
            RaftMessage::AppendEntriesReply(_) => Ok(Vec::new()),
        }
    }

    /// Save a newer term and forget this term's leader and votes.
    fn observe(&mut self, term: Term) -> Result<TermObservation, StorageError> {
        let seen = self.node.observe_term(term)?;
        if seen == TermObservation::Advanced {
            self.leader = None;
            self.votes.clear();
        }
        Ok(seen)
    }

    fn handle_request_vote(
        &mut self,
        request: RequestVote,
    ) -> Result<RequestVoteReply, StorageError> {
        if request.term < self.term() {
            return Ok(RequestVoteReply {
                term: self.term(),
                granted: false,
            });
        }
        self.observe(request.term)?;
        let already_voted =
            matches!(self.node.voted_for(), Some(other) if other != request.candidate);
        let (my_index, my_term) = self.node.last_log()?;
        let fresh = log_up_to_date(
            request.last_log_term,
            request.last_log_index,
            my_term,
            my_index,
        );
        let granted = !already_voted && fresh && self.role() != Role::Leader;
        if granted {
            self.node.grant_vote(request.candidate)?;
            self.reroll_timeout();
        }
        Ok(RequestVoteReply {
            term: self.term(),
            granted,
        })
    }

    fn handle_vote_reply(
        &mut self,
        from: NodeId,
        reply: RequestVoteReply,
    ) -> Result<Outbox, StorageError> {
        if reply.term > self.term() {
            self.observe(reply.term)?;
            return Ok(Vec::new());
        }
        if self.role() != Role::Candidate || reply.term != self.term() || !reply.granted {
            return Ok(Vec::new());
        }
        self.votes.insert(from);
        if self.votes.len() >= majority(self.cluster_size()) {
            let term = self.term();
            return self.become_leader(term);
        }
        Ok(Vec::new())
    }

    /// Follower side of AppendEntries. Entries are saved before the reply
    /// is built, so a success reply always means the entries are stored.
    fn handle_append(
        &mut self,
        request: AppendEntries,
    ) -> Result<AppendEntriesReply, StorageError> {
        let reject = |term, conflict_index| AppendEntriesReply {
            term,
            success: false,
            match_index: LogIndex::ZERO,
            conflict_index,
        };
        if request.term < self.term() {
            return Ok(reject(self.term(), LogIndex::ZERO));
        }
        self.observe(request.term)?;
        debug_assert_ne!(self.role(), Role::Leader, "two leaders in one term");
        self.node.step_down();
        self.leader = Some(request.leader_id);
        self.reroll_timeout();
        let term = self.term();

        let store = self.node.storage();
        let last = store.last_index()?;
        if request.prev_log_index > last {
            return Ok(reject(term, last.next()));
        }
        let local_prev_term = store.term_at(request.prev_log_index)?;
        if local_prev_term != request.prev_log_term {
            // Skip back over the whole conflicting term in one round trip.
            // Committed entries always match, so the scan stops above them.
            let mut first = request.prev_log_index;
            while let Some(before) = first.prev() {
                if before <= self.commit_index || store.term_at(before)? != local_prev_term {
                    break;
                }
                first = before;
            }
            return Ok(reject(term, first));
        }

        // Keep entries that already match; cut the log only at the first
        // real conflict, so a late duplicate never erases newer entries.
        let mut new_from = request.entries.len();
        for (i, entry) in request.entries.iter().enumerate() {
            if entry.index > last || store.term_at(entry.index)? != entry.term {
                new_from = i;
                break;
            }
        }
        if let Some(first_new) = request.entries.get(new_from) {
            if first_new.index <= last {
                assert!(
                    first_new.index > self.commit_index,
                    "leader tried to overwrite committed entry {}",
                    first_new.index
                );
                self.node.storage_mut().truncate_from(first_new.index)?;
            }
            self.node
                .storage_mut()
                .append(&request.entries[new_from..])?;
        }

        let last_new = LogIndex::new(request.prev_log_index.get() + request.entries.len() as u64);
        let commit = request.leader_commit.min(last_new);
        if commit > self.commit_index {
            self.commit_index = commit;
            self.apply()?;
        }
        Ok(AppendEntriesReply {
            term,
            success: true,
            match_index: last_new,
            conflict_index: last_new.next(),
        })
    }

    /// Apply committed entries that have not been applied yet, in order.
    fn apply(&mut self) -> Result<(), StorageError> {
        let next = self.last_applied().next();
        if next > self.commit_index {
            return Ok(());
        }
        let entries = self
            .node
            .storage()
            .entries(next, self.commit_index.next())?;
        self.applied.extend(entries);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{HardState, MemStorage};

    fn id(n: u64) -> NodeId {
        NodeId::new(n)
    }

    fn entry(index: u64, term: u64) -> Entry {
        let command = Command::Put {
            key: format!("{index}/{term}").into_bytes(),
            value: b"v".to_vec(),
        };
        Entry::new(LogIndex::new(index), Term::new(term), command)
    }

    /// Node 1 in `term`, with one log entry per listed term.
    fn node(term: u64, terms: &[u64], peers: u64) -> Raft<MemStorage> {
        let mut store = MemStorage::default();
        let entries: Vec<Entry> = (1..)
            .zip(terms)
            .map(|(index, &term)| entry(index, term))
            .collect();
        store.append(&entries).unwrap();
        store
            .save_hard_state(HardState {
                term: Term::new(term),
                voted_for: None,
            })
            .unwrap();
        let peers = (2..=peers + 1).map(id).collect();
        Raft::new(Node::open(id(1), store).unwrap(), peers, 5)
    }

    fn append(
        raft: &mut Raft<MemStorage>,
        term: u64,
        prev: (u64, u64),
        entries: Vec<Entry>,
        leader_commit: u64,
    ) -> AppendEntriesReply {
        let request = AppendEntries {
            term: Term::new(term),
            leader_id: id(2),
            prev_log_index: LogIndex::new(prev.0),
            prev_log_term: Term::new(prev.1),
            entries,
            leader_commit: LogIndex::new(leader_commit),
        };
        let out = raft
            .handle(Message {
                from: id(2),
                to: id(1),
                payload: RaftMessage::AppendEntries(request),
            })
            .unwrap();
        match out.as_slice() {
            [
                Message {
                    to,
                    payload: RaftMessage::AppendEntriesReply(reply),
                    ..
                },
            ] if *to == id(2) => *reply,
            other => panic!("expected one reply to n2, got {other:?}"),
        }
    }

    fn terms(raft: &Raft<MemStorage>) -> Vec<u64> {
        raft.log().unwrap().iter().map(|e| e.term.get()).collect()
    }

    #[test]
    fn a_stale_leader_is_rejected_and_learns_the_newer_term() {
        let mut raft = node(3, &[1], 2);
        let reply = append(&mut raft, 2, (1, 1), vec![entry(2, 2)], 0);
        assert!(!reply.success);
        assert_eq!(reply.term, Term::new(3));
        assert_eq!(terms(&raft), [1]);
        assert_eq!(raft.leader(), None);
    }

    #[test]
    fn a_missing_previous_entry_is_rejected_with_the_next_free_index() {
        let mut raft = node(1, &[1], 2);
        let reply = append(&mut raft, 1, (3, 1), vec![entry(4, 1)], 0);
        assert!(!reply.success);
        assert_eq!(reply.conflict_index, LogIndex::new(2));
        assert_eq!(terms(&raft), [1]);
    }

    #[test]
    fn a_mismatched_previous_term_skips_back_over_the_whole_term() {
        let mut raft = node(3, &[1, 2, 2, 2], 2);
        let reply = append(&mut raft, 3, (4, 3), vec![entry(5, 3)], 0);
        assert!(!reply.success);
        assert_eq!(reply.conflict_index, LogIndex::new(2));
        assert_eq!(terms(&raft), [1, 2, 2, 2], "nothing changes on reject");
    }

    #[test]
    fn only_the_conflicting_suffix_is_replaced() {
        let mut raft = node(3, &[1, 1, 2, 2], 2);
        let reply = append(&mut raft, 3, (1, 1), vec![entry(2, 1), entry(3, 3)], 0);
        assert!(reply.success);
        assert_eq!(reply.match_index, LogIndex::new(3));
        assert_eq!(terms(&raft), [1, 1, 3]);
        assert_eq!(raft.log().unwrap()[1], entry(2, 1), "matching entry kept");
    }

    #[test]
    fn a_late_duplicate_does_not_erase_newer_entries() {
        let mut raft = node(1, &[1, 1, 1], 2);
        let reply = append(&mut raft, 1, (0, 0), vec![entry(1, 1)], 0);
        assert!(reply.success);
        assert_eq!(reply.match_index, LogIndex::new(1));
        assert_eq!(terms(&raft), [1, 1, 1]);
    }

    #[test]
    fn follower_commit_is_capped_by_the_last_new_entry_and_never_drops() {
        let mut raft = node(1, &[], 2);
        append(&mut raft, 1, (0, 0), vec![entry(1, 1), entry(2, 1)], 9);
        assert_eq!(raft.commit_index(), LogIndex::new(2));
        assert_eq!(raft.applied(), &[entry(1, 1), entry(2, 1)]);
        append(&mut raft, 1, (1, 1), vec![], 1);
        assert_eq!(raft.commit_index(), LogIndex::new(2));

        let mut raft = node(1, &[], 2);
        append(&mut raft, 1, (0, 0), vec![entry(1, 1), entry(2, 1)], 1);
        assert_eq!(raft.commit_index(), LogIndex::new(1));
        assert_eq!(raft.last_applied(), LogIndex::new(1));
    }

    #[test]
    fn a_valid_append_turns_a_candidate_into_a_follower_and_resets_its_timer() {
        let mut raft = node(1, &[], 2);
        raft.set_timeout(1);
        assert_eq!(raft.tick().unwrap().len(), 2, "campaign asks both peers");
        assert_eq!((raft.role(), raft.term()), (Role::Candidate, Term::new(2)));
        assert!(append(&mut raft, 2, (0, 0), vec![], 0).success);
        assert_eq!(raft.role(), Role::Follower);
        assert_eq!(raft.leader(), Some(id(2)));
        assert_eq!(raft.term(), Term::new(2));
        for _ in 1..TIMEOUT_MIN {
            assert!(raft.tick().unwrap().is_empty());
        }
        assert_eq!(raft.role(), Role::Follower);
    }

    #[test]
    fn a_newer_leader_term_is_adopted() {
        let mut raft = node(1, &[1], 2);
        let reply = append(&mut raft, 5, (1, 1), vec![entry(2, 5)], 0);
        assert!(reply.success);
        assert_eq!((reply.term, raft.term()), (Term::new(5), Term::new(5)));
        assert_eq!(terms(&raft), [1, 5]);
    }
}
