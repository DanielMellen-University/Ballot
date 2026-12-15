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
//! [`Raft::compact`] folds applied entries into a snapshot and trims the
//! log. When a follower needs an entry the leader has already folded away,
//! the leader sends its snapshot with InstallSnapshot instead.
//!
//! [`Raft::read_index`] serves reads without touching the log. The leader
//! notes its commit index, sends a fresh round of AppendEntries and answers
//! once a majority replies to that round in its term, which proves no newer
//! leader can have committed anything past that index. A new leader waits
//! until its own no-op commits before it picks a read index.
//!
//! [`Raft::add_server`] and [`Raft::remove_server`] change the cluster one
//! node at a time. The member list lives in Membership log entries and a
//! node uses the latest one in its log as soon as it is appended, committed
//! or not. Only one change runs at a time, a new node catches up as a
//! non-voting learner before it is added, and a removed leader steps down
//! once the change commits.
//!
//! [`RaftCluster`] wires nodes through the simulated network, with crash
//! and restart and nodes that join later, for tests.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::Path;

use crate::consensus::{CampaignError, Node, Role, TermObservation};
use crate::election::{
    RequestVote, RequestVoteReply, TIMEOUT_MAX, TIMEOUT_MIN, log_up_to_date, majority,
};
use crate::log::{Command, Entry};
use crate::sim_network::{Message, SimNetwork};
use crate::storage::{
    DiskStorage, Durability, MemStorage, Reopen, Snapshot, Storage, StorageError,
};
use crate::types::{LogIndex, NodeId, Term};

/// Ticks between leader heartbeats. Well under [`TIMEOUT_MIN`] so a
/// follower hears from a live leader several times per election timeout.
pub const HEARTBEAT_INTERVAL: u64 = 3;

/// Most entries sent in one AppendEntries.
pub const MAX_BATCH: u64 = 64;

/// Ticks a new node can go without catching up any further before the
/// leader gives up on adding it.
pub const CATCH_UP_TIMEOUT: u64 = 100;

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
    /// Which send round this message belongs to. Echoed in the reply so the
    /// leader knows the follower answered a message sent after a read began.
    pub round: u64,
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
    /// The round of the request this answers.
    pub round: u64,
}

/// InstallSnapshot RPC arguments. A leader sends its whole snapshot in one
/// message when a follower needs entries the leader has already folded
/// into it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallSnapshot {
    pub term: Term,
    pub leader_id: NodeId,
    pub snapshot: Snapshot,
    /// Which send round this message belongs to, as in [`AppendEntries`].
    pub round: u64,
}

/// InstallSnapshot RPC reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstallSnapshotReply {
    pub term: Term,
    /// The last index where the follower now matches the leader. Zero when
    /// the request came from an old term and was refused.
    pub match_index: LogIndex,
    /// The round of the request this answers.
    pub round: u64,
}

/// Every message a Raft node sends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftMessage {
    RequestVote(RequestVote),
    RequestVoteReply(RequestVoteReply),
    AppendEntries(AppendEntries),
    AppendEntriesReply(AppendEntriesReply),
    InstallSnapshot(InstallSnapshot),
    InstallSnapshotReply(InstallSnapshotReply),
}

/// Why a proposal was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProposeError {
    /// Only the leader takes writes. Carries the leader this node knows, if any.
    NotLeader {
        leader: Option<NodeId>,
    },
    /// Membership entries only come from [`Raft::add_server`] and
    /// [`Raft::remove_server`], which check them first.
    Membership,
    Storage(StorageError),
}

impl fmt::Display for ProposeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Membership => f.write_str("membership changes need add_server or remove_server"),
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

/// Why a membership change was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangeError {
    /// Only the leader changes the members. Carries the leader this node
    /// knows, if any.
    NotLeader {
        leader: Option<NodeId>,
    },
    /// One change at a time. An earlier change has not committed, a new
    /// node is still catching up, or this leader has not yet committed an
    /// entry from its own term. Try again later.
    Busy,
    /// The node is already a member.
    AlreadyMember(NodeId),
    /// The node is not a member.
    NotMember(NodeId),
    /// A cluster cannot go below one member.
    LastMember,
    Storage(StorageError),
}

impl fmt::Display for ChangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLeader { leader: Some(id) } => write!(f, "not the leader, try {id}"),
            Self::NotLeader { leader: None } => f.write_str("not the leader, leader unknown"),
            Self::Busy => f.write_str("another membership change is still in progress"),
            Self::AlreadyMember(id) => write!(f, "{id} is already a member"),
            Self::NotMember(id) => write!(f, "{id} is not a member"),
            Self::LastMember => f.write_str("cannot remove the last member"),
            Self::Storage(err) => write!(f, "could not append: {err}"),
        }
    }
}

impl std::error::Error for ChangeError {}

impl From<StorageError> for ChangeError {
    fn from(err: StorageError) -> Self {
        Self::Storage(err)
    }
}

/// Why a snapshot could not replace the start of a node's log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactError {
    /// The node already has a snapshot that reaches this far.
    Stale {
        have: LogIndex,
        got: LogIndex,
    },
    /// The snapshot covers entries the node has not applied yet.
    NotApplied {
        index: LogIndex,
        last_applied: LogIndex,
    },
    /// The snapshot's last term is not the term of that entry in the log.
    TermMismatch {
        index: LogIndex,
        log: Term,
        snapshot: Term,
    },
    Storage(StorageError),
}

impl fmt::Display for CompactError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stale { have, got } => {
                write!(f, "snapshot at {got} is not past the one at {have}")
            }
            Self::NotApplied {
                index,
                last_applied,
            } => write!(f, "snapshot at {index} is past last applied {last_applied}"),
            Self::TermMismatch {
                index,
                log,
                snapshot,
            } => write!(
                f,
                "snapshot says entry {index} has term {snapshot}, log says {log}"
            ),
            Self::Storage(err) => write!(f, "could not save snapshot: {err}"),
        }
    }
}

impl std::error::Error for CompactError {}

impl From<StorageError> for CompactError {
    fn from(err: StorageError) -> Self {
        Self::Storage(err)
    }
}

/// A command the leader appended, and the AppendEntries that carry it.
#[derive(Debug)]
pub struct Proposal {
    pub index: LogIndex,
    pub term: Term,
    pub messages: Vec<Message<RaftMessage>>,
}

/// What the leader knows about one follower's log.
#[derive(Debug, Clone, Copy)]
struct Progress {
    /// Next entry to send.
    next: LogIndex,
    /// Highest entry known to match the leader's log.
    matched: LogIndex,
    /// Highest send round the follower answered in this term.
    acked: u64,
}

/// A node the leader is bringing up to date before it joins the members.
#[derive(Debug, Clone, Copy)]
struct Learner {
    id: NodeId,
    /// Ticks since it last matched more of the log.
    idle: u64,
}

/// Where a read started with [`Raft::read_index`] stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadState {
    /// Waiting for a majority to confirm the leader, or for the leader to
    /// commit an entry from its own term.
    Pending,
    /// Safe to answer from the state machine once it has applied this index.
    Ready(LogIndex),
    /// The node stopped leading, restarted or never had this read. Retry
    /// on the leader.
    Failed,
}

/// How a leader confirms a read. Only [`ReadCheck::Quorum`] is safe;
/// [`ReadCheck::SkipQuorum`] exists so tests can show that the checks
/// catch the stale reads it allows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReadCheck {
    /// Wait for a majority to answer a round sent after the read began.
    #[default]
    Quorum,
    /// Answer from local state without asking anyone. Unsafe.
    SkipQuorum,
}

/// A read waiting on the leader.
#[derive(Debug, Clone, Copy)]
struct PendingRead {
    /// First send round that went out after the read began.
    round: u64,
    /// The commit index to read at. `None` until the leader has committed
    /// an entry from its current term.
    index: Option<LogIndex>,
}

type Outbox = Vec<Message<RaftMessage>>;

/// One Raft node: elections, replication and the commit index.
pub struct Raft<S: Storage> {
    node: Node<S>,
    /// Voting members as of the last Membership entry in the log, or the
    /// snapshot's or starting list when the log has none. Takes effect
    /// when the entry is appended, committed or not.
    members: BTreeSet<NodeId>,
    /// Index of the entry `members` came from, or zero when it did not
    /// come from a log entry.
    config_index: LogIndex,
    /// Members at `snapshot_index`, which the log tail builds on.
    base_members: BTreeSet<NodeId>,
    /// The members this node was created with, for restarting it.
    initial: BTreeSet<NodeId>,
    /// `members` without this node.
    peers: Vec<NodeId>,
    rng: u64,
    elapsed: u64,
    timeout: u64,
    votes: BTreeSet<NodeId>,
    leader: Option<NodeId>,
    commit_index: LogIndex,
    /// Last index the snapshot covers. Everything up to here is committed
    /// and applied.
    snapshot_index: LogIndex,
    /// Committed entries applied since the snapshot, in log order.
    applied: Vec<Entry>,
    heartbeat_elapsed: u64,
    /// Leader only: progress per member, plus the learner if there is one.
    progress: BTreeMap<NodeId, Progress>,
    /// Leader only: the node being added, until it has caught up.
    learner: Option<Learner>,
    /// Send rounds so far. Grows with every broadcast and never resets.
    round: u64,
    /// Leader only: reads waiting to be confirmed, by caller-chosen id.
    reads: BTreeMap<u64, PendingRead>,
    read_check: ReadCheck,
}

impl<S: Storage> Raft<S> {
    /// Wrap a node that loaded its term, vote, snapshot and log from
    /// storage. Everything the snapshot covers counts as committed and
    /// applied. The commit index past it is relearned from the leader.
    pub fn new(node: Node<S>, peers: Vec<NodeId>, seed: u64) -> Result<Self, StorageError> {
        let mut members: BTreeSet<NodeId> = peers.into_iter().collect();
        members.insert(node.id());
        Self::from_members(node, members, seed)
    }

    /// A node that is about to join a running cluster. It starts with no
    /// members, not even itself, so it never campaigns. It learns the real
    /// list from the leader's log entries or snapshot.
    pub fn joining(node: Node<S>, seed: u64) -> Result<Self, StorageError> {
        Self::from_members(node, BTreeSet::new(), seed)
    }

    /// Open a node whose storage may already hold a snapshot and log. The
    /// members come from the snapshot or `initial`, then from the latest
    /// Membership entry in the log.
    pub fn from_members(
        node: Node<S>,
        initial: BTreeSet<NodeId>,
        seed: u64,
    ) -> Result<Self, StorageError> {
        let snapshot_index = node
            .storage()
            .first_index()?
            .prev()
            .expect("the first index is at least 1");
        let base_members = match node.storage().snapshot()? {
            Some(snapshot) if !snapshot.members.is_empty() => {
                snapshot.members.into_iter().collect()
            }
            _ => initial.clone(),
        };
        let rng = seed ^ node.id().get().wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut raft = Self {
            node,
            members: base_members.clone(),
            config_index: LogIndex::ZERO,
            base_members,
            initial,
            peers: Vec::new(),
            rng,
            elapsed: 0,
            timeout: TIMEOUT_MIN,
            votes: BTreeSet::new(),
            leader: None,
            commit_index: snapshot_index,
            snapshot_index,
            applied: Vec::new(),
            heartbeat_elapsed: 0,
            progress: BTreeMap::new(),
            learner: None,
            round: 0,
            reads: BTreeMap::new(),
            read_check: ReadCheck::Quorum,
        };
        raft.reload_config()?;
        raft.reroll_timeout();
        Ok(raft)
    }

    pub fn id(&self) -> NodeId {
        self.node.id()
    }

    /// The other voting members in this node's current configuration.
    pub fn peers(&self) -> &[NodeId] {
        &self.peers
    }

    /// Voting members in this node's current configuration. It follows the
    /// latest Membership entry in the log, committed or not.
    pub fn members(&self) -> &BTreeSet<NodeId> {
        &self.members
    }

    /// Whether this node is a voting member of its current configuration.
    pub fn is_member(&self) -> bool {
        self.members.contains(&self.id())
    }

    /// The members this node was created with. A restart starts from these
    /// and then replays the snapshot and log.
    pub fn initial_members(&self) -> &BTreeSet<NodeId> {
        &self.initial
    }

    /// Index of the log entry the current members came from, or zero when
    /// they come from the snapshot or the starting list.
    pub fn config_index(&self) -> LogIndex {
        self.config_index
    }

    fn set_config(&mut self, members: BTreeSet<NodeId>, index: LogIndex) {
        let me = self.id();
        self.peers = members.iter().copied().filter(|&m| m != me).collect();
        self.members = members;
        self.config_index = index;
    }

    /// Take the configuration from the latest Membership entry in the log.
    /// Needed after the log is cut or replaced, since an entry that took
    /// effect when it was appended can disappear again.
    fn reload_config(&mut self) -> Result<(), StorageError> {
        let store = self.node.storage();
        let entries = store.entries(store.first_index()?, store.last_index()?.next())?;
        let latest = entries.iter().rev().find_map(|entry| match &entry.command {
            Command::Membership { members } => Some((entry.index, members)),
            _ => None,
        });
        let (index, members) = match latest {
            Some((index, members)) => (index, members.iter().copied().collect()),
            None => (LogIndex::ZERO, self.base_members.clone()),
        };
        self.set_config(members, index);
        Ok(())
    }

    pub fn role(&self) -> Role {
        self.node.role()
    }

    pub fn term(&self) -> Term {
        self.node.term()
    }

    /// Who this node voted for in its current term, if anyone.
    pub fn voted_for(&self) -> Option<NodeId> {
        self.node.voted_for()
    }

    /// Leader this node knows for its current term, if any.
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    /// Highest log index known to be committed.
    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    /// Entries applied since the snapshot, in log order. With no snapshot
    /// this is the whole committed prefix from index 1.
    pub fn applied(&self) -> &[Entry] {
        &self.applied
    }

    /// Index of the last applied entry.
    pub fn last_applied(&self) -> LogIndex {
        LogIndex::new(self.snapshot_index.get() + self.applied.len() as u64)
    }

    /// The applied entry at `index`, unless a snapshot has folded it away.
    pub fn applied_entry(&self, index: LogIndex) -> Option<&Entry> {
        let offset = index.get().checked_sub(self.snapshot_index.get() + 1)?;
        self.applied.get(usize::try_from(offset).ok()?)
    }

    /// Last index the node's snapshot covers, or zero without one.
    pub fn snapshot_index(&self) -> LogIndex {
        self.snapshot_index
    }

    /// The node's latest snapshot, if it has one.
    pub fn snapshot(&self) -> Result<Option<Snapshot>, StorageError> {
        self.node.storage().snapshot()
    }

    /// Term of the entry at `index`, which must be in the log or be the
    /// last index the snapshot covers.
    pub fn term_at(&self, index: LogIndex) -> Result<Term, StorageError> {
        self.node.storage().term_at(index)
    }

    /// Saves `snapshot` as the node's state up to its last index and drops
    /// the log entries it covers. Only applied entries can be folded in,
    /// and the snapshot's term must match the log, so a snapshot always
    /// holds committed state.
    pub fn compact(&mut self, mut snapshot: Snapshot) -> Result<(), CompactError> {
        let meta = snapshot.meta;
        if meta.last_index <= self.snapshot_index {
            return Err(CompactError::Stale {
                have: self.snapshot_index,
                got: meta.last_index,
            });
        }
        let last_applied = self.last_applied();
        if meta.last_index > last_applied {
            return Err(CompactError::NotApplied {
                index: meta.last_index,
                last_applied,
            });
        }
        let log = self.node.storage().term_at(meta.last_index)?;
        if log != meta.last_term {
            return Err(CompactError::TermMismatch {
                index: meta.last_index,
                log,
                snapshot: meta.last_term,
            });
        }
        let folded = meta.last_index.get() - self.snapshot_index.get();
        let members = self.members_at(&self.applied[..folded as usize]);
        snapshot.members = members.iter().copied().collect();
        self.node.storage_mut().save_snapshot(snapshot)?;
        self.applied.drain(..folded as usize);
        self.snapshot_index = meta.last_index;
        self.base_members = members;
        Ok(())
    }

    /// The members after the last Membership entry in `entries`, which
    /// must be the applied entries right after the snapshot, or the
    /// snapshot's own members when there is none.
    fn members_at(&self, entries: &[Entry]) -> BTreeSet<NodeId> {
        entries
            .iter()
            .rev()
            .find_map(|entry| match &entry.command {
                Command::Membership { members } => Some(members.iter().copied().collect()),
                _ => None,
            })
            .unwrap_or_else(|| self.base_members.clone())
    }

    /// Leader only: highest index known to match on `peer`.
    pub fn match_index(&self, peer: NodeId) -> Option<LogIndex> {
        self.progress.get(&peer).map(|p| p.matched)
    }

    /// Leader only: next index the leader will send `peer`.
    pub fn next_index(&self, peer: NodeId) -> Option<LogIndex> {
        self.progress.get(&peer).map(|p| p.next)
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
        self.members.len()
    }

    /// Members that satisfy `counts`, this node included when it is a
    /// member. Only members vote, so a learner's progress never counts.
    fn count_members(&self, counts: impl Fn(&Progress) -> bool) -> usize {
        let me = usize::from(self.is_member());
        let peers = self
            .peers
            .iter()
            .filter(|peer| self.progress.get(peer).is_some_and(&counts))
            .count();
        me + peers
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
            self.drop_idle_learner();
            self.heartbeat_elapsed += 1;
            if self.heartbeat_elapsed >= HEARTBEAT_INTERVAL {
                self.heartbeat_elapsed = 0;
                return self.broadcast_append();
            }
            return Ok(Vec::new());
        }
        if !self.is_member() {
            return Ok(Vec::new());
        }
        self.elapsed += 1;
        if self.elapsed < self.timeout {
            return Ok(Vec::new());
        }
        self.campaign()
    }

    /// Give up on a new node that has stopped making progress, so one
    /// dead node cannot block every later change.
    fn drop_idle_learner(&mut self) {
        let Some(learner) = &mut self.learner else {
            return;
        };
        learner.idle += 1;
        if learner.idle >= CATCH_UP_TIMEOUT {
            self.progress.remove(&learner.id);
            self.learner = None;
        }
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
        self.heartbeat_elapsed = 0;
        self.reads.clear();
        self.learner = None;
        self.progress = self
            .peers
            .iter()
            .map(|&peer| {
                let progress = Progress {
                    next: index,
                    matched: LogIndex::ZERO,
                    acked: 0,
                };
                (peer, progress)
            })
            .collect();
        self.advance_commit()?;
        self.broadcast_append()
    }

    /// Append a client command to the leader's log and send it to every
    /// follower. Refused on any node that is not the leader.
    pub fn propose(&mut self, command: Command) -> Result<Proposal, ProposeError> {
        if self.role() != Role::Leader {
            return Err(ProposeError::NotLeader {
                leader: self.leader,
            });
        }
        if matches!(command, Command::Membership { .. }) {
            return Err(ProposeError::Membership);
        }
        let term = self.term();
        let index = self.node.storage().last_index()?.next();
        self.node
            .storage_mut()
            .append(&[Entry::new(index, term, command)])?;
        self.advance_commit()?;
        let messages = self.broadcast_append()?;
        Ok(Proposal {
            index,
            term,
            messages,
        })
    }

    /// The node being added, while it catches up and before the leader
    /// appends the entry that makes it a member.
    pub fn catching_up(&self) -> Option<NodeId> {
        self.learner.map(|learner| learner.id)
    }

    /// Leader only: start adding `id` to the cluster. The node first gets
    /// the log (or a snapshot) as a non-voting learner. Once it holds
    /// everything committed, the leader appends the Membership entry that
    /// adds it, and the new configuration applies from that entry on.
    /// Only one change runs at a time, see [`ChangeError::Busy`].
    pub fn add_server(&mut self, id: NodeId) -> Result<Outbox, ChangeError> {
        self.check_can_change()?;
        if self.members.contains(&id) {
            return Err(ChangeError::AlreadyMember(id));
        }
        let next = self.node.storage().last_index()?.next();
        let progress = Progress {
            next,
            matched: LogIndex::ZERO,
            acked: 0,
        };
        self.progress.insert(id, progress);
        self.learner = Some(Learner { id, idle: 0 });
        Ok(vec![self.append_to(id)?])
    }

    /// Leader only: append the Membership entry that removes `id`. The
    /// leader can remove itself. It keeps leading, without counting itself
    /// in any majority, until the entry commits, then steps down.
    pub fn remove_server(&mut self, id: NodeId) -> Result<Outbox, ChangeError> {
        self.check_can_change()?;
        if !self.members.contains(&id) {
            return Err(ChangeError::NotMember(id));
        }
        if self.members.len() == 1 {
            return Err(ChangeError::LastMember);
        }
        let mut members = self.members.clone();
        members.remove(&id);
        Ok(self.append_config(members)?)
    }

    /// A change may start when this node leads, nothing else is changing,
    /// and the last change is committed. A new leader must also commit an
    /// entry of its own term first. Until then it cannot tell whether an
    /// older leader's change is already committed.
    fn check_can_change(&self) -> Result<(), ChangeError> {
        if self.role() != Role::Leader {
            return Err(ChangeError::NotLeader {
                leader: self.leader,
            });
        }
        let settled = self.config_index <= self.commit_index && self.term_commit()?.is_some();
        if self.learner.is_some() || !settled {
            return Err(ChangeError::Busy);
        }
        Ok(())
    }

    /// Append a Membership entry for `members` and switch to it at once.
    fn append_config(&mut self, members: BTreeSet<NodeId>) -> Result<Outbox, StorageError> {
        let index = self.node.storage().last_index()?.next();
        let command = Command::Membership {
            members: members.iter().copied().collect(),
        };
        let term = self.term();
        self.node
            .storage_mut()
            .append(&[Entry::new(index, term, command)])?;
        self.set_config(members, index);
        let members = &self.members;
        self.progress.retain(|peer, _| members.contains(peer));
        self.advance_commit()?;
        self.broadcast_append()
    }

    /// Once the new node holds everything committed, append the entry that
    /// adds it.
    fn promote_learner(&mut self) -> Result<Outbox, StorageError> {
        let Some(learner) = self.learner else {
            return Ok(Vec::new());
        };
        let caught_up = self
            .progress
            .get(&learner.id)
            .is_some_and(|p| p.matched >= self.commit_index);
        if !caught_up || self.term_commit()?.is_none() {
            return Ok(Vec::new());
        }
        self.learner = None;
        let mut members = self.members.clone();
        members.insert(learner.id);
        self.append_config(members)
    }

    /// A leader that is not in its own configuration hands over once the
    /// entry that removed it commits.
    fn resign_if_removed(&mut self) {
        if self.role() == Role::Leader
            && !self.is_member()
            && self.commit_index >= self.config_index
        {
            self.node.step_down();
            self.leader = None;
            self.progress.clear();
            self.learner = None;
            self.reads.clear();
            self.reroll_timeout();
        }
    }

    /// Start a linearizable read under the caller's id `id`. The leader
    /// sends a new round of AppendEntries; check on the read with
    /// [`Raft::read_state`] and drop it with [`Raft::finish_read`].
    /// Refused on any node that is not the leader.
    pub fn read_index(&mut self, id: u64) -> Result<Outbox, ProposeError> {
        if self.role() != Role::Leader {
            return Err(ProposeError::NotLeader {
                leader: self.leader,
            });
        }
        let index = self.term_commit()?;
        let read = PendingRead {
            round: self.round + 1,
            index,
        };
        self.reads.insert(id, read);
        Ok(self.broadcast_append()?)
    }

    /// Where the read with id `id` stands.
    pub fn read_state(&self, id: u64) -> ReadState {
        let Some(read) = self.reads.get(&id) else {
            return ReadState::Failed;
        };
        if self.role() != Role::Leader {
            return ReadState::Failed;
        }
        match read.index {
            Some(index) if self.confirmed(read.round) => ReadState::Ready(index),
            _ => ReadState::Pending,
        }
    }

    /// Forget a read once it is answered or abandoned.
    pub fn finish_read(&mut self, id: u64) {
        self.reads.remove(&id);
    }

    /// Reads this leader is still tracking.
    pub fn pending_reads(&self) -> usize {
        self.reads.len()
    }

    /// Choose how reads are confirmed. See [`ReadCheck`].
    pub fn set_read_check(&mut self, check: ReadCheck) {
        self.read_check = check;
    }

    /// Whether a majority, counting this node, answered round `round` or
    /// a later one in the current term.
    fn confirmed(&self, round: u64) -> bool {
        if self.read_check == ReadCheck::SkipQuorum {
            return true;
        }
        self.count_members(|p| p.acked >= round) >= majority(self.cluster_size())
    }

    /// The commit index, once it holds an entry from the current term.
    /// Before that a new leader may not know everything older leaders
    /// committed.
    fn term_commit(&self) -> Result<Option<LogIndex>, StorageError> {
        let term = self.node.storage().term_at(self.commit_index)?;
        Ok((term == self.term()).then_some(self.commit_index))
    }

    fn broadcast_append(&mut self) -> Result<Outbox, StorageError> {
        self.round += 1;
        let targets: Vec<NodeId> = self.progress.keys().copied().collect();
        targets
            .into_iter()
            .map(|peer| self.append_to(peer))
            .collect()
    }

    /// AppendEntries for `peer` starting at its next index, or the whole
    /// snapshot when that entry is already folded into it.
    fn append_to(&self, peer: NodeId) -> Result<Message<RaftMessage>, StorageError> {
        let store = self.node.storage();
        let end = store.last_index()?.next();
        let next = self.progress[&peer].next.min(end);
        if next <= self.snapshot_index {
            let snapshot = store.snapshot()?.expect("a compacted log has a snapshot");
            let request = InstallSnapshot {
                term: self.term(),
                leader_id: self.id(),
                snapshot,
                round: self.round,
            };
            return Ok(self.message(peer, RaftMessage::InstallSnapshot(request)));
        }
        let prev_log_index = next.prev().unwrap_or(LogIndex::ZERO);
        let batch_end = LogIndex::new(next.get().saturating_add(MAX_BATCH)).min(end);
        let request = AppendEntries {
            term: self.term(),
            leader_id: self.id(),
            prev_log_index,
            prev_log_term: store.term_at(prev_log_index)?,
            entries: store.entries(next, batch_end)?,
            leader_commit: self.commit_index,
            round: self.round,
        };
        Ok(self.message(peer, RaftMessage::AppendEntries(request)))
    }

    /// Handle one incoming message, returning any messages to send.
    pub fn handle(&mut self, message: Message<RaftMessage>) -> Result<Outbox, StorageError> {
        let out = self.dispatch(message);
        if self.role() != Role::Leader {
            // A node that stepped down can no longer confirm anything.
            self.reads.clear();
            self.learner = None;
        }
        out
    }

    fn dispatch(&mut self, message: Message<RaftMessage>) -> Result<Outbox, StorageError> {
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
            RaftMessage::AppendEntriesReply(reply) => self.handle_append_reply(message.from, reply),
            RaftMessage::InstallSnapshot(request) => {
                let reply = self.handle_install_snapshot(request)?;
                Ok(vec![self.message(
                    message.from,
                    RaftMessage::InstallSnapshotReply(reply),
                )])
            }
            RaftMessage::InstallSnapshotReply(reply) => {
                self.handle_snapshot_reply(message.from, reply)
            }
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

    /// Whether this node leads, or heard from a leader less than the
    /// shortest election timeout ago.
    fn has_leader(&self) -> bool {
        match self.role() {
            Role::Leader => true,
            _ => self.leader.is_some() && self.elapsed < TIMEOUT_MIN,
        }
    }

    fn handle_request_vote(
        &mut self,
        request: RequestVote,
    ) -> Result<RequestVoteReply, StorageError> {
        // A node that has a working leader ignores vote requests, and does
        // not even take the term. A removed node never hears of its removal
        // and keeps campaigning, and this stops it from deposing the leader.
        if request.term < self.term() || self.has_leader() {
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
        if !self.members.contains(&from) {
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
        mut request: AppendEntries,
    ) -> Result<AppendEntriesReply, StorageError> {
        let round = request.round;
        let reject = |term, conflict_index| AppendEntriesReply {
            term,
            success: false,
            match_index: LogIndex::ZERO,
            conflict_index,
            round,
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

        // Everything up to the snapshot is committed and matches the
        // leader, so a request that starts inside it skips ahead to it.
        if request.prev_log_index < self.snapshot_index {
            let last_sent =
                LogIndex::new(request.prev_log_index.get() + request.entries.len() as u64);
            let skip = (self.snapshot_index.get() - request.prev_log_index.get()) as usize;
            if skip >= request.entries.len() {
                return Ok(AppendEntriesReply {
                    term,
                    success: true,
                    match_index: last_sent,
                    conflict_index: last_sent.next(),
                    round,
                });
            }
            request.entries.drain(..skip);
            request.prev_log_index = self.snapshot_index;
            request.prev_log_term = self.node.storage().term_at(self.snapshot_index)?;
        }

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
            let mut config_changed = false;
            if first_new.index <= last {
                assert!(
                    first_new.index > self.commit_index,
                    "leader tried to overwrite committed entry {}",
                    first_new.index
                );
                self.node.storage_mut().truncate_from(first_new.index)?;
                // A cut entry can take its configuration with it.
                config_changed = self.config_index >= first_new.index;
            }
            let new = &request.entries[new_from..];
            config_changed |= new
                .iter()
                .any(|entry| matches!(entry.command, Command::Membership { .. }));
            self.node.storage_mut().append(new)?;
            if config_changed {
                self.reload_config()?;
            }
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
            round,
        })
    }

    /// Leader side of an AppendEntries reply.
    fn handle_append_reply(
        &mut self,
        from: NodeId,
        reply: AppendEntriesReply,
    ) -> Result<Outbox, StorageError> {
        if reply.term > self.term() {
            self.observe(reply.term)?;
            return Ok(Vec::new());
        }
        if self.role() != Role::Leader || reply.term != self.term() {
            return Ok(Vec::new());
        }
        let last = self.node.storage().last_index()?;
        let Some(progress) = self.progress.get_mut(&from) else {
            return Ok(Vec::new());
        };
        // Any reply in this term, even a rejection, shows the follower
        // still accepts this node as leader.
        progress.acked = progress.acked.max(reply.round);
        if reply.success {
            return self.record_match(from, reply.match_index);
        }
        progress.next = reply
            .conflict_index
            .min(last.next())
            .max(progress.matched.next());
        Ok(vec![self.append_to(from)?])
    }

    /// Follower side of InstallSnapshot. The snapshot is saved before the
    /// reply is built. One that does not reach past the commit index is old
    /// news: the follower already matches the leader that far, so nothing
    /// changes and the reply says so. Otherwise the snapshot replaces the
    /// log up to its last index. Entries after it stay only when the log
    /// agrees with the snapshot's last entry.
    fn handle_install_snapshot(
        &mut self,
        request: InstallSnapshot,
    ) -> Result<InstallSnapshotReply, StorageError> {
        if request.term < self.term() {
            return Ok(InstallSnapshotReply {
                term: self.term(),
                match_index: LogIndex::ZERO,
                round: request.round,
            });
        }
        self.observe(request.term)?;
        debug_assert_ne!(self.role(), Role::Leader, "two leaders in one term");
        self.node.step_down();
        self.leader = Some(request.leader_id);
        self.reroll_timeout();
        let last_index = request.snapshot.meta.last_index;
        if last_index > self.commit_index {
            if !request.snapshot.members.is_empty() {
                self.base_members = request.snapshot.members.iter().copied().collect();
            }
            self.node.storage_mut().save_snapshot(request.snapshot)?;
            self.commit_index = last_index;
            self.snapshot_index = last_index;
            self.applied.clear();
            self.reload_config()?;
        }
        Ok(InstallSnapshotReply {
            term: self.term(),
            match_index: last_index,
            round: request.round,
        })
    }

    /// Leader side of an InstallSnapshot reply.
    fn handle_snapshot_reply(
        &mut self,
        from: NodeId,
        reply: InstallSnapshotReply,
    ) -> Result<Outbox, StorageError> {
        if reply.term > self.term() {
            self.observe(reply.term)?;
            return Ok(Vec::new());
        }
        if self.role() != Role::Leader || reply.term != self.term() {
            return Ok(Vec::new());
        }
        if let Some(progress) = self.progress.get_mut(&from) {
            progress.acked = progress.acked.max(reply.round);
        }
        self.record_match(from, reply.match_index)
    }

    /// Note that `from` matches the leader up to `index`, commit what that
    /// allows and send the follower whatever it still lacks.
    fn record_match(&mut self, from: NodeId, index: LogIndex) -> Result<Outbox, StorageError> {
        let last = self.node.storage().last_index()?;
        let Some(progress) = self.progress.get_mut(&from) else {
            return Ok(Vec::new());
        };
        // Replies can arrive late or out of order, so match only grows.
        if index > progress.matched
            && let Some(learner) = &mut self.learner
            && learner.id == from
        {
            learner.idle = 0;
        }
        progress.matched = progress.matched.max(index);
        progress.next = progress.next.max(progress.matched.next());
        let behind = progress.next <= last;
        self.advance_commit()?;
        let promoted = self.promote_learner()?;
        if !promoted.is_empty() {
            return Ok(promoted);
        }
        if self.role() != Role::Leader {
            // That commit was the last thing a removed leader had to do.
            return Ok(Vec::new());
        }
        if behind {
            return Ok(vec![self.append_to(from)?]);
        }
        Ok(Vec::new())
    }

    /// Commit the highest entry from the current term that a majority
    /// stores. Entries from older terms are never committed by counting
    /// replicas; they commit along with a later current-term entry.
    /// Without this rule a leader could commit an entry that a later
    /// leader overwrites (Figure 8 in the Raft paper).
    fn advance_commit(&mut self) -> Result<(), StorageError> {
        let store = self.node.storage();
        let term = self.term();
        let needed = majority(self.cluster_size());
        let mut index = store.last_index()?;
        while index > self.commit_index {
            let entry_term = store.term_at(index)?;
            if entry_term < term {
                break;
            }
            let replicas = self.count_members(|p| p.matched >= index);
            if entry_term == term && replicas >= needed {
                self.commit_index = index;
                break;
            }
            index = index.prev().expect("index is above the commit index");
        }
        if let Some(commit) = self.term_commit()? {
            for read in self.reads.values_mut() {
                read.index.get_or_insert(commit);
            }
        }
        self.apply()?;
        self.resign_if_removed();
        Ok(())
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

/// A whole cluster of Raft nodes on the simulated network, for tests.
/// One [`RaftCluster::tick`] ticks every live node, then delivers every
/// ready message (and the replies it causes) before simulated time moves.
///
/// Nodes run on [`MemStorage`] by default. [`RaftCluster::on_disk`] runs
/// them on [`DiskStorage`], where a restart reopens the node's directory.
pub struct RaftCluster<S: Storage = MemStorage> {
    nodes: Vec<Raft<S>>,
    down: BTreeSet<NodeId>,
    net: SimNetwork<RaftMessage>,
    seed: u64,
    read_check: ReadCheck,
}

impl RaftCluster {
    /// Nodes `1..=size` on fresh memory stores, each seeded from `seed`
    /// and its own id.
    pub fn new(size: usize, seed: u64) -> Self {
        let stores = (0..size).map(|_| MemStorage::default()).collect();
        Self::with_stores(stores, seed).expect("memory storage")
    }
}

impl RaftCluster<DiskStorage> {
    /// Nodes `1..=size`, each keeping its state in `dir/n<id>`. A directory
    /// that already holds a node's files picks up where it left off, so
    /// calling this again on the same `dir` restarts the whole cluster
    /// from disk.
    pub fn on_disk(
        dir: impl AsRef<Path>,
        size: usize,
        seed: u64,
        durability: Durability,
    ) -> Result<Self, StorageError> {
        let stores = (1..=size as u64)
            .map(|id| {
                DiskStorage::open_with(dir.as_ref().join(NodeId::new(id).to_string()), durability)
            })
            .collect::<Result<_, _>>()?;
        Self::with_stores(stores, seed)
    }
}

impl<S: Reopen> RaftCluster<S> {
    /// One node per store, with ids `1..=stores.len()` in order. Each node
    /// loads its term, vote and log from its store.
    pub fn with_stores(stores: Vec<S>, seed: u64) -> Result<Self, StorageError> {
        let ids: Vec<NodeId> = (1..=stores.len() as u64).map(NodeId::new).collect();
        let nodes = ids
            .iter()
            .zip(stores)
            .map(|(&id, store)| {
                let peers = ids.iter().copied().filter(|&p| p != id).collect();
                Raft::new(Node::open(id, store)?, peers, seed)
            })
            .collect::<Result<_, StorageError>>()?;
        Ok(Self {
            nodes,
            down: BTreeSet::new(),
            net: SimNetwork::new(seed),
            seed,
            read_check: ReadCheck::Quorum,
        })
    }

    /// Every node, crashed ones included.
    pub fn nodes(&self) -> &[Raft<S>] {
        &self.nodes
    }

    pub fn node(&self, id: NodeId) -> Option<&Raft<S>> {
        self.nodes.iter().find(|n| n.id() == id)
    }

    pub fn node_mut(&mut self, id: NodeId) -> Option<&mut Raft<S>> {
        self.nodes.iter_mut().find(|n| n.id() == id)
    }

    /// Configure drops, delay, reorder or partitions on the network.
    pub fn net_mut(&mut self) -> &mut SimNetwork<RaftMessage> {
        &mut self.net
    }

    pub fn is_down(&self, id: NodeId) -> bool {
        self.down.contains(&id)
    }

    /// Live nodes that believe they lead, with their terms.
    pub fn leaders(&self) -> Vec<(NodeId, Term)> {
        self.nodes
            .iter()
            .filter(|n| n.role() == Role::Leader && !self.is_down(n.id()))
            .map(|n| (n.id(), n.term()))
            .collect()
    }

    /// The live leader with the highest term. A partitioned old leader can
    /// still think it leads, but a newer term always wins.
    pub fn leader(&self) -> Option<NodeId> {
        self.leaders()
            .into_iter()
            .max_by_key(|&(_, term)| term)
            .map(|(id, _)| id)
    }

    /// Propose on the current leader.
    pub fn propose(&mut self, command: Command) -> Result<LogIndex, ProposeError> {
        let leader = self
            .leader()
            .ok_or(ProposeError::NotLeader { leader: None })?;
        self.propose_to(leader, command)
    }

    /// Propose on one node, leader or not.
    pub fn propose_to(&mut self, id: NodeId, command: Command) -> Result<LogIndex, ProposeError> {
        let node = self
            .node_mut(id)
            .ok_or(ProposeError::NotLeader { leader: None })?;
        let proposal = node.propose(command)?;
        for message in proposal.messages {
            self.net
                .send_cloned(message.from, message.to, message.payload);
        }
        Ok(proposal.index)
    }

    /// Start a read on one node, leader or not. See [`Raft::read_index`].
    pub fn read_index_on(&mut self, id: NodeId, read: u64) -> Result<(), ProposeError> {
        let node = self
            .node_mut(id)
            .ok_or(ProposeError::NotLeader { leader: None })?;
        for message in node.read_index(read)? {
            self.net
                .send_cloned(message.from, message.to, message.payload);
        }
        Ok(())
    }

    /// Add a node that is not a member yet. It sits on the network and
    /// ticks, but it never campaigns until a Membership entry adds it. Start
    /// that with [`RaftCluster::add_server`]. Ids must be new.
    pub fn add_node(&mut self, id: NodeId, store: S) -> Result<(), StorageError> {
        assert!(self.node(id).is_none(), "{id} is already in the cluster");
        let seed = self.seed ^ id.get();
        let mut raft = Raft::joining(Node::open(id, store)?, seed)?;
        raft.set_read_check(self.read_check);
        self.nodes.push(raft);
        Ok(())
    }

    /// Ask the current leader to add `id`, which must already be here from
    /// [`RaftCluster::add_node`]. The change finishes later, once the new
    /// node has caught up and the entry commits. See [`Raft::add_server`].
    pub fn add_server(&mut self, id: NodeId) -> Result<(), ChangeError> {
        self.change(|leader| leader.add_server(id))
    }

    /// Ask the current leader to remove `id`. See [`Raft::remove_server`].
    pub fn remove_server(&mut self, id: NodeId) -> Result<(), ChangeError> {
        self.change(|leader| leader.remove_server(id))
    }

    fn change(
        &mut self,
        start: impl FnOnce(&mut Raft<S>) -> Result<Outbox, ChangeError>,
    ) -> Result<(), ChangeError> {
        let leader = self
            .leader()
            .ok_or(ChangeError::NotLeader { leader: None })?;
        let node = self
            .node_mut(leader)
            .ok_or(ChangeError::NotLeader { leader: None })?;
        for message in start(node)? {
            self.net
                .send_cloned(message.from, message.to, message.payload);
        }
        Ok(())
    }

    /// Set how every node confirms reads, now and after restarts.
    pub fn set_read_check(&mut self, check: ReadCheck) {
        self.read_check = check;
        for node in &mut self.nodes {
            node.set_read_check(check);
        }
    }

    /// Stop a node. It stops ticking and every message to it is lost.
    pub fn crash(&mut self, id: NodeId) {
        self.down.insert(id);
    }

    /// Bring a crashed node back from its storage. Term, vote, snapshot
    /// and log survive. The commit index restarts at the snapshot, and the
    /// rest is relearned from the leader. On disk the store is closed and
    /// opened again from its directory.
    pub fn restart(&mut self, id: NodeId) {
        if !self.down.remove(&id) {
            return;
        }
        let Some(position) = self.nodes.iter().position(|n| n.id() == id) else {
            return;
        };
        let old = self.nodes.remove(position);
        let initial = old.initial_members().clone();
        let store = old.into_storage().reopen().expect("reopen storage");
        let node = Node::open(id, store).expect("load term and vote");
        let seed = self.seed ^ self.net.now();
        let mut raft = Raft::from_members(node, initial, seed).expect("load snapshot");
        raft.set_read_check(self.read_check);
        self.nodes.insert(position, raft);
    }

    pub fn tick(&mut self) {
        let mut outgoing = Vec::new();
        for node in &mut self.nodes {
            if !self.down.contains(&node.id()) {
                outgoing.extend(node.tick().expect("storage"));
            }
        }
        for message in outgoing {
            self.net
                .send_cloned(message.from, message.to, message.payload);
        }
        while let Some(message) = self.net.pop_ready() {
            if self.down.contains(&message.to) {
                continue;
            }
            let Some(node) = self.nodes.iter_mut().find(|n| n.id() == message.to) else {
                continue;
            };
            for reply in node.handle(message).expect("storage") {
                self.net.send_cloned(reply.from, reply.to, reply.payload);
            }
        }
        self.net.advance(1);
    }

    /// Tick until some live node leads or `max_ticks` pass.
    pub fn run_until_leader(&mut self, max_ticks: u64) -> Option<(NodeId, Term)> {
        for _ in 0..max_ticks {
            if let Some(id) = self.leader() {
                return self.node(id).map(|n| (id, n.term()));
            }
            self.tick();
        }
        self.leader()
            .and_then(|id| self.node(id).map(|n| (id, n.term())))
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
        Raft::new(Node::open(id(1), store).unwrap(), peers, 5).unwrap()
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
            round: 1,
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

    /// Campaign and collect votes from every peer until node 1 leads.
    fn leader(term: u64, terms: &[u64], peers: u64) -> (Raft<MemStorage>, Outbox) {
        let mut raft = node(term, terms, peers);
        raft.set_timeout(1);
        let mut out = raft.tick().unwrap();
        for peer in 2..=peers + 1 {
            if raft.role() == Role::Leader {
                break;
            }
            let reply = RequestVoteReply {
                term: raft.term(),
                granted: true,
            };
            out = raft
                .handle(Message {
                    from: id(peer),
                    to: id(1),
                    payload: RaftMessage::RequestVoteReply(reply),
                })
                .unwrap();
        }
        assert_eq!(raft.role(), Role::Leader);
        (raft, out)
    }

    fn reply(raft: &mut Raft<MemStorage>, from: u64, success: bool, index: u64) -> Outbox {
        let reply = AppendEntriesReply {
            term: raft.term(),
            success,
            match_index: LogIndex::new(if success { index } else { 0 }),
            conflict_index: LogIndex::new(if success { index + 1 } else { index }),
            round: raft.round,
        };
        raft.handle(Message {
            from: id(from),
            to: id(1),
            payload: RaftMessage::AppendEntriesReply(reply),
        })
        .unwrap()
    }

    fn appends(out: &Outbox) -> Vec<(NodeId, &AppendEntries)> {
        out.iter()
            .map(|m| match &m.payload {
                RaftMessage::AppendEntries(request) => (m.to, request),
                other => panic!("expected AppendEntries, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn a_new_leader_appends_a_noop_and_sends_it_to_every_peer() {
        let (raft, out) = leader(1, &[1], 2);
        let log = raft.log().unwrap();
        assert_eq!(
            log[1],
            Entry::new(LogIndex::new(2), Term::new(2), Command::Noop)
        );
        let sent = appends(&out);
        assert_eq!(sent.len(), 2);
        for (_, request) in sent {
            assert_eq!(request.prev_log_index, LogIndex::new(1));
            assert_eq!(request.prev_log_term, Term::new(1));
            assert_eq!(request.entries, &log[1..]);
        }
        assert_eq!(raft.next_index(id(2)), Some(LogIndex::new(2)));
        assert_eq!(raft.match_index(id(2)), Some(LogIndex::ZERO));
    }

    #[test]
    fn a_leader_heartbeats_every_interval() {
        let (mut raft, _) = leader(1, &[], 2);
        for _ in 1..HEARTBEAT_INTERVAL {
            assert!(raft.tick().unwrap().is_empty());
        }
        let out = raft.tick().unwrap();
        let targets: Vec<NodeId> = appends(&out).iter().map(|(to, _)| *to).collect();
        assert_eq!(targets, [id(2), id(3)]);
        for _ in 0..TIMEOUT_MAX * 5 {
            raft.tick().unwrap();
        }
        assert_eq!(raft.role(), Role::Leader, "leaders never time out");
    }

    #[test]
    fn followers_refuse_proposals_and_point_to_the_leader() {
        let mut raft = node(1, &[], 2);
        assert_eq!(
            raft.propose(Command::Noop).unwrap_err(),
            ProposeError::NotLeader { leader: None }
        );
        append(&mut raft, 1, (0, 0), vec![], 0);
        assert_eq!(
            raft.propose(Command::Noop).unwrap_err(),
            ProposeError::NotLeader {
                leader: Some(id(2))
            }
        );
    }

    #[test]
    fn a_rejection_moves_next_index_back_to_the_hint() {
        let (mut raft, _) = leader(2, &[1, 1, 2], 2);
        assert_eq!(raft.next_index(id(2)), Some(LogIndex::new(4)));
        let out = reply(&mut raft, 2, false, 2);
        assert_eq!(raft.next_index(id(2)), Some(LogIndex::new(2)));
        let sent = appends(&out);
        assert_eq!(sent[0].1.prev_log_index, LogIndex::new(1));
        assert_eq!(sent[0].1.entries.len(), 3);
    }

    #[test]
    fn late_replies_never_lower_match_index() {
        let (mut raft, _) = leader(1, &[1, 1], 2);
        reply(&mut raft, 2, true, 3);
        reply(&mut raft, 2, true, 1);
        assert_eq!(raft.match_index(id(2)), Some(LogIndex::new(3)));
        reply(&mut raft, 2, false, 1);
        assert_eq!(raft.next_index(id(2)), Some(LogIndex::new(4)));
    }

    #[test]
    fn a_proposal_commits_once_a_majority_stores_it() {
        let (mut raft, _) = leader(1, &[], 4);
        let proposal = raft.propose(entry(0, 0).command).unwrap();
        assert_eq!(proposal.index, LogIndex::new(2));
        assert_eq!(proposal.messages.len(), 4);
        reply(&mut raft, 2, true, 2);
        assert_eq!(
            raft.commit_index(),
            LogIndex::ZERO,
            "2 of 5 is not a majority"
        );
        reply(&mut raft, 3, true, 2);
        assert_eq!(raft.commit_index(), LogIndex::new(2));
        let applied: Vec<u64> = raft.applied().iter().map(|e| e.index.get()).collect();
        assert_eq!(applied, [1, 2], "applied in log order");
    }

    #[test]
    fn a_leader_never_commits_an_older_term_entry_by_counting_replicas() {
        // Raft paper Figure 8: index 2 is from term 2 and the leader is in
        // term 4. Even with index 2 on every node it must stay uncommitted
        // until the leader's own no-op at index 3 reaches a majority.
        let (mut raft, _) = leader(3, &[1, 2], 4);
        assert_eq!(raft.term(), Term::new(4));
        for peer in 2..=5 {
            reply(&mut raft, peer, true, 2);
        }
        assert_eq!(raft.commit_index(), LogIndex::ZERO);
        reply(&mut raft, 2, true, 3);
        assert_eq!(raft.commit_index(), LogIndex::ZERO);
        reply(&mut raft, 3, true, 3);
        assert_eq!(raft.commit_index(), LogIndex::new(3));
        assert_eq!(raft.last_applied(), LogIndex::new(3));
    }

    #[test]
    fn a_higher_term_reply_makes_the_leader_step_down() {
        let (mut raft, _) = leader(1, &[], 2);
        let reply = AppendEntriesReply {
            term: Term::new(9),
            success: false,
            match_index: LogIndex::ZERO,
            conflict_index: LogIndex::ZERO,
            round: 0,
        };
        let out = raft
            .handle(Message {
                from: id(2),
                to: id(1),
                payload: RaftMessage::AppendEntriesReply(reply),
            })
            .unwrap();
        assert!(out.is_empty());
        assert_eq!((raft.role(), raft.term()), (Role::Follower, Term::new(9)));
        assert_eq!(raft.leader(), None);
    }

    #[test]
    fn a_single_node_commits_its_own_proposals() {
        let (mut raft, _) = leader(0, &[], 0);
        let proposal = raft.propose(Command::Noop).unwrap();
        assert!(proposal.messages.is_empty());
        assert_eq!(raft.commit_index(), proposal.index);
    }

    fn snapshot_at(index: u64, term: u64) -> Snapshot {
        Snapshot {
            meta: crate::storage::SnapshotMeta {
                last_index: LogIndex::new(index),
                last_term: Term::new(term),
            },
            data: format!("state at {index}").into_bytes(),
            members: Vec::new(),
        }
    }

    fn snapshot_with(index: u64, term: u64, members: &[u64]) -> Snapshot {
        let mut snapshot = snapshot_at(index, term);
        snapshot.members = members.iter().map(|&n| id(n)).collect();
        snapshot
    }

    /// A single node leading term 1 with `n` committed puts after its no-op.
    fn applied_leader(n: u64) -> Raft<MemStorage> {
        let (mut raft, _) = leader(0, &[], 0);
        for i in 0..n {
            raft.propose(entry(i + 2, 1).command).unwrap();
        }
        assert_eq!(raft.last_applied(), LogIndex::new(n + 1));
        raft
    }

    #[test]
    fn compacting_folds_applied_entries_into_the_snapshot() {
        let mut raft = applied_leader(4);
        let tail = raft.applied()[3..].to_vec();
        raft.compact(snapshot_at(3, 1)).unwrap();
        assert_eq!(raft.snapshot_index(), LogIndex::new(3));
        assert_eq!(raft.last_applied(), LogIndex::new(5));
        assert_eq!(raft.applied(), &tail[..]);
        assert_eq!(raft.applied_entry(LogIndex::new(3)), None);
        assert_eq!(raft.applied_entry(LogIndex::new(4)), Some(&tail[0]));
        let log: Vec<u64> = raft.log().unwrap().iter().map(|e| e.index.get()).collect();
        assert_eq!(log, [4, 5]);
        assert_eq!(raft.term_at(LogIndex::new(3)).unwrap(), Term::new(1));
        assert_eq!(raft.snapshot().unwrap(), Some(snapshot_with(3, 1, &[1])));

        let index = raft.propose(Command::Noop).unwrap().index;
        assert_eq!(index, LogIndex::new(6), "indexes go on past the snapshot");
        assert_eq!(raft.last_applied(), index);
    }

    #[test]
    fn compacting_refuses_stale_unapplied_or_mismatched_snapshots() {
        let mut raft = applied_leader(3);
        assert_eq!(
            raft.compact(snapshot_at(5, 1)),
            Err(CompactError::NotApplied {
                index: LogIndex::new(5),
                last_applied: LogIndex::new(4),
            })
        );
        assert_eq!(
            raft.compact(snapshot_at(2, 7)),
            Err(CompactError::TermMismatch {
                index: LogIndex::new(2),
                log: Term::new(1),
                snapshot: Term::new(7),
            })
        );
        raft.compact(snapshot_at(4, 1)).unwrap();
        assert_eq!(
            raft.compact(snapshot_at(4, 1)),
            Err(CompactError::Stale {
                have: LogIndex::new(4),
                got: LogIndex::new(4),
            })
        );
        assert!(raft.applied().is_empty());
        assert_eq!(raft.log().unwrap(), []);
    }

    #[test]
    fn a_node_opened_from_a_snapshot_counts_it_as_committed() {
        let raft = applied_leader(4);
        let mut store = raft.into_storage();
        store.save_snapshot(snapshot_at(3, 1)).unwrap();
        let raft = Raft::new(Node::open(id(1), store).unwrap(), vec![id(2)], 9).unwrap();
        assert_eq!(raft.role(), Role::Follower);
        assert_eq!(raft.snapshot_index(), LogIndex::new(3));
        assert_eq!(raft.commit_index(), LogIndex::new(3));
        assert_eq!(raft.last_applied(), LogIndex::new(3));
        assert!(raft.applied().is_empty());
        let log: Vec<u64> = raft.log().unwrap().iter().map(|e| e.index.get()).collect();
        assert_eq!(log, [4, 5], "the tail after the snapshot stays");
    }

    fn install(raft: &mut Raft<MemStorage>, term: u64, snapshot: Snapshot) -> InstallSnapshotReply {
        let request = InstallSnapshot {
            term: Term::new(term),
            leader_id: id(2),
            snapshot,
            round: 1,
        };
        let out = raft
            .handle(Message {
                from: id(2),
                to: id(1),
                payload: RaftMessage::InstallSnapshot(request),
            })
            .unwrap();
        match out.as_slice() {
            [
                Message {
                    to,
                    payload: RaftMessage::InstallSnapshotReply(reply),
                    ..
                },
            ] if *to == id(2) => *reply,
            other => panic!("expected one snapshot reply to n2, got {other:?}"),
        }
    }

    fn indexes(raft: &Raft<MemStorage>) -> Vec<u64> {
        raft.log().unwrap().iter().map(|e| e.index.get()).collect()
    }

    #[test]
    fn a_leader_sends_its_snapshot_to_a_follower_behind_it() {
        let (mut raft, _) = leader(1, &[1, 1, 1], 2);
        reply(&mut raft, 2, true, 4);
        assert_eq!(raft.last_applied(), LogIndex::new(4));
        raft.compact(snapshot_at(3, 1)).unwrap();

        let out = reply(&mut raft, 3, false, 1);
        let [
            Message {
                to,
                payload: RaftMessage::InstallSnapshot(request),
                ..
            },
        ] = out.as_slice()
        else {
            panic!("expected a snapshot, got {out:?}");
        };
        assert_eq!(*to, id(3));
        assert_eq!(request.term, raft.term());
        assert_eq!(request.leader_id, id(1));
        assert_eq!(request.snapshot, snapshot_with(3, 1, &[1, 2, 3]));

        let done = InstallSnapshotReply {
            term: raft.term(),
            match_index: LogIndex::new(3),
            round: raft.round,
        };
        let out = raft
            .handle(Message {
                from: id(3),
                to: id(1),
                payload: RaftMessage::InstallSnapshotReply(done),
            })
            .unwrap();
        assert_eq!(raft.match_index(id(3)), Some(LogIndex::new(3)));
        let sent = appends(&out);
        assert_eq!(sent[0].1.prev_log_index, LogIndex::new(3));
        assert_eq!(sent[0].1.prev_log_term, Term::new(1));
        assert_eq!(indexes_of(&sent[0].1.entries), [4]);
        reply(&mut raft, 3, true, 4);
        assert_eq!(raft.match_index(id(3)), Some(LogIndex::new(4)));
    }

    fn indexes_of(entries: &[Entry]) -> Vec<u64> {
        entries.iter().map(|e| e.index.get()).collect()
    }

    #[test]
    fn a_follower_installs_a_snapshot_past_its_log_and_appends_after_it() {
        let mut raft = node(1, &[1, 1], 2);
        let reply = install(&mut raft, 2, snapshot_at(5, 2));
        assert_eq!(reply.term, Term::new(2));
        assert_eq!(reply.match_index, LogIndex::new(5));
        assert_eq!(raft.leader(), Some(id(2)));
        assert_eq!(raft.snapshot().unwrap(), Some(snapshot_at(5, 2)));
        assert_eq!(raft.commit_index(), LogIndex::new(5));
        assert_eq!(raft.last_applied(), LogIndex::new(5));
        assert!(indexes(&raft).is_empty(), "the old log disagreed");

        let ok = append(&mut raft, 2, (5, 2), vec![entry(6, 2)], 6);
        assert!(ok.success);
        assert_eq!(indexes(&raft), [6]);
        assert_eq!(raft.applied(), &[entry(6, 2)]);
        assert_eq!(raft.last_applied(), LogIndex::new(6));
    }

    #[test]
    fn a_snapshot_that_agrees_with_the_log_keeps_the_tail() {
        let mut raft = node(2, &[1, 1, 2, 2], 2);
        install(&mut raft, 2, snapshot_at(2, 1));
        assert_eq!(indexes(&raft), [3, 4]);
        assert_eq!(raft.commit_index(), LogIndex::new(2));
        let reply = append(&mut raft, 2, (4, 2), vec![], 4);
        assert!(reply.success);
        assert_eq!(raft.last_applied(), LogIndex::new(4));
        assert_eq!(indexes_of(raft.applied()), [3, 4]);
    }

    #[test]
    fn stale_duplicate_and_old_term_snapshots_change_nothing() {
        let mut raft = node(3, &[1, 1, 2], 2);
        let refused = install(&mut raft, 2, snapshot_at(9, 2));
        assert_eq!(refused.term, Term::new(3));
        assert_eq!(refused.match_index, LogIndex::ZERO);
        assert_eq!(raft.snapshot().unwrap(), None);
        assert_eq!(raft.leader(), None);

        install(&mut raft, 3, snapshot_at(5, 3));
        let duplicate = install(&mut raft, 3, snapshot_at(5, 3));
        assert_eq!(duplicate.match_index, LogIndex::new(5));
        let older = install(&mut raft, 3, snapshot_at(4, 3));
        assert_eq!(older.match_index, LogIndex::new(4));
        assert_eq!(raft.snapshot().unwrap(), Some(snapshot_at(5, 3)));
        assert_eq!(raft.commit_index(), LogIndex::new(5));

        let mut raft = node(1, &[], 2);
        append(&mut raft, 1, (0, 0), vec![entry(1, 1), entry(2, 1)], 2);
        let covered = install(&mut raft, 1, snapshot_at(2, 1));
        assert_eq!(covered.match_index, LogIndex::new(2));
        assert_eq!(raft.snapshot().unwrap(), None, "already committed that far");
        assert_eq!(indexes_of(raft.applied()), [1, 2]);
    }

    #[test]
    fn appends_that_start_inside_the_snapshot_skip_ahead_to_it() {
        let mut raft = node(2, &[], 2);
        install(&mut raft, 2, snapshot_at(5, 2));
        let late = append(&mut raft, 2, (2, 1), vec![entry(3, 1)], 3);
        assert!(late.success);
        assert_eq!(late.match_index, LogIndex::new(3));
        assert!(indexes(&raft).is_empty());

        let overlap = vec![entry(4, 2), entry(5, 2), entry(6, 2)];
        let reply = append(&mut raft, 2, (3, 1), overlap, 6);
        assert!(reply.success);
        assert_eq!(reply.match_index, LogIndex::new(6));
        assert_eq!(indexes(&raft), [6]);
        assert_eq!(raft.commit_index(), LogIndex::new(6));
    }

    #[test]
    fn a_vote_after_compaction_compares_against_the_snapshot_term() {
        let mut raft = node(2, &[], 2);
        install(&mut raft, 2, snapshot_at(5, 2));
        // Vote requests are only heard once the leader has been quiet for
        // a full election timeout.
        raft.set_timeout(TIMEOUT_MAX * 2);
        for _ in 0..TIMEOUT_MIN {
            raft.tick().unwrap();
        }
        let ask = |raft: &mut Raft<MemStorage>, index: u64, term: u64| {
            let request = RequestVote {
                term: Term::new(3),
                candidate: id(3),
                last_log_index: LogIndex::new(index),
                last_log_term: Term::new(term),
            };
            let out = raft
                .handle(Message {
                    from: id(3),
                    to: id(1),
                    payload: RaftMessage::RequestVote(request),
                })
                .unwrap();
            matches!(
                out.as_slice(),
                [Message {
                    payload: RaftMessage::RequestVoteReply(RequestVoteReply { granted: true, .. }),
                    ..
                }]
            )
        };
        assert!(!ask(&mut raft, 4, 2), "shorter log in the same term");
        assert!(!ask(&mut raft, 9, 1), "older last term");
        assert!(ask(&mut raft, 5, 2), "as fresh as the snapshot");
    }

    /// A reply from `from` to send round `round`, matching the whole log.
    fn answer_round(raft: &mut Raft<MemStorage>, from: u64, round: u64, matched: u64) {
        let reply = AppendEntriesReply {
            term: raft.term(),
            success: true,
            match_index: LogIndex::new(matched),
            conflict_index: LogIndex::new(matched + 1),
            round,
        };
        raft.handle(Message {
            from: id(from),
            to: id(1),
            payload: RaftMessage::AppendEntriesReply(reply),
        })
        .unwrap();
    }

    #[test]
    fn a_read_waits_for_a_majority_to_answer_a_round_sent_after_it() {
        let (mut raft, _) = leader(1, &[], 2);
        reply(&mut raft, 2, true, 1);
        assert_eq!(raft.commit_index(), LogIndex::new(1));
        let before = raft.round;
        let out = raft.read_index(7).unwrap();
        let sent = appends(&out);
        assert_eq!(sent.len(), 2, "a read sends a fresh round to every peer");
        assert!(sent.iter().all(|(_, r)| r.round == before + 1));
        assert_eq!(raft.read_state(7), ReadState::Pending);
        answer_round(&mut raft, 3, before, 1);
        assert_eq!(raft.read_state(7), ReadState::Pending, "an older round");
        answer_round(&mut raft, 2, before + 1, 1);
        assert_eq!(raft.read_state(7), ReadState::Ready(LogIndex::new(1)));
        assert_eq!(raft.log().unwrap().len(), 1, "reads add nothing to the log");
        raft.finish_read(7);
        assert_eq!(raft.read_state(7), ReadState::Failed);
        assert_eq!(raft.pending_reads(), 0);
    }

    #[test]
    fn a_new_leader_reads_only_after_committing_in_its_term() {
        let (mut raft, _) = leader(1, &[1], 2);
        assert_eq!(raft.commit_index(), LogIndex::ZERO);
        raft.read_index(1).unwrap();
        let round = raft.round;
        answer_round(&mut raft, 2, round, 1);
        answer_round(&mut raft, 3, round, 1);
        assert_eq!(raft.commit_index(), LogIndex::ZERO);
        assert_eq!(
            raft.read_state(1),
            ReadState::Pending,
            "confirmed, but the no-op has not committed"
        );
        answer_round(&mut raft, 2, round, 2);
        assert_eq!(raft.commit_index(), LogIndex::new(2));
        assert_eq!(raft.read_state(1), ReadState::Ready(LogIndex::new(2)));
    }

    #[test]
    fn reads_fail_when_the_leader_steps_down() {
        let (mut raft, _) = leader(1, &[], 2);
        reply(&mut raft, 2, true, 1);
        raft.read_index(1).unwrap();
        assert_eq!(raft.read_state(9), ReadState::Failed, "never started");
        let newer = AppendEntriesReply {
            term: Term::new(5),
            success: false,
            match_index: LogIndex::ZERO,
            conflict_index: LogIndex::ZERO,
            round: raft.round,
        };
        raft.handle(Message {
            from: id(3),
            to: id(1),
            payload: RaftMessage::AppendEntriesReply(newer),
        })
        .unwrap();
        assert_eq!(raft.role(), Role::Follower);
        assert_eq!(raft.read_state(1), ReadState::Failed);
        assert_eq!(raft.pending_reads(), 0);
        assert_eq!(
            raft.read_index(2).unwrap_err(),
            ProposeError::NotLeader { leader: None }
        );
    }

    #[test]
    fn a_single_node_reads_at_once() {
        let (mut raft, _) = leader(0, &[], 0);
        assert!(raft.read_index(3).unwrap().is_empty());
        assert_eq!(raft.read_state(3), ReadState::Ready(LogIndex::new(1)));
    }

    #[test]
    fn skipping_the_quorum_answers_without_any_reply() {
        let (mut raft, _) = leader(1, &[], 2);
        reply(&mut raft, 2, true, 1);
        raft.read_index(1).unwrap();
        assert_eq!(raft.read_state(1), ReadState::Pending);
        raft.set_read_check(ReadCheck::SkipQuorum);
        assert_eq!(raft.read_state(1), ReadState::Ready(LogIndex::new(1)));
    }

    #[test]
    fn followers_echo_the_round_they_answer() {
        let mut raft = node(1, &[], 2);
        assert_eq!(append(&mut raft, 1, (0, 0), vec![], 0).round, 1);
        assert_eq!(append(&mut raft, 1, (5, 1), vec![], 0).round, 1);
        let snapshot = snapshot_at(3, 1);
        assert_eq!(install(&mut raft, 1, snapshot).round, 1);
    }

    fn config_entry(index: u64, term: u64, members: &[u64]) -> Entry {
        let members = members.iter().map(|&n| id(n)).collect();
        Entry::new(
            LogIndex::new(index),
            Term::new(term),
            Command::Membership { members },
        )
    }

    fn ids(members: &BTreeSet<NodeId>) -> Vec<u64> {
        members.iter().map(|m| m.get()).collect()
    }

    #[test]
    fn a_new_node_starts_with_itself_and_its_peers() {
        let raft = node(0, &[], 2);
        assert_eq!(ids(raft.members()), [1, 2, 3]);
        assert_eq!(raft.peers(), [id(2), id(3)]);
        assert!(raft.is_member());
        assert_eq!(raft.config_index(), LogIndex::ZERO);
    }

    #[test]
    fn the_latest_membership_entry_in_the_log_sets_the_members() {
        let mut store = MemStorage::default();
        store
            .append(&[
                entry(1, 1),
                config_entry(2, 1, &[1, 2, 3, 4]),
                entry(3, 1),
                config_entry(4, 1, &[1, 2, 4]),
            ])
            .unwrap();
        let raft = Raft::new(Node::open(id(1), store).unwrap(), vec![id(2), id(3)], 1).unwrap();
        assert_eq!(ids(raft.members()), [1, 2, 4]);
        assert_eq!(raft.peers(), [id(2), id(4)]);
        assert_eq!(raft.config_index(), LogIndex::new(4));
        assert_eq!(ids(raft.initial_members()), [1, 2, 3]);
    }

    #[test]
    fn a_snapshot_carries_the_members_past_the_entries_it_replaced() {
        let mut store = MemStorage::default();
        store.append(&[entry(1, 1), entry(2, 1)]).unwrap();
        let mut snapshot = snapshot_at(2, 1);
        snapshot.members = vec![id(1), id(5)];
        store.save_snapshot(snapshot).unwrap();
        let raft = Raft::new(Node::open(id(1), store).unwrap(), vec![id(2), id(3)], 1).unwrap();
        assert_eq!(ids(raft.members()), [1, 5]);
        assert_eq!(raft.config_index(), LogIndex::ZERO);
    }

    #[test]
    fn a_joining_node_has_no_members_and_never_campaigns() {
        let mut raft = Raft::joining(Node::open(id(4), MemStorage::default()).unwrap(), 3).unwrap();
        assert!(raft.members().is_empty());
        assert!(!raft.is_member());
        for _ in 0..(TIMEOUT_MAX * 3) {
            assert!(raft.tick().unwrap().is_empty());
        }
        assert_eq!(raft.term(), Term::ZERO);
        assert_eq!(raft.role(), Role::Follower);
    }

    #[test]
    fn the_leader_counts_votes_and_acks_from_members_only() {
        let mut store = MemStorage::default();
        store.append(&[config_entry(1, 1, &[1, 2, 3])]).unwrap();
        let mut raft = Raft::new(Node::open(id(1), store).unwrap(), vec![id(2), id(3)], 1).unwrap();
        raft.set_timeout(1);
        raft.tick().unwrap();
        assert_eq!(raft.role(), Role::Candidate);
        let grant = |raft: &mut Raft<MemStorage>, from: u64| {
            let reply = RequestVoteReply {
                term: raft.term(),
                granted: true,
            };
            raft.handle(Message {
                from: id(from),
                to: id(1),
                payload: RaftMessage::RequestVoteReply(reply),
            })
            .unwrap();
        };
        grant(&mut raft, 9);
        assert_eq!(raft.role(), Role::Candidate, "n9 is not a member");
        grant(&mut raft, 3);
        assert_eq!(raft.role(), Role::Leader);
    }

    fn members_of(raft: &Raft<MemStorage>) -> Vec<u64> {
        ids(raft.members())
    }

    /// A leader of nodes 1 to 3 whose no-op is committed.
    fn settled_leader() -> Raft<MemStorage> {
        let (mut raft, _) = leader(0, &[], 2);
        reply(&mut raft, 2, true, 1);
        assert_eq!(raft.commit_index(), LogIndex::new(1));
        raft
    }

    #[test]
    fn a_new_node_catches_up_as_a_learner_before_it_votes() {
        let mut raft = settled_leader();
        let out = raft.add_server(id(4)).unwrap();
        assert_eq!(out.len(), 1, "only the new node hears about it first");
        assert_eq!(out[0].to, id(4));
        assert_eq!(raft.catching_up(), Some(id(4)));
        assert_eq!(members_of(&raft), [1, 2, 3], "it does not vote yet");
        assert_eq!(raft.log().unwrap().len(), 1, "nothing appended yet");

        let out = reply(&mut raft, 4, true, 1);
        assert_eq!(raft.catching_up(), None);
        assert_eq!(members_of(&raft), [1, 2, 3, 4]);
        assert_eq!(raft.config_index(), LogIndex::new(2));
        let sent: Vec<NodeId> = appends(&out).iter().map(|(to, _)| *to).collect();
        assert_eq!(sent, [id(2), id(3), id(4)]);
        assert_eq!(
            raft.log().unwrap()[1].command,
            Command::Membership {
                members: vec![id(1), id(2), id(3), id(4)]
            }
        );
        assert_eq!(raft.commit_index(), LogIndex::new(1), "needs 3 of 4");
        reply(&mut raft, 2, true, 2);
        assert_eq!(raft.commit_index(), LogIndex::new(1), "n4 only has entry 1");
        reply(&mut raft, 3, true, 2);
        assert_eq!(raft.commit_index(), LogIndex::new(2));
    }

    #[test]
    fn a_learner_that_is_behind_gets_the_log_before_it_is_added() {
        let mut raft = settled_leader();
        raft.add_server(id(4)).unwrap();
        let out = reply(&mut raft, 4, false, 1);
        assert_eq!(appends(&out).len(), 1);
        assert_eq!(raft.catching_up(), Some(id(4)), "still behind");
        reply(&mut raft, 4, true, 1);
        assert_eq!(raft.catching_up(), None);
    }

    #[test]
    fn one_change_runs_at_a_time() {
        let mut raft = settled_leader();
        raft.add_server(id(4)).unwrap();
        assert_eq!(raft.add_server(id(5)).unwrap_err(), ChangeError::Busy);
        assert_eq!(raft.remove_server(id(3)).unwrap_err(), ChangeError::Busy);
        reply(&mut raft, 4, true, 1);
        assert_eq!(raft.add_server(id(5)).unwrap_err(), ChangeError::Busy);
        assert_eq!(raft.remove_server(id(3)).unwrap_err(), ChangeError::Busy);
        reply(&mut raft, 2, true, 2);
        reply(&mut raft, 3, true, 2);
        let out = raft.remove_server(id(3)).unwrap();
        assert_eq!(members_of(&raft), [1, 2, 4]);
        let sent: Vec<NodeId> = appends(&out).iter().map(|(to, _)| *to).collect();
        assert_eq!(sent, [id(2), id(4)], "the removed node is not sent to");
    }

    #[test]
    fn a_new_leader_commits_an_entry_of_its_term_before_changing_members() {
        let (mut raft, _) = leader(0, &[], 2);
        assert_eq!(raft.commit_index(), LogIndex::ZERO);
        assert_eq!(raft.add_server(id(4)).unwrap_err(), ChangeError::Busy);
        assert_eq!(raft.remove_server(id(3)).unwrap_err(), ChangeError::Busy);
        reply(&mut raft, 2, true, 1);
        raft.remove_server(id(3)).unwrap();
    }

    #[test]
    fn an_uncommitted_change_from_an_older_leader_blocks_the_next() {
        let mut store = MemStorage::default();
        store.append(&[config_entry(1, 1, &[1, 2])]).unwrap();
        store
            .save_hard_state(HardState {
                term: Term::new(1),
                voted_for: None,
            })
            .unwrap();
        let mut raft = Raft::new(Node::open(id(1), store).unwrap(), vec![id(2)], 5).unwrap();
        raft.set_timeout(1);
        raft.tick().unwrap();
        let granted = RequestVoteReply {
            term: raft.term(),
            granted: true,
        };
        raft.handle(Message {
            from: id(2),
            to: id(1),
            payload: RaftMessage::RequestVoteReply(granted),
        })
        .unwrap();
        assert_eq!(raft.role(), Role::Leader);
        assert_eq!(raft.add_server(id(3)).unwrap_err(), ChangeError::Busy);
        reply(&mut raft, 2, true, 2);
        assert_eq!(raft.commit_index(), LogIndex::new(2));
        raft.add_server(id(3)).unwrap();
    }

    #[test]
    fn changes_are_checked_before_anything_is_appended() {
        let mut raft = settled_leader();
        assert_eq!(
            raft.add_server(id(2)).unwrap_err(),
            ChangeError::AlreadyMember(id(2))
        );
        assert_eq!(
            raft.remove_server(id(9)).unwrap_err(),
            ChangeError::NotMember(id(9))
        );
        assert_eq!(raft.log().unwrap().len(), 1);
        let mut follower = node(1, &[1], 2);
        assert_eq!(
            follower.add_server(id(4)).unwrap_err(),
            ChangeError::NotLeader { leader: None }
        );
        assert_eq!(
            follower.remove_server(id(2)).unwrap_err(),
            ChangeError::NotLeader { leader: None }
        );
        let (mut alone, _) = leader(0, &[], 0);
        assert_eq!(
            alone.remove_server(id(1)).unwrap_err(),
            ChangeError::LastMember
        );
    }

    #[test]
    fn the_membership_command_cannot_be_proposed_directly() {
        let mut raft = settled_leader();
        let command = Command::Membership {
            members: vec![id(1)],
        };
        assert_eq!(raft.propose(command).unwrap_err(), ProposeError::Membership);
        assert_eq!(members_of(&raft), [1, 2, 3]);
    }

    #[test]
    fn removing_a_node_shrinks_the_majority_at_once() {
        let mut raft = settled_leader();
        raft.remove_server(id(3)).unwrap();
        assert_eq!(members_of(&raft), [1, 2]);
        assert_eq!(raft.commit_index(), LogIndex::new(1));
        reply(&mut raft, 3, true, 2);
        assert_eq!(raft.commit_index(), LogIndex::new(1), "n3 no longer counts");
        reply(&mut raft, 2, true, 2);
        assert_eq!(raft.commit_index(), LogIndex::new(2));
        assert_eq!(raft.role(), Role::Leader);
    }

    #[test]
    fn a_leader_that_removes_itself_steps_down_after_the_commit() {
        let mut raft = settled_leader();
        let out = raft.remove_server(id(1)).unwrap();
        assert_eq!(members_of(&raft), [2, 3]);
        assert!(!raft.is_member());
        assert_eq!(appends(&out).len(), 2);
        assert_eq!(raft.role(), Role::Leader);
        reply(&mut raft, 2, true, 2);
        assert_eq!(
            raft.commit_index(),
            LogIndex::new(1),
            "needs both n2 and n3"
        );
        assert_eq!(raft.role(), Role::Leader);
        reply(&mut raft, 3, true, 2);
        assert_eq!(raft.commit_index(), LogIndex::new(2));
        assert_eq!(raft.role(), Role::Follower);
        assert_eq!(raft.leader(), None);
        for _ in 0..(TIMEOUT_MAX * 3) {
            assert!(
                raft.tick().unwrap().is_empty(),
                "a removed node stays quiet"
            );
        }
        assert_eq!(raft.term(), Term::new(1));
    }

    #[test]
    fn a_new_node_that_stops_answering_is_dropped() {
        let mut raft = settled_leader();
        raft.add_server(id(4)).unwrap();
        for _ in 0..CATCH_UP_TIMEOUT {
            assert_eq!(raft.catching_up(), Some(id(4)));
            raft.tick().unwrap();
        }
        assert_eq!(raft.catching_up(), None);
        assert_eq!(raft.next_index(id(4)), None);
        assert_eq!(members_of(&raft), [1, 2, 3]);
        raft.add_server(id(5)).unwrap();
    }

    fn request_vote(raft: &mut Raft<MemStorage>, term: u64) -> RequestVoteReply {
        let request = RequestVote {
            term: Term::new(term),
            candidate: id(3),
            last_log_index: LogIndex::new(9),
            last_log_term: Term::new(9),
        };
        let out = raft
            .handle(Message {
                from: id(3),
                to: id(1),
                payload: RaftMessage::RequestVote(request),
            })
            .unwrap();
        match out.as_slice() {
            [
                Message {
                    payload: RaftMessage::RequestVoteReply(reply),
                    ..
                },
            ] => *reply,
            other => panic!("expected one vote reply, got {other:?}"),
        }
    }

    #[test]
    fn a_follower_switches_configuration_when_the_entry_is_appended() {
        let mut raft = node(1, &[1], 2);
        let new = vec![config_entry(2, 1, &[1, 2, 3, 4])];
        assert!(append(&mut raft, 1, (1, 1), new, 0).success);
        assert_eq!(members_of(&raft), [1, 2, 3, 4]);
        assert_eq!(raft.config_index(), LogIndex::new(2));
        assert_eq!(raft.commit_index(), LogIndex::ZERO, "not committed yet");
        assert_eq!(raft.peers(), [id(2), id(3), id(4)]);
    }

    #[test]
    fn a_configuration_that_is_cut_from_the_log_is_undone() {
        let mut raft = node(1, &[1], 2);
        append(&mut raft, 1, (1, 1), vec![config_entry(2, 1, &[1, 2])], 0);
        assert_eq!(members_of(&raft), [1, 2]);
        let reply = append(&mut raft, 2, (1, 1), vec![entry(2, 2)], 0);
        assert!(reply.success);
        assert_eq!(members_of(&raft), [1, 2, 3], "back to the starting list");
        assert_eq!(raft.config_index(), LogIndex::ZERO);
    }

    #[test]
    fn a_snapshot_brings_the_members_with_it() {
        let mut raft = Raft::joining(Node::open(id(4), MemStorage::default()).unwrap(), 3).unwrap();
        let request = InstallSnapshot {
            term: Term::new(2),
            leader_id: id(2),
            snapshot: snapshot_with(5, 2, &[1, 2, 4]),
            round: 1,
        };
        raft.handle(Message {
            from: id(2),
            to: id(4),
            payload: RaftMessage::InstallSnapshot(request),
        })
        .unwrap();
        assert_eq!(members_of(&raft), [1, 2, 4]);
        assert!(raft.is_member());
    }

    #[test]
    fn compacting_saves_the_members_and_a_restart_keeps_them() {
        let mut raft = settled_leader();
        raft.remove_server(id(3)).unwrap();
        reply(&mut raft, 2, true, 2);
        raft.propose(Command::Noop).unwrap();
        reply(&mut raft, 2, true, 3);
        assert_eq!(raft.last_applied(), LogIndex::new(3));
        raft.compact(snapshot_at(1, 1)).unwrap();
        assert_eq!(
            raft.snapshot().unwrap(),
            Some(snapshot_with(1, 1, &[1, 2, 3]))
        );
        raft.compact(snapshot_at(3, 1)).unwrap();
        assert_eq!(raft.snapshot().unwrap(), Some(snapshot_with(3, 1, &[1, 2])));
        assert_eq!(members_of(&raft), [1, 2]);

        let store = raft.into_storage();
        let raft = Raft::new(Node::open(id(1), store).unwrap(), vec![id(2), id(3)], 9).unwrap();
        assert_eq!(
            members_of(&raft),
            [1, 2],
            "the snapshot wins over the starting list"
        );
        assert_eq!(ids(raft.initial_members()), [1, 2, 3]);
    }

    #[test]
    fn a_node_with_a_working_leader_ignores_vote_requests() {
        let mut raft = node(1, &[1], 2);
        append(&mut raft, 1, (1, 1), vec![], 0);
        let reply = request_vote(&mut raft, 5);
        assert!(!reply.granted);
        assert_eq!(reply.term, Term::new(1));
        assert_eq!(raft.term(), Term::new(1), "the term is not taken either");
        assert_eq!(raft.leader(), Some(id(2)));

        raft.set_timeout(TIMEOUT_MAX * 2);
        for _ in 0..TIMEOUT_MIN {
            raft.tick().unwrap();
        }
        let reply = request_vote(&mut raft, 5);
        assert!(reply.granted, "the leader has been quiet for too long");
        assert_eq!(raft.term(), Term::new(5));
    }

    #[test]
    fn a_leader_ignores_vote_requests_too() {
        let mut raft = settled_leader();
        let reply = request_vote(&mut raft, 5);
        assert!(!reply.granted);
        assert_eq!(raft.role(), Role::Leader);
        assert_eq!(raft.term(), Term::new(1));
    }
}
