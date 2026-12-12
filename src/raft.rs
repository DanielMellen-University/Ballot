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

use std::fmt;

use crate::election::{RequestVote, RequestVoteReply};
use crate::log::Entry;
use crate::storage::StorageError;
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
