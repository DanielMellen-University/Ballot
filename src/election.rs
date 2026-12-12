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
