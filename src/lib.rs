//! Ballot is a distributed key-value store written in Rust that uses Raft.
//!
//! - [`types`] has the numbers Raft works with: terms, log indexes and node ids.
//! - [`log`] has log entries and the commands they carry.
//! - [`storage`] has the trait a node saves everything through, an
//!   in-memory backend, a disk backend a node can restart from and, with
//!   the `bedrock` feature, a backend on Bedrock's raft log.
//! - [`consensus`] has roles and term changes.
//! - [`election`] has RequestVote and an election-only cluster.
//! - [`raft`] has the full node with log replication, snapshots, ReadIndex
//!   reads, membership changes and its cluster.
//! - [`kv`] has the key-value state machine, client sessions and the client
//!   that finds the leader.
//! - [`net`] has the TCP transport, wire encoding and node driver that run
//!   Raft across real processes.
//! - [`sim_network`] is the seeded in-process network the tests run on.
//!
//! See `DESIGN.md` for the design decisions, `ROADMAP.md` for the milestones
//! and `CHANGELOG.md` for the release history.

pub mod consensus;
pub mod election;
pub mod kv;
pub mod log;
pub mod net;
pub mod raft;
pub mod scenario;
pub mod sim_network;
pub mod storage;
pub mod types;

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_is_not_empty() {
        assert!(!version().is_empty());
    }
}
