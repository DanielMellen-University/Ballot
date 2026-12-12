//! Ballot is a distributed key-value store written in Rust that uses Raft.
//!
//! - [`types`] has the numbers Raft works with: terms, log indexes and node ids.
//! - [`log`] has log entries and the commands they carry.
//! - [`storage`] has the trait a node saves everything through, plus an
//!   in-memory backend.
//!
//! See `DESIGN.md`, `ROADMAP.md` and `BACKLOG.md` for the plan.

pub mod consensus;
pub mod election;
pub mod log;
pub mod raft;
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
