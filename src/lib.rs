//! Ballot is a distributed key-value store written in Rust that uses Raft.
//!
//! The crate is a skeleton for now. See `DESIGN.md`, `ROADMAP.md` and
//! `BACKLOG.md` for the plan.

pub mod log;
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
