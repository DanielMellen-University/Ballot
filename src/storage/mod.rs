//! The storage trait every Raft node writes through.
//!
//! Raft only needs a few things to survive: the current term, who the node
//! voted for, the log, the latest snapshot and the key-value data. This
//! module puts all of that behind one trait so the node code never knows
//! which backend it runs on. [`MemStorage`] keeps everything in memory for
//! tests. Bedrock will implement the same trait later.

mod error;
mod memory;

pub use error::StorageError;
pub use memory::MemStorage;

use crate::types::{NodeId, Term};

/// Result type for storage calls.
pub type Result<T> = std::result::Result<T, StorageError>;

/// The term and vote a node must save before it replies to anyone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HardState {
    /// The latest term this node has seen.
    pub term: Term,
    /// Who this node voted for in `term`, if anyone.
    pub voted_for: Option<NodeId>,
}

/// Everything a Raft node needs to keep.
pub trait Storage {
    /// Returns the saved term and vote. A fresh store returns term zero and no vote.
    fn hard_state(&self) -> Result<HardState>;

    /// Saves the term and vote, replacing what was there.
    fn save_hard_state(&mut self, state: HardState) -> Result<()>;
}
