//! Real TCP transport for Raft nodes.
//!
//! - [`frame`] cuts a byte stream into length-prefixed frames.

pub mod frame;
