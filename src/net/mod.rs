//! Real TCP transport for Raft nodes.
//!
//! - [`frame`] cuts a byte stream into length-prefixed frames.
//! - [`wire`] encodes Raft messages as bytes.

pub mod frame;
pub mod wire;
