//! Real TCP transport for Raft nodes.
//!
//! - [`frame`] cuts a byte stream into length-prefixed frames.
//! - [`clock`] turns wall-clock time into Raft ticks.
//! - [`wire`] encodes Raft messages as bytes.

pub mod clock;
pub mod frame;
pub mod wire;
