//! Real TCP transport for Raft nodes.
//!
//! - [`frame`] cuts a byte stream into length-prefixed frames.
//! - [`cli`] parses the command-line arguments of the programs.
//! - [`client`] is the client that finds the leader over TCP.
//! - [`clock`] turns wall-clock time into Raft ticks.
//! - [`node`] runs a Raft node against real time and sockets.
//! - [`transport`] listens for connections and delivers what they send.
//! - [`wire`] encodes Raft messages as bytes.

pub mod cli;
pub mod client;
pub mod clock;
pub mod frame;
pub mod node;
pub mod transport;
pub mod wire;
