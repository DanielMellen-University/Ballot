//! Real TCP transport for Raft nodes.
//!
//! The same [`RaftMessage`](crate::raft::RaftMessage) values the simulator
//! carries go over TCP sockets, and a node runs against the wall clock.
//!
//! - [`frame`] cuts a byte stream into length-prefixed frames.
//! - [`wire`] encodes Raft messages and client requests as bytes.
//! - [`transport`] listens for connections, dials peers, reconnects and
//!   delivers what arrives to one inbox.
//! - [`clock`] turns wall-clock time into Raft ticks.
//! - [`node`] runs a Raft node and its key-value store against real time and
//!   sockets, and answers clients.
//! - [`client`] is the client that finds the leader over TCP.
//! - [`cli`] parses the command-line arguments of the programs.
//!
//! Connections carry traffic one way. A node sends to a peer on a connection
//! it dialed, and the peer's replies come back on the connection the peer
//! dialed. A message lost to a broken connection is simply a lost message,
//! which Raft already handles. Client connections ask and wait for the answer
//! on the same socket.
//!
//! The simulator path is unchanged: nothing outside this module depends on it.

pub mod cli;
pub mod client;
pub mod clock;
pub mod frame;
pub mod node;
pub mod transport;
pub mod wire;
pub mod words;
