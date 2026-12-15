//! Chaos tests: many seeds of random faults against the Raft nodes, with the
//! safety rules checked after every tick.
//!
//! Each seed builds a cluster and drives it through rounds of partitions,
//! lost, delayed, reordered and duplicated messages, crashes and restarts,
//! membership changes, snapshots and client writes. Everything random comes
//! from the seed, so a failing seed replays the same run.

mod backend;
mod checker;
#[path = "../common/mod.rs"]
mod common;
mod plan;
mod rng;
mod run;
mod seeds;
mod suites;
mod view;
mod world;
