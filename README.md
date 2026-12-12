# Ballot

**Status: in development.**

Ballot is a key-value store written in Rust that runs several copies on different machines and keeps them in sync with the Raft consensus algorithm. A write only counts once a majority of nodes has it, so the store keeps working if one machine dies or the network drops messages. Tests run on a simulated network with a fixed random seed, and real TCP is there for demos across two machines.

- [DESIGN.md](DESIGN.md) explains the locked decisions and how Raft works here.
- [ROADMAP.md](ROADMAP.md) lists the milestones.
- [BACKLOG.md](BACKLOG.md) is the ranked list of features to build.

## Build and test

```sh
cargo build
cargo test
```

## Raft roles and terms

`ballot::consensus::Node` starts as a follower and loads the saved term and
vote from its storage backend. A new campaign increments the term and
persists a self-vote before making the node a candidate. An observed
higher term is saved before any candidate or leader steps down, and
clears the old vote. Stale terms do not affect the role or vote.

`confirm_campaign` accepts only the node's current candidate term. The
caller is responsible for verifying a quorum first; this module does not
implement network messages, elections, replication or leader timers.

## Deterministic network simulator

`ballot::sim_network::SimNetwork` takes owned messages with sender and
receiver IDs. Drive it from a test: `send` queues a message, `advance`
moves simulated time, and `pop_ready` delivers one due message at a time.
A healthy network delivers immediately in send order. Pass a seed to
reproduce the same loss, delay and delivery order for the same operations.

Tests can set a loss rate, add random delay, shuffle equal-tick deliveries,
or block links in either direction. Partition changes affect messages sent
or polled while their link is blocked. Pending messages on a blocked link
are dropped when polled; healing it does not replay messages already lost.

This transport uses no sockets, threads or wall clock. Raft timers,
elections and TCP are separate work.

## License

MIT
