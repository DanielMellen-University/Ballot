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

## License

MIT
