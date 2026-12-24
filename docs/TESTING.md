# Testing Ballot

[Back to Ballot](../README.md).

## Chaos tests

`tests/chaos` runs the Raft nodes through random faults on the simulated network and checks Raft's safety rules after every tick: election safety, log matching, leader completeness, state machine safety, terms that never go down, one vote per term, and leaders that only append. Each seed combines partitions, lost, delayed, reordered and duplicated messages, crashes and restarts, membership changes, snapshots and client writes. At the end the network heals and every member must hold the same committed log.

The seeds are fixed in `tests/chaos/suites.rs`, so a green run always means the same seeds passed. A failure prints the seed, the backend, the tick, the rule and the last faults, plus the command that replays it:

```sh
CHAOS_SEED=2017 cargo test --test chaos memory_five -- --nocapture
CHAOS_SEEDS=5000..5200 cargo test --test chaos memory_five
```

The default suites take about 15 seconds in a debug build. A longer run over fresh seeds is ignored by default:

```sh
cargo test --release --features bedrock --test chaos -- --ignored --nocapture
```

## What the default checks cover

- `cargo test --locked` runs normal tests. The fixed chaos seeds exercise
  crash and network faults, membership changes, and agreement after healing.
- `cargo test --locked --features bedrock` exercises the alternate storage
  adapter in addition to the usual cases. The workflow also checks formatting
  and lints both feature configurations.
- `tests/tcp_cluster.rs` starts real processes on loopback with OS-assigned
  ports and exercises failover. The namespace rehearsal can skip when Linux
  network namespace tooling is unavailable; a green suite is not proof
  that rehearsal ran on every host.
- The documented demo is a small repeatable smoke, not a throughput test or
  an exhaustive distributed-systems safety proof.
