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
