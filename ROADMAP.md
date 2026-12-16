# Ballot roadmap

## M1. Election and replication (done)

Storage trait, simulated network, roles and terms, leader election, log replication, KV commands.

Done when a 3-node simulated cluster elects one leader and replicates writes.

## M2. Full Raft scope (done)

Persistence, snapshots, linearizable reads, membership changes.

Done when the full Raft scope passes seeded failure tests.

## M3. Real network and Bedrock storage (done)

Real TCP, two-machine demo, Bedrock storage.

Done when a write on one of two separate machines, which may be two virtual machines, is read on the other, and tests pass on Bedrock storage.

Complete. The demo passed on December 15, 2026 on two virtual machines at commit f90a1c97, and the Bedrock storage tests pass.
