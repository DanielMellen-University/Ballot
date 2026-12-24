# Simulation

[Back to Ballot](../README.md).

## Run the simulator

`ballot-sim` runs a cluster on the simulated network in one process and prints what happens: an election, writes and reads, a leader crash and restart, and a network split that heals. Time is counted in ticks. The same options always print the same story.

```sh
cargo run --release --bin ballot-sim
```

```text
ballot simulation: 3 nodes, seed 1, reliable network

== elect a leader
tick 10: n1 is a follower in term 1
tick 10: n2 became leader of term 1
tick 10: n3 is a follower in term 1
  n1 follower term 1 commit 0 keys 0 | n2 leader term 1 commit 1 keys 0 | n3 follower term 1 commit 0 keys 0

== write three keys and read them back
tick 11: put greeting hello
tick 12: put color blue
tick 13: put count 3
tick 14: get greeting = hello
tick 15: get missing = (nil)
  n1 follower term 1 commit 4 keys 3 | n2 leader term 1 commit 4 keys 3 | n3 follower term 1 commit 4 keys 3

== crash the leader
tick 15: crashed n2
tick 27: n1 became leader of term 2
tick 27: n3 is a follower in term 2
  n1 leader term 2 commit 5 keys 3 | n2 down | n3 follower term 2 commit 4 keys 3
tick 28: put after-crash still here
tick 29: get greeting = hello

== restart n2
tick 29: restarted n2
tick 30: n2 stepped down, now a follower in term 2
  n1 leader term 2 commit 6 keys 4 | n2 follower term 2 commit 6 keys 4 | n3 follower term 2 commit 6 keys 4

== cut one follower off from the rest
tick 89: n2 is cut off from n1, n3
tick 90: put during-split written
tick 105: n2 started an election for term 3
  n1 leader term 2 commit 7 keys 5 | n2 candidate term 3 commit 6 keys 4 | n3 follower term 2 commit 7 keys 5

== heal the split
tick 110: all links restored
tick 111: n1 stepped down, now a follower in term 3
tick 121: n2 is a follower in term 3
tick 121: n3 became leader of term 3
  n1 follower term 3 commit 8 keys 5 | n2 follower term 3 commit 8 keys 5 | n3 leader term 3 commit 8 keys 5

== delete a key
tick 191: del color (removed blue)
tick 192: get color = (nil)

== final state
  n1 follower term 3 commit 9 keys 4 | n2 follower term 3 commit 9 keys 4 | n3 leader term 3 commit 9 keys 4
all 3 nodes agree on 4 keys: after-crash=still here count=3 during-split=written greeting=hello
done: 232 ticks, 10 client requests
```

The cut-off follower starts an election because it stops hearing from the leader, but it cannot win without the others. When the split heals, its newer term makes the old leader step down and a new election follows.

Options:

| Option | Meaning |
| --- | --- |
| `--nodes N` | Nodes in the cluster, 3 to 9 (default 3) |
| `--seed N` | Seed for elections and the network (default 1) |
| `--lossy` | Drop, delay, duplicate and reorder some messages |
| `--no-crash` | Skip crashing and restarting the leader |
| `--no-partition` | Skip the network split |

```sh
cargo run --release --bin ballot-sim -- --nodes 5 --seed 7 --lossy
```

While the leader is down and the network is lossy, the other nodes can keep splitting the vote. If no new leader appears within 400 ticks, the simulation brings the crashed leader back early and says so in the output.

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

This transport uses no sockets, threads or wall clock.
