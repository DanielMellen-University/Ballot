//! The key-value cluster tests, run on Bedrock-backed nodes. Same scenarios as kv.rs.
#![cfg(feature = "bedrock")]

use std::collections::BTreeMap;

mod common;

use ballot::{
    consensus::Role,
    kv::{KvClient, KvCluster, KvError, KvRequest, Poll, Ticket},
    log::{ClientId, ClientOp, Command, RequestId},
    raft::ReadCheck,
    storage::{Durability, Reopen},
    types::NodeId,
};
use common::TempDir;

type MemKv = KvCluster<BedrockStorage<MemMedium>>;

/// Nodes 1..=size, each on its own in-memory Bedrock journal.
fn kv_in_memory(size: usize, seed: u64) -> MemKv {
    let stores = (0..size).map(|_| BedrockStorage::in_memory()).collect();
    KvCluster::from_raft(RaftCluster::with_stores(stores, seed).expect("fresh journals open"))
}

/// Nodes 1..=size, each keeping its journal in dir/n<id>.
fn kv_on_bedrock(
    dir: &std::path::Path,
    size: usize,
    seed: u64,
    durability: ballot::storage::Durability,
) -> Result<KvCluster<BedrockStorage>, ballot::storage::StorageError> {
    let stores = (1..=size as u64)
        .map(|n| BedrockStorage::open_with(dir.join(NodeId::new(n).to_string()), durability))
        .collect::<Result<_, _>>()?;
    Ok(KvCluster::from_raft(RaftCluster::with_stores(
        stores, seed,
    )?))
}
use ballot::raft::RaftCluster;
use ballot::storage::{BedrockStorage, MemMedium};

fn client(n: u64, nodes: Vec<NodeId>) -> KvClient {
    KvClient::new(ClientId::new(n), nodes)
}

fn req(client: u64, seq: u64, op: ClientOp) -> KvRequest {
    KvRequest {
        id: RequestId {
            client: ClientId::new(client),
            seq,
        },
        op,
    }
}

fn some(value: &str) -> Option<Vec<u8>> {
    Some(value.as_bytes().to_vec())
}

fn ticks(cluster: &mut MemKv, n: u64) {
    for _ in 0..n {
        cluster.tick();
    }
}

fn elect(cluster: &mut MemKv) -> NodeId {
    for _ in 0..500 {
        if let Some(leader) = cluster.leader() {
            return leader;
        }
        cluster.tick();
    }
    panic!("no leader");
}

/// Wait for a ticket to leave `Pending`.
fn settle(cluster: &mut MemKv, ticket: &Ticket, max: u64) -> Poll {
    for _ in 0..max {
        match cluster.poll(ticket) {
            Poll::Pending => cluster.tick(),
            other => return other,
        }
    }
    cluster.poll(ticket)
}

/// Submit to `to`, following leader hints and skipping down nodes, until
/// a leader takes it.
fn submit(cluster: &mut MemKv, mut to: NodeId, request: &KvRequest) -> Ticket {
    let ids = cluster.ids();
    for attempt in 0..500 {
        match cluster.submit(to, request.clone()) {
            Ok(ticket) => return ticket,
            Err(KvError::NotLeader {
                leader_hint: Some(leader),
            }) if !cluster.is_down(leader) && leader != to => to = leader,
            Err(_) => {
                cluster.tick();
                to = ids[attempt % ids.len()];
            }
        }
    }
    panic!("no node took {request:?}");
}

/// How many committed entries on `node` carry request `id`.
fn copies(cluster: &MemKv, node: NodeId, id: RequestId) -> usize {
    cluster
        .raft()
        .node(node)
        .unwrap()
        .applied()
        .iter()
        .filter(|e| matches!(&e.command, Command::Client { id: got, .. } if *got == id))
        .count()
}

#[test]
fn put_get_delete_and_overwrite() {
    let mut cluster = kv_in_memory(3, 1);
    let mut kv = client(1, cluster.ids());
    assert_eq!(kv.get(&mut cluster, b"k", 500), Ok(None), "missing key");
    assert_eq!(kv.put(&mut cluster, b"k", b"1", 100), Ok(None));
    assert_eq!(kv.get(&mut cluster, b"k", 100), Ok(some("1")));
    assert_eq!(kv.put(&mut cluster, b"k", b"2", 100), Ok(some("1")));
    assert_eq!(kv.get(&mut cluster, b"k", 100), Ok(some("2")));
    assert_eq!(kv.delete(&mut cluster, b"k", 100), Ok(some("2")));
    assert_eq!(kv.get(&mut cluster, b"k", 100), Ok(None));
    assert_eq!(kv.delete(&mut cluster, b"k", 100), Ok(None), "delete twice");
    assert_eq!(kv.get(&mut cluster, b"other", 100), Ok(None));
}

#[test]
fn a_sequential_history_matches_a_plain_map() {
    for size in [1, 3, 5] {
        let mut cluster = kv_in_memory(size, 11);
        let mut kv = client(1, cluster.ids());
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for i in 0u64..60 {
            let key = [b'a' + (i * 7 % 5) as u8];
            let value = i.to_string().into_bytes();
            let (got, want) = match i % 3 {
                0 => (
                    kv.put(&mut cluster, &key, &value, 300),
                    model.insert(key.to_vec(), value),
                ),
                1 => (
                    kv.get(&mut cluster, &key, 300),
                    model.get(&key[..]).cloned(),
                ),
                _ => (kv.delete(&mut cluster, &key, 300), model.remove(&key[..])),
            };
            assert_eq!(got, Ok(want), "size {size} step {i}");
        }
        ticks(&mut cluster, 20);
        for node in cluster.ids() {
            let store = cluster.store(node).unwrap();
            let pairs: Vec<(Vec<u8>, Vec<u8>)> = store
                .pairs()
                .map(|(k, v)| (k.to_vec(), v.to_vec()))
                .collect();
            let want: Vec<(Vec<u8>, Vec<u8>)> = model.clone().into_iter().collect();
            assert_eq!(pairs, want, "size {size}: {node} holds the same data");
        }
    }
}

#[test]
fn committed_puts_show_up_in_get_from_every_client() {
    let mut cluster = kv_in_memory(5, 3);
    let mut writer = client(1, cluster.ids());
    let mut reader = client(2, cluster.ids().into_iter().rev().collect());
    writer.put(&mut cluster, b"x", b"from 1", 500).unwrap();
    assert_eq!(reader.get(&mut cluster, b"x", 300), Ok(some("from 1")));
    reader.put(&mut cluster, b"x", b"from 2", 300).unwrap();
    assert_eq!(writer.get(&mut cluster, b"x", 300), Ok(some("from 2")));
}

#[test]
fn a_follower_returns_the_leader_and_the_client_follows_it() {
    let mut cluster = kv_in_memory(5, 8);
    let leader = elect(&mut cluster);
    ticks(&mut cluster, 10);
    for follower in cluster.ids().into_iter().filter(|&n| n != leader) {
        let refused = cluster.submit(follower, req(9, 1, ClientOp::Get { key: b"k".to_vec() }));
        assert_eq!(
            refused,
            Err(KvError::NotLeader {
                leader_hint: Some(leader)
            }),
            "{follower} names the leader"
        );
        // A client that only knows this follower still gets through.
        let mut kv = client(follower.get() + 10, vec![follower]);
        assert_eq!(kv.target(), follower);
        kv.put(&mut cluster, b"k", b"v", 100).unwrap();
        assert_eq!(kv.target(), leader, "redirected to the leader");
    }
}

#[test]
fn a_client_finds_the_new_leader_after_a_crash() {
    let mut cluster = kv_in_memory(3, 21);
    let mut kv = client(1, cluster.ids());
    kv.put(&mut cluster, b"k", b"1", 500).unwrap();
    let old = cluster.leader().unwrap();
    assert_eq!(kv.target(), old);
    cluster.crash(old);
    assert_eq!(kv.put(&mut cluster, b"k", b"2", 500), Ok(some("1")));
    assert_ne!(kv.target(), old);
    assert_eq!(kv.get(&mut cluster, b"k", 100), Ok(some("2")));
}

#[test]
fn the_same_request_twice_in_the_log_is_applied_once() {
    let mut cluster = kv_in_memory(3, 2);
    let leader = elect(&mut cluster);
    let put = req(
        1,
        1,
        ClientOp::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        },
    );
    let first = cluster.submit(leader, put.clone()).unwrap();
    let second = cluster.submit(leader, put.clone()).unwrap();
    assert_ne!(first.wait, second.wait, "both copies are in the log");
    assert_eq!(settle(&mut cluster, &first, 100), Poll::Done(None));
    assert_eq!(
        settle(&mut cluster, &second, 100),
        Poll::Done(None),
        "same answer"
    );
    assert_eq!(copies(&cluster, leader, put.id), 2);
    assert_eq!(cluster.store(leader).unwrap().last_seq(ClientId::new(1)), 1);
}

#[test]
fn a_retry_after_a_leader_change_is_applied_once_with_the_first_answer() {
    for seed in 0..10 {
        let mut cluster = kv_in_memory(3, seed);
        let mut other = client(2, cluster.ids());
        other.put(&mut cluster, b"k", b"x", 500).unwrap();
        let old = cluster.leader().unwrap();

        // Client 1 deletes k. The delete commits but the answer never reaches it.
        let delete = req(1, 1, ClientOp::Delete { key: b"k".to_vec() });
        let ticket = cluster.submit(old, delete.clone()).unwrap();
        assert_eq!(settle(&mut cluster, &ticket, 100), Poll::Done(some("x")));

        // Someone else writes k again, then the leader dies.
        other.put(&mut cluster, b"k", b"y", 300).unwrap();
        cluster.crash(old);

        // Client 1 times out and sends the same delete to another node.
        let retry_at = cluster.ids().into_iter().find(|&n| n != old).unwrap();
        let retry = submit(&mut cluster, retry_at, &delete);
        assert_ne!(retry.node, old);
        assert_eq!(
            settle(&mut cluster, &retry, 300),
            Poll::Done(some("x")),
            "seed {seed}: the retry gets the first answer back"
        );
        assert_eq!(copies(&cluster, retry.node, delete.id), 2, "seed {seed}");
        assert_eq!(
            other.get(&mut cluster, b"k", 300),
            Ok(some("y")),
            "seed {seed}: the retry did not delete the newer value"
        );

        // The old leader comes back and agrees.
        cluster.restart(old);
        ticks(&mut cluster, 60);
        assert_eq!(cluster.store(old).unwrap().get(b"k"), Some(&b"y"[..]));
    }
}

#[test]
fn a_client_retrying_through_redirects_never_applies_twice() {
    for seed in 0..10 {
        let mut cluster = kv_in_memory(5, seed + 100);
        let leader = elect(&mut cluster);
        ticks(&mut cluster, 10);
        // Every node gets the same put once, as a client retrying everywhere would.
        let put = req(
            7,
            1,
            ClientOp::Put {
                key: b"n".to_vec(),
                value: b"1".to_vec(),
            },
        );
        let mut tickets = Vec::new();
        for node in cluster.ids() {
            tickets.push(submit(&mut cluster, node, &put));
        }
        for ticket in &tickets {
            assert_eq!(settle(&mut cluster, ticket, 300), Poll::Done(None));
        }
        assert_eq!(copies(&cluster, leader, put.id), 5);
        let mut kv = client(8, cluster.ids());
        assert_eq!(kv.get(&mut cluster, b"n", 300), Ok(some("1")));
    }
}

#[test]
fn a_cut_off_old_leader_never_serves_a_stale_read() {
    for seed in 0..10 {
        let mut cluster = kv_in_memory(5, seed + 40);
        let mut writer = client(1, cluster.ids());
        writer.put(&mut cluster, b"k", b"old", 500).unwrap();
        ticks(&mut cluster, 20);
        let old = cluster.leader().unwrap();
        let rest: Vec<NodeId> = cluster.ids().into_iter().filter(|&n| n != old).collect();
        cluster.net_mut().set_partition(&[old], &rest, true);

        // The majority moves on and commits a newer value.
        let mut majority_client = client(2, rest.clone());
        assert_eq!(
            majority_client.put(&mut cluster, b"k", b"new", 500),
            Ok(some("old"))
        );
        assert_eq!(cluster.raft().node(old).unwrap().role(), Role::Leader);
        assert_eq!(
            cluster.store(old).unwrap().get(b"k"),
            Some(&b"old"[..]),
            "seed {seed}: the old leader's own state is stale"
        );

        // A read sent straight to the old leader is accepted but never answered.
        let read = req(3, 1, ClientOp::Get { key: b"k".to_vec() });
        let stuck = cluster.submit(old, read).unwrap();
        for _ in 0..200 {
            assert_eq!(cluster.poll(&stuck), Poll::Pending, "seed {seed}");
            cluster.tick();
        }

        // A client that starts at the old leader gives up on it and reads
        // the new value from the majority.
        let mut order = vec![old];
        order.extend(&rest);
        let mut reader = client(4, order);
        assert_eq!(
            reader.get(&mut cluster, b"k", 500),
            Ok(some("new")),
            "seed {seed}"
        );
        assert_ne!(reader.target(), old);

        // After the partition heals, every read sees the newest value.
        cluster.net_mut().set_partition(&[old], &rest, false);
        assert_eq!(settle(&mut cluster, &stuck, 300), Poll::Lost);
        ticks(&mut cluster, 30);
        assert_eq!(cluster.store(old).unwrap().get(b"k"), Some(&b"new"[..]));
        let mut late = client(5, vec![old]);
        assert_eq!(
            late.get(&mut cluster, b"k", 300),
            Ok(some("new")),
            "seed {seed}"
        );
    }
}

#[test]
fn reads_during_a_minority_partition_see_every_finished_write() {
    for seed in 0..10 {
        let mut cluster = kv_in_memory(5, seed + 70);
        let ids = cluster.ids();
        let mut kv = client(1, ids.clone());
        kv.put(&mut cluster, b"c", b"0", 500).unwrap();
        let leader = cluster.leader().unwrap();
        // Cut the leader and one follower off from the other three.
        let follower = *ids.iter().find(|&&n| n != leader).unwrap();
        let minority = [leader, follower];
        let majority: Vec<NodeId> = ids
            .iter()
            .copied()
            .filter(|n| !minority.contains(n))
            .collect();
        cluster.net_mut().set_partition(&minority, &majority, true);
        for i in 1..=5u32 {
            let value = i.to_string();
            kv.put(&mut cluster, b"c", value.as_bytes(), 1000).unwrap();
            assert_eq!(
                kv.get(&mut cluster, b"c", 1000),
                Ok(some(&value)),
                "seed {seed} write {i}"
            );
        }
        cluster.net_mut().set_partition(&minority, &majority, false);
        let mut fresh = client(2, minority.to_vec());
        assert_eq!(
            fresh.get(&mut cluster, b"c", 1000),
            Ok(some("5")),
            "seed {seed}"
        );
    }
}

/// Raft safety rules, checked while the workload runs.
#[derive(Default)]
struct RaftChecker {
    /// First node seen leading each term.
    leaders: BTreeMap<u64, NodeId>,
    /// Longest committed prefix seen so far; `committed[i]` is index i + 1.
    /// Nodes only show what they applied since their snapshot, so this is
    /// pieced together from every node after every tick.
    committed: Vec<ballot::log::Entry>,
    /// Last applied index seen per node, to spot installed snapshots.
    applied: BTreeMap<NodeId, u64>,
    /// Times a node's snapshot jumped past everything it had applied,
    /// which only an InstallSnapshot from the leader does.
    installs: usize,
}

impl RaftChecker {
    fn check<S: Reopen>(&mut self, cluster: &KvCluster<S>, full: bool) {
        let raft = cluster.raft();
        for node in raft.nodes() {
            // A committed entry never changes, and all nodes agree on it.
            for entry in node.applied() {
                let position = entry.index.get() as usize - 1;
                match self.committed.get(position) {
                    Some(seen) => {
                        assert_eq!(seen, entry, "{} changed a committed entry", node.id())
                    }
                    None => {
                        assert_eq!(
                            position,
                            self.committed.len(),
                            "{} applied past entries no node showed",
                            node.id()
                        );
                        self.committed.push(entry.clone());
                    }
                }
            }
            assert!(node.snapshot_index() <= node.commit_index());
            let seen = self.applied.insert(node.id(), node.last_applied().get());
            if seen.is_some_and(|seen| node.snapshot_index().get() > seen) {
                self.installs += 1;
            }
            if !cluster.is_down(node.id()) {
                let store = cluster.store(node.id()).unwrap();
                assert_eq!(store.last_applied(), node.last_applied(), "store keeps up");
                if node.role() == Role::Leader {
                    let first = *self.leaders.entry(node.term().get()).or_insert(node.id());
                    assert_eq!(first, node.id(), "two leaders in term {}", node.term());
                }
            }
        }
        if !full {
            return;
        }
        // A snapshot only holds committed entries.
        for node in raft.nodes() {
            let index = node.snapshot_index().get() as usize;
            if let (Some(snapshot), Some(entry)) = (
                node.snapshot().unwrap(),
                self.committed.get(index.wrapping_sub(1)),
            ) {
                assert_eq!(snapshot.meta.last_term, entry.term, "{}", node.id());
            }
        }
        // Log matching: equal index and term means equal entries before it.
        // Logs start after each node's own snapshot, so compare by index.
        let logs: Vec<BTreeMap<u64, ballot::log::Entry>> = raft
            .nodes()
            .iter()
            .map(|n| {
                let log = n.log().unwrap();
                log.into_iter().map(|e| (e.index.get(), e)).collect()
            })
            .collect();
        for (a, left) in logs.iter().enumerate() {
            for right in &logs[a + 1..] {
                let shared = left
                    .iter()
                    .rev()
                    .find(|(k, e)| right.get(k).is_some_and(|r| r.term == e.term));
                if let Some((&k, _)) = shared {
                    for (index, entry) in left.range(..=k) {
                        if let Some(other) = right.get(index) {
                            assert_eq!(entry, other, "logs share a term, not a prefix");
                        }
                    }
                }
            }
        }
    }
}

/// One client request as the client saw it.
struct Call {
    id: RequestId,
    op: ClientOp,
    invoked: u64,
    answered: Option<(u64, Option<Vec<u8>>)>,
}

/// SplitMix64, so every seed replays the same workload.
fn next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Checks a finished history against the committed log.
///
/// Puts and deletes go through the log, so the log order is the order the
/// store applied them in. Gets do not, so each one has to fit somewhere in
/// that order. The history is linearizable when (1) replaying the log
/// through a plain map with first-copy-wins dedup gives every write the
/// answer its client saw, (2) a write that finished before another started
/// sits earlier in the log, and (3) every get can be placed at a point in
/// the log whose state holds the value it read, after every write that
/// finished before it started, before every write that started after it
/// finished, and no earlier than any get that finished before it started.
/// Gets are placed greedily at the earliest point that fits, which is
/// enough because their only order constraints are lower bounds.
fn check_linearizable(calls: &[Call], log: &[ballot::log::Entry]) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut last_seq: BTreeMap<ClientId, u64> = BTreeMap::new();
    // states[p] is the map after the first p writes.
    let mut states = vec![model.clone()];
    let mut placed: BTreeMap<RequestId, (usize, Option<Vec<u8>>)> = BTreeMap::new();
    for entry in log {
        let Command::Client { id, op } = &entry.command else {
            continue;
        };
        let seen = last_seq.entry(id.client).or_insert(0);
        if id.seq <= *seen {
            continue;
        }
        *seen = id.seq;
        let answer = match op {
            ClientOp::Get { .. } => panic!("{id} is a get in the log"),
            ClientOp::Put { key, value } => model.insert(key.clone(), value.clone()),
            ClientOp::Delete { key } => model.remove(key),
        };
        placed.insert(*id, (states.len() - 1, answer));
        states.push(model.clone());
    }
    let answered = |call: &Call| call.answered.as_ref().expect("every call finishes").0;
    let (reads, writes): (Vec<&Call>, Vec<&Call>) = calls
        .iter()
        .partition(|c| matches!(c.op, ClientOp::Get { .. }));

    let mut finished: Vec<(u64, usize)> = Vec::new();
    for call in &writes {
        let (_, answer) = call.answered.as_ref().expect("every call finishes");
        let (position, want) = placed
            .get(&call.id)
            .unwrap_or_else(|| panic!("{} answered but not committed", call.id));
        assert_eq!(
            answer, want,
            "{} {:?} got the wrong answer",
            call.id, call.op
        );
        finished.push((answered(call), *position));
    }
    finished.sort();
    for call in &writes {
        let position = placed[&call.id].0;
        let before = finished.partition_point(|&(at, _)| at < call.invoked);
        if let Some(&(at, earlier)) = finished[..before].iter().max_by_key(|f| f.1) {
            assert!(
                earlier < position,
                "{} started after a call that finished at tick {at} but sits before it",
                call.id
            );
        }
    }

    let mut reads = reads;
    reads.sort_by_key(|c| c.invoked);
    let mut read_points: Vec<(u64, usize)> = Vec::new();
    for call in reads {
        let ClientOp::Get { key } = &call.op else {
            unreachable!()
        };
        let (at, value) = call.answered.as_ref().expect("every call finishes");
        let after_writes = finished
            .iter()
            .filter(|&&(done, _)| done < call.invoked)
            .map(|&(_, p)| p + 1);
        let after_reads = read_points
            .iter()
            .filter(|&&(done, _)| done < call.invoked)
            .map(|&(_, p)| p);
        let lo = after_writes.chain(after_reads).max().unwrap_or(0);
        let hi = writes
            .iter()
            .filter(|w| w.invoked > *at)
            .map(|w| placed[&w.id].0)
            .min()
            .unwrap_or(states.len() - 1);
        let point = (lo..=hi)
            .find(|&p| states[p].get(key) == value.as_ref())
            .unwrap_or_else(|| {
                panic!(
                    "{} read {value:?} for {key:?}, which fits no point in {lo}..={hi}",
                    call.id
                )
            });
        read_points.push((*at, point));
    }
    model
}

fn faults<S: Reopen>(cluster: &mut KvCluster<S>) {
    assert!(cluster.net_mut().set_drop_per_thousand(80));
    assert!(cluster.net_mut().set_delay_range(0, 3));
    cluster.net_mut().set_reorder_same_tick(true);
}

fn workload(size: usize, seed: u64) {
    let installs = run_workload(kv_in_memory(size, seed), size, seed, None, None);
    assert_eq!(installs, 0, "no snapshots without a threshold");
}

/// Runs the workload on disk. Every 300 ticks the whole cluster is
/// dropped and opened again from its directories, as if every process
/// died at once.
fn disk_workload(size: usize, seed: u64, snapshots: Option<u64>) -> usize {
    let dir = TempDir::new("kv-workload");
    let open =
        |seed| kv_on_bedrock(dir.path(), size, seed, Durability::Buffered).expect("open cluster");
    run_workload(open(seed), size, seed, snapshots, Some(&open))
}

type Reboot<'a, S> = Option<&'a dyn Fn(u64) -> KvCluster<S>>;

/// Runs a random multi-client workload with drops, delay, reordering,
/// partitions, crashes and restarts. With `snapshots` set every node
/// snapshots after that many applied entries.
fn run_workload<S: Reopen>(
    mut cluster: KvCluster<S>,
    size: usize,
    seed: u64,
    snapshots: Option<u64>,
    reboot: Reboot<S>,
) -> usize {
    let ctx = format!("size {size} seed {seed} snapshots {snapshots:?}");
    let ids = cluster.ids();
    let mut rng = seed ^ 0x6b76;
    let mut raft = RaftChecker::default();
    faults(&mut cluster);
    cluster.set_snapshot_threshold(snapshots);
    let mut clients: Vec<KvClient> = (0..4u64)
        .map(|n| {
            let order = (0..size).map(|k| ids[(k + n as usize) % size]).collect();
            client(n + 1, order)
        })
        .collect();
    let mut calls: Vec<Call> = Vec::new();
    let mut open: Vec<Option<usize>> = vec![None; clients.len()];
    let keys: [&[u8]; 3] = [b"a", b"b", b"c"];

    let mut run =
        |cluster: &mut KvCluster<S>, raft: &mut RaftChecker, t: u64, rng: &mut u64, start: bool| {
            for (c, kv) in clients.iter_mut().enumerate() {
                if start && open[c].is_none() && next(rng).is_multiple_of(3) {
                    let key = keys[next(rng) as usize % keys.len()].to_vec();
                    let op = match next(rng) % 5 {
                        0 | 1 => ClientOp::Get { key },
                        2 | 3 => ClientOp::Put {
                            key,
                            value: format!("{}-{t}", kv.id()).into_bytes(),
                        },
                        _ => ClientOp::Delete { key },
                    };
                    let id = kv.begin(op.clone());
                    open[c] = Some(calls.len());
                    calls.push(Call {
                        id,
                        op,
                        invoked: t,
                        answered: None,
                    });
                }
            }
            for (c, kv) in clients.iter_mut().enumerate() {
                if let Some(answer) = kv.step(cluster) {
                    let call = open[c].take().expect("a call was open");
                    calls[call].answered = Some((t, answer));
                }
            }
            cluster.tick();
            raft.check(cluster, t.is_multiple_of(10));
            open.iter().any(Option::is_some)
        };

    for t in 0..1500u64 {
        if t % 100 == 0 {
            cluster.net_mut().set_partition(&ids, &ids, false);
            for &node in &ids {
                cluster.restart(node);
            }
            let pick = ids[next(&mut rng) as usize % size];
            match next(&mut rng) % 4 {
                0 => {}
                1 => {
                    let rest: Vec<NodeId> = ids.iter().copied().filter(|&n| n != pick).collect();
                    cluster.net_mut().set_partition(&[pick], &rest, true);
                }
                2 => {
                    let at = next(&mut rng) as usize % size;
                    let minority: Vec<NodeId> =
                        (0..size / 2).map(|k| ids[(at + k) % size]).collect();
                    let majority: Vec<NodeId> = ids
                        .iter()
                        .copied()
                        .filter(|n| !minority.contains(n))
                        .collect();
                    cluster.net_mut().set_partition(&minority, &majority, true);
                }
                _ => cluster.crash(pick),
            }
        }
        if let Some(reboot) = reboot
            && t % 300 == 250
        {
            drop(cluster);
            cluster = reboot(seed ^ t);
            faults(&mut cluster);
            cluster.set_snapshot_threshold(snapshots);
        }
        if t % 100 == 50 && next(&mut rng).is_multiple_of(2) {
            // Sometimes take down whoever leads right now.
            if let Some(leader) = cluster.leader() {
                cluster.crash(leader);
            }
        }
        run(&mut cluster, &mut raft, t, &mut rng, true);
    }

    // Heal everything and let every open call finish.
    cluster.net_mut().set_partition(&ids, &ids, false);
    assert!(cluster.net_mut().set_drop_per_thousand(0));
    cluster.net_mut().set_delay(0);
    for &node in &ids {
        cluster.restart(node);
    }
    let mut t = 1500;
    while run(&mut cluster, &mut raft, t, &mut rng, false) {
        t += 1;
        assert!(t < 6000, "{ctx}: calls never finished");
    }
    for _ in 0..100 {
        run(&mut cluster, &mut raft, t, &mut rng, false);
        t += 1;
    }

    let answered = calls.iter().filter(|c| c.answered.is_some()).count();
    assert_eq!(answered, calls.len(), "{ctx}");
    assert!(calls.len() > 100, "{ctx}: only {} calls ran", calls.len());
    let gets = calls
        .iter()
        .filter(|c| matches!(c.op, ClientOp::Get { .. }))
        .count();
    assert!(gets > 20, "{ctx}: only {gets} gets ran");
    assert!(cluster.leader().is_some(), "{ctx}: a leader after healing");
    if snapshots.is_some() {
        let compacted = ids
            .iter()
            .filter(|&&n| cluster.raft().node(n).unwrap().snapshot_index().get() > 0)
            .count();
        assert_eq!(
            compacted, size,
            "{ctx}: every node took or installed a snapshot"
        );
    }
    let model = check_linearizable(&calls, &raft.committed);
    for node in &ids {
        let store = cluster.store(*node).unwrap();
        let pairs: Vec<(Vec<u8>, Vec<u8>)> = store
            .pairs()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        let want: Vec<(Vec<u8>, Vec<u8>)> = model.clone().into_iter().collect();
        assert_eq!(pairs, want, "{ctx}: {node} matches the reference map");
    }
    raft.installs
}

#[test]
fn three_node_workloads_stay_linearizable_under_faults() {
    for seed in 0..20 {
        workload(3, seed);
    }
}

#[test]
fn five_node_workloads_stay_linearizable_under_faults() {
    for seed in 0u64..15 {
        workload(5, seed.wrapping_mul(0x2545_f491).wrapping_add(7));
    }
}

#[test]
fn disk_workloads_stay_linearizable_across_full_restarts() {
    for seed in 0..4 {
        assert_eq!(disk_workload(3, seed, None), 0);
    }
    for seed in 0u64..3 {
        let seed = seed.wrapping_mul(0x2545_f491).wrapping_add(5);
        assert_eq!(disk_workload(5, seed, None), 0);
    }
}

#[test]
fn workloads_with_aggressive_snapshots_stay_linearizable_under_faults() {
    let mut installs = 0;
    for seed in 0..12 {
        let threshold = [1, 2, 3, 5, 8][seed as usize % 5];
        let cluster = kv_in_memory(3, seed + 300);
        installs += run_workload(cluster, 3, seed + 300, Some(threshold), None);
    }
    for seed in 0u64..8 {
        let seed = seed.wrapping_mul(0x2545_f491).wrapping_add(301);
        let threshold = 1 + seed % 4;
        installs += run_workload(kv_in_memory(5, seed), 5, seed, Some(threshold), None);
    }
    assert!(installs >= 20, "lagging followers install snapshots");
}

#[test]
fn disk_workloads_with_snapshots_stay_linearizable_across_full_restarts() {
    let mut installs = 0;
    for seed in 0..3 {
        installs += disk_workload(3, seed + 400, Some(2 + seed));
    }
    for seed in 0u64..2 {
        let seed = seed.wrapping_mul(0x2545_f491).wrapping_add(401);
        installs += disk_workload(5, seed, Some(3));
    }
    assert!(installs >= 5, "lagging followers install snapshots");
}

#[test]
fn the_checker_catches_a_stale_read() {
    let id = |client, seq| RequestId {
        client: ClientId::new(client),
        seq,
    };
    let entry = |index: u64, req, op| {
        ballot::log::Entry::new(
            ballot::types::LogIndex::new(index),
            ballot::types::Term::new(1),
            Command::Client { id: req, op },
        )
    };
    let put = |value: &str| ClientOp::Put {
        key: b"k".to_vec(),
        value: value.as_bytes().to_vec(),
    };
    let get = ClientOp::Get { key: b"k".to_vec() };
    let log = [entry(1, id(1, 1), put("v"))];
    let calls = |read: Option<Vec<u8>>| {
        vec![
            Call {
                id: id(1, 1),
                op: put("v"),
                invoked: 0,
                answered: Some((5, None)),
            },
            Call {
                id: id(1, 2),
                op: get.clone(),
                invoked: 6,
                answered: Some((9, read)),
            },
        ]
    };
    check_linearizable(&calls(some("v")), &log);
    let stale = std::panic::catch_unwind(|| check_linearizable(&calls(None), &log));
    assert!(stale.is_err(), "a read that misses a finished write fails");

    // A read that overlaps the write may see either value.
    let mut overlapping = calls(None);
    overlapping[1].invoked = 3;
    check_linearizable(&overlapping, &log);

    // A read that finished before the write started cannot see it.
    let mut early = calls(some("v"));
    early[1].invoked = 0;
    early[1].answered = Some((1, some("v")));
    early[0].invoked = 2;
    let future = std::panic::catch_unwind(|| check_linearizable(&early, &log));
    assert!(future.is_err(), "a read cannot see a later write");

    // Two reads in a row cannot go back in time.
    let log2 = [entry(1, id(1, 1), put("v")), entry(2, id(2, 1), put("w"))];
    let reads = |second: &str| {
        vec![
            Call {
                id: id(1, 1),
                op: put("v"),
                invoked: 0,
                answered: Some((1, None)),
            },
            Call {
                id: id(2, 1),
                op: put("w"),
                invoked: 2,
                answered: Some((20, some("v"))),
            },
            Call {
                id: id(3, 1),
                op: get.clone(),
                invoked: 3,
                answered: Some((4, some("w"))),
            },
            Call {
                id: id(4, 1),
                op: get.clone(),
                invoked: 5,
                answered: Some((6, some(second))),
            },
        ]
    };
    check_linearizable(&reads("w"), &log2);
    let backwards = std::panic::catch_unwind(|| check_linearizable(&reads("v"), &log2));
    assert!(
        backwards.is_err(),
        "a later read sees at least what an earlier one did"
    );

    // Answers that match the log are still wrong if the log order breaks
    // real time: here the second write in the log finished first.
    let reordered = [entry(1, id(2, 1), put("w")), entry(2, id(1, 1), put("v"))];
    let history = vec![
        Call {
            id: id(1, 1),
            op: put("v"),
            invoked: 0,
            answered: Some((1, some("w"))),
        },
        Call {
            id: id(2, 1),
            op: put("w"),
            invoked: 2,
            answered: Some((3, None)),
        },
    ];
    let out_of_order = std::panic::catch_unwind(|| check_linearizable(&history, &reordered));
    assert!(out_of_order.is_err(), "real-time order is enforced");

    // A get never belongs in the log.
    let with_get = [
        entry(1, id(1, 1), put("v")),
        entry(2, id(1, 2), get.clone()),
    ];
    let logged = std::panic::catch_unwind(|| check_linearizable(&calls(some("v")), &with_get));
    assert!(logged.is_err(), "gets skip the log");
}

/// The fault the checker exists for: an old leader cut off from the
/// majority answers a get from its own stale store. With the quorum check
/// skipped it does, and the checker rejects the history.
#[test]
fn skipping_the_read_quorum_serves_a_stale_read_the_checker_rejects() {
    let mut cluster = kv_in_memory(5, 41);
    cluster.set_read_check(ReadCheck::SkipQuorum);
    let mut writer = client(1, cluster.ids());
    writer.put(&mut cluster, b"k", b"old", 500).unwrap();
    ticks(&mut cluster, 20);
    let old = cluster.leader().unwrap();
    let rest: Vec<NodeId> = cluster.ids().into_iter().filter(|&n| n != old).collect();
    cluster.net_mut().set_partition(&[old], &rest, true);
    let mut t = 0;
    let mut calls = vec![Call {
        id: RequestId {
            client: ClientId::new(1),
            seq: 1,
        },
        op: ClientOp::Put {
            key: b"k".to_vec(),
            value: b"old".to_vec(),
        },
        invoked: t,
        answered: Some((t, None)),
    }];
    t += 1;

    let mut majority = client(2, rest.clone());
    let put = majority.put(&mut cluster, b"k", b"new", 500).unwrap();
    calls.push(Call {
        id: RequestId {
            client: ClientId::new(2),
            seq: 1,
        },
        op: ClientOp::Put {
            key: b"k".to_vec(),
            value: b"new".to_vec(),
        },
        invoked: t,
        answered: Some((t, put)),
    });
    t += 1;

    let read = req(3, 1, ClientOp::Get { key: b"k".to_vec() });
    let ticket = cluster.submit(old, read.clone()).unwrap();
    let Poll::Done(value) = cluster.poll(&ticket) else {
        panic!("without the quorum check the old leader answers at once");
    };
    assert_eq!(value, some("old"), "a stale read");
    calls.push(Call {
        id: read.id,
        op: read.op,
        invoked: t,
        answered: Some((t, value)),
    });

    let new = cluster.leader().unwrap();
    let log = cluster.raft().node(new).unwrap().applied().to_vec();
    let caught = std::panic::catch_unwind(|| check_linearizable(&calls, &log));
    assert!(caught.is_err(), "the checker rejects the stale read");
}
