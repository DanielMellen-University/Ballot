//! ReadIndex reads on Bedrock-backed nodes. Same scenarios as read_index.rs.
#![cfg(feature = "bedrock")]

//! Linearizable reads with ReadIndex across whole clusters.

mod common;

use ballot::{
    consensus::Role,
    kv::{KvClient, KvCluster, KvRequest, Poll},
    log::{ClientId, ClientOp, RequestId},
    storage::{Durability, Reopen},
    types::{LogIndex, NodeId},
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

fn get(client: u64, seq: u64, key: &str) -> KvRequest {
    KvRequest {
        id: RequestId {
            client: ClientId::new(client),
            seq,
        },
        op: ClientOp::Get {
            key: key.as_bytes().to_vec(),
        },
    }
}

fn some(value: &str) -> Option<Vec<u8>> {
    Some(value.as_bytes().to_vec())
}

fn ticks<S: Reopen>(cluster: &mut KvCluster<S>, n: u64) {
    for _ in 0..n {
        cluster.tick();
    }
}

/// The last index and commit index on every node.
fn log_ends<S: Reopen>(cluster: &KvCluster<S>) -> Vec<(LogIndex, LogIndex)> {
    cluster
        .raft()
        .nodes()
        .iter()
        .map(|n| {
            let last = n
                .log()
                .unwrap()
                .last()
                .map_or(n.snapshot_index(), |e| e.index);
            (last, n.commit_index())
        })
        .collect()
}

fn others<S: Reopen>(cluster: &KvCluster<S>, node: NodeId) -> Vec<NodeId> {
    cluster.ids().into_iter().filter(|&n| n != node).collect()
}

#[test]
fn gets_never_grow_the_log() {
    let mut cluster = kv_in_memory(3, 11);
    let mut kv = client(1, cluster.ids());
    kv.put(&mut cluster, b"k", b"v", 500).unwrap();
    ticks(&mut cluster, 10);
    let before = log_ends(&cluster);
    for _ in 0..50 {
        assert_eq!(kv.get(&mut cluster, b"k", 200), Ok(some("v")));
        assert_eq!(kv.get(&mut cluster, b"missing", 200), Ok(None));
    }
    ticks(&mut cluster, 10);
    assert_eq!(log_ends(&cluster), before, "100 gets added no entries");
    assert_eq!(cluster.pending_reads(), 0);
    let leader = cluster.leader().unwrap();
    assert_eq!(cluster.raft().node(leader).unwrap().pending_reads(), 0);
}

#[test]
fn a_single_node_answers_a_get_without_ticking() {
    let mut cluster = kv_in_memory(1, 3);
    let mut kv = client(1, cluster.ids());
    kv.put(&mut cluster, b"k", b"v", 100).unwrap();
    let before = log_ends(&cluster);
    let ticket = cluster.submit(NodeId::new(1), get(2, 1, "k")).unwrap();
    assert_eq!(cluster.poll(&ticket), Poll::Done(some("v")));
    assert_eq!(log_ends(&cluster), before);
}

#[test]
fn a_new_leader_waits_for_its_noop_to_commit_before_reading() {
    for seed in 0..10 {
        let mut cluster = kv_in_memory(3, seed + 500);
        let mut kv = client(1, cluster.ids());
        kv.put(&mut cluster, b"k", b"v1", 500).unwrap();
        ticks(&mut cluster, 10);
        let old = cluster.leader().unwrap();
        // Slow every message down so the new leader's no-op takes a few
        // ticks to commit after it wins.
        assert!(cluster.net_mut().set_delay_range(2, 2));
        cluster.crash(old);
        let new = loop {
            cluster.tick();
            if let Some(new) = cluster.leader().filter(|&n| n != old) {
                break new;
            }
        };
        let node = cluster.raft().node(new).unwrap();
        let term = node.term();
        assert!(
            node.term_at(node.commit_index()).unwrap() < term,
            "seed {seed}: nothing from the new term has committed yet"
        );
        let ticket = cluster.submit(new, get(2, 1, "k")).unwrap();
        let mut waited = 0;
        loop {
            match cluster.poll(&ticket) {
                Poll::Pending => {
                    waited += 1;
                    assert!(waited < 100, "seed {seed}: the read never answered");
                    cluster.tick();
                }
                Poll::Done(value) => {
                    assert_eq!(value, some("v1"), "seed {seed}");
                    let node = cluster.raft().node(new).unwrap();
                    assert_eq!(node.term(), term);
                    assert_eq!(node.term_at(node.commit_index()).unwrap(), term);
                    break;
                }
                Poll::Lost => panic!("seed {seed}: the new leader lost the read"),
            }
        }
        assert!(waited > 0, "seed {seed}: the read waited for the no-op");
    }
}

#[test]
fn a_cut_off_leader_fails_its_reads_once_it_learns_of_a_newer_term() {
    for seed in 0..10 {
        let mut cluster = kv_in_memory(3, seed + 600);
        let mut kv = client(1, cluster.ids());
        kv.put(&mut cluster, b"k", b"old", 500).unwrap();
        ticks(&mut cluster, 10);
        let old = cluster.leader().unwrap();
        let rest = others(&cluster, old);
        cluster.net_mut().set_partition(&[old], &rest, true);
        let stuck = cluster.submit(old, get(2, 1, "k")).unwrap();

        let mut majority = client(3, rest.clone());
        majority.put(&mut cluster, b"k", b"new", 500).unwrap();
        for _ in 0..100 {
            assert_eq!(cluster.poll(&stuck), Poll::Pending, "seed {seed}");
            cluster.tick();
        }
        assert_eq!(cluster.raft().node(old).unwrap().role(), Role::Leader);
        assert_eq!(cluster.raft().node(old).unwrap().pending_reads(), 1);

        cluster.net_mut().set_partition(&[old], &rest, false);
        ticks(&mut cluster, 30);
        assert_eq!(cluster.poll(&stuck), Poll::Lost, "seed {seed}");
        assert_eq!(cluster.pending_reads(), 0);
        assert_eq!(cluster.raft().node(old).unwrap().pending_reads(), 0);
        // The client retries and the newest value comes back.
        let mut retry = client(2, vec![old]);
        retry.begin(ClientOp::Get { key: b"k".to_vec() });
        assert_eq!(retry.wait(&mut cluster, 500), Ok(some("new")));
    }
}

#[test]
fn a_crash_or_restart_fails_reads_the_leader_held() {
    let mut cluster = kv_in_memory(3, 21);
    let mut kv = client(1, cluster.ids());
    kv.put(&mut cluster, b"k", b"v", 500).unwrap();
    ticks(&mut cluster, 10);
    let leader = cluster.leader().unwrap();
    let rest = others(&cluster, leader);
    cluster.net_mut().set_partition(&[leader], &rest, true);
    let first = cluster.submit(leader, get(2, 1, "k")).unwrap();
    assert_eq!(cluster.poll(&first), Poll::Pending);
    cluster.crash(leader);
    assert_eq!(cluster.poll(&first), Poll::Lost);
    cluster.tick();
    assert_eq!(cluster.pending_reads(), 0);

    let second = cluster.submit(rest[0], get(3, 1, "k"));
    assert!(second.is_err(), "a follower refuses reads");
    cluster.restart(leader);
    assert_eq!(cluster.poll(&first), Poll::Lost, "still lost after restart");
}

#[test]
fn reads_during_leader_changes_never_go_back_in_time() {
    for seed in 0..20 {
        let mut cluster = kv_in_memory(5, seed * 7 + 900);
        assert!(cluster.net_mut().set_drop_per_thousand(50));
        assert!(cluster.net_mut().set_delay_range(0, 2));
        cluster.net_mut().set_reorder_same_tick(true);
        let ids = cluster.ids();
        let mut writer = client(1, ids.clone());
        let mut reader = client(2, ids.iter().rev().copied().collect());
        let mut down = None;
        for i in 1..=24u32 {
            let value = i.to_string();
            writer
                .put(&mut cluster, b"c", value.as_bytes(), 3000)
                .unwrap_or_else(|e| panic!("seed {seed} write {i}: {e}"));
            assert_eq!(
                reader.get(&mut cluster, b"c", 3000),
                Ok(some(&value)),
                "seed {seed} read after write {i}"
            );
            if i % 4 == 0 {
                if let Some(node) = down.take() {
                    cluster.restart(node);
                }
                down = cluster.leader();
                if let Some(leader) = down {
                    cluster.crash(leader);
                }
            }
        }
    }
}

#[test]
fn reads_stay_correct_with_snapshots_and_full_restarts_on_disk() {
    let dir = TempDir::new("read-index-disk");
    let open = |seed| {
        let mut cluster = kv_on_bedrock(dir.path(), 3, seed, Durability::Buffered).unwrap();
        cluster.set_snapshot_threshold(Some(2));
        cluster
    };
    let mut cluster = open(31);
    let mut kv = KvClient::new(ClientId::new(1), cluster.ids());
    for i in 0..12u32 {
        let key = format!("k{}", i % 3);
        kv.put(&mut cluster, key.as_bytes(), i.to_string().as_bytes(), 1000)
            .unwrap();
        assert_eq!(
            kv.get(&mut cluster, key.as_bytes(), 1000),
            Ok(some(&i.to_string()))
        );
    }
    let before = log_ends(&cluster);
    drop(cluster);

    let mut cluster = open(32);
    let mut kv = KvClient::new(ClientId::new(2), cluster.ids());
    for (key, value) in [("k0", "9"), ("k1", "10"), ("k2", "11")] {
        assert_eq!(kv.get(&mut cluster, key.as_bytes(), 1000), Ok(some(value)));
    }
    let after: Vec<LogIndex> = log_ends(&cluster).iter().map(|e| e.0).collect();
    let grew = after
        .iter()
        .zip(&before)
        .all(|(now, then)| now.get() <= then.0.get() + 1);
    assert!(grew, "only the new leader's no-op was added: {after:?}");
}
