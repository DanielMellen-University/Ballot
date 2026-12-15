//! Snapshots, log compaction and InstallSnapshot across whole clusters on
//! Bedrock-backed nodes. The same scenarios as snapshot.rs.
#![cfg(feature = "bedrock")]

mod common;

use ballot::{
    kv::{KvClient, KvCluster, KvRequest, Poll},
    log::{ClientId, ClientOp, Command, RequestId},
    raft::{InstallSnapshot, InstallSnapshotReply, Raft, RaftCluster, RaftMessage},
    sim_network::Message,
    storage::{
        BedrockStorage, Durability, MemMedium, Reopen, Snapshot, SnapshotMeta, Storage,
        StorageError,
    },
    types::{LogIndex, NodeId, Term},
};
use common::TempDir;

type MemCluster = RaftCluster<BedrockStorage<MemMedium>>;

/// Nodes 1..=size, each on its own in-memory Bedrock journal.
fn new_cluster(size: usize, seed: u64) -> MemCluster {
    let stores = (0..size).map(|_| BedrockStorage::in_memory()).collect();
    RaftCluster::with_stores(stores, seed).expect("fresh journals open")
}

fn kv_in_memory(size: usize, seed: u64) -> KvCluster<BedrockStorage<MemMedium>> {
    KvCluster::from_raft(new_cluster(size, seed))
}

/// Nodes 1..=size, each keeping its journal in dir/n<id>.
fn kv_on_bedrock(
    dir: &std::path::Path,
    size: usize,
    seed: u64,
    durability: Durability,
) -> Result<KvCluster<BedrockStorage>, StorageError> {
    let stores = (1..=size as u64)
        .map(|n| BedrockStorage::open_with(dir.join(NodeId::new(n).to_string()), durability))
        .collect::<Result<_, _>>()?;
    Ok(KvCluster::from_raft(RaftCluster::with_stores(
        stores, seed,
    )?))
}

fn client(n: u64, cluster: &KvCluster<impl Reopen>) -> KvClient {
    KvClient::new(ClientId::new(n), cluster.ids())
}

fn ticks<S: Reopen>(cluster: &mut KvCluster<S>, n: u64) {
    for _ in 0..n {
        cluster.tick();
    }
}

fn pairs<S: Reopen>(cluster: &KvCluster<S>, node: NodeId) -> Vec<(Vec<u8>, Vec<u8>)> {
    let store = cluster.store(node).unwrap();
    store
        .pairs()
        .map(|(k, v)| (k.to_vec(), v.to_vec()))
        .collect()
}

/// `n` puts from `kv` over a few keys, each answered before the next.
fn write<S: Reopen>(cluster: &mut KvCluster<S>, kv: &mut KvClient, from: u64, n: u64) {
    for i in from..from + n {
        let key = format!("k{}", i % 4);
        kv.put(cluster, key.as_bytes(), i.to_string().as_bytes(), 1000)
            .expect("write commits");
    }
}

/// The node's first log index is past index 1 only once a snapshot has
/// replaced the start of its log.
fn first_log_index<S: Storage>(node: &Raft<S>) -> Option<LogIndex> {
    node.log().unwrap().first().map(|e| e.index)
}

#[test]
fn a_partitioned_follower_installs_a_snapshot_and_catches_up() {
    let mut cluster = kv_in_memory(3, 21);
    let mut kv = client(1, &cluster);
    write(&mut cluster, &mut kv, 0, 3);
    ticks(&mut cluster, 10);
    let leader = cluster.leader().unwrap();
    let ids = cluster.ids();
    let lagging = *ids.iter().find(|&&n| n != leader).unwrap();
    let rest: Vec<NodeId> = ids.iter().copied().filter(|&n| n != lagging).collect();
    cluster.net_mut().set_partition(&[lagging], &rest, true);
    let before = cluster.store(lagging).unwrap().last_applied();

    write(&mut cluster, &mut kv, 3, 40);
    let leader = cluster.leader().unwrap();
    let index = cluster.take_snapshot(leader).unwrap().expect("new entries");
    let node = cluster.raft().node(leader).unwrap();
    assert!(first_log_index(node).is_none_or(|first| first > index));
    assert_eq!(cluster.store(lagging).unwrap().last_applied(), before);

    cluster.net_mut().set_partition(&[lagging], &rest, false);
    ticks(&mut cluster, 30);
    let follower = cluster.raft().node(lagging).unwrap();
    assert_eq!(
        follower.snapshot_index(),
        index,
        "installed the leader's snapshot"
    );
    assert_eq!(
        follower.snapshot().unwrap(),
        cluster.raft().node(leader).unwrap().snapshot().unwrap()
    );
    assert_eq!(pairs(&cluster, lagging), pairs(&cluster, leader));
    let store = cluster.store(lagging).unwrap();
    assert_eq!(
        store.last_applied(),
        cluster.store(leader).unwrap().last_applied()
    );
    assert_eq!(store.last_seq(kv.id()), 43, "client sessions came along");

    // With the old leader gone, the new one still drops retried requests.
    cluster.crash(leader);
    let retry = KvRequest {
        id: RequestId {
            client: kv.id(),
            seq: 43,
        },
        op: ClientOp::Delete {
            key: b"k2".to_vec(),
        },
    };
    for _ in 0..500 {
        if cluster.leader().is_some() {
            break;
        }
        cluster.tick();
    }
    let new_leader = cluster.leader().expect("a new leader");
    let ticket = cluster.submit(new_leader, retry).unwrap();
    let mut answer = cluster.poll(&ticket);
    for _ in 0..100 {
        if answer != Poll::Pending {
            break;
        }
        cluster.tick();
        answer = cluster.poll(&ticket);
    }
    assert_eq!(
        answer,
        Poll::Done(Some(b"38".to_vec())),
        "first answer stands"
    );
    let store = cluster.store(new_leader).unwrap();
    assert_eq!(
        store.get(b"k2"),
        Some(&b"42"[..]),
        "the retry deleted nothing"
    );
}

#[test]
fn a_crashed_follower_on_disk_catches_up_from_a_snapshot_and_keeps_it() {
    let dir = TempDir::new("snapshot-crashed-follower");
    let mut cluster = kv_on_bedrock(dir.path(), 3, 22, Durability::Buffered).unwrap();
    cluster.set_snapshot_threshold(Some(5));
    let mut kv = client(1, &cluster);
    write(&mut cluster, &mut kv, 0, 4);
    ticks(&mut cluster, 10);
    let leader = cluster.leader().unwrap();
    let down = *cluster.ids().iter().find(|&&n| n != leader).unwrap();
    cluster.crash(down);
    write(&mut cluster, &mut kv, 4, 30);
    let leader = cluster.leader().unwrap();
    let leader_snapshot = cluster.raft().node(leader).unwrap().snapshot_index();
    assert!(leader_snapshot > LogIndex::new(20));

    cluster.restart(down);
    ticks(&mut cluster, 30);
    let node = cluster.raft().node(down).unwrap();
    assert!(
        node.snapshot_index() >= leader_snapshot,
        "caught up through a snapshot"
    );
    assert_eq!(pairs(&cluster, down), pairs(&cluster, leader));

    // Crash it again: the installed snapshot is on disk now, so the store
    // comes back from it before the node hears from anyone.
    let installed = node.snapshot_index();
    cluster.crash(down);
    cluster.restart(down);
    let node = cluster.raft().node(down).unwrap();
    assert!(node.snapshot_index() >= installed);
    assert_eq!(
        cluster.store(down).unwrap().last_applied(),
        node.snapshot_index()
    );
    assert!(!cluster.store(down).unwrap().is_empty());
}

#[test]
fn a_whole_cluster_restarts_from_snapshots_and_log_tails_on_disk() {
    let dir = TempDir::new("snapshot-full-restart");
    let open = |seed| {
        let mut cluster = kv_on_bedrock(dir.path(), 3, seed, Durability::Buffered).unwrap();
        cluster.set_snapshot_threshold(Some(4));
        cluster
    };
    let mut cluster = open(23);
    let mut one = client(1, &cluster);
    let mut two = client(2, &cluster);
    write(&mut cluster, &mut one, 0, 17);
    assert_eq!(
        two.delete(&mut cluster, b"k1", 1000),
        Ok(Some(b"13".to_vec()))
    );
    assert_eq!(two.get(&mut cluster, b"k2", 1000), Ok(Some(b"14".to_vec())));
    ticks(&mut cluster, 2);

    let ids = cluster.ids();
    let want = pairs(&cluster, ids[0]);
    let mut tails = 0;
    for &node in &ids {
        let raft = cluster.raft().node(node).unwrap();
        assert!(
            raft.snapshot_index() > LogIndex::ZERO,
            "{node} has a snapshot"
        );
        assert_eq!(pairs(&cluster, node), want);
        tails += raft.log().unwrap().len();
    }
    assert!(tails > 0, "some entries sit after the snapshots");
    drop(cluster);

    let mut cluster = open(24);
    for &node in &ids {
        let raft = cluster.raft().node(node).unwrap();
        let store = cluster.store(node).unwrap();
        assert_eq!(store.last_applied(), raft.snapshot_index(), "{node}");
        assert_eq!(raft.commit_index(), raft.snapshot_index());
    }
    ticks(&mut cluster, 60);
    for &node in &ids {
        assert_eq!(
            pairs(&cluster, node),
            want,
            "{node} after replaying its tail"
        );
        let store = cluster.store(node).unwrap();
        assert_eq!(store.last_seq(ClientId::new(1)), 17);
        // The get skipped the log, so the delete is client 2's latest.
        assert_eq!(store.last_seq(ClientId::new(2)), 1);
        let latest = RequestId {
            client: ClientId::new(2),
            seq: 1,
        };
        assert_eq!(store.answer(latest), Some(&Some(b"13".to_vec())));
    }

    // A retry of the last write from before the restart is still dropped.
    let leader = cluster.leader().unwrap();
    let retry = KvRequest {
        id: RequestId {
            client: ClientId::new(1),
            seq: 17,
        },
        op: ClientOp::Put {
            key: b"k0".to_vec(),
            value: b"again".to_vec(),
        },
    };
    let ticket = cluster.submit(leader, retry).unwrap();
    ticks(&mut cluster, 20);
    assert_eq!(cluster.poll(&ticket), Poll::Done(Some(b"12".to_vec())));
    assert_eq!(pairs(&cluster, leader), want);
}

fn compact_all(cluster: &mut MemCluster, data: &[u8]) {
    let ids: Vec<NodeId> = cluster.nodes().iter().map(|n| n.id()).collect();
    for id in ids {
        let node = cluster.node_mut(id).unwrap();
        let last_index = node.last_applied();
        if last_index <= node.snapshot_index() {
            continue;
        }
        let snapshot = Snapshot {
            meta: SnapshotMeta {
                last_index,
                last_term: node.term_at(last_index).unwrap(),
            },
            data: data.to_vec(),
            members: Vec::new(),
        };
        node.compact(snapshot).unwrap();
    }
}

fn put(n: u64) -> Command {
    Command::Put {
        key: n.to_be_bytes().to_vec(),
        value: b"v".to_vec(),
    }
}

fn settle(cluster: &mut MemCluster, ticks: u64) {
    for _ in 0..ticks {
        cluster.tick();
    }
}

/// Hands `node` an InstallSnapshot and returns its reply.
fn install(
    cluster: &mut MemCluster,
    from: NodeId,
    to: NodeId,
    term: Term,
    snapshot: &Snapshot,
) -> InstallSnapshotReply {
    let request = InstallSnapshot {
        term,
        leader_id: from,
        snapshot: snapshot.clone(),
        round: 1,
    };
    let out = cluster
        .node_mut(to)
        .unwrap()
        .handle(Message {
            from,
            to,
            payload: RaftMessage::InstallSnapshot(request),
        })
        .unwrap();
    match out.as_slice() {
        [
            Message {
                payload: RaftMessage::InstallSnapshotReply(reply),
                ..
            },
        ] => *reply,
        other => panic!("expected a snapshot reply, got {other:?}"),
    }
}

type NodeState = (
    Vec<ballot::log::Entry>,
    LogIndex,
    LogIndex,
    Option<Snapshot>,
);

fn state(cluster: &MemCluster, id: NodeId) -> NodeState {
    let node = cluster.node(id).unwrap();
    (
        node.log().unwrap(),
        node.commit_index(),
        node.snapshot_index(),
        node.snapshot().unwrap(),
    )
}

#[test]
fn stale_duplicate_and_old_term_snapshots_are_harmless() {
    let mut cluster = new_cluster(3, 25);
    let (leader, term) = cluster.run_until_leader(500).unwrap();
    let ids: Vec<NodeId> = cluster.nodes().iter().map(|n| n.id()).collect();
    let lagging = *ids.iter().find(|&&n| n != leader).unwrap();
    let other = *ids.iter().find(|&&n| n != leader && n != lagging).unwrap();
    for n in 0..5 {
        cluster.propose(put(n)).unwrap();
    }
    settle(&mut cluster, 10);
    compact_all(&mut cluster, b"first");
    let old = cluster.node(leader).unwrap().snapshot().unwrap().unwrap();

    // Down nodes do not tick, so the lagging one stays in the leader's term.
    cluster.crash(lagging);
    for n in 5..15 {
        cluster.propose(put(n)).unwrap();
    }
    settle(&mut cluster, 10);
    compact_all(&mut cluster, b"second");
    let new = cluster.node(leader).unwrap().snapshot().unwrap().unwrap();
    assert!(new.meta.last_index > old.meta.last_index);

    // An older snapshot the follower already passed changes nothing.
    let before = state(&cluster, other);
    let reply = install(&mut cluster, leader, other, term, &old);
    assert_eq!(reply.match_index, old.meta.last_index);
    assert_eq!(state(&cluster, other), before);

    // A snapshot from an old term is refused.
    let before = state(&cluster, lagging);
    let old_term = Term::new(term.get() - 1);
    let reply = install(&mut cluster, leader, lagging, old_term, &new);
    assert_eq!((reply.term, reply.match_index), (term, LogIndex::ZERO));
    assert_eq!(state(&cluster, lagging), before);

    // The newer one installs once; a duplicate and a late older one after
    // it change nothing.
    let reply = install(&mut cluster, leader, lagging, term, &new);
    assert_eq!(reply.match_index, new.meta.last_index);
    let installed = state(&cluster, lagging);
    assert_eq!(installed.2, new.meta.last_index);
    assert_eq!(installed.3.as_ref(), Some(&new));
    install(&mut cluster, leader, lagging, term, &new);
    install(&mut cluster, leader, lagging, term, &old);
    assert_eq!(state(&cluster, lagging), installed);

    // A late reply with a lower match never moves the leader back.
    let stale = InstallSnapshotReply {
        term,
        match_index: old.meta.last_index,
        round: 0,
    };
    let matched = cluster.node(leader).unwrap().match_index(other).unwrap();
    cluster
        .node_mut(leader)
        .unwrap()
        .handle(Message {
            from: other,
            to: leader,
            payload: RaftMessage::InstallSnapshotReply(stale),
        })
        .unwrap();
    assert_eq!(
        cluster.node(leader).unwrap().match_index(other),
        Some(matched)
    );

    // Healed, the follower catches up and every log agrees.
    cluster.restart(lagging);
    assert_eq!(state(&cluster, lagging), installed, "the snapshot is saved");
    cluster.propose(put(99)).unwrap();
    settle(&mut cluster, 20);
    let want = cluster.node(leader).unwrap().last_applied();
    for &id in &ids {
        let node = cluster.node(id).unwrap();
        assert_eq!(node.last_applied(), want, "{id}");
        assert_eq!(
            node.log().unwrap(),
            cluster.node(leader).unwrap().log().unwrap()
        );
    }
}

#[test]
fn a_new_leader_elected_after_compaction_keeps_committing() {
    let mut cluster = new_cluster(5, 26);
    for round in 0..4u64 {
        let (leader, _) = cluster.run_until_leader(500).expect("a leader");
        for n in 0..6 {
            cluster.propose(put(round * 10 + n)).unwrap();
        }
        settle(&mut cluster, 10);
        compact_all(&mut cluster, &round.to_be_bytes());
        cluster.crash(leader);
        settle(&mut cluster, 5);
        cluster.restart(leader);
    }
    settle(&mut cluster, 60);
    let leader = cluster.leader().expect("a leader");
    let index = cluster.propose(put(500)).unwrap();
    settle(&mut cluster, 20);
    for node in cluster.nodes() {
        assert!(node.snapshot_index() > LogIndex::new(18), "{}", node.id());
        assert!(
            node.commit_index() >= index,
            "{} commits after compaction",
            node.id()
        );
        assert_eq!(
            node.term_at(index).unwrap(),
            cluster.node(leader).unwrap().term_at(index).unwrap()
        );
    }
}
