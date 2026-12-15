//! Membership changes on Bedrock-backed nodes: nodes join and leave while the
//! cluster serves writes, and Raft's safety rules hold the whole time. The same
//! scenarios as membership.rs.
#![cfg(feature = "bedrock")]

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use ballot::{
    consensus::Role,
    log::{Command, Entry},
    raft::{ChangeError, RaftCluster},
    storage::{BedrockStorage, Durability, MemMedium, Reopen, Snapshot, SnapshotMeta},
    types::{LogIndex, NodeId, Term},
};

type MemCluster = RaftCluster<BedrockStorage<MemMedium>>;

/// Nodes 1..=size, each on its own in-memory Bedrock journal.
fn new_cluster(size: usize, seed: u64) -> MemCluster {
    let stores = (0..size).map(|_| BedrockStorage::in_memory()).collect();
    RaftCluster::with_stores(stores, seed).expect("fresh journals open")
}

/// Nodes 1..=size, each keeping its journal in dir/n<id>.
fn on_bedrock(
    dir: &Path,
    size: usize,
    seed: u64,
    durability: Durability,
) -> RaftCluster<BedrockStorage> {
    let stores = (1..=size as u64)
        .map(|n| BedrockStorage::open_with(dir.join(NodeId::new(n).to_string()), durability))
        .collect::<Result<_, _>>()
        .unwrap();
    RaftCluster::with_stores(stores, seed).unwrap()
}

fn id(n: u64) -> NodeId {
    NodeId::new(n)
}

fn put(n: u64) -> Command {
    Command::Put {
        key: n.to_le_bytes().to_vec(),
        value: b"v".to_vec(),
    }
}

/// Splitmix64, so every seed picks the same faults and changes each run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Raft's safety rules, checked after every tick on every node, members or
/// not, live or crashed.
struct Checker {
    /// How many nodes the cluster started with, ids 1 up.
    start: u64,
    /// First node seen leading each term.
    leaders: BTreeMap<Term, NodeId>,
    /// Every committed entry any node has applied, by index.
    committed: BTreeMap<LogIndex, Entry>,
}

impl Checker {
    fn check<S: Reopen>(&mut self, cluster: &RaftCluster<S>) {
        for node in cluster.nodes() {
            if node.role() == Role::Leader {
                let first = *self.leaders.entry(node.term()).or_insert(node.id());
                assert_eq!(first, node.id(), "two leaders in term {}", node.term());
            }
            let mut index = node.snapshot_index().next();
            while index <= node.last_applied() {
                let entry = node.applied_entry(index).expect("applied entry");
                match self.committed.get(&index) {
                    Some(seen) => assert_eq!(
                        seen,
                        entry,
                        "{} applied a different entry at {index}",
                        node.id()
                    ),
                    None => {
                        self.committed.insert(index, entry.clone());
                    }
                }
                index = index.next();
            }
        }
    }

    /// Every committed Membership entry changes the one before by exactly
    /// one node, starting from the nodes the cluster began with.
    fn assert_one_node_at_a_time(&self) {
        let mut before: BTreeSet<NodeId> = (1..=self.start).map(id).collect();
        for (index, entry) in &self.committed {
            if let Command::Membership { members } = &entry.command {
                let now: BTreeSet<NodeId> = members.iter().copied().collect();
                let changed = before.symmetric_difference(&now).count();
                assert_eq!(changed, 1, "entry {index} changed {changed} nodes");
                before = now;
            }
        }
    }
}

fn tick<S: Reopen>(cluster: &mut RaftCluster<S>, checker: &mut Checker, ticks: u64) {
    for _ in 0..ticks {
        cluster.tick();
        checker.check(cluster);
    }
}

/// Members according to the leader.
fn members<S: Reopen>(cluster: &RaftCluster<S>) -> Vec<u64> {
    let leader = cluster.leader().expect("a leader");
    let node = cluster.node(leader).unwrap();
    node.members().iter().map(|m| m.get()).collect()
}

/// One leader that has committed everything in its log and no change is
/// running, and every live member holds the same committed log.
fn settled<S: Reopen>(cluster: &RaftCluster<S>) -> bool {
    let Some(leader) = cluster.leader().and_then(|id| cluster.node(id)) else {
        return false;
    };
    let last = leader
        .log()
        .unwrap()
        .last()
        .map_or(LogIndex::ZERO, |e| e.index);
    leader.commit_index() == last
        && leader.catching_up().is_none()
        && leader.config_index() <= leader.commit_index()
        && leader.is_member()
        && leader.members().iter().all(|&member| {
            let node = cluster.node(member).unwrap();
            cluster.is_down(member)
                || (node.commit_index() == leader.commit_index()
                    && node.term() == leader.term()
                    && node.members() == leader.members())
        })
}

fn settle<S: Reopen>(cluster: &mut RaftCluster<S>, checker: &mut Checker, max_ticks: u64) {
    for _ in 0..max_ticks {
        if settled(cluster) {
            return;
        }
        tick(cluster, checker, 1);
    }
    panic!("cluster did not settle in {max_ticks} ticks");
}

fn start(size: usize, seed: u64) -> (MemCluster, Checker) {
    let mut cluster = new_cluster(size, seed);
    let mut checker = Checker {
        start: size as u64,
        leaders: BTreeMap::new(),
        committed: BTreeMap::new(),
    };
    settle(&mut cluster, &mut checker, 500);
    (cluster, checker)
}

fn join(cluster: &mut MemCluster, checker: &mut Checker, n: u64) {
    cluster
        .add_node(id(n), BedrockStorage::in_memory())
        .unwrap();
    for _ in 0..200 {
        match cluster.add_server(id(n)) {
            Ok(()) => return,
            Err(ChangeError::Busy | ChangeError::NotLeader { .. }) => tick(cluster, checker, 1),
            Err(other) => panic!("could not add {}: {other}", id(n)),
        }
    }
    panic!("never able to add {}", id(n));
}

fn leave<S: Reopen>(cluster: &mut RaftCluster<S>, checker: &mut Checker, n: u64) {
    for _ in 0..200 {
        match cluster.remove_server(id(n)) {
            Ok(()) => return,
            Err(ChangeError::Busy | ChangeError::NotLeader { .. }) => tick(cluster, checker, 1),
            Err(other) => panic!("could not remove {}: {other}", id(n)),
        }
    }
    panic!("never able to remove {}", id(n));
}

/// What every node has applied, minus leader no-ops and membership entries.
fn writes<S: Reopen>(cluster: &RaftCluster<S>, node: NodeId) -> Vec<Command> {
    let node = cluster.node(node).unwrap();
    let mut out = Vec::new();
    let mut index = node.snapshot_index().next();
    while index <= node.last_applied() {
        let command = &node.applied_entry(index).unwrap().command;
        if matches!(command, Command::Put { .. }) {
            out.push(command.clone());
        }
        index = index.next();
    }
    out
}

fn compact_all<S: Reopen>(cluster: &mut RaftCluster<S>, min_gap: u64) {
    let ids: Vec<NodeId> = cluster.nodes().iter().map(|n| n.id()).collect();
    for node_id in ids {
        let node = cluster.node_mut(node_id).unwrap();
        let last = node.last_applied();
        if last.get() < node.snapshot_index().get() + min_gap {
            continue;
        }
        let snapshot = Snapshot {
            meta: SnapshotMeta {
                last_index: last,
                last_term: node.term_at(last).unwrap(),
            },
            data: Vec::new(),
            members: Vec::new(),
        };
        node.compact(snapshot).unwrap();
    }
}

#[test]
fn a_new_node_catches_up_and_then_counts_toward_the_majority() {
    for seed in 0..20 {
        let (mut cluster, mut checker) = start(3, seed);
        for n in 0..15 {
            cluster.propose(put(n)).unwrap();
        }
        join(&mut cluster, &mut checker, 4);
        settle(&mut cluster, &mut checker, 500);
        assert_eq!(members(&cluster), [1, 2, 3, 4], "seed {seed}");
        let all: Vec<Command> = (0..15).map(put).collect();
        for n in 1..=4 {
            assert_eq!(writes(&cluster, id(n)), all, "seed {seed} node {n}");
        }
        // Four nodes need three, so losing two must stop commits and
        // losing one must not.
        let leader = cluster.leader().unwrap();
        let others: Vec<NodeId> = (1..=4).map(id).filter(|&n| n != leader).collect();
        cluster.crash(others[0]);
        cluster.propose(put(100)).unwrap();
        tick(&mut cluster, &mut checker, 30);
        assert!(writes(&cluster, leader).contains(&put(100)), "seed {seed}");
        cluster.crash(others[1]);
        cluster.propose(put(101)).unwrap();
        tick(&mut cluster, &mut checker, 30);
        assert!(!writes(&cluster, leader).contains(&put(101)), "seed {seed}");
        checker.assert_one_node_at_a_time();
    }
}

#[test]
fn a_removed_node_stops_counting_and_stays_quiet() {
    for seed in 0..20 {
        let (mut cluster, mut checker) = start(5, seed);
        let leader = cluster.leader().unwrap();
        let victim = (1..=5).map(id).find(|&n| n != leader).unwrap();
        leave(&mut cluster, &mut checker, victim.get());
        settle(&mut cluster, &mut checker, 300);
        assert!(!cluster.node(leader).unwrap().members().contains(&victim));
        let term = cluster.node(leader).unwrap().term();
        // Four nodes need three. With the victim gone and one more node
        // crashed there are still three live members.
        let other = (1..=5)
            .map(id)
            .find(|&n| n != leader && n != victim)
            .unwrap();
        cluster.crash(other);
        cluster.propose(put(1)).unwrap();
        tick(&mut cluster, &mut checker, 400);
        assert!(writes(&cluster, leader).contains(&put(1)), "seed {seed}");
        assert_eq!(cluster.leader(), Some(leader), "seed {seed}");
        assert_eq!(cluster.node(leader).unwrap().term(), term, "seed {seed}");
        checker.assert_one_node_at_a_time();
    }
}

#[test]
fn a_leader_that_removes_itself_hands_over_and_stays_out() {
    for seed in 0..30 {
        let (mut cluster, mut checker) = start(3, seed);
        for n in 0..5 {
            cluster.propose(put(n)).unwrap();
        }
        let old = cluster.leader().unwrap();
        leave(&mut cluster, &mut checker, old.get());
        for _ in 0..600 {
            tick(&mut cluster, &mut checker, 1);
            let removed = cluster.node(old).unwrap();
            if removed.role() != Role::Leader && cluster.leader().is_some_and(|l| l != old) {
                break;
            }
        }
        let new = cluster.leader().expect("a new leader");
        assert_ne!(new, old, "seed {seed}");
        assert_eq!(cluster.node(old).unwrap().role(), Role::Follower);
        cluster.propose(put(50)).unwrap();
        settle(&mut cluster, &mut checker, 500);
        let term = cluster.node(new).unwrap().term();
        tick(&mut cluster, &mut checker, 600);
        assert_eq!(cluster.leaders(), [(new, term)], "seed {seed}: no churn");
        assert!(!cluster.node(old).unwrap().is_member(), "seed {seed}");
        assert!(writes(&cluster, new).contains(&put(50)));
        assert_eq!(members(&cluster).len(), 2);
        checker.assert_one_node_at_a_time();
    }
}

#[test]
fn a_node_that_never_heard_it_was_removed_cannot_depose_the_leader() {
    for seed in 0..20 {
        let (mut cluster, mut checker) = start(3, seed);
        let leader = cluster.leader().unwrap();
        let victim = (1..=3).map(id).find(|&n| n != leader).unwrap();
        let rest: Vec<NodeId> = (1..=3).map(id).filter(|&n| n != victim).collect();
        cluster.net_mut().set_partition(&[victim], &rest, true);
        leave(&mut cluster, &mut checker, victim.get());
        settle(&mut cluster, &mut checker, 300);
        let term = cluster.node(leader).unwrap().term();
        cluster.net_mut().set_partition(&[victim], &rest, false);
        for n in 0..10 {
            cluster.propose(put(n)).unwrap();
            tick(&mut cluster, &mut checker, 60);
        }
        assert_eq!(cluster.leader(), Some(leader), "seed {seed}");
        assert_eq!(cluster.node(leader).unwrap().term(), term, "seed {seed}");
        assert_eq!(writes(&cluster, leader).len(), 10);
        assert_ne!(cluster.node(victim).unwrap().role(), Role::Leader);
    }
}

#[test]
fn a_new_node_catches_up_from_a_snapshot() {
    for seed in 0..20 {
        let (mut cluster, mut checker) = start(3, seed);
        for n in 0..30 {
            cluster.propose(put(n)).unwrap();
            tick(&mut cluster, &mut checker, 1);
        }
        settle(&mut cluster, &mut checker, 300);
        compact_all(&mut cluster, 5);
        let leader = cluster.node(cluster.leader().unwrap()).unwrap();
        assert!(leader.snapshot_index() > LogIndex::new(20), "seed {seed}");
        join(&mut cluster, &mut checker, 4);
        settle(&mut cluster, &mut checker, 500);
        let joined = cluster.node(id(4)).unwrap();
        assert!(joined.snapshot_index() > LogIndex::ZERO, "seed {seed}");
        assert_eq!(members(&cluster), [1, 2, 3, 4]);
        assert_eq!(
            joined.members(),
            cluster.node(cluster.leader().unwrap()).unwrap().members()
        );
        cluster.propose(put(99)).unwrap();
        settle(&mut cluster, &mut checker, 300);
        assert!(writes(&cluster, id(4)).contains(&put(99)));
        checker.assert_one_node_at_a_time();
    }
}

#[test]
fn only_one_change_runs_at_a_time() {
    let (mut cluster, mut checker) = start(3, 1);
    cluster
        .add_node(id(4), BedrockStorage::in_memory())
        .unwrap();
    cluster
        .add_node(id(5), BedrockStorage::in_memory())
        .unwrap();
    cluster.add_server(id(4)).unwrap();
    assert_eq!(cluster.add_server(id(5)), Err(ChangeError::Busy));
    assert_eq!(cluster.remove_server(id(1)), Err(ChangeError::Busy));
    settle(&mut cluster, &mut checker, 500);
    assert_eq!(members(&cluster), [1, 2, 3, 4]);
    cluster.add_server(id(5)).unwrap();
    settle(&mut cluster, &mut checker, 500);
    assert_eq!(members(&cluster), [1, 2, 3, 4, 5]);
    assert_eq!(
        cluster.add_server(id(5)),
        Err(ChangeError::AlreadyMember(id(5)))
    );
    assert_eq!(
        cluster.remove_server(id(9)),
        Err(ChangeError::NotMember(id(9)))
    );
    checker.assert_one_node_at_a_time();
}

#[test]
fn members_survive_a_restart_from_disk_with_and_without_a_snapshot() {
    for compact in [false, true] {
        let dir = common::TempDir::new("membership");
        let mut cluster = on_bedrock(dir.path(), 3, 7, Durability::Buffered);
        let mut checker = Checker {
            start: 3,
            leaders: BTreeMap::new(),
            committed: BTreeMap::new(),
        };
        settle(&mut cluster, &mut checker, 500);
        for n in 0..10 {
            cluster.propose(put(n)).unwrap();
        }
        let store = BedrockStorage::open_with(dir.path().join("n4"), Durability::Buffered).unwrap();
        cluster.add_node(id(4), store).unwrap();
        loop {
            match cluster.add_server(id(4)) {
                Ok(()) => break,
                Err(ChangeError::Busy | ChangeError::NotLeader { .. }) => {
                    tick(&mut cluster, &mut checker, 1)
                }
                Err(other) => panic!("{other}"),
            }
        }
        settle(&mut cluster, &mut checker, 500);
        let leader = cluster.leader().unwrap();
        leave(
            &mut cluster,
            &mut checker,
            if leader == id(1) { 2 } else { 1 },
        );
        settle(&mut cluster, &mut checker, 500);
        let before = members(&cluster);
        assert_eq!(before.len(), 3);
        if compact {
            compact_all(&mut cluster, 1);
        }
        for n in 1..=4 {
            cluster.crash(id(n));
        }
        for n in 1..=4 {
            cluster.restart(id(n));
            if before.contains(&n) {
                let node = cluster.node(id(n)).unwrap();
                let got: Vec<u64> = node.members().iter().map(|m| m.get()).collect();
                assert_eq!(got, before, "compact {compact} node {n}");
            }
        }
        settle(&mut cluster, &mut checker, 800);
        assert_eq!(members(&cluster), before, "compact {compact}");
        cluster.propose(put(50)).unwrap();
        settle(&mut cluster, &mut checker, 300);
        checker.assert_one_node_at_a_time();
    }
}

/// Grow and shrink a cluster under load and faults, then heal and check
/// that it still works.
fn churn(seed: u64, lossy: bool) {
    let mut rng = Rng(seed);
    let (mut cluster, mut checker) = start(3, seed);
    if lossy {
        cluster.net_mut().set_drop_per_thousand(40);
        cluster.net_mut().set_delay_range(0, 3);
        cluster.net_mut().set_reorder_same_tick(true);
    }
    let mut next_node = 4;
    let mut next_write = 0;
    let mut joining: Option<NodeId> = None;
    let mut crashed: Vec<NodeId> = Vec::new();
    for round in 0..30 {
        for _ in 0..rng.below(4) {
            let _ = cluster.propose(put(next_write));
            next_write += 1;
        }
        if let Some(node) = joining
            && cluster.add_server(node).is_ok()
        {
            joining = None;
        }
        if joining.is_none()
            && let Some(leader) = cluster.leader()
        {
            let current: Vec<NodeId> = cluster
                .node(leader)
                .unwrap()
                .members()
                .iter()
                .copied()
                .collect();
            let grow = current.len() <= 3 || (current.len() < 6 && rng.below(2) == 0);
            if grow {
                let node = id(next_node);
                next_node += 1;
                cluster.add_node(node, BedrockStorage::in_memory()).unwrap();
                if cluster.add_server(node).is_err() {
                    joining = Some(node);
                }
            } else {
                let victim = current[rng.below(current.len() as u64) as usize];
                let _ = cluster.remove_server(victim);
            }
        }
        let live: Vec<NodeId> = cluster
            .nodes()
            .iter()
            .map(|n| n.id())
            .filter(|&n| !cluster.is_down(n))
            .collect();
        let everyone: Vec<NodeId> = cluster.nodes().iter().map(|n| n.id()).collect();
        match rng.below(7) {
            0 if crashed.len() < 2 => {
                let victim = live[rng.below(live.len() as u64) as usize];
                cluster.crash(victim);
                crashed.push(victim);
            }
            1 if crashed.len() < 2 => {
                if let Some(leader) = cluster.leader() {
                    cluster.crash(leader);
                    crashed.push(leader);
                }
            }
            2 | 3 => {
                if let Some(node) = crashed.pop() {
                    cluster.restart(node);
                }
            }
            4 => {
                let loner = live[rng.below(live.len() as u64) as usize];
                cluster.net_mut().set_partition(&[loner], &everyone, true);
            }
            5 => {
                if let Some(leader) = cluster.leader() {
                    cluster.net_mut().set_partition(&[leader], &everyone, true);
                }
            }
            6 => cluster.net_mut().set_partition(&everyone, &everyone, false),
            _ => {}
        }
        if round % 3 == 2 {
            compact_all(&mut cluster, 6);
        }
        let ticks = 10 + rng.below(70);
        tick(&mut cluster, &mut checker, ticks);
    }

    // Heal everything and let the cluster finish what it started.
    cluster.net_mut().set_drop_per_thousand(0);
    cluster.net_mut().set_delay(0);
    cluster.net_mut().set_reorder_same_tick(false);
    for node in crashed {
        cluster.restart(node);
    }
    let everyone: Vec<NodeId> = cluster.nodes().iter().map(|n| n.id()).collect();
    cluster.net_mut().set_partition(&everyone, &everyone, false);
    for _ in 0..3000 {
        if let Some(node) = joining
            && cluster.add_server(node).is_ok()
        {
            joining = None;
        }
        if joining.is_none() && settled(&cluster) {
            break;
        }
        tick(&mut cluster, &mut checker, 1);
    }
    assert!(
        settled(&cluster),
        "seed {seed}: did not settle after healing"
    );
    cluster
        .propose(put(next_write))
        .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    settle(&mut cluster, &mut checker, 500);
    // A node that compacted more has fewer writes left, but all of them
    // are the tail of the same history.
    let leader = cluster.leader().unwrap();
    let members: Vec<NodeId> = cluster
        .node(leader)
        .unwrap()
        .members()
        .iter()
        .copied()
        .collect();
    let want = members
        .iter()
        .map(|&member| writes(&cluster, member))
        .max_by_key(|w| w.len())
        .unwrap();
    assert!(want.contains(&put(next_write)), "seed {seed}");
    for member in members {
        let got = writes(&cluster, member);
        assert!(want.ends_with(&got), "seed {seed} {member}");
        assert!(got.contains(&put(next_write)), "seed {seed} {member}");
    }
    checker.assert_one_node_at_a_time();
}

#[test]
fn churn_keeps_one_leader_per_term_and_one_committed_log() {
    for seed in 0..150 {
        churn(seed, false);
    }
}

#[test]
fn churn_on_a_lossy_network_keeps_one_leader_per_term_and_one_committed_log() {
    for seed in 0..150 {
        churn(seed, true);
    }
}
