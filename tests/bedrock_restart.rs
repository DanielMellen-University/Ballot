//! Crash and restart on Bedrock storage: nodes and whole clusters come back
//! from their journals with their votes and logs, and committed writes
//! are never lost. The same scenarios as restart.rs.
#![cfg(feature = "bedrock")]

mod common;

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;

use ballot::{
    consensus::{Node, Role},
    election::RequestVote,
    kv::{KvClient, KvCluster},
    log::{ClientId, Command, Entry},
    raft::{AppendEntries, Raft, RaftCluster, RaftMessage},
    sim_network::Message,
    storage::{BedrockStorage, Durability, Reopen, Storage, StorageError},
    types::{LogIndex, NodeId, Term},
};
use common::TempDir;

type BedrockCluster = RaftCluster<BedrockStorage>;

/// Nodes 1..=size, each keeping its journal in dir/n<id>. Calling this again
/// on the same dir restarts the whole cluster from its journals.
fn on_bedrock(
    dir: &std::path::Path,
    size: usize,
    seed: u64,
    durability: Durability,
) -> Result<BedrockCluster, StorageError> {
    let stores = (1..=size as u64)
        .map(|n| BedrockStorage::open_with(dir.join(NodeId::new(n).to_string()), durability))
        .collect::<Result<_, _>>()?;
    RaftCluster::with_stores(stores, seed)
}

fn kv_on_bedrock(
    dir: &std::path::Path,
    size: usize,
    seed: u64,
    durability: Durability,
) -> Result<KvCluster<BedrockStorage>, StorageError> {
    Ok(KvCluster::from_raft(on_bedrock(
        dir, size, seed, durability,
    )?))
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

fn commands(entries: &[Entry]) -> Vec<Command> {
    entries
        .iter()
        .filter(|e| e.command != Command::Noop)
        .map(|e| e.command.clone())
        .collect()
}

/// Raft safety rules, checked after every tick. It outlives any one
/// cluster value, so it also checks across full restarts from disk.
#[derive(Default)]
struct Checker {
    /// First node seen leading each term.
    leaders: BTreeMap<Term, NodeId>,
    /// Vote seen per node and term. A vote must never change, even when
    /// the node crashes and comes back in the same term.
    votes: BTreeMap<(NodeId, Term), NodeId>,
    /// Longest committed prefix seen; `committed[i]` is index i + 1.
    committed: Vec<Entry>,
}

impl Checker {
    fn check<S: Reopen>(&mut self, cluster: &RaftCluster<S>) {
        let logs: Vec<Vec<Entry>> = cluster.nodes().iter().map(|n| n.log().unwrap()).collect();
        for (node, log) in cluster.nodes().iter().zip(&logs) {
            let commit = node.commit_index().get() as usize;
            assert!(commit <= log.len(), "{} committed past its log", node.id());
            assert_eq!(
                node.applied(),
                &log[..commit],
                "{} applies its prefix",
                node.id()
            );
            // A committed entry never changes and is never lost: every
            // node's log still holds what it once had committed.
            for (i, entry) in log[..commit].iter().enumerate() {
                match self.committed.get(i) {
                    Some(seen) => {
                        assert_eq!(seen, entry, "{} changed a committed entry", node.id())
                    }
                    None => self.committed.push(entry.clone()),
                }
            }
            if let Some(vote) = node.voted_for() {
                let first = *self.votes.entry((node.id(), node.term())).or_insert(vote);
                assert_eq!(
                    first,
                    vote,
                    "{} voted twice in term {}",
                    node.id(),
                    node.term()
                );
            }
            if node.role() == Role::Leader && !cluster.is_down(node.id()) {
                let first = *self.leaders.entry(node.term()).or_insert(node.id());
                assert_eq!(first, node.id(), "two leaders in term {}", node.term());
            }
        }
        for (a, left) in logs.iter().enumerate() {
            for right in &logs[a + 1..] {
                let common = left.len().min(right.len());
                if let Some(k) = (0..common).rev().find(|&k| left[k].term == right[k].term) {
                    assert_eq!(left[..=k], right[..=k], "logs share a term, not a prefix");
                }
            }
        }
    }

    /// Every entry ever committed is still in `log`, in place.
    fn nothing_lost(&self, log: &[Entry]) {
        assert!(
            log.len() >= self.committed.len(),
            "committed entries went missing"
        );
        assert_eq!(log[..self.committed.len()], self.committed[..]);
    }
}

fn converged<S: Reopen>(cluster: &RaftCluster<S>) -> bool {
    let Some(leader) = cluster.leader().and_then(|id| cluster.node(id)) else {
        return false;
    };
    let log = leader.log().unwrap();
    leader.commit_index().get() == log.len() as u64
        && cluster
            .nodes()
            .iter()
            .filter(|n| !cluster.is_down(n.id()))
            .all(|n| n.commit_index() == leader.commit_index() && n.log().unwrap() == log)
}

fn tick<S: Reopen>(cluster: &mut RaftCluster<S>, checker: &mut Checker, ticks: u64) {
    for _ in 0..ticks {
        cluster.tick();
        checker.check(cluster);
    }
}

fn settle<S: Reopen>(cluster: &mut RaftCluster<S>, checker: &mut Checker, max: u64) -> NodeId {
    for _ in 0..max {
        if converged(cluster) {
            return cluster.leader().unwrap();
        }
        tick(cluster, checker, 1);
    }
    panic!("cluster did not converge in {max} ticks");
}

fn disk(dir: &TempDir, size: usize, seed: u64) -> BedrockCluster {
    on_bedrock(dir.path(), size, seed, Durability::Fsync).unwrap()
}

fn vote_request(term: u64, candidate: u64) -> Message<RaftMessage> {
    Message {
        from: id(candidate),
        to: id(1),
        payload: RaftMessage::RequestVote(RequestVote {
            term: Term::new(term),
            candidate: id(candidate),
            last_log_index: LogIndex::new(10),
            last_log_term: Term::new(term),
        }),
    }
}

fn granted(out: &[Message<RaftMessage>]) -> bool {
    match out {
        [
            Message {
                payload: RaftMessage::RequestVoteReply(reply),
                ..
            },
        ] => reply.granted,
        other => panic!("expected one vote reply, got {other:?}"),
    }
}

fn open_node(dir: &TempDir) -> Raft<BedrockStorage> {
    let store = BedrockStorage::open(dir.path()).unwrap();
    Raft::new(Node::open(id(1), store).unwrap(), vec![id(2), id(3)], 1).unwrap()
}

#[test]
fn a_restarted_node_keeps_its_vote_and_log() {
    let dir = TempDir::new("vote");
    let mut node = open_node(&dir);
    assert!(granted(&node.handle(vote_request(5, 2)).unwrap()));
    let entries = vec![
        Entry::new(LogIndex::new(1), Term::new(5), put(1)),
        Entry::new(LogIndex::new(2), Term::new(5), put(2)),
    ];
    node.handle(Message {
        from: id(2),
        to: id(1),
        payload: RaftMessage::AppendEntries(AppendEntries {
            term: Term::new(5),
            leader_id: id(2),
            prev_log_index: LogIndex::ZERO,
            prev_log_term: Term::ZERO,
            entries: entries.clone(),
            leader_commit: LogIndex::new(1),
            round: 1,
        }),
    })
    .unwrap();
    drop(node);

    let mut node = open_node(&dir);
    assert_eq!((node.term(), node.voted_for()), (Term::new(5), Some(id(2))));
    assert_eq!(node.log().unwrap(), entries);
    assert_eq!(
        node.commit_index(),
        LogIndex::ZERO,
        "relearned from the leader"
    );
    assert!(
        !granted(&node.handle(vote_request(5, 3)).unwrap()),
        "no second vote in term 5"
    );
    assert!(
        granted(&node.handle(vote_request(5, 2)).unwrap()),
        "same vote again is fine"
    );
    assert!(
        granted(&node.handle(vote_request(6, 3)).unwrap()),
        "a new term is free"
    );
    drop(node);
    let node = open_node(&dir);
    assert_eq!((node.term(), node.voted_for()), (Term::new(6), Some(id(3))));
}

#[test]
fn a_candidate_restarted_mid_election_keeps_its_self_vote() {
    let dir = TempDir::new("self-vote");
    let mut node = open_node(&dir);
    node.set_timeout(1);
    assert_eq!(node.tick().unwrap().len(), 2, "asks both peers");
    let term = node.term();
    drop(node);
    let mut node = open_node(&dir);
    assert_eq!((node.term(), node.voted_for()), (term, Some(id(1))));
    assert_eq!(node.role(), Role::Follower);
    assert!(!granted(&node.handle(vote_request(term.get(), 2)).unwrap()));
}

#[test]
fn leader_and_follower_crashes_on_disk_lose_nothing() {
    for seed in 0..4 {
        let dir = TempDir::new("leader-crash");
        let mut cluster = disk(&dir, 5, seed);
        let mut checker = Checker::default();
        let leader = settle(&mut cluster, &mut checker, 500);
        for n in 0..5 {
            cluster.propose(put(n)).unwrap();
        }
        settle(&mut cluster, &mut checker, 200);

        let follower = cluster
            .nodes()
            .iter()
            .map(|n| n.id())
            .find(|&n| n != leader)
            .unwrap();
        cluster.crash(follower);
        cluster.crash(leader);
        let new = settle(&mut cluster, &mut checker, 1000);
        assert_ne!(new, leader);
        for n in 5..10 {
            cluster.propose(put(n)).unwrap();
        }
        settle(&mut cluster, &mut checker, 200);
        cluster.restart(leader);
        cluster.restart(follower);
        assert!(
            !cluster.node(follower).unwrap().log().unwrap().is_empty(),
            "log reloaded"
        );
        settle(&mut cluster, &mut checker, 500);
        let expected: Vec<Command> = (0..10).map(put).collect();
        for node in cluster.nodes() {
            assert_eq!(commands(node.applied()), expected, "seed {seed}");
        }
    }
}

#[test]
fn a_majority_crash_stalls_writes_until_it_recovers_from_disk() {
    let dir = TempDir::new("majority");
    let mut cluster = disk(&dir, 5, 3);
    let mut checker = Checker::default();
    let leader = settle(&mut cluster, &mut checker, 500);
    cluster.propose(put(0)).unwrap();
    settle(&mut cluster, &mut checker, 200);
    let others: Vec<NodeId> = cluster
        .nodes()
        .iter()
        .map(|n| n.id())
        .filter(|&n| n != leader)
        .collect();
    for &node in &others[..3] {
        cluster.crash(node);
    }
    let before = cluster.node(leader).unwrap().commit_index();
    cluster.propose(put(1)).unwrap();
    tick(&mut cluster, &mut checker, 200);
    assert_eq!(
        cluster.node(leader).unwrap().commit_index(),
        before,
        "no majority"
    );
    for &node in &others[..3] {
        cluster.restart(node);
    }
    settle(&mut cluster, &mut checker, 1000);
    for node in cluster.nodes() {
        assert_eq!(commands(node.applied()), [put(0), put(1)]);
    }
}

#[test]
fn a_whole_cluster_restarts_from_its_directories() {
    for seed in 0..4 {
        let dir = TempDir::new("full");
        let mut checker = Checker::default();
        let mut cluster = disk(&dir, 3, seed);
        settle(&mut cluster, &mut checker, 500);
        for n in 0..6 {
            cluster.propose(put(n)).unwrap();
        }
        settle(&mut cluster, &mut checker, 300);
        let saved: Vec<(Term, Option<NodeId>, Vec<Entry>)> = cluster
            .nodes()
            .iter()
            .map(|n| (n.term(), n.voted_for(), n.log().unwrap()))
            .collect();

        // Every node crashes and comes back inside the same cluster.
        for n in 1..=3 {
            cluster.crash(id(n));
        }
        for n in 1..=3 {
            cluster.restart(id(n));
        }
        settle(&mut cluster, &mut checker, 1000);

        // Then the whole process goes away and a new one opens the files.
        drop(cluster);
        let mut cluster = on_bedrock(dir.path(), 3, seed + 100, Durability::Fsync).unwrap();
        for (node, (term, _, log)) in cluster.nodes().iter().zip(&saved) {
            assert!(node.term() >= *term);
            assert_eq!(node.log().unwrap()[..log.len()], log[..], "log kept");
            assert!(node.applied().is_empty(), "applied state starts over");
        }
        settle(&mut cluster, &mut checker, 1000);
        cluster.propose(put(6)).unwrap();
        let leader = settle(&mut cluster, &mut checker, 300);
        let applied = cluster.node(leader).unwrap().applied().to_vec();
        checker.nothing_lost(&applied);
        assert_eq!(
            commands(&applied),
            (0..7).map(put).collect::<Vec<_>>(),
            "seed {seed}"
        );
    }
}

#[test]
fn a_half_written_record_left_by_a_crash_is_dropped_on_restart() {
    let dir = TempDir::new("torn-cluster");
    let mut cluster = disk(&dir, 3, 9);
    let mut checker = Checker::default();
    let leader = settle(&mut cluster, &mut checker, 500);
    for n in 0..4 {
        cluster.propose(put(n)).unwrap();
    }
    settle(&mut cluster, &mut checker, 200);
    let victim = cluster
        .nodes()
        .iter()
        .map(|n| n.id())
        .find(|&n| n != leader)
        .unwrap();
    cluster.crash(victim);
    let before = cluster.node(victim).unwrap().log().unwrap();
    // The crash hit while the next append was half on disk.
    let path = dir.path().join(victim.to_string()).join("raftlog");
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&[60, 0, 0, 0, 0xde, 0xad, 0xbe, 0xef, 1, 2, 3])
        .unwrap();
    drop(file);
    cluster.restart(victim);
    assert_eq!(cluster.node(victim).unwrap().log().unwrap(), before);
    cluster.propose(put(4)).unwrap();
    settle(&mut cluster, &mut checker, 300);
    for node in cluster.nodes() {
        assert_eq!(
            commands(node.applied()),
            (0..5).map(put).collect::<Vec<_>>()
        );
    }
}

#[test]
fn kv_data_comes_back_after_a_full_restart() {
    let dir = TempDir::new("kv-full");
    let nodes = || (1..=3).map(id).collect::<Vec<_>>();
    {
        let mut cluster = kv_on_bedrock(dir.path(), 3, 5, Durability::Fsync).unwrap();
        let mut client = KvClient::new(ClientId::new(1), nodes());
        assert_eq!(client.put(&mut cluster, b"a", b"1", 500), Ok(None));
        assert_eq!(client.put(&mut cluster, b"b", b"2", 500), Ok(None));
        assert_eq!(
            client.delete(&mut cluster, b"a", 500),
            Ok(Some(b"1".to_vec()))
        );
    }
    let mut cluster = kv_on_bedrock(dir.path(), 3, 6, Durability::Fsync).unwrap();
    for node in cluster.ids() {
        assert!(
            cluster.store(node).unwrap().is_empty(),
            "rebuilt from the log"
        );
    }
    // The client's session is replayed too, so a new client id starts fresh.
    let mut client = KvClient::new(ClientId::new(2), nodes());
    assert_eq!(
        client.get(&mut cluster, b"b", 1000),
        Ok(Some(b"2".to_vec()))
    );
    assert_eq!(client.get(&mut cluster, b"a", 500), Ok(None));
    for _ in 0..20 {
        cluster.tick();
    }
    for node in cluster.ids() {
        assert_eq!(cluster.store(node).unwrap().get(b"b"), Some(&b"2"[..]));
    }
}

/// SplitMix64, so every seed replays the same faults.
fn next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn faulty(dir: &TempDir, size: usize, seed: u64) -> BedrockCluster {
    let mut cluster = on_bedrock(dir.path(), size, seed, Durability::Buffered).unwrap();
    assert!(cluster.net_mut().set_drop_per_thousand(100));
    assert!(cluster.net_mut().set_delay_range(0, 3));
    cluster.net_mut().set_reorder_same_tick(true);
    cluster
}

/// Writes while nodes, leaders, majorities and the whole cluster crash and
/// restart from disk, with the safety checker running every tick.
fn crash_restart(size: usize, seed: u64) {
    let ctx = format!("size {size} seed {seed}");
    let dir = TempDir::new("chaos");
    let ids: Vec<NodeId> = (1..=size as u64).map(id).collect();
    let mut cluster = faulty(&dir, size, seed);
    let mut checker = Checker::default();
    let mut rng = seed ^ 0xd15c;
    let mut proposed = 0;
    for t in 0..1000u64 {
        if t % 50 == 0 {
            for &node in &ids {
                cluster.restart(node);
            }
            match next(&mut rng) % 5 {
                0 => {}
                1 => cluster.crash(ids[next(&mut rng) as usize % size]),
                2 => {
                    if let Some(leader) = cluster.leader() {
                        cluster.crash(leader);
                    }
                }
                3 => {
                    let at = next(&mut rng) as usize % size;
                    for k in 0..size / 2 + 1 {
                        cluster.crash(ids[(at + k) % size]);
                    }
                }
                _ => {
                    drop(cluster);
                    cluster = faulty(&dir, size, seed ^ t);
                }
            }
        }
        if t % 6 == 0 && cluster.propose(put(proposed)).is_ok() {
            proposed += 1;
        }
        tick(&mut cluster, &mut checker, 1);
    }

    drop(cluster);
    let mut cluster = on_bedrock(dir.path(), size, seed, Durability::Buffered).unwrap();
    let leader = settle(&mut cluster, &mut checker, 3000);
    let applied = cluster.node(leader).unwrap().applied().to_vec();
    checker.nothing_lost(&applied);
    let writes = commands(&applied);
    assert!(!writes.is_empty(), "{ctx}: some writes commit");
    let mut unique = writes.clone();
    unique.sort_by_key(|c| format!("{c:?}"));
    unique.dedup();
    assert_eq!(unique.len(), writes.len(), "{ctx}: no write applied twice");
    for node in cluster.nodes() {
        assert_eq!(node.applied(), &applied[..], "{ctx}");
    }
}

#[test]
fn three_node_crash_restart_workloads_on_disk_stay_safe() {
    for seed in 0..8 {
        crash_restart(3, seed);
    }
}

#[test]
fn five_node_crash_restart_workloads_on_disk_stay_safe() {
    for seed in 0u64..6 {
        crash_restart(5, seed.wrapping_mul(0x2545_f491).wrapping_add(3));
    }
}

#[test]
fn reopen_reads_the_directory_again() {
    let dir = TempDir::new("reopen");
    let mut store = BedrockStorage::open(dir.path()).unwrap();
    store
        .append(&[Entry::new(LogIndex::new(1), Term::new(1), put(1))])
        .unwrap();
    fs::remove_file(dir.path().join("raftlog")).unwrap();
    let store = store.reopen().unwrap();
    assert_eq!(
        store.last_index().unwrap(),
        LogIndex::ZERO,
        "nothing cached survives"
    );
}
