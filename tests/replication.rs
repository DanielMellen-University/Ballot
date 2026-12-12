use std::collections::BTreeMap;

use ballot::{
    consensus::Role,
    log::{Command, Entry},
    raft::RaftCluster,
    types::{LogIndex, NodeId, Term},
};

fn id(n: u64) -> NodeId {
    NodeId::new(n)
}

fn put(n: u64) -> Command {
    Command::Put {
        key: n.to_le_bytes().to_vec(),
        value: b"v".to_vec(),
    }
}

/// Client commands in `entries`, leaving out leader no-ops.
fn commands(entries: &[Entry]) -> Vec<Command> {
    entries
        .iter()
        .filter(|e| e.command != Command::Noop)
        .map(|e| e.command.clone())
        .collect()
}

/// Raft safety rules, checked after every tick.
#[derive(Default)]
struct Checker {
    /// First node seen leading each term.
    leaders: BTreeMap<Term, NodeId>,
    /// Every committed entry seen so far; `committed[i]` is index i + 1.
    committed: Vec<Entry>,
    /// Term and commit index of each live leader at the last check.
    leader_commits: BTreeMap<NodeId, (Term, LogIndex)>,
}

impl Checker {
    fn check(&mut self, cluster: &RaftCluster) {
        let logs: Vec<Vec<Entry>> = cluster.nodes().iter().map(|n| n.log().unwrap()).collect();
        for (node, log) in cluster.nodes().iter().zip(&logs) {
            let commit = node.commit_index().get() as usize;
            assert!(commit <= log.len(), "{} committed past its log", node.id());
            assert_eq!(
                node.applied(),
                &log[..commit],
                "{} applies exactly its committed prefix, in order",
                node.id()
            );
            // State machine safety: a committed index never changes.
            for (i, entry) in log[..commit].iter().enumerate() {
                match self.committed.get(i) {
                    Some(seen) => {
                        assert_eq!(seen, entry, "{} changed a committed entry", node.id())
                    }
                    None => self.committed.push(entry.clone()),
                }
            }
            if node.role() != Role::Leader || cluster.is_down(node.id()) {
                self.leader_commits.remove(&node.id());
                continue;
            }
            // Election safety: at most one leader per term.
            let first = *self.leaders.entry(node.term()).or_insert(node.id());
            assert_eq!(first, node.id(), "two leaders in term {}", node.term());
            // A leader only moves its commit index onto its own term's entries.
            if let Some(&(term, before)) = self.leader_commits.get(&node.id())
                && term == node.term()
                && node.commit_index() > before
            {
                assert_eq!(
                    log[commit - 1].term,
                    node.term(),
                    "{} committed by counting an older term",
                    node.id()
                );
            }
            self.leader_commits
                .insert(node.id(), (node.term(), node.commit_index()));
        }
        // Log matching: equal index and term means equal prefixes.
        for (a, left) in logs.iter().enumerate() {
            for right in &logs[a + 1..] {
                let common = left.len().min(right.len());
                if let Some(k) = (0..common).rev().find(|&k| left[k].term == right[k].term) {
                    assert_eq!(
                        left[..=k],
                        right[..=k],
                        "logs agree on a term but not the prefix"
                    );
                }
            }
        }
    }
}

/// One leader, and every live node holds its whole log as committed.
fn converged(cluster: &RaftCluster) -> bool {
    let Some(leader) = cluster.leader().and_then(|id| cluster.node(id)) else {
        return false;
    };
    let log = leader.log().unwrap();
    leader.commit_index().get() == log.len() as u64
        && cluster
            .nodes()
            .iter()
            .filter(|n| !cluster.is_down(n.id()))
            .all(|n| {
                n.term() == leader.term()
                    && n.commit_index() == leader.commit_index()
                    && n.log().unwrap() == log
            })
}

fn tick(cluster: &mut RaftCluster, checker: &mut Checker, ticks: u64) {
    for _ in 0..ticks {
        cluster.tick();
        checker.check(cluster);
    }
}

fn settle(cluster: &mut RaftCluster, checker: &mut Checker, max_ticks: u64) -> NodeId {
    for _ in 0..max_ticks {
        if converged(cluster) {
            return cluster.leader().unwrap();
        }
        tick(cluster, checker, 1);
    }
    panic!("cluster did not converge in {max_ticks} ticks");
}

#[test]
fn heartbeats_keep_one_leader_with_no_election_churn() {
    for size in [3, 5] {
        for seed in 0..40 {
            let mut cluster = RaftCluster::new(size, seed);
            let mut checker = Checker::default();
            let leader = settle(&mut cluster, &mut checker, 500);
            let term = cluster.node(leader).unwrap().term();
            for _ in 0..1000 {
                tick(&mut cluster, &mut checker, 1);
                assert_eq!(
                    cluster.leaders(),
                    [(leader, term)],
                    "size {size} seed {seed}"
                );
            }
            for node in cluster.nodes() {
                assert_eq!((node.term(), node.leader()), (term, Some(leader)));
            }
        }
    }
}

#[test]
fn writes_commit_on_every_node_and_apply_in_order() {
    for size in [3, 5] {
        for seed in 0..30 {
            let mut cluster = RaftCluster::new(size, seed);
            let mut checker = Checker::default();
            settle(&mut cluster, &mut checker, 500);
            let mut proposed = Vec::new();
            for n in 0..25 {
                cluster.propose(put(n)).unwrap();
                proposed.push(put(n));
                if n % 3 == 0 {
                    tick(&mut cluster, &mut checker, 1);
                }
            }
            settle(&mut cluster, &mut checker, 200);
            for node in cluster.nodes() {
                assert_eq!(
                    commands(node.applied()),
                    proposed,
                    "size {size} seed {seed}"
                );
            }
        }
    }
}

#[test]
fn a_write_commits_on_a_bare_majority_and_crashed_nodes_catch_up() {
    let mut cluster = RaftCluster::new(5, 3);
    let mut checker = Checker::default();
    let leader = settle(&mut cluster, &mut checker, 500);
    let down: Vec<NodeId> = (1..=5).map(id).filter(|&n| n != leader).take(2).collect();
    for &node in &down {
        cluster.crash(node);
    }
    let index = cluster.propose(put(1)).unwrap();
    tick(&mut cluster, &mut checker, 10);
    for node in cluster.nodes() {
        let has_it = commands(node.applied()) == [put(1)];
        assert_eq!(has_it, !down.contains(&node.id()), "{}", node.id());
    }
    assert!(cluster.node(leader).unwrap().commit_index() >= index);
    for &node in &down {
        cluster.restart(node);
    }
    settle(&mut cluster, &mut checker, 500);
    for node in cluster.nodes() {
        assert_eq!(commands(node.applied()), [put(1)]);
    }
}

#[test]
fn nothing_commits_without_a_majority() {
    let mut cluster = RaftCluster::new(5, 8);
    let mut checker = Checker::default();
    let leader = settle(&mut cluster, &mut checker, 500);
    for node in (1..=5).map(id).filter(|&n| n != leader).take(3) {
        cluster.crash(node);
    }
    let index = cluster.propose(put(1)).unwrap();
    tick(&mut cluster, &mut checker, 200);
    assert!(cluster.node(leader).unwrap().commit_index() < index);
    assert!(commands(cluster.node(leader).unwrap().applied()).is_empty());
}

#[test]
fn a_single_node_cluster_commits_alone() {
    let mut cluster = RaftCluster::new(1, 4);
    let mut checker = Checker::default();
    settle(&mut cluster, &mut checker, 100);
    let index = cluster.propose(put(7)).unwrap();
    assert_eq!(cluster.node(id(1)).unwrap().commit_index(), index);
    assert_eq!(commands(cluster.node(id(1)).unwrap().applied()), [put(7)]);
}
