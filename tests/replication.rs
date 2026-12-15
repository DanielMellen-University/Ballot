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
fn duplicated_messages_change_nothing_about_what_commits() {
    for size in [3, 5] {
        for seed in 0..20 {
            let mut cluster = RaftCluster::new(size, seed);
            assert!(cluster.net_mut().set_duplicate_per_thousand(500));
            cluster.net_mut().set_delay_range(0, 3);
            cluster.net_mut().set_reorder_same_tick(true);
            let mut checker = Checker::default();
            settle(&mut cluster, &mut checker, 500);
            let proposed: Vec<Command> = (0..20).map(put).collect();
            for command in &proposed {
                cluster.propose(command.clone()).unwrap();
                tick(&mut cluster, &mut checker, 2);
            }
            settle(&mut cluster, &mut checker, 300);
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

/// Every node except `leader`.
fn others(cluster: &RaftCluster, leader: NodeId) -> Vec<NodeId> {
    cluster
        .nodes()
        .iter()
        .map(|n| n.id())
        .filter(|&n| n != leader)
        .collect()
}

#[test]
fn a_cut_off_leader_loses_its_uncommitted_entries_when_it_rejoins() {
    for seed in 0..20 {
        let mut cluster = RaftCluster::new(5, seed);
        let mut checker = Checker::default();
        let old = settle(&mut cluster, &mut checker, 500);
        cluster.propose(put(1)).unwrap();
        settle(&mut cluster, &mut checker, 200);

        let rest = others(&cluster, old);
        cluster.net_mut().set_partition(&[old], &rest, true);
        for n in 100..103 {
            cluster.propose_to(old, put(n)).unwrap();
        }
        tick(&mut cluster, &mut checker, 5);
        assert_eq!(
            commands(&cluster.node(old).unwrap().log().unwrap()).len(),
            4,
            "seed {seed}: stale entries sit in the old leader's log"
        );
        let new = (0..500)
            .find_map(|_| {
                tick(&mut cluster, &mut checker, 1);
                cluster.leader().filter(|&l| l != old)
            })
            .expect("majority elects a new leader");
        cluster.propose_to(new, put(2)).unwrap();
        tick(&mut cluster, &mut checker, 20);

        cluster.net_mut().set_partition(&[old], &rest, false);
        settle(&mut cluster, &mut checker, 500);
        for node in cluster.nodes() {
            assert_eq!(
                commands(&node.log().unwrap()),
                [put(1), put(2)],
                "seed {seed}"
            );
            assert_eq!(commands(node.applied()), [put(1), put(2)], "seed {seed}");
        }
    }
}

#[test]
fn an_old_term_entry_on_a_majority_commits_only_through_the_new_leaders_noop() {
    for seed in 0..20 {
        let mut cluster = RaftCluster::new(5, seed);
        let mut checker = Checker::default();
        let old = settle(&mut cluster, &mut checker, 500);
        let old_term = cluster.node(old).unwrap().term();
        let rest = others(&cluster, old);
        let (holders, missing) = rest.split_at(2);
        // Two followers get the entry but their replies never arrive, so
        // the old leader stores it on a majority without knowing.
        cluster.net_mut().set_partition(&[old], missing, true);
        for &f in holders {
            cluster.net_mut().set_link_blocked(f, old, true);
        }
        let index = cluster.propose(put(1)).unwrap();
        tick(&mut cluster, &mut checker, 2);
        assert_eq!(
            cluster.node(old).unwrap().commit_index(),
            index.prev().unwrap()
        );
        for &f in holders {
            assert_eq!(
                cluster.node(f).unwrap().log().unwrap().len() as u64,
                index.get()
            );
        }

        cluster.crash(old);
        cluster.net_mut().set_partition(&[old], missing, false);
        for &f in holders {
            cluster.net_mut().set_link_blocked(f, old, false);
        }
        let new = settle(&mut cluster, &mut checker, 1000);
        assert!(
            holders.contains(&new),
            "seed {seed}: only a node with the entry can win"
        );
        let leader = cluster.node(new).unwrap();
        assert!(leader.term() > old_term);
        let log = leader.log().unwrap();
        let committed = &log[..leader.commit_index().get() as usize];
        assert_eq!(committed.last().unwrap().term, leader.term(), "seed {seed}");
        assert_eq!(committed.last().unwrap().command, Command::Noop);
        assert_eq!(log[index.get() as usize - 1].term, old_term);

        cluster.restart(old);
        settle(&mut cluster, &mut checker, 500);
        for node in cluster.nodes() {
            assert_eq!(commands(node.applied()), [put(1)], "seed {seed}");
        }
    }
}

#[test]
fn committed_writes_survive_a_leader_crash_and_the_old_leader_catches_up() {
    for seed in 0..20 {
        let mut cluster = RaftCluster::new(5, seed);
        let mut checker = Checker::default();
        let old = settle(&mut cluster, &mut checker, 500);
        for n in 0..5 {
            cluster.propose(put(n)).unwrap();
        }
        settle(&mut cluster, &mut checker, 200);
        cluster.crash(old);
        let new = settle(&mut cluster, &mut checker, 1000);
        assert_ne!(new, old);
        for n in 5..10 {
            cluster.propose(put(n)).unwrap();
        }
        settle(&mut cluster, &mut checker, 200);
        cluster.restart(old);
        settle(&mut cluster, &mut checker, 500);
        let expected: Vec<Command> = (0..10).map(put).collect();
        for node in cluster.nodes() {
            assert_eq!(commands(node.applied()), expected, "seed {seed}");
        }
    }
}

/// SplitMix64 for choosing faults in the chaos test.
fn next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Writes under drops, delay, reorder, partitions and crashes, with the
/// safety checker running every tick. Then heal and check convergence.
fn chaos(size: usize, seed: u64) {
    let ids: Vec<NodeId> = (1..=size as u64).map(id).collect();
    let mut cluster = RaftCluster::new(size, seed);
    let mut checker = Checker::default();
    let mut rng = seed ^ 0x5eed;
    assert!(cluster.net_mut().set_drop_per_thousand(100));
    assert!(cluster.net_mut().set_delay_range(0, 3));
    cluster.net_mut().set_reorder_same_tick(true);
    let mut proposed = 0;
    for t in 0..1200u64 {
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
                    let cut = (next(&mut rng) as usize % size, size / 2);
                    let minority: Vec<NodeId> =
                        (0..cut.1).map(|k| ids[(cut.0 + k) % size]).collect();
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
        if t % 8 == 0 && cluster.propose(put(proposed)).is_ok() {
            proposed += 1;
        }
        tick(&mut cluster, &mut checker, 1);
    }

    cluster.net_mut().set_partition(&ids, &ids, false);
    assert!(cluster.net_mut().set_drop_per_thousand(0));
    cluster.net_mut().set_delay(0);
    cluster.net_mut().set_reorder_same_tick(false);
    for &node in &ids {
        cluster.restart(node);
    }
    let leader = settle(&mut cluster, &mut checker, 3000);
    let applied = commands(cluster.node(leader).unwrap().applied());
    assert!(
        !applied.is_empty(),
        "size {size} seed {seed}: some writes commit"
    );
    let mut unique = applied.clone();
    unique.sort_by_key(|c| format!("{c:?}"));
    unique.dedup();
    assert_eq!(
        unique.len(),
        applied.len(),
        "size {size} seed {seed}: no write applied twice"
    );
    for node in cluster.nodes() {
        assert_eq!(commands(node.applied()), applied, "size {size} seed {seed}");
    }
}

#[test]
fn three_node_replication_survives_faults_across_seeds() {
    for seed in 0..25 {
        chaos(3, seed);
    }
}

#[test]
fn five_node_replication_survives_faults_across_seeds() {
    for seed in 0u64..25 {
        chaos(5, seed.wrapping_mul(0x2545_f491).wrapping_add(11));
    }
}
