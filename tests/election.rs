use std::collections::BTreeMap;

use ballot::{
    consensus::{Node, Role},
    election::{Cluster, ElectionMessage, Elector, RequestVote},
    log::{Command, Entry},
    sim_network::Message,
    storage::{MemStorage, Storage},
    types::{LogIndex, NodeId, Term},
};

/// Tick until a leader emerges, asserting no term ever has two leaders.
fn elect(cluster: &mut Cluster, max_ticks: u64) -> (NodeId, Term) {
    let mut leader_by_term: BTreeMap<Term, NodeId> = BTreeMap::new();
    for _ in 0..max_ticks {
        cluster.tick();
        for (id, term) in cluster.leaders() {
            let known = leader_by_term.entry(term).or_insert(id);
            assert_eq!(*known, id, "two leaders in term {term:?}");
        }
        if let Some(&leader) = cluster.leaders().first() {
            assert_eq!(cluster.leaders().len(), 1, "exactly one leader");
            return leader;
        }
    }
    panic!("no leader after {max_ticks} ticks");
}

#[test]
fn three_node_clusters_elect_exactly_one_leader_across_seeds() {
    for seed in 0u64..200 {
        let mut cluster = Cluster::new(3, seed);
        let (leader, term) = elect(&mut cluster, 500);
        assert!(term >= Term::new(1), "seed {seed}");
        let leaders: Vec<_> = cluster
            .electors()
            .iter()
            .filter(|e| e.role() == Role::Leader)
            .collect();
        assert_eq!(leaders.len(), 1, "seed {seed}");
        assert_eq!(leaders[0].id(), leader, "seed {seed}");
        assert_eq!(leaders[0].leader(), Some(leader), "seed {seed}");
    }
}

#[test]
fn five_node_clusters_elect_exactly_one_leader_across_seeds() {
    for seed in 0u64..200 {
        let mut cluster = Cluster::new(5, seed.wrapping_mul(0x2545));
        let (_, term) = elect(&mut cluster, 500);
        assert!(term >= Term::new(1), "seed {seed}");
        assert_eq!(cluster.leaders().len(), 1, "seed {seed}");
    }
}

#[test]
fn single_node_cluster_elects_itself() {
    let mut cluster = Cluster::new(1, 7);
    let (leader, _) = elect(&mut cluster, 100);
    assert_eq!(leader, NodeId::new(1));
}

#[test]
fn split_votes_resolve_with_randomized_timeouts() {
    for seed in 0u64..100 {
        let mut cluster = Cluster::new(3, seed);
        // Force every node to campaign on the same tick: a split vote.
        for id in 1..=3 {
            cluster.elector_mut(NodeId::new(id)).unwrap().set_timeout(5);
        }
        for _ in 0..5 {
            cluster.tick();
        }
        assert!(cluster.leaders().is_empty(), "seed {seed}: split vote");
        assert!(
            cluster
                .electors()
                .iter()
                .all(|e| e.role() == Role::Candidate && e.term() == Term::new(1)),
            "seed {seed}: all campaigned in term 1"
        );
        // Re-rolled timeouts desynchronize the next campaigns.
        let (_, term) = elect(&mut cluster, 1000);
        assert!(term > Term::new(1), "seed {seed}: retry in a later term");
        assert_eq!(cluster.leaders().len(), 1, "seed {seed}");
    }
}

fn ask(
    voter: &mut Elector<MemStorage>,
    candidate: u64,
    term: u64,
    last_log_index: u64,
    last_log_term: u64,
) -> bool {
    let replies = voter.handle(Message {
        from: NodeId::new(candidate),
        to: voter.id(),
        payload: ElectionMessage::RequestVote(RequestVote {
            term: Term::new(term),
            candidate: NodeId::new(candidate),
            last_log_index: LogIndex::new(last_log_index),
            last_log_term: Term::new(last_log_term),
        }),
    });
    match replies[0].payload {
        ElectionMessage::Reply(reply) => reply.granted,
        other => panic!("expected reply, got {other:?}"),
    }
}

#[test]
fn a_voter_grants_one_vote_per_term_and_rejects_stale_terms() {
    let node = Node::open(NodeId::new(1), MemStorage::default()).unwrap();
    let mut voter = Elector::new(node, vec![NodeId::new(2), NodeId::new(3)], 9);
    assert!(ask(&mut voter, 2, 3, 0, 0), "first candidate in term 3");
    assert!(ask(&mut voter, 2, 3, 0, 0), "same candidate again");
    assert!(!ask(&mut voter, 3, 3, 0, 0), "second candidate in term 3");
    assert!(!ask(&mut voter, 3, 2, 0, 0), "stale term");
    assert!(ask(&mut voter, 3, 4, 0, 0), "new term resets the vote");
}

#[test]
fn a_voter_rejects_a_candidate_with_a_stale_log() {
    let mut store = MemStorage::default();
    store
        .append(&[
            Entry::new(LogIndex::new(1), Term::new(2), Command::Noop),
            Entry::new(LogIndex::new(2), Term::new(2), Command::Noop),
        ])
        .unwrap();
    let node = Node::open(NodeId::new(1), store).unwrap();
    let mut voter = Elector::new(node, vec![NodeId::new(2), NodeId::new(3)], 9);
    assert!(!ask(&mut voter, 2, 3, 1, 2), "shorter log, same last term");
    assert!(!ask(&mut voter, 2, 3, 9, 1), "longer log, older last term");
    assert!(ask(&mut voter, 2, 3, 2, 2), "log at least as up to date");
}

#[test]
fn minority_partition_cannot_elect_and_healing_restores_one_leader() {
    let mut cluster = Cluster::new(5, 42);
    let minority = [NodeId::new(1), NodeId::new(2)];
    let majority = [NodeId::new(3), NodeId::new(4), NodeId::new(5)];
    cluster.net_mut().set_partition(&minority, &majority, true);
    let (leader, _) = elect(&mut cluster, 500);
    assert!(majority.contains(&leader), "leader from majority side");
    // The election-only cluster sends no heartbeats (those live in
    // `raft`), so majority leaders churn as followers time out; the invariant is that any leader
    // comes from the majority side and there is never more than one.
    let mut majority_leaders = 0;
    for _ in 0..500 {
        cluster.tick();
        let leaders = cluster.leaders();
        assert!(leaders.len() <= 1, "never two leaders: {leaders:?}");
        if let Some((id, _)) = leaders.first() {
            assert!(majority.contains(id), "minority never elects");
            majority_leaders += 1;
        }
    }
    assert!(majority_leaders > 0, "majority side keeps electing");
    cluster.net_mut().set_partition(&minority, &majority, false);
    // Minority campaigns raised its term while cut off, so after healing
    // the old leader steps down and exactly one leader remains.
    for _ in 0..1000 {
        cluster.tick();
        let leaders = cluster.leaders();
        assert!(leaders.len() <= 1, "never two leaders: {leaders:?}");
        if leaders.len() == 1 && cluster.electors().iter().all(|e| e.term() == leaders[0].1) {
            return;
        }
    }
    panic!("cluster did not settle on one leader after healing");
}

#[test]
fn election_survives_drops_delay_and_reorder_across_seeds() {
    for seed in 0u64..100 {
        let mut cluster = Cluster::new(5, seed.wrapping_mul(31).wrapping_add(7));
        assert!(cluster.net_mut().set_drop_per_thousand(200));
        assert!(cluster.net_mut().set_delay_range(0, 4));
        cluster.net_mut().set_reorder_same_tick(true);
        let (_, term) = elect(&mut cluster, 2000);
        assert!(term >= Term::new(1), "seed {seed}");
        assert_eq!(cluster.leaders().len(), 1, "seed {seed}");
    }
}
