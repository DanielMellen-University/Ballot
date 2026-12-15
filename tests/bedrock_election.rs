//! Elections on Bedrock-backed nodes.
//!
//! Votes and terms go through Bedrock's journal. These tests check that one
//! leader wins each term, that a voter's choice is kept across a restart, and
//! that a cluster re-elects after its leader crashes.
#![cfg(feature = "bedrock")]

use std::collections::BTreeMap;

use ballot::{
    consensus::{Node, Role},
    election::{ElectionMessage, Elector, RequestVote},
    log::{Command, Entry},
    raft::RaftCluster,
    sim_network::Message,
    storage::{BedrockStorage, Durability, MemMedium, Storage},
    types::{LogIndex, NodeId, Term},
};

type Cluster = RaftCluster<BedrockStorage<MemMedium>>;
type Store = BedrockStorage<MemMedium>;

fn cluster(size: usize, seed: u64) -> Cluster {
    let stores = (0..size).map(|_| BedrockStorage::in_memory()).collect();
    RaftCluster::with_stores(stores, seed).expect("fresh journals open")
}

/// Ticks until a leader emerges, asserting no term ever has two leaders.
fn elect(cluster: &mut Cluster, leaders: &mut BTreeMap<Term, NodeId>, max_ticks: u64) -> NodeId {
    for _ in 0..max_ticks {
        cluster.tick();
        for (id, term) in cluster.leaders() {
            let known = leaders.entry(term).or_insert(id);
            assert_eq!(*known, id, "two leaders in term {term:?}");
        }
        if let Some(id) = cluster.leader() {
            return id;
        }
    }
    panic!("no leader after {max_ticks} ticks");
}

#[test]
fn three_node_clusters_elect_exactly_one_leader_across_seeds() {
    for seed in 0u64..100 {
        let mut cluster = cluster(3, seed);
        let leader = elect(&mut cluster, &mut BTreeMap::new(), 500);
        let leading: Vec<_> = cluster
            .nodes()
            .iter()
            .filter(|n| n.role() == Role::Leader)
            .collect();
        assert_eq!(leading.len(), 1, "seed {seed}");
        assert_eq!(leading[0].id(), leader, "seed {seed}");
        assert!(leading[0].term() >= Term::new(1), "seed {seed}");
    }
}

#[test]
fn five_node_clusters_elect_exactly_one_leader_across_seeds() {
    for seed in 0u64..100 {
        let mut cluster = cluster(5, seed.wrapping_mul(0x2545));
        elect(&mut cluster, &mut BTreeMap::new(), 500);
        assert_eq!(cluster.leaders().len(), 1, "seed {seed}");
    }
}

#[test]
fn a_crashed_leader_is_replaced_in_a_later_term() {
    for seed in 0u64..50 {
        let mut cluster = cluster(3, seed);
        let mut leaders = BTreeMap::new();
        let first = elect(&mut cluster, &mut leaders, 500);
        let first_term = cluster.node(first).unwrap().term();
        cluster.crash(first);
        let second = loop {
            cluster.tick();
            for (id, term) in cluster.leaders() {
                let known = leaders.entry(term).or_insert(id);
                assert_eq!(*known, id, "two leaders in term {term:?}, seed {seed}");
            }
            if let Some(id) = cluster.leader().filter(|&id| id != first) {
                break id;
            }
        };
        assert!(
            cluster.node(second).unwrap().term() > first_term,
            "seed {seed}"
        );
        cluster.restart(first);
        for _ in 0..300 {
            cluster.tick();
        }
        assert_eq!(
            cluster.node(first).unwrap().role(),
            Role::Follower,
            "seed {seed}"
        );
    }
}

fn ask(
    voter: &mut Elector<Store>,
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

fn voter_on(store: Store) -> Elector<Store> {
    let node = Node::open(NodeId::new(1), store).unwrap();
    Elector::new(node, vec![NodeId::new(2), NodeId::new(3)], 9)
}

#[test]
fn a_voter_grants_one_vote_per_term_and_rejects_stale_terms() {
    let mut voter = voter_on(BedrockStorage::in_memory());
    assert!(ask(&mut voter, 2, 3, 0, 0), "first candidate in term 3");
    assert!(ask(&mut voter, 2, 3, 0, 0), "same candidate again");
    assert!(!ask(&mut voter, 3, 3, 0, 0), "second candidate in term 3");
    assert!(!ask(&mut voter, 3, 2, 0, 0), "stale term");
    assert!(ask(&mut voter, 3, 4, 0, 0), "new term resets the vote");
}

#[test]
fn a_voter_rejects_a_candidate_with_a_stale_log() {
    let mut store = BedrockStorage::in_memory();
    store
        .append(&[
            Entry::new(LogIndex::new(1), Term::new(2), Command::Noop),
            Entry::new(LogIndex::new(2), Term::new(2), Command::Noop),
        ])
        .unwrap();
    let mut voter = voter_on(store);
    assert!(!ask(&mut voter, 2, 3, 1, 2), "shorter log, same last term");
    assert!(!ask(&mut voter, 2, 3, 9, 1), "longer log, older last term");
    assert!(ask(&mut voter, 2, 3, 2, 2), "log at least as up to date");
}

#[test]
fn a_vote_is_still_cast_after_the_store_is_reopened() {
    let medium = MemMedium::new();
    let mut voter = voter_on(BedrockStorage::open_on(medium.clone(), Durability::Fsync).unwrap());
    assert!(ask(&mut voter, 2, 5, 0, 0));
    drop(voter);
    medium.crash();
    let mut restarted = voter_on(BedrockStorage::open_on(medium, Durability::Fsync).unwrap());
    assert!(!ask(&mut restarted, 3, 5, 0, 0), "the vote for n2 was kept");
    assert!(ask(&mut restarted, 2, 5, 0, 0), "and it is still n2's");
}
