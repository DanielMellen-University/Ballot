use std::collections::BTreeMap;

use ballot::{
    consensus::Role,
    election::Cluster,
    types::{NodeId, Term},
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
