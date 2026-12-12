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
    for seed in 0..200 {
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
