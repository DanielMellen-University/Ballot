use ballot::{
    consensus::{Node, Role, TermObservation},
    storage::MemStorage,
    types::NodeId,
};

#[test]
fn a_newer_leader_term_survives_the_old_leader_restarting() {
    let old_id = NodeId::new(1);
    let mut old = Node::open(old_id, MemStorage::default()).unwrap();
    let old_term = old.start_campaign().unwrap();
    assert!(old.confirm_campaign(old_term));
    let mut newer = Node::open(NodeId::new(2), MemStorage::default()).unwrap();
    assert_eq!(newer.observe_term(old_term), Ok(TermObservation::Advanced));
    let new_term = newer.start_campaign().unwrap();
    assert!(newer.confirm_campaign(new_term));

    assert_eq!(old.observe_term(new_term), Ok(TermObservation::Advanced));
    assert!(!old.confirm_campaign(old_term));
    assert_eq!(old.role(), Role::Follower);
    let reopened = Node::open(old_id, old.into_storage()).unwrap();
    assert_eq!(
        (reopened.term(), reopened.role(), reopened.voted_for()),
        (new_term, Role::Follower, None)
    );
}
