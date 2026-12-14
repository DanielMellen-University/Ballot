use ballot::consensus::{Node, TermObservation};
use ballot::log::{Command, Entry};
use ballot::storage::{HardState, MemStorage, Snapshot, SnapshotMeta, Storage, StorageError};
use ballot::types::{LogIndex, NodeId, Term};

fn index(n: u64) -> LogIndex {
    LogIndex::new(n)
}

fn store_compacted_through_two() -> MemStorage {
    let mut store = MemStorage::new();
    store
        .append(&[
            Entry::new(index(1), Term::new(1), Command::Noop),
            Entry::new(index(2), Term::new(2), Command::Noop),
        ])
        .unwrap();
    store
        .save_snapshot(Snapshot {
            meta: SnapshotMeta {
                last_index: index(2),
                last_term: Term::new(2),
            },
            data: b"state at two".to_vec(),
            members: Vec::new(),
        })
        .unwrap();
    store
}

#[test]
fn empty_log_bounds_allow_an_empty_range() {
    let mut store = MemStorage::new();
    store.append(&[]).unwrap();
    assert_eq!(store.first_index(), Ok(index(1)));
    assert_eq!(store.last_index(), Ok(LogIndex::ZERO));
    assert_eq!(store.term_at(LogIndex::ZERO), Ok(Term::ZERO));
    assert_eq!(store.entries(index(1), index(1)), Ok(vec![]));
    assert_eq!(
        store.term_at(index(1)),
        Err(StorageError::Unavailable { index: index(1) })
    );
}

#[test]
fn far_future_lookup_reports_the_requested_index() {
    let mut store = MemStorage::new();
    store
        .append(&[Entry::new(index(1), Term::new(1), Command::Noop)])
        .unwrap();
    let future = index(u64::MAX);
    assert_eq!(
        store.term_at(future),
        Err(StorageError::Unavailable { index: future })
    );
    assert_eq!(store.term_at(index(1)), Ok(Term::new(1)));
}

#[test]
fn durable_vote_survives_equal_and_stale_terms_after_reopen() {
    let term = Term::new(8);
    let voter = NodeId::new(1);
    let candidate = NodeId::new(2);
    let mut node = Node::open(voter, MemStorage::new()).unwrap();
    assert_eq!(node.observe_term(term), Ok(TermObservation::Advanced));
    node.grant_vote(candidate).unwrap();

    let mut reopened = Node::open(voter, node.into_storage()).unwrap();
    assert_eq!(reopened.observe_term(term), Ok(TermObservation::Current));
    assert_eq!(
        reopened.observe_term(Term::new(7)),
        Ok(TermObservation::Stale)
    );
    assert_eq!(
        reopened.into_storage().hard_state().unwrap(),
        HardState {
            term,
            voted_for: Some(candidate),
        }
    );
}

#[test]
fn fully_compacted_log_keeps_its_snapshot_boundary() {
    let store = store_compacted_through_two();
    assert_eq!(store.first_index(), Ok(index(3)));
    assert_eq!(store.last_index(), Ok(index(2)));
    assert_eq!(store.term_at(index(2)), Ok(Term::new(2)));
    assert_eq!(store.entries(index(3), index(3)), Ok(vec![]));
    assert_eq!(
        store.term_at(index(1)),
        Err(StorageError::Compacted { index: index(1) })
    );
}

#[test]
fn zero_index_keeps_its_documented_term_after_compaction() {
    let store = store_compacted_through_two();
    assert_eq!(store.term_at(LogIndex::ZERO), Ok(Term::ZERO));
}
