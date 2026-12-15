//! What a Bedrock-backed node keeps across a restart, and how opening treats
//! a journal a crash cut short or damaged.
#![cfg(feature = "bedrock")]

use ballot::log::{Command, Entry};
use ballot::storage::{
    BedrockStorage, Durability, HardState, MemMedium, Reopen, Snapshot, SnapshotMeta, Storage,
};
use ballot::types::{LogIndex, NodeId, Term};

fn idx(n: u64) -> LogIndex {
    LogIndex::new(n)
}

fn entry(index: u64, term: u64) -> Entry {
    Entry::new(
        idx(index),
        Term::new(term),
        Command::Put {
            key: index.to_le_bytes().to_vec(),
            value: b"value".to_vec(),
        },
    )
}

fn run(from: u64, to: u64, term: u64) -> Vec<Entry> {
    (from..=to).map(|i| entry(i, term)).collect()
}

fn log(store: &BedrockStorage<MemMedium>) -> Vec<Entry> {
    let first = store.first_index().unwrap();
    let end = store.last_index().unwrap().next();
    store.entries(first, end).unwrap()
}

fn snapshot(last_index: u64, last_term: u64) -> Snapshot {
    Snapshot {
        meta: SnapshotMeta {
            last_index: idx(last_index),
            last_term: Term::new(last_term),
        },
        data: b"state".to_vec(),
        members: vec![NodeId::new(1), NodeId::new(2), NodeId::new(3)],
    }
}

#[test]
fn everything_written_survives_a_reopen() {
    let mut store = BedrockStorage::in_memory();
    store
        .save_hard_state(HardState {
            term: Term::new(4),
            voted_for: Some(NodeId::new(3)),
        })
        .unwrap();
    store.append(&run(1, 6, 2)).unwrap();
    store.save_snapshot(snapshot(3, 2)).unwrap();
    store.kv_put(b"a", b"1").unwrap();
    store.kv_put(b"b", b"2").unwrap();
    store.kv_delete(b"a").unwrap();

    let store = store.reopen().unwrap();
    assert_eq!(store.hard_state().unwrap().term, Term::new(4));
    assert_eq!(store.hard_state().unwrap().voted_for, Some(NodeId::new(3)));
    assert_eq!(log(&store), run(4, 6, 2));
    assert_eq!(store.snapshot().unwrap(), Some(snapshot(3, 2)));
    assert_eq!(store.kv_get(b"a").unwrap(), None);
    assert_eq!(store.kv_get(b"b").unwrap(), Some(b"2".to_vec()));
}

#[test]
fn a_truncated_tail_stays_gone_after_a_reopen() {
    let mut store = BedrockStorage::in_memory();
    store.append(&run(1, 5, 1)).unwrap();
    store.truncate_from(idx(4)).unwrap();
    store.append(&run(4, 5, 2)).unwrap();
    let store = store.reopen().unwrap();
    let got = log(&store);
    assert_eq!(got.len(), 5);
    assert_eq!(got[3].term, Term::new(2));
    assert_eq!(got[2].term, Term::new(1));
}

#[test]
fn reopening_over_and_over_changes_nothing() {
    let mut store = BedrockStorage::in_memory();
    store.append(&run(1, 4, 2)).unwrap();
    store.save_snapshot(snapshot(2, 2)).unwrap();
    for _ in 0..4 {
        store = store.reopen().unwrap();
        assert_eq!(log(&store), run(3, 4, 2));
        assert_eq!(store.snapshot().unwrap(), Some(snapshot(2, 2)));
    }
}

#[test]
fn a_synced_write_survives_a_crash() {
    let medium = MemMedium::new();
    let mut store = BedrockStorage::open_on(medium.clone(), Durability::Fsync).unwrap();
    store.append(&run(1, 3, 1)).unwrap();
    drop(store);
    medium.crash();
    let store = BedrockStorage::open_on(medium, Durability::Fsync).unwrap();
    assert_eq!(store.last_index().unwrap(), idx(3));
}
