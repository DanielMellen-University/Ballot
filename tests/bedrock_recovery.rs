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

fn open(medium: &MemMedium) -> ballot::storage::Result<BedrockStorage<MemMedium>> {
    BedrockStorage::open_on(medium.clone(), Durability::Fsync)
}

#[test]
fn a_journal_cut_mid_record_opens_without_the_torn_entry() {
    let medium = MemMedium::new();
    let mut store = open(&medium).unwrap();
    store.append(&run(1, 2, 1)).unwrap();
    let whole = medium.bytes().len();
    store.append(&[entry(3, 1)]).unwrap();
    let longer = medium.bytes();
    drop(store);

    for kept in [1, 4, longer.len() - whole - 1] {
        medium.set_bytes(longer[..whole + kept].to_vec());
        let store = open(&medium).unwrap();
        assert_eq!(store.last_index().unwrap(), idx(2), "kept {kept} bytes");
        assert_eq!(log(&store), run(1, 2, 1));
    }
}

#[test]
fn a_damaged_record_before_the_end_is_reported() {
    let medium = MemMedium::new();
    let mut store = open(&medium).unwrap();
    for i in 1..=4 {
        store.append(&[entry(i, 1)]).unwrap();
    }
    drop(store);
    let mut bytes = medium.bytes();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    medium.set_bytes(bytes);
    match open(&medium) {
        Err(ballot::storage::StorageError::Corrupt { .. }) => {}
        Err(other) => panic!("expected corruption, got {other:?}"),
        Ok(_) => panic!("a damaged journal opened"),
    }
}

#[test]
fn a_failed_write_changes_nothing_and_the_store_keeps_working() {
    let medium = MemMedium::new();
    let mut store = open(&medium).unwrap();
    store.append(&run(1, 2, 1)).unwrap();
    medium.set_fail_writes(true);
    assert!(store.append(&[entry(3, 1)]).is_err());
    assert_eq!(store.last_index().unwrap(), idx(2));
    medium.set_fail_writes(false);
    store.append(&[entry(3, 1)]).unwrap();
    let store = store.reopen().unwrap();
    assert_eq!(log(&store), run(1, 3, 1));
}

#[test]
fn a_snapshot_shrinks_the_journal() {
    let medium = MemMedium::new();
    let mut store = open(&medium).unwrap();
    store.append(&run(1, 200, 1)).unwrap();
    let before = medium.bytes().len();
    store.save_snapshot(snapshot(190, 1)).unwrap();
    assert!(medium.bytes().len() < before / 2);
    let store = store.reopen().unwrap();
    assert_eq!(store.first_index().unwrap(), idx(191));
    assert_eq!(log(&store), run(191, 200, 1));
}
