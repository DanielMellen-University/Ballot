//! Recovery checks for the disk backend: what survives a reopen, and how
//! opening handles files a crash cut short or that were damaged.

mod common;

use std::fs;

use ballot::log::{Command, Entry};
use ballot::storage::{
    DiskStorage, Durability, HardState, Snapshot, SnapshotMeta, Storage, StorageError,
};
use ballot::types::{LogIndex, NodeId, Term};
use common::TempDir;

fn idx(n: u64) -> LogIndex {
    LogIndex::new(n)
}

fn entry(index: u64, term: u64) -> Entry {
    let command = Command::Put {
        key: format!("key-{index}").into_bytes(),
        value: vec![index as u8; 3],
    };
    Entry::new(idx(index), Term::new(term), command)
}

fn run(from: u64, to: u64, term: u64) -> Vec<Entry> {
    (from..=to).map(|i| entry(i, term)).collect()
}

fn log(store: &DiskStorage) -> Vec<Entry> {
    store
        .entries(
            store.first_index().unwrap(),
            store.last_index().unwrap().next(),
        )
        .unwrap()
}

fn state(term: u64, vote: Option<u64>) -> HardState {
    HardState {
        term: Term::new(term),
        voted_for: vote.map(NodeId::new),
    }
}

#[test]
fn everything_survives_a_reopen() {
    for durability in [Durability::Fsync, Durability::Buffered] {
        let temp = TempDir::new("survives");
        {
            let mut store = DiskStorage::open_with(temp.path(), durability).unwrap();
            assert_eq!(store.durability(), durability);
            store.save_hard_state(state(4, Some(2))).unwrap();
            store.append(&run(1, 3, 1)).unwrap();
            store.append(&run(4, 6, 2)).unwrap();
            store.truncate_from(idx(6)).unwrap();
            store.append(&run(6, 7, 4)).unwrap();
            store.kv_put(b"a", b"1").unwrap();
            store.kv_put(b"b", b"2").unwrap();
            store.kv_delete(b"a").unwrap();
        }
        let store = DiskStorage::open_with(temp.path(), durability).unwrap();
        assert_eq!(store.hard_state().unwrap(), state(4, Some(2)));
        let mut want = run(1, 3, 1);
        want.extend(run(4, 5, 2));
        want.extend(run(6, 7, 4));
        assert_eq!(log(&store), want);
        assert_eq!(store.kv_pairs().unwrap(), [(b"b".to_vec(), b"2".to_vec())]);
        assert_eq!(store.dir(), temp.path());
    }
}

#[test]
fn a_snapshot_and_the_log_after_it_survive_a_reopen() {
    let temp = TempDir::new("snapshot");
    let snapshot = Snapshot {
        meta: SnapshotMeta {
            last_index: idx(3),
            last_term: Term::new(1),
        },
        data: b"state".to_vec(),
        members: vec![NodeId::new(1), NodeId::new(2), NodeId::new(4)],
    };
    {
        let mut store = DiskStorage::open(temp.path()).unwrap();
        store.append(&run(1, 5, 1)).unwrap();
        store.save_snapshot(snapshot.clone()).unwrap();
        store.append(&run(6, 6, 2)).unwrap();
        store
            .kv_replace(vec![(b"x".to_vec(), b"1".to_vec())])
            .unwrap();
        store.kv_put(b"y", b"2").unwrap();
    }
    let mut store = DiskStorage::open(temp.path()).unwrap();
    assert_eq!(store.snapshot().unwrap(), Some(snapshot));
    assert_eq!(store.first_index().unwrap(), idx(4));
    assert_eq!(store.term_at(idx(3)).unwrap(), Term::new(1));
    let mut want = run(4, 5, 1);
    want.extend(run(6, 6, 2));
    assert_eq!(log(&store), want);
    assert_eq!(
        store.kv_pairs().unwrap(),
        [
            (b"x".to_vec(), b"1".to_vec()),
            (b"y".to_vec(), b"2".to_vec())
        ]
    );
    // Truncating down to the snapshot boundary still works after a reopen.
    store.truncate_from(idx(4)).unwrap();
    drop(store);
    let store = DiskStorage::open(temp.path()).unwrap();
    assert_eq!(store.last_index().unwrap(), idx(3));
    assert!(log(&store).is_empty());
}

#[test]
fn a_torn_last_entry_is_dropped_at_every_cut_point() {
    let temp = TempDir::new("torn-setup");
    {
        let mut store = DiskStorage::open(temp.path()).unwrap();
        store.append(&run(1, 2, 1)).unwrap();
    }
    let two = fs::read(temp.path().join("log")).unwrap();
    {
        let mut store = DiskStorage::open(temp.path()).unwrap();
        store.append(&run(3, 3, 1)).unwrap();
    }
    let three = fs::read(temp.path().join("log")).unwrap();
    for cut in two.len() + 1..three.len() {
        let dir = TempDir::new("torn");
        fs::write(dir.path().join("log"), &three[..cut]).unwrap();
        let mut store = DiskStorage::open(dir.path()).unwrap();
        assert_eq!(log(&store), run(1, 2, 1), "cut at byte {cut}");
        assert_eq!(
            fs::metadata(dir.path().join("log")).unwrap().len(),
            two.len() as u64,
            "the torn bytes are trimmed"
        );
        store.append(&run(3, 4, 2)).unwrap();
        drop(store);
        let store = DiskStorage::open(dir.path()).unwrap();
        let mut want = run(1, 2, 1);
        want.extend(run(3, 4, 2));
        assert_eq!(log(&store), want);
    }
}

#[test]
fn a_damaged_last_entry_and_trailing_garbage_are_dropped() {
    let temp = TempDir::new("garbage");
    {
        let mut store = DiskStorage::open(temp.path()).unwrap();
        store.append(&run(1, 3, 1)).unwrap();
    }
    let path = temp.path().join("log");
    let mut bytes = fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 0xff;
    fs::write(&path, &bytes).unwrap();
    let store = DiskStorage::open(temp.path()).unwrap();
    assert_eq!(log(&store), run(1, 2, 1));
    drop(store);

    let mut bytes = fs::read(&path).unwrap();
    bytes.extend_from_slice(&[7, 0, 0, 0, 1, 2]);
    fs::write(&path, &bytes).unwrap();
    let store = DiskStorage::open(temp.path()).unwrap();
    assert_eq!(log(&store), run(1, 2, 1));
}

#[test]
fn damage_before_the_last_record_is_reported_not_repaired() {
    let temp = TempDir::new("damage");
    {
        let mut store = DiskStorage::open(temp.path()).unwrap();
        store.append(&run(1, 3, 1)).unwrap();
    }
    let path = temp.path().join("log");
    let good = fs::read(&path).unwrap();
    let mut bad = good.clone();
    // The header record is 8 + 16 bytes; flip a byte inside entry 1.
    bad[24 + 10] ^= 0xff;
    fs::write(&path, &bad).unwrap();
    match DiskStorage::open(temp.path()) {
        Err(StorageError::Corrupt { file, .. }) => assert_eq!(file, path),
        other => panic!("expected corruption, got {other:?}"),
    }
    assert_eq!(fs::read(&path).unwrap(), bad, "nothing is rewritten");
}

#[test]
fn a_damaged_term_and_vote_is_reported() {
    let temp = TempDir::new("state");
    {
        let mut store = DiskStorage::open(temp.path()).unwrap();
        store.save_hard_state(state(3, Some(1))).unwrap();
    }
    let path = temp.path().join("state");
    let mut bytes = fs::read(&path).unwrap();
    bytes[9] ^= 1;
    fs::write(&path, &bytes).unwrap();
    let err = DiskStorage::open(temp.path()).unwrap_err();
    assert!(matches!(err, StorageError::Corrupt { .. }), "{err}");
    assert!(err.to_string().contains("state"), "{err}");
}

#[test]
fn a_log_that_skips_an_index_is_reported() {
    let temp = TempDir::new("gap");
    {
        let mut store = DiskStorage::open(temp.path()).unwrap();
        store.append(&run(1, 3, 1)).unwrap();
    }
    // Drop entry 2's record from the middle of the file.
    let path = temp.path().join("log");
    let bytes = fs::read(&path).unwrap();
    let record = (bytes.len() - 24) / 3;
    let mut gap = bytes[..24 + record].to_vec();
    gap.extend_from_slice(&bytes[24 + 2 * record..]);
    fs::write(&path, &gap).unwrap();
    assert!(matches!(
        DiskStorage::open(temp.path()),
        Err(StorageError::Corrupt { .. })
    ));
}

#[test]
fn a_crash_between_snapshot_and_log_rewrite_finishes_on_open() {
    let temp = TempDir::new("snap-crash");
    let path = temp.path().join("log");
    let snapshot = Snapshot {
        meta: SnapshotMeta {
            last_index: idx(3),
            last_term: Term::new(1),
        },
        data: b"s".to_vec(),
        members: Vec::new(),
    };
    {
        let mut store = DiskStorage::open(temp.path()).unwrap();
        store.append(&run(1, 5, 1)).unwrap();
        let old_log = fs::read(&path).unwrap();
        store.save_snapshot(snapshot.clone()).unwrap();
        // Put the old log back, as if the crash hit before its rewrite.
        fs::write(&path, old_log).unwrap();
        fs::write(temp.path().join("log.tmp"), b"half written").unwrap();
    }
    for _ in 0..2 {
        let store = DiskStorage::open(temp.path()).unwrap();
        assert_eq!(store.snapshot().unwrap(), Some(snapshot.clone()));
        assert_eq!(store.first_index().unwrap(), idx(4));
        assert_eq!(log(&store), run(4, 5, 1));
        assert!(!temp.path().join("log.tmp").exists());
    }
}

#[test]
fn a_compacted_log_without_its_snapshot_is_reported() {
    let temp = TempDir::new("lost-snapshot");
    {
        let mut store = DiskStorage::open(temp.path()).unwrap();
        store.append(&run(1, 4, 1)).unwrap();
        store
            .save_snapshot(Snapshot {
                meta: SnapshotMeta {
                    last_index: idx(2),
                    last_term: Term::new(1),
                },
                data: Vec::new(),
                members: Vec::new(),
            })
            .unwrap();
    }
    fs::remove_file(temp.path().join("snapshot")).unwrap();
    assert!(matches!(
        DiskStorage::open(temp.path()),
        Err(StorageError::Corrupt { .. })
    ));
}

#[test]
fn a_torn_key_value_change_is_dropped() {
    let temp = TempDir::new("kv-torn");
    {
        let mut store = DiskStorage::open(temp.path()).unwrap();
        store.kv_put(b"a", b"1").unwrap();
        store.kv_put(b"b", b"2").unwrap();
    }
    let path = temp.path().join("kv");
    let bytes = fs::read(&path).unwrap();
    fs::write(&path, &bytes[..bytes.len() - 2]).unwrap();
    let mut store = DiskStorage::open(temp.path()).unwrap();
    assert_eq!(store.kv_pairs().unwrap(), [(b"a".to_vec(), b"1".to_vec())]);
    store.kv_put(b"c", b"3").unwrap();
    drop(store);
    let store = DiskStorage::open(temp.path()).unwrap();
    assert_eq!(store.kv_get(b"c").unwrap(), Some(b"3".to_vec()));
    assert_eq!(store.kv_get(b"b").unwrap(), None);
}

#[test]
fn rejected_writes_leave_the_files_alone() {
    let temp = TempDir::new("rejected");
    let mut store = DiskStorage::open(temp.path()).unwrap();
    store.append(&run(1, 2, 2)).unwrap();
    let before = fs::read(temp.path().join("log")).unwrap();
    assert!(store.append(&run(4, 4, 2)).is_err());
    assert!(store.append(&run(3, 3, 1)).is_err());
    assert!(store.truncate_from(idx(9)).is_err());
    assert_eq!(fs::read(temp.path().join("log")).unwrap(), before);
    drop(store);
    assert_eq!(log(&DiskStorage::open(temp.path()).unwrap()), run(1, 2, 2));
}
