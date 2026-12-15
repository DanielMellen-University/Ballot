//! Storage behavior every backend must have.
//!
//! The checks only call the `Storage` trait. The macro at the bottom runs
//! all of them against one backend, so a new backend gets the same suite by
//! adding one line.

mod common;

use ballot::log::{Command, Entry};
use ballot::storage::{HardState, Snapshot, SnapshotMeta, Storage, StorageError};
use ballot::types::{LogIndex, NodeId, Term};

fn idx(n: u64) -> LogIndex {
    LogIndex::new(n)
}

/// Makes an entry whose command is a put of its own index, so entries are
/// easy to tell apart in assertions.
fn entry(index: u64, term: u64) -> Entry {
    Entry::new(
        idx(index),
        Term::new(term),
        Command::Put {
            key: format!("k{index}").into_bytes(),
            value: format!("v{index}").into_bytes(),
        },
    )
}

fn snap(last_index: u64, last_term: u64, data: &[u8]) -> Snapshot {
    Snapshot {
        meta: SnapshotMeta {
            last_index: idx(last_index),
            last_term: Term::new(last_term),
        },
        data: data.to_vec(),
        members: Vec::new(),
    }
}

/// Makes entries `from..=to`, all in `term`.
fn run(from: u64, to: u64, term: u64) -> Vec<Entry> {
    (from..=to).map(|i| entry(i, term)).collect()
}

fn fresh_store_has_term_zero_and_no_vote<S: Storage>(store: S) {
    assert_eq!(store.hard_state().unwrap(), HardState::default());
    assert_eq!(store.hard_state().unwrap().term, Term::ZERO);
    assert_eq!(store.hard_state().unwrap().voted_for, None);
}

fn saved_hard_state_reads_back<S: Storage>(mut store: S) {
    let state = HardState {
        term: Term::new(3),
        voted_for: Some(NodeId::new(2)),
    };
    store.save_hard_state(state).unwrap();
    assert_eq!(store.hard_state().unwrap(), state);

    let cleared = HardState {
        term: Term::new(4),
        voted_for: None,
    };
    store.save_hard_state(cleared).unwrap();
    assert_eq!(store.hard_state().unwrap(), cleared);
}

fn fresh_store_has_an_empty_log<S: Storage>(store: S) {
    assert_eq!(store.first_index().unwrap(), idx(1));
    assert_eq!(store.last_index().unwrap(), LogIndex::ZERO);
    assert_eq!(store.entries(idx(1), idx(1)).unwrap(), Vec::new());
}

fn appended_entries_read_back_in_order<S: Storage>(mut store: S) {
    store.append(&run(1, 3, 1)).unwrap();
    store.append(&run(4, 5, 2)).unwrap();
    assert_eq!(store.first_index().unwrap(), idx(1));
    assert_eq!(store.last_index().unwrap(), idx(5));

    let mut all = run(1, 3, 1);
    all.extend(run(4, 5, 2));
    assert_eq!(store.entries(idx(1), idx(6)).unwrap(), all);
    assert_eq!(store.entries(idx(2), idx(4)).unwrap(), all[1..3].to_vec());
}

fn append_with_a_gap_is_rejected<S: Storage>(mut store: S) {
    store.append(&run(1, 2, 1)).unwrap();
    assert_eq!(
        store.append(&[entry(4, 1)]),
        Err(StorageError::NotContiguous {
            expected: idx(3),
            got: idx(4),
        })
    );
    assert_eq!(
        store.append(&[entry(3, 1), entry(5, 1)]),
        Err(StorageError::NotContiguous {
            expected: idx(4),
            got: idx(5),
        })
    );
    assert_eq!(store.last_index().unwrap(), idx(2));
}

fn reading_past_the_end_is_an_error<S: Storage>(mut store: S) {
    store.append(&run(1, 2, 1)).unwrap();
    assert_eq!(
        store.entries(idx(1), idx(4)),
        Err(StorageError::Unavailable { index: idx(3) })
    );
}

fn reading_index_zero_is_an_error<S: Storage>(store: S) {
    assert_eq!(
        store.entries(LogIndex::ZERO, idx(1)),
        Err(StorageError::Compacted {
            index: LogIndex::ZERO
        })
    );
}

fn term_at_reports_each_entry_term<S: Storage>(mut store: S) {
    assert_eq!(store.term_at(LogIndex::ZERO).unwrap(), Term::ZERO);
    store.append(&run(1, 2, 1)).unwrap();
    store.append(&run(3, 3, 4)).unwrap();
    assert_eq!(store.term_at(LogIndex::ZERO).unwrap(), Term::ZERO);
    assert_eq!(store.term_at(idx(2)).unwrap(), Term::new(1));
    assert_eq!(store.term_at(idx(3)).unwrap(), Term::new(4));
    assert_eq!(
        store.term_at(idx(4)),
        Err(StorageError::Unavailable { index: idx(4) })
    );
}

fn append_with_a_lower_term_is_rejected<S: Storage>(mut store: S) {
    store.append(&run(1, 2, 3)).unwrap();
    assert_eq!(
        store.append(&[entry(3, 2)]),
        Err(StorageError::TermWentBack {
            index: idx(3),
            term: Term::new(2),
            previous: Term::new(3),
        })
    );
    assert_eq!(store.last_index().unwrap(), idx(2));
    store.append(&[entry(3, 3), entry(4, 5)]).unwrap();
    assert_eq!(store.last_index().unwrap(), idx(4));
}

fn truncate_drops_the_tail_and_allows_new_entries<S: Storage>(mut store: S) {
    store.append(&run(1, 5, 1)).unwrap();
    store.truncate_from(idx(3)).unwrap();
    assert_eq!(store.last_index().unwrap(), idx(2));
    assert_eq!(store.entries(idx(1), idx(3)).unwrap(), run(1, 2, 1));

    store.append(&run(3, 4, 2)).unwrap();
    assert_eq!(store.term_at(idx(3)).unwrap(), Term::new(2));
    assert_eq!(store.last_index().unwrap(), idx(4));
}

fn truncate_at_the_end_changes_nothing<S: Storage>(mut store: S) {
    store.append(&run(1, 2, 1)).unwrap();
    store.truncate_from(idx(3)).unwrap();
    assert_eq!(store.entries(idx(1), idx(3)).unwrap(), run(1, 2, 1));
    assert_eq!(
        store.truncate_from(idx(4)),
        Err(StorageError::Unavailable { index: idx(4) })
    );
}

fn fresh_store_has_no_snapshot<S: Storage>(store: S) {
    assert_eq!(store.snapshot().unwrap(), None);
}

fn snapshot_keeps_the_entries_after_it<S: Storage>(mut store: S) {
    store.append(&run(1, 3, 1)).unwrap();
    store.append(&run(4, 6, 2)).unwrap();
    store.save_snapshot(snap(4, 2, b"state at 4")).unwrap();

    assert_eq!(store.snapshot().unwrap(), Some(snap(4, 2, b"state at 4")));
    assert_eq!(store.first_index().unwrap(), idx(5));
    assert_eq!(store.last_index().unwrap(), idx(6));
    assert_eq!(store.term_at(idx(4)).unwrap(), Term::new(2));
    assert_eq!(store.entries(idx(5), idx(7)).unwrap(), run(5, 6, 2));
}

fn entries_inside_a_snapshot_are_compacted<S: Storage>(mut store: S) {
    store.append(&run(1, 5, 1)).unwrap();
    store.save_snapshot(snap(3, 1, b"")).unwrap();
    assert_eq!(
        store.entries(idx(3), idx(5)),
        Err(StorageError::Compacted { index: idx(3) })
    );
    assert_eq!(
        store.term_at(idx(2)),
        Err(StorageError::Compacted { index: idx(2) })
    );
    assert_eq!(
        store.truncate_from(idx(3)),
        Err(StorageError::Compacted { index: idx(3) })
    );
}

fn snapshot_past_the_log_clears_it<S: Storage>(mut store: S) {
    store.append(&run(1, 3, 1)).unwrap();
    store.save_snapshot(snap(10, 4, b"from leader")).unwrap();
    assert_eq!(store.first_index().unwrap(), idx(11));
    assert_eq!(store.last_index().unwrap(), idx(10));
    assert_eq!(store.term_at(idx(10)).unwrap(), Term::new(4));

    store.append(&run(11, 11, 4)).unwrap();
    assert_eq!(store.last_index().unwrap(), idx(11));
}

fn snapshot_with_a_different_term_clears_the_log<S: Storage>(mut store: S) {
    store.append(&run(1, 5, 1)).unwrap();
    store.save_snapshot(snap(3, 2, b"")).unwrap();
    assert_eq!(store.last_index().unwrap(), idx(3));
    assert_eq!(store.term_at(idx(3)).unwrap(), Term::new(2));
    assert_eq!(
        store.entries(idx(4), idx(5)),
        Err(StorageError::Unavailable { index: idx(4) })
    );
}

fn snapshot_keeps_its_member_list<S: Storage>(mut store: S) {
    store.append(&run(1, 3, 1)).unwrap();
    let mut snapshot = snap(2, 1, b"state");
    snapshot.members = vec![NodeId::new(1), NodeId::new(3)];
    store.save_snapshot(snapshot.clone()).unwrap();
    assert_eq!(store.snapshot().unwrap(), Some(snapshot));
}

fn older_snapshot_is_rejected<S: Storage>(mut store: S) {
    store.append(&run(1, 5, 1)).unwrap();
    store.save_snapshot(snap(4, 1, b"new")).unwrap();
    assert_eq!(
        store.save_snapshot(snap(4, 1, b"again")),
        Err(StorageError::StaleSnapshot {
            have: idx(4),
            got: idx(4),
        })
    );
    assert_eq!(
        store.save_snapshot(snap(2, 1, b"old")),
        Err(StorageError::StaleSnapshot {
            have: idx(4),
            got: idx(2),
        })
    );
    assert_eq!(store.snapshot().unwrap(), Some(snap(4, 1, b"new")));
    assert_eq!(store.last_index().unwrap(), idx(5));
}

fn kv_put_get_and_delete<S: Storage>(mut store: S) {
    assert_eq!(store.kv_get(b"a").unwrap(), None);
    store.kv_put(b"a", b"1").unwrap();
    store.kv_put(b"b", b"2").unwrap();
    assert_eq!(store.kv_get(b"a").unwrap(), Some(b"1".to_vec()));

    store.kv_put(b"a", b"3").unwrap();
    assert_eq!(store.kv_get(b"a").unwrap(), Some(b"3".to_vec()));

    store.kv_delete(b"a").unwrap();
    assert_eq!(store.kv_get(b"a").unwrap(), None);
    assert_eq!(store.kv_get(b"b").unwrap(), Some(b"2".to_vec()));

    store.kv_delete(b"missing").unwrap();
}

fn kv_pairs_come_back_sorted<S: Storage>(mut store: S) {
    store.kv_put(b"c", b"3").unwrap();
    store.kv_put(b"a", b"1").unwrap();
    store.kv_put(b"b", b"2").unwrap();
    assert_eq!(
        store.kv_pairs().unwrap(),
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
        ]
    );
}

fn kv_replace_drops_old_keys<S: Storage>(mut store: S) {
    store.kv_put(b"old", b"x").unwrap();
    store
        .kv_replace(vec![(b"new".to_vec(), b"y".to_vec())])
        .unwrap();
    assert_eq!(store.kv_get(b"old").unwrap(), None);
    assert_eq!(store.kv_get(b"new").unwrap(), Some(b"y".to_vec()));
    assert_eq!(store.kv_pairs().unwrap().len(), 1);
}

fn store_works_behind_a_trait_object<S: Storage + 'static>(store: S) {
    let mut store: Box<dyn Storage> = Box::new(store);
    store.append(&run(1, 2, 1)).unwrap();
    store
        .save_hard_state(HardState {
            term: Term::new(1),
            voted_for: Some(NodeId::new(1)),
        })
        .unwrap();
    assert_eq!(store.last_index().unwrap(), idx(2));
    assert_eq!(store.hard_state().unwrap().term, Term::new(1));
}

macro_rules! storage_suite {
    ($(#[$meta:meta])* $backend:ident, |$dir:ident| $make:expr, [$($check:ident),* $(,)?]) => {
        $(#[$meta])*
        mod $backend {
            $(
                #[test]
                fn $check() {
                    let temp = crate::common::TempDir::new(stringify!($check));
                    let $dir = temp.path();
                    super::$check($make);
                }
            )*
        }
    };
}

storage_suite!(
    memory,
    |_dir| ballot::storage::MemStorage::new(),
    [
        fresh_store_has_term_zero_and_no_vote,
        saved_hard_state_reads_back,
        fresh_store_has_an_empty_log,
        appended_entries_read_back_in_order,
        append_with_a_gap_is_rejected,
        reading_past_the_end_is_an_error,
        reading_index_zero_is_an_error,
        term_at_reports_each_entry_term,
        append_with_a_lower_term_is_rejected,
        truncate_drops_the_tail_and_allows_new_entries,
        truncate_at_the_end_changes_nothing,
        fresh_store_has_no_snapshot,
        snapshot_keeps_the_entries_after_it,
        entries_inside_a_snapshot_are_compacted,
        snapshot_past_the_log_clears_it,
        snapshot_with_a_different_term_clears_the_log,
        snapshot_keeps_its_member_list,
        older_snapshot_is_rejected,
        kv_put_get_and_delete,
        kv_pairs_come_back_sorted,
        kv_replace_drops_old_keys,
        store_works_behind_a_trait_object,
    ]
);

storage_suite!(
    disk,
    |dir| ballot::storage::DiskStorage::open(dir).unwrap(),
    [
        fresh_store_has_term_zero_and_no_vote,
        saved_hard_state_reads_back,
        fresh_store_has_an_empty_log,
        appended_entries_read_back_in_order,
        append_with_a_gap_is_rejected,
        reading_past_the_end_is_an_error,
        reading_index_zero_is_an_error,
        term_at_reports_each_entry_term,
        append_with_a_lower_term_is_rejected,
        truncate_drops_the_tail_and_allows_new_entries,
        truncate_at_the_end_changes_nothing,
        fresh_store_has_no_snapshot,
        snapshot_keeps_the_entries_after_it,
        entries_inside_a_snapshot_are_compacted,
        snapshot_past_the_log_clears_it,
        snapshot_with_a_different_term_clears_the_log,
        snapshot_keeps_its_member_list,
        older_snapshot_is_rejected,
        kv_put_get_and_delete,
        kv_pairs_come_back_sorted,
        kv_replace_drops_old_keys,
        store_works_behind_a_trait_object,
    ]
);

storage_suite!(
    #[cfg(feature = "bedrock")]
    bedrock_file,
    |dir| ballot::storage::BedrockStorage::open(dir).unwrap(),
    [
        fresh_store_has_term_zero_and_no_vote,
        saved_hard_state_reads_back,
        fresh_store_has_an_empty_log,
        appended_entries_read_back_in_order,
        append_with_a_gap_is_rejected,
        reading_past_the_end_is_an_error,
        reading_index_zero_is_an_error,
        term_at_reports_each_entry_term,
        append_with_a_lower_term_is_rejected,
        truncate_drops_the_tail_and_allows_new_entries,
        truncate_at_the_end_changes_nothing,
        fresh_store_has_no_snapshot,
        snapshot_keeps_the_entries_after_it,
        entries_inside_a_snapshot_are_compacted,
        snapshot_past_the_log_clears_it,
        snapshot_with_a_different_term_clears_the_log,
        snapshot_keeps_its_member_list,
        older_snapshot_is_rejected,
        kv_put_get_and_delete,
        kv_pairs_come_back_sorted,
        kv_replace_drops_old_keys,
        store_works_behind_a_trait_object,
    ]
);

storage_suite!(
    #[cfg(feature = "bedrock")]
    bedrock_memory,
    |_dir| ballot::storage::BedrockStorage::in_memory(),
    [
        fresh_store_has_term_zero_and_no_vote,
        saved_hard_state_reads_back,
        fresh_store_has_an_empty_log,
        appended_entries_read_back_in_order,
        append_with_a_gap_is_rejected,
        reading_past_the_end_is_an_error,
        reading_index_zero_is_an_error,
        term_at_reports_each_entry_term,
        append_with_a_lower_term_is_rejected,
        truncate_drops_the_tail_and_allows_new_entries,
        truncate_at_the_end_changes_nothing,
        fresh_store_has_no_snapshot,
        snapshot_keeps_the_entries_after_it,
        entries_inside_a_snapshot_are_compacted,
        snapshot_past_the_log_clears_it,
        snapshot_with_a_different_term_clears_the_log,
        snapshot_keeps_its_member_list,
        older_snapshot_is_rejected,
        kv_put_get_and_delete,
        kv_pairs_come_back_sorted,
        kv_replace_drops_old_keys,
        store_works_behind_a_trait_object,
    ]
);
