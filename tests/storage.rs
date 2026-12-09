//! Storage behavior every backend must have.
//!
//! The checks only call the `Storage` trait. The macro at the bottom runs
//! all of them against one backend, so a new backend gets the same suite by
//! adding one line.

use ballot::storage::{HardState, Storage};
use ballot::types::{NodeId, Term};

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

macro_rules! storage_suite {
    ($backend:ident, $make:expr) => {
        mod $backend {
            #[test]
            fn fresh_store_has_term_zero_and_no_vote() {
                super::fresh_store_has_term_zero_and_no_vote($make);
            }

            #[test]
            fn saved_hard_state_reads_back() {
                super::saved_hard_state_reads_back($make);
            }
        }
    };
}

storage_suite!(memory, ballot::storage::MemStorage::new());
