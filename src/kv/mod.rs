//! The key-value state machine and its client API.
//!
//! [`KvStore`] applies committed log entries in order and holds the keys and
//! values. Client requests carry a [`RequestId`]; the store remembers the
//! latest request and answer per client, so a request that reaches the log
//! twice (a retry after a timeout or a leader change) is applied once and
//! the retry gets the first answer back.

mod client;
mod cluster;
mod snapshot;

use std::collections::BTreeMap;

use crate::log::{ClientId, ClientOp, Command, Entry, RequestId};
use crate::types::LogIndex;

pub use client::{KvClient, RETRY_TICKS};
pub use cluster::{KvCluster, KvError, KvRequest, Poll, Ticket, Wait};
pub use snapshot::SnapshotError;

/// The answer to a client request: the value read for a get, or the value
/// a put replaced or a delete removed. `None` means the key was missing.
pub type Answer = Option<Vec<u8>>;

/// What applying one entry did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    /// A no-op, or a put or delete that carries no client id.
    Plain,
    /// A client request seen for the first time.
    Fresh(RequestId),
    /// A retry of the client's latest request. Nothing changed and the
    /// first answer stands.
    Duplicate(RequestId),
    /// An older request from a client that has already moved on. Ignored.
    Stale(RequestId),
}

/// The latest request a client had applied, and its answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Session {
    pub(crate) seq: u64,
    pub(crate) answer: Answer,
}

/// The replicated key-value state on one node.
///
/// Every node applies the same committed entries in the same order, so
/// every store that reaches the same index holds the same data.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KvStore {
    pub(crate) data: BTreeMap<Vec<u8>, Vec<u8>>,
    pub(crate) sessions: BTreeMap<ClientId, Session>,
    pub(crate) last_applied: LogIndex,
}

impl KvStore {
    /// An empty store that has applied nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Index of the last entry applied.
    pub fn last_applied(&self) -> LogIndex {
        self.last_applied
    }

    /// Reads `key` from this node's applied state. This is not a
    /// linearizable read: a lagging follower or a cut-off old leader can
    /// hold an old value. Clients read through the log instead.
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.data.get(key).map(Vec::as_slice)
    }

    /// Number of keys.
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// True when the store has no keys.
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Every key and value, sorted by key.
    pub fn pairs(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.data.iter().map(|(k, v)| (k.as_slice(), v.as_slice()))
    }

    /// The answer to `id`, if it is the latest request this store applied
    /// for that client.
    pub fn answer(&self, id: RequestId) -> Option<&Answer> {
        self.sessions
            .get(&id.client)
            .filter(|session| session.seq == id.seq)
            .map(|session| &session.answer)
    }

    /// Highest sequence number applied for `client`, or zero.
    pub fn last_seq(&self, client: ClientId) -> u64 {
        self.sessions.get(&client).map_or(0, |s| s.seq)
    }

    /// Applies the next committed entry.
    ///
    /// # Panics
    ///
    /// If `entry` is not the one right after the last applied entry.
    /// Applying out of order would let two nodes drift apart.
    pub fn apply(&mut self, entry: &Entry) -> Applied {
        assert_eq!(
            entry.index,
            self.last_applied.next(),
            "entries must be applied in log order"
        );
        self.last_applied = entry.index;
        match &entry.command {
            Command::Noop | Command::Membership { .. } => Applied::Plain,
            Command::Put { key, value } => {
                self.data.insert(key.clone(), value.clone());
                Applied::Plain
            }
            Command::Delete { key } => {
                self.data.remove(key);
                Applied::Plain
            }
            Command::Client { id, op } => self.apply_request(*id, op),
        }
    }

    /// Applies every entry in `log` past the last applied index. `log` is
    /// a run of committed entries in order, as [`crate::raft::Raft::applied`]
    /// returns it, and must not start past the next entry this store needs.
    pub fn catch_up(&mut self, log: &[Entry]) {
        for entry in log {
            if entry.index > self.last_applied {
                self.apply(entry);
            }
        }
    }

    fn apply_request(&mut self, id: RequestId, op: &ClientOp) -> Applied {
        let last = self.last_seq(id.client);
        if id.seq == last {
            return Applied::Duplicate(id);
        }
        if id.seq < last {
            return Applied::Stale(id);
        }
        let answer = match op {
            ClientOp::Get { key } => self.data.get(key).cloned(),
            ClientOp::Put { key, value } => self.data.insert(key.clone(), value.clone()),
            ClientOp::Delete { key } => self.data.remove(key),
        };
        self.sessions.insert(
            id.client,
            Session {
                seq: id.seq,
                answer,
            },
        );
        Applied::Fresh(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Term;

    fn req(client: u64, seq: u64) -> RequestId {
        RequestId {
            client: ClientId::new(client),
            seq,
        }
    }

    fn put(key: &str, value: &str) -> ClientOp {
        ClientOp::Put {
            key: key.into(),
            value: value.into(),
        }
    }

    fn get(key: &str) -> ClientOp {
        ClientOp::Get { key: key.into() }
    }

    fn delete(key: &str) -> ClientOp {
        ClientOp::Delete { key: key.into() }
    }

    /// Applies `ops` as entries 1, 2, 3 and so on, returning what each did.
    fn run(store: &mut KvStore, ops: Vec<(RequestId, ClientOp)>) -> Vec<Applied> {
        ops.into_iter()
            .map(|(id, op)| {
                let index = store.last_applied().next();
                store.apply(&Entry::new(index, Term::new(1), Command::Client { id, op }))
            })
            .collect()
    }

    #[test]
    fn requests_change_the_data_and_answer_with_the_old_value() {
        let mut store = KvStore::new();
        run(&mut store, vec![(req(1, 1), put("a", "1"))]);
        assert_eq!(store.answer(req(1, 1)), Some(&None));
        run(&mut store, vec![(req(1, 2), put("a", "2"))]);
        assert_eq!(store.answer(req(1, 2)), Some(&Some(b"1".to_vec())));
        run(&mut store, vec![(req(1, 3), get("a"))]);
        assert_eq!(store.answer(req(1, 3)), Some(&Some(b"2".to_vec())));
        run(&mut store, vec![(req(1, 4), delete("a"))]);
        assert_eq!(store.answer(req(1, 4)), Some(&Some(b"2".to_vec())));
        run(
            &mut store,
            vec![(req(1, 5), get("a")), (req(1, 6), delete("a"))],
        );
        assert_eq!(store.answer(req(1, 6)), Some(&None));
        assert!(store.is_empty());
        assert_eq!(store.last_applied(), LogIndex::new(6));
    }

    #[test]
    fn a_retried_request_is_applied_once_and_keeps_its_first_answer() {
        let mut store = KvStore::new();
        let applied = run(
            &mut store,
            vec![
                (req(1, 1), delete("k")),
                (req(2, 1), put("k", "x")),
                (req(1, 1), delete("k")),
            ],
        );
        assert_eq!(
            applied,
            [
                Applied::Fresh(req(1, 1)),
                Applied::Fresh(req(2, 1)),
                Applied::Duplicate(req(1, 1))
            ]
        );
        assert_eq!(store.get(b"k"), Some(&b"x"[..]), "the retry did not delete");
        assert_eq!(store.answer(req(1, 1)), Some(&None));
    }

    #[test]
    fn a_late_old_request_is_ignored() {
        let mut store = KvStore::new();
        let applied = run(
            &mut store,
            vec![(req(1, 2), put("k", "new")), (req(1, 1), put("k", "old"))],
        );
        assert_eq!(applied[1], Applied::Stale(req(1, 1)));
        assert_eq!(store.get(b"k"), Some(&b"new"[..]));
        assert_eq!(store.answer(req(1, 1)), None, "only the latest is kept");
        assert_eq!(store.last_seq(ClientId::new(1)), 2);
    }

    #[test]
    fn plain_commands_and_noops_apply_without_a_session() {
        let mut store = KvStore::new();
        let entries = [
            Command::Noop,
            Command::Put {
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            },
            Command::Put {
                key: b"b".to_vec(),
                value: b"2".to_vec(),
            },
            Command::Delete { key: b"a".to_vec() },
        ];
        let log: Vec<Entry> = (1..)
            .zip(entries)
            .map(|(i, c)| Entry::new(LogIndex::new(i), Term::new(1), c))
            .collect();
        store.catch_up(&log[..2]);
        assert_eq!(store.get(b"a"), Some(&b"1"[..]));
        store.catch_up(&log);
        store.catch_up(&log);
        let pairs: Vec<_> = store.pairs().collect();
        assert_eq!(pairs, [(&b"b"[..], &b"2"[..])]);
        assert_eq!(store.last_applied(), LogIndex::new(4));
        assert_eq!(store.last_seq(ClientId::new(1)), 0);
    }

    #[test]
    fn catching_up_from_a_tail_skips_what_is_already_applied() {
        let log: Vec<Entry> = (1..=5)
            .map(|i| Entry::new(LogIndex::new(i), Term::new(1), Command::Noop))
            .collect();
        let mut store = KvStore::new();
        store.catch_up(&log[..3]);
        store.catch_up(&log[1..]);
        assert_eq!(store.last_applied(), LogIndex::new(5));
    }

    #[test]
    #[should_panic(expected = "log order")]
    fn catching_up_from_a_tail_with_a_gap_panics() {
        let log: Vec<Entry> = (3..=4)
            .map(|i| Entry::new(LogIndex::new(i), Term::new(1), Command::Noop))
            .collect();
        KvStore::new().catch_up(&log);
    }

    #[test]
    #[should_panic(expected = "log order")]
    fn applying_out_of_order_panics() {
        let mut store = KvStore::new();
        store.apply(&Entry::new(LogIndex::new(2), Term::new(1), Command::Noop));
    }
}
