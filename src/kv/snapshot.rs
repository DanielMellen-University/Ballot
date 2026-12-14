//! Turning a [`KvStore`] into snapshot bytes and back.
//!
//! The format is plain and fixed: a 4-byte tag, then the key count and
//! each key and value, then the session count and each client's latest
//! sequence number and answer. Numbers are little-endian u64 and byte
//! strings carry their length in front. Sessions are part of the snapshot
//! so a node restored from one still drops retried requests.

use std::fmt;

use super::{Answer, KvStore, Session};
use crate::log::ClientId;
use crate::storage::{Snapshot, SnapshotMeta};
use crate::types::Term;

const TAG: &[u8; 4] = b"BKV1";

/// Why snapshot bytes could not be read back into a store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotError {
    /// The bytes do not start with the expected tag.
    BadTag,
    /// The bytes end in the middle of a value.
    Truncated,
    /// Bytes are left over after the last session.
    TrailingBytes,
}

impl fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BadTag => "snapshot does not start with the KV tag",
            Self::Truncated => "snapshot ends early",
            Self::TrailingBytes => "snapshot has extra bytes at the end",
        })
    }
}

impl std::error::Error for SnapshotError {}

impl KvStore {
    /// Snapshot of everything applied so far. `last_term` is the term of
    /// the entry at [`KvStore::last_applied`], which the caller reads
    /// from the log.
    pub fn snapshot(&self, last_term: Term) -> Snapshot {
        let mut out = TAG.to_vec();
        put_u64(&mut out, self.data.len() as u64);
        for (key, value) in &self.data {
            put_bytes(&mut out, key);
            put_bytes(&mut out, value);
        }
        put_u64(&mut out, self.sessions.len() as u64);
        for (client, session) in &self.sessions {
            put_u64(&mut out, client.get());
            put_u64(&mut out, session.seq);
            match &session.answer {
                None => out.push(0),
                Some(value) => {
                    out.push(1);
                    put_bytes(&mut out, value);
                }
            }
        }
        Snapshot {
            meta: SnapshotMeta {
                last_index: self.last_applied,
                last_term,
            },
            data: out,
            members: Vec::new(),
        }
    }

    /// Rebuilds a store from a snapshot. The store resumes applying right
    /// after `snapshot.meta.last_index`.
    pub fn restore(snapshot: &Snapshot) -> Result<KvStore, SnapshotError> {
        let mut input = Reader(&snapshot.data);
        if input.take(TAG.len())? != TAG {
            return Err(SnapshotError::BadTag);
        }
        let mut store = KvStore {
            last_applied: snapshot.meta.last_index,
            ..KvStore::default()
        };
        for _ in 0..input.u64()? {
            let key = input.bytes()?;
            let value = input.bytes()?;
            store.data.insert(key, value);
        }
        for _ in 0..input.u64()? {
            let client = ClientId::new(input.u64()?);
            let seq = input.u64()?;
            let answer: Answer = match input.take(1)? {
                [0] => None,
                _ => Some(input.bytes()?),
            };
            store.sessions.insert(client, Session { seq, answer });
        }
        if !input.0.is_empty() {
            return Err(SnapshotError::TrailingBytes);
        }
        Ok(store)
    }
}

fn put_u64(out: &mut Vec<u8>, n: u64) {
    out.extend_from_slice(&n.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u64(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], SnapshotError> {
        if self.0.len() < n {
            return Err(SnapshotError::Truncated);
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }

    fn u64(&mut self) -> Result<u64, SnapshotError> {
        let raw = self.take(8)?;
        Ok(u64::from_le_bytes(raw.try_into().expect("took 8 bytes")))
    }

    fn bytes(&mut self) -> Result<Vec<u8>, SnapshotError> {
        let len = usize::try_from(self.u64()?).map_err(|_| SnapshotError::Truncated)?;
        Ok(self.take(len)?.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::Applied;
    use crate::log::{ClientOp, Command, Entry, RequestId};
    use crate::storage::{MemStorage, Storage};
    use crate::types::LogIndex;

    fn entry(index: u64, client: u64, seq: u64, op: ClientOp) -> Entry {
        let id = RequestId {
            client: ClientId::new(client),
            seq,
        };
        Entry::new(
            LogIndex::new(index),
            Term::new(2),
            Command::Client { id, op },
        )
    }

    fn sample() -> (KvStore, Vec<Entry>) {
        let log = vec![
            entry(
                1,
                1,
                1,
                ClientOp::Put {
                    key: b"a".to_vec(),
                    value: b"1".to_vec(),
                },
            ),
            entry(
                2,
                2,
                1,
                ClientOp::Put {
                    key: b"".to_vec(),
                    value: vec![0, 255],
                },
            ),
            entry(
                3,
                2,
                2,
                ClientOp::Get {
                    key: b"zz".to_vec(),
                },
            ),
            entry(4, 1, 2, ClientOp::Delete { key: b"a".to_vec() }),
            entry(
                5,
                3,
                1,
                ClientOp::Put {
                    key: b"b".to_vec(),
                    value: b"3".to_vec(),
                },
            ),
        ];
        let mut store = KvStore::new();
        store.catch_up(&log);
        (store, log)
    }

    #[test]
    fn a_snapshot_round_trips_through_storage() {
        let (store, _) = sample();
        let mut disk = MemStorage::default();
        disk.save_snapshot(store.snapshot(Term::new(2))).unwrap();
        let saved = disk.snapshot().unwrap().unwrap();
        assert_eq!(saved.meta.last_index, LogIndex::new(5));
        assert_eq!(saved.meta.last_term, Term::new(2));
        assert_eq!(KvStore::restore(&saved).unwrap(), store);
    }

    #[test]
    fn a_restored_store_still_drops_retries_and_keeps_applying() {
        let (store, _) = sample();
        let mut restored = KvStore::restore(&store.snapshot(Term::new(2))).unwrap();
        let retry = entry(6, 1, 2, ClientOp::Delete { key: b"b".to_vec() });
        assert!(matches!(restored.apply(&retry), Applied::Duplicate(_)));
        assert_eq!(restored.get(b"b"), Some(&b"3"[..]));
        let id = RequestId {
            client: ClientId::new(1),
            seq: 2,
        };
        assert_eq!(restored.answer(id), Some(&Some(b"1".to_vec())));
        let next = entry(7, 1, 3, ClientOp::Get { key: b"b".to_vec() });
        assert!(matches!(restored.apply(&next), Applied::Fresh(_)));
    }

    #[test]
    fn an_empty_store_round_trips() {
        let empty = KvStore::new();
        assert_eq!(
            KvStore::restore(&empty.snapshot(Term::ZERO)).unwrap(),
            empty
        );
    }

    #[test]
    fn damaged_bytes_are_rejected() {
        let (store, _) = sample();
        let good = store.snapshot(Term::new(2));
        let with = |data: Vec<u8>| Snapshot {
            meta: good.meta,
            data,
            members: Vec::new(),
        };
        let mut bad_tag = good.data.clone();
        bad_tag[0] = b'X';
        assert_eq!(KvStore::restore(&with(bad_tag)), Err(SnapshotError::BadTag));
        for cut in 0..good.data.len() {
            let short = with(good.data[..cut].to_vec());
            assert_eq!(KvStore::restore(&short), Err(SnapshotError::Truncated));
        }
        let mut long = good.data.clone();
        long.push(0);
        assert_eq!(
            KvStore::restore(&with(long)),
            Err(SnapshotError::TrailingBytes)
        );
    }
}
