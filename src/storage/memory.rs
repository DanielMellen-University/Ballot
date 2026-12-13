use std::collections::BTreeMap;

use super::{HardState, Result, Snapshot, Storage, StorageError};
use crate::log::Entry;
use crate::types::{LogIndex, Term};

/// Keeps everything in memory. Used by tests and the simulator until a disk
/// backend is ready. Nothing survives the process.
#[derive(Debug, Default, Clone)]
pub struct MemStorage {
    hard_state: HardState,
    /// Entries in order. `log[0]` is at index `offset + 1`.
    log: Vec<Entry>,
    /// Index of the last entry folded away before `log[0]`.
    offset: LogIndex,
    /// Term of the entry at `offset`.
    offset_term: Term,
    snapshot: Option<Snapshot>,
    kv: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MemStorage {
    /// Makes an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// A store that starts after `offset`, whose entry has `offset_term`,
    /// with an empty log. [`super::DiskStorage`] builds its view with this
    /// and then appends the entries it reads back.
    pub(super) fn from_parts(
        hard_state: HardState,
        offset: LogIndex,
        offset_term: Term,
        snapshot: Option<Snapshot>,
        kv: BTreeMap<Vec<u8>, Vec<u8>>,
    ) -> Self {
        MemStorage {
            hard_state,
            log: Vec::new(),
            offset,
            offset_term,
            snapshot,
            kv,
        }
    }

    /// Index and term of the last entry folded into the snapshot.
    pub(super) fn offset(&self) -> (LogIndex, Term) {
        (self.offset, self.offset_term)
    }

    fn position(&self, index: LogIndex) -> usize {
        (index.get() - self.offset.get() - 1) as usize
    }
}

impl Storage for MemStorage {
    fn hard_state(&self) -> Result<HardState> {
        Ok(self.hard_state)
    }

    fn save_hard_state(&mut self, state: HardState) -> Result<()> {
        self.hard_state = state;
        Ok(())
    }

    fn first_index(&self) -> Result<LogIndex> {
        Ok(self.offset.next())
    }

    fn last_index(&self) -> Result<LogIndex> {
        Ok(LogIndex::new(self.offset.get() + self.log.len() as u64))
    }

    fn term_at(&self, index: LogIndex) -> Result<Term> {
        if index == LogIndex::ZERO {
            return Ok(Term::ZERO);
        }
        if index < self.offset {
            return Err(StorageError::Compacted { index });
        }
        if index == self.offset {
            return Ok(self.offset_term);
        }
        if index > self.last_index()? {
            return Err(StorageError::Unavailable { index });
        }
        Ok(self.log[self.position(index)].term)
    }

    fn entries(&self, from: LogIndex, to: LogIndex) -> Result<Vec<Entry>> {
        if from <= self.offset {
            return Err(StorageError::Compacted { index: from });
        }
        let end = self.last_index()?.next();
        if to > end {
            return Err(StorageError::Unavailable { index: end });
        }
        if from >= to {
            return Ok(Vec::new());
        }
        Ok(self.log[self.position(from)..self.position(to)].to_vec())
    }

    fn append(&mut self, entries: &[Entry]) -> Result<()> {
        let mut expected = self.last_index()?.next();
        let mut previous = self.term_at(self.last_index()?)?;
        for entry in entries {
            if entry.index != expected {
                return Err(StorageError::NotContiguous {
                    expected,
                    got: entry.index,
                });
            }
            if entry.term < previous {
                return Err(StorageError::TermWentBack {
                    index: entry.index,
                    term: entry.term,
                    previous,
                });
            }
            expected = expected.next();
            previous = entry.term;
        }
        self.log.extend_from_slice(entries);
        Ok(())
    }

    fn truncate_from(&mut self, index: LogIndex) -> Result<()> {
        if index <= self.offset {
            return Err(StorageError::Compacted { index });
        }
        let end = self.last_index()?.next();
        if index > end {
            return Err(StorageError::Unavailable { index });
        }
        let keep = self.position(index);
        self.log.truncate(keep);
        Ok(())
    }

    fn snapshot(&self) -> Result<Option<Snapshot>> {
        Ok(self.snapshot.clone())
    }

    fn save_snapshot(&mut self, snapshot: Snapshot) -> Result<()> {
        let meta = snapshot.meta;
        if meta.last_index <= self.offset {
            return Err(StorageError::StaleSnapshot {
                have: self.offset,
                got: meta.last_index,
            });
        }
        let matches = meta.last_index <= self.last_index()?
            && self.term_at(meta.last_index)? == meta.last_term;
        if matches {
            let covered = self.position(meta.last_index) + 1;
            self.log.drain(..covered);
        } else {
            self.log.clear();
        }
        self.offset = meta.last_index;
        self.offset_term = meta.last_term;
        self.snapshot = Some(snapshot);
        Ok(())
    }

    fn kv_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.kv.get(key).cloned())
    }

    fn kv_put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.kv.insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    fn kv_delete(&mut self, key: &[u8]) -> Result<()> {
        self.kv.remove(key);
        Ok(())
    }

    fn kv_pairs(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self
            .kv
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    fn kv_replace(&mut self, pairs: Vec<(Vec<u8>, Vec<u8>)>) -> Result<()> {
        self.kv = pairs.into_iter().collect();
        Ok(())
    }
}
