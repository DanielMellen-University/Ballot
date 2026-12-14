//! A storage backend that keeps everything in files in one directory.
//!
//! The directory holds four files:
//!
//! - `state`: the term and vote, as one record.
//! - `log`: a header record with the index and term the log starts after,
//!   then one record per entry, in order.
//! - `snapshot`: the latest snapshot, as one record.
//! - `kv`: key-value changes, one record each, replayed in order on open.
//!
//! `state`, `snapshot` and a rewritten `log` or `kv` are written to a
//! temporary file and renamed into place, so a crash leaves either the old
//! file or the new one. Log entries and KV changes are appended. A crash in
//! the middle of an append leaves a short or damaged last record, which
//! opening the store drops. Every write is synced before the call returns
//! unless the store was opened with [`Durability::Buffered`], so a node can
//! send its reply as soon as a storage call succeeds.
//!
//! Reads are served from a [`MemStorage`] copy kept in step with the files.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use super::codec::{self, Read, Reader, Writer};
use super::{HardState, MemStorage, Result, Snapshot, SnapshotMeta, Storage, StorageError};
use crate::log::Entry;
use crate::types::{LogIndex, NodeId, Term};

const STATE: &str = "state";
const LOG: &str = "log";
const SNAPSHOT: &str = "snapshot";
const KV: &str = "kv";

const KV_PUT: u8 = 1;
const KV_DELETE: u8 = 2;

/// How hard each write tries to reach the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Durability {
    /// Sync every write to the disk before returning. Survives power loss.
    #[default]
    Fsync,
    /// Hand writes to the operating system without syncing. Survives the
    /// process crashing but not the machine losing power. Faster, for
    /// tests that only crash the process.
    Buffered,
}

/// Keeps a node's term, vote, log, snapshot and key-value data in files
/// under one directory, so the node can be restarted from that directory.
#[derive(Debug)]
pub struct DiskStorage {
    dir: PathBuf,
    durability: Durability,
    mem: MemStorage,
    log: File,
    /// Byte length of the log header record.
    log_start: u64,
    /// Where each entry's record ends in the log file, in log order.
    ends: Vec<u64>,
    kv: File,
}

fn corrupt(file: &Path, offset: usize, reason: impl Into<String>) -> StorageError {
    StorageError::Corrupt {
        file: file.to_path_buf(),
        offset: offset as u64,
        reason: reason.into(),
    }
}

/// Reads a file that holds exactly one record. A missing file is `None`.
/// These files are only ever replaced by a rename, so a bad record means
/// damage, not a crash.
fn read_single(path: &Path) -> Result<Option<Vec<u8>>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(StorageError::io(format!("read {}", path.display()), err)),
    };
    match codec::read_record(&bytes, 0) {
        Read::Record { payload, end } if end == bytes.len() => Ok(Some(payload.to_vec())),
        Read::Record { end, .. } => Err(corrupt(path, end, "extra bytes after the record")),
        _ => Err(corrupt(path, 0, "bad record")),
    }
}

/// Reads every record in an append-only file. A torn last record is cut
/// off the file. Returns each payload with the byte offset it ends at.
fn read_journal(path: &Path, file: &File) -> Result<Vec<(Vec<u8>, u64)>> {
    let bytes =
        fs::read(path).map_err(|e| StorageError::io(format!("read {}", path.display()), e))?;
    let mut records = Vec::new();
    let mut at = 0;
    loop {
        match codec::read_record(&bytes, at) {
            Read::Record { payload, end } => {
                records.push((payload.to_vec(), end as u64));
                at = end;
            }
            Read::End => break,
            Read::TornTail => {
                file.set_len(at as u64)
                    .and_then(|()| file.sync_all())
                    .map_err(|e| StorageError::io(format!("trim {}", path.display()), e))?;
                break;
            }
            Read::Corrupt => return Err(corrupt(path, at, "bad checksum before the last record")),
        }
    }
    Ok(records)
}

fn encode_state(state: HardState) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(state.term.get());
    match state.voted_for {
        Some(id) => w.u8(1).u64(id.get()),
        None => w.u8(0),
    };
    w.0
}

fn decode_state(bytes: &[u8]) -> Option<HardState> {
    let mut r = Reader::new(bytes);
    let term = Term::new(r.u64()?);
    let voted_for = match r.u8()? {
        0 => None,
        1 => Some(NodeId::new(r.u64()?)),
        _ => return None,
    };
    r.done().then_some(HardState { term, voted_for })
}

fn encode_log_start(index: LogIndex, term: Term) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(index.get()).u64(term.get());
    w.0
}

fn decode_log_start(bytes: &[u8]) -> Option<(LogIndex, Term)> {
    let mut r = Reader::new(bytes);
    let start = (LogIndex::new(r.u64()?), Term::new(r.u64()?));
    r.done().then_some(start)
}

fn encode_snapshot(snapshot: &Snapshot) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(snapshot.meta.last_index.get())
        .u64(snapshot.meta.last_term.get())
        .bytes(&snapshot.data)
        .u64(snapshot.members.len() as u64);
    for member in &snapshot.members {
        w.u64(member.get());
    }
    w.0
}

fn decode_snapshot(bytes: &[u8]) -> Option<Snapshot> {
    let mut r = Reader::new(bytes);
    let meta = SnapshotMeta {
        last_index: LogIndex::new(r.u64()?),
        last_term: Term::new(r.u64()?),
    };
    let data = r.bytes()?;
    let mut members = Vec::new();
    // Snapshots written before membership changes end after the data.
    if !r.done() {
        for _ in 0..r.u64()? {
            members.push(NodeId::new(r.u64()?));
        }
    }
    r.done().then_some(Snapshot {
        meta,
        data,
        members,
    })
}

fn encode_put(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut w = Writer::default();
    w.u8(KV_PUT).bytes(key).bytes(value);
    w.0
}

fn encode_delete(key: &[u8]) -> Vec<u8> {
    let mut w = Writer::default();
    w.u8(KV_DELETE).bytes(key);
    w.0
}

/// Applies one KV journal record to `kv`. False if the record is not one.
fn replay_kv(kv: &mut BTreeMap<Vec<u8>, Vec<u8>>, bytes: &[u8]) -> bool {
    let mut r = Reader::new(bytes);
    match r.u8() {
        Some(KV_PUT) => match (r.bytes(), r.bytes()) {
            (Some(key), Some(value)) if r.done() => {
                kv.insert(key, value);
                true
            }
            _ => false,
        },
        Some(KV_DELETE) => match r.bytes() {
            Some(key) if r.done() => {
                kv.remove(&key);
                true
            }
            _ => false,
        },
        _ => false,
    }
}

impl DiskStorage {
    /// Opens the store in `dir`, creating the directory and empty files if
    /// they are missing. Every write is synced.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(dir, Durability::Fsync)
    }

    /// Opens the store in `dir` with the given durability.
    ///
    /// Opening recovers from any crash: a torn last log entry or KV change
    /// is dropped, a leftover temporary file is removed, and a snapshot
    /// saved just before a crash that left the old log in place is applied
    /// to the log again. Damage a crash can't cause is reported as
    /// [`StorageError::Corrupt`] instead of being repaired.
    pub fn open_with(dir: impl AsRef<Path>, durability: Durability) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)
            .map_err(|e| StorageError::io(format!("create {}", dir.display()), e))?;
        for name in [STATE, LOG, SNAPSHOT, KV] {
            let tmp = dir.join(format!("{name}.tmp"));
            if tmp.exists() {
                fs::remove_file(&tmp)
                    .map_err(|e| StorageError::io(format!("remove {}", tmp.display()), e))?;
            }
        }

        let state_path = dir.join(STATE);
        let hard_state = match read_single(&state_path)? {
            Some(bytes) => {
                decode_state(&bytes).ok_or_else(|| corrupt(&state_path, 0, "bad term and vote"))?
            }
            None => HardState::default(),
        };
        let snapshot_path = dir.join(SNAPSHOT);
        let snapshot = match read_single(&snapshot_path)? {
            Some(bytes) => Some(
                decode_snapshot(&bytes)
                    .ok_or_else(|| corrupt(&snapshot_path, 0, "bad snapshot"))?,
            ),
            None => None,
        };

        let log_path = dir.join(LOG);
        if !log_path.exists() {
            let header = codec::record(&encode_log_start(LogIndex::ZERO, Term::ZERO));
            replace_file(&dir, LOG, &header, durability)?;
        }
        let log = open_rw(&log_path)?;
        let records = read_journal(&log_path, &log)?;
        let Some(((header, log_start), entries)) = records.split_first() else {
            return Err(corrupt(&log_path, 0, "missing log header"));
        };
        let (offset, offset_term) =
            decode_log_start(header).ok_or_else(|| corrupt(&log_path, 0, "bad log header"))?;

        let kv_path = dir.join(KV);
        let kv = open_rw(&kv_path)?;
        let mut pairs = BTreeMap::new();
        let mut at = 0;
        for (record, end) in read_journal(&kv_path, &kv)? {
            if !replay_kv(&mut pairs, &record) {
                return Err(corrupt(&kv_path, at, "bad key-value change"));
            }
            at = end as usize;
        }

        // The snapshot file is renamed into place before the log is
        // rewritten, so after a crash in between the snapshot can be ahead
        // of the log. It can never be behind it.
        let pending = match &snapshot {
            Some(s) if s.meta.last_index > offset => Some(s.clone()),
            Some(s) if (s.meta.last_index, s.meta.last_term) == (offset, offset_term) => None,
            None if offset == LogIndex::ZERO => None,
            _ => {
                return Err(corrupt(
                    &log_path,
                    0,
                    "log start does not match the snapshot",
                ));
            }
        };
        let kept = if pending.is_some() { None } else { snapshot };
        let mut mem = MemStorage::from_parts(hard_state, offset, offset_term, kept, pairs);
        let mut ends = Vec::with_capacity(entries.len());
        let mut at = *log_start;
        for (bytes, end) in entries {
            let entry = codec::decode_entry(bytes)
                .ok_or_else(|| corrupt(&log_path, at as usize, "bad log entry"))?;
            mem.append(&[entry])
                .map_err(|e| corrupt(&log_path, at as usize, e.to_string()))?;
            ends.push(*end);
            at = *end;
        }

        let mut store = DiskStorage {
            dir,
            durability,
            mem,
            log,
            log_start: *log_start,
            ends,
            kv,
        };
        if let Some(snapshot) = pending {
            store.mem.save_snapshot(snapshot)?;
            store.rewrite_log()?;
        }
        Ok(store)
    }

    /// The directory this store lives in.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// How hard writes try to reach the disk.
    pub fn durability(&self) -> Durability {
        self.durability
    }

    fn sync(&self, file: &File, what: &str) -> Result<()> {
        if self.durability == Durability::Fsync {
            file.sync_data()
                .map_err(|e| StorageError::io(format!("sync {what}"), e))?;
        }
        Ok(())
    }

    fn replace(&self, name: &str, contents: &[u8]) -> Result<()> {
        replace_file(&self.dir, name, contents, self.durability)
    }

    /// Writes the whole log as it now stands in memory to a fresh file.
    fn rewrite_log(&mut self) -> Result<()> {
        let (offset, offset_term) = self.mem.offset();
        let mut bytes = codec::record(&encode_log_start(offset, offset_term));
        let log_start = bytes.len() as u64;
        let mut ends = Vec::new();
        let first = self.mem.first_index()?;
        let end = self.mem.last_index()?.next();
        for entry in self.mem.entries(first, end)? {
            bytes.extend(codec::record(&codec::encode_entry(&entry)));
            ends.push(bytes.len() as u64);
        }
        self.replace(LOG, &bytes)?;
        self.log = open_rw(&self.dir.join(LOG))?;
        self.log_start = log_start;
        self.ends = ends;
        Ok(())
    }

    fn append_kv(&mut self, record: &[u8]) -> Result<()> {
        let bytes = codec::record(record);
        self.kv
            .seek(SeekFrom::End(0))
            .and_then(|_| self.kv.write_all(&bytes))
            .map_err(|e| StorageError::io("append to kv", e))?;
        self.sync(&self.kv, "kv")
    }
}

fn open_rw(path: &Path) -> Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(|e| StorageError::io(format!("open {}", path.display()), e))
}

/// Replaces `dir/name` with `contents` through a temporary file and a
/// rename, so readers see either the old file or the new one.
fn replace_file(dir: &Path, name: &str, contents: &[u8], durability: Durability) -> Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    let path = dir.join(name);
    let io = |e| StorageError::io(format!("write {}", path.display()), e);
    let mut file = File::create(&tmp).map_err(io)?;
    file.write_all(contents).map_err(io)?;
    if durability == Durability::Fsync {
        file.sync_all().map_err(io)?;
    }
    drop(file);
    fs::rename(&tmp, &path).map_err(io)?;
    if durability == Durability::Fsync {
        // The rename itself lives in the directory, so sync that too.
        File::open(dir).and_then(|d| d.sync_all()).map_err(io)?;
    }
    Ok(())
}

impl Storage for DiskStorage {
    fn hard_state(&self) -> Result<HardState> {
        self.mem.hard_state()
    }

    fn save_hard_state(&mut self, state: HardState) -> Result<()> {
        self.replace(STATE, &codec::record(&encode_state(state)))?;
        self.mem.save_hard_state(state)
    }

    fn first_index(&self) -> Result<LogIndex> {
        self.mem.first_index()
    }

    fn last_index(&self) -> Result<LogIndex> {
        self.mem.last_index()
    }

    fn term_at(&self, index: LogIndex) -> Result<Term> {
        self.mem.term_at(index)
    }

    fn entries(&self, from: LogIndex, to: LogIndex) -> Result<Vec<Entry>> {
        self.mem.entries(from, to)
    }

    fn append(&mut self, entries: &[Entry]) -> Result<()> {
        let Some(first) = entries.first() else {
            return self.mem.append(entries);
        };
        // The memory copy checks the entries first and is rolled back if
        // the disk write fails.
        self.mem.append(entries)?;
        let base = self.ends.last().copied().unwrap_or(self.log_start);
        let mut bytes = Vec::new();
        let mut ends = Vec::with_capacity(entries.len());
        for entry in entries {
            bytes.extend(codec::record(&codec::encode_entry(entry)));
            ends.push(base + bytes.len() as u64);
        }
        let written = self
            .log
            .seek(SeekFrom::Start(base))
            .and_then(|_| self.log.write_all(&bytes))
            .map_err(|e| StorageError::io("append to log", e))
            .and_then(|()| self.sync(&self.log, "log"));
        if let Err(err) = written {
            self.mem.truncate_from(first.index)?;
            return Err(err);
        }
        self.ends.extend(ends);
        Ok(())
    }

    fn truncate_from(&mut self, index: LogIndex) -> Result<()> {
        let first = self.mem.first_index()?;
        let last = self.mem.last_index()?;
        if index < first {
            return Err(StorageError::Compacted { index });
        }
        if index > last.next() {
            return Err(StorageError::Unavailable { index });
        }
        let keep = (index.get() - first.get()) as usize;
        let len = if keep == 0 {
            self.log_start
        } else {
            self.ends[keep - 1]
        };
        self.log
            .set_len(len)
            .map_err(|e| StorageError::io("truncate log", e))?;
        self.sync(&self.log, "log")?;
        self.ends.truncate(keep);
        self.mem.truncate_from(index)
    }

    fn snapshot(&self) -> Result<Option<Snapshot>> {
        self.mem.snapshot()
    }

    fn save_snapshot(&mut self, snapshot: Snapshot) -> Result<()> {
        let mut next = self.mem.clone();
        next.save_snapshot(snapshot.clone())?;
        self.replace(SNAPSHOT, &codec::record(&encode_snapshot(&snapshot)))?;
        let old = std::mem::replace(&mut self.mem, next);
        if let Err(err) = self.rewrite_log() {
            // The snapshot file is in place; reopening finishes the job.
            self.mem = old;
            return Err(err);
        }
        Ok(())
    }

    fn kv_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.mem.kv_get(key)
    }

    fn kv_put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.append_kv(&encode_put(key, value))?;
        self.mem.kv_put(key, value)
    }

    fn kv_delete(&mut self, key: &[u8]) -> Result<()> {
        self.append_kv(&encode_delete(key))?;
        self.mem.kv_delete(key)
    }

    fn kv_pairs(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.mem.kv_pairs()
    }

    fn kv_replace(&mut self, pairs: Vec<(Vec<u8>, Vec<u8>)>) -> Result<()> {
        let mut bytes = Vec::new();
        for (key, value) in &pairs {
            bytes.extend(codec::record(&encode_put(key, value)));
        }
        self.replace(KV, &bytes)?;
        self.kv = open_rw(&self.dir.join(KV))?;
        self.mem.kv_replace(pairs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_saved_without_members_still_decodes() {
        let mut w = Writer::default();
        w.u64(4).u64(2).bytes(b"state");
        let snapshot = decode_snapshot(&w.0).unwrap();
        assert_eq!(snapshot.meta.last_index, LogIndex::new(4));
        assert_eq!(snapshot.data, b"state");
        assert!(snapshot.members.is_empty());
    }

    #[test]
    fn a_snapshot_with_a_cut_member_list_is_rejected() {
        let snapshot = Snapshot {
            meta: SnapshotMeta {
                last_index: LogIndex::new(4),
                last_term: Term::new(2),
            },
            data: b"state".to_vec(),
            members: vec![NodeId::new(1), NodeId::new(2)],
        };
        let bytes = encode_snapshot(&snapshot);
        assert_eq!(decode_snapshot(&bytes), Some(snapshot));
        assert_eq!(decode_snapshot(&bytes[..bytes.len() - 1]), None);
    }
}
