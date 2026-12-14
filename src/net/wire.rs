//! Binary encoding for the messages nodes send each other.
//!
//! Every number is a little-endian u64, a flag is one byte and a byte
//! string carries its u64 length in front. The same layout as the disk
//! codec, so a log entry looks the same on the wire and in a file. Each
//! function here writes or reads one message type; [`Frame`] adds the tag
//! that says which one a frame holds.

#![allow(dead_code)]

use std::fmt;

use crate::election::{RequestVote, RequestVoteReply};
use crate::log::Entry;
use crate::raft::{AppendEntries, AppendEntriesReply};
use crate::storage::codec::{Reader, Writer, decode_entry, encode_entry};
use crate::types::{LogIndex, NodeId, Term};

/// Why bytes could not be turned back into a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireError {
    /// The bytes end before the message does.
    Truncated,
    /// A tag or flag byte holds a value no message uses.
    UnknownTag(u8),
    /// Bytes are left over after the message.
    TrailingBytes,
    /// A log entry inside the message does not decode.
    BadEntry,
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => f.write_str("message ends early"),
            Self::UnknownTag(tag) => write!(f, "unknown tag {tag}"),
            Self::TrailingBytes => f.write_str("message has extra bytes at the end"),
            Self::BadEntry => f.write_str("message holds a bad log entry"),
        }
    }
}

impl std::error::Error for WireError {}

pub type Result<T> = std::result::Result<T, WireError>;

/// A [`Reader`] that reports why it stopped.
pub(crate) struct Cursor<'a>(Reader<'a>);

impl<'a> Cursor<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Cursor(Reader::new(bytes))
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        self.0.u8().ok_or(WireError::Truncated)
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        self.0.u64().ok_or(WireError::Truncated)
    }

    pub(crate) fn bytes(&mut self) -> Result<Vec<u8>> {
        self.0.bytes().ok_or(WireError::Truncated)
    }

    pub(crate) fn flag(&mut self) -> Result<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(WireError::UnknownTag(other)),
        }
    }

    pub(crate) fn term(&mut self) -> Result<Term> {
        Ok(Term::new(self.u64()?))
    }

    pub(crate) fn index(&mut self) -> Result<LogIndex> {
        Ok(LogIndex::new(self.u64()?))
    }

    pub(crate) fn node(&mut self) -> Result<NodeId> {
        Ok(NodeId::new(self.u64()?))
    }

    /// Fails if any byte is left.
    pub(crate) fn finish(self) -> Result<()> {
        if self.0.done() {
            Ok(())
        } else {
            Err(WireError::TrailingBytes)
        }
    }
}

fn put_flag(w: &mut Writer, flag: bool) {
    w.u8(u8::from(flag));
}

/// Writes a RequestVote.
pub(crate) fn put_request_vote(w: &mut Writer, vote: &RequestVote) {
    w.u64(vote.term.get())
        .u64(vote.candidate.get())
        .u64(vote.last_log_index.get())
        .u64(vote.last_log_term.get());
}

/// Reads a RequestVote.
pub(crate) fn read_request_vote(c: &mut Cursor) -> Result<RequestVote> {
    Ok(RequestVote {
        term: c.term()?,
        candidate: c.node()?,
        last_log_index: c.index()?,
        last_log_term: c.term()?,
    })
}

/// Writes a RequestVote reply.
pub(crate) fn put_request_vote_reply(w: &mut Writer, reply: &RequestVoteReply) {
    w.u64(reply.term.get());
    put_flag(w, reply.granted);
}

/// Reads a RequestVote reply.
pub(crate) fn read_request_vote_reply(c: &mut Cursor) -> Result<RequestVoteReply> {
    Ok(RequestVoteReply {
        term: c.term()?,
        granted: c.flag()?,
    })
}

fn put_entries(w: &mut Writer, entries: &[Entry]) {
    w.u64(entries.len() as u64);
    for entry in entries {
        w.bytes(&encode_entry(entry));
    }
}

fn read_entries(c: &mut Cursor) -> Result<Vec<Entry>> {
    let count = c.u64()?;
    let mut entries = Vec::new();
    for _ in 0..count {
        let bytes = c.bytes()?;
        entries.push(decode_entry(&bytes).ok_or(WireError::BadEntry)?);
    }
    Ok(entries)
}

/// Writes an AppendEntries, entries included.
pub(crate) fn put_append_entries(w: &mut Writer, append: &AppendEntries) {
    w.u64(append.term.get())
        .u64(append.leader_id.get())
        .u64(append.prev_log_index.get())
        .u64(append.prev_log_term.get())
        .u64(append.leader_commit.get())
        .u64(append.round);
    put_entries(w, &append.entries);
}

/// Reads an AppendEntries.
pub(crate) fn read_append_entries(c: &mut Cursor) -> Result<AppendEntries> {
    Ok(AppendEntries {
        term: c.term()?,
        leader_id: c.node()?,
        prev_log_index: c.index()?,
        prev_log_term: c.term()?,
        leader_commit: c.index()?,
        round: c.u64()?,
        entries: read_entries(c)?,
    })
}

/// Writes an AppendEntries reply.
pub(crate) fn put_append_entries_reply(w: &mut Writer, reply: &AppendEntriesReply) {
    w.u64(reply.term.get());
    put_flag(w, reply.success);
    w.u64(reply.match_index.get())
        .u64(reply.conflict_index.get())
        .u64(reply.round);
}

/// Reads an AppendEntries reply.
pub(crate) fn read_append_entries_reply(c: &mut Cursor) -> Result<AppendEntriesReply> {
    Ok(AppendEntriesReply {
        term: c.term()?,
        success: c.flag()?,
        match_index: c.index()?,
        conflict_index: c.index()?,
        round: c.u64()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::{ClientId, ClientOp, Command, RequestId};

    fn vote() -> RequestVote {
        RequestVote {
            term: Term::new(7),
            candidate: NodeId::new(3),
            last_log_index: LogIndex::new(12),
            last_log_term: Term::new(6),
        }
    }

    #[test]
    fn a_request_vote_round_trips() {
        let mut w = Writer::default();
        put_request_vote(&mut w, &vote());
        assert_eq!(w.0.len(), 32);
        let mut c = Cursor::new(&w.0);
        assert_eq!(read_request_vote(&mut c), Ok(vote()));
        assert_eq!(c.finish(), Ok(()));
    }

    #[test]
    fn both_vote_replies_round_trip() {
        for granted in [true, false] {
            let reply = RequestVoteReply {
                term: Term::new(9),
                granted,
            };
            let mut w = Writer::default();
            put_request_vote_reply(&mut w, &reply);
            let mut c = Cursor::new(&w.0);
            assert_eq!(read_request_vote_reply(&mut c), Ok(reply));
            assert_eq!(c.finish(), Ok(()));
        }
    }

    #[test]
    fn short_bytes_and_bad_flags_are_errors() {
        let mut w = Writer::default();
        put_request_vote(&mut w, &vote());
        for cut in 0..w.0.len() {
            let mut c = Cursor::new(&w.0[..cut]);
            assert_eq!(read_request_vote(&mut c), Err(WireError::Truncated));
        }
        let mut reply = Writer::default();
        reply.u64(1).u8(2);
        let mut c = Cursor::new(&reply.0);
        assert_eq!(
            read_request_vote_reply(&mut c),
            Err(WireError::UnknownTag(2))
        );
        let mut c = Cursor::new(&[1, 2]);
        c.u8().unwrap();
        assert_eq!(c.finish(), Err(WireError::TrailingBytes));
    }

    fn client_put(client: u64, seq: u64, key: &str, value: &str) -> Command {
        Command::Client {
            id: RequestId {
                client: ClientId::new(client),
                seq,
            },
            op: ClientOp::Put {
                key: key.into(),
                value: value.into(),
            },
        }
    }

    fn append(entries: Vec<Entry>) -> AppendEntries {
        AppendEntries {
            term: Term::new(4),
            leader_id: NodeId::new(2),
            prev_log_index: LogIndex::new(10),
            prev_log_term: Term::new(3),
            entries,
            leader_commit: LogIndex::new(9),
            round: 41,
        }
    }

    fn round_trip_append(message: AppendEntries) {
        let mut w = Writer::default();
        put_append_entries(&mut w, &message);
        let mut c = Cursor::new(&w.0);
        assert_eq!(read_append_entries(&mut c), Ok(message));
        assert_eq!(c.finish(), Ok(()));
    }

    #[test]
    fn a_heartbeat_round_trips() {
        round_trip_append(append(Vec::new()));
    }

    #[test]
    fn entries_of_every_command_round_trip() {
        let entries = vec![
            Entry::new(LogIndex::new(11), Term::new(3), Command::Noop),
            Entry::new(
                LogIndex::new(12),
                Term::new(4),
                Command::Put {
                    key: b"k".to_vec(),
                    value: vec![0, 255, 10],
                },
            ),
            Entry::new(
                LogIndex::new(13),
                Term::new(4),
                Command::Delete { key: b"k".to_vec() },
            ),
            Entry::new(LogIndex::new(14), Term::new(4), client_put(5, 6, "a", "b")),
        ];
        round_trip_append(append(entries));
    }

    #[test]
    fn membership_entries_round_trip() {
        let members = |ids: &[u64]| Command::Membership {
            members: ids.iter().map(|&n| NodeId::new(n)).collect(),
        };
        let entries = vec![
            Entry::new(LogIndex::new(11), Term::new(4), members(&[1, 2, 3, 4])),
            Entry::new(LogIndex::new(12), Term::new(4), members(&[2, 3, 4])),
            Entry::new(LogIndex::new(13), Term::new(4), members(&[])),
        ];
        round_trip_append(append(entries));
    }

    #[test]
    fn a_large_batch_round_trips() {
        let entries = (11..11 + 64)
            .map(|i| {
                Entry::new(
                    LogIndex::new(i),
                    Term::new(4),
                    client_put(1, i, "key", "value"),
                )
            })
            .collect();
        round_trip_append(append(entries));
    }

    #[test]
    fn an_append_cut_anywhere_is_an_error_and_a_bad_entry_is_named() {
        let message = append(vec![Entry::new(
            LogIndex::new(11),
            Term::new(4),
            client_put(1, 1, "a", "b"),
        )]);
        let mut w = Writer::default();
        put_append_entries(&mut w, &message);
        for cut in 0..w.0.len() {
            let mut c = Cursor::new(&w.0[..cut]);
            assert_eq!(read_append_entries(&mut c), Err(WireError::Truncated));
        }
        // The entry's command tag is its 17th byte, after the entry length.
        let tag_at = 6 * 8 + 8 + 8 + 16;
        w.0[tag_at] = 99;
        let mut c = Cursor::new(&w.0);
        assert_eq!(read_append_entries(&mut c), Err(WireError::BadEntry));
    }

    #[test]
    fn append_replies_round_trip() {
        for success in [true, false] {
            let reply = AppendEntriesReply {
                term: Term::new(8),
                success,
                match_index: LogIndex::new(20),
                conflict_index: LogIndex::new(3),
                round: 77,
            };
            let mut w = Writer::default();
            put_append_entries_reply(&mut w, &reply);
            let mut c = Cursor::new(&w.0);
            assert_eq!(read_append_entries_reply(&mut c), Ok(reply));
            assert_eq!(c.finish(), Ok(()));
        }
    }
}
