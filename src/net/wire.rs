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
use crate::storage::codec::{Reader, Writer};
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
