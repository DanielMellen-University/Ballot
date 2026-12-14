//! Binary encoding for the messages nodes send each other.
//!
//! Every number is a little-endian u64, a flag is one byte and a byte
//! string carries its u64 length in front. The same layout as the disk
//! codec, so a log entry looks the same on the wire and in a file. Each
//! function here writes or reads one message type; [`Frame`] adds the tag
//! that says which one a frame holds.

use std::fmt;

use crate::election::{RequestVote, RequestVoteReply};
use crate::kv::KvRequest;
use crate::log::{ClientId, Entry, RequestId};
use crate::raft::{
    AppendEntries, AppendEntriesReply, InstallSnapshot, InstallSnapshotReply, RaftMessage,
};
use crate::sim_network::Message;
use crate::storage::codec::{Reader, Writer, decode_entry, encode_entry, read_op, write_op};
use crate::storage::{Snapshot, SnapshotMeta};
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

fn put_snapshot(w: &mut Writer, snapshot: &Snapshot) {
    w.u64(snapshot.meta.last_index.get())
        .u64(snapshot.meta.last_term.get())
        .bytes(&snapshot.data)
        .u64(snapshot.members.len() as u64);
    for member in &snapshot.members {
        w.u64(member.get());
    }
}

fn read_snapshot(c: &mut Cursor) -> Result<Snapshot> {
    let meta = SnapshotMeta {
        last_index: c.index()?,
        last_term: c.term()?,
    };
    let data = c.bytes()?;
    let count = c.u64()?;
    let mut members = Vec::new();
    for _ in 0..count {
        members.push(c.node()?);
    }
    Ok(Snapshot {
        meta,
        data,
        members,
    })
}

/// Writes an InstallSnapshot with the whole snapshot in it.
pub(crate) fn put_install_snapshot(w: &mut Writer, install: &InstallSnapshot) {
    w.u64(install.term.get())
        .u64(install.leader_id.get())
        .u64(install.round);
    put_snapshot(w, &install.snapshot);
}

/// Reads an InstallSnapshot.
pub(crate) fn read_install_snapshot(c: &mut Cursor) -> Result<InstallSnapshot> {
    Ok(InstallSnapshot {
        term: c.term()?,
        leader_id: c.node()?,
        round: c.u64()?,
        snapshot: read_snapshot(c)?,
    })
}

/// Writes an InstallSnapshot reply.
pub(crate) fn put_install_snapshot_reply(w: &mut Writer, reply: &InstallSnapshotReply) {
    w.u64(reply.term.get())
        .u64(reply.match_index.get())
        .u64(reply.round);
}

/// Reads an InstallSnapshot reply.
pub(crate) fn read_install_snapshot_reply(c: &mut Cursor) -> Result<InstallSnapshotReply> {
    Ok(InstallSnapshotReply {
        term: c.term()?,
        match_index: c.index()?,
        round: c.u64()?,
    })
}

const TAG_REQUEST_VOTE: u8 = 1;
const TAG_REQUEST_VOTE_REPLY: u8 = 2;
const TAG_APPEND_ENTRIES: u8 = 3;
const TAG_APPEND_ENTRIES_REPLY: u8 = 4;
const TAG_INSTALL_SNAPSHOT: u8 = 5;
const TAG_INSTALL_SNAPSHOT_REPLY: u8 = 6;

const TAG_REQUEST: u8 = 10;
const TAG_LOCAL_READ: u8 = 11;
const TAG_REPLY: u8 = 12;

/// How a node answers a client's request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientReply {
    /// The request committed. Carries the value a get read, or the value a
    /// put replaced or a delete removed. `None` means the key was missing.
    Done(Option<Vec<u8>>),
    /// This node does not lead. Carries the leader it knows, if any.
    NotLeader { leader: Option<NodeId> },
    /// The request was lost to a leader change or took too long. Send it
    /// again with the same id; the store applies it once.
    Retry,
}

/// What one frame on a connection holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// A Raft message from one node to another.
    Raft(Message<RaftMessage>),
    /// A client request. The node answers with a [`Frame::Reply`] on the
    /// same connection.
    Request(KvRequest),
    /// A read of one key from the node's own applied state, with no check
    /// that the node still leads. Answered with a [`Frame::Reply`].
    LocalRead(Vec<u8>),
    /// A node's answer to a request or local read.
    Reply(ClientReply),
}

/// Turns a frame into the bytes that go inside a length-prefixed frame.
pub fn encode(frame: &Frame) -> Vec<u8> {
    let mut w = Writer::default();
    match frame {
        Frame::Raft(message) => {
            let tag = match &message.payload {
                RaftMessage::RequestVote(_) => TAG_REQUEST_VOTE,
                RaftMessage::RequestVoteReply(_) => TAG_REQUEST_VOTE_REPLY,
                RaftMessage::AppendEntries(_) => TAG_APPEND_ENTRIES,
                RaftMessage::AppendEntriesReply(_) => TAG_APPEND_ENTRIES_REPLY,
                RaftMessage::InstallSnapshot(_) => TAG_INSTALL_SNAPSHOT,
                RaftMessage::InstallSnapshotReply(_) => TAG_INSTALL_SNAPSHOT_REPLY,
            };
            w.u8(tag).u64(message.from.get()).u64(message.to.get());
            match &message.payload {
                RaftMessage::RequestVote(m) => put_request_vote(&mut w, m),
                RaftMessage::RequestVoteReply(m) => put_request_vote_reply(&mut w, m),
                RaftMessage::AppendEntries(m) => put_append_entries(&mut w, m),
                RaftMessage::AppendEntriesReply(m) => put_append_entries_reply(&mut w, m),
                RaftMessage::InstallSnapshot(m) => put_install_snapshot(&mut w, m),
                RaftMessage::InstallSnapshotReply(m) => put_install_snapshot_reply(&mut w, m),
            }
        }
        Frame::Request(request) => {
            w.u8(TAG_REQUEST)
                .u64(request.id.client.get())
                .u64(request.id.seq);
            write_op(&mut w, &request.op);
        }
        Frame::LocalRead(key) => {
            w.u8(TAG_LOCAL_READ).bytes(key);
        }
        Frame::Reply(reply) => {
            w.u8(TAG_REPLY);
            match reply {
                ClientReply::Done(None) => w.u8(0),
                ClientReply::Done(Some(value)) => w.u8(1).bytes(value),
                ClientReply::NotLeader { leader: None } => w.u8(2),
                ClientReply::NotLeader { leader: Some(id) } => w.u8(3).u64(id.get()),
                ClientReply::Retry => w.u8(4),
            };
        }
    }
    w.0
}

/// Reads a frame back. The bytes must hold exactly one.
pub fn decode(bytes: &[u8]) -> Result<Frame> {
    let mut c = Cursor::new(bytes);
    let tag = c.u8()?;
    let frame = match tag {
        TAG_REQUEST_VOTE..=TAG_INSTALL_SNAPSHOT_REPLY => {
            let from = c.node()?;
            let to = c.node()?;
            let payload = match tag {
                TAG_REQUEST_VOTE => RaftMessage::RequestVote(read_request_vote(&mut c)?),
                TAG_REQUEST_VOTE_REPLY => {
                    RaftMessage::RequestVoteReply(read_request_vote_reply(&mut c)?)
                }
                TAG_APPEND_ENTRIES => RaftMessage::AppendEntries(read_append_entries(&mut c)?),
                TAG_APPEND_ENTRIES_REPLY => {
                    RaftMessage::AppendEntriesReply(read_append_entries_reply(&mut c)?)
                }
                TAG_INSTALL_SNAPSHOT => {
                    RaftMessage::InstallSnapshot(read_install_snapshot(&mut c)?)
                }
                _ => RaftMessage::InstallSnapshotReply(read_install_snapshot_reply(&mut c)?),
            };
            Frame::Raft(Message { from, to, payload })
        }
        TAG_REQUEST => {
            let id = RequestId {
                client: ClientId::new(c.u64()?),
                seq: c.u64()?,
            };
            let op = read_op(&mut c.0).ok_or(WireError::Truncated)?;
            Frame::Request(KvRequest { id, op })
        }
        TAG_LOCAL_READ => Frame::LocalRead(c.bytes()?),
        TAG_REPLY => Frame::Reply(match c.u8()? {
            0 => ClientReply::Done(None),
            1 => ClientReply::Done(Some(c.bytes()?)),
            2 => ClientReply::NotLeader { leader: None },
            3 => ClientReply::NotLeader {
                leader: Some(c.node()?),
            },
            4 => ClientReply::Retry,
            other => return Err(WireError::UnknownTag(other)),
        }),
        other => return Err(WireError::UnknownTag(other)),
    };
    c.finish()?;
    Ok(frame)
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

    fn install(data: Vec<u8>, members: &[u64]) -> InstallSnapshot {
        InstallSnapshot {
            term: Term::new(6),
            leader_id: NodeId::new(1),
            round: 5,
            snapshot: Snapshot {
                meta: SnapshotMeta {
                    last_index: LogIndex::new(100),
                    last_term: Term::new(5),
                },
                data,
                members: members.iter().map(|&n| NodeId::new(n)).collect(),
            },
        }
    }

    fn round_trip_install(message: InstallSnapshot) {
        let mut w = Writer::default();
        put_install_snapshot(&mut w, &message);
        let mut c = Cursor::new(&w.0);
        assert_eq!(read_install_snapshot(&mut c), Ok(message));
        assert_eq!(c.finish(), Ok(()));
    }

    #[test]
    fn snapshots_with_and_without_members_round_trip() {
        round_trip_install(install(b"state".to_vec(), &[1, 2, 3]));
        round_trip_install(install(Vec::new(), &[]));
    }

    #[test]
    fn a_snapshot_of_a_real_store_round_trips_and_restores() {
        use crate::kv::KvStore;
        let mut store = KvStore::new();
        for i in 1..=5u64 {
            let command = client_put(1, i, &format!("k{i}"), &format!("v{i}"));
            store.apply(&Entry::new(LogIndex::new(i), Term::new(2), command));
        }
        let mut message = install(Vec::new(), &[1, 2, 3]);
        message.snapshot = store.snapshot(Term::new(2));
        let mut w = Writer::default();
        put_install_snapshot(&mut w, &message);
        let mut c = Cursor::new(&w.0);
        let got = read_install_snapshot(&mut c).unwrap();
        assert_eq!(KvStore::restore(&got.snapshot), Ok(store));
    }

    #[test]
    fn a_one_megabyte_snapshot_round_trips() {
        let data = (0..1 << 20).map(|i| (i % 251) as u8).collect();
        round_trip_install(install(data, &[1, 2, 3]));
    }

    #[test]
    fn a_snapshot_cut_anywhere_is_truncated() {
        let mut w = Writer::default();
        put_install_snapshot(&mut w, &install(b"state".to_vec(), &[1, 2]));
        for cut in 0..w.0.len() {
            let mut c = Cursor::new(&w.0[..cut]);
            assert_eq!(read_install_snapshot(&mut c), Err(WireError::Truncated));
        }
    }

    #[test]
    fn snapshot_replies_round_trip() {
        let reply = InstallSnapshotReply {
            term: Term::new(6),
            match_index: LogIndex::new(100),
            round: 12,
        };
        let mut w = Writer::default();
        put_install_snapshot_reply(&mut w, &reply);
        let mut c = Cursor::new(&w.0);
        assert_eq!(read_install_snapshot_reply(&mut c), Ok(reply));
        assert_eq!(c.finish(), Ok(()));
    }

    fn message(payload: RaftMessage) -> Frame {
        Frame::Raft(Message {
            from: NodeId::new(1),
            to: NodeId::new(3),
            payload,
        })
    }

    fn one_of_each() -> Vec<Frame> {
        vec![
            message(RaftMessage::RequestVote(vote())),
            message(RaftMessage::RequestVoteReply(RequestVoteReply {
                term: Term::new(2),
                granted: true,
            })),
            message(RaftMessage::AppendEntries(append(vec![Entry::new(
                LogIndex::new(11),
                Term::new(4),
                client_put(2, 9, "x", "y"),
            )]))),
            message(RaftMessage::AppendEntriesReply(AppendEntriesReply {
                term: Term::new(4),
                success: false,
                match_index: LogIndex::ZERO,
                conflict_index: LogIndex::new(5),
                round: 3,
            })),
            message(RaftMessage::InstallSnapshot(install(
                b"s".to_vec(),
                &[1, 2, 3],
            ))),
            message(RaftMessage::InstallSnapshotReply(InstallSnapshotReply {
                term: Term::new(6),
                match_index: LogIndex::new(100),
                round: 4,
            })),
        ]
    }

    #[test]
    fn every_message_kind_round_trips_with_its_sender_and_recipient() {
        for frame in one_of_each() {
            assert_eq!(decode(&encode(&frame)), Ok(frame));
        }
    }

    #[test]
    fn a_frame_cut_anywhere_never_decodes() {
        for frame in one_of_each() {
            let bytes = encode(&frame);
            for cut in 0..bytes.len() {
                assert!(decode(&bytes[..cut]).is_err(), "cut at {cut}");
            }
        }
    }

    #[test]
    fn extra_bytes_and_unknown_tags_are_refused() {
        let mut bytes = encode(&one_of_each()[0]);
        bytes.push(0);
        assert_eq!(decode(&bytes), Err(WireError::TrailingBytes));
        for tag in [0u8, 7, 200] {
            let mut bytes = encode(&one_of_each()[0]);
            bytes[0] = tag;
            assert_eq!(decode(&bytes), Err(WireError::UnknownTag(tag)));
        }
    }

    fn client_frames() -> Vec<Frame> {
        let id = RequestId {
            client: ClientId::new(9),
            seq: 2,
        };
        let ops = [
            ClientOp::Get { key: b"a".to_vec() },
            ClientOp::Put {
                key: b"a".to_vec(),
                value: b"".to_vec(),
            },
            ClientOp::Delete { key: b"a".to_vec() },
        ];
        let mut frames: Vec<Frame> = ops
            .into_iter()
            .map(|op| Frame::Request(KvRequest { id, op }))
            .collect();
        frames.push(Frame::LocalRead(b"key".to_vec()));
        frames.extend(
            [
                ClientReply::Done(None),
                ClientReply::Done(Some(b"v".to_vec())),
                ClientReply::NotLeader { leader: None },
                ClientReply::NotLeader {
                    leader: Some(NodeId::new(2)),
                },
                ClientReply::Retry,
            ]
            .map(Frame::Reply),
        );
        frames
    }

    #[test]
    fn client_frames_round_trip() {
        for frame in client_frames() {
            assert_eq!(decode(&encode(&frame)), Ok(frame));
        }
    }

    #[test]
    fn client_frames_cut_anywhere_never_decode() {
        for frame in client_frames() {
            let bytes = encode(&frame);
            for cut in 0..bytes.len() {
                assert!(decode(&bytes[..cut]).is_err(), "cut at {cut} of {frame:?}");
            }
            let mut long = bytes;
            long.push(0);
            assert!(decode(&long).is_err());
        }
    }

    #[test]
    fn garbage_never_panics() {
        let mut seed = 12345u64;
        for len in 0..200usize {
            let bytes: Vec<u8> = (0..len)
                .map(|_| {
                    seed = seed
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    (seed >> 56) as u8
                })
                .collect();
            let _ = decode(&bytes);
        }
    }
}
