//! Byte encoding for everything [`super::DiskStorage`] writes.
//!
//! Every file is a list of records. A record is a 4-byte length, a 4-byte
//! CRC-32 of the payload and the payload itself, all little-endian. The
//! checksum lets a reader tell a record cut short by a crash, or damaged on
//! disk, from a good one.

use crate::log::{ClientId, ClientOp, Command, Entry, RequestId};
use crate::types::{LogIndex, NodeId, Term};

/// Bytes in a record header: length then checksum.
pub(crate) const HEADER: usize = 8;

const fn crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut n = 0;
    while n < 256 {
        let mut c = n as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                0xedb8_8320 ^ (c >> 1)
            } else {
                c >> 1
            };
            k += 1;
        }
        table[n] = c;
        n += 1;
    }
    table
}

const CRC_TABLE: [u32; 256] = crc_table();

/// CRC-32 (IEEE), the same checksum zip and Ethernet use.
pub(crate) fn crc32(bytes: &[u8]) -> u32 {
    let mut c = !0u32;
    for &b in bytes {
        c = CRC_TABLE[((c ^ b as u32) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

/// Frames `payload` as one record.
pub(crate) fn record(payload: &[u8]) -> Vec<u8> {
    let len = u32::try_from(payload.len()).expect("record over 4 GiB");
    let mut out = Vec::with_capacity(HEADER + payload.len());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&crc32(payload).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

/// What the reader found at one spot in a file.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Read<'a> {
    /// A whole record with a good checksum, and where the next one starts.
    Record { payload: &'a [u8], end: usize },
    /// Nothing left.
    End,
    /// The last record is cut short or fails its checksum. A crash in the
    /// middle of a write leaves exactly this, so the tail can be dropped.
    TornTail,
    /// A record before the last one fails its checksum. A crash can't do
    /// that, so the file is damaged.
    Corrupt,
}

/// Reads the record starting at `at`.
pub(crate) fn read_record(bytes: &[u8], at: usize) -> Read<'_> {
    let rest = &bytes[at..];
    if rest.is_empty() {
        return Read::End;
    }
    if rest.len() < HEADER {
        return Read::TornTail;
    }
    let len = u32::from_le_bytes(rest[0..4].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(rest[4..8].try_into().unwrap());
    let Some(payload) = rest.get(HEADER..HEADER + len) else {
        return Read::TornTail;
    };
    let end = at + HEADER + len;
    if crc32(payload) == crc {
        Read::Record { payload, end }
    } else if end == bytes.len() {
        Read::TornTail
    } else {
        Read::Corrupt
    }
}

/// Builds a payload field by field.
#[derive(Default)]
pub(crate) struct Writer(pub(crate) Vec<u8>);

impl Writer {
    pub(crate) fn u8(&mut self, n: u8) -> &mut Self {
        self.0.push(n);
        self
    }

    pub(crate) fn u64(&mut self, n: u64) -> &mut Self {
        self.0.extend_from_slice(&n.to_le_bytes());
        self
    }

    pub(crate) fn bytes(&mut self, b: &[u8]) -> &mut Self {
        self.u64(b.len() as u64);
        self.0.extend_from_slice(b);
        self
    }
}

/// Takes a payload apart field by field. Every call returns `None` once
/// the payload runs out.
pub(crate) struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Reader(bytes)
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.0.len() < n {
            return None;
        }
        let (head, tail) = self.0.split_at(n);
        self.0 = tail;
        Some(head)
    }

    pub(crate) fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }

    pub(crate) fn u64(&mut self) -> Option<u64> {
        self.take(8)
            .map(|b| u64::from_le_bytes(b.try_into().unwrap()))
    }

    pub(crate) fn bytes(&mut self) -> Option<Vec<u8>> {
        let len = usize::try_from(self.u64()?).ok()?;
        self.take(len).map(<[u8]>::to_vec)
    }

    /// True when every byte was read.
    pub(crate) fn done(&self) -> bool {
        self.0.is_empty()
    }
}

pub(crate) fn write_op(w: &mut Writer, op: &ClientOp) {
    match op {
        ClientOp::Get { key } => w.u8(0).bytes(key),
        ClientOp::Put { key, value } => w.u8(1).bytes(key).bytes(value),
        ClientOp::Delete { key } => w.u8(2).bytes(key),
    };
}

pub(crate) fn read_op(r: &mut Reader) -> Option<ClientOp> {
    Some(match r.u8()? {
        0 => ClientOp::Get { key: r.bytes()? },
        1 => ClientOp::Put {
            key: r.bytes()?,
            value: r.bytes()?,
        },
        2 => ClientOp::Delete { key: r.bytes()? },
        _ => return None,
    })
}

/// Encodes one log entry.
pub(crate) fn encode_entry(entry: &Entry) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(entry.index.get()).u64(entry.term.get());
    match &entry.command {
        Command::Noop => {
            w.u8(0);
        }
        Command::Put { key, value } => {
            w.u8(1).bytes(key).bytes(value);
        }
        Command::Delete { key } => {
            w.u8(2).bytes(key);
        }
        Command::Client { id, op } => {
            w.u8(3).u64(id.client.get()).u64(id.seq);
            write_op(&mut w, op);
        }
        Command::Membership { members } => {
            w.u8(4).u64(members.len() as u64);
            for member in members {
                w.u64(member.get());
            }
        }
    }
    w.0
}

/// Decodes one log entry, or `None` if the bytes don't hold exactly one.
pub(crate) fn decode_entry(bytes: &[u8]) -> Option<Entry> {
    let mut r = Reader::new(bytes);
    let index = LogIndex::new(r.u64()?);
    let term = Term::new(r.u64()?);
    let command = match r.u8()? {
        0 => Command::Noop,
        1 => Command::Put {
            key: r.bytes()?,
            value: r.bytes()?,
        },
        2 => Command::Delete { key: r.bytes()? },
        3 => {
            let id = RequestId {
                client: ClientId::new(r.u64()?),
                seq: r.u64()?,
            };
            Command::Client {
                id,
                op: read_op(&mut r)?,
            }
        }
        4 => {
            let count = r.u64()?;
            let mut members = Vec::new();
            for _ in 0..count {
                members.push(NodeId::new(r.u64()?));
            }
            Command::Membership { members }
        }
        _ => return None,
    };
    r.done().then(|| Entry::new(index, term, command))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_matches_the_standard_check_value() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn every_command_round_trips() {
        let id = RequestId {
            client: ClientId::new(7),
            seq: 3,
        };
        let commands = [
            Command::Noop,
            Command::Put {
                key: b"k".to_vec(),
                value: b"".to_vec(),
            },
            Command::Delete { key: b"k".to_vec() },
            Command::Client {
                id,
                op: ClientOp::Get { key: b"a".to_vec() },
            },
            Command::Client {
                id,
                op: ClientOp::Put {
                    key: b"a".to_vec(),
                    value: b"b".to_vec(),
                },
            },
            Command::Client {
                id,
                op: ClientOp::Delete { key: b"a".to_vec() },
            },
            Command::Membership {
                members: vec![NodeId::new(1), NodeId::new(2), NodeId::new(5)],
            },
            Command::Membership { members: vec![] },
        ];
        for (n, command) in commands.into_iter().enumerate() {
            let entry = Entry::new(LogIndex::new(n as u64 + 1), Term::new(9), command);
            assert_eq!(decode_entry(&encode_entry(&entry)), Some(entry));
        }
    }

    #[test]
    fn decoding_rejects_short_long_and_unknown_payloads() {
        let entry = Entry::new(LogIndex::new(1), Term::new(1), Command::Noop);
        let bytes = encode_entry(&entry);
        assert_eq!(decode_entry(&bytes[..bytes.len() - 1]), None);
        let mut long = bytes.clone();
        long.push(0);
        assert_eq!(decode_entry(&long), None);
        let mut unknown = bytes;
        *unknown.last_mut().unwrap() = 9;
        assert_eq!(decode_entry(&unknown), None);
    }

    #[test]
    fn records_read_back_and_damage_is_classified() {
        let mut file = record(b"one");
        file.extend(record(b"two"));
        let Read::Record { payload, end } = read_record(&file, 0) else {
            panic!("first record");
        };
        assert_eq!(payload, b"one");
        assert!(matches!(
            read_record(&file, end),
            Read::Record {
                payload: b"two",
                ..
            }
        ));
        assert_eq!(read_record(&file, file.len()), Read::End);

        // Cut anywhere inside the last record: a torn tail.
        for cut in end + 1..file.len() {
            assert_eq!(
                read_record(&file[..cut], end),
                Read::TornTail,
                "cut at {cut}"
            );
        }
        // A flipped byte in the last record: also a torn tail.
        let mut last = file.clone();
        *last.last_mut().unwrap() ^= 1;
        assert_eq!(read_record(&last, end), Read::TornTail);
        // A flipped byte in an earlier record: real damage.
        let mut first = file.clone();
        first[HEADER] ^= 1;
        assert_eq!(read_record(&first, 0), Read::Corrupt);
    }
}
