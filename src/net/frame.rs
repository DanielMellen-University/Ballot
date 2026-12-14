//! Length-prefixed frames on a byte stream.
//!
//! A frame is a 4-byte little-endian length followed by that many bytes.
//! TCP gives a stream with no message boundaries, so every message the
//! transport sends is wrapped in one of these.

use std::fmt;
use std::io::{self, Read, Write};

/// Largest payload a frame may carry. A snapshot is sent in one frame, so
/// the limit is generous, but it stops a garbage length from asking for
/// gigabytes of memory.
pub const MAX_FRAME: usize = 64 * 1024 * 1024;

/// Writes `payload` as one frame.
///
/// The header and payload go out in a single write so a frame is not split
/// into a tiny packet and a big one.
pub fn write_frame<W: Write>(out: &mut W, payload: &[u8]) -> io::Result<()> {
    if payload.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame is over the size limit",
        ));
    }
    let mut buf = Vec::with_capacity(4 + payload.len());
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(payload);
    out.write_all(&buf)
}

/// Reads one frame. Returns `None` when the stream ends cleanly between
/// frames, and an `UnexpectedEof` error when it ends inside one.
pub fn read_frame<R: Read>(input: &mut R) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0u8; 4];
    let mut got = 0;
    while got < header.len() {
        match input.read(&mut header[got..]) {
            Ok(0) if got == 0 => return Ok(None),
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    let len = u32::from_le_bytes(header) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame is over the size limit",
        ));
    }
    let mut payload = vec![0u8; len];
    input.read_exact(&mut payload)?;
    Ok(Some(payload))
}

/// A frame header named a payload over [`MAX_FRAME`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameTooLarge {
    pub len: usize,
}

impl fmt::Display for FrameTooLarge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "frame of {} bytes is over the size limit", self.len)
    }
}

impl std::error::Error for FrameTooLarge {}

/// Collects bytes as they arrive and hands back whole frames.
///
/// A socket read can return half a frame, or three frames and the start of
/// a fourth. The decoder keeps what it has until a frame is complete, so a
/// reader that wakes up on a timeout loses nothing.
#[derive(Debug, Default)]
pub struct FrameDecoder {
    buf: Vec<u8>,
    start: usize,
}

impl FrameDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds bytes read from the stream.
    pub fn push(&mut self, bytes: &[u8]) {
        if self.start > 0 && self.start == self.buf.len() {
            self.buf.clear();
            self.start = 0;
        }
        self.buf.extend_from_slice(bytes);
    }

    /// Takes the next whole frame, or `None` when more bytes are needed.
    pub fn next_frame(&mut self) -> Result<Option<Vec<u8>>, FrameTooLarge> {
        let rest = &self.buf[self.start..];
        let Some(header) = rest.first_chunk::<4>() else {
            return Ok(None);
        };
        let len = u32::from_le_bytes(*header) as usize;
        if len > MAX_FRAME {
            return Err(FrameTooLarge { len });
        }
        let Some(payload) = rest.get(4..4 + len) else {
            return Ok(None);
        };
        let payload = payload.to_vec();
        self.start += 4 + len;
        Ok(Some(payload))
    }

    /// Bytes held that are not part of a returned frame yet.
    pub fn buffered(&self) -> usize {
        self.buf.len() - self.start
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_round_trip_in_order() {
        let mut wire = Vec::new();
        write_frame(&mut wire, b"one").unwrap();
        write_frame(&mut wire, b"").unwrap();
        write_frame(&mut wire, b"three").unwrap();
        let mut input = &wire[..];
        assert_eq!(read_frame(&mut input).unwrap().unwrap(), b"one");
        assert_eq!(read_frame(&mut input).unwrap().unwrap(), b"");
        assert_eq!(read_frame(&mut input).unwrap().unwrap(), b"three");
        assert_eq!(read_frame(&mut input).unwrap(), None);
    }

    #[test]
    fn a_stream_cut_inside_a_frame_is_an_error() {
        let mut wire = Vec::new();
        write_frame(&mut wire, b"payload").unwrap();
        for cut in 1..wire.len() {
            let err = read_frame(&mut &wire[..cut]).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "cut at {cut}");
        }
    }

    #[test]
    fn an_oversized_length_is_refused_before_allocating() {
        let wire = u32::MAX.to_le_bytes();
        let err = read_frame(&mut &wire[..]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn the_header_is_little_endian_length() {
        let mut wire = Vec::new();
        write_frame(&mut wire, &[9; 258]).unwrap();
        assert_eq!(&wire[..4], &[2, 1, 0, 0]);
        assert_eq!(wire.len(), 262);
    }

    fn wire(frames: &[&[u8]]) -> Vec<u8> {
        let mut wire = Vec::new();
        for frame in frames {
            write_frame(&mut wire, frame).unwrap();
        }
        wire
    }

    #[test]
    fn the_decoder_returns_frames_fed_one_byte_at_a_time() {
        let wire = wire(&[b"alpha", b"", b"gamma"]);
        let mut decoder = FrameDecoder::new();
        let mut got = Vec::new();
        for byte in &wire {
            decoder.push(std::slice::from_ref(byte));
            while let Some(frame) = decoder.next_frame().unwrap() {
                got.push(frame);
            }
        }
        assert_eq!(got, [b"alpha".to_vec(), b"".to_vec(), b"gamma".to_vec()]);
        assert_eq!(decoder.buffered(), 0);
    }

    #[test]
    fn the_decoder_splits_frames_that_arrive_together() {
        let mut decoder = FrameDecoder::new();
        decoder.push(&wire(&[b"a", b"bb", b"ccc"]));
        assert_eq!(decoder.next_frame().unwrap().unwrap(), b"a");
        assert_eq!(decoder.next_frame().unwrap().unwrap(), b"bb");
        assert_eq!(decoder.next_frame().unwrap().unwrap(), b"ccc");
        assert_eq!(decoder.next_frame().unwrap(), None);
    }

    #[test]
    fn the_decoder_waits_for_the_rest_of_a_frame() {
        let wire = wire(&[b"hello"]);
        let mut decoder = FrameDecoder::new();
        decoder.push(&wire[..6]);
        assert_eq!(decoder.next_frame().unwrap(), None);
        assert_eq!(decoder.buffered(), 6);
        decoder.push(&wire[6..]);
        assert_eq!(decoder.next_frame().unwrap().unwrap(), b"hello");
    }

    #[test]
    fn the_decoder_refuses_an_oversized_length() {
        let mut decoder = FrameDecoder::new();
        decoder.push(&u32::MAX.to_le_bytes());
        assert_eq!(
            decoder.next_frame(),
            Err(FrameTooLarge {
                len: u32::MAX as usize
            })
        );
    }
}
