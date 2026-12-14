//! Length-prefixed frames on a byte stream.
//!
//! A frame is a 4-byte little-endian length followed by that many bytes.
//! TCP gives a stream with no message boundaries, so every message the
//! transport sends is wrapped in one of these.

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
}
