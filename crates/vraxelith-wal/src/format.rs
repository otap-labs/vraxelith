//! On-disk format of WAL segment files.
//!
//! ```text
//! Segment file  := SegmentHeader Record*
//! SegmentHeader := magic[8] "VRXWAL\0\x01"
//!                  format_version u32 LE
//!                  base_seq       u64 LE   (sequence number of the first record)
//!                  created_ms     u64 LE   (informational)
//!                  header_crc     u32 LE   (CRC32C of the preceding 28 bytes)
//! Record        := crc   u32 LE  (CRC32C of bytes [4..24) of the header followed by payload)
//!                  len   u32 LE  (payload length)
//!                  seq   u64 LE
//!                  kind  u8
//!                  flags u8      (must be 0 in format v1)
//!                  reserved [u8; 6] (must be 0)
//!                  payload [u8; len]
//! ```
//!
//! The checksum covers the length field, so a torn or zero-filled header is
//! detected rather than interpreted as a valid zero-length record.

use crate::error::WalError;

pub const SEGMENT_MAGIC: [u8; 8] = *b"VRXWAL\0\x01";
/// WAL segment format version written by this build.
///
/// * 1: original format.
/// * 2: same record framing; the directory also maintains the `SYNCED`
///   watermark (see `crate::watermark`). Recovery uses the version to tell a
///   legitimately old WAL (no watermark yet) from one whose watermark file
///   was lost.
pub const FORMAT_VERSION: u32 = 2;
/// Oldest segment format this build reads.
pub const MIN_FORMAT_VERSION: u32 = 1;
pub const SEGMENT_HEADER_LEN: usize = 32;
pub const RECORD_HEADER_LEN: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentHeader {
    pub base_seq: u64,
    pub created_ms: u64,
    /// Format version read from the file; `encode` always writes
    /// [`FORMAT_VERSION`].
    pub format_version: u32,
}

impl SegmentHeader {
    pub fn encode(&self) -> [u8; SEGMENT_HEADER_LEN] {
        let mut b = [0u8; SEGMENT_HEADER_LEN];
        b[0..8].copy_from_slice(&SEGMENT_MAGIC);
        b[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        b[12..20].copy_from_slice(&self.base_seq.to_le_bytes());
        b[20..28].copy_from_slice(&self.created_ms.to_le_bytes());
        let crc = crc32c::crc32c(&b[0..28]);
        b[28..32].copy_from_slice(&crc.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8]) -> Result<Self, String> {
        if b.len() < SEGMENT_HEADER_LEN {
            return Err(format!("segment header truncated ({} bytes)", b.len()));
        }
        if b[0..8] != SEGMENT_MAGIC {
            return Err("bad segment magic".into());
        }
        let crc = u32::from_le_bytes(b[28..32].try_into().expect("4 bytes"));
        if crc32c::crc32c(&b[0..28]) != crc {
            return Err("segment header checksum mismatch".into());
        }
        let version = u32::from_le_bytes(b[8..12].try_into().expect("4 bytes"));
        if !(MIN_FORMAT_VERSION..=FORMAT_VERSION).contains(&version) {
            return Err(format!("unsupported WAL format version {version}"));
        }
        Ok(Self {
            format_version: version,
            base_seq: u64::from_le_bytes(b[12..20].try_into().expect("8 bytes")),
            created_ms: u64::from_le_bytes(b[20..28].try_into().expect("8 bytes")),
        })
    }
}

/// Append one framed record to `buf`.
pub fn encode_record(
    buf: &mut Vec<u8>,
    seq: u64,
    kind: u8,
    payload: &[u8],
) -> Result<(), WalError> {
    let len: u32 = payload
        .len()
        .try_into()
        .map_err(|_| WalError::RecordTooLarge {
            len: payload.len(),
            max: u32::MAX as usize,
        })?;
    let start = buf.len();
    buf.extend_from_slice(&[0u8; 4]); // crc placeholder
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.push(kind);
    buf.push(0); // flags
    buf.extend_from_slice(&[0u8; 6]);
    buf.extend_from_slice(payload);
    let crc = crc32c::crc32c(&buf[start + 4..]);
    buf[start..start + 4].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordHeader {
    pub crc: u32,
    pub len: u32,
    pub seq: u64,
    pub kind: u8,
    pub flags: u8,
}

impl RecordHeader {
    pub fn parse(b: &[u8; RECORD_HEADER_LEN]) -> Result<Self, String> {
        let h = Self {
            crc: u32::from_le_bytes(b[0..4].try_into().expect("4 bytes")),
            len: u32::from_le_bytes(b[4..8].try_into().expect("4 bytes")),
            seq: u64::from_le_bytes(b[8..16].try_into().expect("8 bytes")),
            kind: b[16],
            flags: b[17],
        };
        if h.flags != 0 || b[18..24].iter().any(|&x| x != 0) {
            return Err("non-zero reserved bits in record header".into());
        }
        Ok(h)
    }

    pub fn verify(&self, header: &[u8; RECORD_HEADER_LEN], payload: &[u8]) -> bool {
        let mut crc = crc32c::crc32c(&header[4..]);
        crc = crc32c::crc32c_append(crc, payload);
        crc == self.crc
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_roundtrip() {
        let h = SegmentHeader {
            base_seq: 42,
            created_ms: 7,
            format_version: FORMAT_VERSION,
        };
        assert_eq!(SegmentHeader::decode(&h.encode()).unwrap(), h);
        let mut bad = h.encode();
        bad[13] ^= 1;
        assert!(SegmentHeader::decode(&bad).is_err());
    }

    #[test]
    fn zeroed_record_header_is_invalid() {
        let zero = [0u8; RECORD_HEADER_LEN];
        let h = RecordHeader::parse(&zero).unwrap();
        assert!(!h.verify(&zero, &[]));
    }

    #[test]
    fn record_crc_covers_payload_and_len() {
        let mut buf = Vec::new();
        encode_record(&mut buf, 9, 3, b"hello").unwrap();
        let hdr: [u8; RECORD_HEADER_LEN] = buf[..RECORD_HEADER_LEN].try_into().unwrap();
        let h = RecordHeader::parse(&hdr).unwrap();
        assert!(h.verify(&hdr, &buf[RECORD_HEADER_LEN..]));
        let mut p = buf[RECORD_HEADER_LEN..].to_vec();
        p[0] ^= 0x80;
        assert!(!h.verify(&hdr, &p));
        let mut hdr2 = hdr;
        hdr2[4] ^= 1;
        let h2 = RecordHeader::parse(&hdr2).unwrap();
        assert!(!h2.verify(&hdr2, &buf[RECORD_HEADER_LEN..]));
    }
}
