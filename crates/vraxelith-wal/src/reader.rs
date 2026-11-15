//! Sequential scanning of WAL segment files, used by recovery and replay.

use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};

use bytes::Bytes;

use crate::error::{Result, WalError};
use crate::format::{RECORD_HEADER_LEN, RecordHeader, SEGMENT_HEADER_LEN, SegmentHeader};

/// A record read back from the WAL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub seq: u64,
    pub kind: u8,
    pub payload: Bytes,
}

/// How a segment scan ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanEnd {
    /// The file ended exactly on a record boundary.
    Clean,
    /// An incomplete or invalid record starts at `offset`. Everything from
    /// `offset` onwards is unreadable.
    Invalid { offset: u64, reason: String },
}

#[derive(Debug, Clone)]
pub struct SegmentScan {
    pub path: PathBuf,
    pub header: SegmentHeader,
    /// Sequence number of the last valid record, if any.
    pub last_seq: Option<u64>,
    /// Byte length of the valid prefix of the file (header + valid records).
    pub valid_len: u64,
    pub file_len: u64,
    pub records: u64,
    pub end: ScanEnd,
}

/// Fill `buf` as far as possible; returns the number of bytes read (short only at EOF).
fn read_full(r: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

/// Scan a segment, validating framing, checksums, and sequence continuity.
///
/// `on_record` is invoked for each valid record in order; returning an error
/// aborts the scan. A segment whose *header* is invalid is reported as
/// corruption, since segment files are only published (renamed into place)
/// after their header has been made durable.
pub fn scan_segment(
    path: &Path,
    max_record_bytes: usize,
    mut on_record: impl FnMut(Record) -> Result<()>,
) -> Result<SegmentScan> {
    let file = File::open(path).map_err(|e| WalError::io(path, e))?;
    let file_len = file.metadata().map_err(|e| WalError::io(path, e))?.len();
    let mut r = BufReader::with_capacity(1 << 20, file);

    let mut hb = [0u8; SEGMENT_HEADER_LEN];
    let n = read_full(&mut r, &mut hb).map_err(|e| WalError::io(path, e))?;
    let header = SegmentHeader::decode(&hb[..n]).map_err(|reason| WalError::Corruption {
        path: path.to_owned(),
        offset: 0,
        reason,
    })?;

    let mut offset = SEGMENT_HEADER_LEN as u64;
    let mut expected_seq = header.base_seq;
    let mut last_seq = None;
    let mut records = 0u64;
    let mut payload_buf: Vec<u8> = Vec::new();

    let end = loop {
        let mut rh = [0u8; RECORD_HEADER_LEN];
        let n = read_full(&mut r, &mut rh).map_err(|e| WalError::io(path, e))?;
        if n == 0 {
            break ScanEnd::Clean;
        }
        if n < RECORD_HEADER_LEN {
            break ScanEnd::Invalid {
                offset,
                reason: format!("truncated record header ({n} bytes)"),
            };
        }
        let h = match RecordHeader::parse(&rh) {
            Ok(h) => h,
            Err(reason) => break ScanEnd::Invalid { offset, reason },
        };
        let len = h.len as usize;
        if len > max_record_bytes {
            break ScanEnd::Invalid {
                offset,
                reason: format!("record length {len} exceeds maximum {max_record_bytes}"),
            };
        }
        if offset + (RECORD_HEADER_LEN + len) as u64 > file_len {
            break ScanEnd::Invalid {
                offset,
                reason: "truncated record payload".into(),
            };
        }
        payload_buf.resize(len, 0);
        let n = read_full(&mut r, &mut payload_buf).map_err(|e| WalError::io(path, e))?;
        if n < len {
            break ScanEnd::Invalid {
                offset,
                reason: "truncated record payload".into(),
            };
        }
        if !h.verify(&rh, &payload_buf) {
            break ScanEnd::Invalid {
                offset,
                reason: "record checksum mismatch".into(),
            };
        }
        if h.seq != expected_seq {
            break ScanEnd::Invalid {
                offset,
                reason: format!(
                    "sequence discontinuity: expected {expected_seq}, found {}",
                    h.seq
                ),
            };
        }
        on_record(Record {
            seq: h.seq,
            kind: h.kind,
            payload: Bytes::copy_from_slice(&payload_buf),
        })?;
        last_seq = Some(h.seq);
        expected_seq += 1;
        records += 1;
        offset += (RECORD_HEADER_LEN + len) as u64;
    };

    Ok(SegmentScan {
        path: path.to_owned(),
        header,
        last_seq,
        valid_len: offset,
        file_len,
        records,
        end,
    })
}
