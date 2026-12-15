//! WAL payload encoding for ingested OTLP requests.
//!
//! ```text
//! payload := version u8 (=1)
//!            converter_version u16 LE
//!            tenant_len u16 LE, tenant bytes (UTF-8)
//!            ingest_ns i64 LE
//!            otlp_request bytes (protobuf ExportXServiceRequest)
//! ```
//!
//! The WAL record `kind` byte is the [`Signal`] discriminant. Rows are
//! re-derived on replay by running the converter on the stored request with the
//! stored `ingest_ns`, so conversion must be deterministic. `converter_version`
//! records which conversion rules produced the acknowledged rows; replay refuses
//! payloads written by an unknown converter version instead of silently
//! producing different rows.
//!
//! Converter versions:
//!
//! * 1: table schema version 1.
//! * 2: table schema version 2 (typed attributes, complete resource/scope
//!   columns, `series_id` v2, no-recorded-value points).
//!
//! Version-1 payloads are refused with [`Error::IncompatibleSchema`]. The WAL
//! stores the original request, including records version 1 rejected (for
//! example no-recorded-value points); replaying it with version 2 would
//! accept them and change the acknowledged dataset.

use bytes::{BufMut, Bytes, BytesMut};
use vraxelith_model::Signal;

use crate::error::{Error, Result};

pub const PAYLOAD_VERSION: u8 = 1;
pub const CONVERTER_VERSION: u16 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestPayload {
    pub signal: Signal,
    pub tenant: String,
    pub ingest_ns: i64,
    pub request: Bytes,
}

impl IngestPayload {
    pub(crate) fn encoded_len(tenant: &str, request_len: usize) -> usize {
        1 + 2 + 2 + tenant.len() + 8 + request_len
    }

    pub fn encode(&self) -> Bytes {
        let mut b = BytesMut::with_capacity(Self::encoded_len(&self.tenant, self.request.len()));
        b.put_u8(PAYLOAD_VERSION);
        b.put_u16_le(CONVERTER_VERSION);
        b.put_u16_le(self.tenant.len() as u16);
        b.put_slice(self.tenant.as_bytes());
        b.put_i64_le(self.ingest_ns);
        b.put_slice(&self.request);
        b.freeze()
    }

    pub fn decode(kind: u8, mut p: Bytes) -> Result<Self> {
        let bad = |m: &str| Error::Corruption(format!("WAL payload: {m}"));
        let signal = Signal::from_u8(kind).ok_or_else(|| bad("unknown signal kind"))?;
        if p.len() < 5 {
            return Err(bad("truncated header"));
        }
        let version = p[0];
        if version != PAYLOAD_VERSION {
            return Err(bad(&format!("unsupported payload version {version}")));
        }
        let conv = u16::from_le_bytes([p[1], p[2]]);
        if conv < CONVERTER_VERSION {
            return Err(Error::IncompatibleSchema(format!(
                "a WAL record was written by converter version {conv}; replaying it with \
                 version {CONVERTER_VERSION} could accept records that were rejected when it \
                 was acknowledged. Recover with the build that wrote it (shutting it down \
                 cleanly flushes the WAL), or start from an empty data directory."
            )));
        }
        if conv != CONVERTER_VERSION {
            return Err(bad(&format!("unsupported converter version {conv}")));
        }
        let tlen = u16::from_le_bytes([p[3], p[4]]) as usize;
        if p.len() < 5 + tlen + 8 {
            return Err(bad("truncated tenant/timestamp"));
        }
        let tenant = std::str::from_utf8(&p[5..5 + tlen])
            .map_err(|_| bad("tenant not UTF-8"))?
            .to_string();
        let ingest_ns = i64::from_le_bytes(p[5 + tlen..13 + tlen].try_into().expect("8 bytes"));
        let request = p.split_off(13 + tlen);
        Ok(Self {
            signal,
            tenant,
            ingest_ns,
            request,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let p = IngestPayload {
            signal: Signal::Traces,
            tenant: "acme".into(),
            ingest_ns: -5,
            request: Bytes::from_static(b"\x01\x02proto"),
        };
        assert_eq!(
            IngestPayload::decode(Signal::Traces.as_u8(), p.encode()).unwrap(),
            p
        );
        assert!(IngestPayload::decode(9, p.encode()).is_err());
        assert!(IngestPayload::decode(2, p.encode().slice(..6)).is_err());
    }

    #[test]
    fn converter_versions_on_replay() {
        let p = IngestPayload {
            signal: Signal::Logs,
            tenant: "t".into(),
            ingest_ns: 1,
            request: Bytes::new(),
        };
        let with_conv = |v: u16| {
            let mut b = BytesMut::from(&p.encode()[..]);
            b[1..3].copy_from_slice(&v.to_le_bytes());
            IngestPayload::decode(Signal::Logs.as_u8(), b.freeze())
        };
        assert!(
            matches!(with_conv(1), Err(Error::IncompatibleSchema(_))),
            "version-1 payloads must not be reinterpreted by version 2"
        );
        assert_eq!(with_conv(2).unwrap(), p);
        assert!(
            matches!(with_conv(3), Err(Error::Corruption(_))),
            "unknown converter version must be refused"
        );
    }
}
