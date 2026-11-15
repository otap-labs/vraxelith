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

use bytes::{BufMut, Bytes, BytesMut};
use vraxelith_model::Signal;

use crate::error::{Error, Result};

pub const PAYLOAD_VERSION: u8 = 1;
pub const CONVERTER_VERSION: u16 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestPayload {
    pub signal: Signal,
    pub tenant: String,
    pub ingest_ns: i64,
    pub request: Bytes,
}

impl IngestPayload {
    pub fn encode(&self) -> Bytes {
        let mut b = BytesMut::with_capacity(1 + 2 + 2 + self.tenant.len() + 8 + self.request.len());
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
}
