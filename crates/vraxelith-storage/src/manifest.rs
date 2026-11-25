//! The manifest: the single source of truth for which segment files are live.
//!
//! The manifest is a JSON document wrapped in a checksummed envelope and
//! replaced atomically:
//!
//! 1. write `MANIFEST.tmp`, `fsync` it;
//! 2. `rename("MANIFEST.tmp", "MANIFEST")`;
//! 3. `fsync` the data directory.
//!
//! After step 3 the new manifest is durable. A crash before step 2 leaves the
//! old manifest in place; the temp file is removed on startup. Segment files
//! are always fully written and synced *before* a manifest that references them
//! is published, so a published manifest never points at a partial file.
//! Files present on disk but absent from the manifest are orphans (crash
//! between segment write and publication, or between publication and deletion)
//! and are removed during recovery.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use vraxelith_model::{SCHEMA_VERSION, Signal};

use crate::error::{Error, Result};

pub const MANIFEST_FILE: &str = "MANIFEST";
pub(crate) const MANIFEST_TMP: &str = "MANIFEST.tmp";
const ENVELOPE_MAGIC: &str = "VRAXELITH_MANIFEST";
/// Envelope format written by this build. Version 2 (RISKS R-37) adds the
/// required boolean `wal_required`; version 1 is still read (as `false`).
pub const MANIFEST_FORMAT_VERSION: u32 = 2;

/// Identifies the stream of data for one tenant and one signal.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct StreamKey {
    pub tenant: String,
    pub signal: SignalTag,
}

impl StreamKey {
    pub fn new(tenant: impl Into<String>, signal: Signal) -> Self {
        Self {
            tenant: tenant.into(),
            signal: SignalTag(signal),
        }
    }
    pub fn signal(&self) -> Signal {
        self.signal.0
    }
}

impl std::fmt::Display for StreamKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.tenant, self.signal.0)
    }
}

/// Serde wrapper so the manifest stores signals by table name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SignalTag(pub Signal);

impl Serialize for SignalTag {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.0.table_name())
    }
}

impl<'de> Deserialize<'de> for SignalTag {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Signal::from_table_name(&s)
            .map(SignalTag)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown signal {s}")))
    }
}

/// Metadata of one immutable segment file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SegmentMeta {
    pub id: u64,
    pub stream: StreamKey,
    /// Start of the time partition (ns since epoch) this segment belongs to.
    pub partition_start: i64,
    pub min_time: i64,
    pub max_time: i64,
    pub rows: u64,
    pub file_bytes: u64,
    /// CRC32C of the whole Parquet file, verified by integrity checks.
    pub file_crc32c: u32,
    /// Path relative to the data directory.
    pub path: String,
    /// Relative path of the trace-id filter sidecar, if any.
    pub trace_filter_path: Option<String>,
    pub trace_filter_crc32c: Option<u32>,
    /// Number of compactions that produced this segment (0 = flushed).
    pub level: u32,
    pub created_ms: u64,
    /// Inclusive WAL sequence range of the rows (informational; merged segments
    /// carry the union of their inputs' ranges).
    pub min_seq: u64,
    pub max_seq: u64,
    /// Table schema version the file was written with
    /// (`vraxelith_model::SCHEMA_VERSION`); absent in version-1 manifests.
    #[serde(default = "schema_v1")]
    pub schema_version: u32,
}

fn schema_v1() -> u32 {
    1
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StreamState {
    /// Every WAL record of this stream with `seq <= flushed_seq` is contained
    /// in live segments (or was removed by retention).
    pub flushed_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Manifest {
    pub format_version: u32,
    /// Incremented on every publication.
    pub version: u64,
    pub next_segment_id: u64,
    /// Highest WAL sequence number ever applied to a segment. On startup the
    /// WAL continues at least from `max_seq + 1`, even if all WAL files were
    /// removed after a checkpoint.
    pub max_seq: u64,
    /// Table schema version of every live segment. The engine only opens a
    /// data directory whose version equals `vraxelith_model::SCHEMA_VERSION`
    /// (or that has no segments yet); absent in version-1 manifests.
    #[serde(default = "schema_v1")]
    pub table_schema_version: u32,
    pub streams: BTreeMap<String, StreamEntry>,
    /// This data directory uses a WAL: `wal/SYNCED` with a written slot was
    /// durable when this was published (RISKS R-37). Startup then refuses a
    /// missing `wal/`, a missing `SYNCED`, or an all-zero one, instead of
    /// starting an empty WAL. Published by `Engine::open` after the WAL is
    /// durable and before anything is served; `false` in a backup's copy
    /// (which has no WAL). Required in format 2; absent (false) in format 1.
    #[serde(default)]
    pub wal_required: bool,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StreamEntry {
    pub key: Option<StreamKey>,
    pub state: StreamState,
    pub segments: Vec<SegmentMeta>,
}

#[derive(Serialize, Deserialize)]
struct Envelope {
    magic: String,
    format_version: u32,
    crc32c: u32,
    body: String,
}

impl Manifest {
    pub fn new() -> Self {
        Manifest {
            format_version: MANIFEST_FORMAT_VERSION,
            next_segment_id: 1,
            table_schema_version: SCHEMA_VERSION,
            ..Default::default()
        }
    }

    pub fn stream_mut(&mut self, key: &StreamKey) -> &mut StreamEntry {
        let e = self.streams.entry(key.to_string()).or_default();
        if e.key.is_none() {
            e.key = Some(key.clone());
        }
        e
    }

    pub fn stream(&self, key: &StreamKey) -> Option<&StreamEntry> {
        self.streams.get(&key.to_string())
    }

    pub fn flushed_seq(&self, key: &StreamKey) -> u64 {
        self.stream(key).map_or(0, |e| e.state.flushed_seq)
    }

    pub fn all_segments(&self) -> impl Iterator<Item = &SegmentMeta> {
        self.streams.values().flat_map(|e| e.segments.iter())
    }

    pub fn load(dir: &Path) -> Result<Option<Manifest>> {
        let path = dir.join(MANIFEST_FILE);
        let text = match fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(Error::io(&path, e)),
        };
        let env: Envelope = serde_json::from_str(&text)
            .map_err(|e| Error::Corruption(format!("manifest envelope: {e}")))?;
        if env.magic != ENVELOPE_MAGIC {
            return Err(Error::Corruption("manifest magic mismatch".into()));
        }
        let version = env.format_version;
        match version {
            1 | 2 => {}
            v if v > MANIFEST_FORMAT_VERSION => {
                return Err(Error::Corruption(format!(
                    "manifest format {v} is newer than supported {MANIFEST_FORMAT_VERSION}"
                )));
            }
            v => {
                return Err(Error::Corruption(format!(
                    "unsupported manifest format {v}"
                )));
            }
        }
        if crc32c::crc32c(env.body.as_bytes()) != env.crc32c {
            return Err(Error::Corruption("manifest checksum mismatch".into()));
        }
        let body: serde_json::Value = serde_json::from_str(&env.body)
            .map_err(|e| Error::Corruption(format!("manifest body: {e}")))?;
        // The envelope's version is outside the checksum; the checksummed body
        // states its own. They must agree before any legacy default applies:
        // otherwise a format 2 manifest relabelled as format 1 would drop
        // `wal_required` and hide a lost WAL.
        let body_version = body.get("format_version").and_then(|v| v.as_u64());
        if body_version != Some(u64::from(version)) {
            return Err(Error::Corruption(format!(
                "manifest envelope says format {version}, but its checksummed body says {}",
                body_version.map_or("none".to_string(), |v| v.to_string())
            )));
        }
        let wal_required = body.get("wal_required");
        match version {
            // Written before the flag existed: read as false and adopted on
            // the next open. No writer of format 1 stored the field.
            1 if wal_required.is_some() => {
                return Err(Error::Corruption(
                    "manifest format 1 must not contain wal_required".into(),
                ));
            }
            // Format 2 must state it explicitly: a missing value would read
            // as "no WAL needed" and hide a lost WAL.
            2 if !wal_required.is_some_and(|v| v.is_boolean()) => {
                return Err(Error::Corruption(
                    "manifest format 2 requires a boolean wal_required".into(),
                ));
            }
            _ => {}
        }
        let mut m: Manifest = serde_json::from_value(body)
            .map_err(|e| Error::Corruption(format!("manifest body: {e}")))?;
        m.format_version = MANIFEST_FORMAT_VERSION;
        Ok(Some(m))
    }

    /// Atomically replace the manifest in `dir`.
    pub fn store(&self, dir: &Path) -> Result<()> {
        // The body states the same format version as the envelope (`load`
        // checks they agree).
        let fixed;
        let this = if self.format_version == MANIFEST_FORMAT_VERSION {
            self
        } else {
            fixed = Manifest {
                format_version: MANIFEST_FORMAT_VERSION,
                ..self.clone()
            };
            &fixed
        };
        let body = serde_json::to_string(this)
            .map_err(|e| Error::Corruption(format!("serialize manifest: {e}")))?;
        let env = Envelope {
            magic: ENVELOPE_MAGIC.into(),
            format_version: MANIFEST_FORMAT_VERSION,
            crc32c: crc32c::crc32c(body.as_bytes()),
            body,
        };
        let text = serde_json::to_string(&env)
            .map_err(|e| Error::Corruption(format!("serialize envelope: {e}")))?;
        let tmp = dir.join(MANIFEST_TMP);
        {
            let mut f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp)
                .map_err(|e| Error::io(&tmp, e))?;
            // Fault injection: a short write of the temporary manifest.
            #[cfg(feature = "failpoints")]
            fail::fail_point!("manifest-partial-write", |msg: Option<String>| {
                let half = &text.as_bytes()[..text.len() / 2];
                f.write_all(half).map_err(|e| Error::io(&tmp, e))?;
                Err(Error::io(
                    &tmp,
                    crate::injected_io_error("injected partial write", msg),
                ))
            });
            f.write_all(text.as_bytes())
                .map_err(|e| Error::io(&tmp, e))?;
            crate::failpoint!("manifest-before-sync");
            f.sync_all().map_err(|e| Error::io(&tmp, e))?;
        }
        crate::failpoint!("manifest-before-rename");
        let dst = dir.join(MANIFEST_FILE);
        fs::rename(&tmp, &dst).map_err(|e| Error::io(&dst, e))?;
        crate::failpoint!("manifest-after-rename");
        sync_dir(dir)
    }

    pub fn remove_temp(dir: &Path) -> Result<()> {
        let tmp = dir.join(MANIFEST_TMP);
        match fs::remove_file(&tmp) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::io(&tmp, e)),
        }
    }
}

pub fn sync_dir(dir: &Path) -> Result<()> {
    let f = File::open(dir).map_err(|e| Error::io(dir, e))?;
    f.sync_all().map_err(|e| Error::io(dir, e))
}

/// Create `dir` and every missing ancestor, syncing each parent so the new
/// directory entries are durable.
pub fn create_dir_durable(dir: &Path) -> Result<()> {
    let mut missing: Vec<PathBuf> = Vec::new();
    let mut cur = Some(dir);
    while let Some(d) = cur {
        if d.exists() {
            break;
        }
        missing.push(d.to_path_buf());
        cur = d.parent();
    }
    for d in missing.iter().rev() {
        match fs::create_dir(d) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(Error::io(d, e)),
        }
        if let Some(p) = d.parent() {
            sync_dir(p)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_load_roundtrip_and_corruption() {
        let d = tempfile::tempdir().unwrap();
        assert!(Manifest::load(d.path()).unwrap().is_none());
        let mut m = Manifest::new();
        let k = StreamKey::new("t1", Signal::Logs);
        m.stream_mut(&k).state.flushed_seq = 7;
        m.version = 3;
        m.store(d.path()).unwrap();
        let l = Manifest::load(d.path()).unwrap().unwrap();
        assert_eq!(l, m);
        assert_eq!(l.flushed_seq(&k), 7);
        let p = d.path().join(MANIFEST_FILE);
        let s = fs::read_to_string(&p)
            .unwrap()
            .replace("\\\"flushed_seq\\\":7", "\\\"flushed_seq\\\":8");
        fs::write(&p, s).unwrap();
        assert!(matches!(
            Manifest::load(d.path()),
            Err(Error::Corruption(_))
        ));
    }

    /// Write `MANIFEST` with envelope `version` around `body` (valid CRC).
    fn write_envelope(dir: &Path, version: u32, body: &serde_json::Value) {
        let body = serde_json::to_string(body).unwrap();
        let env = Envelope {
            magic: ENVELOPE_MAGIC.into(),
            format_version: version,
            crc32c: crc32c::crc32c(body.as_bytes()),
            body,
        };
        fs::write(
            dir.join(MANIFEST_FILE),
            serde_json::to_string(&env).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn wal_required_is_explicit_in_format_2_and_absent_in_format_1() {
        let d = tempfile::tempdir().unwrap();
        let mut m = Manifest::new();
        m.wal_required = true;
        m.store(d.path()).unwrap();
        let text = fs::read_to_string(d.path().join(MANIFEST_FILE)).unwrap();
        let env: Envelope = serde_json::from_str(&text).unwrap();
        assert_eq!(env.format_version, 2);
        let body: serde_json::Value = serde_json::from_str(&env.body).unwrap();
        assert_eq!(body["wal_required"], serde_json::Value::Bool(true));
        assert!(Manifest::load(d.path()).unwrap().unwrap().wal_required);

        // Format 2 without the field, or with a non-boolean, is corrupt.
        let mut missing = body.clone();
        missing.as_object_mut().unwrap().remove("wal_required");
        for bad in [
            missing.clone(),
            {
                let mut b = body.clone();
                b["wal_required"] = "true".into();
                b
            },
            {
                let mut b = body.clone();
                b["wal_required"] = serde_json::Value::Null;
                b
            },
        ] {
            write_envelope(d.path(), 2, &bad);
            assert!(
                matches!(Manifest::load(d.path()), Err(Error::Corruption(_))),
                "{bad}"
            );
        }
        // A genuine format 1 body (format_version 1, no field) reads as not
        // required and is stored back as format 2.
        let mut v1 = missing.clone();
        v1["format_version"] = 1.into();
        write_envelope(d.path(), 1, &v1);
        let l = Manifest::load(d.path()).unwrap().unwrap();
        assert!(!l.wal_required);
        assert_eq!(l.format_version, MANIFEST_FORMAT_VERSION);
        l.store(d.path()).unwrap();
        assert_eq!(Manifest::load(d.path()).unwrap().unwrap(), l);

        // The envelope version is outside the checksum and must agree with
        // the body's: a format 2 body under a format 1 envelope (it would
        // drop wal_required), and the reverse, are refused, as are a format 1
        // body carrying the flag, a body without a version, and unsupported
        // envelope versions.
        let mut v1_with_flag = v1.clone();
        v1_with_flag["wal_required"] = true.into();
        let mut no_version = body.clone();
        no_version.as_object_mut().unwrap().remove("format_version");
        for (env_version, b) in [
            (1, body.clone()),
            (1, missing),
            (2, v1.clone()),
            (1, v1_with_flag),
            (2, no_version),
            (0, v1.clone()),
            (3, body.clone()),
        ] {
            write_envelope(d.path(), env_version, &b);
            assert!(
                matches!(Manifest::load(d.path()), Err(Error::Corruption(_))),
                "envelope {env_version}: {b}"
            );
        }
    }
}
