//! Object store that serves segment reads only from files already checked
//! against the manifest (`SegmentHandle::verified_file`).
//!
//! DataFusion reads Parquet through an object store. The default local store
//! would reopen each segment by path, so the bytes it decodes could differ
//! from the bytes that were checked, and corrupt bytes could reach the
//! Parquet decoder, which may spin or allocate gigabytes on malformed input
//! (RISKS R-35). This store answers every read with a positioned read on the
//! verified `File`, and knows nothing else: a location that was not
//! registered for the query is not found.

use std::collections::HashMap;
use std::fmt;
use std::fs::File;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use parking_lot::RwLock;

/// URL scheme of the store within a query session.
pub(crate) const URL: &str = "vraxelith-segment://verified/";
const NAME: &str = "VerifiedSegments";

#[derive(Debug, Default)]
pub(crate) struct VerifiedSegments {
    files: RwLock<HashMap<Path, (Arc<File>, u64)>>,
}

impl VerifiedSegments {
    /// Make a verified segment readable at `location` for this session.
    pub(crate) fn insert(&self, location: Path, file: Arc<File>, size: u64) {
        self.files.write().insert(location, (file, size));
    }
}

impl fmt::Display for VerifiedSegments {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(NAME)
    }
}

fn read_only(operation: &str) -> Error {
    Error::NotSupported {
        source: format!("{NAME} is read-only ({operation})").into(),
    }
}

fn read_range(file: &File, range: Range<u64>) -> std::io::Result<Bytes> {
    let mut buf = vec![0u8; (range.end - range.start) as usize];
    file.read_exact_at(&mut buf, range.start)?;
    Ok(Bytes::from(buf))
}

#[async_trait]
impl ObjectStore for VerifiedSegments {
    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(read_only("put"))
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(read_only("put_multipart"))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let (file, size) =
            self.files
                .read()
                .get(location)
                .cloned()
                .ok_or_else(|| Error::NotFound {
                    path: location.to_string(),
                    source: "segment was not verified for this query".into(),
                })?;
        let range = match &options.range {
            Some(r) => r.as_range(size).map_err(|e| Error::Generic {
                store: NAME,
                source: Box::new(e),
            })?,
            None => 0..size,
        };
        let bytes = if options.head {
            Bytes::new()
        } else {
            let r = range.clone();
            tokio::task::spawn_blocking(move || read_range(&file, r))
                .await
                .map_err(|e| Error::Generic {
                    store: NAME,
                    source: Box::new(e),
                })?
                .map_err(|e| Error::Generic {
                    store: NAME,
                    source: Box::new(e),
                })?
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(
                futures::stream::once(async move { Ok(bytes) }).boxed(),
            ),
            meta: ObjectMeta {
                location: location.clone(),
                last_modified: DateTime::<Utc>::UNIX_EPOCH,
                size,
                e_tag: None,
                version: None,
            },
            range,
            attributes: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        locations.map(|_| Err(read_only("delete"))).boxed()
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        futures::stream::once(async { Err(read_only("list")) }).boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Err(read_only("list"))
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(read_only("copy"))
    }
}
