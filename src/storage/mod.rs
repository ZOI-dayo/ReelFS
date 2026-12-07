pub mod gc;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::{ClientOptions, MultipartUpload, ObjectMeta, ObjectStore, PutPayload};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::config::StorageConfig;
use crate::error::{ReelError, Result};

pub const DEFAULT_CHUNK_SIZE: u32 = 4 * 1024 * 1024; // 4 MiB
pub const META_VERSION: u8 = 1;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Compression {
    None,
    Zstd,
}

mod cbor_bytes_compat {
    use serde::{Deserializer, Serializer, de};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        struct BytesOrSeqVisitor;

        impl<'de> de::Visitor<'de> for BytesOrSeqVisitor {
            type Value = Vec<u8>;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("byte string or sequence of u8")
            }

            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(v.to_vec())
            }

            fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(v)
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(b) = seq.next_element::<u8>()? {
                    out.push(b);
                }
                Ok(out)
            }
        }

        d.deserialize_any(BytesOrSeqVisitor)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PinnedSource {
    Inline(#[serde(with = "cbor_bytes_compat")] Vec<u8>),
    ExternalHeader,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PinnedRegion {
    pub offset: u64,
    pub length: u64,
    pub source: PinnedSource,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileMeta {
    pub version: u8,
    pub file_id: Uuid,
    pub total_size: u64,
    pub chunk_size: u32,
    pub compression: Compression,
    pub created_at: i64,
    pub modified_at: i64,
    pub pinned_regions: Vec<PinnedRegion>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrashMarker {
    pub deleted_at: i64,
}

#[derive(Clone)]
pub struct StorageClient {
    store: Arc<dyn ObjectStore>,
    prefix: Option<String>,
    semaphore: Arc<Semaphore>,
}

impl StorageClient {
    pub fn from_config(cfg: &StorageConfig) -> Result<Self> {
        if let Some(dir) = &cfg.local_store {
            std::fs::create_dir_all(dir)?;
            let store = object_store::local::LocalFileSystem::new_with_prefix(dir)?;
            return Ok(Self::from_store(
                Arc::new(store),
                cfg.prefix.clone(),
                cfg.max_concurrent_requests.max(1),
            ));
        }

        if cfg.bucket.is_empty() {
            return Err(ReelError::InvalidArgument("bucket name is required".into()));
        }

        let client_opts = ClientOptions::new()
            .with_http2_keep_alive_interval(Duration::from_secs(30))
            .with_http2_keep_alive_timeout(Duration::from_secs(10))
            .with_http2_keep_alive_while_idle()
            .with_pool_idle_timeout(Duration::from_secs(90))
            .with_connect_timeout(Duration::from_secs(10))
            .with_timeout(Duration::from_secs(60));

        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(&cfg.bucket)
            .with_region(&cfg.region)
            .with_allow_http(cfg.allow_http)
            .with_client_options(client_opts);

        if let Some(ep) = &cfg.endpoint {
            builder = builder.with_endpoint(ep);
        }
        if let Some(ak) = &cfg.access_key_id {
            builder = builder.with_access_key_id(ak);
        }
        if let Some(sk) = &cfg.secret_access_key {
            builder = builder.with_secret_access_key(sk);
        }

        let store = builder.build()?;
        Ok(Self::from_store(
            Arc::new(store),
            cfg.prefix.clone(),
            cfg.max_concurrent_requests.max(1),
        ))
    }

    pub fn from_store(
        store: Arc<dyn ObjectStore>,
        prefix: Option<String>,
        max_concurrent_requests: usize,
    ) -> Self {
        let normalized_prefix = prefix
            .map(|p| p.trim_matches('/').to_string())
            .filter(|p| !p.is_empty());
        Self {
            store,
            prefix: normalized_prefix,
            semaphore: Arc::new(Semaphore::new(max_concurrent_requests.max(1))),
        }
    }

    pub(crate) fn full_path(&self, rel: &str) -> ObjectPath {
        let trimmed = rel.trim_start_matches('/');
        match &self.prefix {
            Some(p) => ObjectPath::from(format!("{p}/{trimmed}")),
            None => ObjectPath::from(trimmed),
        }
    }

    /// Decode an `ObjectPath` into a UTF-8 relative string (without bucket prefix),
    /// unescaping any percent-encoding introduced by `object_store::path::Path`.
    pub fn decoded_rel_path(&self, path: &ObjectPath) -> String {
        let joined: String = path
            .parts()
            .map(|p| percent_decode_str(p.as_ref()))
            .collect::<Vec<_>>()
            .join("/");
        match &self.prefix {
            Some(p) => {
                let with_slash = format!("{p}/");
                joined
                    .strip_prefix(&with_slash)
                    .unwrap_or(&joined)
                    .to_string()
            }
            None => joined,
        }
    }

    pub fn meta_key(&self, rel_path: &str) -> ObjectPath {
        let clean = rel_path.trim_matches('/');
        self.full_path(&format!("meta/{clean}.meta"))
    }

    pub fn dir_marker_key(&self, rel_path: &str) -> ObjectPath {
        let clean = rel_path.trim_matches('/');
        if clean.is_empty() {
            self.full_path("meta/.dir")
        } else {
            self.full_path(&format!("meta/{clean}/.dir"))
        }
    }

    pub fn meta_prefix(&self, rel_dir: &str) -> ObjectPath {
        let clean = rel_dir.trim_matches('/');
        if clean.is_empty() {
            self.full_path("meta")
        } else {
            self.full_path(&format!("meta/{clean}"))
        }
    }

    pub fn chunk_key(&self, file_id: Uuid, index: u32) -> ObjectPath {
        self.full_path(&format!("chunks/{file_id}/{index:08}"))
    }

    pub fn header_key(&self, file_id: Uuid) -> ObjectPath {
        self.full_path(&format!("chunks/{file_id}/header"))
    }

    pub fn chunks_file_prefix(&self, file_id: Uuid) -> ObjectPath {
        self.full_path(&format!("chunks/{file_id}"))
    }

    pub fn chunks_root_prefix(&self) -> ObjectPath {
        self.full_path("chunks")
    }

    pub fn trash_key(&self, file_id: Uuid) -> ObjectPath {
        self.full_path(&format!("trash/{file_id}"))
    }

    pub fn trash_root_prefix(&self) -> ObjectPath {
        self.full_path("trash")
    }

    async fn retry_op<T, F, Fut>(&self, mut op: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = std::result::Result<T, object_store::Error>>,
    {
        let mut delay = Duration::from_millis(100);
        let max_attempts = 3;
        for attempt in 1..=max_attempts {
            let res = {
                let _permit = self
                    .semaphore
                    .acquire()
                    .await
                    .map_err(|e| ReelError::Io(std::io::Error::other(e)))?;
                op().await
            };
            match res {
                Ok(v) => return Ok(v),
                Err(e) => {
                    let retryable = matches!(e, object_store::Error::Generic { .. });
                    if !retryable || attempt == max_attempts {
                        return Err(ReelError::Storage(e));
                    }
                    tracing::warn!(attempt, error = %e, "transient storage error, retrying");
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                }
            }
        }
        unreachable!()
    }

    pub async fn get_bytes(&self, path: &ObjectPath) -> Result<Bytes> {
        self.retry_op(|| async {
            let res = self.store.get(path).await?;
            res.bytes().await
        })
        .await
    }

    pub async fn put_bytes(&self, path: &ObjectPath, data: Bytes) -> Result<()> {
        self.retry_op(|| {
            let payload = PutPayload::from_bytes(data.clone());
            async move {
                self.store.put(path, payload).await?;
                Ok(())
            }
        })
        .await
    }

    pub async fn delete(&self, path: &ObjectPath) -> Result<()> {
        let _permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|e| ReelError::Io(std::io::Error::other(e)))?;
        match self.store.delete(path).await {
            Ok(()) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(ReelError::Storage(e)),
        }
    }

    pub async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> Result<()> {
        self.retry_op(|| async { self.store.copy(from, to).await })
            .await
    }

    pub async fn list(&self, prefix: Option<&ObjectPath>) -> Result<Vec<ObjectMeta>> {
        let _permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|e| ReelError::Io(std::io::Error::other(e)))?;
        let items: Vec<ObjectMeta> = self.store.list(prefix).try_collect().await?;
        Ok(items)
    }

    pub async fn put_multipart(&self, path: &ObjectPath) -> Result<Box<dyn MultipartUpload>> {
        let upload = self.store.put_multipart(path).await?;
        Ok(upload)
    }

    pub async fn get_meta(&self, rel_path: &str) -> Result<FileMeta> {
        let key = self.meta_key(rel_path);
        let bytes = self.get_bytes(&key).await.map_err(|e| match e {
            ReelError::Storage(object_store::Error::NotFound { .. }) => {
                ReelError::NotFound(rel_path.to_string())
            }
            other => other,
        })?;
        ciborium::from_reader(bytes.as_ref())
            .map_err(|e| ReelError::Serialization(format!("failed to decode meta: {e}")))
    }

    pub async fn get_meta_by_object_path(&self, key: &ObjectPath) -> Result<FileMeta> {
        let bytes = self.get_bytes(key).await?;
        ciborium::from_reader(bytes.as_ref())
            .map_err(|e| ReelError::Serialization(format!("failed to decode meta: {e}")))
    }

    pub async fn put_meta(&self, rel_path: &str, meta: &FileMeta) -> Result<()> {
        let mut buf = Vec::new();
        ciborium::into_writer(meta, &mut buf)
            .map_err(|e| ReelError::Serialization(format!("failed to encode meta: {e}")))?;
        self.put_bytes(&self.meta_key(rel_path), Bytes::from(buf))
            .await
    }

    pub async fn put_dir_marker(&self, rel_path: &str) -> Result<()> {
        self.put_bytes(&self.dir_marker_key(rel_path), Bytes::new())
            .await
    }

    pub async fn put_trash(&self, file_id: Uuid, deleted_at: i64) -> Result<()> {
        let marker = TrashMarker { deleted_at };
        let mut buf = Vec::new();
        ciborium::into_writer(&marker, &mut buf)
            .map_err(|e| ReelError::Serialization(format!("failed to encode trash marker: {e}")))?;
        self.put_bytes(&self.trash_key(file_id), Bytes::from(buf))
            .await
    }
}

pub fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn percent_decode_str(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            )
        {
            out.push((h * 16 + l) as u8);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decoded_rel_path_roundtrip_with_percent_and_unicode() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let client = StorageClient::from_store(store, Some("root".to_string()), 4);
        for rel in [
            "movies/sample.mp4",
            "movies/日本語 ファイル.mp4",
            "movies/100% legit %20 file%2F.mp4",
        ] {
            let key = client.meta_key(rel);
            let decoded = client.decoded_rel_path(&key);
            assert_eq!(decoded, format!("meta/{rel}.meta"));
        }
    }

    #[test]
    fn test_pinned_source_cbor_bytes_and_legacy_compat() {
        #[derive(Serialize)]
        enum LegacyPinnedSource {
            Inline(Vec<u8>),
        }

        let sample: Vec<u8> = (0..255).cycle().take(512).collect();

        // Legacy CBOR (array of integers)
        let mut legacy_cbor = Vec::new();
        ciborium::into_writer(
            &LegacyPinnedSource::Inline(sample.clone()),
            &mut legacy_cbor,
        )
        .unwrap();

        // New CBOR (byte string)
        let mut new_cbor = Vec::new();
        ciborium::into_writer(&PinnedSource::Inline(sample.clone()), &mut new_cbor).unwrap();

        assert!(
            new_cbor.len() < legacy_cbor.len(),
            "byte string encoding ({}) should be much smaller than integer array ({})",
            new_cbor.len(),
            legacy_cbor.len()
        );

        let dec_legacy: PinnedSource = ciborium::from_reader(legacy_cbor.as_slice()).unwrap();
        let dec_new: PinnedSource = ciborium::from_reader(new_cbor.as_slice()).unwrap();
        assert_eq!(dec_legacy, PinnedSource::Inline(sample.clone()));
        assert_eq!(dec_new, PinnedSource::Inline(sample));
    }
}
