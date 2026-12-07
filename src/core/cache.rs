use std::sync::Arc;

use bytes::Bytes;
use moka::future::Cache;
use uuid::Uuid;

use crate::error::{ReelError, Result};
use crate::storage::{Compression, FileMeta, PinnedSource, StorageClient};

#[derive(Debug, Clone)]
pub struct LoadedPinnedRegion {
    pub offset: u64,
    pub data: Bytes,
}

pub struct CacheManager {
    chunks: Cache<(Uuid, u32), Bytes>,
    pinned: Cache<Uuid, Arc<Vec<LoadedPinnedRegion>>>,
}

impl CacheManager {
    pub fn new(max_cache_bytes: u64) -> Self {
        let chunks = Cache::builder()
            .max_capacity(max_cache_bytes)
            .weigher(|_key: &(Uuid, u32), value: &Bytes| -> u32 {
                value.len().min(u32::MAX as usize) as u32
            })
            .build();

        let pinned_cap = max_cache_bytes.min(512 * 1024 * 1024);
        let pinned = Cache::builder()
            .max_capacity(pinned_cap)
            .weigher(
                |_key: &Uuid, regions: &Arc<Vec<LoadedPinnedRegion>>| -> u32 {
                    let total: usize = regions.iter().map(|r| r.data.len()).sum();
                    total.clamp(64, u32::MAX as usize) as u32
                },
            )
            .build();

        Self { chunks, pinned }
    }

    /// Ensure pinned regions for `meta` are loaded into memory with singleflight deduplication.
    pub async fn ensure_pinned(&self, storage: &StorageClient, meta: &FileMeta) -> Result<()> {
        let file_id = meta.file_id;
        self.pinned
            .try_get_with(file_id, async {
                let mut loaded = Vec::with_capacity(meta.pinned_regions.len());
                for reg in &meta.pinned_regions {
                    match &reg.source {
                        PinnedSource::Inline(vec) => {
                            loaded.push(LoadedPinnedRegion {
                                offset: reg.offset,
                                data: Bytes::copy_from_slice(vec),
                            });
                        }
                        PinnedSource::ExternalHeader => {
                            let data = storage.get_bytes(&storage.header_key(file_id)).await?;
                            loaded.push(LoadedPinnedRegion {
                                offset: reg.offset,
                                data,
                            });
                        }
                    }
                }
                Ok::<_, ReelError>(Arc::new(loaded))
            })
            .await
            .map(|_| ())
            .map_err(|e: Arc<ReelError>| ReelError::Io(std::io::Error::other(e.to_string())))
    }

    /// Try to satisfy `[offset, offset + len)` completely from pinned regions.
    pub async fn read_pinned(&self, file_id: Uuid, offset: u64, len: usize) -> Option<Bytes> {
        let regions = self.pinned.get(&file_id).await?;
        let end = offset.checked_add(len as u64)?;
        for reg in regions.iter() {
            let reg_end = reg.offset + reg.data.len() as u64;
            if offset >= reg.offset && end <= reg_end {
                let start = (offset - reg.offset) as usize;
                return Some(reg.data.slice(start..start + len));
            }
        }
        None
    }

    pub fn has_cached_chunk(&self, file_id: Uuid, chunk_idx: u32) -> bool {
        self.chunks.contains_key(&(file_id, chunk_idx))
    }

    /// Fetch a chunk with singleflight deduplication via `moka::try_get_with`.
    pub async fn get_or_fetch_chunk(
        &self,
        storage: &StorageClient,
        file_id: Uuid,
        chunk_idx: u32,
        compression: Compression,
        chunk_size: u32,
    ) -> Result<Bytes> {
        let max_decompressed = chunk_size.max(1) as usize;
        self.chunks
            .try_get_with((file_id, chunk_idx), async move {
                let key = storage.chunk_key(file_id, chunk_idx);
                let raw = storage.get_bytes(&key).await?;
                match compression {
                    Compression::None => Ok(raw),
                    Compression::Zstd => {
                        let decompressed = tokio::task::spawn_blocking(move || {
                            decompress_zstd_bounded(raw.as_ref(), max_decompressed)
                        })
                        .await
                        .map_err(|e| ReelError::Io(std::io::Error::other(e)))??;
                        Ok(decompressed)
                    }
                }
            })
            .await
            .map_err(|e: Arc<ReelError>| ReelError::Io(std::io::Error::other(e.to_string())))
    }

    pub async fn invalidate_file(&self, file_id: Uuid) {
        self.pinned.invalidate(&file_id).await;
    }
}

fn decompress_zstd_bounded(raw: &[u8], max_bytes: usize) -> Result<Bytes> {
    use std::io::Read;

    if let Ok(Some(content_size)) = zstd::zstd_safe::get_frame_content_size(raw) {
        if content_size > max_bytes as u64 {
            return Err(ReelError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "zstd frame content size ({content_size}) exceeds chunk limit ({max_bytes})"
                ),
            )));
        }
        let mut dec = zstd::bulk::Decompressor::new()
            .map_err(|e| ReelError::Io(std::io::Error::other(e)))?;
        let out = dec
            .decompress(raw, content_size as usize)
            .map_err(|e| ReelError::Io(std::io::Error::other(e)))?;
        return Ok(Bytes::from(out));
    }

    let decoder = zstd::stream::Decoder::new(raw)
        .map_err(|e| ReelError::Io(std::io::Error::other(e)))?;
    let mut out = Vec::new();
    decoder
        .take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut out)
        .map_err(|e| ReelError::Io(std::io::Error::other(e)))?;
    if out.len() > max_bytes {
        return Err(ReelError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("zstd decompressed stream exceeds chunk limit ({max_bytes})"),
        )));
    }
    Ok(Bytes::from(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decompress_zstd_bounded_rejects_oversized() {
        let big = vec![b'A'; 1024];
        let compressed = zstd::encode_all(big.as_slice(), 1).unwrap();
        let ok = decompress_zstd_bounded(&compressed, 1024);
        assert!(ok.is_ok());
        assert_eq!(ok.unwrap().len(), 1024);

        let err = decompress_zstd_bounded(&compressed, 512);
        assert!(err.is_err(), "oversized zstd frame must be rejected");
    }
}
