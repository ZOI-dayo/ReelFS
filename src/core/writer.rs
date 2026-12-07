use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use object_store::{MultipartUpload, PutPayload};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::error::{ReelError, Result};
use crate::media::{StreamExtractor, detect_kind_by_extension};
use crate::storage::{Compression, FileMeta, META_VERSION, StorageClient, now_unix};

const MAX_CONCURRENT_CHUNK_UPLOADS: usize = 4;
const MAX_REORDER_BUFFER_BYTES: usize = 32 * 1024 * 1024;
const MIN_MULTIPART_PART_BYTES: usize = 5 * 1024 * 1024; // S3/R2 minimum non-final part size

#[derive(Debug, Clone)]
enum SessionState {
    Active,
    Flushed(FileMeta),
    Failed(String),
}

pub struct WriteSession {
    rel_path: String,
    file_id: Uuid,
    replacing_file_id: Option<Uuid>,
    chunk_size: u32,
    compression: Compression,
    storage: StorageClient,
    buffer: BytesMut,
    expected_offset: u64,
    pending_writes: BTreeMap<u64, Vec<u8>>,
    pending_bytes: usize,
    max_written_end: u64,
    next_chunk_index: u32,
    extractor: Option<StreamExtractor>,
    external_header_upload: Option<Box<dyn MultipartUpload>>,
    external_header_buf: BytesMut,
    in_flight: JoinSet<Result<()>>,
    upload_sem: Arc<Semaphore>,
    state: SessionState,
}

impl WriteSession {
    pub fn new(
        rel_path: String,
        replacing_file_id: Option<Uuid>,
        chunk_size: u32,
        storage: StorageClient,
    ) -> Self {
        let chunk_size = chunk_size.max(1);
        let kind = detect_kind_by_extension(&rel_path);
        let extractor = StreamExtractor::for_kind(kind);
        let compression = extractor.compression();
        Self {
            rel_path,
            file_id: Uuid::now_v7(),
            replacing_file_id,
            chunk_size,
            compression,
            storage,
            buffer: BytesMut::with_capacity((chunk_size as usize).min(4 * 1024 * 1024)),
            expected_offset: 0,
            pending_writes: BTreeMap::new(),
            pending_bytes: 0,
            max_written_end: 0,
            next_chunk_index: 0,
            extractor: Some(extractor),
            external_header_upload: None,
            external_header_buf: BytesMut::new(),
            in_flight: JoinSet::new(),
            upload_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_CHUNK_UPLOADS)),
            state: SessionState::Active,
        }
    }

    pub fn file_id(&self) -> Uuid {
        self.file_id
    }

    pub fn current_size(&self) -> u64 {
        self.max_written_end.max(self.expected_offset)
    }

    pub fn rel_path(&self) -> &str {
        &self.rel_path
    }

    /// Try reading from in-memory write buffers; returns `Err((file_id, compression, chunk_size))`
    /// if the requested offset is already in an uploaded chunk.
    pub fn read_in_memory(
        &self,
        offset: u64,
        size: usize,
    ) -> std::result::Result<Bytes, (Uuid, Compression, u32, usize)> {
        let total = self.current_size();
        if offset >= total || size == 0 {
            return Ok(Bytes::new());
        }
        let read_len = ((total - offset) as usize).min(size);
        let buf_start = self.expected_offset - self.buffer.len() as u64;

        if offset >= buf_start && offset + read_len as u64 <= self.expected_offset {
            let start = (offset - buf_start) as usize;
            return Ok(Bytes::copy_from_slice(
                &self.buffer[start..start + read_len],
            ));
        }

        for (&p_off, p_data) in &self.pending_writes {
            let p_end = p_off + p_data.len() as u64;
            if offset >= p_off && offset + read_len as u64 <= p_end {
                let start = (offset - p_off) as usize;
                return Ok(Bytes::copy_from_slice(&p_data[start..start + read_len]));
            }
        }

        if offset < buf_start {
            return Err((self.file_id, self.compression, self.chunk_size, read_len));
        }

        Ok(Bytes::new())
    }

    async fn append_sequential(&mut self, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        if let Some(ext) = self.extractor.as_mut()
            && let Some(ext_bytes) = ext.feed(data)
        {
            self.external_header_buf.extend_from_slice(&ext_bytes);
            while self.external_header_buf.len() >= MIN_MULTIPART_PART_BYTES {
                if self.external_header_upload.is_none() {
                    let key = self.storage.header_key(self.file_id);
                    let upload = self.storage.put_multipart(&key).await?;
                    self.external_header_upload = Some(upload);
                }
                let part = self
                    .external_header_buf
                    .split_to(MIN_MULTIPART_PART_BYTES)
                    .freeze();
                if let Some(upload) = self.external_header_upload.as_mut() {
                    upload.put_part(PutPayload::from_bytes(part)).await?;
                }
            }
        }

        self.buffer.extend_from_slice(data);
        self.expected_offset += data.len() as u64;

        let chunk_sz = self.chunk_size as usize;
        while self.buffer.len() >= chunk_sz {
            let chunk_bytes = self.buffer.split_to(chunk_sz).freeze();
            self.spawn_chunk_upload(chunk_bytes).await?;
        }
        Ok(())
    }

    async fn drain_pending(&mut self) -> Result<()> {
        while let Some((&next_off, _)) = self.pending_writes.first_key_value() {
            if next_off > self.expected_offset {
                break;
            }
            let (_, slice) = self.pending_writes.pop_first().unwrap();
            self.pending_bytes = self.pending_bytes.saturating_sub(slice.len());
            let end = next_off + slice.len() as u64;
            if end <= self.expected_offset {
                continue;
            }
            let skip = (self.expected_offset - next_off) as usize;
            self.append_sequential(&slice[skip..]).await?;
        }
        Ok(())
    }

    pub async fn write(&mut self, offset: u64, data: &[u8]) -> Result<usize> {
        match &self.state {
            SessionState::Flushed(_) => {
                return Err(ReelError::NotSupported(
                    "cannot write to an already flushed file".into(),
                ));
            }
            SessionState::Failed(msg) => {
                return Err(ReelError::Io(std::io::Error::other(format!(
                    "write session already failed: {msg}"
                ))));
            }
            SessionState::Active => {}
        }
        if data.is_empty() {
            return Ok(0);
        }

        let end = offset + data.len() as u64;
        if end > self.max_written_end {
            self.max_written_end = end;
        }

        if offset == self.expected_offset {
            self.append_sequential(data).await?;
            self.drain_pending().await?;
            return Ok(data.len());
        }

        if offset > self.expected_offset {
            if offset - self.expected_offset > MAX_REORDER_BUFFER_BYTES as u64
                || self.pending_bytes.saturating_add(data.len()) > MAX_REORDER_BUFFER_BYTES
            {
                return Err(ReelError::NotSupported(format!(
                    "random write too far ahead or reorder buffer full (expected offset {}, got {})",
                    self.expected_offset, offset
                )));
            }
            if let Some(existing) = self.pending_writes.get_mut(&offset) {
                if data.len() > existing.len() {
                    self.pending_bytes += data.len() - existing.len();
                    *existing = data.to_vec();
                } else {
                    existing[..data.len()].copy_from_slice(data);
                }
            } else {
                self.pending_bytes += data.len();
                self.pending_writes.insert(offset, data.to_vec());
            }
            return Ok(data.len());
        }

        // offset < self.expected_offset: handle overlapping/duplicate NFSv4 page write
        if end <= self.expected_offset {
            let buf_start = self.expected_offset - self.buffer.len() as u64;
            if offset >= buf_start {
                let start_in_buf = (offset - buf_start) as usize;
                self.buffer[start_in_buf..start_in_buf + data.len()].copy_from_slice(data);
                return Ok(data.len());
            }
            return Err(ReelError::NotSupported(format!(
                "random write not supported (expected offset {}, got {})",
                self.expected_offset, offset
            )));
        }

        // Partially overlapping tail extending past expected_offset
        let skip = (self.expected_offset - offset) as usize;
        let buf_start = self.expected_offset - self.buffer.len() as u64;
        if offset < buf_start {
            return Err(ReelError::NotSupported(format!(
                "random write not supported (expected offset {}, got {})",
                self.expected_offset, offset
            )));
        }
        let start_in_buf = (offset - buf_start) as usize;
        self.buffer[start_in_buf..start_in_buf + skip].copy_from_slice(&data[..skip]);
        self.append_sequential(&data[skip..]).await?;
        self.drain_pending().await?;
        Ok(data.len())
    }

    async fn spawn_chunk_upload(&mut self, raw: Bytes) -> Result<()> {
        let permit = self
            .upload_sem
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| ReelError::Io(std::io::Error::other(e)))?;

        let idx = self.next_chunk_index;
        self.next_chunk_index += 1;

        let storage = self.storage.clone();
        let file_id = self.file_id;
        let compression = self.compression;

        self.in_flight.spawn(async move {
            let _permit = permit;
            let payload = match compression {
                Compression::None => raw,
                Compression::Zstd => tokio::task::spawn_blocking(move || {
                    zstd::encode_all(raw.as_ref(), 1)
                        .map(Bytes::from)
                        .map_err(|e| ReelError::Io(std::io::Error::other(e)))
                })
                .await
                .map_err(|e| ReelError::Io(std::io::Error::other(e)))??,
            };
            let key = storage.chunk_key(file_id, idx);
            storage.put_bytes(&key, payload).await
        });

        Ok(())
    }

    async fn fail_and_abort(&mut self, err: ReelError) -> ReelError {
        self.abort().await;
        self.state = SessionState::Failed(err.to_string());
        err
    }

    /// Idempotent flush: uploads remaining buffer, awaits all chunks, and atomically writes `.meta`.
    pub async fn flush(&mut self) -> Result<FileMeta> {
        match &self.state {
            SessionState::Flushed(meta) => return Ok(meta.clone()),
            SessionState::Failed(msg) => {
                return Err(ReelError::Io(std::io::Error::other(format!(
                    "write session already failed: {msg}"
                ))));
            }
            SessionState::Active => {}
        }

        if let Err(e) = self.drain_pending().await {
            return Err(self.fail_and_abort(e).await);
        }
        if !self.pending_writes.is_empty() {
            let err = ReelError::Io(std::io::Error::other(format!(
                "incomplete write with gap at offset {}",
                self.expected_offset
            )));
            return Err(self.fail_and_abort(err).await);
        }

        if !self.buffer.is_empty() {
            let rem = self.buffer.split().freeze();
            if let Err(e) = self.spawn_chunk_upload(rem).await {
                return Err(self.fail_and_abort(e).await);
            }
        }

        while let Some(res) = self.in_flight.join_next().await {
            match res {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    return Err(self.fail_and_abort(e).await);
                }
                Err(e) => {
                    return Err(self
                        .fail_and_abort(ReelError::Io(std::io::Error::other(e)))
                        .await);
                }
            }
        }

        if !self.external_header_buf.is_empty() {
            let rem = self.external_header_buf.split().freeze();
            if let Some(upload) = self.external_header_upload.as_mut() {
                if let Err(e) = upload.put_part(PutPayload::from_bytes(rem)).await {
                    return Err(self.fail_and_abort(ReelError::Storage(e)).await);
                }
            } else {
                let key = self.storage.header_key(self.file_id);
                if let Err(e) = self.storage.put_bytes(&key, rem).await {
                    return Err(self.fail_and_abort(e).await);
                }
            }
        }

        if let Some(mut upload) = self.external_header_upload.take()
            && let Err(e) = upload.complete().await
        {
            return Err(self.fail_and_abort(ReelError::Storage(e)).await);
        }

        let pinned_regions = self
            .extractor
            .take()
            .map(|e| e.finalize())
            .unwrap_or_default();

        let now = now_unix();
        let meta = FileMeta {
            version: META_VERSION,
            file_id: self.file_id,
            total_size: self.expected_offset,
            chunk_size: self.chunk_size,
            compression: self.compression,
            created_at: now,
            modified_at: now,
            pinned_regions,
        };

        // Atomic swap: write new .meta first, then move old file_id to trash/
        if let Err(e) = self.storage.put_meta(&self.rel_path, &meta).await {
            return Err(self.fail_and_abort(e).await);
        }
        if let Some(old_id) = self.replacing_file_id
            && let Err(e) = self.storage.put_trash(old_id, now).await
        {
            tracing::warn!(%old_id, error = %e, "failed to write trash marker for replaced file");
        }

        self.state = SessionState::Flushed(meta.clone());
        Ok(meta)
    }

    pub async fn abort(&mut self) {
        self.in_flight.abort_all();
        if let Some(mut upload) = self.external_header_upload.take() {
            let _ = upload.abort().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mem_storage() -> StorageClient {
        StorageClient::from_store(Arc::new(object_store::memory::InMemory::new()), None, 4)
    }

    #[tokio::test]
    async fn test_flush_failure_prevents_recommit() {
        let storage = mem_storage();
        let mut session = WriteSession::new("video.bin".into(), None, 64, storage.clone());

        session.write(0, b"hello").await.unwrap();
        // Leave a gap at offset 5..10
        session.write(10, b"world").await.unwrap();

        let err1 = session.flush().await;
        assert!(err1.is_err(), "first flush must fail on gap");

        // Subsequent flush (e.g. FUSE release after failed flush) must also fail
        let err2 = session.flush().await;
        assert!(err2.is_err(), "second flush after failure must still fail");

        assert!(
            storage.get_meta("video.bin").await.is_err(),
            "failed session must never commit .meta"
        );
    }

    #[tokio::test]
    async fn test_overlapping_tail_write_updates_buffer_and_rejects_committed() {
        let storage = mem_storage();
        let mut session = WriteSession::new("data.bin".into(), None, 16, storage.clone());

        session.write(0, b"AAAA_BBBB").await.unwrap();
        // Partial overlap within in-memory buffer: [4..12) overwrites "_BBBB" with "CCCCC" and appends "DDD"
        session.write(4, b"CCCCCDDD").await.unwrap();
        assert_eq!(
            session.read_in_memory(0, 12).unwrap().as_ref(),
            b"AAAACCCCCDDD"
        );

        // Advance past 16 bytes so chunk 0 [0..16) is flushed to in_flight
        session.write(12, b"EEEEFFFF").await.unwrap();
        // Partially overlapping write reaching back into committed chunk 0 [0..16) must fail
        let err = session.write(10, b"1234567890").await;
        assert!(
            err.is_err(),
            "overlapping write into committed chunk must fail"
        );
    }
}
