use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};
use tokio_util::sync::CancellationToken;

use crate::core::cache::CacheManager;
use crate::error::Result;
use crate::storage::{FileMeta, StorageClient};

const SEQUENTIAL_STREAK_THRESHOLD: u32 = 2;
const PREFETCH_AHEAD_CHUNKS: u32 = 6;
const SMALL_FORWARD_SKIP_TOLERANCE: u64 = 64 * 1024;

pub struct ReadSession {
    meta: Arc<FileMeta>,
    state: Mutex<ReaderState>,
}

struct ReaderState {
    last_end_offset: Option<u64>,
    sequential_streak: u32,
    playback_mode: bool,
    prefetched_up_to: Option<u32>,
    prefetch_token: CancellationToken,
}

impl ReadSession {
    pub fn new(meta: Arc<FileMeta>) -> Self {
        Self {
            meta,
            state: Mutex::new(ReaderState {
                last_end_offset: None,
                sequential_streak: 0,
                playback_mode: false,
                prefetched_up_to: None,
                prefetch_token: CancellationToken::new(),
            }),
        }
    }

    pub fn meta(&self) -> &FileMeta {
        &self.meta
    }

    pub fn cancel_prefetch(&self) {
        if let Ok(state) = self.state.lock() {
            state.prefetch_token.cancel();
        }
    }

    pub async fn read(
        &self,
        storage: &StorageClient,
        cache: &Arc<CacheManager>,
        offset: u64,
        size: usize,
    ) -> Result<Bytes> {
        if offset >= self.meta.total_size || size == 0 {
            return Ok(Bytes::new());
        }

        let read_len = ((self.meta.total_size - offset) as usize).min(size);

        // 1. Fast path: pinned regions (headers / moov / head)
        if let Some(pinned) = cache.read_pinned(self.meta.file_id, offset, read_len).await {
            return Ok(pinned);
        }

        let chunk_size = self.meta.chunk_size.max(1) as u64;
        let start_chunk = (offset / chunk_size) as u32;
        let end_chunk = ((offset + read_len as u64 - 1) / chunk_size) as u32;
        let total_chunks = self.meta.total_size.div_ceil(chunk_size) as u32;

        // 2. Update sequential / seek / prefetch state
        let mut to_prefetch: Vec<u32> = Vec::new();
        let mut prefetch_token_for_spawn: Option<CancellationToken> = None;

        {
            let mut st = self.state.lock().map_err(|_| {
                crate::error::ReelError::Io(std::io::Error::other("reader lock poisoned"))
            })?;
            if let Some(prev_end) = st.last_end_offset {
                let is_seq =
                    offset >= prev_end && (offset - prev_end) <= SMALL_FORWARD_SKIP_TOLERANCE;
                if is_seq {
                    st.sequential_streak = st.sequential_streak.saturating_add(1);
                    if st.sequential_streak >= SEQUENTIAL_STREAK_THRESHOLD {
                        st.playback_mode = true;
                    }
                } else {
                    let is_big_jump = offset < prev_end || (offset - prev_end) > 2 * chunk_size;
                    if is_big_jump {
                        if !cache.has_cached_chunk(self.meta.file_id, start_chunk) {
                            st.prefetch_token.cancel();
                            st.prefetch_token = CancellationToken::new();
                            st.playback_mode = false;
                        }
                        st.sequential_streak = 0;
                        st.prefetched_up_to = None;
                    } else {
                        st.sequential_streak = 1;
                    }
                }
            } else {
                st.sequential_streak = 1;
            }
            st.last_end_offset = Some(offset + read_len as u64);

            if st.playback_mode && end_chunk + 1 < total_chunks {
                let target_end = (end_chunk + PREFETCH_AHEAD_CHUNKS).min(total_chunks - 1);
                let first_new = st
                    .prefetched_up_to
                    .map(|p| p + 1)
                    .unwrap_or(end_chunk + 1)
                    .max(end_chunk + 1);
                if first_new <= target_end {
                    for idx in first_new..=target_end {
                        if !cache.has_cached_chunk(self.meta.file_id, idx) {
                            to_prefetch.push(idx);
                        }
                    }
                    st.prefetched_up_to = Some(target_end);
                    if !to_prefetch.is_empty() {
                        prefetch_token_for_spawn = Some(st.prefetch_token.child_token());
                    }
                }
            }
        }

        // 3. Spawn background prefetch tasks if needed
        if let Some(token) = prefetch_token_for_spawn {
            let file_id = self.meta.file_id;
            let compression = self.meta.compression;
            let cs = self.meta.chunk_size;
            for idx in to_prefetch {
                let st_clone = storage.clone();
                let cache_clone = Arc::clone(cache);
                let tok = token.clone();
                tokio::spawn(async move {
                    tokio::select! {
                        _ = tok.cancelled() => {}
                        res = cache_clone.get_or_fetch_chunk(&st_clone, file_id, idx, compression, cs) => {
                            if let Err(e) = res {
                                tracing::debug!(%file_id, chunk = idx, error = %e, "prefetch failed");
                            }
                        }
                    }
                });
            }
        }

        // 4. Fetch required chunk(s)
        if start_chunk == end_chunk {
            let chunk = cache
                .get_or_fetch_chunk(
                    storage,
                    self.meta.file_id,
                    start_chunk,
                    self.meta.compression,
                    self.meta.chunk_size,
                )
                .await?;
            let in_chunk_off = (offset % chunk_size) as usize;
            if in_chunk_off >= chunk.len() {
                return Ok(Bytes::new());
            }
            let avail = chunk.len() - in_chunk_off;
            let take = avail.min(read_len);
            return Ok(chunk.slice(in_chunk_off..in_chunk_off + take));
        }

        let chunks = futures::future::try_join_all((start_chunk..=end_chunk).map(|idx| {
            cache.get_or_fetch_chunk(
                storage,
                self.meta.file_id,
                idx,
                self.meta.compression,
                self.meta.chunk_size,
            )
        }))
        .await?;

        let mut out = BytesMut::with_capacity(read_len);
        let mut cur_offset = offset;
        let mut remaining = read_len;

        for chunk in chunks {
            let in_chunk_off = (cur_offset % chunk_size) as usize;
            if in_chunk_off >= chunk.len() {
                break;
            }
            let avail = chunk.len() - in_chunk_off;
            let take = avail.min(remaining);
            if take == 0 {
                break;
            }
            out.extend_from_slice(&chunk[in_chunk_off..in_chunk_off + take]);
            cur_offset += take as u64;
            remaining -= take;
            if remaining == 0 {
                break;
            }
        }

        Ok(out.freeze())
    }
}

impl Drop for ReadSession {
    fn drop(&mut self) {
        if let Ok(st) = self.state.lock() {
            st.prefetch_token.cancel();
        }
    }
}
