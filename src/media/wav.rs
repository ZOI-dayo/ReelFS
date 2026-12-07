use crate::media::HEAD_PIN_BYTES;
use crate::storage::{PinnedRegion, PinnedSource};

const MAX_WAV_HEADER_BYTES: usize = 1024 * 1024; // 1 MiB safety cap

pub struct WavExtractor {
    buf: Vec<u8>,
    parse_pos: usize,
    header_len: Option<usize>,
    done: bool,
}

impl WavExtractor {
    pub fn new() -> Self {
        Self {
            buf: Vec::with_capacity(HEAD_PIN_BYTES),
            parse_pos: 12,
            header_len: None,
            done: false,
        }
    }

    pub fn feed(&mut self, data: &[u8]) {
        if self.done {
            return;
        }
        let room = MAX_WAV_HEADER_BYTES.saturating_sub(self.buf.len());
        let take = room.min(data.len());
        self.buf.extend_from_slice(&data[..take]);

        if self.buf.len() >= 12 {
            if &self.buf[0..4] != b"RIFF" || &self.buf[8..12] != b"WAVE" {
                self.done = true;
                return;
            }
            while self.parse_pos + 8 <= self.buf.len() {
                let pos = self.parse_pos;
                let chunk_id = &self.buf[pos..pos + 4];
                let chunk_size = u32::from_le_bytes([
                    self.buf[pos + 4],
                    self.buf[pos + 5],
                    self.buf[pos + 6],
                    self.buf[pos + 7],
                ]) as usize;
                let payload_start = pos + 8;
                if chunk_id == b"data" {
                    // Pin at least up to data payload start (and up to HEAD_PIN_BYTES if already buffered)
                    let pin_end = payload_start.max(self.buf.len().min(HEAD_PIN_BYTES));
                    self.header_len = Some(pin_end);
                    self.done = true;
                    return;
                }
                // RIFF chunks are word-aligned (padded to even byte boundary)
                let padded_size = chunk_size + (chunk_size % 2);
                self.parse_pos = match payload_start.checked_add(padded_size) {
                    Some(next) => next,
                    None => {
                        self.done = true;
                        return;
                    }
                };
            }
        }

        if self.buf.len() >= MAX_WAV_HEADER_BYTES {
            self.done = true;
        }
    }

    pub fn finalize(mut self) -> Vec<PinnedRegion> {
        let len = self
            .header_len
            .unwrap_or_else(|| self.buf.len().min(HEAD_PIN_BYTES));
        if len == 0 {
            return Vec::new();
        }
        self.buf.truncate(len);
        vec![PinnedRegion {
            offset: 0,
            length: len as u64,
            source: PinnedSource::Inline(self.buf),
        }]
    }
}

impl Default for WavExtractor {
    fn default() -> Self {
        Self::new()
    }
}
