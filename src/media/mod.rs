pub mod mp4;
pub mod wav;

use crate::storage::{Compression, PinnedRegion, PinnedSource};

pub const HEAD_PIN_BYTES: usize = 16 * 1024; // 16 KiB default head pin
pub const CONTAINER_HEAD_PIN_BYTES: usize = 64 * 1024; // 64 KiB for MKV/WebM/AVI/TS headers
pub const MAX_INLINE_PIN_BYTES: u64 = 10 * 1024 * 1024; // 10 MiB threshold for external header

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaKind {
    Mp4,
    Wav,
    HeadPin {
        compression: Compression,
        head_bytes: usize,
    },
    Other,
}

pub fn detect_kind_by_extension(path: &str) -> MediaKind {
    let ext = std::path::Path::new(path)
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        // ISO BMFF (video & audio)
        "mp4" | "m4v" | "mov" | "m4a" | "3gp" | "3g2" => MediaKind::Mp4,
        // Uncompressed RIFF/WAVE
        "wav" | "wave" => MediaKind::Wav,
        // Container video formats (EBML / RIFF / MPEG-TS / FLV)
        "mkv" | "webm" | "mka" | "avi" | "flv" | "ts" | "m2ts" => MediaKind::HeadPin {
            compression: Compression::None,
            head_bytes: CONTAINER_HEAD_PIN_BYTES,
        },
        // Compressed / lossless audio
        "flac" | "mp3" | "aac" | "ogg" | "opus" | "wma" => MediaKind::HeadPin {
            compression: Compression::None,
            head_bytes: HEAD_PIN_BYTES,
        },
        // Compressed images (instant EXIF/dimension/preview)
        "jpg" | "jpeg" | "png" | "webp" | "gif" | "avif" | "heic" | "heif" | "tiff" | "tif"
        | "svg" => MediaKind::HeadPin {
            compression: Compression::None,
            head_bytes: HEAD_PIN_BYTES,
        },
        // Uncompressed audio / images -> zstd compression + head pin
        "aiff" | "aif" | "bmp" | "tga" | "ppm" => MediaKind::HeadPin {
            compression: Compression::Zstd,
            head_bytes: HEAD_PIN_BYTES,
        },
        _ => MediaKind::Other,
    }
}

/// Returns true for OS-specific metadata/junk files that should not be written to S3.
pub fn is_os_junk_name(name: &str) -> bool {
    if name.starts_with("._") {
        return true;
    }
    matches!(
        name,
        ".DS_Store" | ".Spotlight-V100" | ".Trashes" | ".fseventsd" | ".TemporaryItems"
    ) || name.eq_ignore_ascii_case("Thumbs.db")
        || name.eq_ignore_ascii_case("desktop.ini")
}

pub struct HeadPinExtractor {
    buf: Vec<u8>,
    max_bytes: usize,
    compression: Compression,
}

impl HeadPinExtractor {
    pub fn new(max_bytes: usize, compression: Compression) -> Self {
        Self {
            buf: Vec::with_capacity(max_bytes.min(HEAD_PIN_BYTES)),
            max_bytes,
            compression,
        }
    }

    pub fn feed(&mut self, data: &[u8]) {
        if self.buf.len() < self.max_bytes {
            let take = (self.max_bytes - self.buf.len()).min(data.len());
            self.buf.extend_from_slice(&data[..take]);
        }
    }

    pub fn finalize(self) -> Vec<PinnedRegion> {
        if self.buf.is_empty() {
            return Vec::new();
        }
        let len = self.buf.len() as u64;
        vec![PinnedRegion {
            offset: 0,
            length: len,
            source: PinnedSource::Inline(self.buf),
        }]
    }
}

pub enum StreamExtractor {
    Mp4(mp4::Mp4Extractor),
    Wav(wav::WavExtractor),
    HeadPin(HeadPinExtractor),
    Other,
}

impl StreamExtractor {
    pub fn for_kind(kind: MediaKind) -> Self {
        match kind {
            MediaKind::Mp4 => Self::Mp4(mp4::Mp4Extractor::new()),
            MediaKind::Wav => Self::Wav(wav::WavExtractor::new()),
            MediaKind::HeadPin {
                compression,
                head_bytes,
            } => Self::HeadPin(HeadPinExtractor::new(head_bytes, compression)),
            MediaKind::Other => Self::Other,
        }
    }

    pub fn compression(&self) -> Compression {
        match self {
            Self::Wav(_) => Compression::Zstd,
            Self::HeadPin(h) => h.compression,
            Self::Mp4(_) | Self::Other => Compression::None,
        }
    }

    /// Feed sequential bytes from the stream.
    /// Returns any bytes that belong to an external (>10MB) header to be uploaded to `chunks/<id>/header`.
    pub fn feed(&mut self, data: &[u8]) -> Option<Vec<u8>> {
        match self {
            Self::Mp4(m) => m.feed(data),
            Self::Wav(w) => {
                w.feed(data);
                None
            }
            Self::HeadPin(h) => {
                h.feed(data);
                None
            }
            Self::Other => None,
        }
    }

    pub fn finalize(self) -> Vec<PinnedRegion> {
        let regions = match self {
            Self::Mp4(m) => m.finalize(),
            Self::Wav(w) => w.finalize(),
            Self::HeadPin(h) => h.finalize(),
            Self::Other => Vec::new(),
        };
        merge_inline_regions(regions)
    }
}

/// Merge overlapping or adjacent `Inline` pinned regions so lookups are clean and minimal.
pub fn merge_inline_regions(mut regions: Vec<PinnedRegion>) -> Vec<PinnedRegion> {
    if regions.len() <= 1 {
        return regions;
    }
    regions.sort_by_key(|r| r.offset);

    let mut out: Vec<PinnedRegion> = Vec::with_capacity(regions.len());
    for reg in regions {
        if let Some(last) = out.last_mut() {
            if let (PinnedSource::Inline(last_data), PinnedSource::Inline(cur_data)) =
                (&mut last.source, &reg.source)
            {
                let last_end = last.offset + last.length;
                if reg.offset <= last_end {
                    let cur_end = reg.offset + reg.length;
                    if cur_end > last_end {
                        let overlap = (last_end - reg.offset) as usize;
                        last_data.extend_from_slice(&cur_data[overlap..]);
                        last.length = cur_end - last.offset;
                    }
                    continue;
                }
            }
        }
        out.push(reg);
    }
    out
}
