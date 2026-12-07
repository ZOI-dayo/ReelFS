use crate::media::{HEAD_PIN_BYTES, MAX_INLINE_PIN_BYTES};
use crate::storage::{PinnedRegion, PinnedSource};

const MAX_EXTERNAL_MOOV_BYTES: u64 = 128 * 1024 * 1024;

#[derive(Debug)]
enum State {
    ReadingBoxHeader {
        buf: Vec<u8>,
        box_start: u64,
    },
    ReadingExtSize {
        buf: Vec<u8>,
        box_start: u64,
        box_type: [u8; 4],
    },
    Skipping {
        remaining: u64,
    },
    CapturingInlineMoov {
        box_start: u64,
        total_len: u64,
        remaining: u64,
        data: Vec<u8>,
    },
    StreamingExternalMoov {
        box_start: u64,
        total_len: u64,
        remaining: u64,
    },
    Done,
}

pub struct Mp4Extractor {
    offset: u64,
    head_buf: Vec<u8>,
    state: State,
    pinned: Vec<PinnedRegion>,
    external_moov: Option<(u64, u64)>,
}

impl Mp4Extractor {
    pub fn new() -> Self {
        Self {
            offset: 0,
            head_buf: Vec::with_capacity(HEAD_PIN_BYTES),
            state: State::ReadingBoxHeader {
                buf: Vec::with_capacity(8),
                box_start: 0,
            },
            pinned: Vec::new(),
            external_moov: None,
        }
    }

    /// Feed sequential stream bytes. Returns bytes to stream to `chunks/<id>/header` if moov > 10MB.
    pub fn feed(&mut self, data: &[u8]) -> Option<Vec<u8>> {
        if self.head_buf.len() < HEAD_PIN_BYTES {
            let take = (HEAD_PIN_BYTES - self.head_buf.len()).min(data.len());
            self.head_buf.extend_from_slice(&data[..take]);
        }

        let mut ext_out: Option<Vec<u8>> = None;
        let mut pos = 0;

        struct BoxHeaderInfo {
            start: u64,
            total_len: u64,
            hdr_len: u64,
            box_type: [u8; 4],
            hdr_bytes: Vec<u8>,
        }

        while pos < data.len() {
            let mut box_ready: Option<BoxHeaderInfo> = None;

            match &mut self.state {
                State::Done => {
                    self.offset += (data.len() - pos) as u64;
                    break;
                }
                State::Skipping { remaining } => {
                    if *remaining == u64::MAX {
                        self.offset += (data.len() - pos) as u64;
                        break;
                    }
                    let skip = (*remaining).min((data.len() - pos) as u64) as usize;
                    pos += skip;
                    self.offset += skip as u64;
                    *remaining -= skip as u64;
                    if *remaining == 0 {
                        self.state = State::ReadingBoxHeader {
                            buf: Vec::with_capacity(8),
                            box_start: self.offset,
                        };
                    }
                }
                State::CapturingInlineMoov {
                    box_start,
                    total_len,
                    remaining,
                    data: moov_data,
                } => {
                    let take = (*remaining).min((data.len() - pos) as u64) as usize;
                    moov_data.extend_from_slice(&data[pos..pos + take]);
                    pos += take;
                    self.offset += take as u64;
                    *remaining -= take as u64;
                    if *remaining == 0 {
                        let start = *box_start;
                        let len = *total_len;
                        let owned = std::mem::take(moov_data);
                        self.pinned.push(PinnedRegion {
                            offset: start,
                            length: len,
                            source: PinnedSource::Inline(owned),
                        });
                        self.state = State::Done;
                    }
                }
                State::StreamingExternalMoov {
                    box_start,
                    total_len,
                    remaining,
                } => {
                    let take = (*remaining).min((data.len() - pos) as u64) as usize;
                    ext_out
                        .get_or_insert_with(Vec::new)
                        .extend_from_slice(&data[pos..pos + take]);
                    pos += take;
                    self.offset += take as u64;
                    *remaining -= take as u64;
                    if *remaining == 0 {
                        self.external_moov = Some((*box_start, *total_len));
                        self.state = State::Done;
                    }
                }
                State::ReadingBoxHeader { buf, box_start } => {
                    let need = 8 - buf.len();
                    let take = need.min(data.len() - pos);
                    buf.extend_from_slice(&data[pos..pos + take]);
                    pos += take;
                    self.offset += take as u64;
                    if buf.len() == 8 {
                        let size32 = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as u64;
                        let box_type = [buf[4], buf[5], buf[6], buf[7]];
                        let start = *box_start;

                        if size32 == 1 {
                            let mut hdr = Vec::with_capacity(16);
                            hdr.extend_from_slice(buf);
                            self.state = State::ReadingExtSize {
                                buf: hdr,
                                box_start: start,
                                box_type,
                            };
                        } else if size32 == 0 {
                            self.state = State::Skipping {
                                remaining: u64::MAX,
                            };
                        } else if size32 < 8 {
                            // Malformed box size; stop parsing further boxes safely
                            self.state = State::Done;
                        } else {
                            box_ready = Some(BoxHeaderInfo {
                                start,
                                total_len: size32,
                                hdr_len: 8,
                                box_type,
                                hdr_bytes: buf.clone(),
                            });
                        }
                    }
                }
                State::ReadingExtSize {
                    buf,
                    box_start,
                    box_type,
                } => {
                    let need = 16 - buf.len();
                    let take = need.min(data.len() - pos);
                    buf.extend_from_slice(&data[pos..pos + take]);
                    pos += take;
                    self.offset += take as u64;
                    if buf.len() == 16 {
                        let size64 = u64::from_be_bytes([
                            buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
                        ]);
                        let start = *box_start;
                        let btype = *box_type;
                        if size64 < 16 {
                            self.state = State::Done;
                        } else {
                            box_ready = Some(BoxHeaderInfo {
                                start,
                                total_len: size64,
                                hdr_len: 16,
                                box_type: btype,
                                hdr_bytes: buf.clone(),
                            });
                        }
                    }
                }
            }

            if let Some(info) = box_ready {
                self.transition_to_box(
                    info.start,
                    info.total_len,
                    info.hdr_len,
                    info.box_type,
                    info.hdr_bytes,
                    &mut ext_out,
                );
            }
        }

        ext_out
    }

    fn transition_to_box(
        &mut self,
        box_start: u64,
        total_len: u64,
        header_len: u64,
        box_type: [u8; 4],
        header_bytes: Vec<u8>,
        ext_out: &mut Option<Vec<u8>>,
    ) {
        let remaining = total_len - header_len;
        if &box_type == b"moov" {
            if total_len <= MAX_INLINE_PIN_BYTES {
                if remaining == 0 {
                    self.pinned.push(PinnedRegion {
                        offset: box_start,
                        length: total_len,
                        source: PinnedSource::Inline(header_bytes),
                    });
                    self.state = State::ReadingBoxHeader {
                        buf: Vec::with_capacity(8),
                        box_start: self.offset,
                    };
                } else {
                    let mut moov_data = Vec::with_capacity((total_len as usize).min(256 * 1024));
                    moov_data.extend_from_slice(&header_bytes);
                    self.state = State::CapturingInlineMoov {
                        box_start,
                        total_len,
                        remaining,
                        data: moov_data,
                    };
                }
            } else if total_len <= MAX_EXTERNAL_MOOV_BYTES {
                ext_out
                    .get_or_insert_with(Vec::new)
                    .extend_from_slice(&header_bytes);
                if remaining == 0 {
                    self.external_moov = Some((box_start, total_len));
                    self.state = State::Done;
                } else {
                    self.state = State::StreamingExternalMoov {
                        box_start,
                        total_len,
                        remaining,
                    };
                }
            } else {
                // Unusually large moov (> 128 MiB): skip external header upload to bound memory/storage
                self.state = State::Done;
            }
        } else if remaining == 0 {
            self.state = State::ReadingBoxHeader {
                buf: Vec::with_capacity(8),
                box_start: self.offset,
            };
        } else {
            self.state = State::Skipping { remaining };
        }
    }

    pub fn finalize(mut self) -> Vec<PinnedRegion> {
        if !self.head_buf.is_empty() {
            let len = self.head_buf.len() as u64;
            self.pinned.push(PinnedRegion {
                offset: 0,
                length: len,
                source: PinnedSource::Inline(self.head_buf),
            });
        }
        if let Some((offset, length)) = self.external_moov {
            self.pinned.push(PinnedRegion {
                offset,
                length,
                source: PinnedSource::ExternalHeader,
            });
        }
        self.pinned
    }
}

impl Default for Mp4Extractor {
    fn default() -> Self {
        Self::new()
    }
}
