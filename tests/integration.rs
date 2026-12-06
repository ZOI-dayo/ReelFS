use std::sync::Arc;
use std::time::Duration;

use object_store::ObjectStore;
use object_store::memory::InMemory;
use reelfs::core::vfs::ReelVfs;
use reelfs::error::ReelError;
use reelfs::fs::{OpenFlags, ROOT_INO, VirtualMediaFs};
use reelfs::media::{MediaKind, detect_kind_by_extension, is_os_junk_name};
use reelfs::storage::gc::{GcOptions, run_gc};
use reelfs::storage::{Compression, PinnedSource, StorageClient};

fn make_test_vfs(chunk_size: u32) -> (Arc<InMemory>, StorageClient, ReelVfs) {
    let mem = Arc::new(InMemory::new());
    let storage = StorageClient::from_store(mem.clone(), None, 8);
    let vfs = ReelVfs::new(
        storage.clone(),
        32 * 1024 * 1024,
        Some(chunk_size),
        Duration::from_secs(0),
    );
    (mem, storage, vfs)
}

fn build_synthetic_mp4_moov_at_end(mdat_payload_len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    // ftyp box (20 bytes)
    out.extend_from_slice(&20u32.to_be_bytes());
    out.extend_from_slice(b"ftypisom");
    out.extend_from_slice(&[0u8; 8]);

    // mdat box
    let mdat_len = (8 + mdat_payload_len) as u32;
    out.extend_from_slice(&mdat_len.to_be_bytes());
    out.extend_from_slice(b"mdat");
    out.extend(std::iter::repeat_n(0xABu8, mdat_payload_len));

    // moov box at the end (64 bytes)
    let moov_len = 64u32;
    out.extend_from_slice(&moov_len.to_be_bytes());
    out.extend_from_slice(b"moov");
    out.extend(std::iter::repeat_n(0xCDu8, (moov_len - 8) as usize));
    out
}

fn build_synthetic_wav(pcm_len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let total_riff_size = (36 + pcm_len) as u32;
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&total_riff_size.to_le_bytes());
    out.extend_from_slice(b"WAVE");
    out.extend_from_slice(b"fmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&[1, 0, 2, 0]); // PCM stereo
    out.extend_from_slice(&44100u32.to_le_bytes());
    out.extend_from_slice(&176400u32.to_le_bytes());
    out.extend_from_slice(&[4, 0, 16, 0]);
    out.extend_from_slice(b"data");
    out.extend_from_slice(&(pcm_len as u32).to_le_bytes());
    // Highly compressible repetitive PCM pattern
    out.extend(std::iter::repeat_n(0x11u8, pcm_len));
    out
}

#[test]
fn test_media_extension_and_os_junk_detection() {
    assert_eq!(detect_kind_by_extension("movies/test.MP4"), MediaKind::Mp4);
    assert_eq!(detect_kind_by_extension("audio/track.wav"), MediaKind::Wav);
    assert_eq!(
        detect_kind_by_extension("movies/clip.mkv"),
        MediaKind::HeadPin {
            compression: Compression::None,
            head_bytes: 64 * 1024,
        }
    );
    assert_eq!(
        detect_kind_by_extension("audio/song.flac"),
        MediaKind::HeadPin {
            compression: Compression::None,
            head_bytes: 16 * 1024,
        }
    );
    assert_eq!(
        detect_kind_by_extension("images/photo.png"),
        MediaKind::HeadPin {
            compression: Compression::None,
            head_bytes: 16 * 1024,
        }
    );
    assert_eq!(
        detect_kind_by_extension("images/raw.bmp"),
        MediaKind::HeadPin {
            compression: Compression::Zstd,
            head_bytes: 16 * 1024,
        }
    );
    assert_eq!(detect_kind_by_extension("subs/en.srt"), MediaKind::Other);
    assert_eq!(detect_kind_by_extension("wav"), MediaKind::Other);
    assert_eq!(detect_kind_by_extension("movies/mp4"), MediaKind::Other);

    assert!(is_os_junk_name(".DS_Store"));
    assert!(is_os_junk_name("._sample.mp4"));
    assert!(is_os_junk_name("Thumbs.db"));
    assert!(is_os_junk_name("desktop.ini"));
    assert!(!is_os_junk_name("sample.mp4"));
    assert!(!is_os_junk_name("subtitles.srt"));
}

#[tokio::test]
async fn test_mp4_write_pinning_and_streaming_read_seek() {
    let (_mem, storage, vfs) = make_test_vfs(64 * 1024); // 64 KiB chunks for test
    let mp4 = build_synthetic_mp4_moov_at_end(200 * 1024); // ~200 KiB total

    let flags_w = OpenFlags {
        read: false,
        write: true,
        truncate: false,
        exclusive: true,
        append: false,
    };
    let (attr, fh) = vfs.create(ROOT_INO, "movie.mp4", flags_w).await.unwrap();

    // Stream write in 32 KiB pieces
    let mut offset = 0u64;
    for chunk in mp4.chunks(32 * 1024) {
        let n = vfs.write(attr.ino, fh, offset, chunk).await.unwrap();
        assert_eq!(n, chunk.len());
        offset += n as u64;
    }

    // Random write should fail with NotSupported
    let err = vfs.write(attr.ino, fh, 0, b"bad").await.unwrap_err();
    assert!(matches!(err, ReelError::NotSupported(_)));

    vfs.flush(attr.ino, fh).await.unwrap();
    vfs.release(attr.ino, fh).await.unwrap();

    // Verify FileMeta has both head pin and moov pin
    let meta = storage.get_meta("movie.mp4").await.unwrap();
    assert_eq!(meta.total_size, mp4.len() as u64);
    assert_eq!(meta.compression, Compression::None);
    assert!(meta.pinned_regions.len() >= 2);
    let moov_offset = (mp4.len() - 64) as u64;
    assert!(meta.pinned_regions.iter().any(|r| {
        r.offset == moov_offset && r.length == 64 && matches!(r.source, PinnedSource::Inline(_))
    }));

    // Read back via VFS (head, moov at end, sequential playback, and seek)
    let fh_r = vfs
        .open(
            attr.ino,
            OpenFlags {
                read: true,
                write: false,
                truncate: false,
                exclusive: false,
                append: false,
            },
        )
        .await
        .unwrap();

    // Read moov at end (pinned)
    let moov_read = vfs.read(attr.ino, fh_r, moov_offset, 64).await.unwrap();
    assert_eq!(&moov_read[..], &mp4[mp4.len() - 64..]);

    // Sequential read across entire file
    let mut reconstructed = Vec::new();
    let mut r_off = 0u64;
    while r_off < mp4.len() as u64 {
        let part = vfs.read(attr.ino, fh_r, r_off, 16 * 1024).await.unwrap();
        assert!(!part.is_empty());
        reconstructed.extend_from_slice(&part);
        r_off += part.len() as u64;
    }
    assert_eq!(reconstructed, mp4);

    // Seek backwards
    let seek_data = vfs.read(attr.ino, fh_r, 4096, 1024).await.unwrap();
    assert_eq!(&seek_data[..], &mp4[4096..5120]);

    vfs.release(attr.ino, fh_r).await.unwrap();
}

#[tokio::test]
async fn test_wav_zstd_compression_and_read() {
    let (mem, storage, vfs) = make_test_vfs(64 * 1024);
    let wav = build_synthetic_wav(128 * 1024);

    let (attr, fh) = vfs
        .create(
            ROOT_INO,
            "audio.wav",
            OpenFlags {
                read: false,
                write: true,
                truncate: false,
                exclusive: true,
                append: false,
            },
        )
        .await
        .unwrap();
    vfs.write(attr.ino, fh, 0, &wav).await.unwrap();
    vfs.flush(attr.ino, fh).await.unwrap();
    vfs.release(attr.ino, fh).await.unwrap();

    let meta = storage.get_meta("audio.wav").await.unwrap();
    assert_eq!(meta.compression, Compression::Zstd);

    // Verify stored chunk 0 is actually compressed (< 64 KiB)
    let stored_chunk0 = mem
        .get(&storage.chunk_key(meta.file_id, 0))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(stored_chunk0.len() < 4096);

    // Read back and verify exact match
    let fh_r = vfs
        .open(
            attr.ino,
            OpenFlags {
                read: true,
                write: false,
                truncate: false,
                exclusive: false,
                append: false,
            },
        )
        .await
        .unwrap();
    let mut got = Vec::new();
    let mut off = 0u64;
    while off < wav.len() as u64 {
        let buf = vfs.read(attr.ino, fh_r, off, 32 * 1024).await.unwrap();
        got.extend_from_slice(&buf);
        off += buf.len() as u64;
    }
    assert_eq!(got, wav);
}

#[tokio::test]
async fn test_os_junk_rejected_and_other_files_allowed() {
    let (_mem, _storage, vfs) = make_test_vfs(64 * 1024);

    let junk_err = vfs
        .create(
            ROOT_INO,
            ".DS_Store",
            OpenFlags {
                read: false,
                write: true,
                truncate: false,
                exclusive: true,
                append: false,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(junk_err, ReelError::PermissionDenied(_)));

    let apple_double_err = vfs
        .create(
            ROOT_INO,
            "._movie.mp4",
            OpenFlags {
                read: false,
                write: true,
                truncate: false,
                exclusive: true,
                append: false,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(apple_double_err, ReelError::PermissionDenied(_)));

    // Normal non-media file (.srt) is allowed
    let (attr, fh) = vfs
        .create(
            ROOT_INO,
            "subs.srt",
            OpenFlags {
                read: false,
                write: true,
                truncate: false,
                exclusive: true,
                append: false,
            },
        )
        .await
        .unwrap();
    vfs.write(
        attr.ino,
        fh,
        0,
        b"1\n00:00:01,000 --> 00:00:02,000\nHello\n",
    )
    .await
    .unwrap();
    vfs.flush(attr.ino, fh).await.unwrap();
    vfs.release(attr.ino, fh).await.unwrap();
}

#[tokio::test]
async fn test_directories_rename_atomic_overwrite_and_gc() {
    let (_mem, storage, vfs) = make_test_vfs(64 * 1024);

    // mkdir & rmdir
    let dir = vfs.mkdir(ROOT_INO, "movies").await.unwrap();
    let (f_attr, fh) = vfs
        .create(
            dir.ino,
            "clip.mp4",
            OpenFlags {
                read: false,
                write: true,
                truncate: false,
                exclusive: true,
                append: false,
            },
        )
        .await
        .unwrap();
    vfs.write(f_attr.ino, fh, 0, b"hello-v1").await.unwrap();
    vfs.flush(f_attr.ino, fh).await.unwrap();
    vfs.release(f_attr.ino, fh).await.unwrap();

    let v1_id = storage.get_meta("movies/clip.mp4").await.unwrap().file_id;

    // rmdir on non-empty dir must fail
    let err = vfs.rmdir(ROOT_INO, "movies").await.unwrap_err();
    assert!(matches!(err, ReelError::DirectoryNotEmpty(_)));

    // Rename directory movies -> films
    vfs.rename(ROOT_INO, "movies", ROOT_INO, "films")
        .await
        .unwrap();
    let films_attr = vfs.lookup(ROOT_INO, "films").await.unwrap();
    let clip_attr = vfs.lookup(films_attr.ino, "clip.mp4").await.unwrap();
    assert_eq!(clip_attr.size, 8);

    // Atomic overwrite (O_TRUNC)
    let fh_ow = vfs
        .open(
            clip_attr.ino,
            OpenFlags {
                read: false,
                write: true,
                truncate: true,
                exclusive: false,
                append: false,
            },
        )
        .await
        .unwrap();
    vfs.write(clip_attr.ino, fh_ow, 0, b"hello-v2-longer")
        .await
        .unwrap();
    vfs.flush(clip_attr.ino, fh_ow).await.unwrap();
    vfs.release(clip_attr.ino, fh_ow).await.unwrap();

    let v2_id = storage.get_meta("films/clip.mp4").await.unwrap().file_id;
    assert_ne!(v1_id, v2_id);

    // GC with 24h grace period should NOT delete v1 yet
    let report_early = run_gc(&storage, &GcOptions::default()).await.unwrap();
    assert_eq!(report_early.deleted_trashed_files, 0);

    // GC with 0s grace period SHOULD delete v1 chunks and trash marker, keeping v2
    let report_now = run_gc(
        &storage,
        &GcOptions {
            grace_period_secs: 0,
            dry_run: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(report_now.deleted_trashed_files, 1);
    assert!(storage.get_meta("films/clip.mp4").await.is_ok());

    // Unlink and rmdir
    vfs.unlink(films_attr.ino, "clip.mp4").await.unwrap();
    vfs.rmdir(ROOT_INO, "films").await.unwrap();
}

#[tokio::test]
async fn test_mp4_large_moov_external_header() {
    let (mem, storage, vfs) = make_test_vfs(1024 * 1024); // 1 MiB chunks

    // Build MP4 with a 10.5 MiB moov atom (> 10 MiB threshold)
    let mut mp4 = Vec::new();
    mp4.extend_from_slice(&20u32.to_be_bytes());
    mp4.extend_from_slice(b"ftypisom");
    mp4.extend_from_slice(&[0u8; 8]);

    let mdat_payload_len = 64 * 1024usize;
    mp4.extend_from_slice(&((8 + mdat_payload_len) as u32).to_be_bytes());
    mp4.extend_from_slice(b"mdat");
    mp4.extend(std::iter::repeat_n(0x12u8, mdat_payload_len));

    let moov_start = mp4.len() as u64;
    let moov_len = 10 * 1024 * 1024 + 512 * 1024; // 10.5 MiB
    mp4.extend_from_slice(&(moov_len as u32).to_be_bytes());
    mp4.extend_from_slice(b"moov");
    mp4.extend(std::iter::repeat_n(0x55u8, moov_len - 8));

    let (attr, fh) = vfs
        .create(
            ROOT_INO,
            "huge_moov.mp4",
            OpenFlags {
                read: false,
                write: true,
                truncate: false,
                exclusive: true,
                append: false,
            },
        )
        .await
        .unwrap();

    let mut off = 0u64;
    for part in mp4.chunks(512 * 1024) {
        let n = vfs.write(attr.ino, fh, off, part).await.unwrap();
        off += n as u64;
    }
    vfs.flush(attr.ino, fh).await.unwrap();
    vfs.release(attr.ino, fh).await.unwrap();

    let meta = storage.get_meta("huge_moov.mp4").await.unwrap();
    assert!(meta.pinned_regions.iter().any(|r| {
        r.offset == moov_start
            && r.length == moov_len as u64
            && matches!(r.source, PinnedSource::ExternalHeader)
    }));

    // Verify chunks/<file_id>/header exists in storage
    let hdr_bytes = mem
        .get(&storage.header_key(meta.file_id))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(hdr_bytes.len(), moov_len);

    // Read from the ExternalHeader region via VFS
    let fh_r = vfs
        .open(
            attr.ino,
            OpenFlags {
                read: true,
                write: false,
                truncate: false,
                exclusive: false,
                append: false,
            },
        )
        .await
        .unwrap();
    let sample = vfs
        .read(attr.ino, fh_r, moov_start + 1024, 4096)
        .await
        .unwrap();
    assert_eq!(sample.len(), 4096);
    assert!(sample.iter().all(|&b| b == 0x55));
    vfs.release(attr.ino, fh_r).await.unwrap();
}

#[tokio::test]
async fn test_out_of_order_writes_reordered() {
    let (_mem, _storage, vfs) = make_test_vfs(64 * 1024);
    let data: Vec<u8> = (0..150_000).map(|i| (i % 251) as u8).collect();

    let (attr, fh) = vfs
        .create(
            ROOT_INO,
            "ooo.mp4",
            OpenFlags {
                read: false,
                write: true,
                truncate: false,
                exclusive: true,
                append: false,
            },
        )
        .await
        .unwrap();

    // Write chunks out of order (chunk 2, chunk 0, chunk 1)
    vfs.write(attr.ino, fh, 100_000, &data[100_000..])
        .await
        .unwrap();
    vfs.write(attr.ino, fh, 0, &data[..50_000]).await.unwrap();
    vfs.write(attr.ino, fh, 50_000, &data[50_000..100_000])
        .await
        .unwrap();

    vfs.flush(attr.ino, fh).await.unwrap();
    vfs.release(attr.ino, fh).await.unwrap();

    let fh_r = vfs
        .open(
            attr.ino,
            OpenFlags {
                read: true,
                write: false,
                truncate: false,
                exclusive: false,
                append: false,
            },
        )
        .await
        .unwrap();
    let mut got = Vec::new();
    let mut off = 0u64;
    while off < data.len() as u64 {
        let part = vfs.read(attr.ino, fh_r, off, 32 * 1024).await.unwrap();
        got.extend_from_slice(&part);
        off += part.len() as u64;
    }
    assert_eq!(got, data);
    vfs.release(attr.ino, fh_r).await.unwrap();
}

#[tokio::test]
async fn test_utf8_filename_and_read_on_write_handle() {
    let (_mem, _storage, vfs) = make_test_vfs(64 * 1024);
    let (attr, fh) = vfs
        .create(
            ROOT_INO,
            "25班.mp4",
            OpenFlags {
                read: false,
                write: true,
                truncate: false,
                exclusive: true,
                append: false,
            },
        )
        .await
        .unwrap();

    vfs.write(attr.ino, fh, 0, b"hello-utf8-data")
        .await
        .unwrap();
    // Reading from open write handle must succeed (FUSE-T / NFSv4 behavior)
    let peek = vfs.read(attr.ino, fh, 0, 15).await.unwrap();
    assert_eq!(&peek[..], b"hello-utf8-data");

    vfs.flush(attr.ino, fh).await.unwrap();
    vfs.release(attr.ino, fh).await.unwrap();

    // Force refresh_tree and verify UTF-8 filename is not percent-encoded
    vfs.refresh_tree(true).await.unwrap();
    let entries = vfs.readdir(ROOT_INO).await.unwrap();
    assert!(entries.iter().any(|e| e.name == "25班.mp4"));
}

#[tokio::test]
async fn test_prefixed_directory_rename_and_self_rename_rejected() {
    let mem = Arc::new(InMemory::new());
    let storage = StorageClient::from_store(mem, Some("tenant/v1".to_string()), 8);
    let vfs = ReelVfs::new(
        storage.clone(),
        16 * 1024 * 1024,
        Some(64 * 1024),
        Duration::from_secs(0),
    );

    let dir = vfs.mkdir(ROOT_INO, "src").await.unwrap();
    let sub = vfs.mkdir(dir.ino, "nested").await.unwrap();
    let (f, fh) = vfs
        .create(
            sub.ino,
            "clip.mp4",
            OpenFlags {
                read: false,
                write: true,
                truncate: false,
                exclusive: true,
                append: false,
            },
        )
        .await
        .unwrap();
    vfs.write(f.ino, fh, 0, b"prefixed-data").await.unwrap();
    vfs.flush(f.ino, fh).await.unwrap();
    vfs.release(f.ino, fh).await.unwrap();

    // Moving a directory into its own subdirectory must fail with InvalidArgument
    let err = vfs
        .rename(ROOT_INO, "src", dir.ino, "inside")
        .await
        .unwrap_err();
    assert!(matches!(err, ReelError::InvalidArgument(_)));

    // Rename directory src -> dst with prefix active
    vfs.rename(ROOT_INO, "src", ROOT_INO, "dst").await.unwrap();
    let dst = vfs.lookup(ROOT_INO, "dst").await.unwrap();
    let dst_sub = vfs.lookup(dst.ino, "nested").await.unwrap();
    let dst_file = vfs.lookup(dst_sub.ino, "clip.mp4").await.unwrap();
    assert_eq!(dst_file.size, 13);
    assert!(storage.get_meta("dst/nested/clip.mp4").await.is_ok());
}
