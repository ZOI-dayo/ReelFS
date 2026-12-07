use std::collections::{HashMap, HashSet};

use futures::stream::{self, StreamExt};
use object_store::ObjectMeta;
use uuid::Uuid;

use crate::error::{ReelError, Result};
use crate::storage::{StorageClient, TrashMarker, now_unix};

#[derive(Debug, Clone)]
pub struct GcOptions {
    pub grace_period_secs: u64,
    pub dry_run: bool,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            grace_period_secs: 24 * 3600,
            dry_run: false,
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct GcReport {
    pub deleted_trashed_files: usize,
    pub deleted_orphaned_files: usize,
    pub deleted_objects: usize,
    pub freed_bytes: u64,
}

pub async fn run_gc(storage: &StorageClient, opts: &GcOptions) -> Result<GcReport> {
    let now = now_unix();
    let grace = opts.grace_period_secs.min(i64::MAX as u64) as i64;
    let mut report = GcReport::default();

    // 1. Collect all active file_ids from meta/ first.
    // Abort on any non-NotFound error so transient failures never cause live data deletion.
    let meta_prefix = storage.meta_prefix("");
    let meta_objects = storage.list(Some(&meta_prefix)).await?;
    let meta_keys: Vec<_> = meta_objects
        .into_iter()
        .filter(|o| o.location.as_ref().ends_with(".meta"))
        .map(|o| o.location)
        .collect();

    let mut active_ids = HashSet::new();
    let fetched = stream::iter(meta_keys)
        .map(|key| async move { storage.get_meta_by_object_path(&key).await })
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;

    for res in fetched {
        match res {
            Ok(meta) => {
                active_ids.insert(meta.file_id);
            }
            Err(ReelError::Storage(object_store::Error::NotFound { .. })) => {}
            Err(e) => return Err(e),
        }
    }

    // 2. Inspect trash/
    let trash_prefix = storage.trash_root_prefix();
    let trash_objects = storage.list(Some(&trash_prefix)).await?;
    let mut trashed_ids = HashSet::new();

    for obj in trash_objects {
        let rel = storage.decoded_rel_path(&obj.location);
        let Some(id_str) = rel.strip_prefix("trash/") else {
            continue;
        };
        let Ok(file_id) = Uuid::parse_str(id_str) else {
            continue;
        };
        trashed_ids.insert(file_id);

        if active_ids.contains(&file_id) {
            continue;
        }

        let deleted_at = match storage.get_bytes(&obj.location).await {
            Ok(bytes) => ciborium::from_reader::<TrashMarker, _>(bytes.as_ref())
                .map(|m| m.deleted_at)
                .unwrap_or_else(|_| obj.last_modified.timestamp()),
            Err(ReelError::Storage(object_store::Error::NotFound { .. })) => continue,
            Err(e) => return Err(e),
        };

        if now.saturating_sub(deleted_at) >= grace {
            let chunk_prefix = storage.chunks_file_prefix(file_id);
            let chunks = storage.list(Some(&chunk_prefix)).await?;
            for c in &chunks {
                report.freed_bytes += c.size as u64;
                report.deleted_objects += 1;
                if !opts.dry_run {
                    storage.delete(&c.location).await?;
                }
            }
            report.deleted_objects += 1;
            report.deleted_trashed_files += 1;
            if !opts.dry_run {
                storage.delete(&obj.location).await?;
            }
        }
    }

    // 3. Scan chunks/ for orphaned <uuid_v7> directories
    let chunks_root = storage.chunks_root_prefix();
    let all_chunks = storage.list(Some(&chunks_root)).await?;
    let mut by_file: HashMap<Uuid, Vec<ObjectMeta>> = HashMap::new();

    for obj in all_chunks {
        let rel = storage.decoded_rel_path(&obj.location);
        let Some(rest) = rel.strip_prefix("chunks/") else {
            continue;
        };
        let Some((id_str, _)) = rest.split_once('/') else {
            continue;
        };
        if let Ok(file_id) = Uuid::parse_str(id_str) {
            by_file.entry(file_id).or_default().push(obj);
        }
    }

    for (file_id, objs) in by_file {
        if active_ids.contains(&file_id) || trashed_ids.contains(&file_id) {
            continue;
        }
        let last_mod_secs = objs
            .iter()
            .map(|o| o.last_modified.timestamp())
            .max()
            .unwrap_or(now);
        let uuid_secs = file_id
            .get_timestamp()
            .map(|ts| {
                let (secs, _) = ts.to_unix();
                secs as i64
            })
            .unwrap_or(last_mod_secs);
        let ref_secs = uuid_secs.max(last_mod_secs);

        if now.saturating_sub(ref_secs) >= grace {
            report.deleted_orphaned_files += 1;
            for obj in objs {
                report.freed_bytes += obj.size as u64;
                report.deleted_objects += 1;
                if !opts.dry_run {
                    storage.delete(&obj.location).await?;
                }
            }
        }
    }

    Ok(report)
}
