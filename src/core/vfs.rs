use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use moka::future::Cache;
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::core::cache::CacheManager;
use crate::core::reader::ReadSession;
use crate::core::writer::WriteSession;
use crate::error::{ReelError, Result};
use crate::fs::{FsAttr, FsDirEntry, FsFileType, OpenFlags, ROOT_INO, VirtualMediaFs};
use crate::media::is_os_junk_name;
use crate::storage::{DEFAULT_CHUNK_SIZE, FileMeta, StorageClient, now_unix};

#[derive(Debug, Clone)]
enum NodeKind {
    Directory,
    File {
        size: u64,
        created_at: i64,
        modified_at: i64,
    },
}

#[derive(Debug, Clone)]
struct VfsNode {
    ino: u64,
    path: String,
    kind: NodeKind,
    pending_truncate: bool,
}

impl VfsNode {
    fn to_attr(&self) -> FsAttr {
        match self.kind {
            NodeKind::Directory => FsAttr {
                ino: self.ino,
                size: 0,
                kind: FsFileType::Directory,
                created_at: 0,
                modified_at: 0,
                perm: 0o755,
            },
            NodeKind::File {
                size,
                created_at,
                modified_at,
            } => FsAttr {
                ino: self.ino,
                size,
                kind: FsFileType::RegularFile,
                created_at,
                modified_at,
                perm: 0o644,
            },
        }
    }
}

struct InodeTable {
    path_to_ino: HashMap<String, u64>,
    nodes: HashMap<u64, VfsNode>,
    next_ino: u64,
    last_refresh: Option<Instant>,
}

impl InodeTable {
    fn new() -> Self {
        let mut path_to_ino = HashMap::new();
        let mut nodes = HashMap::new();
        path_to_ino.insert(String::new(), ROOT_INO);
        nodes.insert(
            ROOT_INO,
            VfsNode {
                ino: ROOT_INO,
                path: String::new(),
                kind: NodeKind::Directory,
                pending_truncate: false,
            },
        );
        Self {
            path_to_ino,
            nodes,
            next_ino: ROOT_INO + 1,
            last_refresh: None,
        }
    }

    fn get_or_insert_dir(&mut self, path: &str) -> u64 {
        if let Some(&ino) = self.path_to_ino.get(path) {
            return ino;
        }
        let ino = self.next_ino;
        self.next_ino += 1;
        self.path_to_ino.insert(path.to_string(), ino);
        self.nodes.insert(
            ino,
            VfsNode {
                ino,
                path: path.to_string(),
                kind: NodeKind::Directory,
                pending_truncate: false,
            },
        );
        ino
    }

    fn insert_or_update_file(
        &mut self,
        path: &str,
        size: u64,
        created_at: i64,
        modified_at: i64,
    ) -> u64 {
        if let Some(&ino) = self.path_to_ino.get(path) {
            if let Some(node) = self.nodes.get_mut(&ino) {
                node.kind = NodeKind::File {
                    size,
                    created_at,
                    modified_at,
                };
                node.pending_truncate = false;
            }
            return ino;
        }
        let ino = self.next_ino;
        self.next_ino += 1;
        self.path_to_ino.insert(path.to_string(), ino);
        self.nodes.insert(
            ino,
            VfsNode {
                ino,
                path: path.to_string(),
                kind: NodeKind::File {
                    size,
                    created_at,
                    modified_at,
                },
                pending_truncate: false,
            },
        );
        ino
    }

    fn remove_path(&mut self, path: &str) -> Option<u64> {
        if let Some(ino) = self.path_to_ino.remove(path) {
            self.nodes.remove(&ino);
            Some(ino)
        } else {
            None
        }
    }

    /// Rename a single entry while preserving its inode number.
    fn rename_entry(&mut self, old_path: &str, new_path: &str) {
        if let Some(ino) = self.path_to_ino.remove(old_path) {
            if let Some(replaced_ino) = self.path_to_ino.remove(new_path) {
                self.nodes.remove(&replaced_ino);
            }
            if let Some(node) = self.nodes.get_mut(&ino) {
                node.path = new_path.to_string();
            }
            self.path_to_ino.insert(new_path.to_string(), ino);
        }
    }

    /// Rename a directory and all its descendants while preserving inode numbers.
    fn rename_subtree(&mut self, old_dir: &str, new_dir: &str) {
        let old_prefix = format!("{old_dir}/");
        let new_prefix = format!("{new_dir}/");
        let matching: Vec<(String, u64)> = self
            .path_to_ino
            .iter()
            .filter(|(p, _)| *p == old_dir || p.starts_with(&old_prefix))
            .map(|(p, &ino)| (p.clone(), ino))
            .collect();

        for (old_p, ino) in matching {
            self.path_to_ino.remove(&old_p);
            let new_p = if old_p == old_dir {
                new_dir.to_string()
            } else {
                old_p.replacen(&old_prefix, &new_prefix, 1)
            };
            if let Some(replaced_ino) = self.path_to_ino.remove(&new_p)
                && replaced_ino != ino
            {
                self.nodes.remove(&replaced_ino);
            }
            if let Some(node) = self.nodes.get_mut(&ino) {
                node.path = new_p.clone();
            }
            self.path_to_ino.insert(new_p, ino);
        }
    }
}

enum OpenHandle {
    Read(Arc<ReadSession>),
    Write {
        rel_path: String,
        session: Arc<Mutex<WriteSession>>,
    },
}

pub struct ReelVfs {
    storage: StorageClient,
    cache: Arc<CacheManager>,
    chunk_size: u32,
    metadata_ttl: Duration,
    table: RwLock<InodeTable>,
    refresh_lock: tokio::sync::Mutex<()>,
    meta_cache: Cache<String, Arc<FileMeta>>,
    handles: RwLock<HashMap<u64, OpenHandle>>,
    next_fh: AtomicU64,
}

impl ReelVfs {
    pub fn new(
        storage: StorageClient,
        max_cache_bytes: u64,
        chunk_size: Option<u32>,
        metadata_ttl: Duration,
    ) -> Self {
        let meta_ttl = metadata_ttl.max(Duration::from_secs(5));
        let meta_cap = max_cache_bytes.clamp(4 * 1024 * 1024, 256 * 1024 * 1024);
        let meta_cache = Cache::builder()
            .max_capacity(meta_cap)
            .weigher(|_k: &String, v: &Arc<FileMeta>| -> u32 {
                let pinned_bytes: usize = v
                    .pinned_regions
                    .iter()
                    .map(|r| match &r.source {
                        crate::storage::PinnedSource::Inline(b) => b.len(),
                        crate::storage::PinnedSource::ExternalHeader => 0,
                    })
                    .sum();
                pinned_bytes.saturating_add(512).min(u32::MAX as usize) as u32
            })
            .time_to_live(meta_ttl)
            .build();

        Self {
            storage,
            cache: Arc::new(CacheManager::new(max_cache_bytes)),
            chunk_size: chunk_size.unwrap_or(DEFAULT_CHUNK_SIZE),
            metadata_ttl,
            table: RwLock::new(InodeTable::new()),
            refresh_lock: tokio::sync::Mutex::new(()),
            meta_cache,
            handles: RwLock::new(HashMap::new()),
            next_fh: AtomicU64::new(1),
        }
    }

    fn alloc_fh(&self) -> u64 {
        self.next_fh.fetch_add(1, Ordering::Relaxed)
    }

    fn join_path(parent: &str, name: &str) -> String {
        if parent.is_empty() {
            name.to_string()
        } else {
            format!("{parent}/{name}")
        }
    }

    fn ensure_ancestors(table: &mut InodeTable, rel_path: &str, dirs: &mut HashSet<String>) {
        let mut cur = rel_path;
        while let Some((parent, _)) = cur.rsplit_once('/') {
            if parent.is_empty() {
                break;
            }
            if dirs.insert(parent.to_string()) {
                table.get_or_insert_dir(parent);
            }
            cur = parent;
        }
    }

    async fn active_write_paths(&self) -> HashSet<String> {
        let handles = self.handles.read().await;
        handles
            .values()
            .filter_map(|h| match h {
                OpenHandle::Write { rel_path, .. } => Some(rel_path.clone()),
                OpenHandle::Read(_) => None,
            })
            .collect()
    }

    async fn is_actively_writing(&self, rel_path: &str) -> bool {
        let handles = self.handles.read().await;
        handles.values().any(|h| match h {
            OpenHandle::Write { rel_path: p, .. } => p == rel_path,
            OpenHandle::Read(_) => false,
        })
    }

    async fn apply_flushed_meta(&self, rel_path: &str, meta: FileMeta) {
        let total_size = meta.total_size;
        let created_at = meta.created_at;
        let modified_at = meta.modified_at;
        self.meta_cache
            .insert(rel_path.to_string(), Arc::new(meta))
            .await;
        let mut table = self.table.write().await;
        table.insert_or_update_file(rel_path, total_size, created_at, modified_at);
    }

    pub async fn refresh_tree(&self, force: bool) -> Result<()> {
        let _refresh_guard = self.refresh_lock.lock().await;
        {
            let guard = self.table.read().await;
            if !force
                && let Some(last) = guard.last_refresh
                && last.elapsed() < self.metadata_ttl
            {
                return Ok(());
            }
        }

        let meta_prefix = self.storage.meta_prefix("");
        let objects = self.storage.list(Some(&meta_prefix)).await?;

        let mut remote_dirs = HashSet::new();
        let mut remote_files = HashSet::new();

        for obj in objects {
            let rel = self.storage.decoded_rel_path(&obj.location);
            let Some(after_meta) = rel.strip_prefix("meta/") else {
                continue;
            };
            if after_meta == ".dir" {
                continue;
            }
            if let Some(dir_path) = after_meta.strip_suffix("/.dir") {
                remote_dirs.insert(dir_path.to_string());
            } else if let Some(file_path) = after_meta.strip_suffix(".meta") {
                remote_files.insert(file_path.to_string());
            }
        }

        let active_writes = self.active_write_paths().await;

        let uncached_candidates: Vec<String> = {
            let table = self.table.read().await;
            remote_files
                .iter()
                .filter(|f| !table.path_to_ino.contains_key(*f))
                .cloned()
                .collect()
        };
        let mut cached_metas: HashMap<String, Arc<FileMeta>> = HashMap::new();
        for f in uncached_candidates {
            if let Some(m) = self.meta_cache.get(&f).await {
                cached_metas.insert(f, m);
            }
        }

        let to_remove: Vec<String> = {
            let mut table = self.table.write().await;

            let mut all_dirs = remote_dirs.clone();
            for d in &remote_dirs {
                Self::ensure_ancestors(&mut table, d, &mut all_dirs);
                table.get_or_insert_dir(d);
            }
            for f in &remote_files {
                Self::ensure_ancestors(&mut table, f, &mut all_dirs);
                if !table.path_to_ino.contains_key(f) {
                    if let Some(m) = cached_metas.get(f) {
                        table.insert_or_update_file(f, m.total_size, m.created_at, m.modified_at);
                    } else {
                        table.insert_or_update_file(f, 0, 0, 0);
                    }
                }
            }

            let removed: Vec<String> = table
                .path_to_ino
                .keys()
                .filter(|p| {
                    !p.is_empty()
                        && !all_dirs.contains(*p)
                        && !remote_files.contains(*p)
                        && !active_writes.contains(*p)
                })
                .cloned()
                .collect();

            for p in &removed {
                table.remove_path(p);
            }

            table.last_refresh = Some(Instant::now());
            removed
        };

        for p in to_remove {
            self.meta_cache.invalidate(&p).await;
        }

        Ok(())
    }

    async fn load_or_fetch_meta(&self, rel_path: &str) -> Result<Arc<FileMeta>> {
        if let Some(m) = self.meta_cache.get(rel_path).await {
            return Ok(m);
        }
        let meta = Arc::new(self.storage.get_meta(rel_path).await?);
        self.meta_cache
            .insert(rel_path.to_string(), Arc::clone(&meta))
            .await;
        {
            let mut table = self.table.write().await;
            table.insert_or_update_file(
                rel_path,
                meta.total_size,
                meta.created_at,
                meta.modified_at,
            );
        }
        Ok(meta)
    }

    async fn get_node(&self, ino: u64) -> Result<VfsNode> {
        let table = self.table.read().await;
        table
            .nodes
            .get(&ino)
            .cloned()
            .ok_or_else(|| ReelError::NotFound(format!("inode {ino}")))
    }
}

#[async_trait]
impl VirtualMediaFs for ReelVfs {
    async fn lookup(&self, parent: u64, name: &str) -> Result<FsAttr> {
        self.refresh_tree(false).await?;
        let parent_node = self.get_node(parent).await?;
        if !matches!(parent_node.kind, NodeKind::Directory) {
            return Err(ReelError::NotADirectory(parent_node.path));
        }
        let target_path = Self::join_path(&parent_node.path, name);
        let node = {
            let table = self.table.read().await;
            let ino = table
                .path_to_ino
                .get(&target_path)
                .copied()
                .ok_or_else(|| ReelError::NotFound(target_path.clone()))?;
            table
                .nodes
                .get(&ino)
                .cloned()
                .ok_or_else(|| ReelError::NotFound(target_path.clone()))?
        };

        if matches!(node.kind, NodeKind::File { .. })
            && !node.pending_truncate
            && !self.is_actively_writing(&target_path).await
            && let Ok(meta) = self.load_or_fetch_meta(&target_path).await
        {
            let mut attr = node.to_attr();
            attr.size = meta.total_size;
            attr.created_at = meta.created_at;
            attr.modified_at = meta.modified_at;
            return Ok(attr);
        }
        Ok(node.to_attr())
    }

    async fn getattr(&self, ino: u64) -> Result<FsAttr> {
        let node = self.get_node(ino).await?;
        if matches!(node.kind, NodeKind::File { size: 0, .. })
            && !node.pending_truncate
            && !self.is_actively_writing(&node.path).await
            && let Ok(meta) = self.load_or_fetch_meta(&node.path).await
        {
            let mut attr = node.to_attr();
            attr.size = meta.total_size;
            attr.created_at = meta.created_at;
            attr.modified_at = meta.modified_at;
            return Ok(attr);
        }
        Ok(node.to_attr())
    }

    async fn setattr_size(&self, ino: u64, size: u64) -> Result<FsAttr> {
        if size != 0 {
            return Err(ReelError::NotSupported(
                "non-zero truncate is not supported".into(),
            ));
        }
        let mut table = self.table.write().await;
        let node = table
            .nodes
            .get_mut(&ino)
            .ok_or_else(|| ReelError::NotFound(format!("inode {ino}")))?;
        match &mut node.kind {
            NodeKind::Directory => return Err(ReelError::IsADirectory(node.path.clone())),
            NodeKind::File {
                size: s,
                modified_at,
                ..
            } => {
                *s = 0;
                *modified_at = now_unix();
                node.pending_truncate = true;
            }
        }
        Ok(node.to_attr())
    }

    async fn readdir(&self, ino: u64) -> Result<Vec<FsDirEntry>> {
        self.refresh_tree(false).await?;
        let dir_node = self.get_node(ino).await?;
        if !matches!(dir_node.kind, NodeKind::Directory) {
            return Err(ReelError::NotADirectory(dir_node.path));
        }

        let prefix = if dir_node.path.is_empty() {
            String::new()
        } else {
            format!("{}/", dir_node.path)
        };

        let table = self.table.read().await;
        let parent_ino = if dir_node.path.is_empty() {
            ROOT_INO
        } else {
            let parent_path = dir_node.path.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
            table
                .path_to_ino
                .get(parent_path)
                .copied()
                .unwrap_or(ROOT_INO)
        };

        let mut entries = vec![
            FsDirEntry {
                ino,
                name: ".".to_string(),
                kind: FsFileType::Directory,
            },
            FsDirEntry {
                ino: parent_ino,
                name: "..".to_string(),
                kind: FsFileType::Directory,
            },
        ];

        for (path, &child_ino) in &table.path_to_ino {
            if path.is_empty() || path == &dir_node.path {
                continue;
            }
            let Some(rest) = path.strip_prefix(&prefix) else {
                continue;
            };
            if rest.contains('/') {
                continue;
            }
            if let Some(child) = table.nodes.get(&child_ino) {
                let kind = match child.kind {
                    NodeKind::Directory => FsFileType::Directory,
                    NodeKind::File { .. } => FsFileType::RegularFile,
                };
                entries.push(FsDirEntry {
                    ino: child_ino,
                    name: rest.to_string(),
                    kind,
                });
            }
        }

        entries[2..].sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    async fn mkdir(&self, parent: u64, name: &str) -> Result<FsAttr> {
        if is_os_junk_name(name) {
            return Err(ReelError::PermissionDenied(format!(
                "OS metadata directory rejected: {name}"
            )));
        }
        let parent_node = self.get_node(parent).await?;
        if !matches!(parent_node.kind, NodeKind::Directory) {
            return Err(ReelError::NotADirectory(parent_node.path));
        }
        let target_path = Self::join_path(&parent_node.path, name);
        {
            let table = self.table.read().await;
            if table.path_to_ino.contains_key(&target_path) {
                return Err(ReelError::AlreadyExists(target_path));
            }
        }

        self.storage.put_dir_marker(&target_path).await?;
        let mut table = self.table.write().await;
        let ino = table.get_or_insert_dir(&target_path);
        table
            .nodes
            .get(&ino)
            .map(VfsNode::to_attr)
            .ok_or_else(|| ReelError::NotFound(target_path))
    }

    async fn rmdir(&self, parent: u64, name: &str) -> Result<()> {
        self.refresh_tree(true).await?;
        let parent_node = self.get_node(parent).await?;
        if !matches!(parent_node.kind, NodeKind::Directory) {
            return Err(ReelError::NotADirectory(parent_node.path));
        }
        let target_path = Self::join_path(&parent_node.path, name);
        let dir_prefix = format!("{target_path}/");

        {
            let table = self.table.read().await;
            let ino = table
                .path_to_ino
                .get(&target_path)
                .copied()
                .ok_or_else(|| ReelError::NotFound(target_path.clone()))?;
            let node = table
                .nodes
                .get(&ino)
                .ok_or_else(|| ReelError::NotFound(target_path.clone()))?;
            if !matches!(node.kind, NodeKind::Directory) {
                return Err(ReelError::NotADirectory(target_path));
            }
            for p in table.path_to_ino.keys() {
                if p.starts_with(&dir_prefix) {
                    return Err(ReelError::DirectoryNotEmpty(target_path));
                }
            }
        }

        self.storage
            .delete(&self.storage.dir_marker_key(&target_path))
            .await?;
        let mut table = self.table.write().await;
        table.remove_path(&target_path);
        Ok(())
    }

    async fn create(&self, parent: u64, name: &str, flags: OpenFlags) -> Result<(FsAttr, u64)> {
        if is_os_junk_name(name) {
            return Err(ReelError::PermissionDenied(format!(
                "OS metadata file rejected: {name}"
            )));
        }
        let parent_node = self.get_node(parent).await?;
        if !matches!(parent_node.kind, NodeKind::Directory) {
            return Err(ReelError::NotADirectory(parent_node.path));
        }
        let target_path = Self::join_path(&parent_node.path, name);

        let existing_ino = {
            let table = self.table.read().await;
            table.path_to_ino.get(&target_path).copied()
        };

        let mut replacing_file_id: Option<Uuid> = None;
        if let Some(ino) = existing_ino {
            let node = self.get_node(ino).await?;
            if matches!(node.kind, NodeKind::Directory) {
                return Err(ReelError::IsADirectory(target_path));
            }
            if flags.exclusive {
                return Err(ReelError::AlreadyExists(target_path));
            }
            if let Ok(meta) = self.load_or_fetch_meta(&target_path).await {
                replacing_file_id = Some(meta.file_id);
            }
        }

        let now = now_unix();
        let ino = {
            let mut table = self.table.write().await;
            table.insert_or_update_file(&target_path, 0, now, now)
        };
        let attr = self.get_node(ino).await?.to_attr();

        let session = WriteSession::new(
            target_path.clone(),
            replacing_file_id,
            self.chunk_size,
            self.storage.clone(),
        );
        let fh = self.alloc_fh();
        self.handles.write().await.insert(
            fh,
            OpenHandle::Write {
                rel_path: target_path,
                session: Arc::new(Mutex::new(session)),
            },
        );

        Ok((attr, fh))
    }

    async fn open(&self, ino: u64, flags: OpenFlags) -> Result<u64> {
        let node = self.get_node(ino).await?;
        if matches!(node.kind, NodeKind::Directory) {
            return Err(ReelError::IsADirectory(node.path));
        }

        if flags.write {
            if flags.append {
                return Err(ReelError::NotSupported(
                    "append write to existing file is not supported".into(),
                ));
            }
            if flags.read && !flags.truncate && !node.pending_truncate {
                return Err(ReelError::NotSupported(
                    "random read/write to existing file is not supported".into(),
                ));
            }
            let replacing_file_id = self
                .load_or_fetch_meta(&node.path)
                .await
                .ok()
                .map(|m| m.file_id);
            let session = WriteSession::new(
                node.path.clone(),
                replacing_file_id,
                self.chunk_size,
                self.storage.clone(),
            );
            let fh = self.alloc_fh();
            self.handles.write().await.insert(
                fh,
                OpenHandle::Write {
                    rel_path: node.path,
                    session: Arc::new(Mutex::new(session)),
                },
            );
            return Ok(fh);
        }

        let meta = self.load_or_fetch_meta(&node.path).await?;
        self.cache.ensure_pinned(&self.storage, &meta).await?;
        let session = Arc::new(ReadSession::new(meta));
        let fh = self.alloc_fh();
        self.handles
            .write()
            .await
            .insert(fh, OpenHandle::Read(session));
        Ok(fh)
    }

    async fn read(&self, _ino: u64, fh: u64, offset: u64, size: usize) -> Result<Bytes> {
        enum ReadTarget {
            Read(Arc<ReadSession>),
            Write(Arc<Mutex<WriteSession>>),
        }
        let target = {
            let handles = self.handles.read().await;
            match handles.get(&fh) {
                Some(OpenHandle::Read(s)) => ReadTarget::Read(Arc::clone(s)),
                Some(OpenHandle::Write { session, .. }) => ReadTarget::Write(Arc::clone(session)),
                None => return Err(ReelError::NotFound(format!("file handle {fh}"))),
            }
        };
        match target {
            ReadTarget::Read(s) => s.read(&self.storage, &self.cache, offset, size).await,
            ReadTarget::Write(w) => {
                let mem_res = { w.lock().await.read_in_memory(offset, size) };
                match mem_res {
                    Ok(bytes) => Ok(bytes),
                    Err((file_id, compression, chunk_size, read_len)) => {
                        let cs = chunk_size.max(1) as u64;
                        let idx = (offset / cs) as u32;
                        let chunk = self
                            .cache
                            .get_or_fetch_chunk(
                                &self.storage,
                                file_id,
                                idx,
                                compression,
                                chunk_size,
                            )
                            .await?;
                        let in_off = (offset % cs) as usize;
                        if in_off >= chunk.len() {
                            return Ok(Bytes::new());
                        }
                        let avail = chunk.len() - in_off;
                        let take = avail.min(read_len);
                        Ok(chunk.slice(in_off..in_off + take))
                    }
                }
            }
        }
    }

    async fn write(&self, ino: u64, fh: u64, offset: u64, data: &[u8]) -> Result<usize> {
        let session = {
            let handles = self.handles.read().await;
            match handles.get(&fh) {
                Some(OpenHandle::Write { session, .. }) => Arc::clone(session),
                Some(OpenHandle::Read(_)) => {
                    return Err(ReelError::NotSupported(
                        "writing to read-only handle not supported".into(),
                    ));
                }
                None => return Err(ReelError::NotFound(format!("file handle {fh}"))),
            }
        };

        let (written, new_size) = {
            let mut guard = session.lock().await;
            let n = guard.write(offset, data).await?;
            (n, guard.current_size())
        };

        let mut table = self.table.write().await;
        if let Some(node) = table.nodes.get_mut(&ino)
            && let NodeKind::File {
                size, modified_at, ..
            } = &mut node.kind
        {
            *size = new_size;
            *modified_at = now_unix();
        }
        Ok(written)
    }

    async fn flush(&self, _ino: u64, fh: u64) -> Result<()> {
        let maybe_writer = {
            let handles = self.handles.read().await;
            match handles.get(&fh) {
                Some(OpenHandle::Write {
                    rel_path, session, ..
                }) => Some((rel_path.clone(), Arc::clone(session))),
                Some(OpenHandle::Read(_)) | None => None,
            }
        };

        if let Some((rel_path, writer)) = maybe_writer {
            let maybe_meta = {
                let mut guard = writer.lock().await;
                if guard.current_size() == 0 {
                    // Defer finalizing empty files to `release()` so shell redirection (`dup2` + `close`)
                    // does not lock out subsequent writes on the duplicated descriptor.
                    None
                } else {
                    Some(guard.flush().await?)
                }
            };
            if let Some(meta) = maybe_meta {
                self.apply_flushed_meta(&rel_path, meta).await;
            }
        }
        Ok(())
    }

    async fn release(&self, _ino: u64, fh: u64) -> Result<()> {
        let handle = self.handles.write().await.remove(&fh);
        match handle {
            Some(OpenHandle::Read(r)) => {
                r.cancel_prefetch();
            }
            Some(OpenHandle::Write { rel_path, session }) => {
                let mut guard = session.lock().await;
                match guard.flush().await {
                    Ok(meta) => {
                        drop(guard);
                        self.apply_flushed_meta(&rel_path, meta).await;
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "flush during release failed; aborting upload");
                        guard.abort().await;
                    }
                }
            }
            None => {}
        }
        Ok(())
    }

    async fn unlink(&self, parent: u64, name: &str) -> Result<()> {
        let parent_node = self.get_node(parent).await?;
        if !matches!(parent_node.kind, NodeKind::Directory) {
            return Err(ReelError::NotADirectory(parent_node.path));
        }
        let target_path = Self::join_path(&parent_node.path, name);
        let node = {
            let table = self.table.read().await;
            let ino = table
                .path_to_ino
                .get(&target_path)
                .copied()
                .ok_or_else(|| ReelError::NotFound(target_path.clone()))?;
            table
                .nodes
                .get(&ino)
                .cloned()
                .ok_or_else(|| ReelError::NotFound(target_path.clone()))?
        };
        if matches!(node.kind, NodeKind::Directory) {
            return Err(ReelError::IsADirectory(target_path));
        }

        if let Ok(meta) = self.load_or_fetch_meta(&target_path).await {
            self.storage.put_trash(meta.file_id, now_unix()).await?;
            self.cache.invalidate_file(meta.file_id).await;
        }
        self.storage
            .delete(&self.storage.meta_key(&target_path))
            .await?;

        self.meta_cache.invalidate(&target_path).await;
        self.table.write().await.remove_path(&target_path);
        Ok(())
    }

    async fn rename(&self, parent: u64, name: &str, new_parent: u64, new_name: &str) -> Result<()> {
        if is_os_junk_name(new_name) {
            return Err(ReelError::PermissionDenied(format!(
                "OS metadata file rejected: {new_name}"
            )));
        }
        let old_parent_node = self.get_node(parent).await?;
        let new_parent_node = self.get_node(new_parent).await?;
        if !matches!(old_parent_node.kind, NodeKind::Directory) {
            return Err(ReelError::NotADirectory(old_parent_node.path));
        }
        if !matches!(new_parent_node.kind, NodeKind::Directory) {
            return Err(ReelError::NotADirectory(new_parent_node.path));
        }

        let old_path = Self::join_path(&old_parent_node.path, name);
        let new_path = Self::join_path(&new_parent_node.path, new_name);
        if old_path == new_path {
            return Ok(());
        }

        let old_node = {
            let table = self.table.read().await;
            let ino = table
                .path_to_ino
                .get(&old_path)
                .copied()
                .ok_or_else(|| ReelError::NotFound(old_path.clone()))?;
            table
                .nodes
                .get(&ino)
                .cloned()
                .ok_or_else(|| ReelError::NotFound(old_path.clone()))?
        };

        match old_node.kind {
            NodeKind::File { .. } => {
                if self.is_actively_writing(&old_path).await {
                    return Err(ReelError::Busy(format!(
                        "cannot rename file while write handle is open: {old_path}"
                    )));
                }
                let target_ino = {
                    let table = self.table.read().await;
                    table.path_to_ino.get(&new_path).copied()
                };
                let mut replaced_target_id: Option<Uuid> = None;
                if let Some(t_ino) = target_ino {
                    let target_node = self.get_node(t_ino).await?;
                    if matches!(target_node.kind, NodeKind::Directory) {
                        return Err(ReelError::IsADirectory(new_path));
                    }
                    if let Ok(old_target_meta) = self.load_or_fetch_meta(&new_path).await {
                        replaced_target_id = Some(old_target_meta.file_id);
                    }
                }

                let old_key = self.storage.meta_key(&old_path);
                let new_key = self.storage.meta_key(&new_path);
                self.storage.copy(&old_key, &new_key).await?;
                self.storage.delete(&old_key).await?;

                if let Some(old_id) = replaced_target_id {
                    let _ = self.storage.put_trash(old_id, now_unix()).await;
                    self.cache.invalidate_file(old_id).await;
                }

                if let Some(m) = self.meta_cache.get(&old_path).await {
                    self.meta_cache.invalidate(&old_path).await;
                    self.meta_cache.insert(new_path.clone(), m).await;
                } else {
                    self.meta_cache.invalidate(&new_path).await;
                }

                let mut table = self.table.write().await;
                table.rename_entry(&old_path, &new_path);
            }
            NodeKind::Directory => {
                self.refresh_tree(true).await?;
                let old_dir_prefix = format!("{old_path}/");
                let new_dir_prefix = format!("{new_path}/");

                let active_writes = self.active_write_paths().await;
                if active_writes
                    .iter()
                    .any(|p| p == &old_path || p.starts_with(&old_dir_prefix))
                {
                    return Err(ReelError::Busy(format!(
                        "cannot rename directory while a file inside is being written: {old_path}"
                    )));
                }

                if new_path.starts_with(&old_dir_prefix) {
                    return Err(ReelError::InvalidArgument(format!(
                        "cannot move directory '{old_path}' into its own subdirectory '{new_path}'"
                    )));
                }

                {
                    let table = self.table.read().await;
                    if let Some(&t_ino) = table.path_to_ino.get(&new_path) {
                        let t_node = table
                            .nodes
                            .get(&t_ino)
                            .ok_or_else(|| ReelError::NotFound(new_path.clone()))?;
                        if !matches!(t_node.kind, NodeKind::Directory) {
                            return Err(ReelError::NotADirectory(new_path));
                        }
                        for p in table.path_to_ino.keys() {
                            if p.starts_with(&new_dir_prefix) {
                                return Err(ReelError::DirectoryNotEmpty(new_path));
                            }
                        }
                    }
                }

                let s3_prefix = self.storage.meta_prefix(&old_path);
                let objects = self.storage.list(Some(&s3_prefix)).await?;
                let old_meta_dir = format!("meta/{old_path}/");
                let new_meta_dir = format!("meta/{new_path}/");

                // Copy all objects first in parallel, then delete old keys only after all copies succeed
                let mut copy_pairs = Vec::new();
                for obj in objects {
                    let rel = self.storage.decoded_rel_path(&obj.location);
                    if let Some(rest) = rel.strip_prefix(&old_meta_dir) {
                        let dst_rel = format!("{new_meta_dir}{rest}");
                        let dst_obj = self.storage.full_path(&dst_rel);
                        copy_pairs.push((obj.location, dst_obj));
                    }
                }

                let copy_results = futures::stream::iter(copy_pairs.iter().cloned())
                    .map(|(src, dst)| async move { self.storage.copy(&src, &dst).await })
                    .buffer_unordered(16)
                    .collect::<Vec<_>>()
                    .await;
                for res in copy_results {
                    res?;
                }

                let del_results = futures::stream::iter(copy_pairs.into_iter().map(|(src, _)| src))
                    .map(|src| async move { self.storage.delete(&src).await })
                    .buffer_unordered(16)
                    .collect::<Vec<_>>()
                    .await;
                for res in del_results {
                    res?;
                }

                let keys_to_move: Vec<String> = {
                    let table = self.table.read().await;
                    table
                        .path_to_ino
                        .keys()
                        .filter(|k| k.starts_with(&old_dir_prefix))
                        .cloned()
                        .collect()
                };
                for k in keys_to_move {
                    if let Some(m) = self.meta_cache.get(&k).await {
                        self.meta_cache.invalidate(&k).await;
                        let new_k = k.replacen(&old_dir_prefix, &new_dir_prefix, 1);
                        self.meta_cache.insert(new_k, m).await;
                    }
                }

                let mut table = self.table.write().await;
                table.rename_subtree(&old_path, &new_path);
            }
        }

        Ok(())
    }
}
