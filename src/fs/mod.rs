#[cfg(target_os = "macos")]
pub mod fuse_macos;
#[cfg(target_os = "linux")]
pub mod fuse_unix;
#[cfg(windows)]
pub mod winfsp_win;

use async_trait::async_trait;
use bytes::Bytes;

use crate::error::Result;

pub const ROOT_INO: u64 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsFileType {
    Directory,
    RegularFile,
}

#[derive(Debug, Clone)]
pub struct FsAttr {
    pub ino: u64,
    pub size: u64,
    pub kind: FsFileType,
    pub created_at: i64,
    pub modified_at: i64,
    pub perm: u16,
}

#[derive(Debug, Clone)]
pub struct FsDirEntry {
    pub ino: u64,
    pub name: String,
    pub kind: FsFileType,
}

#[derive(Debug, Clone, Copy)]
pub struct OpenFlags {
    pub read: bool,
    pub write: bool,
    pub truncate: bool,
    pub exclusive: bool,
    pub append: bool,
}

#[async_trait]
pub trait VirtualMediaFs: Send + Sync + 'static {
    async fn lookup(&self, parent: u64, name: &str) -> Result<FsAttr>;
    async fn getattr(&self, ino: u64) -> Result<FsAttr>;
    async fn setattr_size(&self, ino: u64, size: u64) -> Result<FsAttr>;
    async fn readdir(&self, ino: u64) -> Result<Vec<FsDirEntry>>;
    async fn mkdir(&self, parent: u64, name: &str) -> Result<FsAttr>;
    async fn rmdir(&self, parent: u64, name: &str) -> Result<()>;
    async fn create(&self, parent: u64, name: &str, flags: OpenFlags) -> Result<(FsAttr, u64)>;
    async fn open(&self, ino: u64, flags: OpenFlags) -> Result<u64>;
    async fn read(&self, ino: u64, fh: u64, offset: u64, size: usize) -> Result<Bytes>;
    async fn write(&self, ino: u64, fh: u64, offset: u64, data: &[u8]) -> Result<usize>;
    async fn flush(&self, ino: u64, fh: u64) -> Result<()>;
    async fn release(&self, ino: u64, fh: u64) -> Result<()>;
    async fn unlink(&self, parent: u64, name: &str) -> Result<()>;
    async fn rename(&self, parent: u64, name: &str, new_parent: u64, new_name: &str) -> Result<()>;
}
