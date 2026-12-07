use std::ffi::OsStr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuser::{
    BsdFileFlags, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation,
    INodeNo, InitFlags, KernelConfig, LockOwner, OpenFlags as FuserOpenFlags, Owner, RenameFlags,
    ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen,
    ReplyStatfs, ReplyWrite, Request, TimeOrNow, WriteFlags,
};
use tokio::runtime::Handle;

use crate::error::ReelError;
use crate::fs::{FsAttr, FsFileType, OpenFlags, VirtualMediaFs};

const ATTR_TTL: Duration = Duration::from_secs(1);

pub struct FuseAdapter<F: VirtualMediaFs> {
    fs: Arc<F>,
    rt: Handle,
    uid: u32,
    gid: u32,
}

impl<F: VirtualMediaFs> FuseAdapter<F> {
    pub fn new(fs: Arc<F>, rt: Handle) -> Self {
        let uid = unsafe { libc::geteuid() };
        let gid = unsafe { libc::getegid() };
        Self { fs, rt, uid, gid }
    }

    fn err(e: ReelError) -> Errno {
        let errno = e.to_errno();
        match &e {
            ReelError::NotFound(_) => {}
            ReelError::PermissionDenied(msg) if msg.starts_with("OS metadata file rejected") => {
                tracing::debug!(error = %e, errno, "fuse ignored OS metadata file");
            }
            _ => {
                tracing::warn!(error = %e, errno, "fuse operation error");
            }
        }
        Errno::from_i32(errno)
    }

    fn to_file_attr(uid: u32, gid: u32, attr: &FsAttr) -> FileAttr {
        let kind = match attr.kind {
            FsFileType::Directory => FileType::Directory,
            FsFileType::RegularFile => FileType::RegularFile,
        };
        let nlink = match attr.kind {
            FsFileType::Directory => 2,
            FsFileType::RegularFile => 1,
        };
        let ctime = UNIX_EPOCH + Duration::from_secs(attr.created_at.max(0) as u64);
        let mtime = UNIX_EPOCH + Duration::from_secs(attr.modified_at.max(0) as u64);
        FileAttr {
            ino: INodeNo(attr.ino),
            size: attr.size,
            blocks: attr.size.div_ceil(512),
            atime: mtime,
            mtime,
            ctime,
            crtime: ctime,
            kind,
            perm: attr.perm,
            nlink,
            uid,
            gid,
            rdev: 0,
            blksize: 65536,
            flags: 0,
        }
    }

    fn parse_open_flags(flags: i32) -> OpenFlags {
        let accmode = flags & libc::O_ACCMODE;
        OpenFlags {
            read: accmode == libc::O_RDONLY || accmode == libc::O_RDWR,
            write: accmode == libc::O_WRONLY || accmode == libc::O_RDWR,
            truncate: (flags & libc::O_TRUNC) != 0,
            exclusive: (flags & libc::O_EXCL) != 0,
            append: (flags & libc::O_APPEND) != 0,
        }
    }
}

impl<F: VirtualMediaFs> Filesystem for FuseAdapter<F> {
    fn init(&mut self, _req: &Request, config: &mut KernelConfig) -> std::io::Result<()> {
        const TARGET_IO_BYTES: u32 = 1024 * 1024;
        if let Err(clamped) = config.set_max_write(TARGET_IO_BYTES) {
            let _ = config.set_max_write(clamped);
        }
        if let Err(clamped) = config.set_max_readahead(TARGET_IO_BYTES) {
            let _ = config.set_max_readahead(clamped);
        }
        let _ = config.add_capabilities(InitFlags::FUSE_MAX_PAGES);
        Ok(())
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let Some(name_str) = name.to_str().map(str::to_owned) else {
            reply.error(Errno::EINVAL);
            return;
        };
        let fs = Arc::clone(&self.fs);
        let (uid, gid) = (self.uid, self.gid);
        self.rt.spawn(async move {
            match fs.lookup(parent.0, &name_str).await {
                Ok(attr) => reply.entry(
                    &ATTR_TTL,
                    &Self::to_file_attr(uid, gid, &attr),
                    Generation(0),
                ),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        let fs = Arc::clone(&self.fs);
        let (uid, gid) = (self.uid, self.gid);
        self.rt.spawn(async move {
            match fs.getattr(ino.0).await {
                Ok(attr) => reply.attr(&ATTR_TTL, &Self::to_file_attr(uid, gid, &attr)),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn setattr(
        &self,
        _req: &Request,
        ino: INodeNo,
        _mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<TimeOrNow>,
        _mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        _fh: Option<FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<BsdFileFlags>,
        _kill_suid_gid: bool,
        reply: ReplyAttr,
    ) {
        let fs = Arc::clone(&self.fs);
        let (uid, gid) = (self.uid, self.gid);
        self.rt.spawn(async move {
            if let Some(new_size) = size {
                tracing::debug!(ino = ino.0, new_size, "fuse setattr size");
                match fs.setattr_size(ino.0, new_size).await {
                    Ok(attr) => reply.attr(&ATTR_TTL, &Self::to_file_attr(uid, gid, &attr)),
                    Err(e) => reply.error(Self::err(e)),
                }
            } else {
                match fs.getattr(ino.0).await {
                    Ok(attr) => reply.attr(&ATTR_TTL, &Self::to_file_attr(uid, gid, &attr)),
                    Err(e) => reply.error(Self::err(e)),
                }
            }
        });
    }

    fn readdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let fs = Arc::clone(&self.fs);
        self.rt.spawn(async move {
            match fs.readdir(ino.0).await {
                Ok(entries) => {
                    for (idx, entry) in entries.into_iter().enumerate().skip(offset as usize) {
                        let kind = match entry.kind {
                            FsFileType::Directory => FileType::Directory,
                            FsFileType::RegularFile => FileType::RegularFile,
                        };
                        if reply.add(INodeNo(entry.ino), (idx + 1) as u64, kind, entry.name) {
                            break;
                        }
                    }
                    reply.ok();
                }
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn mkdir(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        _owner: Owner,
        reply: ReplyEntry,
    ) {
        let Some(name_str) = name.to_str().map(str::to_owned) else {
            reply.error(Errno::EINVAL);
            return;
        };
        let fs = Arc::clone(&self.fs);
        let (uid, gid) = (self.uid, self.gid);
        self.rt.spawn(async move {
            match fs.mkdir(parent.0, &name_str).await {
                Ok(attr) => reply.entry(
                    &ATTR_TTL,
                    &Self::to_file_attr(uid, gid, &attr),
                    Generation(0),
                ),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let Some(name_str) = name.to_str().map(str::to_owned) else {
            reply.error(Errno::EINVAL);
            return;
        };
        let fs = Arc::clone(&self.fs);
        self.rt.spawn(async move {
            match fs.rmdir(parent.0, &name_str).await {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn create(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        flags: i32,
        _kill_suid_gid: bool,
        _owner: Owner,
        reply: ReplyCreate,
    ) {
        let Some(name_str) = name.to_str().map(str::to_owned) else {
            reply.error(Errno::EINVAL);
            return;
        };
        let open_flags = Self::parse_open_flags(flags);
        let fs = Arc::clone(&self.fs);
        let (uid, gid) = (self.uid, self.gid);
        self.rt.spawn(async move {
            match fs.create(parent.0, &name_str, open_flags).await {
                Ok((attr, fh)) => reply.created(
                    &ATTR_TTL,
                    &Self::to_file_attr(uid, gid, &attr),
                    Generation(0),
                    FileHandle(fh),
                    FopenFlags::empty(),
                ),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn open(
        &self,
        _req: &Request,
        ino: INodeNo,
        flags: FuserOpenFlags,
        _kill_suid_gid: bool,
        reply: ReplyOpen,
    ) {
        let open_flags = Self::parse_open_flags(flags.0);
        tracing::debug!(ino = ino.0, ?flags, ?open_flags, "fuse open");
        let fopen_flags = if open_flags.read && !open_flags.write {
            FopenFlags::FOPEN_KEEP_CACHE | FopenFlags::FOPEN_NOFLUSH
        } else {
            FopenFlags::empty()
        };
        let fs = Arc::clone(&self.fs);
        self.rt.spawn(async move {
            match fs.open(ino.0, open_flags).await {
                Ok(fh) => reply.opened(FileHandle(fh), fopen_flags),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn read(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: FuserOpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let fs = Arc::clone(&self.fs);
        self.rt.spawn(async move {
            match fs.read(ino.0, fh.0, offset, size as usize).await {
                Ok(data) => reply.data(&data),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn write(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: WriteFlags,
        _flags: FuserOpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let fs = Arc::clone(&self.fs);
        let owned = data.to_vec();
        self.rt.spawn(async move {
            match fs.write(ino.0, fh.0, offset, &owned).await {
                Ok(n) => reply.written(n as u32),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn flush(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _lock_owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        let fs = Arc::clone(&self.fs);
        self.rt.spawn(async move {
            match fs.flush(ino.0, fh.0).await {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn fsync(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        let fs = Arc::clone(&self.fs);
        self.rt.spawn(async move {
            match fs.flush(ino.0, fh.0).await {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn release(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _flags: FuserOpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let fs = Arc::clone(&self.fs);
        self.rt.spawn(async move {
            match fs.release(ino.0, fh.0).await {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let Some(name_str) = name.to_str().map(str::to_owned) else {
            reply.error(Errno::EINVAL);
            return;
        };
        let fs = Arc::clone(&self.fs);
        self.rt.spawn(async move {
            match fs.unlink(parent.0, &name_str).await {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn rename(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        _owner: Option<Owner>,
        reply: ReplyEmpty,
    ) {
        if !flags.is_empty() {
            reply.error(Errno::EINVAL);
            return;
        }
        let (Some(old_name), Some(new_name)) = (
            name.to_str().map(str::to_owned),
            newname.to_str().map(str::to_owned),
        ) else {
            reply.error(Errno::EINVAL);
            return;
        };
        let fs = Arc::clone(&self.fs);
        self.rt.spawn(async move {
            match fs.rename(parent.0, &old_name, newparent.0, &new_name).await {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(Self::err(e)),
            }
        });
    }

    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let bsize = 65536u32;
        let blocks = 1024 * 1024 * 16u64;
        reply.statfs(
            blocks, blocks, blocks, 1_000_000, 1_000_000, bsize, 255, bsize,
        );
    }
}
