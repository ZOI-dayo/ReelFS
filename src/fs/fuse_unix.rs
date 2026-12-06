use std::ffi::OsStr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuser::{
    BsdFileFlags, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation,
    INodeNo, LockOwner, OpenFlags as FuserOpenFlags, Owner, RenameFlags, ReplyAttr, ReplyCreate,
    ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request,
    TimeOrNow, WriteFlags,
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
        if !matches!(e, ReelError::NotFound(_)) {
            tracing::warn!(error = %e, errno, "fuse operation error");
        }
        Errno::from_i32(errno)
    }

    fn to_file_attr(&self, attr: &FsAttr) -> FileAttr {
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
            uid: self.uid,
            gid: self.gid,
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
    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let Some(name_str) = name.to_str() else {
            reply.error(Errno::EINVAL);
            return;
        };
        match self.rt.block_on(self.fs.lookup(parent.0, name_str)) {
            Ok(attr) => reply.entry(&ATTR_TTL, &self.to_file_attr(&attr), Generation(0)),
            Err(e) => reply.error(Self::err(e)),
        }
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        match self.rt.block_on(self.fs.getattr(ino.0)) {
            Ok(attr) => reply.attr(&ATTR_TTL, &self.to_file_attr(&attr)),
            Err(e) => reply.error(Self::err(e)),
        }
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
        if let Some(new_size) = size {
            tracing::debug!(ino = ino.0, new_size, "fuse setattr size");
            match self.rt.block_on(self.fs.setattr_size(ino.0, new_size)) {
                Ok(attr) => reply.attr(&ATTR_TTL, &self.to_file_attr(&attr)),
                Err(e) => reply.error(Self::err(e)),
            }
        } else {
            match self.rt.block_on(self.fs.getattr(ino.0)) {
                Ok(attr) => reply.attr(&ATTR_TTL, &self.to_file_attr(&attr)),
                Err(e) => reply.error(Self::err(e)),
            }
        }
    }

    fn readdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        match self.rt.block_on(self.fs.readdir(ino.0)) {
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
        let Some(name_str) = name.to_str() else {
            reply.error(Errno::EINVAL);
            return;
        };
        match self.rt.block_on(self.fs.mkdir(parent.0, name_str)) {
            Ok(attr) => reply.entry(&ATTR_TTL, &self.to_file_attr(&attr), Generation(0)),
            Err(e) => reply.error(Self::err(e)),
        }
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let Some(name_str) = name.to_str() else {
            reply.error(Errno::EINVAL);
            return;
        };
        match self.rt.block_on(self.fs.rmdir(parent.0, name_str)) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(Self::err(e)),
        }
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
        let Some(name_str) = name.to_str() else {
            reply.error(Errno::EINVAL);
            return;
        };
        let open_flags = Self::parse_open_flags(flags);
        match self
            .rt
            .block_on(self.fs.create(parent.0, name_str, open_flags))
        {
            Ok((attr, fh)) => reply.created(
                &ATTR_TTL,
                &self.to_file_attr(&attr),
                Generation(0),
                FileHandle(fh),
                FopenFlags::empty(),
            ),
            Err(e) => reply.error(Self::err(e)),
        }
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
        match self.rt.block_on(self.fs.open(ino.0, open_flags)) {
            Ok(fh) => reply.opened(FileHandle(fh), FopenFlags::empty()),
            Err(e) => reply.error(Self::err(e)),
        }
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
        match self
            .rt
            .block_on(self.fs.read(ino.0, fh.0, offset, size as usize))
        {
            Ok(data) => reply.data(&data),
            Err(e) => reply.error(Self::err(e)),
        }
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
        match self.rt.block_on(self.fs.write(ino.0, fh.0, offset, data)) {
            Ok(n) => reply.written(n as u32),
            Err(e) => reply.error(Self::err(e)),
        }
    }

    fn flush(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _lock_owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        match self.rt.block_on(self.fs.flush(ino.0, fh.0)) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(Self::err(e)),
        }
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
        match self.rt.block_on(self.fs.release(ino.0, fh.0)) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(Self::err(e)),
        }
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let Some(name_str) = name.to_str() else {
            reply.error(Errno::EINVAL);
            return;
        };
        match self.rt.block_on(self.fs.unlink(parent.0, name_str)) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(Self::err(e)),
        }
    }

    fn rename(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        _flags: RenameFlags,
        _owner: Option<Owner>,
        reply: ReplyEmpty,
    ) {
        let (Some(old_name), Some(new_name)) = (name.to_str(), newname.to_str()) else {
            reply.error(Errno::EINVAL);
            return;
        };
        match self
            .rt
            .block_on(self.fs.rename(parent.0, old_name, newparent.0, new_name))
        {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(Self::err(e)),
        }
    }

    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let bsize = 65536u32;
        let blocks = 1024 * 1024 * 16u64;
        reply.statfs(
            blocks, blocks, blocks, 1_000_000, 1_000_000, bsize, 255, bsize,
        );
    }
}
