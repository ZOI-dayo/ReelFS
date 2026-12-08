use std::collections::HashMap;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use tokio::runtime::Handle;

use crate::error::ReelError;
use crate::fs::{FsAttr, FsFileType, OpenFlags, ROOT_INO, VirtualMediaFs};

#[repr(C)]
struct ReelfsStat {
    ino: u64,
    size: u64,
    created_at: i64,
    modified_at: i64,
    mode: u32,
    nlink: u32,
    uid: u32,
    gid: u32,
}

type ReelfsFillerFn = unsafe extern "C" fn(
    filler_ctx: *mut c_void,
    name: *const c_char,
    mode: u32,
    ino: u64,
) -> c_int;

#[repr(C)]
struct ReelfsOps {
    rust_ctx: *mut c_void,
    getattr: unsafe extern "C" fn(*mut c_void, *const c_char, *mut ReelfsStat) -> c_int,
    readdir: unsafe extern "C" fn(*mut c_void, *const c_char, *mut c_void, ReelfsFillerFn) -> c_int,
    mkdir: unsafe extern "C" fn(*mut c_void, *const c_char, u32) -> c_int,
    rmdir: unsafe extern "C" fn(*mut c_void, *const c_char) -> c_int,
    create: unsafe extern "C" fn(*mut c_void, *const c_char, u32, c_int, *mut u64) -> c_int,
    open: unsafe extern "C" fn(*mut c_void, *const c_char, c_int, *mut u64, *mut c_int) -> c_int,
    read: unsafe extern "C" fn(*mut c_void, *const c_char, u64, u64, *mut u8, usize) -> i64,
    write: unsafe extern "C" fn(*mut c_void, *const c_char, u64, u64, *const u8, usize) -> i64,
    flush: unsafe extern "C" fn(*mut c_void, *const c_char, u64) -> c_int,
    fsync: unsafe extern "C" fn(*mut c_void, *const c_char, u64) -> c_int,
    release: unsafe extern "C" fn(*mut c_void, *const c_char, u64) -> c_int,
    unlink: unsafe extern "C" fn(*mut c_void, *const c_char) -> c_int,
    rename: unsafe extern "C" fn(*mut c_void, *const c_char, *const c_char) -> c_int,
    truncate: unsafe extern "C" fn(*mut c_void, *const c_char, u64) -> c_int,
    ftruncate: unsafe extern "C" fn(*mut c_void, *const c_char, u64, u64) -> c_int,
}

#[repr(C)]
struct ReelfsFuseHandle {
    _private: [u8; 0],
}

unsafe extern "C" {
    fn reelfs_fuse_mount(
        mountpoint: *const c_char,
        allow_other: c_int,
        ops: *const ReelfsOps,
    ) -> *mut ReelfsFuseHandle;
    fn reelfs_fuse_run(handle: *mut ReelfsFuseHandle) -> c_int;
    fn reelfs_fuse_unmount(handle: *mut ReelfsFuseHandle);
    fn reelfs_fuse_destroy(handle: *mut ReelfsFuseHandle);
}

struct BridgeCtx<F: VirtualMediaFs> {
    fs: Arc<F>,
    rt: Handle,
    uid: u32,
    gid: u32,
    path_ino: RwLock<HashMap<String, u64>>,
}

impl<F: VirtualMediaFs> BridgeCtx<F> {
    fn new(fs: Arc<F>, rt: Handle) -> Self {
        let uid = unsafe { libc::geteuid() };
        let gid = unsafe { libc::getegid() };
        let mut init_map = HashMap::new();
        init_map.insert(String::new(), ROOT_INO);
        Self {
            fs,
            rt,
            uid,
            gid,
            path_ino: RwLock::new(init_map),
        }
    }

    fn err(e: ReelError) -> c_int {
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
        -errno
    }

    fn to_reelfs_stat(&self, attr: &FsAttr) -> ReelfsStat {
        let (type_bits, nlink) = match attr.kind {
            FsFileType::Directory => (libc::S_IFDIR as u32, 2),
            FsFileType::RegularFile => (libc::S_IFREG as u32, 1),
        };
        ReelfsStat {
            ino: attr.ino,
            size: attr.size,
            created_at: attr.created_at,
            modified_at: attr.modified_at,
            mode: type_bits | u32::from(attr.perm),
            nlink,
            uid: self.uid,
            gid: self.gid,
        }
    }

    fn parse_open_flags(flags: c_int) -> OpenFlags {
        let accmode = flags & libc::O_ACCMODE;
        OpenFlags {
            read: accmode == libc::O_RDONLY || accmode == libc::O_RDWR,
            write: accmode == libc::O_WRONLY || accmode == libc::O_RDWR,
            truncate: (flags & libc::O_TRUNC) != 0,
            exclusive: (flags & libc::O_EXCL) != 0,
            append: (flags & libc::O_APPEND) != 0,
        }
    }

    fn clean_rel(path: &str) -> &str {
        path.trim_matches('/')
    }

    fn invalidate_prefix(&self, clean: &str) {
        if let Ok(mut map) = self.path_ino.write() {
            map.remove(clean);
            let prefix = format!("{clean}/");
            map.retain(|k, _| !k.starts_with(&prefix));
        }
    }

    fn resolve_ino(&self, path: &str) -> std::result::Result<u64, ReelError> {
        let clean = Self::clean_rel(path);
        if clean.is_empty() {
            return Ok(ROOT_INO);
        }
        if let Ok(map) = self.path_ino.read()
            && let Some(&ino) = map.get(clean)
        {
            return Ok(ino);
        }
        self.resolve_ino_uncached(clean)
    }

    fn resolve_ino_uncached(&self, clean: &str) -> std::result::Result<u64, ReelError> {
        if clean.is_empty() {
            return Ok(ROOT_INO);
        }
        let mut cur_ino = ROOT_INO;
        let mut acc = String::new();
        for seg in clean.split('/') {
            if seg.is_empty() {
                continue;
            }
            let attr = self.rt.block_on(self.fs.lookup(cur_ino, seg))?;
            cur_ino = attr.ino;
            if !acc.is_empty() {
                acc.push('/');
            }
            acc.push_str(seg);
            if let Ok(mut map) = self.path_ino.write() {
                map.insert(acc.clone(), cur_ino);
            }
        }
        Ok(cur_ino)
    }

    fn resolve_parent_and_name(&self, path: &str) -> std::result::Result<(u64, String), ReelError> {
        let clean = Self::clean_rel(path);
        if clean.is_empty() {
            return Err(ReelError::InvalidArgument("empty path".into()));
        }
        let (parent, name) = match clean.rsplit_once('/') {
            Some((p, n)) => (p, n),
            None => ("", clean),
        };
        let parent_ino = self.resolve_ino(parent)?;
        Ok((parent_ino, name.to_string()))
    }
}

unsafe fn cstr_to_str<'a>(ptr: *const c_char) -> std::result::Result<&'a str, c_int> {
    if ptr.is_null() {
        return Err(-libc::EINVAL);
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|_| -libc::EINVAL)
}

unsafe fn with_ctx<F: VirtualMediaFs, R>(
    ctx_ptr: *mut c_void,
    default_err: R,
    f: impl FnOnce(&BridgeCtx<F>) -> R,
) -> R {
    if ctx_ptr.is_null() {
        return default_err;
    }
    let ctx = unsafe { &*(ctx_ptr as *const BridgeCtx<F>) };
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(ctx))).unwrap_or(default_err)
}

unsafe extern "C" fn cb_getattr<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    st_out: *mut ReelfsStat,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -libc::EINVAL;
            };
            let clean = BridgeCtx::<F>::clean_rel(p);
            let res = match ctx.resolve_ino(clean) {
                Ok(ino) => match ctx.rt.block_on(ctx.fs.getattr(ino)) {
                    Ok(attr) => Ok(attr),
                    Err(ReelError::NotFound(_)) => {
                        ctx.invalidate_prefix(clean);
                        ctx.resolve_ino_uncached(clean)
                            .and_then(|ino2| ctx.rt.block_on(ctx.fs.getattr(ino2)))
                    }
                    Err(e) => Err(e),
                },
                Err(e) => Err(e),
            };
            match res {
                Ok(attr) => {
                    *st_out = ctx.to_reelfs_stat(&attr);
                    0
                }
                Err(e) => BridgeCtx::<F>::err(e),
            }
        })
    }
}

unsafe extern "C" fn cb_readdir<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    filler_ctx: *mut c_void,
    filler: ReelfsFillerFn,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -libc::EINVAL;
            };
            let ino = match ctx.resolve_ino(p) {
                Ok(ino) => ino,
                Err(e) => return BridgeCtx::<F>::err(e),
            };
            let entries = match ctx.rt.block_on(ctx.fs.readdir(ino)) {
                Ok(e) => e,
                Err(e) => return BridgeCtx::<F>::err(e),
            };
            for entry in entries {
                let Ok(cname) = CString::new(entry.name) else {
                    continue;
                };
                let mode = match entry.kind {
                    FsFileType::Directory => (libc::S_IFDIR as u32) | 0o755,
                    FsFileType::RegularFile => (libc::S_IFREG as u32) | 0o644,
                };
                if filler(filler_ctx, cname.as_ptr(), mode, entry.ino) != 0 {
                    break;
                }
            }
            0
        })
    }
}

unsafe extern "C" fn cb_mkdir<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    _mode: u32,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -libc::EINVAL;
            };
            let (parent, name) = match ctx.resolve_parent_and_name(p) {
                Ok(v) => v,
                Err(e) => return BridgeCtx::<F>::err(e),
            };
            match ctx.rt.block_on(ctx.fs.mkdir(parent, &name)) {
                Ok(attr) => {
                    if let Ok(mut map) = ctx.path_ino.write() {
                        map.insert(BridgeCtx::<F>::clean_rel(p).to_string(), attr.ino);
                    }
                    0
                }
                Err(e) => BridgeCtx::<F>::err(e),
            }
        })
    }
}

unsafe extern "C" fn cb_rmdir<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -libc::EINVAL;
            };
            let (parent, name) = match ctx.resolve_parent_and_name(p) {
                Ok(v) => v,
                Err(e) => return BridgeCtx::<F>::err(e),
            };
            match ctx.rt.block_on(ctx.fs.rmdir(parent, &name)) {
                Ok(()) => {
                    ctx.invalidate_prefix(BridgeCtx::<F>::clean_rel(p));
                    0
                }
                Err(e) => BridgeCtx::<F>::err(e),
            }
        })
    }
}

unsafe extern "C" fn cb_create<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    _mode: u32,
    flags: c_int,
    fh_out: *mut u64,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -libc::EINVAL;
            };
            let (parent, name) = match ctx.resolve_parent_and_name(p) {
                Ok(v) => v,
                Err(e) => return BridgeCtx::<F>::err(e),
            };
            let open_flags = BridgeCtx::<F>::parse_open_flags(flags);
            match ctx.rt.block_on(ctx.fs.create(parent, &name, open_flags)) {
                Ok((attr, fh)) => {
                    if let Ok(mut map) = ctx.path_ino.write() {
                        map.insert(BridgeCtx::<F>::clean_rel(p).to_string(), attr.ino);
                    }
                    *fh_out = fh;
                    0
                }
                Err(e) => BridgeCtx::<F>::err(e),
            }
        })
    }
}

unsafe extern "C" fn cb_open<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    flags: c_int,
    fh_out: *mut u64,
    keep_cache_out: *mut c_int,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -libc::EINVAL;
            };
            let ino = match ctx.resolve_ino(p) {
                Ok(ino) => ino,
                Err(e) => return BridgeCtx::<F>::err(e),
            };
            let open_flags = BridgeCtx::<F>::parse_open_flags(flags);
            match ctx.rt.block_on(ctx.fs.open(ino, open_flags)) {
                Ok(fh) => {
                    *fh_out = fh;
                    *keep_cache_out = c_int::from(open_flags.read && !open_flags.write);
                    0
                }
                Err(e) => BridgeCtx::<F>::err(e),
            }
        })
    }
}

unsafe extern "C" fn cb_read<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    fh: u64,
    offset: u64,
    buf: *mut u8,
    size: usize,
) -> i64 {
    unsafe {
        with_ctx::<F, i64>(ctx_ptr, -i64::from(libc::EIO), |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -i64::from(libc::EINVAL);
            };
            let ino = match ctx.resolve_ino(p) {
                Ok(ino) => ino,
                Err(e) => return i64::from(BridgeCtx::<F>::err(e)),
            };
            match ctx.rt.block_on(ctx.fs.read(ino, fh, offset, size)) {
                Ok(data) => {
                    let n = data.len().min(size);
                    if n > 0 {
                        std::ptr::copy_nonoverlapping(data.as_ptr(), buf, n);
                    }
                    n as i64
                }
                Err(e) => i64::from(BridgeCtx::<F>::err(e)),
            }
        })
    }
}

unsafe extern "C" fn cb_write<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    fh: u64,
    offset: u64,
    buf: *const u8,
    size: usize,
) -> i64 {
    unsafe {
        with_ctx::<F, i64>(ctx_ptr, -i64::from(libc::EIO), |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -i64::from(libc::EINVAL);
            };
            let ino = match ctx.resolve_ino(p) {
                Ok(ino) => ino,
                Err(e) => return i64::from(BridgeCtx::<F>::err(e)),
            };
            let slice = if size == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(buf, size)
            };
            match ctx.rt.block_on(ctx.fs.write(ino, fh, offset, slice)) {
                Ok(n) => n as i64,
                Err(e) => i64::from(BridgeCtx::<F>::err(e)),
            }
        })
    }
}

unsafe extern "C" fn cb_flush<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    fh: u64,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -libc::EINVAL;
            };
            let ino = ctx.resolve_ino(p).unwrap_or(ROOT_INO);
            match ctx.rt.block_on(ctx.fs.flush(ino, fh)) {
                Ok(()) => 0,
                Err(e) => BridgeCtx::<F>::err(e),
            }
        })
    }
}

unsafe extern "C" fn cb_release<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    fh: u64,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -libc::EINVAL;
            };
            let ino = ctx.resolve_ino(p).unwrap_or(ROOT_INO);
            match ctx.rt.block_on(ctx.fs.release(ino, fh)) {
                Ok(()) => 0,
                Err(e) => BridgeCtx::<F>::err(e),
            }
        })
    }
}

unsafe extern "C" fn cb_unlink<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -libc::EINVAL;
            };
            let (parent, name) = match ctx.resolve_parent_and_name(p) {
                Ok(v) => v,
                Err(e) => return BridgeCtx::<F>::err(e),
            };
            match ctx.rt.block_on(ctx.fs.unlink(parent, &name)) {
                Ok(()) => {
                    ctx.invalidate_prefix(BridgeCtx::<F>::clean_rel(p));
                    0
                }
                Err(e) => BridgeCtx::<F>::err(e),
            }
        })
    }
}

unsafe extern "C" fn cb_rename<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    old_path: *const c_char,
    new_path: *const c_char,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let (Ok(old_p), Ok(new_p)) = (cstr_to_str(old_path), cstr_to_str(new_path)) else {
                return -libc::EINVAL;
            };
            let (old_parent, old_name) = match ctx.resolve_parent_and_name(old_p) {
                Ok(v) => v,
                Err(e) => return BridgeCtx::<F>::err(e),
            };
            let (new_parent, new_name) = match ctx.resolve_parent_and_name(new_p) {
                Ok(v) => v,
                Err(e) => return BridgeCtx::<F>::err(e),
            };
            match ctx
                .rt
                .block_on(ctx.fs.rename(old_parent, &old_name, new_parent, &new_name))
            {
                Ok(()) => {
                    ctx.invalidate_prefix(BridgeCtx::<F>::clean_rel(old_p));
                    ctx.invalidate_prefix(BridgeCtx::<F>::clean_rel(new_p));
                    0
                }
                Err(e) => BridgeCtx::<F>::err(e),
            }
        })
    }
}

unsafe extern "C" fn cb_truncate<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    size: u64,
) -> c_int {
    unsafe {
        with_ctx::<F, c_int>(ctx_ptr, -libc::EIO, |ctx| {
            let Ok(p) = cstr_to_str(path) else {
                return -libc::EINVAL;
            };
            let ino = match ctx.resolve_ino(p) {
                Ok(ino) => ino,
                Err(e) => return BridgeCtx::<F>::err(e),
            };
            match ctx.rt.block_on(ctx.fs.setattr_size(ino, size)) {
                Ok(_) => 0,
                Err(e) => BridgeCtx::<F>::err(e),
            }
        })
    }
}

unsafe extern "C" fn cb_ftruncate<F: VirtualMediaFs>(
    ctx_ptr: *mut c_void,
    path: *const c_char,
    size: u64,
    _fh: u64,
) -> c_int {
    unsafe { cb_truncate::<F>(ctx_ptr, path, size) }
}

pub struct MacosFuseSession<F: VirtualMediaFs> {
    handle: Arc<std::sync::Mutex<Option<SendHandle>>>,
    ctx: *mut BridgeCtx<F>,
}

struct SendHandle(*mut ReelfsFuseHandle);
unsafe impl Send for SendHandle {}
unsafe impl Sync for SendHandle {}

unsafe impl<F: VirtualMediaFs> Send for MacosFuseSession<F> {}

#[derive(Clone)]
pub struct MacosUnmounter {
    handle: Arc<std::sync::Mutex<Option<SendHandle>>>,
}

impl MacosUnmounter {
    pub fn unmount(self) {
        if let Ok(guard) = self.handle.lock()
            && let Some(ref sh) = *guard
            && !sh.0.is_null()
        {
            unsafe { reelfs_fuse_unmount(sh.0) };
        }
    }
}

impl<F: VirtualMediaFs> MacosFuseSession<F> {
    pub fn mount(fs: Arc<F>, rt: Handle, mountpoint: &Path, allow_other: bool) -> Result<Self> {
        let mp_str = mountpoint
            .to_str()
            .context("mountpoint path must be valid UTF-8")?;
        let mp_cstr = CString::new(mp_str).context("mountpoint contains null byte")?;

        let ctx = Box::into_raw(Box::new(BridgeCtx::new(fs, rt)));
        let ops = ReelfsOps {
            rust_ctx: ctx.cast::<c_void>(),
            getattr: cb_getattr::<F>,
            readdir: cb_readdir::<F>,
            mkdir: cb_mkdir::<F>,
            rmdir: cb_rmdir::<F>,
            create: cb_create::<F>,
            open: cb_open::<F>,
            read: cb_read::<F>,
            write: cb_write::<F>,
            flush: cb_flush::<F>,
            fsync: cb_flush::<F>,
            release: cb_release::<F>,
            unlink: cb_unlink::<F>,
            rename: cb_rename::<F>,
            truncate: cb_truncate::<F>,
            ftruncate: cb_ftruncate::<F>,
        };

        let handle = unsafe { reelfs_fuse_mount(mp_cstr.as_ptr(), c_int::from(allow_other), &ops) };
        if handle.is_null() {
            unsafe {
                drop(Box::from_raw(ctx));
            }
            anyhow::bail!(
                "failed to mount FUSE filesystem at {} (ensure FUSE-T or macFUSE is installed)",
                mountpoint.display()
            );
        }

        Ok(Self {
            handle: Arc::new(std::sync::Mutex::new(Some(SendHandle(handle)))),
            ctx,
        })
    }

    pub fn unmount_callable(&self) -> MacosUnmounter {
        MacosUnmounter {
            handle: Arc::clone(&self.handle),
        }
    }

    pub fn run(self) -> std::io::Result<()> {
        let raw_handle = {
            let guard = self
                .handle
                .lock()
                .map_err(|_| std::io::Error::other("lock poisoned"))?;
            guard.as_ref().map(|s| s.0).unwrap_or(std::ptr::null_mut())
        };
        let rc = if raw_handle.is_null() {
            -libc::EINVAL
        } else {
            unsafe { reelfs_fuse_run(raw_handle) }
        };
        let taken = self.handle.lock().ok().and_then(|mut g| g.take());
        unsafe {
            if let Some(sh) = taken {
                reelfs_fuse_destroy(sh.0);
            }
            drop(Box::from_raw(self.ctx));
        }
        if rc == 0 {
            Ok(())
        } else {
            Err(std::io::Error::from_raw_os_error(-rc))
        }
    }
}
