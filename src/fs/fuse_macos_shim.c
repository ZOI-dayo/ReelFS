#define FUSE_USE_VERSION 26
#ifndef _FILE_OFFSET_BITS
#define _FILE_OFFSET_BITS 64
#endif

#include <errno.h>
#include <fcntl.h>
#include <fuse.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

typedef struct ReelfsStat {
    uint64_t ino;
    uint64_t size;
    int64_t created_at;
    int64_t modified_at;
    uint32_t mode;
    uint32_t nlink;
    uint32_t uid;
    uint32_t gid;
} ReelfsStat;

typedef int (*ReelfsFillerFn)(void *filler_ctx, const char *name, uint32_t mode, uint64_t ino);

typedef struct ReelfsOps {
    void *rust_ctx;
    int (*getattr)(void *ctx, const char *path, ReelfsStat *st);
    int (*readdir)(void *ctx, const char *path, void *filler_ctx, ReelfsFillerFn filler);
    int (*mkdir)(void *ctx, const char *path, uint32_t mode);
    int (*rmdir)(void *ctx, const char *path);
    int (*create)(void *ctx, const char *path, uint32_t mode, int flags, uint64_t *fh_out);
    int (*open)(void *ctx, const char *path, int flags, uint64_t *fh_out, int *keep_cache_out);
    int64_t (*read)(void *ctx, const char *path, uint64_t fh, uint64_t offset, uint8_t *buf, size_t size);
    int64_t (*write)(void *ctx, const char *path, uint64_t fh, uint64_t offset, const uint8_t *buf, size_t size);
    int (*flush)(void *ctx, const char *path, uint64_t fh);
    int (*fsync)(void *ctx, const char *path, uint64_t fh);
    int (*release)(void *ctx, const char *path, uint64_t fh);
    int (*unlink)(void *ctx, const char *path);
    int (*rename)(void *ctx, const char *old_path, const char *new_path);
    int (*truncate)(void *ctx, const char *path, uint64_t size);
    int (*ftruncate)(void *ctx, const char *path, uint64_t size, uint64_t fh);
} ReelfsOps;

typedef struct ReelfsFuseHandle {
    struct fuse *fuse;
    struct fuse_chan *ch;
    char *mountpoint;
    ReelfsOps ops;
} ReelfsFuseHandle;

typedef struct ReaddirBridge {
    void *buf;
    fuse_fill_dir_t filler;
} ReaddirBridge;

static ReelfsOps *get_ops(void) {
    struct fuse_context *fc = fuse_get_context();
    return fc ? (ReelfsOps *)fc->private_data : NULL;
}

static int call_filler(void *filler_ctx, const char *name, uint32_t mode, uint64_t ino) {
    ReaddirBridge *rb = (ReaddirBridge *)filler_ctx;
    struct stat st;
    memset(&st, 0, sizeof(st));
    st.st_ino = (ino_t)ino;
    st.st_mode = (mode_t)mode;
    return rb->filler(rb->buf, name, &st, 0);
}

static int shim_getattr(const char *path, struct stat *stbuf) {
    ReelfsOps *ops = get_ops();
    if (!ops) return -EIO;
    ReelfsStat rst;
    memset(&rst, 0, sizeof(rst));
    int rc = ops->getattr(ops->rust_ctx, path, &rst);
    if (rc != 0) return rc;

    memset(stbuf, 0, sizeof(*stbuf));
    stbuf->st_ino = (ino_t)rst.ino;
    stbuf->st_mode = (mode_t)rst.mode;
    stbuf->st_nlink = (nlink_t)rst.nlink;
    stbuf->st_uid = (uid_t)rst.uid;
    stbuf->st_gid = (gid_t)rst.gid;
    stbuf->st_size = (off_t)rst.size;
    stbuf->st_blocks = (blkcnt_t)((rst.size + 511) / 512);
    stbuf->st_blksize = 65536;
    stbuf->st_atime = (time_t)(rst.modified_at > 0 ? rst.modified_at : 0);
    stbuf->st_mtime = (time_t)(rst.modified_at > 0 ? rst.modified_at : 0);
    stbuf->st_ctime = (time_t)(rst.created_at > 0 ? rst.created_at : 0);
    return 0;
}

static int shim_readdir(const char *path, void *buf, fuse_fill_dir_t filler, off_t offset, struct fuse_file_info *fi) {
    (void)offset;
    (void)fi;
    ReelfsOps *ops = get_ops();
    if (!ops) return -EIO;
    ReaddirBridge rb = { .buf = buf, .filler = filler };
    return ops->readdir(ops->rust_ctx, path, &rb, call_filler);
}

static int shim_mkdir(const char *path, mode_t mode) {
    ReelfsOps *ops = get_ops();
    return ops ? ops->mkdir(ops->rust_ctx, path, (uint32_t)mode) : -EIO;
}

static int shim_rmdir(const char *path) {
    ReelfsOps *ops = get_ops();
    return ops ? ops->rmdir(ops->rust_ctx, path) : -EIO;
}

static int shim_create(const char *path, mode_t mode, struct fuse_file_info *fi) {
    ReelfsOps *ops = get_ops();
    if (!ops) return -EIO;
    uint64_t fh = 0;
    int rc = ops->create(ops->rust_ctx, path, (uint32_t)mode, fi ? fi->flags : O_WRONLY | O_CREAT | O_TRUNC, &fh);
    if (rc == 0 && fi) {
        fi->fh = fh;
    }
    return rc;
}

static int shim_open(const char *path, struct fuse_file_info *fi) {
    ReelfsOps *ops = get_ops();
    if (!ops) return -EIO;
    uint64_t fh = 0;
    int keep_cache = 0;
    int rc = ops->open(ops->rust_ctx, path, fi ? fi->flags : O_RDONLY, &fh, &keep_cache);
    if (rc == 0 && fi) {
        fi->fh = fh;
        if (keep_cache) {
            fi->keep_cache = 1;
        }
    }
    return rc;
}

static int shim_read(const char *path, char *buf, size_t size, off_t offset, struct fuse_file_info *fi) {
    ReelfsOps *ops = get_ops();
    if (!ops) return -EIO;
    if (offset < 0) return -EINVAL;
    int64_t n = ops->read(ops->rust_ctx, path, fi ? fi->fh : 0, (uint64_t)offset, (uint8_t *)buf, size);
    return (int)n;
}

static int shim_write(const char *path, const char *buf, size_t size, off_t offset, struct fuse_file_info *fi) {
    ReelfsOps *ops = get_ops();
    if (!ops) return -EIO;
    if (offset < 0) return -EINVAL;
    int64_t n = ops->write(ops->rust_ctx, path, fi ? fi->fh : 0, (uint64_t)offset, (const uint8_t *)buf, size);
    return (int)n;
}

static int shim_flush(const char *path, struct fuse_file_info *fi) {
    ReelfsOps *ops = get_ops();
    return ops ? ops->flush(ops->rust_ctx, path, fi ? fi->fh : 0) : -EIO;
}

static int shim_fsync(const char *path, int isdatasync, struct fuse_file_info *fi) {
    (void)isdatasync;
    ReelfsOps *ops = get_ops();
    return ops ? ops->fsync(ops->rust_ctx, path, fi ? fi->fh : 0) : -EIO;
}

static int shim_release(const char *path, struct fuse_file_info *fi) {
    ReelfsOps *ops = get_ops();
    return ops ? ops->release(ops->rust_ctx, path, fi ? fi->fh : 0) : -EIO;
}

static int shim_unlink(const char *path) {
    ReelfsOps *ops = get_ops();
    return ops ? ops->unlink(ops->rust_ctx, path) : -EIO;
}

static int shim_rename(const char *old_path, const char *new_path) {
    ReelfsOps *ops = get_ops();
    return ops ? ops->rename(ops->rust_ctx, old_path, new_path) : -EIO;
}

static int shim_truncate(const char *path, off_t size) {
    if (size < 0) return -EINVAL;
    ReelfsOps *ops = get_ops();
    return ops ? ops->truncate(ops->rust_ctx, path, (uint64_t)size) : -EIO;
}

static int shim_ftruncate(const char *path, off_t size, struct fuse_file_info *fi) {
    if (size < 0) return -EINVAL;
    ReelfsOps *ops = get_ops();
    return ops ? ops->ftruncate(ops->rust_ctx, path, (uint64_t)size, fi ? fi->fh : 0) : -EIO;
}

static int shim_chmod(const char *path, mode_t mode) {
    (void)path;
    (void)mode;
    return 0;
}

static int shim_chown(const char *path, uid_t uid, gid_t gid) {
    (void)path;
    (void)uid;
    (void)gid;
    return 0;
}

static int shim_utimens(const char *path, const struct timespec tv[2]) {
    (void)path;
    (void)tv;
    return 0;
}

static int shim_statfs(const char *path, struct statvfs *stbuf) {
    (void)path;
    memset(stbuf, 0, sizeof(*stbuf));
    stbuf->f_bsize = 65536;
    stbuf->f_frsize = 65536;
    stbuf->f_blocks = 1024ULL * 1024ULL * 16ULL;
    stbuf->f_bfree = stbuf->f_blocks;
    stbuf->f_bavail = stbuf->f_blocks;
    stbuf->f_files = 1000000;
    stbuf->f_ffree = 1000000;
    stbuf->f_namemax = 255;
    return 0;
}

ReelfsFuseHandle *reelfs_fuse_mount(const char *mountpoint, int allow_other, const ReelfsOps *ops) {
    if (!mountpoint || !ops) return NULL;

    ReelfsFuseHandle *handle = (ReelfsFuseHandle *)calloc(1, sizeof(ReelfsFuseHandle));
    if (!handle) return NULL;

    handle->ops = *ops;
    handle->mountpoint = strdup(mountpoint);
    if (!handle->mountpoint) {
        free(handle);
        return NULL;
    }

    struct fuse_operations fops;
    memset(&fops, 0, sizeof(fops));
    fops.getattr = shim_getattr;
    fops.readdir = shim_readdir;
    fops.mkdir = shim_mkdir;
    fops.rmdir = shim_rmdir;
    fops.create = shim_create;
    fops.open = shim_open;
    fops.read = shim_read;
    fops.write = shim_write;
    fops.flush = shim_flush;
    fops.fsync = shim_fsync;
    fops.release = shim_release;
    fops.unlink = shim_unlink;
    fops.rename = shim_rename;
    fops.truncate = shim_truncate;
    fops.ftruncate = shim_ftruncate;
    fops.chmod = shim_chmod;
    fops.chown = shim_chown;
    fops.utimens = shim_utimens;
    fops.statfs = shim_statfs;

    const char *opts_str = allow_other
        ? "fsname=reelfs,default_permissions,allow_other"
        : "fsname=reelfs,default_permissions";

    struct fuse_args args = FUSE_ARGS_INIT(0, NULL);
    if (fuse_opt_add_arg(&args, "reelfs") != 0 ||
        fuse_opt_add_arg(&args, "-o") != 0 ||
        fuse_opt_add_arg(&args, opts_str) != 0) {
        fuse_opt_free_args(&args);
        free(handle->mountpoint);
        free(handle);
        return NULL;
    }

    handle->ch = fuse_mount(mountpoint, &args);
    if (!handle->ch) {
        fuse_opt_free_args(&args);
        free(handle->mountpoint);
        free(handle);
        return NULL;
    }

    handle->fuse = fuse_new(handle->ch, &args, &fops, sizeof(fops), &handle->ops);
    fuse_opt_free_args(&args);
    if (!handle->fuse) {
        fuse_unmount(handle->mountpoint, handle->ch);
        free(handle->mountpoint);
        free(handle);
        return NULL;
    }

    return handle;
}

int reelfs_fuse_run(ReelfsFuseHandle *handle) {
    if (!handle || !handle->fuse) return -EINVAL;
    return fuse_loop_mt(handle->fuse);
}

void reelfs_fuse_unmount(ReelfsFuseHandle *handle) {
    if (!handle) return;
    if (handle->fuse) {
        fuse_exit(handle->fuse);
    }
    if (handle->ch && handle->mountpoint) {
        fuse_unmount(handle->mountpoint, handle->ch);
        handle->ch = NULL;
    }
}

void reelfs_fuse_destroy(ReelfsFuseHandle *handle) {
    if (!handle) return;
    if (handle->fuse) {
        fuse_destroy(handle->fuse);
        handle->fuse = NULL;
    }
    free(handle->mountpoint);
    free(handle);
}
