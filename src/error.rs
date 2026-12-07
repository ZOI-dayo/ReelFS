use thiserror::Error;

#[derive(Debug, Error)]
pub enum ReelError {
    #[error("not found: {0}")]
    NotFound(String),

    #[error("already exists: {0}")]
    AlreadyExists(String),

    #[error("not a directory: {0}")]
    NotADirectory(String),

    #[error("is a directory: {0}")]
    IsADirectory(String),

    #[error("directory not empty: {0}")]
    DirectoryNotEmpty(String),

    #[error("permission denied: {0}")]
    PermissionDenied(String),

    #[error("operation not supported: {0}")]
    NotSupported(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("resource busy: {0}")]
    Busy(String),

    #[error("storage error: {0}")]
    Storage(#[from] object_store::Error),

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, ReelError>;

impl ReelError {
    #[cfg(unix)]
    pub fn to_errno(&self) -> libc::c_int {
        match self {
            ReelError::NotFound(_) => libc::ENOENT,
            ReelError::AlreadyExists(_) => libc::EEXIST,
            ReelError::NotADirectory(_) => libc::ENOTDIR,
            ReelError::IsADirectory(_) => libc::EISDIR,
            ReelError::DirectoryNotEmpty(_) => libc::ENOTEMPTY,
            ReelError::PermissionDenied(_) => libc::EACCES,
            ReelError::NotSupported(_) => libc::EOPNOTSUPP,
            ReelError::InvalidArgument(_) => libc::EINVAL,
            ReelError::Busy(_) => libc::EBUSY,
            ReelError::Storage(_) | ReelError::Serialization(_) | ReelError::Io(_) => libc::EIO,
        }
    }
}
