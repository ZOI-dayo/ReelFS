use std::io;
use std::os::fd::AsFd;
use std::os::fd::BorrowedFd;
use std::sync::{Arc, Mutex};

use nix::errno::Errno;
use nix::sys::stat::{SFlag, fstat};

use crate::dev_fuse::DevFuse;
use crate::passthrough::BackingId;

const FUSE_IN_HEADER_SIZE: usize = 40;

fn fd_is_socket(fd: BorrowedFd<'_>) -> bool {
    match fstat(fd) {
        Ok(st) => SFlag::from_bits_truncate(st.st_mode).contains(SFlag::S_IFSOCK),
        Err(_) => false,
    }
}

/// A raw communication channel to the FUSE kernel driver
#[derive(Debug, Clone)]
pub(crate) struct Channel {
    device: Arc<DevFuse>,
    is_socket: bool,
    recv_lock: Arc<Mutex<()>>,
    send_lock: Arc<Mutex<()>>,
}

impl AsFd for Channel {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.device.as_fd()
    }
}

impl Channel {
    /// Create a new communication channel to the kernel driver by mounting the
    /// given path. The kernel driver will delegate filesystem operations of
    /// the given path to the channel.
    pub(crate) fn new(device: Arc<DevFuse>) -> Self {
        let is_socket = fd_is_socket(device.as_fd());
        Self {
            device,
            is_socket,
            recv_lock: Arc::new(Mutex::new(())),
            send_lock: Arc::new(Mutex::new(())),
        }
    }

    /// Receives data up to the capacity of the given buffer (can block).
    fn receive(&self, buffer: &mut [u8]) -> nix::Result<usize> {
        nix::unistd::read(&self.device, buffer)
    }

    fn read_exact_retrying(&self, mut buf: &mut [u8], allow_eof_at_start: bool) -> nix::Result<bool> {
        let mut at_start = true;
        while !buf.is_empty() {
            match nix::unistd::read(&self.device, buf) {
                Ok(0) => {
                    if allow_eof_at_start && at_start {
                        return Ok(false);
                    }
                    return Err(Errno::ENODEV);
                }
                Ok(n) => {
                    at_start = false;
                    buf = &mut buf[n..];
                }
                Err(Errno::ENOENT | Errno::EINTR | Errno::EAGAIN) => continue,
                Err(err) => return Err(err),
            }
        }
        Ok(true)
    }

    /// Receives data up to the capacity of the given buffer (can block),
    /// retrying on errors that are safe to retry (ENOENT, EINTR, EAGAIN).
    pub(crate) fn receive_retrying(&self, buffer: &mut [u8]) -> nix::Result<usize> {
        if !self.is_socket {
            loop {
                match self.receive(buffer) {
                    Ok(size) => return Ok(size),
                    Err(Errno::ENOENT | Errno::EINTR | Errno::EAGAIN) => continue,
                    Err(err) => return Err(err),
                }
            }
        }

        if buffer.len() < FUSE_IN_HEADER_SIZE {
            return Err(Errno::EINVAL);
        }

        let _recv_guard = self.recv_lock.lock().map_err(|_| Errno::EIO)?;

        if !self.read_exact_retrying(&mut buffer[..FUSE_IN_HEADER_SIZE], true)? {
            return Err(Errno::ENODEV);
        }

        let total_len =
            u32::from_ne_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]) as usize;
        if total_len < FUSE_IN_HEADER_SIZE || total_len > buffer.len() {
            return Err(Errno::EINVAL);
        }

        if total_len > FUSE_IN_HEADER_SIZE {
            self.read_exact_retrying(&mut buffer[FUSE_IN_HEADER_SIZE..total_len], false)?;
        }

        Ok(total_len)
    }

    /// Returns the FUSE device of this channel.
    pub(crate) fn device(&self) -> Arc<DevFuse> {
        self.device.clone()
    }

    /// Returns a sender object for this channel.
    pub(crate) fn sender(&self) -> ChannelSender {
        ChannelSender {
            device: self.device.clone(),
            is_socket: self.is_socket,
            send_lock: self.send_lock.clone(),
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn clone_fd(&self) -> io::Result<Channel> {
        use std::os::fd::AsRawFd;

        let new_dev = DevFuse::open()?;

        let mut source_fd = self.device.as_raw_fd() as u32;
        // SAFETY: fuse_dev_ioc_clone is a valid ioctl for /dev/fuse
        unsafe {
            crate::ll::ioctl::fuse_dev_ioc_clone(new_dev.as_raw_fd(), &mut source_fd)?;
        }

        Ok(Channel::new(Arc::new(new_dev)))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ChannelSender {
    device: Arc<DevFuse>,
    is_socket: bool,
    send_lock: Arc<Mutex<()>>,
}

impl ChannelSender {
    pub(crate) fn send(&self, bufs: &[io::IoSlice<'_>]) -> io::Result<()> {
        if !self.is_socket {
            let rc = nix::sys::uio::writev(&self.device, bufs)?;
            debug_assert_eq!(bufs.iter().map(|b| b.len()).sum::<usize>(), rc);
            return Ok(());
        }

        let _guard = self
            .send_lock
            .lock()
            .map_err(|_| io::Error::other("channel send lock poisoned"))?;

        let slices: Vec<&[u8]> = bufs
            .iter()
            .map(|b| &**b)
            .filter(|s| !s.is_empty())
            .collect();
        let mut idx = 0;
        let mut offset = 0;

        while idx < slices.len() {
            let mut iov = Vec::with_capacity(slices.len() - idx);
            iov.push(io::IoSlice::new(&slices[idx][offset..]));
            for s in &slices[idx + 1..] {
                iov.push(io::IoSlice::new(s));
            }
            match nix::sys::uio::writev(&self.device, &iov) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "failed to write FUSE response to socket",
                    ));
                }
                Ok(mut written) => {
                    while idx < slices.len() && written > 0 {
                        let rem = slices[idx].len() - offset;
                        if written >= rem {
                            written -= rem;
                            idx += 1;
                            offset = 0;
                        } else {
                            offset += written;
                            written = 0;
                        }
                    }
                }
                Err(Errno::EINTR | Errno::EAGAIN) => continue,
                Err(e) => return Err(io::Error::from(e)),
            }
        }
        Ok(())
    }

    pub(crate) fn open_backing(&self, fd: BorrowedFd<'_>) -> std::io::Result<BackingId> {
        BackingId::create(&self.device, fd)
    }

    pub(crate) unsafe fn wrap_backing(&self, id: u32) -> BackingId {
        unsafe { BackingId::wrap_raw(&self.device, id) }
    }
}
