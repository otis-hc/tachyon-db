//! `io_uring` backend (Linux): a commit's page writes go to the kernel in one
//! submission. Reads and fsync stay synchronous: single page reads gain
//! nothing from a ring.
//!
//! This module holds the crate's only `unsafe`: a queued write gives the
//! kernel a raw pointer into a buffer that must stay valid until the write
//! completes.

use std::{
    fmt,
    fs::File,
    io,
    os::fd::AsRawFd,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use io_uring::{IoUring, opcode, types};

use super::{
    IoBackend, PageWrite,
    posix::{open_locked, read_exact_at, write_all_at},
};
use crate::num::lock;

const ENTRIES: u32 = 128;

/// `io_uring` for batched writes, positional I/O for the rest.
pub struct Uring {
    file: File,
    ring: Mutex<IoUring>,
    /// Set once a failure may have left entries in flight; see `write_batch`.
    broken: AtomicBool,
}

pub(crate) fn ring() -> io::Result<IoUring> {
    IoUring::new(ENTRIES)
}

impl Uring {
    /// Opens or creates `path`, locks it, and sets up a ring.
    ///
    /// # Errors
    /// I/O failures, a locked file, or `io_uring` being unavailable.
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = open_locked(path)?;
        Ok(Self::new(file, ring()?))
    }

    pub(crate) const fn new(file: File, ring: IoUring) -> Self {
        Self {
            file,
            ring: Mutex::new(ring),
            broken: AtomicBool::new(false),
        }
    }

    /// Queues `chunk` (at most `ENTRIES` writes) and waits for every completion.
    #[allow(
        unsafe_code,
        reason = "queueing a write hands the kernel a raw buffer pointer"
    )]
    fn submit(&self, ring: &mut IoUring, chunk: &[PageWrite]) -> io::Result<()> {
        let fd = types::Fd(self.file.as_raw_fd());
        for (i, w) in (0u64..).zip(chunk) {
            let len = u32::try_from(w.data.len())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "write over 4 GiB"))?;
            let entry = opcode::Write::new(fd, w.data.as_ptr(), len)
                .offset(w.offset)
                .build()
                .user_data(i);
            // SAFETY: the buffer is owned by the caller's `Vec<PageWrite>`,
            // which is either kept until every completion is reaped below or
            // leaked by `write_batch` if this returns early.
            unsafe { ring.submission().push(&entry) }
                .map_err(|_| io::Error::other("io_uring submission queue full"))?;
        }
        let mut done = 0;
        let mut first_error = None;
        while done < chunk.len() {
            match ring.submit_and_wait(chunk.len().saturating_sub(done)) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
            for cqe in ring.completion() {
                done = done.saturating_add(1);
                let w = usize::try_from(cqe.user_data())
                    .ok()
                    .and_then(|i| chunk.get(i))
                    .ok_or_else(|| io::Error::other("unknown io_uring completion"))?;
                let Ok(written) = usize::try_from(cqe.result()) else {
                    let errno = cqe.result().checked_neg().unwrap_or(i32::MAX);
                    first_error.get_or_insert_with(|| io::Error::from_raw_os_error(errno));
                    continue;
                };
                // Short writes are rare (disk full, signals); finish them in place.
                if let Some(rest) = w.data.get(written..).filter(|r| !r.is_empty()) {
                    let offset = w.offset.saturating_add(crate::num::to_u64(written));
                    write_all_at(&self.file, rest, offset)?;
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

impl fmt::Debug for Uring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Uring")
            .field("file", &self.file)
            .finish_non_exhaustive()
    }
}

impl IoBackend for Uring {
    fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        read_exact_at(&self.file, buf, offset)
    }

    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        if self.broken.load(Ordering::Acquire) {
            return Err(io::Error::other("io_uring backend failed earlier"));
        }
        let mut ring = lock(&self.ring);
        let batch = usize::try_from(ENTRIES).unwrap_or(1);
        let result = writes
            .chunks(batch)
            .try_for_each(|chunk| self.submit(&mut ring, chunk));
        if result.is_err() {
            // Entries may still be queued or in flight: their buffers must
            // outlive them, and the ring cannot be trusted again.
            let _in_flight = writes.leak();
            self.broken.store(true, Ordering::Release);
        }
        result
    }

    fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    fn name(&self) -> &'static str {
        "io_uring"
    }
}
