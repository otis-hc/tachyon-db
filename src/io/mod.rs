//! Storage backends.
//!
//! Everything below the pager goes through [`IoBackend`], so the engine runs
//! the same on a file ([`Posix`]), in memory ([`Memory`]), or on a backend of
//! your own passed to [`Db::open_with`](crate::Db::open_with).

#[cfg(feature = "cluster")]
mod dir;
mod memory;
#[cfg(any(unix, windows))]
mod posix;
mod protected;

use std::{fmt, io, thread, time::Duration};

#[cfg(all(feature = "cluster", any(unix, windows)))]
pub use dir::Directory;
#[cfg(feature = "cluster")]
pub use dir::{Dir, MemoryDir};
pub use memory::Memory;
#[cfg(any(unix, windows))]
pub use posix::Posix;
#[cfg(unix)]
pub(crate) use posix::sync_parent_dir;
pub(crate) use protected::{Protected, is_protected, spare_offset, stored_pages, whole_pages};

/// Tries of a read, and the wait between them. A read error can be passing,
/// and giving up on one can cost a durable commit.
const READ_TRIES: usize = 4;
const READ_RETRY_WAIT: Duration = Duration::from_millis(10);

/// [`IoBackend::read_at`], tried again unless it read past the end.
pub(crate) fn read_retrying(io: &dyn IoBackend, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    for _ in 1..READ_TRIES {
        match io.read_at(offset, buf) {
            Err(e) if e.kind() != io::ErrorKind::UnexpectedEof => thread::sleep(READ_RETRY_WAIT),
            done => return done,
        }
    }
    io.read_at(offset, buf)
}

/// One positional write. It owns its buffer, so a backend can keep it in flight
/// without borrowing from the caller.
#[derive(Debug)]
pub struct PageWrite {
    /// Byte offset in the file.
    pub offset: u64,
    /// Bytes to write.
    pub data: Vec<u8>,
}

/// Positional storage under the pager.
///
/// Writes become durable only after [`sync`](Self::sync). Until then, a crash
/// may keep any subset of them, each possibly torn, and the engine relies on
/// nothing stronger. A backend doesn't need to order its writes, and must not
/// report a sync before the data is on stable storage.
pub trait IoBackend: Send + Sync + fmt::Debug {
    /// Returns the current size in bytes.
    ///
    /// # Errors
    /// Fails if the storage does.
    fn size(&self) -> io::Result<u64>;

    /// Fills `buf` from `offset`. A read past the end is an error.
    ///
    /// # Errors
    /// Fails if the storage does, with [`io::ErrorKind::UnexpectedEof`] for a
    /// read past the end.
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()>;

    /// Performs every write, in any order, extending the storage as needed.
    ///
    /// # Errors
    /// Fails if the storage does, in which case some writes may have happened.
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()>;

    /// Makes all completed writes durable, as `fdatasync` does.
    ///
    /// # Errors
    /// Fails if the storage does, after which nothing is known about the
    /// durability of earlier writes.
    fn sync(&self) -> io::Result<()>;

    /// Shrinks the storage to `len` bytes, which the engine only asks for once
    /// nothing past `len` is needed. It doesn't have to be durable, and storage
    /// that can't shrink can leave this as it is: the file just stays longer.
    ///
    /// # Errors
    /// Fails if the storage does, which costs nothing but the space.
    fn truncate(&self, _len: u64) -> io::Result<()> {
        Ok(())
    }

    /// Returns a short name for diagnostics, such as `"posix"`.
    fn name(&self) -> &'static str;
}
