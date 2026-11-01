//! Storage backends. Everything below the pager goes through [`IoBackend`],
//! so a backend can be swapped without touching the engine.

mod memory;
#[cfg(any(unix, windows))]
mod posix;

use std::{fmt, io};

pub use memory::Memory;
#[cfg(any(unix, windows))]
pub use posix::Posix;
#[cfg(unix)]
pub(crate) use posix::sync_parent_dir;

/// One positional write. It owns its buffer so a backend can keep it in
/// flight without borrowing from the caller.
#[derive(Debug)]
pub struct PageWrite {
    /// Byte offset in the file.
    pub offset: u64,
    /// Bytes to write.
    pub data: Vec<u8>,
}

/// Positional storage under the pager.
///
/// Writes become durable only after [`sync`](Self::sync); until then a crash
/// may keep any subset of them, each possibly torn. The engine relies on
/// nothing stronger.
pub trait IoBackend: Send + Sync + fmt::Debug {
    /// Current size in bytes.
    ///
    /// # Errors
    /// Backend failures.
    fn size(&self) -> io::Result<u64>;

    /// Fills `buf` from `offset`; a read past the end is an error.
    ///
    /// # Errors
    /// Backend failures, including [`io::ErrorKind::UnexpectedEof`].
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()>;

    /// Performs every write, in any order, extending the file as needed.
    ///
    /// # Errors
    /// Backend failures; some writes may have happened.
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()>;

    /// Makes all completed writes durable (`fdatasync`).
    ///
    /// # Errors
    /// Backend failures; durability of earlier writes is then unknown.
    fn sync(&self) -> io::Result<()>;

    /// Short name for diagnostics, such as `"posix"`.
    fn name(&self) -> &'static str;
}
