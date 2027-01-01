//! The portable file backend, on `std::fs::File`'s positional I/O.

use std::{
    fs::{File, OpenOptions, TryLockError},
    io,
    path::Path,
};

use super::{IoBackend, PageWrite};

/// A file, exclusively locked for as long as this lives.
#[derive(Debug)]
pub struct Posix {
    file: File,
    /// On a file system mounted read-only, as Linux leaves one after an error.
    read_only: bool,
}

impl Posix {
    /// Opens `path`, creating it if it doesn't exist, and locks it against
    /// other handles. A file on a read-only file system opens too, and fails
    /// its writes with [`io::ErrorKind::ReadOnlyFilesystem`].
    ///
    /// # Errors
    /// Fails if the file can't be opened, with
    /// [`io::ErrorKind::InvalidInput`] if it isn't a regular file, and with
    /// [`io::ErrorKind::WouldBlock`] if it's locked.
    pub fn open(path: &Path) -> io::Result<Self> {
        let open = |write| {
            OpenOptions::new()
                .read(true)
                .write(write)
                .create(write)
                .truncate(false)
                .open(path)
        };
        let (file, read_only) = match open(true) {
            Err(e) if e.kind() == io::ErrorKind::ReadOnlyFilesystem => {
                (open(false).map_err(|_| e)?, true)
            }
            opened => (opened?, false),
        };
        // A block device reports no size, so every open would take what it
        // holds for a new file and start it over.
        if !file.metadata()?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a database needs a regular file",
            ));
        }
        file.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                "database file is locked by another handle",
            ),
            TryLockError::Error(e) => e,
        })?;
        Ok(Self { file, read_only })
    }

    /// Takes a file the caller has opened for reading and writing, and locked.
    pub(crate) const fn locked(file: File) -> Self {
        Self {
            file,
            read_only: false,
        }
    }
}

/// Makes a file's directory entry durable, wherever symbolic links in `path`
/// lead. If it `existed`, that only matters if a crash cut its creation short,
/// and can't be done where the parent may be entered but not read.
#[cfg(unix)]
pub(crate) fn sync_parent_dir(path: &Path, existed: bool) -> io::Result<()> {
    let path = path.canonicalize()?;
    let synced = File::open(path.parent().unwrap_or(&path)).and_then(|dir| dir.sync_all());
    match synced {
        Err(e)
            if existed
                && matches!(
                    e.kind(),
                    io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem
                ) =>
        {
            Ok(())
        }
        synced => synced,
    }
}

impl IoBackend for Posix {
    fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        read_exact_at(&self.file, buf, offset)
    }

    fn write_batch(&self, mut writes: Vec<PageWrite>) -> io::Result<()> {
        if self.read_only {
            return Err(io::ErrorKind::ReadOnlyFilesystem.into());
        }
        // Neighbours go in one call, each of which costs about what a page does.
        writes.sort_unstable_by_key(|write| write.offset);
        let mut run = Vec::new();
        for near in writes.chunk_by(|a, b| end(a) == Some(b.offset)) {
            for some in near.chunks(MAX_RUN) {
                match some {
                    [one] => write_all_at(&self.file, &one.data, one.offset)?,
                    [first, ..] => {
                        run.clear();
                        for w in some {
                            run.extend_from_slice(&w.data);
                        }
                        write_all_at(&self.file, &run, first.offset)?;
                    }
                    [] => {}
                }
            }
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }

    fn name(&self) -> &'static str {
        "posix"
    }
}

/// Writes joined at most: 256 KiB of the default pages.
const MAX_RUN: usize = 64;

fn end(write: &PageWrite) -> Option<u64> {
    write
        .offset
        .checked_add(crate::num::to_u64(write.data.len()))
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(unix)]
fn write_all_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_read(buf, offset)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        buf = std::mem::take(&mut buf).get_mut(n..).unwrap_or_default();
        offset = offset.saturating_add(crate::num::to_u64(n));
    }
    Ok(())
}

#[cfg(windows)]
fn write_all_at(file: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_write(buf, offset)?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        buf = buf.get(n..).unwrap_or_default();
        offset = offset.saturating_add(crate::num::to_u64(n));
    }
    Ok(())
}
