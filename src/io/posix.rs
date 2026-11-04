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
}

impl Posix {
    /// Opens `path`, creating it if it doesn't exist, and locks it against
    /// other handles.
    ///
    /// # Errors
    /// Fails if the file can't be opened, and with
    /// [`io::ErrorKind::WouldBlock`] if it's locked.
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                "database file is locked by another handle",
            ),
            TryLockError::Error(e) => e,
        })?;
        Ok(Self { file })
    }

    /// Takes a file the caller has opened for reading and writing, and locked.
    pub(crate) const fn locked(file: File) -> Self {
        Self { file }
    }
}

/// Makes a newly created file's directory entry durable.
#[cfg(unix)]
pub(crate) fn sync_parent_dir(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(parent)?.sync_all()
}

impl IoBackend for Posix {
    fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        read_exact_at(&self.file, buf, offset)
    }

    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        writes
            .iter()
            .try_for_each(|w| write_all_at(&self.file, &w.data, w.offset))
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
