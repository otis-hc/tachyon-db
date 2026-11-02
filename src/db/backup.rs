//! Backups. A backup is the image of a database file holding one snapshot:
//! header, one meta slot, and the snapshot's pages exactly as stored, in order.
//!
//! Copying stored pages means no key is needed, which matters as an open
//! [`Db`] keeps only derived keys, and an encrypted database is never decrypted
//! on the way out. The image shares the file's salt, so the same key opens it.
//! Free pages are zeroed, or the image would carry deleted data along.

#[cfg(any(unix, windows))]
use std::{fs, path::Path};
use std::{
    io::{self, Read, Write},
    ops::Range,
};

use super::Db;
#[cfg(any(unix, windows))]
use crate::io::Posix;
use crate::{
    Durability, Error, Options, Result,
    alloc::store,
    io::{IoBackend, PageWrite},
    num::{add, overflow, to_u64},
    pager::{Pager, meta::FIRST_DATA_PAGE},
};

/// Bytes held in memory while streaming; a multiple of every page size.
const BUF: usize = 1 << 20;

/// What a backup of an encrypted database contains.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum BackupMode {
    /// The pages as stored: an encrypted database stays encrypted under the
    /// same key, cipher and page size, and is never decrypted on the way out.
    #[default]
    AsStored,
    /// A decrypted copy that opens without a key. Every row leaves in the
    /// clear, so ask for this only if the destination is trusted.
    Plaintext,
}

impl Db {
    /// Writes a consistent backup to `out`, such as a socket or a `Vec<u8>`,
    /// in constant memory. Commits made meanwhile aren't included.
    ///
    /// Free pages are zeroed, so deleted rows stay behind, though the backup is
    /// as large as the file. Stored pages are copied without being checked:
    /// [`restore_with`](Self::restore_with) is what verifies them. The backup
    /// keeps the file from reusing pages while it runs, so a slow `out` behind
    /// a busy writer grows the file.
    ///
    /// [`BackupMode::Plaintext`] of an encrypted database first builds a
    /// decrypted copy in memory, as large as the live data, and doesn't wipe
    /// it. [`backup_to`](Self::backup_to) works from a file instead.
    ///
    /// ```
    /// use tachyon_db::{BackupMode, Db, Options, io::Memory};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// db.write(|tx| tx.table::<u64, str>("users")?.insert(7, "Ada"))?;
    ///
    /// let mut backup = Vec::new();
    /// db.backup(&mut backup, BackupMode::AsStored)?;
    ///
    /// let restored = Db::restore_with(backup.as_slice(), Memory::new(), Options::default())?;
    /// let name = restored.read(|rx| rx.table::<u64, str>("users")?.get(7))?;
    /// assert_eq!(name.as_deref(), Some("Ada"));
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Fails if `out` or the backend does, or with [`Error::Corruption`] if
    /// the free list doesn't load. `out` may have received part of a backup.
    pub fn backup(&self, out: impl Write, mode: BackupMode) -> Result<()> {
        if self.leaves_as_plaintext(mode) {
            let plain = Self::in_memory(self.plain_options()?)?;
            self.copy_to(&plain)?;
            plain.write_image(out)
        } else {
            self.write_image(out)
        }
    }

    /// Writes a consistent backup to a new file at `path`, which appears only
    /// once it's complete and durable. See [`backup`](Self::backup).
    ///
    /// The file is built in `path` with `.tmp` added to its name. With
    /// [`BackupMode::Plaintext`], that holds decrypted data until it's renamed.
    ///
    /// # Errors
    /// Fails as [`backup`](Self::backup) does, and with
    /// [`io::ErrorKind::AlreadyExists`] if `path` or its temporary file exists:
    /// a backup never replaces a file, which might be the live database. A
    /// failed backup removes its temporary file, but a crash can leave it.
    #[cfg(any(unix, windows))]
    pub fn backup_to(&self, path: impl AsRef<Path>, mode: BackupMode) -> Result<()> {
        write_new_file(path.as_ref(), |tmp| {
            if self.leaves_as_plaintext(mode) {
                self.copy_to(&Self::open(tmp, self.plain_options()?)?)
            } else {
                let mut file = fs::OpenOptions::new().write(true).open(tmp)?;
                self.write_image(&mut file)?;
                Ok(file.sync_all()?)
            }
        })
    }

    /// Restores a backup into a new file at `path` and opens it. `options`
    /// are those of any open: an encrypted backup needs the key it was made
    /// under. The file appears only once the backup has passed
    /// [`check_integrity`](Self::check_integrity).
    ///
    /// ```no_run
    /// use std::fs::File;
    /// use tachyon_db::{Db, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::restore(File::open("app.db.bak")?, "app.db", Options::default())?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Fails as [`restore_with`](Self::restore_with) does, and with
    /// [`io::ErrorKind::AlreadyExists`] if `path` or `path` with `.tmp` added
    /// exists. To replace a database, close it and move it aside first.
    #[cfg(any(unix, windows))]
    pub fn restore(backup: impl Read, path: impl AsRef<Path>, options: Options) -> Result<Self> {
        let path = path.as_ref();
        write_new_file(path, |tmp| {
            Self::restore_with(backup, Posix::open(tmp)?, options.clone()).map(drop)
        })?;
        Self::open(path, options)
    }

    /// Restores a backup onto `backend`, which must be empty, and opens it
    /// after a full [`check_integrity`](Self::check_integrity).
    ///
    /// # Errors
    /// Fails with [`Error::InvalidOptions`] if `backend` holds data or for
    /// options [`open`](Self::open) refuses, with [`Error::WrongKey`] for the
    /// wrong key, with [`Error::Corruption`] for a truncated or damaged backup,
    /// and if the backend or `backup` does. A failed restore leaves `backend`
    /// partly filled.
    pub fn restore_with(
        mut backup: impl Read,
        backend: impl IoBackend + 'static,
        options: Options,
    ) -> Result<Self> {
        if backend.size()? != 0 {
            return Err(Error::InvalidOptions("restore target is not empty"));
        }
        let mut offset = 0;
        loop {
            let mut data = Vec::with_capacity(BUF);
            let read = backup.by_ref().take(to_u64(BUF)).read_to_end(&mut data)?;
            if read == 0 {
                break;
            }
            backend.write_batch(vec![PageWrite { offset, data }])?;
            offset = add(offset, to_u64(read))?;
        }
        backend.sync()?;
        // A stream that holds no database would otherwise open as a new one.
        let (db, created) = Self::with_backend(Box::new(backend), options)?;
        if created {
            return Err(Error::Corruption("not a backup"));
        }
        db.check_integrity()?;
        Ok(db)
    }

    fn leaves_as_plaintext(&self, mode: BackupMode) -> bool {
        mode == BackupMode::Plaintext && self.inner.pager.crypt().is_some()
    }

    fn plain_options(&self) -> Result<Options> {
        Ok(Options {
            page_size: u32::try_from(self.inner.pager.page_size()).map_err(|_| overflow())?,
            durability: Durability::Eventual,
            ..Options::default()
        })
    }

    fn write_image(&self, mut out: impl Write) -> Result<()> {
        let rx = self.begin_read();
        let pager = &self.inner.pager;
        let meta = rx.snapshot().published.meta;
        let (alloc, _) = store::load(pager, meta.freelist, meta.next_page)?;
        let mut free: Vec<_> = alloc.unused().collect();
        free.sort_unstable();

        out.write_all(&pager.read_page(0)?)?;
        out.write_all(&meta.to_page(pager.crypt(), false, pager.page_size())?)?;
        write_zeros(&mut out, pager, 1)?;

        let mut buf = vec![0; BUF];
        let mut page = FIRST_DATA_PAGE;
        for (start, pages) in free {
            if start < page {
                return Err(Error::Corruption("page used twice"));
            }
            copy_pages(&mut out, pager, &mut buf, page..start)?;
            write_zeros(&mut out, pager, pages)?;
            page = add(start, pages)?;
        }
        copy_pages(&mut out, pager, &mut buf, page..meta.next_page)
    }
}

/// Reads past the page cache, which holds plaintext, not what's stored.
fn copy_pages(
    out: &mut impl Write,
    pager: &Pager,
    buf: &mut [u8],
    range: Range<u64>,
) -> Result<()> {
    let (mut offset, end) = (pager.offset(range.start)?, pager.offset(range.end)?);
    while offset < end {
        let left = usize::try_from(end.saturating_sub(offset)).unwrap_or(usize::MAX);
        let chunk = buf.get_mut(..left.min(BUF)).unwrap_or_default();
        pager.io().read_at(offset, chunk)?;
        out.write_all(chunk)?;
        offset = add(offset, to_u64(chunk.len()))?;
    }
    Ok(())
}

fn write_zeros(out: &mut impl Write, pager: &Pager, count: u64) -> Result<()> {
    io::copy(&mut io::repeat(0).take(pager.offset(count)?), out)?;
    Ok(())
}

/// Has `fill` build a new file beside `path`, which gets that file only if
/// `fill` succeeds.
#[cfg(any(unix, windows))]
fn write_new_file(path: &Path, fill: impl FnOnce(&Path) -> Result<()>) -> Result<()> {
    if path.try_exists()? {
        return Err(io::Error::from(io::ErrorKind::AlreadyExists).into());
    }
    let tmp = path.with_added_extension("tmp");
    drop(fs::File::create_new(&tmp)?);
    let result = fill(&tmp).and_then(|()| Ok(fs::rename(&tmp, path)?));
    if result.is_err() {
        drop(fs::remove_file(&tmp));
    }
    result?;
    #[cfg(unix)]
    crate::io::sync_parent_dir(path)?;
    Ok(())
}
