//! Backups. A backup holds one snapshot: page 0, its meta in both slots, and the
//! snapshot's pages as the pager stores them, in order. What the file's
//! [`Protection`](crate::Protection) adds stays behind, so a backup of a
//! protected file is smaller than it and carries repaired pages, and a restore
//! adds it back.
//!
//! Copying stored pages means no key is needed, which matters as an open
//! [`Db`] keeps only derived keys, and an encrypted database is never decrypted
//! on the way out. The image shares the file's salt, so the same key opens it.
//! Free pages are zeroed, or the image would carry deleted data along.
//!
//! A cluster has no such image, so its backup is a copy into a single file.

#[cfg(feature = "cluster")]
use std::sync::Arc;
#[cfg(any(unix, windows))]
use std::{
    fs,
    io::Seek,
    path::{Path, PathBuf},
    process,
    sync::atomic::{AtomicU64, Ordering},
};
use std::{
    io::{self, Read, Write},
    ops::Range,
};

use super::Db;
#[cfg(feature = "cluster")]
use super::Engine;
#[cfg(feature = "cluster")]
use crate::cluster::Cluster;
#[cfg(any(unix, windows))]
use crate::io::Posix;
use crate::{
    Durability, Error, Options, Result,
    io::{IoBackend, PageWrite, Protected, whole_pages},
    num::{add, to_u64},
    pager::{
        Pager,
        meta::{FIRST_DATA_PAGE, HEAD_BYTES, MIN_PAGE_SIZE},
    },
};

/// Bytes held in memory while streaming.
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
    /// Free pages are zeroed, so deleted rows stay behind, though those short of
    /// the last page in use still take up room in the backup. Every page is
    /// checked first, as [`check_integrity`](Self::check_integrity) would, so
    /// damage fails the backup instead of reaching it. The backup
    /// keeps the file from reusing pages while it runs, so a slow `out` behind
    /// a busy writer grows the file.
    ///
    /// [`BackupMode::Plaintext`] of an encrypted database first builds a
    /// decrypted copy in memory, as large as the live data, and doesn't wipe
    /// it. [`backup_to`](Self::backup_to) works from a file instead.
    ///
    /// A `cluster` database is backed up the same way, as a single file that
    /// [`restore`](Self::restore) opens as one and `restore_dir` turns back
    /// into a cluster.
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
    /// Fails if `out` or the backend does, or with [`Error::Corruption`] for
    /// damage [`Protection`](crate::Protection) can't repair. `out` may have
    /// received part of a backup. Fails with [`Error::Unsupported`] for an
    /// encrypted cluster under [`BackupMode::AsStored`], as it keeps no key
    /// to encrypt a file with: [`copy_to`](Self::copy_to) an encrypted one.
    pub fn backup(&self, out: impl Write, mode: BackupMode) -> Result<()> {
        if self.backs_up_by_copy(mode)? {
            let plain = Self::in_memory(self.plain_options())?;
            self.copy_to(&plain)?;
            plain.write_image(out, write_zeros)
        } else {
            self.write_image(out, write_zeros)
        }
    }

    /// Writes a consistent backup to a new file at `path`, which appears only
    /// once it's complete and durable. See [`backup`](Self::backup).
    ///
    /// Free pages are holes in the file, where the file system has those, so it
    /// takes up little more than the live data.
    ///
    /// The file is built beside `path`, under its name with a `.tmp` suffix
    /// that no other attempt uses. With [`BackupMode::Plaintext`], that holds
    /// decrypted data until it's renamed. On Unix only the owner can read it,
    /// whatever the database's own mode. A failed backup removes its temporary
    /// file. A crash can leave it, and the next backup or restore to `path`
    /// removes it, leaving alone any that another attempt still has open.
    ///
    /// # Errors
    /// Fails as [`backup`](Self::backup) does, and with
    /// [`io::ErrorKind::AlreadyExists`] if `path` exists: a backup never
    /// replaces a file, which might be the live database. The file appears
    /// through a hard link, the only way to rule that out atomically, so this
    /// also fails where the file system allows none.
    #[cfg(any(unix, windows))]
    pub fn backup_to(&self, path: impl AsRef<Path>, mode: BackupMode) -> Result<()> {
        write_new_file(path.as_ref(), |mut file| {
            if self.backs_up_by_copy(mode)? {
                self.copy_to(&Self::open_with(Posix::locked(file), self.plain_options())?)
            } else {
                // Holes read as zeros, and take no space.
                self.write_image(&mut file, |file, len| {
                    file.seek_relative(i64::try_from(len).map_err(io::Error::other)?)
                })?;
                let end = file.stream_position()?;
                file.set_len(end)?;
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
    /// [`io::ErrorKind::AlreadyExists`] if `path` exists. The file is built
    /// beside it as [`backup_to`](Self::backup_to) builds one. To replace a
    /// database, close it and move it aside first.
    #[cfg(any(unix, windows))]
    pub fn restore(backup: impl Read, path: impl AsRef<Path>, options: Options) -> Result<Self> {
        let path = path.as_ref();
        write_new_file(path, |file| {
            Self::restore_with(backup, Posix::locked(file), options.clone()).map(drop)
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
        let mut first = Vec::new();
        let least = u64::from(MIN_PAGE_SIZE);
        backup.by_ref().take(least).read_to_end(&mut first)?;
        if to_u64(first.len()) < least {
            return Err(Error::Corruption("not a backup"));
        }
        let (header, _, _) = super::parse_header(&first, options.encryption.as_ref())?;
        let rest = u64::from(header.page_size).saturating_sub(least);
        backup.by_ref().take(rest).read_to_end(&mut first)?;
        let head = first.get(..HEAD_BYTES).unwrap_or_default().to_vec();
        backend.write_batch(vec![PageWrite {
            offset: 0,
            data: first,
        }])?;

        let io = Protected::new(Box::new(backend), header, head);
        let payload = io.payload();
        let unit = whole_pages(BUF, payload);
        let mut offset = to_u64(payload);
        loop {
            let mut data = Vec::with_capacity(unit);
            let read = backup.by_ref().take(to_u64(unit)).read_to_end(&mut data)?;
            if read == 0 {
                break;
            }
            if whole_pages(read, payload) != read {
                return Err(Error::Corruption("backup ends inside a page"));
            }
            io.write_batch(vec![PageWrite { offset, data }])?;
            offset = add(offset, to_u64(read))?;
        }
        io.write_spare()?;
        io.sync()?;
        let db = Self::with_backend(io.into_inner(), options)?;
        db.check_integrity()?;
        Ok(db)
    }

    /// Restores a backup into `dir`, which must be empty, as a `cluster`
    /// database, and opens it. The backup is first restored in memory and
    /// checked as [`restore_with`](Self::restore_with) does, so it takes as
    /// much memory as the backup's size. A plaintext backup, which is what an
    /// encrypted cluster makes, needs no key, and the cluster is still created
    /// under the one in `options`.
    ///
    /// If this fails or a crash cuts it short, `dir` doesn't open as a database
    /// with rows missing: [`open_dir`](Self::open_dir) fails with
    /// [`Error::Corruption`], or finds it empty if no row was written yet.
    /// Delete what's in it and restore again.
    ///
    /// # Errors
    /// Fails as [`restore_with`](Self::restore_with) and
    /// [`open_dir`](Self::open_dir) do, and with [`Error::InvalidOptions`]
    /// if `dir` holds files.
    #[cfg(feature = "cluster")]
    pub fn restore_dir(
        mut backup: impl Read,
        dir: impl crate::io::Dir + 'static,
        options: Options,
    ) -> Result<Self> {
        if !dir.list()?.is_empty() {
            return Err(Error::InvalidOptions("restore target is not empty"));
        }
        let mut first = Vec::new();
        backup
            .by_ref()
            .take(u64::from(MIN_PAGE_SIZE))
            .read_to_end(&mut first)?;
        let plain = super::parse_header(&first, None).is_ok();
        let staging = Options {
            encryption: options.encryption.clone().filter(|_| !plain),
            ..options
        };
        let restored = Self::restore_with(
            first.as_slice().chain(backup),
            crate::io::Memory::new(),
            staging,
        )?;
        let cluster = Arc::new(Cluster::open(dir, options, true)?);
        let db = Self {
            engine: Engine::Cluster(Arc::clone(&cluster)),
        };
        restored.copy_to(&db)?;
        cluster.restored()?;
        Ok(db)
    }

    /// Whether a backup goes through a copy instead of the stored pages.
    fn backs_up_by_copy(&self, mode: BackupMode) -> Result<bool> {
        let encrypted = self.pager().crypt().is_some();
        if self.file().is_ok() {
            return Ok(mode == BackupMode::Plaintext && encrypted);
        }
        if encrypted && mode == BackupMode::AsStored {
            return Err(Error::Unsupported(
                "an encrypted cluster's backup as stored",
            ));
        }
        Ok(true)
    }

    fn plain_options(&self) -> Options {
        let header = self.pager().protected().header();
        Options {
            page_size: header.page_size,
            protection: header.protection,
            durability: Durability::Eventual,
            ..Options::default()
        }
    }

    /// Writes the image to `out`, and the bytes of free pages through `zeros`.
    fn write_image<W: Write>(
        &self,
        mut out: W,
        zeros: impl Fn(&mut W, u64) -> io::Result<()>,
    ) -> Result<()> {
        let rx = self.begin_read();
        let pager = &self.file()?.pager;
        let meta = rx.snapshot()?.published.meta;
        // The copy below takes stored pages as they are, unchecked, and in a
        // mirror the first copy of each, which this makes the right one.
        let alloc = super::recovery::read_all(pager, &meta)?;
        let mut free: Vec<_> = alloc.unused().collect();
        free.sort_unstable();

        // What follows the head of a large page holds nothing.
        out.write_all(pager.protected().head())?;
        let page_size = u64::from(pager.protected().header().page_size);
        let tail = page_size.saturating_sub(to_u64(HEAD_BYTES));
        write_zeros(&mut out, tail)?;
        // In both slots, as a blank one means damage.
        for page in 1..FIRST_DATA_PAGE {
            out.write_all(&meta.to_page(pager.crypt(), page, pager.page_size())?)?;
        }

        let mut buf = vec![0; whole_pages(BUF, pager.page_size())];
        let mut page = FIRST_DATA_PAGE;
        for (start, pages) in free {
            if start < page {
                return Err(Error::Corruption("page used twice"));
            }
            copy_pages(&mut out, pager, &mut buf, page..start)?;
            zeros(&mut out, pager.offset(pages)?)?;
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
        let unit = buf.len();
        let chunk = buf.get_mut(..left.min(unit)).unwrap_or_default();
        pager.read_into(offset, chunk)?;
        out.write_all(chunk)?;
        offset = add(offset, to_u64(chunk.len()))?;
    }
    Ok(())
}

fn write_zeros(out: &mut impl Write, len: u64) -> io::Result<()> {
    io::copy(&mut io::repeat(0).take(len), out).map(drop)
}

/// Keeps the file locked through publication so another attempt's cleanup
/// can't mistake it for a leftover once `fill` returns.
#[cfg(any(unix, windows))]
fn write_new_file(path: &Path, fill: impl FnOnce(fs::File) -> Result<()>) -> Result<()> {
    if path.try_exists()? {
        return Err(io::Error::from(io::ErrorKind::AlreadyExists).into());
    }
    remove_leftovers(path);
    let (tmp, locked) = create_tmp(path)?;
    let result = (|| {
        fill(locked.try_clone()?)?;
        publish(&tmp, path)
    })();
    if result.is_err() {
        drop(fs::remove_file(&tmp));
    }
    result?;
    #[cfg(unix)]
    crate::io::sync_parent_dir(path, false)?;
    Ok(())
}

/// Best effort: removes the temporary files of `path` that crashed attempts
/// left, which can hold decrypted data. Only names are removed, and a file is
/// never written, so one planted here can't harm what it links to.
#[cfg(any(unix, windows))]
fn remove_leftovers(path: &Path) {
    let (Some(dir), Some(name)) = (path.parent(), path.file_name().and_then(|n| n.to_str())) else {
        return;
    };
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let ours = entry
            .file_name()
            .to_str()
            .is_some_and(|n| is_tmp_of(name, n));
        // Not following links, nor opening what could block, like a FIFO.
        if !ours || !entry.file_type().is_ok_and(|t| t.is_file()) {
            continue;
        }
        let leftover = entry.path();
        if fs::File::open(&leftover).is_ok_and(|file| file.try_lock().is_ok()) {
            drop(fs::remove_file(&leftover));
        }
    }
}

/// Whether `file` is named as [`create_tmp`] names those of `name`.
#[cfg(any(unix, windows))]
fn is_tmp_of(name: &str, file: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    file.strip_prefix(name)
        .and_then(|rest| rest.strip_prefix('.'))
        .and_then(|rest| rest.strip_suffix(".tmp"))
        .and_then(|rest| rest.split_once('-'))
        .is_some_and(|(pid, attempt)| digits(pid) && digits(attempt))
}

/// Creates an empty file beside `path`, under a name of its own, so one that a
/// crash left behind doesn't stand in the way, and locks it. An existing file
/// is never opened, as anyone who can write to the directory could have put
/// it there.
#[cfg(any(unix, windows))]
fn create_tmp(path: &Path) -> Result<(PathBuf, fs::File)> {
    static ATTEMPTS: AtomicU64 = AtomicU64::new(0);
    for _ in 0..16 {
        let attempt = ATTEMPTS.fetch_add(1, Ordering::Relaxed);
        let tmp = path.with_added_extension(format!("{}-{attempt}.tmp", process::id()));
        match create_private(&tmp) {
            Ok(file) => {
                let locked = file.try_lock().map_err(io::Error::from);
                if let Err(e) = locked {
                    drop(fs::remove_file(&tmp));
                    return Err(e.into());
                }
                return Ok((tmp, file));
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
    }
    Err(io::Error::from(io::ErrorKind::AlreadyExists).into())
}

#[cfg(any(unix, windows))]
pub(super) fn create_private(path: &Path) -> io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.create_new(true).read(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// Moves `tmp` to `path` unless something has appeared there meanwhile. Only
/// a hard link does that atomically, so where none is allowed this fails: a
/// rename could replace a file another process created meanwhile, such as a
/// database it has open.
#[cfg(any(unix, windows))]
pub(super) fn publish(tmp: &Path, path: &Path) -> Result<()> {
    fs::hard_link(tmp, path)?;
    Ok(fs::remove_file(tmp)?)
}
