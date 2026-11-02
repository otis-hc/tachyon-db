//! [`Db`], the handle to an open database, and the state its transactions
//! share.

mod backup;
mod copy;
mod recovery;

pub use backup::BackupMode;
pub use recovery::Recovery;

use std::{
    fmt,
    sync::{
        Arc, Condvar, Mutex, PoisonError, RwLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::{
    Durability, Encryption, Error, Options, ReadTxn, Result, WriteTxn,
    alloc::Allocator,
    crypto::{self, Crypt},
    io::{IoBackend, Memory, PageWrite, Protected},
    num::{Padded, lock, read, to_u64, to_usize, usize_from, write},
    pager::{
        Meta, Pager,
        meta::{self, HEADER_COPIES, HEADER_LEN, Header, meta_pages},
    },
    txn::Published,
};

/// An open database.
///
/// Cloning is cheap and clones share everything, so hand one to each thread.
/// Any number of [`ReadTxn`]s run alongside one [`WriteTxn`], and a second
/// writer waits for the first to finish.
///
/// ```
/// use tachyon_db::{Db, Options};
///
/// # fn main() -> tachyon_db::Result<()> {
/// let db = Db::in_memory(Options::default())?;
///
/// db.write(|tx| tx.table::<str, u64>("counters")?.insert("visits", 1))?;
///
/// let visits = db.read(|rx| rx.table::<str, u64>("counters")?.get("visits"))?;
/// assert_eq!(visits, Some(1));
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Db {
    inner: Arc<Inner>,
}

pub(crate) struct Inner {
    pub(crate) pager: Pager,
    pub(crate) options: Options,
    /// Taken by the active write transaction.
    writer: Mutex<Option<WriterState>>,
    writer_free: Condvar,
    /// The latest committed state. Readers clone it, so starting one takes
    /// no lock shared with ending one.
    latest: Padded<RwLock<Arc<Published>>>,
    /// Every state published since the writer last looked; those still
    /// referenced are pinned by readers (or are `latest`).
    published: Mutex<Vec<Weak<Published>>>,
    poisoned: AtomicBool,
    recovery: Option<Recovery>,
}

/// How a database file's space is used; see [`Db::stats`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Size of the file, in bytes.
    pub file_bytes: u64,
    /// Bytes of it holding nothing live, which later commits reuse.
    ///
    /// A commit rewrites what it changes before it frees the old pages, so a
    /// healthy file holds up to one large transaction's worth of these.
    /// [`Db::copy_to`] leaves them behind.
    pub free_bytes: u64,
    /// Pages this handle has found damaged and repaired. Anything above zero
    /// means the storage is losing data; see [`Protection`](crate::Protection).
    pub repaired_pages: u64,
}

/// The first bytes of a new file reach the disk alone, so a crash leaves a
/// whole header or none: disks keep or lose a sector whole.
const HEADER_SECTOR: usize = 512;

/// State owned by whichever transaction is writing.
pub(crate) struct WriterState {
    pub(crate) meta: Meta,
    /// Slot holding `meta`.
    pub(crate) latest_slot: bool,
    pub(crate) durable_txn: u64,
    /// Slot holding the durable meta; commits write the other one.
    pub(crate) durable_slot: bool,
    /// Held by the write transaction while one runs.
    pub(crate) alloc: Allocator,
    /// Pages holding the persisted allocator of `meta`.
    pub(crate) freelist_pages: Vec<u64>,
}

impl Db {
    /// Opens the database file at `path`, creating it if it doesn't exist.
    ///
    /// If the last process crashed mid-commit, this rolls back to the last
    /// commit that reached the disk in one piece, which
    /// [`recovery`](Self::recovery) reports. The file stays locked until
    /// the last clone of the handle is dropped.
    ///
    /// ```no_run
    /// use tachyon_db::{Db, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::open("app.db", Options::default())?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Fails with [`Error::Io`] if the file can't be read or another handle
    /// has it locked, with [`Error::InvalidOptions`] for options it can't
    /// use, with [`Error::Corruption`] for a file that isn't a tachyon-db
    /// database, which is left as it was, and with [`Error::WrongKey`] for an encrypted file the key
    /// doesn't open.
    #[cfg(any(unix, windows))]
    pub fn open(path: impl AsRef<std::path::Path>, options: Options) -> Result<Self> {
        let io = Box::new(crate::io::Posix::open(path.as_ref())?);
        let (db, created) = Self::with_backend(io, options)?;
        // Without this a power loss can drop the new file's directory entry.
        // NTFS journals directory entries itself.
        #[cfg(unix)]
        if created {
            crate::io::sync_parent_dir(path.as_ref())?;
        }
        #[cfg(not(unix))]
        let _ = created;
        Ok(db)
    }

    /// Opens or creates a database on a backend of your own.
    ///
    /// # Errors
    /// Fails as [`open`](Self::open) does.
    pub fn open_with(backend: impl IoBackend + 'static, options: Options) -> Result<Self> {
        Self::with_backend(Box::new(backend), options).map(|(db, _)| db)
    }

    /// Creates an empty database in memory, which is gone once the last
    /// handle drops. Mostly useful for tests.
    ///
    /// # Errors
    /// Fails only if `options` are invalid.
    pub fn in_memory(options: Options) -> Result<Self> {
        Self::open_with(Memory::new(), options)
    }

    /// Also returns whether the file was (re)created.
    fn with_backend(io: Box<dyn IoBackend>, mut options: Options) -> Result<(Self, bool)> {
        meta::check_page_size(options.page_size)?;
        // Not kept: from here on only derived keys stay in memory.
        let encryption = options.encryption.take();
        let created = unfinished(&*io)?;
        let (io, crypt) = if created {
            create(io, &options, encryption.as_ref())?
        } else {
            let (header, crypt) = read_header(&*io, encryption.as_ref())?;
            (Protected::new(io, header), crypt)
        };
        let pager = Pager::new(io, options.cache_bytes, crypt);
        let (state, recovery) = recovery::recover(&pager)?;
        let repaired = recovery.is_some();
        let db = Self {
            inner: Arc::new(Inner::new(pager, options, state, recovery)),
        };
        Ok((db, created || repaired))
    }

    /// Starts a read-only transaction on the latest committed state.
    ///
    /// This never waits, and later commits don't affect the transaction.
    #[must_use]
    pub fn begin_read(&self) -> ReadTxn {
        ReadTxn::begin(&self.inner)
    }

    /// Starts the write transaction, waiting while another one is active.
    ///
    /// A thread holding a write transaction deadlocks if it calls this, or
    /// anything else that waits for the writer, such as
    /// [`stats`](Self::stats), [`check_integrity`](Self::check_integrity), or
    /// [`sync`](Self::sync) under [`Durability::Eventual`].
    ///
    /// # Errors
    /// Fails with [`Error::Poisoned`] after a failed commit, and with
    /// [`Error::Corruption`] if the free list doesn't load.
    pub fn begin_write(&self) -> Result<WriteTxn> {
        let state = self.inner.acquire_writer(true)?.ok_or(Error::Poisoned)?;
        WriteTxn::begin(&self.inner, state)
    }

    /// Starts the write transaction without waiting, returning `None` if
    /// another one is active.
    ///
    /// # Errors
    /// Fails as [`begin_write`](Self::begin_write) does.
    pub fn try_begin_write(&self) -> Result<Option<WriteTxn>> {
        self.inner
            .acquire_writer(false)?
            .map(|state| WriteTxn::begin(&self.inner, state))
            .transpose()
    }

    /// Runs `f` in a read transaction and returns what it returns.
    ///
    /// # Errors
    /// Passes on any error from `f`.
    pub fn read<T>(&self, f: impl FnOnce(&ReadTxn) -> Result<T>) -> Result<T> {
        f(&self.begin_read())
    }

    /// Runs `f` in a write transaction, committing if it returns `Ok` and
    /// rolling back if it returns an error.
    ///
    /// ```
    /// use tachyon_db::{Db, Error, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    ///
    /// let failed: tachyon_db::Result<()> = db.write(|tx| {
    ///     tx.table::<u64, u64>("balances")?.insert(1, 100)?;
    ///     Err(Error::TableNotFound("audit".to_owned()))
    /// });
    /// assert!(failed.is_err());
    ///
    /// // The insert went with the transaction.
    /// assert!(db.begin_read().list_tables()?.is_empty());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Passes on any error from `f`, [`begin_write`](Self::begin_write) or
    /// [`commit`](WriteTxn::commit).
    pub fn write<T>(&self, f: impl FnOnce(&WriteTxn) -> Result<T>) -> Result<T> {
        let tx = self.begin_write()?;
        let out = f(&tx)?;
        tx.commit()?;
        Ok(out)
    }

    /// Makes every commit so far durable. Under [`Durability::Eventual`] this
    /// waits for the active write transaction, and under
    /// [`Durability::Immediate`] it returns at once, having nothing to do.
    ///
    /// # Errors
    /// Fails if the backend does, which poisons the database, as the kernel
    /// may have dropped the dirty pages. Also fails as
    /// [`begin_write`](Self::begin_write) does.
    pub fn sync(&self) -> Result<()> {
        if self.inner.options.durability == Durability::Immediate {
            return Ok(());
        }
        self.begin_write()?.sync()
    }

    /// Reports how the file's space is used. This waits for the active write
    /// transaction, which owns the free list.
    ///
    /// ```
    /// use tachyon_db::{Db, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// let stats = db.stats()?;
    /// assert!(stats.free_bytes <= stats.file_bytes);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Fails if the backend does, or as [`begin_write`](Self::begin_write)
    /// does.
    pub fn stats(&self) -> Result<Stats> {
        let (file_bytes, free_bytes) = self.begin_write()?.space()?;
        Ok(Stats {
            file_bytes,
            free_bytes,
            repaired_pages: self.inner.pager.protected().repaired(),
        })
    }

    /// Verifies every checksum and that each page is either in use or free,
    /// exactly once. This reads the whole database from the disk, past the
    /// page cache, and waits for the active write transaction.
    ///
    /// Reading also repairs what [`Protection`](crate::Protection) can, so
    /// running this now and then keeps damage from piling up on pages nobody
    /// reads. Only what can't be repaired is reported.
    ///
    /// # Errors
    /// Fails with [`Error::Corruption`] describing the first problem found.
    pub fn check_integrity(&self) -> Result<()> {
        self.begin_write()?.check_integrity()
    }

    /// What this open had to give up, if anything.
    ///
    /// A valid meta slot whose commit fails its checks looks the same whether
    /// a crash cut that commit short or the disk damaged it afterwards. Either
    /// way the database opens at the previous commit, and it passes
    /// [`check_integrity`](Self::check_integrity), so this is the only sign
    /// that a commit is gone. The next commit overwrites what's left of it.
    ///
    /// After a crash under [`Durability::Immediate`], this can mean a commit
    /// that never returned. If the program knows its last commit returned, a
    /// report here means the storage lost data.
    ///
    /// ```
    /// use tachyon_db::{Db, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// assert!(db.recovery().is_none());
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn recovery(&self) -> Option<&Recovery> {
        self.inner.recovery.as_ref()
    }

    /// The name of the I/O backend in use, such as `"posix"`.
    #[must_use]
    pub fn backend_name(&self) -> &'static str {
        self.inner.pager.io().name()
    }
}

impl fmt::Debug for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db")
            .field("backend", &self.backend_name())
            .field("page_size", &self.inner.pager.page_size())
            .finish_non_exhaustive()
    }
}

/// Writes the header's first sector, then the rest of the file. A file that
/// has that sector is recognized as ours from then on, however little else
/// arrived; [`recovery::recover`] finishes one that has no meta yet.
fn create(
    io: Box<dyn IoBackend>,
    options: &Options,
    encryption: Option<&Encryption>,
) -> Result<(Protected, Option<Crypt>)> {
    let header = Header {
        page_size: options.page_size,
        protection: options.protection,
    };
    let (crypt, mut sector, len) = if let Some(encryption) = encryption {
        let (crypt, page) = Crypt::create(encryption, header)?;
        (Some(crypt), page, crypto::HEADER_LEN)
    } else {
        let mut page = meta::encode_header(header);
        page.resize(usize_from(header.page_size), 0);
        (None, page, HEADER_LEN)
    };
    let held = sector.get(..len).unwrap_or_default().to_vec();
    for offset in HEADER_COPIES.into_iter().skip(1) {
        if let Some(copy) = sector.get_mut(offset..offset.saturating_add(len)) {
            copy.copy_from_slice(&held);
        }
    }
    let rest = sector.split_off(HEADER_SECTOR);
    io.write_batch(vec![PageWrite {
        offset: 0,
        data: sector,
    }])?;
    io.sync()?;
    let io = Protected::new(io, header);
    io.raw().write_batch(vec![PageWrite {
        offset: to_u64(HEADER_SECTOR),
        data: rest,
    }])?;
    let page_size = io.payload();
    let mut metas = Vec::new();
    for page in meta_pages(false) {
        metas.push(PageWrite {
            offset: to_u64(page_size).saturating_mul(page),
            data: Meta::empty().to_page(crypt.as_ref(), page, page_size)?,
        });
    }
    io.write_batch(metas)?;
    io.sync()?;
    Ok((io, crypt))
}

/// Reads whichever copy of the header survives, and restores the others.
fn read_header(
    io: &dyn IoBackend,
    encryption: Option<&Encryption>,
) -> Result<(Header, Option<Crypt>)> {
    let size = io.size()?.min(u64::from(meta::MIN_PAGE_SIZE));
    let mut head = vec![0; to_usize(size)?];
    io.read_at(0, &mut head)?;
    let (header, crypt, offset) = parse_header(&head, encryption)?;
    let len = if crypt.is_some() {
        crypto::HEADER_LEN
    } else {
        HEADER_LEN
    };
    let good = head
        .get(offset..offset.saturating_add(len))
        .unwrap_or_default();
    let writes = HEADER_COPIES
        .into_iter()
        .filter(|&copy| head.get(copy..copy.saturating_add(len)) != Some(good))
        .map(|copy| PageWrite {
            offset: to_u64(copy),
            data: good.to_vec(),
        })
        .collect::<Vec<_>>();
    // Best effort: this copy is enough to run on.
    if !writes.is_empty() {
        drop(io.write_batch(writes));
    }
    Ok((header, crypt))
}

/// The first valid header in `head`, with its offset. An error is the first
/// copy's, which is what a file that was never ours deserves.
pub(crate) fn parse_header(
    head: &[u8],
    encryption: Option<&Encryption>,
) -> Result<(Header, Option<Crypt>, usize)> {
    let mut first_error = None;
    for offset in HEADER_COPIES {
        let Some(copy) = head.get(offset..) else {
            break;
        };
        let attempt = if let Some(encryption) = encryption {
            if meta::is_plain_header(copy) {
                return Err(Error::InvalidOptions("the file is not encrypted"));
            }
            copy.first_chunk()
                .ok_or(Error::Corruption("truncated header"))
                .and_then(|sealed| Crypt::open(encryption, sealed))
                .map(|(crypt, header)| (header, Some(crypt)))
        } else {
            meta::decode_header(copy).map(|header| (header, None))
        };
        match attempt {
            Ok((header, crypt)) => return Ok((header, crypt, offset)),
            Err(e) => {
                first_error.get_or_insert(e);
            }
        }
    }
    Err(first_error.unwrap_or(Error::Corruption("not a tachyon-db file")))
}

/// Whether the file is empty, or is all that [`create`]'s first write can
/// leave if a crash lost its data but kept its size. Anything else isn't new,
/// and must never be written over.
fn unfinished(io: &dyn IoBackend) -> Result<bool> {
    let size = io.size()?;
    if size > to_u64(HEADER_SECTOR) {
        return Ok(false);
    }
    let mut sector = [0; HEADER_SECTOR];
    let head = sector.get_mut(..to_usize(size)?).unwrap_or_default();
    io.read_at(0, head)?;
    Ok(head.iter().all(|&b| b == 0))
}

impl Inner {
    fn new(pager: Pager, options: Options, state: WriterState, recovery: Option<Recovery>) -> Self {
        let latest = Arc::new(Published::new(state.meta));
        Self {
            pager,
            options,
            published: Mutex::new(vec![Arc::downgrade(&latest)]),
            latest: Padded(RwLock::new(latest)),
            writer: Mutex::new(Some(state)),
            writer_free: Condvar::new(),
            poisoned: AtomicBool::new(false),
            recovery,
        }
    }

    /// The latest committed state, pinned until the returned `Arc` drops.
    pub(crate) fn pin_latest(&self) -> Arc<Published> {
        Arc::clone(&read(&self.latest.0))
    }

    /// Oldest state still pinned. `latest` counts, being at least as new
    /// as any durable state, which bounds reuse anyway.
    pub(crate) fn oldest_reader(&self) -> Option<u64> {
        let mut published = lock(&self.published);
        // Nothing can pin a state once unreferenced: new pins only come
        // from `latest`.
        published.retain(|m| m.strong_count() > 0);
        published
            .iter()
            .filter_map(|m| Some(m.upgrade()?.meta.txn))
            .min()
    }

    pub(crate) fn publish(&self, meta: Meta) {
        let meta = Arc::new(Published::new(meta));
        lock(&self.published).push(Arc::downgrade(&meta));
        *write(&self.latest.0) = meta;
    }

    /// Takes the writer state, waiting for it if `wait`, else `None` if busy.
    pub(crate) fn acquire_writer(&self, wait: bool) -> Result<Option<WriterState>> {
        let mut slot = lock(&self.writer);
        loop {
            if self.poisoned.load(Ordering::Acquire) {
                return Err(Error::Poisoned);
            }
            if let Some(state) = slot.take() {
                return Ok(Some(state));
            }
            if !wait {
                return Ok(None);
            }
            slot = self
                .writer_free
                .wait(slot)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    pub(crate) fn release_writer(&self, state: WriterState) {
        *lock(&self.writer) = Some(state);
        self.writer_free.notify_one();
    }

    pub(crate) fn poison(&self) {
        // Under the lock, or a writer between its check and its wait would
        // miss the wakeup.
        let _slot = lock(&self.writer);
        self.poisoned.store(true, Ordering::Release);
        self.writer_free.notify_all();
    }
}
