//! [`Db`], the handle to an open database, and the state its transactions
//! share.

mod backup;
mod copy;
mod recovery;

pub use backup::BackupMode;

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
    io::{IoBackend, Memory, PageWrite},
    num::{Padded, lock, mul, read, to_u64, to_usize, write},
    pager::{
        Meta, Pager,
        meta::{self, HEADER_LEN, MAX_PAGE_SIZE, META_LEN, MIN_PAGE_SIZE, meta_page},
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
}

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
    /// commit that reached the disk in one piece. The file stays locked until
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
    /// database, and with [`Error::WrongKey`] for an encrypted file the key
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
        let created = io.size()? == 0 || unfinished(&*io)?;
        let (page_size, crypt) = if created {
            let crypt = create(&*io, options.page_size, encryption.as_ref())?;
            (options.page_size, crypt)
        } else if let Some(encryption) = &encryption {
            let mut header = [0; crypto::HEADER_LEN];
            io.read_at(0, &mut header)?;
            if meta::is_plain_header(&header) {
                return Err(Error::InvalidOptions("the file is not encrypted"));
            }
            let (crypt, page_size) = Crypt::open(encryption, &header)?;
            (page_size, Some(crypt))
        } else {
            let mut header = [0; HEADER_LEN];
            io.read_at(0, &mut header)?;
            (meta::decode_header(&header)?, None)
        };
        let pager = Pager::new(io, to_usize(page_size.into())?, options.cache_bytes, crypt);
        let state = recovery::recover(&pager)?;
        let db = Self {
            inner: Arc::new(Inner::new(pager, options, state)),
        };
        Ok((db, created))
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
        })
    }

    /// Verifies every checksum and that each page is either in use or free,
    /// exactly once. This reads the whole database from the disk, past the
    /// page cache, and waits for the active write transaction.
    ///
    /// # Errors
    /// Fails with [`Error::Corruption`] describing the first problem found.
    pub fn check_integrity(&self) -> Result<()> {
        self.begin_write()?.check_integrity()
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

/// Writes an empty state, then the header, into a new file: a file
/// without a header was never finished, which [`unfinished`] relies on.
fn create(
    io: &dyn IoBackend,
    page_size: u32,
    encryption: Option<&Encryption>,
) -> Result<Option<Crypt>> {
    let page_size = to_usize(page_size.into())?;
    let (crypt, header) = if let Some(encryption) = encryption {
        let (crypt, header) = Crypt::create(encryption, page_size)?;
        (Some(crypt), header)
    } else {
        let mut header = meta::encode_header(u32::try_from(page_size).unwrap_or(0));
        header.resize(page_size, 0);
        (None, header)
    };
    io.write_batch(vec![PageWrite {
        offset: mul(meta_page(false), to_u64(page_size))?,
        data: Meta::empty().to_page(crypt.as_ref(), false, page_size)?,
    }])?;
    io.sync()?;
    io.write_batch(vec![PageWrite {
        offset: 0,
        data: header,
    }])?;
    io.sync()?;
    Ok(crypt)
}

/// Whether [`create`] was interrupted: no header, no more than it writes,
/// and no meta slot holding a commit at any page size. Then nothing was
/// ever stored and the file can be created again.
fn unfinished(io: &dyn IoBackend) -> Result<bool> {
    let size = io.size()?;
    if size > mul(2, MAX_PAGE_SIZE.into())? {
        return Ok(false);
    }
    let mut header = [0; HEADER_LEN];
    let head = header
        .get_mut(..to_usize(size.min(to_u64(HEADER_LEN)))?)
        .unwrap_or_default();
    io.read_at(0, head)?;
    if header != [0; HEADER_LEN] {
        return Ok(false);
    }
    let mut page_size = u64::from(MIN_PAGE_SIZE);
    while page_size <= MAX_PAGE_SIZE.into() {
        for slot in [false, true] {
            let offset = mul(meta_page(slot), page_size)?;
            let mut buf = [0; META_LEN];
            if offset.saturating_add(to_u64(META_LEN)) <= size {
                io.read_at(offset, &mut buf)?;
                if Meta::decode(&buf).is_ok_and(|m| m.txn > 0) {
                    return Ok(false);
                }
            }
        }
        page_size = page_size.saturating_mul(2);
    }
    Ok(true)
}

impl Inner {
    fn new(pager: Pager, options: Options, state: WriterState) -> Self {
        let latest = Arc::new(Published::new(state.meta));
        Self {
            pager,
            options,
            published: Mutex::new(vec![Arc::downgrade(&latest)]),
            latest: Padded(RwLock::new(latest)),
            writer: Mutex::new(Some(state)),
            writer_free: Condvar::new(),
            poisoned: AtomicBool::new(false),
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
