//! The database handle and the state its transactions share.

mod copy;
mod recovery;

use std::{
    fmt,
    sync::{
        Arc, Condvar, Mutex, PoisonError, RwLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::{
    Durability, Error, Options, ReadTxn, Result, WriteTxn,
    alloc::Allocator,
    io::{IoBackend, Memory, PageWrite},
    num::{Padded, lock, mul, read, to_u64, to_usize, write},
    pager::{
        Meta, Pager,
        meta::{self, HEADER_LEN, MAX_PAGE_SIZE, META_LEN, MIN_PAGE_SIZE, meta_page},
    },
    txn::Published,
};

/// An open database. Cheap to clone; clones share everything.
///
/// Any number of [`ReadTxn`]s run alongside one [`WriteTxn`]; a second
/// writer waits for the first to finish.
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
    /// Size of the file.
    pub file_bytes: u64,
    /// Bytes of it holding nothing live, reused by later commits. A commit
    /// rewrites what it changes before freeing the old pages, so a file
    /// holds up to one large transaction's worth of these.
    /// [`Db::copy_to`] drops them.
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
    /// Opens or creates the database file at `path`.
    ///
    /// # Errors
    /// I/O failures, a file locked by another handle, invalid options, or a
    /// file that is not a tachyon-db database.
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

    /// Opens or creates a database on any backend.
    ///
    /// # Errors
    /// As for [`open`](Self::open).
    pub fn open_with(backend: impl IoBackend + 'static, options: Options) -> Result<Self> {
        Self::with_backend(Box::new(backend), options).map(|(db, _)| db)
    }

    /// A new, empty database in memory.
    ///
    /// # Errors
    /// Only if `options` are invalid.
    pub fn in_memory(options: Options) -> Result<Self> {
        Self::open_with(Memory::new(), options)
    }

    /// Also returns whether the file was (re)created.
    fn with_backend(io: Box<dyn IoBackend>, options: Options) -> Result<(Self, bool)> {
        meta::check_page_size(options.page_size)?;
        let created = io.size()? == 0 || unfinished(&*io)?;
        let page_size = if created {
            create(&*io, options.page_size)?;
            options.page_size
        } else {
            let mut header = [0; HEADER_LEN];
            io.read_at(0, &mut header)?;
            meta::decode_header(&header)?
        };
        let pager = Pager::new(io, to_usize(page_size.into())?, options.cache_bytes);
        let state = recovery::recover(&pager)?;
        let db = Self {
            inner: Arc::new(Inner::new(pager, options, state)),
        };
        Ok((db, created))
    }

    /// Starts a read-only transaction on the latest committed state.
    #[must_use]
    pub fn begin_read(&self) -> ReadTxn {
        ReadTxn::begin(&self.inner)
    }

    /// Starts the write transaction, waiting while another is active, so
    /// a thread holding one must not call this (or [`sync`](Self::sync),
    /// [`check_integrity`](Self::check_integrity)) until it ends.
    ///
    /// # Errors
    /// [`Error::Poisoned`] after a failed commit, or a corrupt free list.
    pub fn begin_write(&self) -> Result<WriteTxn> {
        let state = self.inner.acquire_writer(true)?.ok_or(Error::Poisoned)?;
        WriteTxn::begin(&self.inner, state)
    }

    /// Starts the write transaction if no other is active, without waiting.
    ///
    /// # Errors
    /// As for [`begin_write`](Self::begin_write).
    pub fn try_begin_write(&self) -> Result<Option<WriteTxn>> {
        self.inner
            .acquire_writer(false)?
            .map(|state| WriteTxn::begin(&self.inner, state))
            .transpose()
    }

    /// Runs `f` in a read transaction.
    ///
    /// # Errors
    /// Whatever `f` returns.
    pub fn read<T>(&self, f: impl FnOnce(&ReadTxn) -> Result<T>) -> Result<T> {
        f(&self.begin_read())
    }

    /// Runs `f` in a write transaction, committing it if `f` returns `Ok`
    /// and rolling it back otherwise.
    ///
    /// # Errors
    /// Whatever `f` returns, or those of [`begin_write`](Self::begin_write)
    /// and [`commit`](WriteTxn::commit).
    pub fn write<T>(&self, f: impl FnOnce(&WriteTxn) -> Result<T>) -> Result<T> {
        let tx = self.begin_write()?;
        let out = f(&tx)?;
        tx.commit()?;
        Ok(out)
    }

    /// Makes every commit so far durable; needed with
    /// [`Durability::Eventual`], a no-op with [`Durability::Immediate`].
    ///
    /// # Errors
    /// Backend failures, or the errors of [`begin_write`](Self::begin_write).
    pub fn sync(&self) -> Result<()> {
        if self.inner.options.durability == Durability::Immediate {
            return Ok(());
        }
        self.begin_write()?.sync()
    }

    /// How the file's space is used. Waits for the write transaction, as
    /// free pages are its to track.
    ///
    /// # Errors
    /// The errors of [`begin_write`](Self::begin_write) or a failing backend.
    pub fn stats(&self) -> Result<Stats> {
        let (file_bytes, free_bytes) = self.begin_write()?.space()?;
        Ok(Stats {
            file_bytes,
            free_bytes,
        })
    }

    /// Verifies every checksum and that each page is either in use or free,
    /// exactly once. Reads the whole database.
    ///
    /// # Errors
    /// [`Error::Corruption`] describing the first problem found.
    pub fn check_integrity(&self) -> Result<()> {
        self.begin_write()?.check_integrity()
    }

    /// The I/O backend in use, such as `"posix"`.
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
fn create(io: &dyn IoBackend, page_size: u32) -> Result<()> {
    let page_size = to_usize(page_size.into())?;
    io.write_batch(vec![PageWrite {
        offset: mul(meta_page(false), to_u64(page_size))?,
        data: Meta::empty().encode(page_size),
    }])?;
    io.sync()?;
    let mut header = meta::encode_header(u32::try_from(page_size).unwrap_or(0));
    header.resize(page_size, 0);
    io.write_batch(vec![PageWrite {
        offset: 0,
        data: header,
    }])?;
    Ok(io.sync()?)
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
