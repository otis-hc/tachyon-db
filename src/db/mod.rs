//! The database handle and the state its transactions share.

mod recovery;

use std::{
    collections::BTreeMap,
    fmt,
    sync::{
        Arc, Condvar, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::{
    Durability, Error, Options, ReadTxn, Result, WriteTxn,
    alloc::Allocator,
    io::{IoBackend, Memory, PageWrite},
    num::{lock, to_usize},
    pager::{
        Meta, Pager,
        meta::{self, HEADER_LEN},
    },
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
    readers: Mutex<Readers>,
    poisoned: AtomicBool,
}

/// State owned by whichever transaction is writing.
pub(crate) struct WriterState {
    pub(crate) meta: Meta,
    /// Slot holding `meta`.
    pub(crate) latest_slot: bool,
    pub(crate) durable_txn: u64,
    /// Slot holding the durable meta; commits write the other one.
    pub(crate) durable_slot: bool,
    pub(crate) alloc: Allocator,
    /// Pages holding the persisted allocator of `meta`.
    pub(crate) freelist_pages: Vec<u64>,
}

struct Readers {
    latest: Meta,
    /// Snapshot transaction to the number of readers on it.
    active: BTreeMap<u64, usize>,
}

impl Db {
    /// Opens or creates the database file at `path`.
    ///
    /// # Errors
    /// I/O failures, a file locked by another handle, invalid options, or a
    /// file that is not a tachyon-db database.
    #[cfg(any(unix, windows))]
    pub fn open(path: impl AsRef<std::path::Path>, options: Options) -> Result<Self> {
        let io = crate::io::open(path.as_ref(), options.io)?;
        #[cfg(unix)]
        let created = io.size()? == 0;
        let db = Self::with_backend(io, options)?;
        // Without this a power loss can drop the new file's directory entry.
        // NTFS journals directory entries itself.
        #[cfg(unix)]
        if created {
            crate::io::sync_parent_dir(path.as_ref())?;
        }
        Ok(db)
    }

    /// Opens or creates a database on any backend.
    ///
    /// # Errors
    /// As for [`open`](Self::open).
    pub fn open_with(backend: impl IoBackend + 'static, options: Options) -> Result<Self> {
        Self::with_backend(Box::new(backend), options)
    }

    /// A new, empty database in memory.
    ///
    /// # Errors
    /// Only if `options` are invalid.
    pub fn in_memory(options: Options) -> Result<Self> {
        Self::open_with(Memory::new(), options)
    }

    fn with_backend(io: Box<dyn IoBackend>, options: Options) -> Result<Self> {
        meta::check_page_size(options.page_size)?;
        let page_size = if io.size()? == 0 {
            create(&*io, options.page_size)?;
            options.page_size
        } else {
            let mut header = [0; HEADER_LEN];
            io.read_at(0, &mut header)?;
            meta::decode_header(&header)?
        };
        let pager = Pager::new(io, to_usize(page_size.into())?, options.cache_bytes);
        let state = recovery::recover(&pager)?;
        Ok(Self {
            inner: Arc::new(Inner::new(pager, options, state)),
        })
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

    /// Verifies every checksum and that each page is either in use or free,
    /// exactly once. Reads the whole database.
    ///
    /// # Errors
    /// [`Error::Corruption`] describing the first problem found.
    pub fn check_integrity(&self) -> Result<()> {
        self.begin_write()?.check_integrity()
    }

    /// The I/O backend in use, such as `"io_uring"`.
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

/// Writes the header and an empty state into a new file.
fn create(io: &dyn IoBackend, page_size: u32) -> Result<()> {
    let page_size = to_usize(page_size.into())?;
    let mut header = meta::encode_header(u32::try_from(page_size).unwrap_or(0));
    header.resize(page_size, 0);
    io.write_batch(vec![
        PageWrite {
            offset: 0,
            data: header,
        },
        PageWrite {
            offset: crate::num::mul(meta::meta_page(false), crate::num::to_u64(page_size))?,
            data: Meta::empty().encode(page_size),
        },
    ])?;
    Ok(io.sync()?)
}

impl Inner {
    const fn new(pager: Pager, options: Options, state: WriterState) -> Self {
        Self {
            pager,
            options,
            readers: Mutex::new(Readers {
                latest: state.meta,
                active: BTreeMap::new(),
            }),
            writer: Mutex::new(Some(state)),
            writer_free: Condvar::new(),
            poisoned: AtomicBool::new(false),
        }
    }

    pub(crate) fn register_reader(&self) -> Meta {
        let mut readers = lock(&self.readers);
        let latest = readers.latest;
        let count = readers.active.entry(latest.txn).or_insert(0);
        *count = count.saturating_add(1);
        drop(readers);
        latest
    }

    pub(crate) fn release_reader(&self, txn: u64) {
        let mut readers = lock(&self.readers);
        if let Some(count) = readers.active.get_mut(&txn) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                readers.active.remove(&txn);
            }
        }
    }

    /// Oldest snapshot still open, if any.
    pub(crate) fn oldest_reader(&self) -> Option<u64> {
        lock(&self.readers).active.keys().next().copied()
    }

    pub(crate) fn publish(&self, meta: Meta) {
        lock(&self.readers).latest = meta;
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
        self.poisoned.store(true, Ordering::Release);
        self.writer_free.notify_all();
    }
}
