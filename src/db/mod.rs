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
    Durability, Encryption, Error, Options, Protection, ReadTxn, Result, WriteTxn,
    alloc::Allocator,
    crypto::Crypt,
    ecc::{self, CODEWORD},
    io::{IoBackend, Memory, PageWrite, Protected, read_retrying, spare_offset, stored_pages},
    num::{Padded, lock, mul, read, to_u64, to_usize, usize_from, write},
    pager::{
        Meta, NodePtr, Pager,
        meta::{self, HEAD_BYTES, HEADER_COPIES, Header, meta_pages},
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
    /// Commits cut those at the end of the file off it once neither meta slot
    /// reaches them, and [`Db::copy_to`] leaves the rest behind.
    pub free_bytes: u64,
    /// Pages this handle has found damaged and repaired. Anything above zero
    /// means the storage is losing data; see [`Protection`].
    pub repaired_pages: u64,
}

/// The header of a new file reaches the disk in this one write, so a crash
/// leaves a whole header or none: disks keep or lose a sector whole.
const HEADER_SECTOR: usize = 512;

/// State owned by whichever transaction is writing.
pub(crate) struct WriterState {
    pub(crate) meta: Meta,
    /// Slot holding `meta`.
    pub(crate) latest_slot: bool,
    pub(crate) durable_txn: u64,
    /// Slot holding the durable meta; commits write the other one.
    pub(crate) durable_slot: bool,
    /// `next_page` of the durable meta.
    pub(crate) durable_pages: u64,
    /// Held by the write transaction while one runs.
    pub(crate) alloc: Allocator,
    /// Pages holding the persisted allocator of `meta`.
    pub(crate) freelist_pages: Vec<u64>,
}

impl WriterState {
    /// The free list `meta` points to, unless open had to rebuild it, which
    /// leaves no pages holding it.
    pub(crate) fn stored_freelist(&self) -> Option<NodePtr> {
        self.meta
            .freelist
            .filter(|_| !self.freelist_pages.is_empty())
    }

    /// Records that everything up to `meta` has reached the disk.
    pub(crate) const fn mark_durable(&mut self) {
        self.durable_txn = self.meta.txn;
        self.durable_slot = self.latest_slot;
        self.durable_pages = self.meta.next_page;
    }

    /// Tells the next open that the last commit is whole, so it has nothing to
    /// check. The commit's own slot takes this, one copy per sync, so a crash
    /// always leaves a copy to open from and the older slot stays a fallback.
    fn close(&self, pager: &Pager) -> Result<()> {
        let meta = Meta {
            durable_txn: self.meta.txn,
            ..self.meta
        };
        if meta == self.meta {
            return Ok(());
        }
        if self.durable_txn != self.meta.txn {
            pager.sync()?;
        }
        for page in meta_pages(self.latest_slot) {
            pager.write(vec![pager.meta_write(meta, page)?])?;
            pager.sync()?;
        }
        Ok(())
    }
}

impl Db {
    /// Opens the database file at `path`, creating it if it doesn't exist.
    ///
    /// If the last process crashed mid-commit, this rolls back to the last
    /// commit that reached the disk in one piece, which
    /// [`recovery`](Self::recovery) reports. The file stays locked until
    /// the last clone of the handle is dropped, along with every transaction,
    /// [`BlobReader`](crate::BlobReader) and [`Ref`](crate::Ref) to a large
    /// value. That's a clean close: it syncs what
    /// [`Durability::Eventual`] hasn't, and the next open starts without
    /// checking the last commit.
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
    /// database or has lost its meta pages, which is left as it was, and with
    /// [`Error::WrongKey`] for an encrypted file the key doesn't open.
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
        let created = unfinished(&*io, &options);
        let (io, crypt) = if created {
            create(io, &options, encryption.as_ref())?
        } else {
            let (header, crypt, head) = read_header(&*io, encryption.as_ref())?;
            (Protected::new(io, header, head), crypt)
        };
        let pager = Pager::new(io, options.cache_bytes, crypt);
        let (state, recovery) = recovery::recover(&pager)?;
        // Best effort: what's in memory is enough to run on.
        drop(pager.protected().heal_head());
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
    /// [`Error::Corruption`] if the free list is inconsistent.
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
    /// Reading also repairs what [`Protection`] can, both
    /// copies of every live page included, so running this now and then keeps
    /// damage from piling up on pages nobody reads. Only what can't be repaired
    /// is reported.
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
    /// that a commit is gone. Opening overwrites the meta that held it, so it
    /// can't come back half overwritten by later commits.
    ///
    /// After a crash under [`Durability::Immediate`], this can mean a commit
    /// that never returned. If the program knows its last commit returned, a
    /// report here means the storage lost data.
    ///
    /// After a clean close the last commit isn't checked, like the ones before
    /// it, so damage to it fails the reads that reach it and
    /// [`check_integrity`](Self::check_integrity) instead of showing up here.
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

/// Writes both meta slots, then the header's first sector, then the rest of
/// the head, syncing between them. A file with a header therefore has its metas, and one
/// without is [`unfinished`] and starts over.
fn create(
    io: Box<dyn IoBackend>,
    options: &Options,
    encryption: Option<&Encryption>,
) -> Result<(Protected, Option<Crypt>)> {
    let header = Header {
        page_size: options.page_size,
        protection: options.protection,
    };
    let (crypt, mut first_page) = if let Some(encryption) = encryption {
        let (crypt, page) = Crypt::create(encryption, header)?;
        (Some(crypt), page)
    } else {
        let mut page = meta::encode_header(header);
        page.resize(usize_from(header.page_size), 0);
        (None, page)
    };
    meta::spread_header(&mut first_page);
    let head = first_page.get(..HEAD_BYTES).unwrap_or_default().to_vec();
    let rest = first_page.split_off(HEADER_SECTOR);
    let io = Protected::new(io, header, head);
    let page_size = io.payload();
    let mut metas = Vec::new();
    for page in meta_pages(false).into_iter().chain(meta_pages(true)) {
        metas.push(PageWrite {
            offset: to_u64(page_size).saturating_mul(page),
            data: Meta::empty().to_page(crypt.as_ref(), page, page_size)?,
        });
    }
    io.write_batch(metas)?;
    io.sync()?;
    io.raw().write_batch(vec![PageWrite {
        offset: 0,
        data: first_page,
    }])?;
    io.sync()?;
    io.raw().write_batch(vec![PageWrite {
        offset: to_u64(HEADER_SECTOR),
        data: rest,
    }])?;
    io.write_spare()?;
    io.sync()?;
    Ok((io, crypt))
}

/// Reads whichever copy of the header survives, returning it with the head as
/// it should be.
fn read_header(
    io: &dyn IoBackend,
    encryption: Option<&Encryption>,
) -> Result<(Header, Option<Crypt>, Vec<u8>)> {
    let size = io.size()?.min(to_u64(HEAD_BYTES));
    let mut head = vec![0; to_usize(size)?];
    let read = read_retrying(io, 0, &mut head).map_err(Error::from);
    let (header, crypt, sound) = match read.and_then(|()| parse_header(&head, encryption)) {
        Ok(found) => found,
        Err(e) => {
            let (spare, found) = read_spare(io, encryption).ok_or(e)?;
            head = spare;
            found
        }
    };
    head.resize(HEAD_BYTES, 0);
    if let Some(first) = head.first_chunk_mut::<CODEWORD>() {
        *first = sound;
    }
    meta::spread_header(&mut head);
    Ok((header, crypt, head))
}

/// A file's header, its keys, and a copy that opened them.
type ParsedHeader = (Header, Option<Crypt>, [u8; CODEWORD]);

/// The spare of a mirrored file's head. Where it is depends on the page size,
/// which is what's been lost, so each is tried.
fn read_spare(
    io: &dyn IoBackend,
    encryption: Option<&Encryption>,
) -> Option<(Vec<u8>, ParsedHeader)> {
    meta::PAGE_SIZES.into_iter().find_map(|page_size| {
        let mut head = vec![0; HEAD_BYTES];
        read_retrying(io, spare_offset(page_size), &mut head).ok()?;
        let found = parse_header(&head, encryption).ok()?;
        let header = found.0;
        (header.page_size == page_size && header.protection == Protection::Mirror)
            .then_some((head, found))
    })
}

fn parse_copy(copy: &[u8], encryption: Option<&Encryption>) -> Result<(Header, Option<Crypt>)> {
    let Some(encryption) = encryption else {
        return meta::decode_header(copy).map(|header| (header, None));
    };
    if meta::is_plain_header(copy) {
        return Err(Error::InvalidOptions("the file is not encrypted"));
    }
    let sealed = copy
        .first_chunk()
        .ok_or(Error::Corruption("truncated header"))?;
    Crypt::open(encryption, sealed).map(|(crypt, header)| (header, Some(crypt)))
}

/// The first copy in `head` that opens, as it is or repaired. An error is the
/// first copy's, which is what a file that was never ours deserves.
pub(crate) fn parse_header(head: &[u8], encryption: Option<&Encryption>) -> Result<ParsedHeader> {
    let mut first_error = None;
    for offset in HEADER_COPIES {
        let Some(copy) = head.get(offset..) else {
            break;
        };
        let mut word = [0; CODEWORD];
        for (w, &b) in word.iter_mut().zip(copy) {
            *w = b;
        }
        let stored = word;
        let attempt = parse_copy(&word, encryption).or_else(|e| {
            if matches!(e, Error::InvalidOptions(_)) || !ecc::decode(&mut word) || word == stored {
                return Err(e);
            }
            parse_copy(&word, encryption).map_err(|_| e)
        });
        match attempt {
            Ok((header, crypt)) => return Ok((header, crypt, word)),
            Err(e @ Error::InvalidOptions(_)) => return Err(e),
            Err(e) => {
                first_error.get_or_insert(e);
            }
        }
    }
    Err(first_error.unwrap_or(Error::Corruption("not a tachyon-db file")))
}

/// Whether the file holds no more than [`create`]'s writes before the header
/// can leave under `options`: nothing, or holes, but for the metas. Anything
/// else isn't new, and must never be written over, so doubt counts as no.
fn unfinished(io: &dyn IoBackend, options: &Options) -> bool {
    let metas = stored_pages(
        options.protection,
        &[meta_pages(false), meta_pages(true)].concat(),
    );
    let is_new = || -> Result<bool> {
        let page_size = u64::from(options.page_size);
        let size = io.size()?;
        let pages = metas.iter().max().map_or(0, |last| last.saturating_add(1));
        if size > mul(pages, page_size)? {
            return Ok(false);
        }
        let mut block = vec![0; usize_from(options.page_size)];
        for page in (0..pages).filter(|page| !metas.contains(page)) {
            let offset = mul(page, page_size)?;
            let left = to_usize(size.saturating_sub(offset).min(page_size))?;
            if left == 0 {
                break;
            }
            let stored = block.get_mut(..left).unwrap_or_default();
            io.read_at(offset, stored)?;
            if stored.iter().any(|&b| b != 0) {
                return Ok(false);
            }
        }
        Ok(true)
    };
    is_new().unwrap_or(false)
}

impl Drop for Inner {
    fn drop(&mut self) {
        // Nothing runs after a failed commit, whose state reopening decides.
        if *self.poisoned.get_mut() {
            return;
        }
        let writer = self.writer.get_mut();
        let writer = writer.unwrap_or_else(PoisonError::into_inner);
        if let Some(state) = writer {
            // Best effort: without it the next open checks the last commit.
            drop(state.close(&self.pager));
        }
    }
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
