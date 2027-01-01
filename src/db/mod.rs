//! [`Db`], the handle to an open database, and the state its transactions
//! share.

mod backup;
mod copy;
mod recovery;

pub use backup::BackupMode;
pub use recovery::Recovery;

use std::{
    fmt,
    hash::{BuildHasher, RandomState},
    iter,
    sync::{
        Arc, Condvar, Mutex, PoisonError, RwLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use crate::{
    BlobStager, Durability, Encryption, Error, Options, Protection, ReadTxn, Result, WriteTxn,
    alloc::Shared,
    crypto::Crypt,
    ecc::{self, CODEWORD},
    io::{
        IoBackend, Memory, PageWrite, Protected, is_protected, read_retrying, spare_offset,
        stored_pages,
    },
    num::{Padded, lock, mul, read, to_u64, to_usize, usize_from, write},
    pager::{
        Meta, NodePtr, Pager,
        meta::{self, FIRST_DATA_PAGE, HEAD_BYTES, HEADER_COPIES, Header, meta_pages},
    },
    txn::Published,
};
#[cfg(feature = "cluster")]
use crate::{cluster::Cluster, io::Dir};

/// An open database.
///
/// Cloning is cheap and clones share everything, so hand one to each thread.
/// Any number of [`ReadTxn`]s run alongside one [`WriteTxn`], and a second
/// writer waits for the first to finish. With the `cluster` feature, a
/// database opened with `open_dir` runs many writers at once instead.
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
    engine: Engine,
}

#[derive(Clone)]
enum Engine {
    File(Arc<Inner>),
    #[cfg(feature = "cluster")]
    Cluster(Arc<Cluster>),
}

/// How long [`Db::write`] retries on conflicts before giving up.
const RETRY_FOR: Duration = Duration::from_secs(1);
/// The longest wait between two attempts.
const MAX_WAIT: Duration = Duration::from_millis(10);

/// A random wait shorter than `limit`, so writers that conflicted don't retry
/// in step ("full jitter").
fn jitter(limit: Duration) -> Duration {
    let limit = u64::try_from(limit.as_nanos()).unwrap_or(u64::MAX);
    let random = RandomState::new().hash_one(());
    Duration::from_nanos(random.checked_rem(limit).unwrap_or(0))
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
    /// Shared by the write transaction and blob stagers.
    pub(crate) alloc: Shared,
    /// Counts recoveries, which replace `alloc` and end every lease taken from
    /// the one before. Stagers write under the read lock.
    pub(crate) stage_gate: RwLock<u64>,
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
    /// reaches them, and move pages off the end while many are free; see
    /// [`Db::compact`].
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
    /// Oldest commit either slot may still hold on disk. Pages freed after it
    /// stay reserved, or a fallback to that slot would find them overwritten.
    pub(crate) oldest_slot_txn: u64,
    /// Where compaction goes on from.
    pub(crate) compact_from: crate::txn::Resume,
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

    /// Records that everything up to `meta` has reached the disk. Returns the
    /// pages a trim must keep: as many as either meta slot reaches.
    pub(crate) fn mark_durable(&mut self) -> u64 {
        let keep = self.meta.next_page.max(self.durable_pages);
        // The old durable slot becomes the fallback, now as synced as the other.
        if self.latest_slot != self.durable_slot {
            self.oldest_slot_txn = self.durable_txn;
        }
        self.durable_txn = self.meta.txn;
        self.durable_slot = self.latest_slot;
        self.durable_pages = self.meta.next_page;
        keep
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
    /// Storage that's failing still opens as long as the last commit can be
    /// found: if part of it can't be read, or the storage can't be written, as
    /// on a full disk or a read-only file system, reads work wherever they
    /// don't touch what's unreadable, and [`begin_write`](Self::begin_write)
    /// fails until the storage recovers. A file opened on a read-only file
    /// system has to be opened again to write.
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
    /// has it locked. That includes both copies of a meta slot failing to read,
    /// rather than being damaged: opening again once the storage reads keeps a
    /// commit that falling back would lose. Fails with
    /// [`Error::InvalidOptions`] for options it can't use, with
    /// [`Error::Corruption`] for a file that isn't a tachyon-db database or has
    /// lost its meta pages, which is left as it was, and with
    /// [`Error::WrongKey`] for an encrypted file the key doesn't open.
    ///
    /// With the `cluster` feature, a directory at `path` opens as `open_dir`
    /// would.
    #[cfg(any(unix, windows))]
    pub fn open(path: impl AsRef<std::path::Path>, options: Options) -> Result<Self> {
        // Before the file is created, so bad options leave nothing behind.
        options.check()?;
        #[cfg(feature = "cluster")]
        if path.as_ref().is_dir() {
            return Self::open_dir(crate::io::Directory::open(path.as_ref())?, options);
        }
        #[cfg(unix)]
        let existed = path.as_ref().exists();
        let io = Box::new(crate::io::Posix::open(path.as_ref())?);
        // Without this a power loss can drop a new file's directory entry. On
        // every open, as one that crashed after creating the file but before
        // this leaves one the next open takes for existing. NTFS journals
        // directory entries itself.
        #[cfg(unix)]
        crate::io::sync_parent_dir(path.as_ref(), existed)?;
        Self::with_backend(io, options)
    }

    /// Opens or creates a database on a backend of your own.
    ///
    /// # Errors
    /// Fails as [`open`](Self::open) does.
    pub fn open_with(backend: impl IoBackend + 'static, options: Options) -> Result<Self> {
        Self::with_backend(Box::new(backend), options)
    }

    /// Creates an empty database in memory, which is gone once the last
    /// handle drops. Mostly useful for tests.
    ///
    /// # Errors
    /// Fails only if `options` are invalid.
    pub fn in_memory(options: Options) -> Result<Self> {
        Self::open_with(Memory::new(), options)
    }

    /// Opens or creates a database under the `cluster` engine in `dir`, which
    /// must hold nothing else.
    ///
    /// Pages live in segment files and change in place, logged first, and
    /// rows are versioned: readers never wait, and writers run side by side,
    /// waiting only on the page they change. Two writers changing the same row
    /// fail the later one with [`Error::WriteConflict`], which
    /// [`write`](Self::write) retries. A crash loses nothing committed under
    /// [`Durability::Immediate`]; opening replays the log.
    ///
    /// [`copy_to`](Self::copy_to) converts between this and a single file,
    /// and [`backup`](Self::backup) writes one.
    ///
    /// ```
    /// use tachyon_db::{Db, Options, io::MemoryDir};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::open_dir(MemoryDir::new(), Options::default())?;
    /// db.write(|tx| tx.table::<str, u64>("counters")?.insert("visits", 1))?;
    /// assert_eq!(db.read(|rx| rx.table::<str, u64>("counters")?.get("visits"))?, Some(1));
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Fails with [`Error::InvalidOptions`] for options it can't use or a
    /// directory holding other files, with [`Error::WrongKey`] for the wrong
    /// key, with [`Error::Corruption`] for damage the log can't account for,
    /// and if the storage does.
    #[cfg(feature = "cluster")]
    pub fn open_dir(dir: impl Dir + 'static, options: Options) -> Result<Self> {
        let cluster = Cluster::open(dir, options, false)?;
        Ok(Self {
            engine: Engine::Cluster(Arc::new(cluster)),
        })
    }

    /// The file engine's state, for what only it supports.
    #[cfg_attr(
        not(feature = "cluster"),
        expect(
            clippy::unnecessary_wraps,
            reason = "always succeeds without `cluster`"
        )
    )]
    pub(super) const fn file(&self) -> Result<&Arc<Inner>> {
        match &self.engine {
            Engine::File(inner) => Ok(inner),
            #[cfg(feature = "cluster")]
            Engine::Cluster(_) => Err(Error::Unsupported("a single-file operation on a cluster")),
        }
    }

    #[cfg(all(test, feature = "cluster"))]
    pub(crate) const fn cluster(&self) -> Option<&Arc<Cluster>> {
        match &self.engine {
            Engine::File(_) => None,
            Engine::Cluster(cluster) => Some(cluster),
        }
    }

    pub(super) fn pager(&self) -> &Pager {
        match &self.engine {
            Engine::File(inner) => &inner.pager,
            #[cfg(feature = "cluster")]
            Engine::Cluster(cluster) => &cluster.store.pager,
        }
    }

    pub(crate) fn with_backend(io: Box<dyn IoBackend>, mut options: Options) -> Result<Self> {
        options.check()?;
        // Not kept: from here on only derived keys stay in memory.
        let encryption = options.encryption.take();
        let (io, crypt) = if unfinished(&*io, &options, encryption.is_some()) {
            create(io, &options, encryption.as_ref())?
        } else {
            let found = read_header(&*io, encryption.as_ref()).or_else(|e| {
                let plain = encryption.is_none();
                let deduced = plain.then(|| deduce_header(&*io)).flatten().ok_or(e)?;
                Ok::<_, Error>((deduced.0, None, deduced.1))
            });
            let (header, crypt, head) = found?;
            (Protected::new(io, header, head), crypt)
        };
        let pager = Pager::new(io, options.cache_bytes, crypt);
        let opened = recovery::recover(&pager, 0)?;
        // Best effort: what's in memory is enough to run on.
        drop(pager.protected().heal_head());
        Ok(Self {
            engine: Engine::File(Arc::new(Inner::new(pager, options, opened))),
        })
    }

    /// Starts a read-only transaction on the latest committed state.
    ///
    /// This never waits, and later commits don't affect the transaction.
    #[must_use]
    pub fn begin_read(&self) -> ReadTxn {
        match &self.engine {
            Engine::File(inner) => ReadTxn::begin(inner),
            #[cfg(feature = "cluster")]
            Engine::Cluster(cluster) => ReadTxn::begin_cluster(cluster),
        }
    }

    /// Starts streaming a value to disk without the write transaction, so
    /// other commits go on while it's written. A short transaction then stores
    /// it with [`TableMut::attach`](crate::TableMut::attach), atomically with
    /// whatever else it changes.
    ///
    /// Stagers run side by side, each on its own thread if need be. Their pages
    /// count as free in [`stats`](Self::stats) until attached, and a crash or
    /// a dropped [`StagedBlob`](crate::StagedBlob) frees them.
    ///
    /// ```
    /// use std::{io::Write, thread};
    /// use tachyon_db::{Db, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// let mut stager = db.stage()?;
    /// let staged = thread::spawn(move || -> tachyon_db::Result<_> {
    ///     stager.write_all(&[7; 1 << 20])?;
    ///     stager.finish()
    /// });
    /// // Meanwhile, commits go on.
    /// let tx = db.begin_write()?;
    /// tx.table::<str, u64>("counters")?.insert("tracks", 1)?;
    /// tx.commit()?;
    ///
    /// let tx = db.begin_write()?;
    /// tx.table::<str, u64>("meta")?.insert("track", 1 << 20)?;
    /// tx.table::<str, [u8]>("audio")?.attach("track", staged.join().unwrap()?)?;
    /// tx.commit()?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A stager's writes fail with [`Error::Poisoned`] from a failed commit
    /// until [`begin_write`](Self::begin_write) recovers from it.
    ///
    /// # Errors
    /// Fails with [`Error::Unsupported`] under the `cluster` engine, whose
    /// writers don't wait for each other in the first place.
    pub fn stage(&self) -> Result<BlobStager> {
        Ok(BlobStager::new(self.file()?))
    }

    /// Starts the write transaction, waiting while another one is active.
    /// Under the `cluster` engine, starts one of many and never waits.
    ///
    /// A thread holding a write transaction deadlocks if it calls this, or
    /// anything else that waits for the writer, such as
    /// [`stats`](Self::stats), [`check_integrity`](Self::check_integrity), or
    /// [`sync`](Self::sync) under [`Durability::Eventual`].
    ///
    /// After a failed commit or [`sync`](Self::sync), or an [`open`](Self::open)
    /// of storage that was failing, this first recovers the last committed state
    /// from the disk, as reopening would, so an error such as a full disk lasts
    /// only while the storage keeps failing.
    ///
    /// # Errors
    /// Fails if that recovery does: with [`Error::Io`] while the storage still
    /// fails, and with [`Error::Poisoned`] while readers hold commits that a
    /// failed sync lost. Also fails with [`Error::Corruption`] if the free list
    /// is inconsistent, or if recovering would lose a commit a sync had made
    /// durable, which only the storage losing it can cause. Nothing is written
    /// then, so reopening rolls back to what reads and
    /// [`recovery`](Self::recovery) reports it.
    pub fn begin_write(&self) -> Result<WriteTxn> {
        #[cfg(feature = "cluster")]
        if let Engine::Cluster(cluster) = &self.engine {
            return Ok(WriteTxn::begin_cluster(cluster));
        }
        let inner = self.file()?;
        let state = inner
            .acquire_writer(true)?
            .ok_or(Error::Corruption("no writer state"))?;
        WriteTxn::begin(inner, state)
    }

    /// Starts the write transaction without waiting, returning `None` if
    /// another one is active.
    ///
    /// # Errors
    /// Fails as [`begin_write`](Self::begin_write) does.
    pub fn try_begin_write(&self) -> Result<Option<WriteTxn>> {
        #[cfg(feature = "cluster")]
        if let Engine::Cluster(cluster) = &self.engine {
            return Ok(Some(WriteTxn::begin_cluster(cluster)));
        }
        let inner = self.file()?;
        inner
            .acquire_writer(false)?
            .map(|state| WriteTxn::begin(inner, state))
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
    /// rolling back if it returns an error. On [`Error::WriteConflict`],
    /// which only the `cluster` engine reports, it runs `f` again in a new
    /// transaction after a short, growing wait, for up to a second.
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
    /// [`commit`](WriteTxn::commit), and [`Error::WriteConflict`] if
    /// conflicts go on for a second.
    pub fn write<T>(&self, mut f: impl FnMut(&WriteTxn) -> Result<T>) -> Result<T> {
        let start = Instant::now();
        let mut wait = Duration::from_micros(100);
        loop {
            match self.write_once(&mut f) {
                Err(Error::WriteConflict) if start.elapsed() < RETRY_FOR => {
                    std::thread::sleep(jitter(wait));
                    wait = wait.saturating_mul(2).min(MAX_WAIT);
                }
                result => return result,
            }
        }
    }

    fn write_once<T>(&self, f: &mut impl FnMut(&WriteTxn) -> Result<T>) -> Result<T> {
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
    /// Fails if the backend does, as [`commit`](WriteTxn::commit) can. The
    /// kernel may have dropped the unsynced pages, so the next write
    /// transaction recovers from the disk first, which can roll back to the
    /// last sync that succeeded. Also fails as
    /// [`begin_write`](Self::begin_write) does.
    pub fn sync(&self) -> Result<()> {
        #[cfg(feature = "cluster")]
        if let Engine::Cluster(cluster) = &self.engine {
            return cluster.sync();
        }
        if self.file()?.options.durability == Durability::Immediate {
            return Ok(());
        }
        self.begin_write()?.sync()
    }

    /// Shrinks the file to little more than its live data, and makes that
    /// durable.
    ///
    /// Commits do this on their own while an eighth or more of the file is
    /// unused, moving a few pages off its end each time, so a database that
    /// keeps being written stays near its live size whatever it deletes.
    /// Under [`Durability::Eventual`] only the first commit after each sync
    /// does, as pages moved off stay reserved until a sync anyway. This
    /// does it at once, which suits a large delete with no commits to follow.
    /// It commits and syncs in rounds, waiting for the active write
    /// transaction before each, and stops once a few passes over every table
    /// leave the file no shorter. A reader keeps the pages its snapshot needs,
    /// so those it holds stay.
    ///
    /// ```
    /// use tachyon_db::{Db, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// db.write(|tx| tx.table::<u64, [u8]>("logs")?.extend((0..10_000u64).map(|i| (i, [0; 512]))))?;
    /// db.write(|tx| tx.table::<u64, [u8]>("logs")?.remove_range(..9_000u64).map(drop))?;
    /// db.compact()?;
    /// let stats = db.stats()?;
    /// assert!(stats.file_bytes - stats.free_bytes > stats.file_bytes / 2);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Under the `cluster` engine this vacuums instead: it drops the row
    /// versions no reader can see, the trees of deleted tables, and the pages
    /// they held, which later writes reuse. Segments don't shrink. Commits do
    /// this on their own for the rows they delete, so it's only needed after
    /// deleting tables or rolling back large transactions.
    ///
    /// # Errors
    /// Fails as [`begin_write`](Self::begin_write), [`commit`](WriteTxn::commit)
    /// and [`sync`](Self::sync) do.
    pub fn compact(&self) -> Result<()> {
        /// Passes over every table in a row that leave the file no shorter
        /// before this gives up, as when a reader holds the pages it would free.
        const IDLE_PASSES: usize = 3;
        #[cfg(feature = "cluster")]
        if let Engine::Cluster(cluster) = &self.engine {
            return cluster.vacuum();
        }
        let (mut shortest, mut idle) = (u64::MAX, 0_usize);
        loop {
            let round = self.begin_write()?.compact()?;
            // What a round moves off is reusable, and cut off the end, only
            // once it's durable.
            self.sync()?;
            // A commit cuts the file only down to where the one before it
            // ended, which the other meta slot may need, so a round that
            // shrinks it gets another.
            if round.pages < shortest {
                (shortest, idle) = (round.pages, 0);
                continue;
            }
            match round.passed {
                None => return Ok(()),
                Some(true) => {
                    idle = idle.saturating_add(1);
                    if idle == IDLE_PASSES {
                        return Ok(());
                    }
                }
                Some(false) => {}
            }
        }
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
        let (file_bytes, free_bytes) = match &self.engine {
            Engine::File(_) => self.begin_write()?.space()?,
            #[cfg(feature = "cluster")]
            Engine::Cluster(cluster) => cluster.space()?,
        };
        Ok(Stats {
            file_bytes,
            free_bytes,
            repaired_pages: self.pager().protected().repaired(),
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
    /// Fails with [`Error::Corruption`] describing the first problem found,
    /// and with [`Error::Unsupported`] under the `cluster` engine.
    pub fn check_integrity(&self) -> Result<()> {
        self.file()?;
        self.begin_write()?.check_integrity()
    }

    /// What this open had to give up, if anything.
    ///
    /// A valid meta slot whose commit fails its checks looks the same whether
    /// a crash cut that commit short or the disk damaged it afterwards. Either
    /// way the database opens at the previous commit, and it passes
    /// [`check_integrity`](Self::check_integrity), so this is the only sign
    /// that a commit is gone. Opening overwrites the meta that held it, so it
    /// can't come back half overwritten by later commits. If the other slot is
    /// lost too, the commit opens damaged, and reads that reach the damage fail.
    ///
    /// After a crash under [`Durability::Immediate`], this can mean a commit
    /// that never returned. If the program knows its last commit returned, a
    /// report here means the storage lost data.
    ///
    /// After a clean close the last commit isn't checked, like the ones before
    /// it, so damage to it fails the reads that reach it and
    /// [`check_integrity`](Self::check_integrity) instead of showing up here.
    ///
    /// This handle never rolls back past a synced commit on its own: if
    /// recovering from a failed commit would, writing fails until a reopen.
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
        self.file().ok()?.recovery.as_ref()
    }

    /// The name of the I/O backend in use, such as `"posix"`.
    #[must_use]
    pub fn backend_name(&self) -> &'static str {
        self.pager().io().name()
    }
}

impl fmt::Debug for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db")
            .field("backend", &self.backend_name())
            .field("page_size", &self.pager().page_size())
            .finish_non_exhaustive()
    }
}

/// Writes both meta slots, then the header's first sector, then the rest of
/// the head, syncing between them. A file with a header therefore has its
/// metas, and one without is [`unfinished`] and starts over.
pub(crate) fn create(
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
    io.write_batch(empty_metas(crypt.as_ref(), io.payload())?)?;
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
pub(crate) fn read_header(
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

/// The header of a plain file that lost every copy of it, and the head it
/// belongs in. Its metas tell: the page size by where they are, and the
/// protection by what surrounds them.
fn deduce_header(io: &dyn IoBackend) -> Option<(Header, Vec<u8>)> {
    let mut head = vec![0; HEAD_BYTES];
    // One that still names itself may be of another format.
    if read_retrying(io, 0, &mut head).is_ok()
        && HEADER_COPIES
            .iter()
            .any(|&at| head.get(at..).is_some_and(meta::is_plain_header))
    {
        return None;
    }
    let header = meta::PAGE_SIZES.into_iter().find_map(|page_size| {
        let meta_at = |page: u64| {
            let mut block = vec![0; usize_from(page_size)];
            read_retrying(io, page.checked_mul(page_size.into())?, &mut block).ok()?;
            Meta::decode(&block).ok().map(|_| block)
        };
        let metas: Vec<_> = (1..FIRST_DATA_PAGE)
            .filter_map(|page| Some((page, meta_at(page)?)))
            .collect();
        // Those of another page size can pass for two.
        let [.., (page, block), _, _] = &*metas else {
            return None;
        };
        let protection = if !is_protected(*page, block) {
            Protection::None
        } else if stored_pages(Protection::Mirror, &[*page])
            .into_iter()
            .all(|copy| meta_at(copy).is_some())
        {
            Protection::Mirror
        } else {
            Protection::Ecc
        };
        Some(Header {
            page_size,
            protection,
        })
    })?;
    head = meta::encode_header(header);
    head.resize(HEAD_BYTES, 0);
    meta::spread_header(&mut head);
    Some((header, head))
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

/// The meta pages of a new file, as [`create`] writes them before the header.
fn empty_metas(crypt: Option<&Crypt>, payload: usize) -> Result<Vec<PageWrite>> {
    meta_pages(false)
        .into_iter()
        .chain(meta_pages(true))
        .map(|page| {
            Ok(PageWrite {
                offset: to_u64(payload).saturating_mul(page),
                data: Meta::empty().to_page(crypt, page, payload)?,
            })
        })
        .collect()
}

/// Whether the file holds no more than [`create`]'s writes before the header
/// can leave under `options`: each byte as written there, or zero, as a crash
/// keeps any of their sectors. Anything else isn't new, and must never be
/// written over, so doubt counts as no.
///
/// Comparing bytes, not only looking for zeros, is what keeps a damaged file
/// of smaller pages from passing: its data would sit where these metas go.
/// Encrypted metas are random, so there only their pages are taken on trust.
pub(crate) fn unfinished(io: &dyn IoBackend, options: &Options, encrypted: bool) -> bool {
    let header = Header {
        page_size: options.page_size,
        protection: options.protection,
    };
    let metas = stored_pages(
        options.protection,
        &[meta_pages(false), meta_pages(true)].concat(),
    );
    let is_new = || -> Result<bool> {
        let page_size = usize_from(options.page_size);
        let size = io.size()?;
        let pages = metas.iter().max().map_or(0, |last| last.saturating_add(1));
        if size > mul(pages, u64::from(options.page_size))? {
            return Ok(false);
        }
        let mut held = vec![0; to_usize(size)?];
        read_retrying(io, 0, &mut held)?;
        let image = Memory::new();
        let early = Protected::new(Box::new(image.clone()), header, Vec::new());
        early.write_batch(empty_metas(None, early.payload())?)?;
        let image = image.to_bytes();
        let written = image.chunks(page_size).map(Some).chain(iter::repeat(None));
        Ok(held
            .chunks(page_size)
            .zip(written)
            .zip(0..)
            .all(|((held, written), page)| {
                (encrypted && metas.contains(&page))
                    || held
                        .iter()
                        .zip(0..)
                        .all(|(&b, i)| b == 0 || written.and_then(|w: &[u8]| w.get(i)) == Some(&b))
            }))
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
    fn new(pager: Pager, options: Options, opened: recovery::Opened) -> Self {
        let recovery::Opened {
            state,
            alloc,
            recovery,
            unsettled,
        } = opened;
        let latest = Arc::new(Published::new(state.meta));
        Self {
            pager,
            options,
            published: Mutex::new(vec![Arc::downgrade(&latest)]),
            latest: Padded(RwLock::new(latest)),
            writer: Mutex::new(Some(state)),
            writer_free: Condvar::new(),
            poisoned: AtomicBool::new(unsettled.is_some()),
            recovery,
            alloc: Arc::new(Mutex::new(alloc)),
            stage_gate: RwLock::new(0),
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
    /// After a failed commit, whoever takes it first rebuilds it from the
    /// disk, which leaves it to the next one if that fails too.
    pub(crate) fn acquire_writer(&self, wait: bool) -> Result<Option<WriterState>> {
        let mut slot = lock(&self.writer);
        loop {
            if slot.is_some() {
                if self.poisoned.load(Ordering::Acquire) {
                    // Before trying, so an error or a panic still hands on.
                    self.writer_free.notify_one();
                    let synced = slot.as_ref().map_or(0, |state| state.durable_txn);
                    *slot = Some(self.recover(synced)?);
                    self.poisoned.store(false, Ordering::Release);
                }
                return Ok(slot.take());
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

    /// Marks the writer state as out of step with the disk. Its holder is
    /// cutting a commit short, so nobody else can take it before this lands.
    pub(crate) fn poison(&self) {
        self.poisoned.store(true, Ordering::Release);
    }

    /// Whether the writer state awaits a recovery, which ends every lease
    /// and may free pages that readers of lost commits still hold.
    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    /// Cuts the file back to `keep` pages, sparing leases past it.
    pub(crate) fn trim(&self, keep: u64, slack: u64) {
        let alloc = lock(&self.alloc);
        self.pager.trim(keep.max(alloc.staged_end()), slack);
    }

    /// The writer state as reopening would find it, which it also publishes.
    /// Blobs staged before it are lost, as their leases were never persisted.
    /// Fails, writing nothing, if that is older than `synced`, the last commit
    /// a sync made durable: the storage lost it, which only a reopen reports.
    fn recover(&self, synced: u64) -> Result<WriterState> {
        // Held throughout, so no stager writes while recovery rewrites.
        let mut epoch = write(&self.stage_gate);
        let recovery::Opened {
            state,
            alloc,
            unsettled,
            ..
        } = recovery::recover(&self.pager, synced)?;
        if let Some(e) = unsettled {
            return Err(e);
        }
        *lock(&self.alloc) = alloc;
        *epoch = epoch.wrapping_add(1);
        drop(epoch);
        let txn = state.meta.txn;
        if self.pin_latest().meta.txn != txn {
            self.publish(state.meta);
        }
        // A failed sync can lose published commits. Their pages are free to
        // the recovered state, so nothing gets written while one is read.
        let rolled_back = lock(&self.published)
            .iter()
            .filter_map(Weak::upgrade)
            .any(|p| p.meta.txn > txn);
        if rolled_back {
            return Err(Error::Poisoned);
        }
        Ok(state)
    }
}
