//! Crash test: random transactions, then power loss where each unsynced
//! write survives whole, torn, or not at all. Recovery must yield a
//! committed state no older than the last durable one.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "tests report failure by panicking"
)]

mod common;

use common::{Model, TABLE, contents, random_key, random_op, random_value};
use std::{
    io,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

use tachyon_db::{
    Db, Durability, Encryption, EncryptionKey, Error, Options, Protection, Provider,
    io::{IoBackend, Memory, PageWrite},
};

const ROUNDS: usize = 150;
/// Past the header and the two copies of each meta slot.
const FIRST_DATA_PAGE: usize = 5;
/// What the code can repair for certain, wherever in a page they land.
const BAD_BYTES_PER_PAGE: usize = 16;
/// How many times the engine tries a read.
const READ_TRIES: usize = 4;

/// A plain file half the time, when any provider is built in.
fn random_encryption() -> Option<Encryption> {
    let provider = *Provider::ALL.get(rand::random_range(0..2 * Provider::ALL.len().max(1)))?;
    let mut encryption = Encryption::new(EncryptionKey::new(rand::random()), provider);
    let ciphers = provider.ciphers();
    encryption.cipher = ciphers[rand::random_range(0..ciphers.len())];
    Some(encryption)
}

/// Storage whose sync can be made to fail, which leaves a commit's writes
/// unsynced as a crash in the middle of `commit` would.
#[derive(Debug)]
struct Interruptible(Memory, Arc<AtomicBool>);

impl IoBackend for Interruptible {
    fn size(&self) -> io::Result<u64> {
        self.0.size()
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.0.read_at(offset, buf)
    }
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        self.0.write_batch(writes)
    }
    fn sync(&self) -> io::Result<()> {
        if self.1.load(Ordering::Relaxed) {
            return Err(io::Error::other("interrupted"));
        }
        self.0.sync()
    }
    fn truncate(&self, len: u64) -> io::Result<()> {
        self.0.truncate(len)
    }
    fn name(&self) -> &'static str {
        "interruptible"
    }
}

/// Fails reads that cover any of some offsets until they're written, which is
/// when a disk remaps a bad sector.
#[derive(Debug)]
struct BadSector(Memory, Mutex<Vec<u64>>);

impl BadSector {
    fn new(mem: Memory, offsets: &[u64]) -> Self {
        Self(mem, Mutex::new(offsets.to_vec()))
    }

    fn covers(&self, offset: u64, len: usize) -> bool {
        let range = offset..offset + u64::try_from(len).unwrap();
        self.1.lock().unwrap().iter().any(|o| range.contains(o))
    }

    fn remap(&self, offset: u64, len: usize) {
        let range = offset..offset + u64::try_from(len).unwrap();
        self.1.lock().unwrap().retain(|o| !range.contains(o));
    }
}

impl IoBackend for BadSector {
    fn size(&self) -> io::Result<u64> {
        self.0.size()
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        if self.covers(offset, buf.len()) {
            return Err(io::Error::from_raw_os_error(5));
        }
        self.0.read_at(offset, buf)
    }
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        for w in &writes {
            self.remap(w.offset, w.data.len());
        }
        self.0.write_batch(writes)
    }
    fn sync(&self) -> io::Result<()> {
        self.0.sync()
    }
    fn name(&self) -> &'static str {
        "bad sector"
    }
}

/// Takes one from a count, unless none are left.
fn take_one(count: &AtomicUsize) -> bool {
    let left = count.load(Ordering::Relaxed);
    if left > 0 {
        count.store(left - 1, Ordering::Relaxed);
    }
    left > 0
}

/// Loses power at a chosen sync, which is where a crash splits a batch of writes.
#[derive(Debug)]
struct PowerCut(Memory, AtomicUsize);

impl IoBackend for PowerCut {
    fn size(&self) -> io::Result<u64> {
        self.0.size()
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.0.read_at(offset, buf)
    }
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        self.0.write_batch(writes)
    }
    fn sync(&self) -> io::Result<()> {
        if !take_one(&self.1) {
            return Err(io::Error::other("power cut"));
        }
        self.0.sync()
    }
    fn name(&self) -> &'static str {
        "power cut"
    }
}

/// Fails every sync after the given number of them, as a power cut does.
#[derive(Debug)]
struct Countdown(Memory, Arc<AtomicU64>);

impl IoBackend for Countdown {
    fn size(&self) -> io::Result<u64> {
        self.0.size()
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.0.read_at(offset, buf)
    }
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        self.0.write_batch(writes)
    }
    fn sync(&self) -> io::Result<()> {
        let left = self.1.load(Ordering::Relaxed);
        if left == 0 {
            return Err(io::Error::other("power cut"));
        }
        self.1.store(left - 1, Ordering::Relaxed);
        self.0.sync()
    }
    fn name(&self) -> &'static str {
        "countdown"
    }
}

/// Fails two reads in a row, after `skip` good ones.
#[derive(Debug)]
struct Hiccup {
    disk: Memory,
    skip: AtomicUsize,
    failures: AtomicUsize,
}

impl IoBackend for Hiccup {
    fn size(&self) -> io::Result<u64> {
        self.disk.size()
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        if !take_one(&self.skip) && take_one(&self.failures) {
            return Err(io::Error::from_raw_os_error(5));
        }
        self.disk.read_at(offset, buf)
    }
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        self.disk.write_batch(writes)
    }
    fn sync(&self) -> io::Result<()> {
        self.disk.sync()
    }
    fn name(&self) -> &'static str {
        "hiccup"
    }
}

/// Linux after a failed sync: the writes it lost stay readable from the
/// kernel's cache, marked clean, so no later sync writes them.
#[derive(Clone, Debug, Default)]
struct LostOnFailedSync {
    cached: Memory,
    durable: Memory,
    unsynced: Arc<Mutex<Vec<PageWrite>>>,
    fail_next_sync: Arc<AtomicBool>,
}

impl LostOnFailedSync {
    fn unsynced(&self) -> io::Result<std::sync::MutexGuard<'_, Vec<PageWrite>>> {
        self.unsynced
            .lock()
            .map_err(|_| io::Error::other("poisoned"))
    }
}

impl IoBackend for LostOnFailedSync {
    fn size(&self) -> io::Result<u64> {
        self.cached.size()
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.cached.read_at(offset, buf)
    }
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        let copies = writes.iter().map(|w| PageWrite {
            offset: w.offset,
            data: w.data.clone(),
        });
        self.unsynced()?.extend(copies);
        self.cached.write_batch(writes)
    }
    fn sync(&self) -> io::Result<()> {
        let writes = std::mem::take(&mut *self.unsynced()?);
        if self.fail_next_sync.swap(false, Ordering::Relaxed) {
            return Err(io::Error::from_raw_os_error(5));
        }
        self.durable.write_batch(writes)
    }
    fn truncate(&self, len: u64) -> io::Result<()> {
        self.cached.truncate(len)?;
        self.durable.truncate(len)
    }
    fn name(&self) -> &'static str {
        "lost on failed sync"
    }
}

/// Up to what can be repaired for certain, in every page.
/// Page positions are the same in both, unlike a mirror's.
fn none_or_ecc() -> Options {
    Options {
        protection: if rand::random() {
            Protection::None
        } else {
            Protection::Ecc
        },
        ..Options::default()
    }
}

fn rot(disk: &Memory) -> Memory {
    let mut image = disk.to_bytes();
    let page_size = usize::try_from(Options::default().page_size).unwrap();
    for page in image.chunks_mut(page_size) {
        for _ in 0..rand::random_range(0..=BAD_BYTES_PER_PAGE) {
            let at = rand::random_range(0..page.len());
            page[at] ^= 1 << rand::random_range(0..8);
        }
    }
    Memory::from_bytes(image)
}

#[test]
fn recovers_a_committed_state() {
    // Both outcomes must occur, or the test is not exercising recovery.
    let (mut kept_latest, mut fell_back) = (false, false);
    for _ in 0..ROUNDS {
        let durability = if rand::random_bool(0.3) {
            Durability::Immediate
        } else {
            Durability::Eventual
        };
        let protection = match rand::random_range(0..3) {
            0 => Protection::None,
            1 => Protection::Ecc,
            _ => Protection::Mirror,
        };
        let options = Options {
            durability,
            protection,
            encryption: random_encryption(),
            ..Options::default()
        };
        let mem = Memory::with_crash_simulation();
        let interrupted = Arc::new(AtomicBool::new(false));
        let backend = Interruptible(mem.clone(), Arc::clone(&interrupted));
        let db = Db::open_with(backend, options.clone()).unwrap();

        let mut states = vec![Model::new()];
        let mut durable = 0;
        for _ in 0..rand::random_range(1..12) {
            let tx = db.begin_write().unwrap();
            let mut next = states.last().unwrap().clone();
            for _ in 0..rand::random_range(1..30) {
                random_op(&tx, &mut next);
            }
            tx.commit().unwrap();
            states.push(next);
            if durability == Durability::Immediate {
                durable = states.len() - 1;
            } else if rand::random_bool(0.2) {
                db.sync().unwrap();
                durable = states.len() - 1;
            }
        }

        // The crash can also catch a transaction open, or inside its commit.
        let mut open = None;
        if rand::random_bool(0.5) {
            let tx = db.begin_write().unwrap();
            let mut next = states.last().unwrap().clone();
            for _ in 0..rand::random_range(1..30) {
                random_op(&tx, &mut next);
            }
            if rand::random() {
                open = Some(tx);
            } else {
                interrupted.store(true, Ordering::Relaxed);
                drop(tx.commit());
                states.push(next);
            }
        }

        // Each write is lost, kept, or torn into a random subset of sectors.
        let mut fate = 0;
        let crashed = mem.crash(|sector| {
            if sector == 0 {
                fate = rand::random_range(0..3);
            }
            match fate {
                0 => false,
                1 => true,
                _ => rand::random_bool(0.5),
            }
        });
        drop(open);
        drop(db);
        // The disk that lost power also rots: nothing durable may go with it.
        let crashed = if protection == Protection::None {
            crashed
        } else {
            rot(&crashed)
        };
        let db = Db::open_with(crashed, options).unwrap();
        let recovered = contents(&db);
        assert!(
            states[durable..].contains(&recovered),
            "recovered {} entries; durable state was #{durable} of {}",
            recovered.len(),
            states.len() - 1
        );
        db.check_integrity().unwrap();
        if &recovered == states.last().unwrap() {
            kept_latest = true;
        } else {
            fell_back = true;
        }

        // The recovered database keeps working.
        let tx = db.begin_write().unwrap();
        let mut next = recovered;
        random_op(&tx, &mut next);
        tx.commit().unwrap();
        assert_eq!(contents(&db), next);
        db.check_integrity().unwrap();
    }
    assert!(kept_latest && fell_back);
}

/// A crash anywhere in creation opens as a new database, whatever the mode,
/// and whichever sectors of the unsynced writes made it.
#[test]
fn interrupted_creation_starts_over() {
    for _ in 0..ROUNDS {
        let options = Options {
            protection: match rand::random_range(0..3) {
                0 => Protection::None,
                1 => Protection::Ecc,
                _ => Protection::Mirror,
            },
            encryption: random_encryption(),
            ..Options::default()
        };
        let mem = Memory::with_crash_simulation();
        let syncs = AtomicUsize::new(rand::random_range(0..4));
        drop(Db::open_with(PowerCut(mem.clone(), syncs), options.clone()));
        let crashed = mem.crash(|_| rand::random());

        let db = Db::open_with(crashed, options).unwrap();
        assert_eq!(db.recovery(), None);
        assert_eq!(contents(&db), Model::new());
        db.check_integrity().unwrap();
        let tx = db.begin_write().unwrap();
        let mut next = Model::new();
        random_op(&tx, &mut next);
        tx.commit().unwrap();
        assert_eq!(contents(&db), next);
    }
    // Lost data under a size the file system kept.
    let db = Db::open_with(Memory::from_bytes(vec![0; 512]), Options::default()).unwrap();
    assert_eq!(contents(&db), Model::new());
}

/// A file that lost its end or its start has lost data, so it's refused and
/// kept as it is, never taken for one that's still being created.
#[test]
fn a_damaged_file_is_never_started_over() {
    let options = none_or_ecc();
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    db.write(|tx| {
        tx.table::<str, [u8]>(TABLE)?
            .insert("key", b"value")
            .map(drop)
    })
    .unwrap();
    drop(db);

    let page_size = usize::try_from(options.page_size).unwrap();
    let cut = mem.to_bytes()[..rand::random_range(512..2 * page_size)].to_vec();
    let mut no_head = mem.to_bytes();
    no_head[..page_size].fill(0);
    for image in [cut, no_head] {
        let disk = Memory::from_bytes(image.clone());
        let refused = Db::open_with(disk.clone(), options.clone()).unwrap_err();
        assert!(matches!(refused, Error::Corruption(_)), "{refused}");
        assert_eq!(disk.to_bytes(), image);
    }

    // Opened with larger pages, its data sits where their metas would, and its
    // lost start is all zeros, as an unfinished file's is.
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    db.write(|tx| {
        let mut table = tx.table::<u64, [u8]>(TABLE)?;
        (0..64u64).try_for_each(|key| table.insert(key, [7; 1500]).map(drop))
    })
    .unwrap();
    drop(db);
    let larger = Options {
        page_size: 65536,
        ..options
    };
    let mut image = mem.to_bytes();
    assert!(image.len() > 65536 && image.len() <= 5 * 65536);
    image[..65536].fill(0);
    let disk = Memory::from_bytes(image.clone());
    assert!(Db::open_with(disk.clone(), larger).is_err());
    assert_eq!(disk.to_bytes(), image);
}

/// A commit damaged after it was durable opens as the commit before it, which
/// is healthy, so `recovery` is all that tells them apart.
#[test]
fn a_discarded_commit_is_reported() {
    let options = Options {
        protection: Protection::None,
        ..Options::default()
    };
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let value = random_value();
    let write = |key: &str, value: &[u8]| {
        let tx = db.begin_write().unwrap();
        tx.table::<str, [u8]>(TABLE)
            .unwrap()
            .insert(key, value)
            .unwrap();
        tx.commit().unwrap();
    };
    write("kept", &value);
    write("marker", b"needle");
    let mut image = mem.to_bytes();
    assert!(
        Db::open_with(Memory::from_bytes(image.clone()), options.clone())
            .unwrap()
            .recovery()
            .is_none()
    );

    let at = image.windows(6).rposition(|w| w == b"needle").unwrap();
    image[at] ^= 1 << rand::random_range(0..8);
    let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
    let report = db.recovery().unwrap();
    assert_eq!(report.discarded_txn, Some(report.restored_txn + 1));
    db.check_integrity().unwrap();
    assert_eq!(contents(&db).get("marker"), None);
    assert_eq!(contents(&db).get("kept"), Some(&value));
}

/// An unreadable meta page costs nothing, as its slot has a second copy.
#[test]
fn an_unreadable_meta_page_is_survivable() {
    let options = none_or_ecc();
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    for _ in 0..2 {
        let tx = db.begin_write().unwrap();
        random_op(&tx, &mut model);
        tx.commit().unwrap();
    }
    drop(db);
    let page = u64::from(options.page_size) * rand::random_range(1..5);
    let db = Db::open_with(BadSector::new(mem, &[page]), options).unwrap();
    assert_eq!(db.recovery(), None);
    assert_eq!(contents(&db), model);
}

/// Read errors that pass cost nothing, wherever in the open they fall.
#[test]
fn passing_read_errors_lose_no_commit() {
    let options = none_or_ecc();
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    for _ in 0..2 {
        let tx = db.begin_write().unwrap();
        for _ in 0..30 {
            random_op(&tx, &mut model);
        }
        tx.commit().unwrap();
    }
    drop(db);
    for skip in 0..30 {
        let backend = Hiccup {
            disk: mem.clone(),
            skip: AtomicUsize::new(skip),
            failures: AtomicUsize::new(2),
        };
        let db = Db::open_with(backend, options.clone()).unwrap();
        assert_eq!(db.recovery(), None);
        assert_eq!(contents(&db), model);

        // Past the retries, a report must name a commit that was really lost.
        let backend = Hiccup {
            disk: mem.clone(),
            skip: AtomicUsize::new(skip),
            failures: AtomicUsize::new(READ_TRIES),
        };
        if let Some(report) = Db::open_with(backend, options.clone())
            .ok()
            .and_then(|db| db.recovery().cloned())
        {
            assert_ne!(report.discarded_txn, Some(report.restored_txn));
        }
    }
}

/// A read that fails, of a page of the newest commit or of both copies of its
/// meta slot, fails the open rather than cost the commit, which is all there
/// once the read passes. A page that only held the free list costs nothing.
#[test]
fn an_unreadable_newest_commit_fails_the_open_until_it_reads() {
    let options = none_or_ecc();
    let page_size = usize::try_from(options.page_size).unwrap();
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    let commit = |model: &mut Model| {
        let tx = db.begin_write().unwrap();
        random_op(&tx, model);
        let value = random_value();
        tx.table::<str, [u8]>(TABLE)
            .unwrap()
            .insert("newest", &value)
            .unwrap();
        model.insert("newest".to_owned(), value);
        tx.commit().unwrap();
    };
    commit(&mut model);
    let before = mem.to_bytes();
    commit(&mut model);

    let after = mem.to_bytes();
    let txn =
        |page: usize| u64::from_le_bytes(after[page * page_size + 8..][..8].try_into().unwrap());
    let unreadable: Vec<usize> = if rand::random() {
        if txn(1) > txn(2) {
            vec![1, 3]
        } else {
            vec![2, 4]
        }
    } else {
        let written: Vec<usize> = after
            .chunks(page_size)
            .enumerate()
            .skip(FIRST_DATA_PAGE)
            .filter(|&(page, chunk)| before.chunks(page_size).nth(page) != Some(chunk))
            .map(|(page, _)| page)
            .collect();
        vec![written[rand::random_range(0..written.len())]]
    };
    let offsets: Vec<u64> = unreadable
        .iter()
        .map(|&page| u64::try_from(page * page_size).unwrap())
        .collect();
    let killed = Memory::from_bytes(after);
    match Db::open_with(BadSector::new(killed.clone(), &offsets), options.clone()) {
        Err(Error::Io(_)) => {}
        Ok(db) => {
            assert_eq!(db.recovery(), None);
            assert_eq!(contents(&db), model);
        }
        Err(e) => panic!("{e}"),
    }
    let db = Db::open_with(killed, options).unwrap();
    assert_eq!(db.recovery(), None);
    assert_eq!(contents(&db), model);
    db.check_integrity().unwrap();
}

/// A commit lost after it was durable falls back on the one before, even
/// once a kill cut the next commit short: none writes over what either meta
/// slot still needs.
#[test]
fn a_lost_commit_and_a_kill_keep_the_one_before() {
    let options = Options {
        encryption: random_encryption(),
        ..none_or_ecc()
    };
    let page_size = usize::try_from(options.page_size).unwrap();
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    let commit = |db: &Db, model: &mut Model| {
        let tx = db.begin_write().unwrap();
        for _ in 0..60 {
            random_op(&tx, model);
        }
        tx.commit().unwrap();
    };
    commit(&db, &mut model);
    let older = model.clone();
    let durable = mem.to_bytes();
    commit(&db, &mut model);
    let lost = mem.to_bytes();
    commit(&db, &mut model);
    let killed = mem.to_bytes();
    drop(db);

    let mut image = killed;
    image[page_size..FIRST_DATA_PAGE * page_size]
        .copy_from_slice(&lost[page_size..FIRST_DATA_PAGE * page_size]);
    for page in FIRST_DATA_PAGE..lost.chunks(page_size).len() {
        let at = page * page_size..(page + 1) * page_size;
        if durable.get(at.clone()) != Some(&lost[at.clone()]) {
            rand::fill(&mut image[at]);
        }
    }
    let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
    let report = db.recovery().unwrap();
    assert_eq!(report.discarded_txn, Some(report.restored_txn + 1));
    assert_eq!(contents(&db), older);
    db.check_integrity().unwrap();
    let mut next = older;
    commit(&db, &mut next);
    assert_eq!(contents(&db), next);
}

/// A crash can land one copy of a meta slot and not the other. Opening puts
/// one commit on both copies of each slot, so the stale one can't be fallen
/// back on once commits have reused its pages.
#[test]
fn opening_settles_both_copies_of_each_meta_slot() {
    const PAGE: usize = 4096;
    let options = Options {
        protection: Protection::None,
        ..Options::default()
    };
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    for _ in 0..3 {
        let tx = db.begin_write().unwrap();
        for _ in 0..30 {
            random_op(&tx, &mut model);
        }
        tx.commit().unwrap();
    }
    drop(db);
    let before = mem.to_bytes();
    let txn = |image: &[u8], page: usize| {
        u64::from_le_bytes(image[page * PAGE + 8..][..8].try_into().unwrap())
    };
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let tx = db.begin_write().unwrap();
    random_op(&tx, &mut model);
    tx.commit().unwrap();
    let mut image = mem.to_bytes();
    drop(db);

    let written = if txn(&image, 1) > txn(&image, 2) {
        [1, 3]
    } else {
        [2, 4]
    };
    let missed = written[rand::random_range(0..2)];
    image[missed * PAGE..][..PAGE].copy_from_slice(&before[missed * PAGE..][..PAGE]);
    let disk = Memory::from_bytes(image);
    let db = Db::open_with(disk.clone(), options).unwrap();
    assert_eq!(contents(&db), model);
    // Before a clean close, which would rewrite the opened slot anyway.
    let image = disk.to_bytes();
    assert_eq!(txn(&image, 1), txn(&image, 3));
    assert_eq!(txn(&image, 2), txn(&image, 4));
}

/// With a mirror, an unreadable page costs nothing at all, not even the commit.
#[test]
fn a_mirror_serves_an_unreadable_page() {
    let options = Options {
        protection: Protection::Mirror,
        ..Options::default()
    };
    let page_size = usize::try_from(options.page_size).unwrap();
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    let tx = db.begin_write().unwrap();
    for _ in 0..30 {
        random_op(&tx, &mut model);
    }
    tx.commit().unwrap();
    drop(db);

    let image = mem.to_bytes();
    let written: Vec<usize> = image
        .chunks(page_size)
        .enumerate()
        .skip(FIRST_DATA_PAGE)
        .filter(|(_, page)| page.iter().any(|&b| b != 0))
        .map(|(page, _)| page)
        .collect();
    let page = written[rand::random_range(0..written.len())];
    let bad = BadSector::new(mem, &[u64::try_from(page * page_size).unwrap()]);
    let db = Db::open_with(bad, options).unwrap();
    assert_eq!(db.recovery(), None);
    assert_eq!(contents(&db), model);
    db.check_integrity().unwrap();
}

/// The catch in giving back the tail: a cut must leave what either meta slot
/// reaches, so losing the newest slot right after any commit opens the older.
#[test]
fn a_trimmed_file_opens_from_either_slot() {
    const BLOB: usize = 3 << 20;
    let protection = match rand::random_range(0..3) {
        0 => Protection::None,
        1 => Protection::Ecc,
        _ => Protection::Mirror,
    };
    let options = Options {
        protection,
        ..Options::default()
    };
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut value = vec![0; BLOB];
    rand::fill(&mut value[..]);
    let mut largest = 0;
    let mut states = vec![contents(&db)];
    for round in 0..24_u32 {
        let tx = db.begin_write().unwrap();
        let mut table = tx.table::<str, [u8]>(TABLE).unwrap();
        // Filling and draining the file moves its end both ways.
        if round & 7 < 4 {
            table.insert(format!("{round}").as_str(), &value).unwrap();
        } else {
            table.pop_last().unwrap();
        }
        tx.commit().unwrap();
        states.push(contents(&db));
        largest = largest.max(mem.size().unwrap());

        for slot in [[1, 3], [2, 4]] {
            let mut image = mem.to_bytes();
            for page in slot {
                let copies = if protection == Protection::Mirror {
                    vec![page, page | 256]
                } else {
                    vec![page]
                };
                for copy in copies {
                    image[copy * 4096..(copy + 1) * 4096].fill(0xA5);
                }
            }
            let db = Db::open_with(Memory::from_bytes(image), options.clone()).unwrap();
            assert!(states[states.len() - 2..].contains(&contents(&db)));
            db.check_integrity().unwrap();
        }
    }
    assert!(mem.size().unwrap() < largest, "the file never shrank");
}

/// A crash anywhere in a clean close keeps the commit and reports nothing.
#[test]
fn a_cut_short_close_loses_nothing() {
    for sync in 0..3 {
        let options = none_or_ecc();
        let mem = Memory::with_crash_simulation();
        let syncs = Arc::new(AtomicU64::new(u64::MAX));
        let db =
            Db::open_with(Countdown(mem.clone(), Arc::clone(&syncs)), options.clone()).unwrap();
        let mut model = Model::new();
        for _ in 0..2 {
            let tx = db.begin_write().unwrap();
            random_op(&tx, &mut model);
            tx.commit().unwrap();
        }
        syncs.store(sync, Ordering::Relaxed);
        drop(db);
        let db = Db::open_with(mem.crash(|_| rand::random()), options).unwrap();
        assert_eq!(contents(&db), model);
        db.check_integrity().unwrap();
    }
}

/// A clean close spends no fallback: the commit before the last stays openable.
#[test]
fn a_clean_close_keeps_the_older_commit() {
    let options = none_or_ecc();
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    let mut states = Vec::new();
    for _ in 0..2 {
        let tx = db.begin_write().unwrap();
        random_op(&tx, &mut model);
        tx.commit().unwrap();
        states.push(model.clone());
    }
    drop(db);
    let mut opened = Vec::new();
    for slot in [[1, 3], [2, 4]] {
        let mut image = mem.to_bytes();
        for page in slot {
            image[page * 4096..(page + 1) * 4096].fill(0xA5);
        }
        let db = Db::open_with(Memory::from_bytes(image), options.clone()).unwrap();
        opened.push(contents(&db));
    }
    assert!(opened.contains(&states[0]) && opened.contains(&states[1]));
}

/// The newest meta slot lost to bad sectors or zeros is reported. Its commit
/// can't come back later either, once a commit has reused its pages but
/// crashed before its own meta landed: that commit was durable, so nothing
/// would check it.
#[test]
fn a_lost_meta_slot_is_reported_and_stays_lost() {
    const PAGE: usize = 4096;
    let options = Options {
        protection: Protection::None,
        ..Options::default()
    };
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let commit = |db: &Db, model: &mut Model| {
        let tx = db.begin_write().unwrap();
        for _ in 0..30 {
            random_op(&tx, model);
        }
        tx.commit().unwrap();
    };
    let mut model = Model::new();
    commit(&db, &mut model);
    let older = model.clone();
    commit(&db, &mut model);
    drop(db);

    let disk = Memory::from_bytes(mem.to_bytes());
    let image = disk.to_bytes();
    let txn = |page: usize| u64::from_le_bytes(image[page * PAGE + 8..][..8].try_into().unwrap());
    let newest = if txn(1) > txn(2) { [1, 3] } else { [2, 4] };
    for page in newest {
        let offset = u64::try_from(page * PAGE).unwrap();
        let zeros = vec![0; PAGE];
        disk.write_batch(vec![PageWrite {
            offset,
            data: zeros,
        }])
        .unwrap();
    }
    let db = Db::open_with(disk.clone(), options.clone()).unwrap();
    let report = db.recovery().unwrap();
    assert_eq!(
        (report.restored_txn, report.discarded_txn),
        (txn(1).min(txn(2)), None)
    );
    assert_eq!(contents(&db), older);

    let metas = disk.to_bytes()[PAGE..FIRST_DATA_PAGE * PAGE].to_vec();
    commit(&db, &mut older.clone());
    let mut crashed = disk.to_bytes();
    crashed[PAGE..FIRST_DATA_PAGE * PAGE].copy_from_slice(&metas);
    drop(db);
    let db = Db::open_with(Memory::from_bytes(crashed), options).unwrap();
    assert_eq!(contents(&db), older);
    db.check_integrity().unwrap();
}

/// Storage that panics on writes while told to.
#[derive(Debug)]
struct Panicky(Memory, Arc<AtomicBool>);

impl IoBackend for Panicky {
    fn size(&self) -> io::Result<u64> {
        self.0.size()
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.0.read_at(offset, buf)
    }
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        assert!(!self.1.load(Ordering::Relaxed), "backend panic");
        self.0.write_batch(writes)
    }
    fn sync(&self) -> io::Result<()> {
        self.0.sync()
    }
    fn name(&self) -> &'static str {
        "panicky"
    }
}

/// A panic in commit poisons the database, as an error does: the allocator
/// no longer matches the disk, so a later commit would corrupt it.
#[test]
fn a_panic_in_commit_poisons_the_database() {
    let options = none_or_ecc();
    let mem = Memory::new();
    let panics = Arc::new(AtomicBool::new(false));
    let db = Db::open_with(Panicky(mem.clone(), Arc::clone(&panics)), options.clone()).unwrap();
    let mut model = Model::new();
    for _ in 0..2 {
        let tx = db.begin_write().unwrap();
        for _ in 0..30 {
            random_op(&tx, &mut model);
        }
        tx.commit().unwrap();
    }
    let tx = db.begin_write().unwrap();
    tx.table::<str, [u8]>(TABLE)
        .unwrap()
        .insert("lost", b"value")
        .unwrap();
    panics.store(true, Ordering::Relaxed);
    assert!(catch_unwind(AssertUnwindSafe(|| tx.commit())).is_err());
    panics.store(false, Ordering::Relaxed);
    assert!(matches!(db.begin_write(), Err(Error::Poisoned)));

    drop(db);
    let db = Db::open_with(mem, options).unwrap();
    assert_eq!(contents(&db), model);
    db.check_integrity().unwrap();
}

/// A reopen after a failed sync, with no reboot in between, reads the lost
/// commit back from the kernel's cache. Commits built on it must still
/// survive the power loss that drops that cache.
#[test]
fn a_failed_sync_is_not_trusted_on_reopen() {
    for protection in [Protection::None, Protection::Ecc, Protection::Mirror] {
        let options = Options {
            protection,
            encryption: random_encryption(),
            ..Options::default()
        };
        let disk = LostOnFailedSync::default();
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        let mut scratch = Model::new();
        for _ in 0..rand::random_range(1..5) {
            let tx = db.begin_write().unwrap();
            for _ in 0..rand::random_range(1..30) {
                random_op(&tx, &mut scratch);
            }
            tx.commit().unwrap();
        }
        disk.fail_next_sync.store(true, Ordering::Relaxed);
        let tx = db.begin_write().unwrap();
        for _ in 0..30 {
            random_op(&tx, &mut scratch);
        }
        tx.commit().unwrap_err();
        drop(db);

        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        let mut acked = contents(&db);
        for _ in 0..3 {
            let tx = db.begin_write().unwrap();
            random_op(&tx, &mut acked);
            tx.commit().unwrap();
        }
        drop(db);

        let rebooted = Memory::from_bytes(disk.durable.to_bytes());
        let db = Db::open_with(rebooted, options).unwrap();
        assert_eq!(contents(&db), acked, "{protection:?}");
        db.check_integrity().unwrap();
    }
}

/// Commits that compact a file move live pages, so a power cut amid them must
/// still recover a committed state, which keeps working and compacting.
#[test]
fn compaction_survives_a_crash() {
    for _ in 0..12 {
        let options = Options {
            protection: match rand::random_range(0..3) {
                0 => Protection::None,
                1 => Protection::Ecc,
                _ => Protection::Mirror,
            },
            encryption: random_encryption(),
            ..Options::default()
        };
        let mem = Memory::with_crash_simulation();
        let interrupted = Arc::new(AtomicBool::new(false));
        let backend = Interruptible(mem.clone(), Arc::clone(&interrupted));
        let db = Db::open_with(backend, options.clone()).unwrap();
        let mut model = Model::new();
        let tx = db.begin_write().unwrap();
        for _ in 0..2000 {
            let (key, value) = (random_key(), random_value());
            tx.table::<str, [u8]>(TABLE)
                .unwrap()
                .insert(&key, &value)
                .unwrap();
            model.insert(key, value);
        }
        tx.commit().unwrap();
        let tx = db.begin_write().unwrap();
        let mut table = tx.table::<str, [u8]>(TABLE).unwrap();
        model.retain(|key, _| {
            let keep = rand::random_bool(0.1);
            if !keep {
                table.remove(key).unwrap();
            }
            keep
        });
        tx.commit().unwrap();

        // Enough is unused that the commits below compact.
        let usage = db.stats().unwrap();
        assert!(usage.free_bytes >= usage.file_bytes >> 3 && usage.free_bytes > 1 << 20);
        let mut states = vec![model];
        for _ in 0..rand::random_range(1..20) {
            let tx = db.begin_write().unwrap();
            let mut next = states.last().unwrap().clone();
            random_op(&tx, &mut next);
            tx.commit().unwrap();
            states.push(next);
        }
        let tx = db.begin_write().unwrap();
        let mut next = states.last().unwrap().clone();
        random_op(&tx, &mut next);
        interrupted.store(true, Ordering::Relaxed);
        drop(tx.commit());
        let durable = states.len() - 1;
        states.push(next);

        let crashed = mem.crash(|_| rand::random());
        drop(db);
        let db = Db::open_with(crashed, options).unwrap();
        let recovered = contents(&db);
        assert!(states[durable..].contains(&recovered));
        db.check_integrity().unwrap();
        db.compact().unwrap();
        assert_eq!(contents(&db), recovered);
        db.check_integrity().unwrap();
    }
}
