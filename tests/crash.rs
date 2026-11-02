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

use common::{Model, TABLE, contents, random_op, random_value};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use tachyon_db::{
    Db, Durability, Encryption, EncryptionKey, Options, Protection, Provider,
    io::{IoBackend, Memory, PageWrite},
};

const ROUNDS: usize = 150;
/// Past the header and the two copies of each meta slot.
const FIRST_DATA_PAGE: usize = 5;
/// What the code can repair for certain, wherever in a page they land.
const BAD_BYTES_PER_PAGE: usize = 16;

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
    fn name(&self) -> &'static str {
        "interruptible"
    }
}

/// Fails reads that cover one offset until it's written, which is when a disk
/// remaps a bad sector.
#[derive(Debug)]
struct BadSector(Memory, AtomicU64);

impl BadSector {
    fn new(mem: Memory, offset: u64) -> Self {
        Self(mem, AtomicU64::new(offset))
    }

    fn covers(&self, offset: u64, len: usize) -> bool {
        let len = u64::try_from(len).unwrap();
        (offset..offset + len).contains(&self.1.load(Ordering::Relaxed))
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
        if writes.iter().any(|w| self.covers(w.offset, w.data.len())) {
            self.1.store(u64::MAX, Ordering::Relaxed);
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

/// A crash during creation leaves nothing or a header's first sector, and
/// either opens as a new database.
#[test]
fn interrupted_creation_starts_over() {
    let options = none_or_ecc();
    let mem = Memory::with_crash_simulation();
    drop(Db::open_with(mem.clone(), options.clone()).unwrap());
    let created = mem.to_bytes();

    for kept in [0, 512] {
        let image = created[..kept].to_vec();
        let db = Db::open_with(Memory::from_bytes(image), options.clone()).unwrap();
        assert_eq!(contents(&db), Model::new());
        db.check_integrity().unwrap();
    }
    // Lost data under a size the file system kept.
    let db = Db::open_with(Memory::from_bytes(vec![0; 512]), options).unwrap();
    assert_eq!(contents(&db), Model::new());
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
    drop(db);
    assert!(
        Db::open_with(mem.clone(), options.clone())
            .unwrap()
            .recovery()
            .is_none()
    );

    let mut image = mem.to_bytes();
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
    let db = Db::open_with(BadSector::new(mem, page), options).unwrap();
    assert_eq!(db.recovery(), None);
    assert_eq!(contents(&db), model);
}

/// An unreadable page of the newest commit costs that commit, not the database.
#[test]
fn an_unreadable_page_of_the_newest_commit_is_survivable() {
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
    let kept = contents(&db);
    let before = mem.to_bytes();
    commit(&mut model);
    drop(db);

    let after = mem.to_bytes();
    let written: Vec<usize> = after
        .chunks(page_size)
        .enumerate()
        .skip(FIRST_DATA_PAGE)
        .filter(|&(page, chunk)| before.chunks(page_size).nth(page) != Some(chunk))
        .map(|(page, _)| page)
        .collect();
    let page = written[rand::random_range(0..written.len())];
    let bad = BadSector::new(mem, u64::try_from(page * page_size).unwrap());
    let db = Db::open_with(bad, options).unwrap();

    let report = db.recovery().unwrap();
    assert_eq!(report.discarded_txn, Some(report.restored_txn + 1));
    assert_eq!(contents(&db), kept);
    let tx = db.begin_write().unwrap();
    let mut next = kept;
    random_op(&tx, &mut next);
    tx.commit().unwrap();
    assert_eq!(contents(&db), next);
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
    let bad = BadSector::new(mem, u64::try_from(page * page_size).unwrap());
    let db = Db::open_with(bad, options).unwrap();
    assert_eq!(db.recovery(), None);
    assert_eq!(contents(&db), model);
    db.check_integrity().unwrap();
}
