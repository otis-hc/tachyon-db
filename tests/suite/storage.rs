//! How much file a database takes: ascending loads, copies, compaction, and
//! space accounting.

use std::{
    collections::BTreeMap,
    io::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use tachyon_db::{
    Db, Durability, Error, Options, TableDef, WriteTxn,
    io::{IoBackend, Memory, PageWrite},
};

use crate::common::{bytes, none_or_ecc, plain_and_each_provider, random_encryption, temp_path};

/// Memory that counts the bytes written to it.
#[derive(Clone, Debug, Default)]
struct Disk {
    memory: Memory,
    written: Arc<AtomicUsize>,
}

impl IoBackend for Disk {
    fn size(&self) -> io::Result<u64> {
        self.memory.size()
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.memory.read_at(offset, buf)
    }

    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        let bytes = writes.iter().map(|w| w.data.len()).sum();
        self.written.fetch_add(bytes, Ordering::Relaxed);
        self.memory.write_batch(writes)
    }

    fn sync(&self) -> io::Result<()> {
        self.memory.sync()
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        self.memory.truncate(len)
    }

    fn name(&self) -> &'static str {
        "counting"
    }
}

const ROWS: TableDef<u64, [u8]> = TableDef::new("rows");
const BLOBS: TableDef<u64, [u8]> = TableDef::new("blobs");
const VALUE: usize = 100;

type Rows = BTreeMap<u64, Vec<u8>>;

fn value() -> Vec<u8> {
    bytes(VALUE)
}

fn rows(db: &Db) -> Rows {
    db.read(|rx| rx.open(ROWS)?.iter().collect()).unwrap()
}

fn blobs(db: &Db) -> Rows {
    db.read(|rx| rx.open(BLOBS)?.iter().collect()).unwrap()
}

/// Ascending keys fill pages: entries this size cost well under the 113
/// bytes of a fixed-width leaf, including all tree overhead.
#[test]
fn ascending_inserts_pack_pages() {
    let rows = 20_000;
    let db = Db::in_memory(Options::default()).unwrap();
    db.write(|tx| tx.open(ROWS)?.extend((0..rows).map(|key| (key, value()))))
        .unwrap();
    let stats = db.stats().unwrap();
    let live = stats.file_bytes - stats.free_bytes;
    assert!(live <= rows * (VALUE as u64 + 12), "{live} bytes");
}

/// A copy keeps everything, blobs included, drops free space, and repacks
/// random-order inserts. Into smaller pages, it re-stores values by the
/// target's limits, and reports keys it cannot hold.
#[test]
fn copy_to_compacts_and_crosses_page_sizes() {
    const LONG: TableDef<[u8], ()> = TableDef::new("long");
    let db = Db::in_memory(Options {
        page_size: 65536,
        ..Options::default()
    })
    .unwrap();
    let mut keys: Vec<u64> = (0..20_000).map(|_| rand::random()).collect();
    keys.sort_unstable();
    keys.dedup();
    for chunk in keys.chunks(2000) {
        db.write(|tx| {
            tx.open(ROWS)?
                .extend(chunk.iter().map(|&key| (key, value())))
        })
        .unwrap();
    }
    // Inline at 64 KiB pages, a blob at 4 KiB.
    db.write(|tx| {
        tx.open(ROWS)?
            .insert(0, bytes(rand::random_range(5_000..30_000)))
    })
    .unwrap();
    let blob = vec![rand::random::<u8>(); rand::random_range(10_000..700_000)];
    let tx = db.begin_write().unwrap();
    let mut table = tx.open(BLOBS).unwrap();
    let mut writer = table.writer(1).unwrap();
    writer.write_all(&blob).unwrap();
    writer.finish().unwrap();
    tx.commit().unwrap();

    let copy = Db::in_memory(Options::default()).unwrap();
    db.copy_to(&copy).unwrap();
    copy.check_integrity().unwrap();
    assert!(db.copy_to(&copy).is_err());
    assert_eq!(rows(&copy), rows(&db));
    assert_eq!(blobs(&copy), BTreeMap::from([(1, blob)]));
    assert!(copy.stats().unwrap().file_bytes < db.stats().unwrap().file_bytes);

    db.write(|tx| tx.open(LONG)?.insert([7u8; 8000], ()))
        .unwrap();
    let narrow = Db::in_memory(Options::default()).unwrap();
    assert!(matches!(
        db.copy_to(&narrow),
        Err(Error::KeyTooLarge { .. })
    ));
}

/// Files that were never a database are refused, however short, and left as
/// they were: even with leading zeros, which a crash during creation can't
/// leave on a file this long, and with or without a key.
#[test]
fn open_leaves_foreign_files_alone() {
    let short = vec![rand::random_range(1..=255); rand::random_range(1..20)];
    let mut zeros = vec![0; 64];
    zeros.extend(bytes(rand::random_range(1000..100_000)));
    for (image, encryption) in plain_and_each_provider()
        .take(2)
        .map(|e| (zeros.clone(), e))
        .chain([(short, None)])
    {
        let mem = Memory::from_bytes(image.clone());
        let options = Options {
            encryption,
            ..Options::default()
        };
        assert!(Db::open_with(mem.clone(), options).is_err());
        assert_eq!(mem.to_bytes(), image);
    }
    // A block device, which this stands for, reports no size, so what it
    // holds would pass for a new file.
    #[cfg(unix)]
    {
        let device = tachyon_db::io::Posix::open("/dev/null".as_ref()).unwrap_err();
        assert_eq!(device.kind(), io::ErrorKind::InvalidInput);
    }
}

/// The check reads the disk, not the cache that would hide damage to it.
#[test]
fn check_integrity_sees_past_the_cache() {
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), Options::default()).unwrap();
    db.write(|tx| tx.open(ROWS)?.insert(1, value())).unwrap();
    db.check_integrity().unwrap();
    let garbage = |offset| PageWrite {
        offset,
        data: vec![rand::random_range(1..=255); 4096],
    };
    let offsets = (3 * 4096..mem.size().unwrap()).step_by(4096);
    mem.write_batch(offsets.map(garbage).collect()).unwrap();
    assert!(db.check_integrity().is_err());
}

/// A real file gives its tail back once deleted blobs are out of both meta
/// slots, and stays sound.
#[test]
fn a_file_shrinks_after_a_delete() {
    let path = temp_path("trim");
    let db = Db::open(&path, Options::default()).unwrap();
    let small = |n: u64| {
        db.write(|tx| tx.open(ROWS)?.insert(0, n.to_le_bytes()).map(drop))
            .unwrap();
    };
    small(0);
    small(1);
    db.write(|tx| tx.open(BLOBS)?.insert(1, bytes(8 << 20)).map(drop))
        .unwrap();
    small(2);
    let full = std::fs::metadata(&path).unwrap().len();
    db.write(|tx| tx.open(BLOBS)?.remove(1).map(drop)).unwrap();
    (3..8).for_each(small);
    assert!(std::fs::metadata(&path).unwrap().len() < full >> 1);
    db.check_integrity().unwrap();
    drop(db);
    let db = Db::open(&path, Options::default()).unwrap();
    db.check_integrity().unwrap();
    drop(db);
    std::fs::remove_file(&path).unwrap();
}

/// Plain or encrypted, either durability, with or without parity.
fn random_options() -> Options {
    Options {
        protection: none_or_ecc(),
        encryption: random_encryption(),
        durability: if rand::random() {
            Durability::Immediate
        } else {
            Durability::Eventual
        },
        ..Options::default()
    }
}

/// Fills rows and blobs, the blobs going last so they hold the end of the file.
fn fill(db: &Db) -> Rows {
    let mut model = Rows::new();
    for chunk in 0..20u64 {
        db.write(|tx| {
            let mut rows = tx.open(ROWS)?;
            for key in chunk * 2000..(chunk + 1) * 2000 {
                let value = value();
                rows.insert(key, &value)?;
                model.insert(key, value);
            }
            Ok(())
        })
        .unwrap();
    }
    db.write(|tx| {
        let mut blobs = tx.open(BLOBS)?;
        (0..60).try_for_each(|key| {
            blobs
                .insert(key, bytes(rand::random_range(5_000..200_000)))
                .map(drop)
        })
    })
    .unwrap();
    model
}

/// Within a quarter of the live pages, plus the slack a trim leaves.
fn assert_tight(db: &Db) {
    let stats = db.stats().unwrap();
    let live = stats.file_bytes - stats.free_bytes;
    assert!(
        stats.file_bytes <= live + (live >> 2) + (2 << 20),
        "{} bytes for {live} live",
        stats.file_bytes
    );
}

/// Deleting most of a file and then writing on, as a delete-heavy workload
/// does, brings the file back near its live size.
#[test]
fn a_delete_heavy_file_shrinks_as_it_commits() {
    let options = Options {
        durability: Durability::Immediate,
        ..random_options()
    };
    let db = Db::in_memory(options).unwrap();
    let mut model = fill(&db);
    let mut keys: Vec<u64> = model.keys().copied().collect();
    rand::seq::SliceRandom::shuffle(&mut keys[..], &mut rand::rng());
    let (gone, kept) = keys.split_at(keys.len() - keys.len().div_ceil(10));
    for chunk in gone.chunks(2000) {
        db.write(|tx| {
            let mut rows = tx.open(ROWS)?;
            for key in chunk {
                rows.remove(key)?;
                model.remove(key);
            }
            Ok(())
        })
        .unwrap();
    }
    db.write(|tx| {
        tx.open(BLOBS)?
            .retain(|key, _| key.is_multiple_of(10))
            .map(drop)
    })
    .unwrap();
    for _ in 0..100 {
        let key = kept[rand::random_range(0..kept.len())];
        let value = value();
        db.write(|tx| tx.open(ROWS)?.insert(key, &value).map(drop))
            .unwrap();
        model.insert(key, value);
    }
    assert_tight(&db);
    assert_eq!(rows(&db), model);
    db.check_integrity().unwrap();
}

/// `compact` shrinks a file with no commits to follow, whatever its
/// durability, and leaves a reader's snapshot as it was, pages and all, until
/// the reader is done.
#[test]
fn compact_shrinks_what_no_commit_will() {
    let mem = Memory::new();
    let options = random_options();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let model = fill(&db);
    let snapshot = db.begin_read();
    let all_blobs = blobs(&db);
    db.write(|tx| {
        tx.open(BLOBS)?.retain(|key, _| key.is_multiple_of(10))?;
        tx.open(ROWS)?.remove_range(1000..).map(drop)
    })
    .unwrap();
    db.compact().unwrap();
    let held = |table| -> Rows {
        snapshot
            .open(table)
            .unwrap()
            .iter()
            .map(Result::unwrap)
            .collect()
    };
    assert_eq!(held(BLOBS), all_blobs);
    assert_eq!(held(ROWS), model);
    drop(snapshot);

    db.compact().unwrap();
    assert_tight(&db);
    let kept: Rows = model.into_iter().filter(|&(key, _)| key < 1000).collect();
    let kept_blobs: Rows = all_blobs
        .into_iter()
        .filter(|(key, _)| key.is_multiple_of(10))
        .collect();
    assert_eq!(rows(&db), kept);
    db.check_integrity().unwrap();
    drop(db);
    let db = Db::open_with(mem, options).unwrap();
    assert_eq!(db.recovery(), None);
    assert_eq!(rows(&db), kept);
    assert_eq!(blobs(&db), kept_blobs);
}

/// A blob replaced or deleted by the transaction that wrote it gives its pages
/// back at once, also when that then rolls back.
#[test]
fn a_transaction_reuses_the_blobs_it_replaces() {
    let options = random_options();
    let len = rand::random_range(20_000..200_000);
    let db = Db::in_memory(options).unwrap();
    let kept = bytes(len);
    db.write(|tx| tx.open(BLOBS)?.insert(0, &kept)).unwrap();
    let rewrite = |tx: &WriteTxn| {
        let mut blobs = tx.open(BLOBS)?;
        for _ in 0..50 {
            blobs.insert(1, bytes(len))?;
            blobs.insert(2, bytes(len))?;
            blobs.remove(2)?;
        }
        blobs.insert(1, &kept)
    };
    let tx = db.begin_write().unwrap();
    rewrite(&tx).unwrap();
    drop(tx);
    db.check_integrity().unwrap();
    db.write(rewrite).unwrap();
    db.check_integrity().unwrap();
    assert_eq!(blobs(&db), Rows::from([(0, kept.clone()), (1, kept)]));
    // The two kept, and room for the two being replaced.
    let file = db.stats().unwrap().file_bytes;
    assert!(
        file < 12 * len as u64 + (1 << 20),
        "{file} bytes, {len} each"
    );
}

/// Commits don't keep copying a blob that fits the free pages below it only in
/// more pieces than a reference holds.
#[test]
fn compaction_leaves_a_blob_that_cannot_move() {
    let disk = Disk::default();
    let db = Db::open_with(disk.clone(), Options::default()).unwrap();
    let large = bytes(4 << 20);
    db.write(|tx| {
        tx.open(BLOBS)?
            .extend((0..1000).map(|key| (key, bytes(9000))))
    })
    .unwrap();
    db.write(|tx| tx.open(BLOBS)?.insert(1000, &large)).unwrap();
    db.write(|tx| {
        tx.open(BLOBS)?
            .retain(|key, _| !key.is_multiple_of(2) || *key == 1000)
    })
    .unwrap();
    let commit = || {
        let (key, value) = (rand::random_range(0..10), value());
        db.write(|tx| tx.open(ROWS)?.insert(key, &value)).unwrap();
    };
    // What can move does so first.
    (0..100).for_each(|_| commit());
    let before = disk.written.load(Ordering::Relaxed);
    (0..20).for_each(|_| commit());
    let written = disk.written.load(Ordering::Relaxed) - before;
    assert!(written < large.len(), "{written} bytes for 20 rows");
    assert_eq!(blobs(&db)[&1000], large);
    db.check_integrity().unwrap();
}

#[test]
fn memory_rejects_unaddressable_writes_without_extending() {
    let memory = Memory::new();
    let write = |data| {
        memory.write_batch(vec![PageWrite {
            offset: u64::MAX - 1,
            data,
        }])
    };
    assert!(write(vec![1]).is_err());
    write(Vec::new()).unwrap();
    assert_eq!(memory.size().unwrap(), 0);
}

#[test]
fn crash_cannot_replay_truncated_bytes() {
    let memory = Memory::with_crash_simulation();
    let data = bytes(2048);
    let write = |offset, data| {
        memory
            .write_batch(vec![PageWrite { offset, data }])
            .unwrap();
    };
    write(0, data.clone());
    write(4096, bytes(512));
    let cut = rand::random_range(1..data.len());
    memory.truncate(cut as u64).unwrap();
    assert!(
        memory.crash(|_| true).to_bytes() == data[..cut],
        "cut at {cut}"
    );
}
