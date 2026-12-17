//! The `cluster` engine through the public API: the model test with crashes,
//! concurrent writers, vacuum, and conversion to and from a single file.

use std::{
    collections::BTreeMap,
    io, mem,
    sync::{Arc, Mutex, PoisonError},
    thread,
};

use tachyon_db::{
    BackupMode, Db, Durability, Error, Index, IndexedDef, Options, TableDef, WriteTxn,
    io::{Dir, IoBackend, Memory, MemoryDir},
};

use crate::{
    common::{Model, TABLE, bytes, commit_random, contents, random_protection, random_txn},
    faulty::Faulty,
    model::check_queries,
};

const META: &str = "meta.tachyon";

/// A directory whose `meta.tachyon` misbehaves on demand.
#[derive(Debug)]
struct FaultyMeta {
    dir: MemoryDir,
    meta: Faulty,
}

impl FaultyMeta {
    fn new(dir: MemoryDir) -> Self {
        dir.open(META).unwrap();
        let meta = Faulty::new(dir.file(META).unwrap());
        Self { dir, meta }
    }
}

impl Dir for FaultyMeta {
    fn open(&self, name: &str) -> io::Result<Box<dyn IoBackend>> {
        if name == META {
            return Ok(Box::new(self.meta.clone()));
        }
        self.dir.open(name)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.dir.remove(name)
    }

    fn list(&self) -> io::Result<Vec<String>> {
        self.dir.list()
    }

    fn sync(&self) -> io::Result<()> {
        self.dir.sync()
    }
}

/// A directory that keeps, before each write to `meta.tachyon`, what a power
/// loss at that moment would leave.
#[derive(Debug)]
struct MetaWriteCrashes {
    dir: MemoryDir,
    taken: Arc<Mutex<Vec<MemoryDir>>>,
}

#[derive(Debug)]
struct CrashingMeta {
    file: Box<dyn IoBackend>,
    dir: MemoryDir,
    taken: Arc<Mutex<Vec<MemoryDir>>>,
}

impl Dir for MetaWriteCrashes {
    fn open(&self, name: &str) -> io::Result<Box<dyn IoBackend>> {
        let file = self.dir.open(name)?;
        if name != META {
            return Ok(file);
        }
        Ok(Box::new(CrashingMeta {
            file,
            dir: self.dir.clone(),
            taken: Arc::clone(&self.taken),
        }))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.dir.remove(name)
    }

    fn list(&self) -> io::Result<Vec<String>> {
        self.dir.list()
    }

    fn sync(&self) -> io::Result<()> {
        self.dir.sync()
    }
}

impl IoBackend for CrashingMeta {
    fn size(&self) -> io::Result<u64> {
        self.file.size()
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.file.read_at(offset, buf)
    }

    fn write_batch(&self, writes: Vec<tachyon_db::io::PageWrite>) -> io::Result<()> {
        let crashed = self.dir.crash(|_, _| false);
        self.taken
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(crashed);
        self.file.write_batch(writes)
    }

    fn sync(&self) -> io::Result<()> {
        self.file.sync()
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        self.file.truncate(len)
    }

    fn name(&self) -> &'static str {
        "crashing meta"
    }
}

fn rows(db: &Db) -> BTreeMap<u64, Vec<u8>> {
    db.read(|rx| rx.table::<u64, [u8]>(TABLE)?.iter().collect())
        .unwrap()
}

/// A cluster in `dir` with a few rounds of commits, and what it holds.
fn filled(dir: &MemoryDir, options: &Options) -> Model {
    let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    for _ in 0..8 {
        commit_random(&db, &mut model, 40);
    }
    model
}

fn options() -> Options {
    Options {
        durability: if rand::random_bool(0.5) {
            Durability::Immediate
        } else {
            Durability::Eventual
        },
        // Small enough that eviction and checkpoints run constantly.
        cache_bytes: 64 << 10,
        ..crate::common::options(random_protection())
    }
}

/// Random transactions, committed or not, against a `BTreeMap`, with old
/// snapshots checked, vacuums, and a crash after each round.
#[test]
fn matches_btreemap_across_crashes() {
    let options = options();
    let mut dir = MemoryDir::with_crash_simulation();
    let mut model = Model::new();
    for _ in 0..4 {
        let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
        assert_eq!(contents(&db), model);
        let mut snapshot = None;
        for _ in 0..40 {
            let mut next = model.clone();
            let tx = random_txn(&db, &mut next, rand::random_range(1..30));
            if rand::random_bool(0.8) {
                tx.commit().unwrap();
                model = next;
            }
            check_queries(&db.begin_read(), &model);
            if let Some((rx, frozen)) = &snapshot {
                check_queries(rx, frozen);
            }
            if rand::random_bool(0.1) {
                snapshot = Some((db.begin_read(), model.clone()));
            }
            if rand::random_bool(0.05) {
                db.compact().unwrap();
            }
        }
        db.sync().unwrap();
        let crashed = dir.crash(|_, _| rand::random_bool(0.5));
        drop((snapshot, db));
        dir = crashed;
    }
}

/// Writers incrementing shared counters conflict and retry instead of losing
/// updates.
#[test]
fn concurrent_writers_never_lose_updates() {
    let db = Db::open_dir(MemoryDir::new(), options()).unwrap();
    let (threads, increments, keys) = (4, 50, 3_u8);
    thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                for _ in 0..increments {
                    let key = rand::random_range(0..keys);
                    db.write(|tx| {
                        let mut counters = tx.table::<u8, u64>("counters")?;
                        let n = counters.get(key)?.unwrap_or(0);
                        counters.insert(key, n + 1).map(drop)
                    })
                    .unwrap();
                }
            });
        }
    });
    let rx = db.begin_read();
    let counters = rx.table::<u8, u64>("counters").unwrap();
    let total: u64 = counters.iter().map(|kv| kv.unwrap().1).sum();
    assert_eq!(total, threads * increments);
    assert!(counters.len().unwrap() <= u64::from(keys));
}

/// A transaction that can't see a committed change to a table fails to make
/// one that would skip it: an index build or a conversion missing a row, a
/// write missing an index (even once a later drop of it aborted), and a rename
/// or delete leaving an index behind.
#[test]
fn schema_changes_conflict_with_unseen_changes() {
    const BY_VALUE: Index<u64, u64> = Index::new("by_value", |v| *v);
    const ROWS: IndexedDef<u64, u64> = IndexedDef::new(TableDef::new("rows"), &[&BY_VALUE]);
    const BARE: IndexedDef<u64, u64> = IndexedDef::new(ROWS.table(), &[]);
    let insert = |tx: &WriteTxn| {
        tx.open(ROWS.table())?
            .insert(rand::random::<u64>(), rand::random::<u64>())
            .map(drop)
    };
    let build = |tx: &WriteTxn| tx.indexed(ROWS).map(drop);
    for case in 0..5 {
        let db = Db::open_dir(MemoryDir::new(), options()).unwrap();
        db.write(insert).unwrap();
        let stale = db.begin_write().unwrap();
        db.write(if case < 2 { insert } else { build }).unwrap();
        let raced = match case {
            0 => build(&stale),
            1 => stale
                .convert(ROWS.table(), ROWS.table(), |k, v| Ok(Some((k, v))))
                .map(drop),
            2 => {
                let dropping = db.begin_write().unwrap();
                drop(dropping.indexed(BARE).unwrap());
                dropping.abort();
                insert(&stale)
            }
            3 => stale.rename_table(ROWS.table().name(), "renamed").map(drop),
            _ => stale.delete_table(ROWS.table().name()).map(drop),
        };
        assert!(
            matches!(raced, Err(Error::WriteConflict)),
            "case {case}: {raced:?}"
        );
        drop(stale);
        db.write(build).unwrap();
        let rows = db.begin_read();
        let rows = rows.indexed(ROWS).unwrap();
        rows.check().unwrap();
        assert_eq!(rows.len().unwrap(), if case < 2 { 2 } else { 1 });
    }
}

/// Transfers between accounts never change the total any snapshot sees, and a
/// snapshot reads the same balances twice while writers commit.
#[test]
fn snapshots_see_whole_transfers() {
    let db = Db::open_dir(MemoryDir::new(), options()).unwrap();
    let (accounts, balance) = (8_u8, 1_000_u64);
    db.write(|tx| {
        let mut table = tx.table::<u8, u64>("accounts")?;
        (0..accounts).try_for_each(|a| table.insert(a, balance).map(drop))
    })
    .unwrap();
    let total = u64::from(accounts) * balance;
    let balances = |rx: &tachyon_db::ReadTxn| -> Vec<u64> {
        let table = rx.table::<u8, u64>("accounts").unwrap();
        table.iter().map(|kv| kv.unwrap().1).collect()
    };
    thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                for _ in 0..100 {
                    let (from, to) = (
                        rand::random_range(0..accounts),
                        rand::random_range(0..accounts),
                    );
                    db.write(|tx| {
                        let mut table = tx.table::<u8, u64>("accounts")?;
                        let amount = rand::random_range(0..=table.get(from)?.unwrap_or(0));
                        let left = table.get(from)?.unwrap_or(0) - amount;
                        table.insert(from, left)?;
                        let got = table.get(to)?.unwrap_or(0) + amount;
                        table.insert(to, got).map(drop)
                    })
                    .unwrap();
                }
            });
        }
        for _ in 0..2 {
            s.spawn(|| {
                for _ in 0..100 {
                    let rx = db.begin_read();
                    let first = balances(&rx);
                    assert_eq!(first.iter().sum::<u64>(), total);
                    thread::yield_now();
                    assert_eq!(balances(&rx), first);
                }
            });
        }
    });
    assert_eq!(balances(&db.begin_read()).iter().sum::<u64>(), total);
}

/// Deleting a table and vacuuming frees every page it held, blobs included.
#[test]
fn vacuum_frees_a_deleted_table() {
    let db = Db::open_dir(MemoryDir::new(), options()).unwrap();
    let used = || {
        let stats = db.stats().unwrap();
        stats.file_bytes - stats.free_bytes
    };
    let before = used();
    let mut model = Model::new();
    for _ in 0..4 {
        commit_random(&db, &mut model, 100);
    }
    assert!(used() > before);
    db.write(|tx| tx.delete_table(TABLE).map(drop)).unwrap();
    db.compact().unwrap();
    assert_eq!(used(), before);
}

/// A blob's pages, given back when vacuum prunes its version, are written
/// over only once the log is durable: else a crash loses the commit that
/// made the version dead, and brings it back over another blob's bytes.
#[test]
fn reused_blob_pages_never_outrun_the_log() {
    let dir = MemoryDir::with_crash_simulation();
    let options = Options {
        durability: Durability::Eventual,
        ..crate::common::options(random_protection())
    };
    let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
    let (old, new) = (bytes(3 << 12), bytes(3 << 12));
    db.write(|tx| tx.table::<u64, [u8]>(TABLE)?.insert(1, &old[..]))
        .unwrap();
    db.sync().unwrap();
    db.write(|tx| tx.table::<u64, [u8]>(TABLE)?.insert(1, &[7][..]))
        .unwrap();
    db.compact().unwrap();
    db.write(|tx| tx.table::<u64, [u8]>(TABLE)?.insert(2, &new[..]))
        .unwrap();
    let crashed = dir.crash(|_, _| false);
    drop(db);

    let db = Db::open_dir(crashed, options).unwrap();
    let value = db.read(|rx| rx.table::<u64, [u8]>(TABLE)?.get(1)).unwrap();
    assert!(value.is_some_and(|v| v == [7] || v == old));
}

/// A file converts to a cluster and back, by copy or by backup and restore.
#[test]
fn converts_between_engines() {
    let options = options();
    let file = Db::in_memory(options.clone()).unwrap();
    let mut model = Model::new();
    for _ in 0..8 {
        commit_random(&file, &mut model, 40);
    }

    let cluster = Db::open_dir(MemoryDir::new(), options.clone()).unwrap();
    file.copy_to(&cluster).unwrap();
    assert_eq!(contents(&cluster), model);

    let mut backup = Vec::new();
    cluster.backup(&mut backup, BackupMode::Plaintext).unwrap();
    let restored = Db::restore_with(backup.as_slice(), Memory::new(), Options::default()).unwrap();
    assert_eq!(contents(&restored), model);

    let back = Db::restore_dir(backup.as_slice(), MemoryDir::new(), options).unwrap();
    assert_eq!(contents(&back), model);
}

/// Checkpoints that fail to record their checks, then one that succeeds,
/// leave every page readable after reopening.
#[test]
fn checkpoints_failing_to_save_lose_nothing() {
    let (options, dir) = (options(), MemoryDir::new());
    let faulty = FaultyMeta::new(dir.clone());
    let meta = faulty.meta.clone();
    let db = Db::open_dir(faulty, options.clone()).unwrap();
    let mut model = BTreeMap::new();
    for full in [false, true, false] {
        meta.full(full);
        // Spread over enough leaves that commits start checkpoints.
        for _ in 0..16 {
            db.write(|tx| {
                let mut table = tx.table::<u64, [u8]>("bulk")?;
                for _ in 0..100 {
                    let (key, value) = (rand::random(), bytes(rand::random_range(0..300)));
                    table.insert(key, &value[..])?;
                    model.insert(key, value);
                }
                Ok(())
            })
            .unwrap();
        }
    }
    drop(db);
    let db = Db::open_dir(dir, options).unwrap();
    let rx = db.begin_read();
    let table = rx.table::<u64, [u8]>("bulk").unwrap();
    let stored: BTreeMap<u64, Vec<u8>> = table.iter().collect::<Result<_, _>>().unwrap();
    assert_eq!(stored, model);
}

/// An open that can't read `meta.tachyon` fails without touching the data,
/// and one without it, or with it emptied, refuses to start over.
#[test]
fn unreadable_meta_never_wipes_the_data() {
    let (options, dir) = (options(), MemoryDir::new());
    let model = filled(&dir, &options);
    for _ in 0..8 {
        let faulty = FaultyMeta::new(dir.clone());
        faulty.meta.fail_reads(rand::random_range(0..64), u64::MAX);
        drop(Db::open_dir(faulty, options.clone()));
        let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
        assert_eq!(contents(&db), model);
    }
    if rand::random_bool(0.5) {
        dir.remove(META).unwrap();
    } else {
        dir.file(META).unwrap().truncate(0).unwrap();
    }
    let opened = Db::open_dir(dir.clone(), options);
    assert!(matches!(opened, Err(Error::Corruption(_))), "{opened:?}");
    assert!(dir.list().unwrap().len() > 1);
}

/// A transaction's first change to a leaf after a checkpoint logs the whole
/// page. Another's commit makes that durable, and a crash before the first
/// one ends must leave it uncommitted.
#[test]
fn a_crash_aborts_a_change_logged_as_a_page_image() {
    let dir = MemoryDir::with_crash_simulation();
    let options = Options {
        durability: Durability::Immediate,
        ..crate::common::options(random_protection())
    };
    let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
    db.write(|tx| tx.table::<u64, u64>(TABLE)?.insert(1, 1))
        .unwrap();
    drop(db);
    // Reopened, so the next change to the leaf starts its epoch.
    let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
    let running = db.begin_write().unwrap();
    running
        .table::<u64, u64>(TABLE)
        .unwrap()
        .insert(1, 2)
        .unwrap();
    db.write(|tx| tx.table::<u64, u64>("other")?.insert(1, 1))
        .unwrap();
    let crashed = dir.crash(|_, _| false);
    drop((running, db));

    let db = Db::open_dir(crashed, options).unwrap();
    let value = db.read(|rx| rx.table::<u64, u64>(TABLE)?.get(1)).unwrap();
    assert_eq!(value, Some(1));
}

/// A killed process leaves log it wrote but never synced, which the next one
/// reads back. A power loss anywhere in that one's recovery, which writes
/// pages only that log can rebuild, must still open at a committed state.
#[test]
fn power_loss_during_recovery_loses_nothing() {
    let dir = MemoryDir::with_crash_simulation();
    let options = Options {
        durability: Durability::Eventual,
        ..crate::common::options(random_protection())
    };
    let value = || bytes(rand::random_range(0..200));
    let write = |db: &Db, rows: u64| {
        db.write(|tx| {
            let mut table = tx.table::<u64, [u8]>(TABLE)?;
            for _ in 0..rows {
                table.insert(rand::random_range(0..2000), &value()[..])?;
            }
            Ok(())
        })
        .unwrap();
    };
    let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
    write(&db, 2000);
    // Closed, so the pages are checkpointed and the log after holds changes
    // to pages that exist.
    drop(db);
    let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
    let synced = rows(&db);
    // Past what the log buffers, so some of it is written out unsynced.
    write(&db, 10_000);
    let all = rows(&db);
    // Killed: left as it is, while the next process opens the directory.
    let killed = db;

    let recovering = MetaWriteCrashes {
        dir,
        taken: Arc::default(),
    };
    let taken = Arc::clone(&recovering.taken);
    drop(Db::open_dir(recovering, options.clone()).unwrap());
    let taken = mem::take(&mut *taken.lock().unwrap());
    assert!(!taken.is_empty());
    for crashed in taken {
        let found = rows(&Db::open_dir(crashed, options.clone()).unwrap());
        assert!(found == synced || found == all);
    }
    drop(killed);
}
