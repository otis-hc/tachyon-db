//! The `cluster` engine through the public API: the model test with crashes,
//! concurrent writers, vacuum, and conversion to and from a single file.

use std::{
    collections::BTreeMap,
    fs,
    io::{self, Write},
    mem,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use tachyon_db::{
    BackupMode, Db, Durability, Error, Index, IndexedDef, Options, ReadTxn, TableDef, WriteTxn,
    io::{Dir, IoBackend, Memory, MemoryDir, PageWrite},
};

use crate::{
    common::{
        Model, PAGE, TABLE, bytes, commit_random, contents, none_or_ecc, pages, random_protection,
        random_txn, random_value, temp_path,
    },
    faulty::Faulty,
    model::check_queries,
};

const META: &str = "meta.tachyon";

/// A directory one of whose files misbehaves on demand.
#[derive(Debug)]
struct FaultyDir {
    dir: MemoryDir,
    name: &'static str,
    file: Faulty,
}

impl FaultyDir {
    fn new(dir: MemoryDir, name: &'static str) -> Self {
        dir.open(name).unwrap();
        let file = Faulty::new(dir.file(name).unwrap());
        Self { dir, name, file }
    }
}

impl Dir for FaultyDir {
    fn open(&self, name: &str) -> io::Result<Box<dyn IoBackend>> {
        if name == self.name {
            return Ok(Box::new(self.file.clone()));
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

    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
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
    let balances = |rx: &ReadTxn| -> Vec<u64> {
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
                    if rand::random_bool(0.1) {
                        db.compact().unwrap();
                    }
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

/// A table made by a writer older than the vacuum that freed its root starts
/// empty, whatever the root's last table held.
#[test]
fn a_reused_root_inherits_no_count() {
    let db = Db::open_dir(MemoryDir::new(), options()).unwrap();
    commit_random(&db, &mut Model::new(), 100);
    db.write(|tx| tx.delete_table(TABLE).map(drop)).unwrap();
    let tx = db.begin_write().unwrap();
    db.compact().unwrap();
    let mut table = tx.table::<u64, [u8]>("new").unwrap();
    table.insert(1, [1]).unwrap();
    assert_eq!(table.len().unwrap(), 1);
}

/// A table created and deleted in one transaction, which vacuums race, leaves
/// no count behind for the next one at its root.
#[test]
fn tables_replaced_at_once_leave_no_count() {
    let options = Options {
        durability: Durability::Eventual,
        ..Options::default()
    };
    let db = Db::open_dir(MemoryDir::new(), options).unwrap();
    // More trees widen the steps of a vacuum for commits to fall between.
    db.write(|tx| (0..300).try_for_each(|i| tx.table::<u8, u8>(&format!("idle {i}")).map(drop)))
        .unwrap();
    let writing = AtomicUsize::new(2);
    thread::scope(|s| {
        s.spawn(|| {
            while writing.load(Ordering::Relaxed) > 0 {
                db.compact().unwrap();
            }
        });
        for name in ["a", "b"] {
            let (db, writing) = (&db, &writing);
            s.spawn(move || {
                let mut len = 1;
                for _ in 0..200 {
                    retry(|| {
                        db.write(|tx| {
                            tx.table::<u8, u8>(name)?.extend([(1, 1), (2, 2)])?;
                            tx.delete_table(name)?;
                            tx.table::<u8, u8>(name)?.insert(1, 1)?;
                            thread::sleep(Duration::from_micros(rand::random_range(0..2000)));
                            Ok(())
                        })
                    });
                    len = len.max(db.read(|rx| rx.table::<u8, u8>(name)?.len()).unwrap());
                    retry(|| db.write(|tx| tx.delete_table(name).map(drop)));
                }
                writing.fetch_sub(1, Ordering::Relaxed);
                assert_eq!(len, 1);
            });
        }
    });
}

/// Vacuums racing each other and the creation of tables free only what no
/// table refers to.
#[test]
fn vacuums_spare_live_tables() {
    let options = Options {
        durability: Durability::Eventual,
        ..options()
    };
    let db = Db::open_dir(MemoryDir::new(), options).unwrap();
    thread::scope(|s| {
        for t in 0..2 {
            let db = &db;
            s.spawn(move || {
                for i in 0..40 {
                    churn_table(db, &format!("{t}-{i}"));
                }
            });
            s.spawn(|| {
                for _ in 0..100 {
                    db.compact().unwrap();
                }
            });
        }
    });
}

/// Creates a table, checks it, and deletes it.
fn churn_table(db: &Db, name: &str) {
    let rows: BTreeMap<u64, Vec<u8>> = (0..200).map(|k| (k, bytes(100))).collect();
    retry(|| {
        db.write(|tx| {
            tx.table::<u64, [u8]>(name)?
                .extend(rows.iter().map(|(&k, v)| (k, v)))
                .map(drop)
        })
    });
    let rx = db.begin_read();
    let table = rx.table::<u64, [u8]>(name).unwrap();
    assert_eq!(table.len().unwrap(), 200);
    let found: BTreeMap<_, _> = table.iter().collect::<Result<_, _>>().unwrap();
    assert_eq!(found, rows);
    retry(|| db.write(|tx| tx.delete_table(name).map(drop)));
}

fn retry(mut f: impl FnMut() -> Result<(), Error>) {
    while let Err(e) = f() {
        assert!(matches!(e, Error::WriteConflict), "{e}");
    }
}

/// Readers held open, as a backup holds one, don't keep a row from being
/// rewritten nor the database from being vacuumed however often, and still
/// read what they did.
#[test]
fn long_readers_never_block_a_hot_row() {
    let db = Db::open_dir(MemoryDir::new(), options()).unwrap();
    let mut readers: Vec<(ReadTxn, BTreeMap<u64, Vec<u8>>)> = Vec::new();
    for i in 0..200 {
        let value = bytes(rand::random_range(0..700));
        let tx = db.begin_write().unwrap();
        tx.table::<u64, [u8]>(TABLE)
            .unwrap()
            .insert(rand::random_range(0..2), &value[..])
            .unwrap();
        tx.commit().unwrap();
        if i == 0 || i == 100 {
            readers.push((db.begin_read(), rows(&db)));
        }
        db.compact().unwrap();
    }
    for (rx, expected) in readers {
        let table = rx.table::<u64, [u8]>(TABLE).unwrap();
        let found: BTreeMap<_, _> = table.iter().collect::<Result<_, _>>().unwrap();
        assert_eq!(found, expected);
        assert_eq!(table.len().unwrap(), expected.len() as u64);
    }
}

/// Vacuum frees the leaves and branches that deletes emptied, under scans
/// that are half-way through them, and the tree goes on working.
#[test]
fn vacuum_unlinks_emptied_leaves() {
    // Long shared prefixes make long separators, and so a deep tree.
    let key = |k: u16| [&[7; 800][..], &k.to_be_bytes()].concat();
    let (options, dir) = (options(), MemoryDir::new());
    let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
    db.write(|tx| tx.table::<[u8], u16>(TABLE).map(drop))
        .unwrap();
    // Reopened, so every page is in the file.
    drop(db);
    let db = Db::open_dir(dir, options).unwrap();
    let used = || {
        db.compact().unwrap();
        let stats = db.stats().unwrap();
        stats.file_bytes - stats.free_bytes
    };
    let before = used();
    let mut model = BTreeMap::new();
    for round in 0..12 {
        let from = rand::random_range(0..1500);
        let gone = if round == 11 {
            0..2000
        } else {
            from..rand::random_range(from..=2000)
        };
        db.write(|tx| {
            let mut table = tx.table::<[u8], u16>(TABLE)?;
            for _ in 0..600 {
                let (k, v) = (rand::random_range(0..2000), rand::random());
                table.insert(&key(k)[..], v)?;
                model.insert(key(k), v);
            }
            let removed = table.remove_range(key(gone.start)..key(gone.end))?;
            let rows = model.len();
            model.retain(|k, _| !(key(gone.start)..key(gone.end)).contains(k));
            assert_eq!(removed, (rows - model.len()) as u64);
            Ok(())
        })
        .unwrap();
        let rx = db.begin_read();
        let table = rx.table::<[u8], u16>(TABLE).unwrap();
        let mut scan = table.iter();
        let half = rand::random_range(0..=model.len() >> 1);
        let mut front: Vec<_> = scan.by_ref().take(half).map(Result::unwrap).collect();
        let mut back: Vec<_> = scan.by_ref().rev().take(half).map(Result::unwrap).collect();
        db.compact().unwrap();
        if rand::random_bool(0.5) {
            front.extend(scan.map(Result::unwrap));
        } else {
            back.extend(scan.rev().map(Result::unwrap));
        }
        back.reverse();
        front.append(&mut back);
        assert!(front.into_iter().eq(model.clone()), "round {round}");
    }
    assert_eq!(used(), before);
}

/// Items pushed to a queue by some threads and popped by others, while it's
/// vacuumed, come out once each.
#[test]
fn vacuum_spares_a_queue_in_use() {
    let db = Db::open_dir(MemoryDir::new(), options()).unwrap();
    db.write(|tx| tx.table::<u32, [u8]>("queue").map(drop))
        .unwrap();
    let (threads, each) = (2_u32, 1500_u32);
    let (total, popped) = (3000, Mutex::new(Vec::new()));
    thread::scope(|s| {
        for t in 0..threads {
            let (db, popped) = (&db, &popped);
            s.spawn(move || {
                for batch in (0..each).step_by(50) {
                    let items = (batch..batch + 50).map(|i| (i * threads + t, [7; 200]));
                    retry(|| {
                        db.write(|tx| {
                            tx.table::<u32, [u8]>("queue")?
                                .extend(items.clone())
                                .map(drop)
                        })
                    });
                    if t == 0 {
                        db.compact().unwrap();
                    }
                }
            });
            s.spawn(move || {
                while popped.lock().unwrap().len() < total {
                    let mut items = Vec::new();
                    retry(|| {
                        db.write(|tx| {
                            items.clear();
                            let mut queue = tx.table::<u32, [u8]>("queue")?;
                            for _ in 0..40 {
                                items.extend(queue.pop_first()?.map(|(item, _)| item));
                            }
                            Ok(())
                        })
                    });
                    popped.lock().unwrap().append(&mut items);
                }
            });
        }
    });
    let mut popped = popped.into_inner().unwrap();
    popped.sort_unstable();
    assert!(popped.into_iter().eq(0..threads * each));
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

#[test]
fn restore_refuses_a_directory_filled_while_reading_the_backup() {
    struct Fill(MemoryDir);
    impl io::Read for Fill {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            let db = Db::open_dir(self.0.clone(), Options::default())?;
            db.write(|tx| tx.table::<u8, u8>("live")?.insert(1, 2))?;
            Ok(0)
        }
    }

    let dir = MemoryDir::new();
    let source = Db::in_memory(Options::default()).unwrap();
    let mut backup = Vec::new();
    source.backup(&mut backup, BackupMode::AsStored).unwrap();
    let read = io::Read::chain(Fill(dir.clone()), backup.as_slice());
    let result = Db::restore_dir(read, dir.clone(), Options::default());
    assert!(matches!(result, Err(Error::InvalidOptions(_))));
    let db = Db::open_dir(dir, Options::default()).unwrap();
    assert_eq!(
        db.read(|rx| rx.table::<u8, u8>("live")?.get(1)).unwrap(),
        Some(2)
    );
}

/// A restore that a crash cuts short never opens as a database without some of
/// the rows.
#[test]
fn an_interrupted_restore_never_opens() {
    let options = options();
    let mut model = Model::new();
    let file = Db::in_memory(options.clone()).unwrap();
    for _ in 0..8 {
        commit_random(&file, &mut model, 40);
    }
    let mut backup = Vec::new();
    file.backup(&mut backup, BackupMode::Plaintext).unwrap();

    let taken = Arc::default();
    let dir = MemoryDir::with_crash_simulation();
    let crashing = MetaWriteCrashes {
        dir: dir.clone(),
        taken: Arc::clone(&taken),
    };
    let db = Db::restore_dir(backup.as_slice(), crashing, options.clone()).unwrap();
    let mid_way = mem::take(&mut *taken.lock().unwrap());
    let done = dir.crash(|_, _| false);
    drop(db);
    assert_eq!(
        contents(&Db::open_dir(done, options.clone()).unwrap()),
        model
    );
    for crashed in mid_way {
        let begun = crashed.list().unwrap().iter().any(|name| name != META);
        match Db::open_dir(crashed, options.clone()) {
            Err(Error::Corruption(_)) => {}
            Ok(db) => assert!(!begun || contents(&db) == model),
            Err(e) => panic!("{e}"),
        }
    }
}

/// Without its log, a cluster that crashed fails to open, and one that was
/// closed, which needs none, still opens.
#[test]
fn a_lost_log_fails_the_open() {
    let options = Options {
        durability: Durability::Immediate,
        ..crate::common::options(random_protection())
    };
    let dir = MemoryDir::with_crash_simulation();
    let lose_log = |dir: &MemoryDir| {
        for name in dir.list().unwrap() {
            if name.starts_with("wal.") {
                dir.remove(&name).unwrap();
            }
        }
    };
    let mut model = Model::new();
    // The log starts at 0, then further on, then where it was lost after a close.
    for _ in 0..3 {
        let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
        for _ in 0..8 {
            commit_random(&db, &mut model, 40);
        }
        let crashed = dir.crash(|_, _| false);
        drop(db);
        assert_eq!(
            contents(&Db::open_dir(crashed.clone(), options.clone()).unwrap()),
            model
        );
        let crashed = {
            let db = Db::open_dir(crashed.clone(), options.clone()).unwrap();
            commit_random(&db, &mut model.clone(), 40);
            crashed.crash(|_, _| false)
        };
        lose_log(&crashed);
        let opened = Db::open_dir(crashed, options.clone());
        assert!(matches!(opened, Err(Error::Corruption(_))), "{opened:?}");
        lose_log(&dir);
        assert_eq!(
            contents(&Db::open_dir(dir.clone(), options.clone()).unwrap()),
            model
        );
        lose_log(&dir);
    }
}

/// Commits give back the pages of rows they delete, small and large, without
/// `Db::compact`, and go on with that after a reopen.
#[test]
fn commits_vacuum_what_they_delete() {
    let (dir, options) = (MemoryDir::new(), options());
    let used = |db: &Db| {
        let stats = db.stats().unwrap();
        stats.file_bytes - stats.free_bytes
    };
    let mut db = Db::open_dir(dir.clone(), options.clone()).unwrap();
    for (rows, len) in [(20_000, 100), (2000, 6000)] {
        db.write(|tx| {
            let mut queue = tx.table::<u64, [u8]>("queue")?;
            (0..rows).try_for_each(|i| queue.insert(i, &bytes(len)[..]).map(drop))
        })
        .unwrap();
        let full = used(&db);
        for popped in (0..rows).step_by(50) {
            db.write(|tx| {
                let mut queue = tx.table::<u64, [u8]>("queue")?;
                for i in popped..popped + 50 {
                    assert_eq!(queue.pop_first()?.map(|(k, _)| k), Some(i));
                }
                Ok(())
            })
            .unwrap();
            if popped == rows >> 1 {
                drop(db);
                db = Db::open_dir(dir.clone(), options.clone()).unwrap();
            }
        }
        let left = used(&db);
        assert!(left < full >> 1, "{left} of {full} bytes left");
    }
}

/// Converting nothing is an error, and a conversion that fails, to either
/// engine, leaves nothing in the way of the next, which can name a directory
/// with a slash at its end.
#[test]
fn failed_conversions_leave_nothing_behind() {
    let [file, dir, back] = ["file", "dir", "back"].map(temp_path);
    let missing = Db::convert(&file, &dir, Options::default());
    assert!(matches!(missing, Err(Error::Io(e)) if e.kind() == io::ErrorKind::NotFound));
    assert!(!file.exists() && !dir.exists());

    let large = Options {
        page_size: 65536,
        ..Options::default()
    };
    // Too long for the default page size.
    let key = bytes(9000);
    let put = |tx: &WriteTxn| tx.table::<[u8], u64>(TABLE)?.insert(&key, 7);
    Db::open(&file, large.clone()).unwrap().write(put).unwrap();
    for (from, to) in [(&file, &dir.join("")), (&dir, &back)] {
        let failed = Db::convert(from, to, Options::default());
        assert!(matches!(failed, Err(Error::KeyTooLarge { .. })));
        Db::convert(from, to, large.clone()).unwrap();
    }
    let db = Db::open(&back, large).unwrap();
    let value = db.read(|rx| rx.table::<[u8], u64>(TABLE)?.get(&key));
    assert_eq!(value.unwrap(), Some(7));
    drop(db);
    fs::remove_file(file).unwrap();
    fs::remove_file(back).unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// A conversion that can't even open its copy, here as the directory can't be
/// synced, leaves nothing of it either.
#[cfg(unix)]
#[test]
fn a_conversion_that_never_starts_leaves_nothing_behind() {
    use std::os::unix::fs::PermissionsExt;

    let [file, dir, parent] = ["file", "dir", "parent"].map(temp_path);
    drop(Db::open(&file, Options::default()).unwrap());
    Db::convert(&file, &dir, Options::default()).unwrap();
    fs::create_dir(&parent).unwrap();
    let mode = |mode| fs::set_permissions(&parent, fs::Permissions::from_mode(mode)).unwrap();
    for (from, name) in [(&file, "to-dir"), (&dir, "to-file")] {
        let to = parent.join(name);
        mode(0o311);
        // Root may read it all the same, and converts.
        let result = Db::convert(from, &to, Options::default());
        mode(0o700);
        assert!(!to.with_added_extension("converting").exists());
        assert_eq!(to.exists(), result.is_ok());
    }
    fs::remove_file(file).unwrap();
    fs::remove_dir_all(dir).unwrap();
    fs::remove_dir_all(parent).unwrap();
}

#[cfg(unix)]
#[test]
fn conversion_never_follows_a_dangling_temporary_link() {
    let [dir, file, other] = ["dir", "file", "other"].map(temp_path);
    fs::create_dir(&dir).unwrap();
    let building = file.with_added_extension("converting");
    std::os::unix::fs::symlink(&other, &building).unwrap();
    let result = Db::convert(&dir, &file, Options::default());
    let untouched = building.is_symlink() && !other.exists() && !file.exists();
    for path in [building, file, other] {
        drop(fs::remove_file(path));
    }
    fs::remove_dir_all(dir).unwrap();
    assert!(untouched);
    assert!(matches!(result, Err(Error::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists));
}

#[test]
fn resuming_creation_preserves_unrelated_files() {
    let dir = MemoryDir::new();
    dir.open(META).unwrap();
    drop(Db::open_with(dir.file(META).unwrap(), Options::default()).unwrap());
    dir.open("base.notes").unwrap();
    dir.open("wal.7").unwrap();
    drop(Db::open_dir(dir.clone(), Options::default()).unwrap());
    assert!(dir.file("base.notes").is_some() && dir.file("wal.7").is_some());
}

/// A file named almost like a segment isn't taken for one.
#[test]
fn a_stray_copy_of_a_segment_is_ignored() {
    let dir = MemoryDir::new();
    let options = options();
    let mut model = filled(&dir, &options);
    for stray in ["wal.7", "base.7", "wal.+0000008"] {
        let write = PageWrite {
            offset: 0,
            data: bytes(PAGE),
        };
        dir.open(stray).unwrap().write_batch(vec![write]).unwrap();
        let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
        assert_eq!(contents(&db), model);
        commit_random(&db, &mut model, 40);
    }
    let db = Db::open_dir(dir.clone(), options).unwrap();
    assert_eq!(contents(&db), model);
    assert!(dir.file("wal.00000007").is_none() && dir.file("base.00000007").is_none());
}

/// Checkpoints that fail to record their checks, then one that succeeds,
/// leave every page readable after reopening.
#[test]
fn checkpoints_failing_to_save_lose_nothing() {
    let (options, dir) = (options(), MemoryDir::new());
    let faulty = FaultyDir::new(dir.clone(), META);
    let meta = faulty.file.clone();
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

/// A panic in the backend leaves no hole in the log under later commits, and
/// doesn't stop checkpoints for good.
#[test]
fn a_panicking_backend_loses_no_commit() {
    // Commits start checkpoints with the small cache, and none with the other.
    for (name, cache_bytes) in [(META, 64 << 10), ("wal.00000000", 64 << 20)] {
        let options = Options {
            durability: Durability::Immediate,
            cache_bytes,
            ..crate::common::options(random_protection())
        };
        let dir = MemoryDir::with_crash_simulation();
        drop(filled(&dir, &options));
        let faulty = FaultyDir::new(dir.clone(), name);
        let file = faulty.file.clone();
        let db = Db::open_dir(faulty, options.clone()).unwrap();
        let mut acked: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        let mut commit = || {
            let rows: BTreeMap<u64, Vec<u8>> =
                (0..20).map(|_| (rand::random(), bytes(300))).collect();
            db.write(|tx| {
                let mut table = tx.table::<u64, [u8]>("rows")?;
                table.extend(rows.iter().map(|(&k, v)| (k, v))).map(drop)
            })
            .map(|()| acked.extend(rows))
        };
        commit().unwrap();
        file.panic_on_write(true);
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            (0..50).for_each(|_| commit().unwrap());
        }));
        assert!(panicked.is_err());
        file.panic_on_write(false);
        let meta = || dir.file(META).unwrap().to_bytes();
        let before = meta();
        (0..50).for_each(|_| drop(commit()));
        assert!(name != META || meta() != before, "no checkpoint since");
        let crashed = dir.crash(|_, _| false);
        drop(db);

        let db = Db::open_dir(crashed, options).unwrap();
        let rx = db.begin_read();
        let table = rx.table::<u64, [u8]>("rows").unwrap();
        for (key, value) in acked {
            assert!(table.get(key).unwrap() == Some(value), "{name}");
        }
    }
}

/// An open that can't read `meta.tachyon` fails without touching the data,
/// and one without it, or with it emptied, refuses to start over.
#[test]
fn unreadable_meta_never_wipes_the_data() {
    let (options, dir) = (options(), MemoryDir::new());
    let model = filled(&dir, &options);
    for _ in 0..8 {
        let faulty = FaultyDir::new(dir.clone(), META);
        faulty.file.fail_reads(rand::random_range(0..64), u64::MAX);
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

/// Damage to `meta.tachyon` that makes it fall back to an older checkpoint,
/// or to none, never passes for a database without the commits since.
#[test]
fn damaged_meta_never_drops_commits_silently() {
    let options = Options {
        durability: Durability::Immediate,
        ..crate::common::options(none_or_ecc())
    };
    // Opened once and twice, as an open's own checkpoints are what's damaged.
    let mut dir = MemoryDir::with_crash_simulation();
    let mut model = Model::new();
    for _ in 0..2 {
        let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
        for _ in 0..8 {
            commit_random(&db, &mut model, 40);
        }
        let killed = dir.crash(|_, _| true);
        drop(db);
        for page in 0..pages(&killed.file(META).unwrap().to_bytes()) {
            let damaged = killed.crash(|_, _| true);
            let write = PageWrite {
                offset: (page * PAGE) as u64,
                data: bytes(PAGE),
            };
            damaged
                .file(META)
                .unwrap()
                .write_batch(vec![write])
                .unwrap();
            for _ in 0..2 {
                let found: Result<Model, _> = Db::open_dir(damaged.clone(), options.clone())
                    .and_then(|db| db.read(|rx| rx.table::<str, [u8]>(TABLE)?.iter().collect()));
                match found {
                    Ok(found) => assert!(found == model, "page {page}"),
                    Err(Error::Corruption(_) | Error::WrongKey) => {}
                    Err(e) => panic!("page {page}: {e}"),
                }
            }
        }
        dir = killed;
    }
}

/// Damage to a copy of the header is repaired on the disk, not only in
/// memory, where it would add up until no copy is left.
#[test]
fn opening_repairs_the_header() {
    let (options, dir) = (options(), MemoryDir::new());
    let model = filled(&dir, &options);
    let base = dir.file("base.00000000").unwrap();
    let healthy = base.to_bytes();
    let write = PageWrite {
        offset: 1024 * rand::random_range(0..4),
        data: bytes(255),
    };
    base.write_batch(vec![write]).unwrap();
    let db = Db::open_dir(dir, options).unwrap();
    assert_eq!(contents(&db), model);
    assert!(base.to_bytes()[..PAGE] == healthy[..PAGE]);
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

/// Large values written side by side take turns at the end of the file, and
/// each still fits its list of extents in a row.
#[test]
fn interleaved_uploads_all_commit() {
    let options = Options {
        durability: Durability::Eventual,
        ..Options::default()
    };
    let db = Db::open_dir(MemoryDir::new(), options).unwrap();
    db.write(|tx| tx.table::<u64, [u8]>(TABLE).map(drop))
        .unwrap();
    // What a writer buffers, and more of them than a row can list.
    let (chunk, chunks) = (bytes(256 << 10), 200);
    let transactions = [(); 2].map(|()| db.begin_write().unwrap());
    let mut tables: Vec<_> = transactions
        .iter()
        .map(|tx| tx.table::<u64, [u8]>(TABLE).unwrap())
        .collect();
    let mut writers: Vec<_> = tables
        .iter_mut()
        .zip(0..)
        .map(|(table, key)| table.writer(key).unwrap())
        .collect();
    for _ in 0..chunks {
        for writer in &mut writers {
            writer.write_all(&chunk).unwrap();
        }
    }
    for writer in writers {
        writer.finish().unwrap();
    }
    drop(tables);
    for tx in transactions {
        tx.commit().unwrap();
    }
    let rx = db.begin_read();
    let table = rx.table::<u64, [u8]>(TABLE).unwrap();
    for key in 0..2 {
        assert!(table.get(key).unwrap().unwrap() == chunk.repeat(chunks));
    }
}

type Tables = BTreeMap<String, BTreeMap<u16, Vec<u8>>>;

/// A change to the tables, as a transaction and the model both make it.
#[derive(Clone, Debug)]
enum Op {
    Open(String),
    Delete(String),
    Rename(String, String),
    Insert(String, u16, Vec<u8>),
    Remove(String, u16),
    RemoveRange(String, u16, u16),
}

impl Op {
    fn random() -> Self {
        let name = || ["a", "b", "c"][rand::random_range(0..3)].to_owned();
        let key = || rand::random_range(0..600);
        match rand::random_range(0..100) {
            0..3 => Self::Open(name()),
            3 => Self::Delete(name()),
            4 => Self::Rename(name(), name()),
            5..8 => {
                let from = key();
                Self::RemoveRange(name(), from, from + rand::random_range(0..80))
            }
            8..30 => Self::Remove(name(), key()),
            _ => Self::Insert(name(), key(), random_value()),
        }
    }

    fn run(&self, tx: &WriteTxn) -> Result<(), Error> {
        let table = |name: &str| tx.table::<u16, [u8]>(name);
        match self {
            Self::Open(name) => table(name).map(drop),
            Self::Delete(name) => tx.delete_table(name).map(drop),
            Self::Rename(from, to) => match tx.rename_table(from, to) {
                Err(Error::TableExists(_)) => Ok(()),
                renamed => renamed.map(drop),
            },
            Self::Insert(name, key, value) => table(name)?.insert(*key, value).map(drop),
            Self::Remove(name, key) => table(name)?.remove(*key).map(drop),
            Self::RemoveRange(name, from, to) => table(name)?.remove_range(*from..*to).map(drop),
        }
    }

    /// Makes the change to `view`, and returns what it wrote: a commit repeats
    /// just that, as rows and tables it didn't see are no part of it.
    fn apply(self, view: &mut Tables) -> Vec<Effect> {
        let mut writes = Vec::new();
        if let Self::Open(name)
        | Self::Insert(name, ..)
        | Self::Remove(name, _)
        | Self::RemoveRange(name, ..) = &self
            && !view.contains_key(name)
        {
            writes.push(Effect::Table(name.clone(), Some(BTreeMap::new())));
            view.insert(name.clone(), BTreeMap::new());
        }
        match self {
            Self::Delete(name) => {
                if view.contains_key(&name) {
                    writes.push(Effect::Table(name, None));
                }
            }
            Self::Rename(from, to) => {
                if !view.contains_key(&to)
                    && let Some(rows) = view.get(&from)
                {
                    writes.push(Effect::Table(to, Some(rows.clone())));
                    writes.push(Effect::Table(from, None));
                }
            }
            Self::Open(_) => {}
            Self::Insert(name, key, value) => writes.push(Effect::Row(name, key, Some(value))),
            Self::Remove(name, key) => {
                if view[&name].contains_key(&key) {
                    writes.push(Effect::Row(name, key, None));
                }
            }
            Self::RemoveRange(name, from, to) => {
                let keys = view[&name].range(from..to).map(|(&key, _)| key);
                writes.extend(keys.map(|key| Effect::Row(name.clone(), key, None)));
            }
        }
        for write in &writes {
            write.apply(view);
        }
        writes
    }
}

enum Effect {
    Table(String, Option<BTreeMap<u16, Vec<u8>>>),
    Row(String, u16, Option<Vec<u8>>),
}

impl Effect {
    fn apply(&self, tables: &mut Tables) {
        match self {
            Self::Table(name, Some(rows)) => drop(tables.insert(name.clone(), rows.clone())),
            Self::Table(name, None) => drop(tables.remove(name)),
            Self::Row(name, key, value) => {
                let rows = tables.get_mut(name).unwrap();
                match value {
                    Some(value) => drop(rows.insert(*key, value.clone())),
                    None => drop(rows.remove(key)),
                }
            }
        }
    }
}

fn read_tables(rx: &ReadTxn) -> Tables {
    let mut found = Tables::new();
    for name in rx.list_tables().unwrap() {
        let table = rx.table::<u16, [u8]>(&name).unwrap();
        let rows: BTreeMap<_, _> = table.iter().collect::<Result<_, _>>().unwrap();
        let mut back: Vec<_> = table.iter().rev().collect::<Result<_, _>>().unwrap();
        back.reverse();
        assert!(back.into_iter().eq(rows.clone()));
        assert_eq!(table.len().unwrap(), rows.len() as u64, "{name}");
        found.insert(name, rows);
    }
    found
}

fn check_writer(tx: &WriteTxn, expected: &Tables) {
    assert!(tx.list_tables().unwrap().iter().eq(expected.keys()));
    for (name, rows) in expected {
        let table = tx.table::<u16, [u8]>(name).unwrap();
        let found: BTreeMap<_, _> = table.iter().collect::<Result<_, _>>().unwrap();
        assert!(found == *rows, "{name}");
        assert_eq!(table.len().unwrap(), rows.len() as u64, "{name}");
    }
}

struct Running {
    tx: WriteTxn,
    writes: Vec<Effect>,
    view: Tables,
}

/// Transactions running side by side, against a model that makes each one's
/// changes when it commits: what every snapshot reads, before and after a
/// crash that tears the log.
#[test]
fn interleaved_transactions_match_a_model() {
    for _ in 0..6 {
        let options = Options {
            durability: Durability::Eventual,
            ..options()
        };
        let mut dir = MemoryDir::with_crash_simulation();
        let mut model = Tables::new();
        for _ in 0..3 {
            let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
            let mut history = vec![model.clone()];
            let mut running: Vec<Running> = Vec::new();
            let mut readers: Vec<(ReadTxn, Tables)> = Vec::new();
            for _ in 0..500 {
                match rand::random_range(0..100) {
                    0..10 if running.len() < 4 => running.push(Running {
                        tx: db.begin_write().unwrap(),
                        writes: Vec::new(),
                        view: model.clone(),
                    }),
                    10..15 if readers.len() < 3 => {
                        readers.push((db.begin_read(), model.clone()));
                    }
                    15..18 if !readers.is_empty() => {
                        let (rx, expected) =
                            readers.swap_remove(rand::random_range(0..readers.len()));
                        assert_eq!(read_tables(&rx), expected);
                    }
                    18..21 => db.compact().unwrap(),
                    21 => {
                        db.sync().unwrap();
                        history = vec![model.clone()];
                    }
                    _ if running.is_empty() => {}
                    22..30 => {
                        let Running { tx, writes, view } =
                            running.swap_remove(rand::random_range(0..running.len()));
                        check_writer(&tx, &view);
                        if rand::random_bool(0.8) {
                            tx.commit().unwrap();
                            for write in &writes {
                                write.apply(&mut model);
                            }
                            history.push(model.clone());
                        }
                        assert_eq!(read_tables(&db.begin_read()), model);
                    }
                    _ => {
                        let i = rand::random_range(0..running.len());
                        let op = Op::random();
                        match op.run(&running[i].tx) {
                            Ok(()) => {
                                let writes = op.apply(&mut running[i].view);
                                running[i].writes.extend(writes);
                            }
                            Err(Error::WriteConflict) => drop(running.swap_remove(i)),
                            Err(e) => panic!("{op:?}: {e}"),
                        }
                    }
                }
            }
            let torn = rand::random_range(0..2_usize << rand::random_range(0..12));
            let crashed = dir.crash(|name, sector| !name.starts_with("wal") || sector < torn);
            drop((running, readers, db));
            let db = Db::open_dir(crashed.clone(), options.clone()).unwrap();
            model = read_tables(&db.begin_read());
            assert!(history.contains(&model));
            dir = crashed;
        }
    }
}
