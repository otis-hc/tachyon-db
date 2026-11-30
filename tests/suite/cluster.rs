//! The `cluster` engine through the public API: the model test with crashes,
//! concurrent writers, vacuum, and conversion to and from a single file.

use std::thread;

use tachyon_db::{
    BackupMode, Db, Durability, Options,
    io::{Memory, MemoryDir},
};

use crate::{
    common::{Model, TABLE, commit_random, contents, random_protection, random_txn},
    model::check_queries,
};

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
