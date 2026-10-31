//! tachyon-db against SQLite and redb on the same workloads: point reads,
//! range scans, batched writes, and single-row durable commits.
//!
//! Every engine stores `u64 -> [u8; 100]` on the same disk, fsyncs each
//! commit, and gets a 16 MiB cache. Run with `cargo bench --bench compare`.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    reason = "benchmarks report failure by panicking"
)]

use std::{
    hint::black_box,
    path::{Path, PathBuf},
};

use criterion::{BatchSize, Bencher, Criterion, Throughput, criterion_group, criterion_main};
use redb::{ReadableDatabase, TableDefinition};
use rusqlite::OptionalExtension;
use tachyon_db::{Db, Options};

const KEYS: u64 = 100_000;
const VALUE_LEN: usize = 100;
const CACHE_BYTES: usize = 16 << 20;
const SCAN: usize = 1000;
const BATCH: usize = 1000;
const PARALLEL_GETS: usize = 10_000;

type Row = (u64, [u8; VALUE_LEN]);

/// Random rows over the loaded key space, so writes update in place and
/// the files stay the same size however long the benchmark runs.
fn rows(n: usize) -> Vec<Row> {
    (0..n)
        .map(|_| (rand::random_range(0..KEYS), rand::random()))
        .collect()
}

trait Engine {
    fn name(&self) -> &'static str;
    /// Upserts `rows` in one durable transaction.
    fn write(&self, rows: &[Row]);
    /// Looks up `key` in its own read transaction; returns the value length.
    fn get(&self, key: u64) -> Option<usize>;
    /// Reads `n` entries from `from` on in one read transaction; returns
    /// the bytes read.
    fn scan(&self, from: u64, n: usize) -> usize;
}

#[derive(Clone)]
struct Tachyon(Db);

impl Tachyon {
    fn open(dir: &Path) -> Self {
        let options = Options {
            cache_bytes: CACHE_BYTES,
            ..Options::default()
        };
        Self(Db::open(dir.join("tachyon.db"), options).unwrap())
    }
}

impl Engine for Tachyon {
    fn name(&self) -> &'static str {
        "tachyon-db"
    }

    fn write(&self, rows: &[Row]) {
        let tx = self.0.begin_write().unwrap();
        let mut table = tx.table::<u64, [u8]>("kv").unwrap();
        for (key, value) in rows {
            table.insert(key, value).unwrap();
        }
        tx.commit().unwrap();
    }

    fn get(&self, key: u64) -> Option<usize> {
        let rx = self.0.begin_read();
        let value = rx.table::<u64, [u8]>("kv").unwrap().get(key).unwrap();
        value.map(|v| v.len())
    }

    fn scan(&self, from: u64, n: usize) -> usize {
        let rx = self.0.begin_read();
        let table = rx.table::<u64, [u8]>("kv").unwrap();
        table
            .range(from..)
            .take(n)
            .map(|e| e.unwrap().1.len())
            .sum()
    }
}

/// WAL with `synchronous = FULL`: an fsync per commit, like the others.
struct Sqlite(rusqlite::Connection);

impl Sqlite {
    fn open(dir: &Path) -> Self {
        let conn = rusqlite::Connection::open(dir.join("sqlite.db")).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA cache_size = -{};
             CREATE TABLE kv (k INTEGER PRIMARY KEY, v BLOB NOT NULL);",
            CACHE_BYTES >> 10
        ))
        .unwrap();
        Self(conn)
    }
}

impl Engine for Sqlite {
    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn write(&self, rows: &[Row]) {
        let tx = self.0.unchecked_transaction().unwrap();
        {
            let mut upsert = tx
                .prepare_cached(
                    "INSERT INTO kv (k, v) VALUES (?1, ?2)
                     ON CONFLICT (k) DO UPDATE SET v = excluded.v",
                )
                .unwrap();
            for (key, value) in rows {
                upsert
                    .execute((i64::try_from(*key).unwrap(), &value[..]))
                    .unwrap();
            }
        }
        tx.commit().unwrap();
    }

    fn get(&self, key: u64) -> Option<usize> {
        let mut select = self
            .0
            .prepare_cached("SELECT v FROM kv WHERE k = ?1")
            .unwrap();
        let value = select
            .query_row([i64::try_from(key).unwrap()], |row| {
                row.get::<_, Vec<u8>>(0)
            })
            .optional()
            .unwrap();
        value.map(|v| v.len())
    }

    fn scan(&self, from: u64, n: usize) -> usize {
        let mut select = self
            .0
            .prepare_cached("SELECT v FROM kv WHERE k >= ?1 ORDER BY k LIMIT ?2")
            .unwrap();
        let params = (i64::try_from(from).unwrap(), i64::try_from(n).unwrap());
        select
            .query_map(params, |row| row.get::<_, Vec<u8>>(0))
            .unwrap()
            .map(|v| v.unwrap().len())
            .sum()
    }
}

const REDB_TABLE: TableDefinition<'static, u64, &[u8]> = TableDefinition::new("kv");

/// Reads values in place, without the copy the other two make.
struct Redb(redb::Database);

impl Redb {
    fn open(dir: &Path) -> Self {
        let mut builder = redb::Database::builder();
        builder.set_cache_size(CACHE_BYTES);
        Self(builder.create(dir.join("redb.db")).unwrap())
    }
}

impl Engine for Redb {
    fn name(&self) -> &'static str {
        "redb"
    }

    fn write(&self, rows: &[Row]) {
        let tx = self.0.begin_write().unwrap();
        {
            let mut table = tx.open_table(REDB_TABLE).unwrap();
            for (key, value) in rows {
                table.insert(key, &value[..]).unwrap();
            }
        }
        tx.commit().unwrap();
    }

    fn get(&self, key: u64) -> Option<usize> {
        let rx = self.0.begin_read().unwrap();
        let table = rx.open_table(REDB_TABLE).unwrap();
        table.get(key).unwrap().map(|v| v.value().len())
    }

    fn scan(&self, from: u64, n: usize) -> usize {
        let rx = self.0.begin_read().unwrap();
        let table = rx.open_table(REDB_TABLE).unwrap();
        let entries = table.range(from..).unwrap();
        entries.take(n).map(|e| e.unwrap().1.value().len()).sum()
    }
}

/// A directory for the database files, removed afterwards.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let name = format!("tachyon-bench-{:x}", rand::random::<u64>());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

fn compare(c: &mut Criterion) {
    let scratch = Scratch::new();
    let tachyon = Tachyon::open(&scratch.0);
    let engines: [Box<dyn Engine>; 3] = [
        Box::new(tachyon.clone()),
        Box::new(Sqlite::open(&scratch.0)),
        Box::new(Redb::open(&scratch.0)),
    ];
    // Every key once, in random order, as a bulk load would arrive.
    let mut load: Vec<Row> = (0..KEYS).map(|k| (k, rand::random())).collect();
    load.sort_by_cached_key(|_| rand::random::<u64>());
    for engine in &engines {
        for chunk in load.chunks(10_000) {
            engine.write(chunk);
        }
    }

    let last_scan_start = KEYS - u64::try_from(SCAN).unwrap();
    run(c, "get", 1, 100, &engines, |b, e| {
        b.iter(|| black_box(e.get(rand::random_range(0..KEYS))));
    });
    get_parallel(c, &tachyon);
    run(c, "scan_1000", SCAN, 100, &engines, |b, e| {
        b.iter(|| black_box(e.scan(rand::random_range(0..last_scan_start), SCAN)));
    });
    // Durable commits are fsync-bound: fewer samples keep the run short.
    run(c, "write_batch_1000", BATCH, 10, &engines, |b, e| {
        b.iter_batched(|| rows(BATCH), |r| e.write(&r), BatchSize::SmallInput);
    });
    run(c, "commit_1", 1, 10, &engines, |b, e| {
        b.iter_batched(|| rows(1), |r| e.write(&r), BatchSize::SmallInput);
    });
}

/// Point reads from every core at once, where contention on shared state
/// shows; tachyon-db only, as `rusqlite::Connection` is not `Sync`.
fn get_parallel(c: &mut Criterion, engine: &Tachyon) {
    let threads = std::thread::available_parallelism().map_or(4, std::num::NonZero::get);
    let mut group = c.benchmark_group("get_parallel");
    group.throughput(Throughput::Elements(
        u64::try_from(threads * PARALLEL_GETS).unwrap(),
    ));
    group.sample_size(20);
    group.bench_function(engine.name(), |b| {
        b.iter(|| {
            std::thread::scope(|s| {
                for _ in 0..threads {
                    s.spawn(|| {
                        for _ in 0..PARALLEL_GETS {
                            black_box(engine.get(rand::random_range(0..KEYS)));
                        }
                    });
                }
            });
        });
    });
    group.finish();
}

fn run(
    c: &mut Criterion,
    name: &str,
    elements: usize,
    samples: usize,
    engines: &[Box<dyn Engine>],
    mut bench: impl FnMut(&mut Bencher<'_>, &dyn Engine),
) {
    let mut group = c.benchmark_group(name);
    group.throughput(Throughput::Elements(u64::try_from(elements).unwrap()));
    group.sample_size(samples);
    for engine in engines {
        group.bench_function(engine.name(), |b| bench(b, engine.as_ref()));
    }
    group.finish();
}

criterion_group!(benches, compare);
criterion_main!(benches);
