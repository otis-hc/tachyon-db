//! The `u64 -> [u8; 100]` table and its workloads, on every engine.

#![allow(dead_code, reason = "each bench uses a subset")]

use std::hint::black_box;

use criterion::{BatchSize, BenchmarkId};
use redb::{ReadableDatabase, TableDefinition};
use rusqlite::OptionalExtension;
use tachyon_db::Db;

use crate::common::{
    BATCH, Group, KEYS, LOAD_BATCH, SCAN, Scratch, VALUE_LEN, elements, open_redb, open_sqlite,
    open_tachyon, should_run, shuffled,
};

pub(crate) type Row = (u64, [u8; VALUE_LEN]);

pub(crate) trait Engine {
    fn name(&self) -> &str;
    /// Upserts `rows` in one durable transaction.
    fn write(&self, rows: &[Row]);
    /// Looks up `key` in its own read transaction and returns the value's length.
    fn get(&self, key: u64) -> Option<usize>;
    /// Reads `n` entries from `from` onwards in one read transaction and
    /// returns the bytes read.
    fn scan(&self, from: u64, n: usize) -> usize;
}

/// The engines `BENCH_TARGET` selects.
pub(crate) fn engines(scratch: &Scratch) -> Vec<Box<dyn Engine>> {
    let mut engines: Vec<Box<dyn Engine>> = Vec::new();
    if should_run("tachyon") {
        engines.push(Box::new(Tachyon::open(scratch)));
    }
    if should_run("sqlite") {
        engines.push(Box::new(Sqlite::open(scratch)));
    }
    if should_run("redb") {
        engines.push(Box::new(Redb::open(scratch)));
    }
    engines
}

/// Writes every key once, in random order.
pub(crate) fn load(engine: &dyn Engine) {
    let rows: Vec<Row> = (0..KEYS).map(|key| (key, rand::random())).collect();
    for chunk in shuffled(rows).chunks(LOAD_BATCH) {
        engine.write(chunk);
    }
}

/// Random rows over the loaded keys, so writes replace values and the files
/// stay the same size however long the bench runs.
fn rows(count: usize) -> Vec<Row> {
    (0..count)
        .map(|_| (rand::random_range(0..KEYS), rand::random()))
        .collect()
}

pub(crate) fn get(group: &mut Group<'_>, engine: &dyn Engine) {
    group.throughput(elements(1));
    group.bench_function(BenchmarkId::new("Get", engine.name()), |b| {
        b.iter(|| black_box(engine.get(rand::random_range(0..KEYS))));
    });
}

pub(crate) fn scan(group: &mut Group<'_>, engine: &dyn Engine) {
    let last_start = KEYS - u64::try_from(SCAN).unwrap();
    group.throughput(elements(SCAN));
    group.bench_function(BenchmarkId::new("Scan-1000", engine.name()), |b| {
        b.iter(|| black_box(engine.scan(rand::random_range(0..last_start), SCAN)));
    });
}

pub(crate) fn write_batch(group: &mut Group<'_>, engine: &dyn Engine) {
    group.throughput(elements(BATCH));
    group.bench_function(BenchmarkId::new("Batch-1000", engine.name()), |b| {
        b.iter_batched(|| rows(BATCH), |r| engine.write(&r), BatchSize::SmallInput);
    });
}

pub(crate) fn commit(group: &mut Group<'_>, engine: &dyn Engine) {
    group.throughput(elements(1));
    group.bench_function(BenchmarkId::new("Commit", engine.name()), |b| {
        b.iter_batched(|| rows(1), |r| engine.write(&r), BatchSize::SmallInput);
    });
}

pub(crate) struct Tachyon {
    db: Db,
    name: String,
}

impl Tachyon {
    pub(crate) fn open(scratch: &Scratch) -> Self {
        Self::new(open_tachyon(&scratch.file("tachyon.db")), "Tachyon")
    }

    pub(crate) fn new(db: Db, name: impl Into<String>) -> Self {
        let name = name.into();
        Self { db, name }
    }
}

impl Engine for Tachyon {
    fn name(&self) -> &str {
        &self.name
    }

    fn write(&self, rows: &[Row]) {
        let tx = self.db.begin_write().unwrap();
        let mut table = tx.table::<u64, [u8]>("kv").unwrap();
        for (key, value) in rows {
            table.insert(key, value).unwrap();
        }
        tx.commit().unwrap();
    }

    fn get(&self, key: u64) -> Option<usize> {
        let rx = self.db.begin_read();
        let table = rx.table::<u64, [u8]>("kv").unwrap();
        let value = table.get_ref(key).unwrap();
        value.map(|v| v.value_bytes().len())
    }

    fn scan(&self, from: u64, n: usize) -> usize {
        let rx = self.db.begin_read();
        let table = rx.table::<u64, [u8]>("kv").unwrap();
        table
            .range(from..)
            .refs()
            .take(n)
            .map(|e| e.unwrap().value_bytes().len())
            .sum()
    }
}

struct Sqlite(rusqlite::Connection);

impl Sqlite {
    fn open(scratch: &Scratch) -> Self {
        let conn = open_sqlite(&scratch.file("sqlite.db"));
        conn.execute_batch("CREATE TABLE kv (k INTEGER PRIMARY KEY, v BLOB NOT NULL);")
            .unwrap();
        Self(conn)
    }
}

impl Engine for Sqlite {
    fn name(&self) -> &'static str {
        "Sqlite"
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

/// Reads values in place, as tachyon-db does; SQLite copies them out.
struct Redb(redb::Database);

impl Redb {
    fn open(scratch: &Scratch) -> Self {
        Self(open_redb(&scratch.file("redb.db")))
    }
}

impl Engine for Redb {
    fn name(&self) -> &'static str {
        "Redb"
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
