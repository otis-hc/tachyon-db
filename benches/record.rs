//! Reading one field of a stored structure, alone and over 1000 rows:
//! through tachyon-db's views and owned decoding, SQLite's real columns, and
//! the same flat records stored as bytes in redb, so that row compares the
//! engines rather than the encoding.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    reason = "benches report setup failure by panicking"
)]

#[path = "common/account.rs"]
mod account;
mod common;

use account::{Account, random_account};
use common::{
    KEYS, LOAD_BATCH, SCAN, Scratch, elements, group, open_redb, open_sqlite, open_tachyon,
    should_run, shuffled,
};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use std::hint::black_box;
use tachyon_db::{Db, TableDef, Value};

const ACCOUNTS: TableDef<u64, Account> = TableDef::new("accounts");
const REDB_ACCOUNTS: TableDefinition<'static, u64, &[u8]> = TableDefinition::new("accounts");

trait AccountStore {
    fn name(&self) -> &'static str;
    /// The `age` of account `id`, in its own read transaction.
    fn age(&self, id: u64) -> u32;
    /// The sum of `age` over `n` accounts from `from` onwards.
    fn sum_ages(&self, from: u64, n: usize) -> u64;
}

/// Reads through [`AccountRef`](account::AccountRef), touching only the field.
struct TachyonView(Db);

impl AccountStore for TachyonView {
    fn name(&self) -> &'static str {
        "Tachyon-View"
    }

    fn age(&self, id: u64) -> u32 {
        let rx = self.0.begin_read();
        let table = rx.open(ACCOUNTS).unwrap();
        let entry = table.get_ref(id).unwrap().unwrap();
        entry.value().unwrap().age()
    }

    fn sum_ages(&self, from: u64, n: usize) -> u64 {
        let rx = self.0.begin_read();
        let table = rx.open(ACCOUNTS).unwrap();
        let entries = table.range(from..).refs().take(n);
        entries
            .map(|e| u64::from(e.unwrap().value().unwrap().age()))
            .sum()
    }
}

/// Decodes every field, as a read without views must.
struct TachyonOwned(Db);

impl AccountStore for TachyonOwned {
    fn name(&self) -> &'static str {
        "Tachyon-Owned"
    }

    fn age(&self, id: u64) -> u32 {
        let rx = self.0.begin_read();
        rx.open(ACCOUNTS).unwrap().get(id).unwrap().unwrap().age
    }

    fn sum_ages(&self, from: u64, n: usize) -> u64 {
        let rx = self.0.begin_read();
        let table = rx.open(ACCOUNTS).unwrap();
        let ages = table.range(from..).take(n).map(|e| e.unwrap().1.age);
        ages.map(u64::from).sum()
    }
}

/// SQLite decodes a row only as far as the column it wants.
struct SqliteColumns(rusqlite::Connection);

impl AccountStore for SqliteColumns {
    fn name(&self) -> &'static str {
        "Sqlite"
    }

    fn age(&self, id: u64) -> u32 {
        let mut select = self
            .0
            .prepare_cached("SELECT age FROM accounts WHERE id = ?1")
            .unwrap();
        select
            .query_row([id.cast_signed()], |row| row.get(0))
            .unwrap()
    }

    fn sum_ages(&self, from: u64, n: usize) -> u64 {
        let mut select = self
            .0
            .prepare_cached("SELECT age FROM accounts WHERE id >= ?1 ORDER BY id LIMIT ?2")
            .unwrap();
        select
            .query_map((from.cast_signed(), i64::try_from(n).unwrap()), |row| {
                row.get::<_, u32>(0)
            })
            .unwrap()
            .map(|age| u64::from(age.unwrap()))
            .sum()
    }
}

struct RedbRecords(redb::Database);

impl AccountStore for RedbRecords {
    fn name(&self) -> &'static str {
        "Redb"
    }

    fn age(&self, id: u64) -> u32 {
        let rx = self.0.begin_read().unwrap();
        let table = rx.open_table(REDB_ACCOUNTS).unwrap();
        let entry = table.get(id).unwrap().unwrap();
        Account::view(entry.value()).unwrap().age()
    }

    fn sum_ages(&self, from: u64, n: usize) -> u64 {
        let rx = self.0.begin_read().unwrap();
        let table = rx.open_table(REDB_ACCOUNTS).unwrap();
        let entries = table.range(from..).unwrap().take(n);
        entries
            .map(|e| u64::from(Account::view(e.unwrap().1.value()).unwrap().age()))
            .sum()
    }
}

fn load_tachyon(db: &Db, accounts: &[Account]) {
    for chunk in accounts.chunks(LOAD_BATCH) {
        db.write(|tx| {
            let mut table = tx.open(ACCOUNTS)?;
            table.extend(chunk.iter().map(|a| (a.id, a)))?;
            Ok(())
        })
        .unwrap();
    }
}

fn load_sqlite(conn: &rusqlite::Connection, accounts: &[Account]) {
    conn.execute_batch(
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, created INTEGER, balance INTEGER,
         age INTEGER, active INTEGER, name TEXT, email TEXT, tags TEXT);",
    )
    .unwrap();
    for chunk in accounts.chunks(LOAD_BATCH) {
        let tx = conn.unchecked_transaction().unwrap();
        {
            let mut insert = tx
                .prepare_cached("INSERT INTO accounts VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
                .unwrap();
            for a in chunk {
                insert
                    .execute((
                        a.id.cast_signed(),
                        a.created.cast_signed(),
                        a.balance,
                        a.age,
                        a.active,
                        &a.name,
                        &a.email,
                        a.tags.join(","),
                    ))
                    .unwrap();
            }
        }
        tx.commit().unwrap();
    }
}

fn load_redb(db: &redb::Database, accounts: &[Account]) {
    for chunk in accounts.chunks(LOAD_BATCH) {
        let tx = db.begin_write().unwrap();
        {
            let mut table = tx.open_table(REDB_ACCOUNTS).unwrap();
            for a in chunk {
                let mut bytes = Vec::new();
                a.encode(&mut bytes);
                table.insert(a.id, bytes.as_slice()).unwrap();
            }
        }
        tx.commit().unwrap();
    }
}

/// The stores `BENCH_TARGET` selects, loaded with `accounts`.
fn stores(scratch: &Scratch, accounts: &[Account]) -> Vec<Box<dyn AccountStore>> {
    let mut stores: Vec<Box<dyn AccountStore>> = Vec::new();
    if should_run("tachyon") {
        let db = open_tachyon(&scratch.file("tachyon.db"));
        load_tachyon(&db, accounts);
        stores.push(Box::new(TachyonView(db.clone())));
        stores.push(Box::new(TachyonOwned(db)));
    }
    if should_run("sqlite") {
        let conn = open_sqlite(&scratch.file("sqlite.db"));
        load_sqlite(&conn, accounts);
        stores.push(Box::new(SqliteColumns(conn)));
    }
    if should_run("redb") {
        let db = open_redb(&scratch.file("redb.db"));
        load_redb(&db, accounts);
        stores.push(Box::new(RedbRecords(db)));
    }
    stores
}

fn bench(c: &mut Criterion) {
    let mut group = group(c, "Record");
    let scratch = Scratch::new();
    let accounts = shuffled((0..KEYS).map(random_account).collect());
    let stores = stores(&scratch, &accounts);
    let last_start = KEYS - u64::try_from(SCAN).unwrap();

    group.throughput(elements(1));
    for store in &stores {
        group.bench_function(BenchmarkId::new("Field", store.name()), |b| {
            b.iter(|| black_box(store.age(rand::random_range(0..KEYS))));
        });
    }
    group.throughput(elements(SCAN));
    for store in &stores {
        group.bench_function(BenchmarkId::new("Scan-1000", store.name()), |b| {
            b.iter(|| black_box(store.sum_ages(rand::random_range(0..last_start), SCAN)));
        });
    }

    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
