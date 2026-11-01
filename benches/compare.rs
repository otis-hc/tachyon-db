//! tachyon-db against SQLite and redb on the same workloads: point reads,
//! range scans, batched writes, single-row durable commits, reading one
//! field of a stored structure, and the disk space each workload takes.
//!
//! Every engine stores the same data on the same disk, fsyncs each commit,
//! and gets a 16 MiB cache. Run with `cargo bench --bench compare`; the size
//! report alone is `cargo bench --bench compare -- size`.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    reason = "benchmarks report failure by panicking"
)]

use std::{
    fs,
    hint::black_box,
    io::Write,
    path::{Path, PathBuf},
};

use criterion::{BatchSize, Bencher, Criterion, Throughput, criterion_group};
use redb::{ReadableDatabase, TableDefinition};
use rusqlite::OptionalExtension;
use tachyon_db::{Db, Options, TableDef, Value, record};

const KEYS: u64 = 100_000;
const VALUE_LEN: usize = 100;
const CACHE_BYTES: usize = 16 << 20;
const SCAN: usize = 1000;
const BATCH: usize = 1000;
const PARALLEL_GETS: usize = 10_000;
/// Rows per transaction while loading.
const LOAD_BATCH: usize = 10_000;
/// Rows of the workloads with values too large to need `KEYS` of them.
const SMALL_KEYS: u64 = 20_000;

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
        let table = rx.table::<u64, [u8]>("kv").unwrap();
        let value = table.get_ref(key).unwrap();
        value.map(|v| v.value_bytes().len())
    }

    fn scan(&self, from: u64, n: usize) -> usize {
        let rx = self.0.begin_read();
        let table = rx.table::<u64, [u8]>("kv").unwrap();
        table
            .range(from..)
            .refs()
            .take(n)
            .map(|e| e.unwrap().value_bytes().len())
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

record! {
    /// A typical row: a few numbers, short text, and a short list.
    #[derive(Clone)]
    struct Account => AccountRef {
        id: u64,
        created: u64,
        balance: i64,
        age: u32,
        active: bool,
        name: String,
        email: String,
        tags: Vec<String>,
    }
}

const ACCOUNTS: TableDef<u64, Account> = TableDef::new("accounts");
const REDB_ACCOUNTS: TableDefinition<'static, u64, &[u8]> = TableDefinition::new("accounts");

fn random_text(len: usize) -> String {
    (0..len)
        .map(|_| char::from(rand::random_range(b'a'..=b'z')))
        .collect()
}

fn random_account(id: u64) -> Account {
    Account {
        id,
        created: rand::random(),
        balance: rand::random(),
        age: rand::random_range(18..90),
        active: rand::random(),
        name: random_text(rand::random_range(6..16)),
        email: random_text(rand::random_range(12..28)),
        tags: (0..rand::random_range(0..4))
            .map(|_| random_text(5))
            .collect(),
    }
}

/// One engine holding accounts, to read one field of one row.
trait AccountStore {
    fn name(&self) -> &'static str;
    fn load(&self, accounts: &[Account]);
    /// The `age` of account `id`, in its own read transaction.
    fn age(&self, id: u64) -> u32;
    /// The sum of `age` over `n` accounts from `from` on.
    fn sum_ages(&self, from: u64, n: usize) -> u64;
}

/// Decodes every field, as a read without views must.
struct TachyonOwned(Db);

impl TachyonOwned {
    fn tachyon_load(db: &Db, accounts: &[Account]) {
        for chunk in accounts.chunks(LOAD_BATCH) {
            db.write(|tx| {
                let mut table = tx.open(ACCOUNTS)?;
                table.extend(chunk.iter().map(|a| (a.id, a)))?;
                Ok(())
            })
            .unwrap();
        }
    }
}

impl AccountStore for TachyonOwned {
    fn name(&self) -> &'static str {
        "tachyon-db (owned)"
    }

    fn load(&self, accounts: &[Account]) {
        Self::tachyon_load(&self.0, accounts);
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

struct TachyonView(Db);

impl AccountStore for TachyonView {
    fn name(&self) -> &'static str {
        "tachyon-db (view)"
    }

    fn load(&self, accounts: &[Account]) {
        TachyonOwned::tachyon_load(&self.0, accounts);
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

/// Real columns; SQLite decodes a row only as far as the column it wants.
struct SqliteAccounts(rusqlite::Connection);

impl AccountStore for SqliteAccounts {
    fn name(&self) -> &'static str {
        "sqlite (columns)"
    }

    fn load(&self, accounts: &[Account]) {
        self.0
            .execute_batch(
                "CREATE TABLE accounts (id INTEGER PRIMARY KEY, created INTEGER, balance INTEGER,
                 age INTEGER, active INTEGER, name TEXT, email TEXT, tags TEXT);",
            )
            .unwrap();
        for chunk in accounts.chunks(LOAD_BATCH) {
            let tx = self.0.unchecked_transaction().unwrap();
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

/// The same flat records as tachyon-db, stored as bytes in redb.
struct RedbAccounts(redb::Database);

impl AccountStore for RedbAccounts {
    fn name(&self) -> &'static str {
        "redb (same records)"
    }

    fn load(&self, accounts: &[Account]) {
        for chunk in accounts.chunks(LOAD_BATCH) {
            let tx = self.0.begin_write().unwrap();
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

fn accounts(c: &mut Criterion) {
    let scratch = Scratch::new();
    let db = Tachyon::open(&scratch.0).0;
    let conn = rusqlite::Connection::open(scratch.0.join("sqlite.db")).unwrap();
    conn.execute_batch(&format!(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = FULL;
         PRAGMA cache_size = -{};",
        CACHE_BYTES >> 10
    ))
    .unwrap();
    let stores: [Box<dyn AccountStore>; 4] = [
        Box::new(TachyonView(db.clone())),
        Box::new(TachyonOwned(db)),
        Box::new(SqliteAccounts(conn)),
        Box::new(RedbAccounts(Redb::open(&scratch.0).0)),
    ];
    let mut rows: Vec<Account> = (0..KEYS).map(random_account).collect();
    rows.sort_by_cached_key(|_| rand::random::<u64>());
    // The two tachyon-db stores share a database.
    for store in stores.iter().skip(1) {
        store.load(&rows);
    }

    let keys = 0..KEYS;
    let last_start = KEYS - u64::try_from(SCAN).unwrap();
    run_accounts(c, "record_field", 1, &stores, |store| {
        u64::from(store.age(rand::random_range(keys.clone())))
    });
    run_accounts(c, "record_scan_1000", SCAN, &stores, |store| {
        store.sum_ages(rand::random_range(0..last_start), SCAN)
    });
}

fn run_accounts(
    c: &mut Criterion,
    name: &str,
    elements: usize,
    stores: &[Box<dyn AccountStore>],
    read: impl Fn(&dyn AccountStore) -> u64,
) {
    let mut group = c.benchmark_group(name);
    group.throughput(Throughput::Elements(u64::try_from(elements).unwrap()));
    for store in stores {
        group.bench_function(store.name(), |b| {
            b.iter(|| black_box(read(store.as_ref())));
        });
    }
    group.finish();
}

type Pair = (Vec<u8>, Vec<u8>);

/// An engine holding byte keys and values, to see what storing them costs.
trait DiskUse {
    fn name(&self) -> &'static str;
    fn put(&self, batch: &[Pair]);
    /// Bytes on disk once everything is durable.
    fn file_bytes(&self) -> u64;
    /// Bytes of the file in use, where the engine tells.
    fn live_bytes(&self) -> Option<u64> {
        None
    }
}

struct TachyonSize(Db, PathBuf);

impl DiskUse for TachyonSize {
    fn name(&self) -> &'static str {
        "tachyon-db"
    }

    fn put(&self, batch: &[Pair]) {
        let tx = self.0.begin_write().unwrap();
        let mut table = tx.table::<[u8], [u8]>("kv").unwrap();
        for (key, value) in batch {
            table.insert(key, value).unwrap();
        }
        tx.commit().unwrap();
    }

    fn file_bytes(&self) -> u64 {
        fs::metadata(&self.1).unwrap().len()
    }

    fn live_bytes(&self) -> Option<u64> {
        let stats = self.0.stats().unwrap();
        Some(stats.file_bytes - stats.free_bytes)
    }
}

struct SqliteSize(rusqlite::Connection, PathBuf);

impl DiskUse for SqliteSize {
    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn put(&self, batch: &[Pair]) {
        let tx = self.0.unchecked_transaction().unwrap();
        {
            let mut upsert = tx
                .prepare_cached(
                    "INSERT INTO kv (k, v) VALUES (?1, ?2)
                     ON CONFLICT (k) DO UPDATE SET v = excluded.v",
                )
                .unwrap();
            for (key, value) in batch {
                upsert.execute((key, value)).unwrap();
            }
        }
        tx.commit().unwrap();
    }

    fn file_bytes(&self) -> u64 {
        self.0
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
        fs::metadata(&self.1).unwrap().len()
    }
}

struct RedbSize(redb::Database, PathBuf);

const REDB_KV: TableDefinition<'static, &[u8], &[u8]> = TableDefinition::new("kv");

impl DiskUse for RedbSize {
    fn name(&self) -> &'static str {
        "redb"
    }

    fn put(&self, batch: &[Pair]) {
        let tx = self.0.begin_write().unwrap();
        {
            let mut table = tx.open_table(REDB_KV).unwrap();
            for (key, value) in batch {
                table.insert(key.as_slice(), value.as_slice()).unwrap();
            }
        }
        tx.commit().unwrap();
    }

    fn file_bytes(&self) -> u64 {
        fs::metadata(&self.1).unwrap().len()
    }
}

fn size_engines(dir: &Path) -> [Box<dyn DiskUse>; 3] {
    let tachyon = dir.join("tachyon.db");
    let sqlite = dir.join("sqlite.db");
    let redb = dir.join("redb.db");
    let conn = rusqlite::Connection::open(&sqlite).unwrap();
    conn.execute_batch(&format!(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = FULL;
         PRAGMA cache_size = -{};
         CREATE TABLE kv (k BLOB PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;",
        CACHE_BYTES >> 10
    ))
    .unwrap();
    let mut builder = redb::Database::builder();
    builder.set_cache_size(CACHE_BYTES);
    [
        Box::new(TachyonSize(
            Db::open(&tachyon, Options::default()).unwrap(),
            tachyon,
        )),
        Box::new(SqliteSize(conn, sqlite)),
        Box::new(RedbSize(builder.create(&redb).unwrap(), redb)),
    ]
}

fn random_bytes(len: usize) -> Vec<u8> {
    let mut value = vec![0; len];
    rand::fill(&mut value[..]);
    value
}

fn shuffled(mut rows: Vec<Pair>) -> Vec<Pair> {
    rows.sort_by_cached_key(|_| rand::random::<u64>());
    rows
}

fn u64_rows(n: u64, value_len: usize) -> Vec<Pair> {
    (0..n)
        .map(|k| (k.to_be_bytes().to_vec(), random_bytes(value_len)))
        .collect()
}

/// Random values do not compress, so these measure structure, not luck.
fn size_workloads() -> Vec<(&'static str, Vec<Pair>)> {
    let accounts = (0..KEYS).map(|k| {
        let mut bytes = Vec::new();
        random_account(k).encode(&mut bytes);
        (k.to_be_bytes().to_vec(), bytes)
    });
    let urls = (0..KEYS).map(|k| {
        let key = format!("https://example.org/users/{:08}/profile", k * 7);
        (key.into_bytes(), random_bytes(100))
    });
    vec![
        ("u64 -> 8 B, random order", shuffled(u64_rows(KEYS, 8))),
        ("u64 -> 100 B, random order", shuffled(u64_rows(KEYS, 100))),
        ("u64 -> 100 B, ascending", u64_rows(KEYS, 100)),
        (
            "u64 -> 1.5 KiB, random order",
            shuffled(u64_rows(SMALL_KEYS, 1536)),
        ),
        (
            "u64 -> 3 KiB, random order",
            shuffled(u64_rows(SMALL_KEYS, 3072)),
        ),
        ("url -> 100 B, random order", shuffled(urls.collect())),
        (
            "u64 -> account record, random order",
            shuffled(accounts.collect()),
        ),
    ]
}

fn line(out: &mut impl Write, cells: &[String]) {
    writeln!(out, "| {} |", cells.join(" | ")).unwrap();
}

fn mib(bytes: u64) -> String {
    let tenths = (bytes * 10) >> 20;
    let whole = tenths.checked_div(10).unwrap();
    format!("{whole}.{} MiB", tenths - whole * 10)
}

/// Hundredths of a byte per row, printed with two decimals.
fn per_row(bytes: u64, rows: u64) -> String {
    let hundredths = (bytes * 100).checked_div(rows).unwrap();
    let whole = hundredths.checked_div(100).unwrap();
    format!("{whole}.{:02}", hundredths - whole * 100)
}

/// Disk space per workload: what each file weighs after a batched load, how
/// much of that is live, and the file after rewriting every row once more
/// in small transactions. For tachyon-db also what a compacting copy of the
/// file takes.
fn report_sizes() {
    let mut out = std::io::stdout().lock();
    writeln!(out, "\n## Size on disk\n").unwrap();
    line(
        &mut out,
        &[
            "workload",
            "raw",
            "engine",
            "file",
            "live",
            "bytes/row",
            "after rewrite",
        ]
        .map(str::to_owned),
    );
    line(&mut out, &["---"; 7].map(str::to_owned));
    for (name, rows) in size_workloads() {
        let count = u64::try_from(rows.len()).unwrap();
        let raw: u64 = rows
            .iter()
            .map(|(k, v)| u64::try_from(k.len() + v.len()).unwrap())
            .sum();
        let scratch = Scratch::new();
        for engine in size_engines(&scratch.0) {
            for chunk in rows.chunks(LOAD_BATCH) {
                engine.put(chunk);
            }
            let loaded = engine.file_bytes();
            let live = engine.live_bytes();
            for chunk in shuffled(rows.clone()).chunks(BATCH) {
                engine.put(chunk);
            }
            let rewritten = engine.file_bytes();
            line(
                &mut out,
                &[
                    name.to_owned(),
                    mib(raw),
                    engine.name().to_owned(),
                    mib(loaded),
                    live.map_or_else(|| "-".to_owned(), mib),
                    per_row(loaded, count),
                    mib(rewritten),
                ],
            );
        }
        let compact = scratch.0.join("compact.db");
        let source = Db::open(scratch.0.join("copy-source.db"), Options::default());
        let source = source.unwrap();
        for chunk in rows.chunks(LOAD_BATCH) {
            TachyonSize(source.clone(), PathBuf::new()).put(chunk);
        }
        let target = Db::open(&compact, Options::default()).unwrap();
        source.copy_to(&target).unwrap();
        let bytes = fs::metadata(&compact).unwrap().len();
        line(
            &mut out,
            &[
                name.to_owned(),
                mib(raw),
                "tachyon-db, after `copy_to`".to_owned(),
                mib(bytes),
                mib(bytes),
                per_row(bytes, count),
                "-".to_owned(),
            ],
        );
    }
    writeln!(out).unwrap();
}

/// A directory for the database files, removed afterwards.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let name = format!("tachyon-bench-{:x}", rand::random::<u64>());
        let dir = std::env::temp_dir().join(name);
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).ok();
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

criterion_group!(benches, compare, accounts);

fn main() {
    // `cargo bench` passes `--bench`; anything else selects benchmarks.
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().all(|arg| arg == "--bench" || arg == "size") {
        report_sizes();
    }
    benches();
    Criterion::default().configure_from_args().final_summary();
}
