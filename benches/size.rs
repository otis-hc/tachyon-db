//! Disk space per workload, printed as a Markdown table: what each file
//! weighs after a batched load, how much of that is live, and the file after
//! every row is rewritten in small transactions. For tachyon-db, also what each
//! `Protection` costs, and what a packed copy and a backup of the file take.
//!
//! Values are random, so they measure the engines' structures rather than
//! how well something compresses.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    reason = "benches report setup failure by panicking"
)]

#[path = "common/account.rs"]
mod account;
mod common;

use account::random_account;
use common::{
    BATCH, KEYS, LARGE_VALUE_KEYS, LOAD_BATCH, Scratch, open_redb, open_sqlite, open_tachyon,
    options, should_run, shuffled,
};
use redb::TableDefinition;
use std::fs;
use std::io::Write;
use std::path::PathBuf;
use tachyon_db::{BackupMode, Db, Options, Protection, Value};

type Pair = (Vec<u8>, Vec<u8>);

const REDB_KV: TableDefinition<'static, &[u8], &[u8]> = TableDefinition::new("kv");

trait DiskUse {
    fn name(&self) -> &'static str;
    fn put(&self, batch: &[Pair]);
    /// Bytes on disk once everything is durable.
    fn file_bytes(&self) -> u64;
    /// Bytes of the file in use, for an engine that reports them.
    fn live_bytes(&self) -> Option<u64> {
        None
    }
}

struct Tachyon {
    db: Db,
    path: PathBuf,
    name: &'static str,
}

impl Tachyon {
    fn open(path: PathBuf) -> Self {
        let db = open_tachyon(&path);
        Self {
            db,
            path,
            name: "Tachyon",
        }
    }

    fn protected(path: PathBuf, protection: Protection, name: &'static str) -> Self {
        let db = Db::open(&path, options(protection)).unwrap();
        Self { db, path, name }
    }
}

impl DiskUse for Tachyon {
    fn name(&self) -> &'static str {
        self.name
    }

    fn put(&self, batch: &[Pair]) {
        let tx = self.db.begin_write().unwrap();
        let mut table = tx.table::<[u8], [u8]>("kv").unwrap();
        for (key, value) in batch {
            table.insert(key, value).unwrap();
        }
        tx.commit().unwrap();
    }

    fn file_bytes(&self) -> u64 {
        fs::metadata(&self.path).unwrap().len()
    }

    fn live_bytes(&self) -> Option<u64> {
        let stats = self.db.stats().unwrap();
        Some(stats.file_bytes - stats.free_bytes)
    }
}

struct Sqlite(rusqlite::Connection, PathBuf);

impl Sqlite {
    fn open(path: PathBuf) -> Self {
        let conn = open_sqlite(&path);
        conn.execute_batch("CREATE TABLE kv (k BLOB PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;")
            .unwrap();
        Self(conn, path)
    }
}

impl DiskUse for Sqlite {
    fn name(&self) -> &'static str {
        "Sqlite"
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

struct Redb(redb::Database, PathBuf);

impl Redb {
    fn open(path: PathBuf) -> Self {
        Self(open_redb(&path), path)
    }
}

impl DiskUse for Redb {
    fn name(&self) -> &'static str {
        "Redb"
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

/// The engines `BENCH_TARGET` selects.
fn engines(scratch: &Scratch) -> Vec<Box<dyn DiskUse>> {
    let mut engines: Vec<Box<dyn DiskUse>> = Vec::new();
    if should_run("tachyon") {
        engines.push(Box::new(Tachyon::open(scratch.file("tachyon.db"))));
        engines.push(Box::new(Tachyon::protected(
            scratch.file("tachyon-ecc.db"),
            Protection::Ecc,
            "Tachyon, `Protection::Ecc`",
        )));
        engines.push(Box::new(Tachyon::protected(
            scratch.file("tachyon-mirror.db"),
            Protection::Mirror,
            "Tachyon, `Protection::Mirror`",
        )));
    }
    if should_run("sqlite") {
        engines.push(Box::new(Sqlite::open(scratch.file("sqlite.db"))));
    }
    if should_run("redb") {
        engines.push(Box::new(Redb::open(scratch.file("redb.db"))));
    }
    engines
}

fn random_bytes(len: usize) -> Vec<u8> {
    let mut value = vec![0; len];
    rand::fill(&mut value[..]);
    value
}

fn u64_rows(count: u64, value_len: usize) -> Vec<Pair> {
    (0..count)
        .map(|k| (k.to_be_bytes().to_vec(), random_bytes(value_len)))
        .collect()
}

fn workloads() -> Vec<(&'static str, Vec<Pair>)> {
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
            shuffled(u64_rows(LARGE_VALUE_KEYS, 1536)),
        ),
        (
            "u64 -> 3 KiB, random order",
            shuffled(u64_rows(LARGE_VALUE_KEYS, 3072)),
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

fn per_row(bytes: u64, rows: u64) -> String {
    let hundredths = (bytes * 100).checked_div(rows).unwrap();
    let whole = hundredths.checked_div(100).unwrap();
    format!("{whole}.{:02}", hundredths - whole * 100)
}

/// What `Db::copy_to` and `Db::backup` make of a table loaded with `rows`.
fn copies(scratch: &Scratch, rows: &[Pair]) -> [(&'static str, u64); 2] {
    let source = Tachyon::open(scratch.file("copy-source.db"));
    for chunk in rows.chunks(LOAD_BATCH) {
        source.put(chunk);
    }
    let packed = scratch.file("packed.db");
    let target = Db::open(&packed, Options::default()).unwrap();
    source.db.copy_to(&target).unwrap();
    let mut backup = Vec::new();
    source.db.backup(&mut backup, BackupMode::AsStored).unwrap();
    [
        (
            "Tachyon, after `copy_to`",
            fs::metadata(&packed).unwrap().len(),
        ),
        ("Tachyon, `backup`", u64::try_from(backup.len()).unwrap()),
    ]
}

fn main() {
    let mut out = std::io::stdout().lock();
    let header = [
        "workload",
        "raw",
        "engine",
        "file",
        "live",
        "bytes/row",
        "after rewrite",
    ];
    line(&mut out, &header.map(str::to_owned));
    line(&mut out, &["---"; 7].map(str::to_owned));

    for (name, rows) in workloads() {
        let count = u64::try_from(rows.len()).unwrap();
        let raw: u64 = rows
            .iter()
            .map(|(k, v)| u64::try_from(k.len() + v.len()).unwrap())
            .sum();
        let scratch = Scratch::new();
        for engine in engines(&scratch) {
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
        if should_run("tachyon") {
            for (copy, bytes) in copies(&scratch, &rows) {
                line(
                    &mut out,
                    &[
                        name.to_owned(),
                        mib(raw),
                        copy.to_owned(),
                        mib(bytes),
                        mib(bytes),
                        per_row(bytes, count),
                        "-".to_owned(),
                    ],
                );
            }
        }
    }
}
