//! Workload sizes, engine selection, Criterion settings and scratch files
//! shared by every bench.

#![allow(dead_code, reason = "each bench uses a subset")]

use std::fs;
use std::path::{Path, PathBuf};

use criterion::measurement::WallTime;
use criterion::{BenchmarkGroup, Criterion, Throughput};
use tachyon_db::{Db, Options, Protection};

pub(crate) type Group<'a> = BenchmarkGroup<'a, WallTime>;

/// Rows in every table, unless a workload says otherwise.
pub(crate) const KEYS: u64 = 100_000;
/// Rows of the workloads whose values are too large to need `KEYS` of them.
pub(crate) const LARGE_VALUE_KEYS: u64 = 20_000;
pub(crate) const VALUE_LEN: usize = 100;
/// The same page cache for every engine.
pub(crate) const CACHE_BYTES: usize = 16 << 20;
/// Entries read by one scan.
pub(crate) const SCAN: usize = 1000;
/// Rows written by one batched transaction.
pub(crate) const BATCH: usize = 1000;
/// Rows per transaction while loading a table.
pub(crate) const LOAD_BATCH: usize = 10_000;

/// Length of the blob streamed by one blob workload.
pub(crate) const BLOB_LEN: usize = 1 << 20;
/// `Options::default().page_size`.
pub(crate) const PAGE: usize = 4096;
pub(crate) const PROTECTIONS: [Protection; 3] =
    [Protection::None, Protection::Ecc, Protection::Mirror];

/// Whether `BENCH_TARGET` (comma-separated, default `tachyon`) selects
/// `engine`: `tachyon`, `sqlite`, `redb`, `cluster` (reads) or `all`.
pub(crate) fn should_run(engine: &str) -> bool {
    let var = std::env::var("BENCH_TARGET").unwrap_or_else(|_| "tachyon".to_owned());
    var.split(',')
        .map(str::trim)
        .any(|t| t.eq_ignore_ascii_case("all") || t.eq_ignore_ascii_case(engine))
}

pub(crate) fn group<'a>(c: &'a mut Criterion, name: &str) -> Group<'a> {
    let mut group = c.benchmark_group(name);
    group
        .noise_threshold(0.05)
        .confidence_level(0.99)
        .significance_level(0.01);
    group
}

pub(crate) fn elements(count: usize) -> Throughput {
    Throughput::Elements(count.try_into().unwrap())
}

pub(crate) fn bytes(count: usize) -> Throughput {
    Throughput::Bytes(count.try_into().unwrap())
}

/// `rows` in random order, as a bulk load would arrive.
pub(crate) fn shuffled<T>(mut rows: Vec<T>) -> Vec<T> {
    rows.sort_by_cached_key(|_| rand::random::<u64>());
    rows
}

pub(crate) fn options(protection: Protection) -> Options {
    Options {
        cache_bytes: CACHE_BYTES,
        protection,
        ..Options::default()
    }
}

pub(crate) fn open_tachyon(path: &Path) -> Db {
    Db::open(path, options(Protection::default())).unwrap()
}

/// WAL with `synchronous = FULL`: an fsync per commit, like the other engines.
pub(crate) fn open_sqlite(path: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(&format!(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = FULL;
         PRAGMA cache_size = -{};",
        CACHE_BYTES >> 10
    ))
    .unwrap();
    conn
}

pub(crate) fn open_redb(path: &Path) -> redb::Database {
    let mut builder = redb::Database::builder();
    builder.set_cache_size(CACHE_BYTES);
    builder.create(path).unwrap()
}

/// A directory for database files, removed when dropped.
pub(crate) struct Scratch(PathBuf);

impl Scratch {
    pub(crate) fn new() -> Self {
        let name = format!("tachyon-bench-{:x}", rand::random::<u64>());
        let dir = std::env::temp_dir().join(name);
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    pub(crate) fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).ok();
    }
}
