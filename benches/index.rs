//! Secondary indexes against SQLite's: loading a table with two indexes, rows
//! by an equal index key, a newest-first page of one author's rows, and the
//! file each engine ends up with.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    reason = "benches report setup failure by panicking"
)]

mod common;

use std::{fs, hint::black_box, io::Write, path::Path};

use common::should_run;
use common::{Group, KEYS, LOAD_BATCH, Scratch, elements, group, open_sqlite, open_tachyon};
use criterion::{Criterion, criterion_group, criterion_main};
use tachyon_db::{Db, Index, IndexedDef, TableDef, record};

const AUTHORS: u64 = 1000;
const PAGE_ROWS: usize = 50;

record! {
    /// An issue: who filed it, when it last changed, and its title.
    pub(crate) struct Issue => IssueRef {
        pub(crate) author: u64,
        pub(crate) updated: u64,
        pub(crate) title: String,
    }
}

const BY_AUTHOR: Index<Issue, u64> = Index::new("by_author", |i| i.author);
const BY_AUTHOR_UPDATED: Index<Issue, (u64, u64)> =
    Index::new("by_author_updated", |i| (i.author, i.updated));
const ISSUES: IndexedDef<u64, Issue> =
    IndexedDef::new(TableDef::new("issues"), &[&BY_AUTHOR, &BY_AUTHOR_UPDATED]);

fn random_issue() -> Issue {
    let title_len = rand::random_range(20..100);
    Issue {
        author: rand::random_range(0..AUTHORS),
        updated: rand::random(),
        title: (0..title_len)
            .map(|_| rand::random_range('a'..='z'))
            .collect(),
    }
}

/// Counts a row read; used as a fold, so the row isn't optimized away.
fn read<T, E: std::fmt::Debug>(count: usize, row: Result<T, E>) -> usize {
    black_box(row.unwrap());
    count + 1
}

/// SQLite integers are signed; the bits are what's compared.
const fn signed(n: u64) -> i64 {
    i64::from_ne_bytes(n.to_ne_bytes())
}

trait Engine {
    fn name(&self) -> &'static str;
    fn load(&self, rows: &[(u64, Issue)]);
    /// Reads every row of `author` and returns how many there were.
    fn by_author(&self, author: u64) -> usize;
    /// Reads the newest page of `author`'s rows and returns its length.
    fn newest(&self, author: u64) -> usize;
    /// The file once everything is durable, and how much of it is live.
    fn size(&self) -> String;
}

struct Tachyon(Db);

impl Engine for Tachyon {
    fn name(&self) -> &'static str {
        "Tachyon"
    }

    fn load(&self, rows: &[(u64, Issue)]) {
        for batch in rows.chunks(LOAD_BATCH) {
            let tx = self.0.begin_write().unwrap();
            let mut issues = tx.indexed(ISSUES).unwrap();
            for (id, issue) in batch {
                issues.insert(id, issue).unwrap();
            }
            drop(issues);
            tx.commit().unwrap();
        }
    }

    fn by_author(&self, author: u64) -> usize {
        let rx = self.0.begin_read();
        let issues = rx.indexed(ISSUES).unwrap();
        issues.eq(&BY_AUTHOR, author).fold(0, read)
    }

    fn newest(&self, author: u64) -> usize {
        let rx = self.0.begin_read();
        let issues = rx.indexed(ISSUES).unwrap();
        issues
            .by(&BY_AUTHOR_UPDATED, (author, 0)..=(author, u64::MAX))
            .rev()
            .take(PAGE_ROWS)
            .fold(0, read)
    }

    fn size(&self) -> String {
        let stats = self.0.stats().unwrap();
        let live = stats.file_bytes - stats.free_bytes;
        format!(
            "file {} KiB, live {} KiB",
            stats.file_bytes >> 10,
            live >> 10
        )
    }
}

struct Sqlite(rusqlite::Connection, std::path::PathBuf);

impl Sqlite {
    fn open(path: &Path) -> Self {
        let conn = open_sqlite(path);
        conn.execute_batch(
            "CREATE TABLE issues (id INTEGER PRIMARY KEY, author INTEGER NOT NULL,
                                  updated INTEGER NOT NULL, title TEXT NOT NULL);
             CREATE INDEX by_author ON issues (author);
             CREATE INDEX by_author_updated ON issues (author, updated);",
        )
        .unwrap();
        Self(conn, path.to_owned())
    }
}

impl Engine for Sqlite {
    fn name(&self) -> &'static str {
        "Sqlite"
    }

    fn load(&self, rows: &[(u64, Issue)]) {
        for batch in rows.chunks(LOAD_BATCH) {
            let tx = self.0.unchecked_transaction().unwrap();
            {
                let mut insert = tx
                    .prepare_cached("INSERT OR REPLACE INTO issues VALUES (?1, ?2, ?3, ?4)")
                    .unwrap();
                for (id, issue) in batch {
                    let row = (
                        signed(*id),
                        signed(issue.author),
                        signed(issue.updated),
                        &issue.title,
                    );
                    insert.execute(row).unwrap();
                }
            }
            tx.commit().unwrap();
        }
    }

    fn by_author(&self, author: u64) -> usize {
        let mut query = self
            .0
            .prepare_cached("SELECT * FROM issues INDEXED BY by_author WHERE author = ?1")
            .unwrap();
        let rows = query
            .query_map([signed(author)], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .unwrap();
        rows.fold(0, read)
    }

    fn newest(&self, author: u64) -> usize {
        let mut query = self
            .0
            .prepare_cached("SELECT * FROM issues WHERE author = ?1 ORDER BY updated DESC LIMIT ?2")
            .unwrap();
        let rows = query
            .query_map((signed(author), i64::try_from(PAGE_ROWS).unwrap()), |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .unwrap();
        rows.fold(0, read)
    }

    fn size(&self) -> String {
        self.0
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
        format!("file {} KiB", fs::metadata(&self.1).unwrap().len() >> 10)
    }
}

fn run(group: &mut Group<'_>, engine: &dyn Engine, rows: &[(u64, Issue)]) {
    let name = engine.name();
    let started = std::time::Instant::now();
    engine.load(rows);
    let mut out = std::io::stdout().lock();
    writeln!(
        out,
        "{name}: loaded {} indexed rows in {:?}, {}",
        rows.len(),
        started.elapsed(),
        engine.size()
    )
    .unwrap();

    group.throughput(elements(1));
    group.bench_function(format!("Eq/{name}"), |b| {
        b.iter(|| engine.by_author(rand::random_range(0..AUTHORS)));
    });
    group.bench_function(format!("Newest-Page/{name}"), |b| {
        b.iter(|| engine.newest(rand::random_range(0..AUTHORS)));
    });
}

fn bench(c: &mut Criterion) {
    let mut group = group(c, "Index");
    let scratch = Scratch::new();
    let rows: Vec<(u64, Issue)> = (0..KEYS).map(|id| (id, random_issue())).collect();

    if should_run("tachyon") {
        let path = scratch.file("tachyon.db");
        run(&mut group, &Tachyon(open_tachyon(&path)), &rows);
    }
    if should_run("sqlite") {
        let path = scratch.file("sqlite.db");
        run(&mut group, &Sqlite::open(&path), &rows);
    }
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
