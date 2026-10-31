# Tachyon DB

An embedded, single-file key-value store in pure Rust: a copy-on-write
B+tree with typed tables, snapshot readers that never block, blobs of any
size streamed in constant memory, and one fsync per commit.

**Status: early, unaudited, file format not frozen.**

```rust
use std::io::Write;
use tachyon_db::{Db, Options};

let db = Db::open("app.db", Options::default())?;

let tx = db.begin_write()?;
tx.table::<str, u64>("counters")?.insert("visits", 1)?;
let mut avatars = tx.table::<u64, [u8]>("avatars")?;
let mut w = avatars.writer(user_id)?;
std::io::copy(&mut file, &mut w)?;
w.finish()?;
tx.commit()?;

let rx = db.begin_read();
let visits = rx.table::<str, u64>("counters")?.get("visits")?;
for entry in rx.table::<u64, [u8]>("posts")?.range(100u64..200).rev() {
    let (id, post) = entry?;
}
```

Keys are integers, `bool`, strings, byte strings, or tuples of these, such
as `(u64, String)`; tuple keys sort element by element. Several tables can
be open at once in a write transaction, e.g. to build an index while
iterating its source:

```rust
let tx = db.begin_write()?;
let users = tx.table::<u64, str>("users")?;
let mut by_name = tx.table::<(String, u64), ()>("users_by_name")?;
for entry in &users {
    let (id, name) = entry?;
    by_name.insert((name, id), ())?;
}
tx.commit()?;
```

Write tables also have `remove_range`, `retain`, `pop_first` and
`pop_last`.

## Features

| Feature | Default | What |
|---|---|---|
| `uring` | yes | io_uring for commit writes on Linux; falls back to `std` I/O when the kernel refuses it (seccomp on Android, Docker) |
| `tokio` | no | `AsyncDb`: transactions on tokio's blocking pool |

Without `uring` the crate contains no `unsafe` code.

## How it stays consistent

- Committed pages are never modified. A write transaction copies the pages
  it changes to free pages; readers keep reading the old ones.
- Every pointer carries the CRC32C (RFC 3720) of the page it points to and
  the transaction that wrote it. A commit writes all its pages and the meta
  slot in one unordered batch, then syncs once.
- Blobs carry their own CRC32C and the transaction that wrote them, so
  they share the commit's single sync.
- On open, the newer of the two meta slots is used only if every page and
  blob written since the last durable commit verifies; otherwise the older
  slot, which is durable, is used.
- The free list is stored as a snapshot plus each commit's changes, so a
  commit writes what it changed rather than the whole list.
- Pages freed by a transaction are reused only after every reader has
  moved past it and it is durable.

## Development

```sh
scripts/check.sh   # fmt, clippy (all feature sets, Android, iOS, Windows), tests
scripts/miri.sh    # the engine under Miri
```

## Benchmarks

`cargo bench --bench compare` runs the same workloads on tachyon-db,
SQLite (WAL, `synchronous = FULL`) and redb: point reads, 1000-entry range
scans, 1000-row write transactions and single-row commits, over 100,000
`u64 -> [u8; 100]` entries in the system temp directory. Every engine
fsyncs each commit and gets a 16 MiB cache.
