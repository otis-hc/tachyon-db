# Tachyon DB

An embedded, single-file key-value store in pure Rust: a copy-on-write
B+tree with typed tables, structures read in place without allocating,
compact leaves, snapshot readers that never block, blobs of any size
streamed in constant memory, and one fsync per commit.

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

Write tables also have `extend`, `remove_range`, `retain`, `pop_first` and
`pop_last`.

## Structures

`record!` declares a struct or enum and a view that reads it in place:

```rust
use tachyon_db::{Db, Options, TableDef, record};

record! {
    #[derive(Debug)]
    pub struct User => UserRef {
        pub id: u64,
        pub name: String,
        pub tags: Vec<String>,
    }
}

const USERS: TableDef<u64, User> = TableDef::new("users");

let db = Db::open("app.db", Options::default())?;
db.write(|tx| tx.open(USERS)?.insert(user.id, &user))?;

let rx = db.begin_read();
let users = rx.open(USERS)?;
if let Some(entry) = users.get_ref(7)? {  // no allocation
    let user = entry.value()?;            // UserRef<'_>
    println!("{} {}", user.id(), user.name()?);
}
for entry in users.range(100u64..200).refs() {
    let entry = entry?;
    println!("{}", entry.value()?.name()?);
}
```

`get_ref` and `range(..).refs()` work on every value type, handing out
`&str` and `&[u8]` from the cached page; `get` and plain iteration decode
owned values. A `Ref` keeps its page alive by itself. Only values too large
for a leaf (over half a page) are read into memory.

Records take the idea of `rkyv`, a flat buffer read through relative offsets,
without its `unsafe`: fields are decoded by safe code, so nothing needs
alignment or padding, and each field is checked as it is read, so reading one
field of a large record costs the same as of a small one. Fixed fields sit at
constant offsets, the last variable field needs no offset, and offsets are as
wide as the record's length needs: a `{ id: u64, name: String }` costs its
8 bytes plus the name. See [`src/record.rs`](src/record.rs) for the encoding.
A record's name and fields are stored with its tables, so opening one after
changing them fails with `TypeMismatch` instead of misreading data.

## Features

| Feature | Default | What |
|---|---|---|
| `uring` | yes | io_uring for commit writes on Linux; falls back to `std` I/O when the kernel refuses it (seccomp on Android, Docker) |
| `tokio` | no | `AsyncDb`: transactions on tokio's blocking pool |

Without `uring` the crate contains no `unsafe` code.

## Disk space

Leaves store their keys' common prefix once and lengths as varints, and an
overfull leaf shares with a sibling, or splits two leaves into three, before
adding a half-empty page. Ascending keys fill pages completely.

A commit copies what it changes before freeing the old pages, so a file
also holds up to the size of its largest transaction in free pages, which
later commits reuse. `Db::stats` reports them. To load a lot of data small,
insert it in key order or in one transaction; to shrink a file, `Db::copy_to`
writes a packed copy into an empty database.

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
SQLite (WAL, `synchronous = FULL`) and redb, with every engine fsyncing each
commit on a 16 MiB cache: point reads, 1000-entry range scans, 1000-row write
transactions and single-row commits over 100,000 `u64 -> [u8; 100]` entries,
then reading one field of a structure, then disk space. The space report alone
is `cargo bench --bench compare -- size`.

One run on a 4-core VM (reads are in place for tachyon-db and redb):

| | tachyon-db | SQLite | redb |
|---|---|---|---|
| `get` | 0.55-0.60 us | 2.9 us | 0.92 us |
| `scan_1000` | 53 us | 125 us | 85 us |
| 1 field of a record | 0.53 us | 2.7 us | 0.83 us |
| 1 field over 1000 records | 66 us | 93 us | 84 us |
| 1000-row commit | 21 ms | 27-37 ms | 19-65 ms |
| 1-row commit | 3.9 ms | 7-9 ms | 3.6-4.7 ms |

The redb record rows store tachyon-db's own record bytes, so they compare the
engines; SQLite stores real columns.

MiB on disk for 100,000 rows (20,000 for the KiB rows) of incompressible
values, loaded in commits of 10,000 rows. Random order is the worst case for
copy-on-write, each commit rewriting almost every leaf:

| Workload | Raw | tachyon-db | of which live | packed by `copy_to` | SQLite | redb |
|---|---|---|---|---|---|---|
| `u64 -> 8 B`, random | 1.5 | 2.7 | 1.4 | 1.1 | 2.3 | 16.0 |
| `u64 -> 100 B`, random | 10.2 | 23.1 | 12.2 | 10.2 | 12.6 | 64.2 |
| `u64 -> 100 B`, ascending | 10.2 | 10.2 | 10.2 | 10.2 | 12.6 | 32.1 |
| `u64 -> 1.5 KiB`, random | 29.4 | 65.5 | 45.2 | 39.6 | 89.4 | 128.5 |
| `u64 -> 3 KiB`, random | 58.7 | 79.4 | 79.0 | 78.8 | 89.4 | 128.5 |
| long URL keys `-> 100 B`, random | 13.5 | 25.9 | 13.8 | 11.4 | 16.4 | 64.2 |
| `u64 ->` 76 B record, random | 7.4 | 16.7 | 8.8 | 7.2 | 9.2 | 32.1 |
