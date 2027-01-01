# Tachyon DB

[![docs.rs](https://img.shields.io/docsrs/tachyon-db)](https://docs.rs/tachyon-db)
[![MSRV](https://img.shields.io/crates/msrv/tachyon-db)](https://crates.io/crates/tachyon-db)
[![License](https://img.shields.io/crates/l/tachyon-db)](https://crates.io/crates/tachyon-db)

> [!CAUTION]
> Nobody independent has audited this code yet, and while it's on 0.x any
> release may break the API.

An embedded key-value store in pure Rust. A database is one file holding typed
tables in a copy-on-write B+tree, with one writer, any number of readers that
never wait, and at most one fsync per commit, which threads committing at once
share.

```rust,no_run
use std::fs::File;
use std::io;
use tachyon_db::{Db, Options};

fn main() -> tachyon_db::Result<()> {
    let db = Db::open("app.db", Options::default())?;

    let tx = db.begin_write()?;
    tx.table::<str, u64>("counters")?.insert("visits", 1)?;
    tx.table::<u64, str>("posts")?.insert(150, "Hello")?;

    // A blob of any size, streamed in constant memory.
    let mut avatars = tx.table::<u64, [u8]>("avatars")?;
    let mut writer = avatars.writer(7)?;
    io::copy(&mut File::open("avatar.png")?, &mut writer)?;
    writer.finish()?;
    tx.commit()?;

    let rx = db.begin_read();
    let visits = rx.table::<str, u64>("counters")?.get("visits")?;
    println!("{visits:?}");

    let posts = rx.table::<u64, str>("posts")?;
    for entry in posts.range(100u64..200).rev() {
        let (id, post) = entry?;
        println!("{id}: {post}");
    }
    Ok(())
}
```

## Why use it

It's for programs that want storage inside the process, looked up by key, with
Rust types rather than SQL. Declared [indexes](#indexes) cover lookups by
other fields, filtered and in order. If you need ad hoc queries, joins or other
tools reading the file, use SQLite.

Reads don't have to copy anything. `get_ref` and `range(..).refs()` hand out
`&str` and `&[u8]` straight from the cached page, and [records](#records) go
further, reading one field of a stored structure without decoding the others.

Files stay small for a copy-on-write store. A leaf keeps its keys' common prefix
once and stores lengths as varints, and an overfull leaf shares with a sibling
before it splits. Ascending keys fill pages completely.

The crate itself has no `unsafe`, which `lib.rs` forbids. Unless you turn on a
feature, its one dependency is [`crc-turbo-rs`](https://crates.io/crates/crc-turbo-rs)
for SIMD checksums, which keeps its `unsafe` to CPU feature detection and vector
loads in `cpu-dispatch`. Crash recovery is tested by cutting the power on
a simulated disk, where each unsynced write survives whole, torn or not at all,
then flipping bits in every page, and by killing a real process mid-commit. The
same tests run against encrypted files. On ext4 and XFS, root-only tests record
every write and flush the kernel sends a disk with `dm-log-writes`, then rebuild
the disk a power cut at each flush could leave, unflushed writes dropped or torn,
and fail a live database's writes with `dm-flakey` and a full disk. These model
a disk that honours flushes; one that lies about them can't be tested in software.

## Tables

Keys are integers, `bool`, strings, byte strings, or tuples of these, such as
`(u64, String)`. Tuple keys sort element by element. Any number of tables can
be open in a write transaction, for instance to fill one while iterating
another:

```rust
use tachyon_db::{Db, Options};

fn main() -> tachyon_db::Result<()> {
    let db = Db::in_memory(Options::default())?;

    let tx = db.begin_write()?;
    let mut users = tx.table::<u64, str>("users")?;
    users.insert(7, "Ada")?;

    let mut by_name = tx.table::<(String, u64), ()>("users_by_name")?;
    for entry in &users {
        let (id, name) = entry?;
        by_name.insert((name, id), ())?;
    }
    tx.commit()?;
    Ok(())
}
```

Write tables also have `extend`, `remove_range`, `retain`, `pop_first` and
`pop_last`.

## Staging large values

A `writer` streams inside the write transaction, so other commits wait for the
whole upload. `Db::stage` streams outside it instead, on any thread, and a
short transaction attaches the result together with its metadata. The pages are
handed over, not copied:

```rust,no_run
use std::{fs::File, io};
use tachyon_db::{Db, Options};

fn main() -> tachyon_db::Result<()> {
    let db = Db::open("app.db", Options::default())?;

    let mut stager = db.stage()?;
    io::copy(&mut File::open("track.flac")?, &mut stager)?;
    let staged = stager.finish()?;

    let tx = db.begin_write()?;
    tx.table::<u64, u64>("track_sizes")?.insert(1, staged.len())?;
    tx.table::<u64, [u8]>("audio")?.attach(1, staged)?;
    tx.commit()?;
    Ok(())
}
```

Until attached, staged pages are leased in memory only: dropping the stager or
the `StagedBlob`, rolling back the attaching transaction, or a crash frees them.

## Records

`record!` declares a struct or enum, and a view that reads it in place:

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

fn main() -> tachyon_db::Result<()> {
    let db = Db::in_memory(Options::default())?;
    let user = User {
        id: 7,
        name: "Ada".to_owned(),
        tags: vec!["admin".to_owned()],
    };
    db.write(|tx| tx.open(USERS)?.insert(user.id, &user))?;

    let rx = db.begin_read();
    let users = rx.open(USERS)?;

    // No allocation: `view` is a `UserRef<'_>` over the cached page.
    if let Some(entry) = users.get_ref(7)? {
        let view = entry.value()?;
        println!("{} {}", view.id(), view.name()?);
    }
    for entry in users.range(0u64..100).refs() {
        println!("{}", entry?.value()?.name()?);
    }
    Ok(())
}
```

Records take the idea of `rkyv`, a flat buffer read through relative offsets,
without its `unsafe`. Fields are decoded by safe code, so nothing needs alignment
or padding. A view decodes only the fields you ask for, but `Ref::value()`
first loads the entire encoded record.

For a music table with a `String` title and a `Vec<u8>` audio file in the same
`record!` struct, use `Table::field_reader` to read just the title or stream
the audio. The reader checks the pages it reads and seeks relative to the
start of the field.

```rust
use std::io::{Read, Seek, SeekFrom};
use tachyon_db::{Db, Result, record};

record! {
    pub struct Track => TrackRef {
        pub title: String,
        pub audio: Vec<u8>,
    }
}

fn preview(db: &Db, id: u64, offset: u64, out: &mut impl std::io::Write) -> Result<()> {
    let rx = db.begin_read();
    let tracks = rx.table::<u64, Track>("music")?;
    if let Some(mut title) = tracks.field_reader(id, "title")? {
        let mut text = String::new();
        title.read_to_string(&mut text)?;
        println!("{text}");
    }
    if let Some(mut audio) = tracks.field_reader(id, "audio")? {
        audio.seek(SeekFrom::Start(offset))?;
        std::io::copy(&mut audio.take(65_536), out)?;
    }
    Ok(())
}
```

Inserting or replacing a struct still encodes the whole row. For streaming
uploads or frequent tag edits, see [Staging large values](#staging-large-values).
Changing or removing a row of an [indexed](#indexes) table also reads the old row
whole, so keep values of many megabytes in a table of their own, under the same key.

They're also compact. Fixed fields sit at constant offsets, offsets are only as
wide as the record's length needs, and a `{ id: u64, name: String }` costs its
8 bytes plus the name. [`src/record.rs`](https://tee-git.com/hacer-bark/tachyon-db/blob/main/src/record.rs) has the full encoding.

A record's name and fields are stored with its tables, so opening one after
changing them fails with `TypeMismatch` instead of misreading the data, unless
the change is one [Changing tables](#changing-tables) describes.

## Indexes

An index files each row under keys taken from it. Declared once with its
table, every write through `WriteTxn::indexed` keeps it in step, in the same
transaction. One index drives a query and gives its order; `and` keeps the rows
also filed under a key of another, with one lookup each. There's no planner:
drive by the most selective index, or by the one whose order you want.

```rust
use tachyon_db::{Db, Index, IndexedDef, Options, TableDef, record};

record! {
    pub struct Issue => IssueRef {
        pub author: u64,
        pub open: bool,
        pub labels: Vec<u32>,
    }
}

const BY_AUTHOR: Index<Issue, u64> = Index::new("by_author", |issue| issue.author);
const BY_OPEN: Index<Issue, bool> = Index::new("by_open", |issue| issue.open);
const BY_LABEL: Index<Issue, u32> = Index::multi("by_label", |issue| issue.labels.clone());
const ISSUES: IndexedDef<u64, Issue> =
    IndexedDef::new(TableDef::new("issues"), &[&BY_AUTHOR, &BY_OPEN, &BY_LABEL]);

fn main() -> tachyon_db::Result<()> {
    let db = Db::in_memory(Options::default())?;
    db.write(|tx| {
        let mut issues = tx.indexed(ISSUES)?;
        issues.insert(1, Issue { author: 7, open: true, labels: vec![2] })?;
        issues.insert(2, Issue { author: 7, open: false, labels: vec![2, 3] })?;
        issues.insert(3, Issue { author: 9, open: true, labels: vec![] })?;
        Ok(())
    })?;

    // author:7 label:2 is:open
    let rx = db.begin_read();
    let issues = rx.indexed(ISSUES)?;
    let found: Vec<u64> = issues
        .eq(&BY_LABEL, 2)
        .and(&BY_AUTHOR, 7)
        .and(&BY_OPEN, true)
        .keys()
        .collect::<Result<_, _>>()?;
    assert_eq!(found, [1]);
    Ok(())
}
```

Each index is a table of keys only, filed beside its own and hidden from
`list_tables`. An index added to the declaration is built from the rows already
there, and one taken out is deleted, so give an index a new name when its
function changes. Once a table has indexes, plain handles can still read it but
not change it, and neither can an `IndexedMut` opened before another opening
added or dropped one. `IndexedTable::check` checks that every index holds
exactly what the rows call for.

## Changing tables

A record gains optional fields in a `version` block. The first time a table
of unversioned records opens for writing under a versioned declaration, the
database rewrites each row to prepend a version byte. Large values stream
through fixed-size buffers. On the file engine, allow room on disk for a
second copy of the table during this upgrade.

Later versions leave existing rows in place. Fields added after a row was
written read as `None`.

Anything else, such as a field removed or retyped, or a new key type, is a
`WriteTxn::convert`, which moves every row through a function into a table of
the new types. `Db::migrate` runs such steps once each, in order, and records
them in the database, so a program can bring any of its databases up to date as
it starts:

```rust
use tachyon_db::{Db, Migration, Options, TableDef, record};

record! {
    pub struct OldUser as "User" => OldUserRef { pub name: String, pub age: u32 }
}

record! {
    #[derive(Debug)]
    pub struct User => UserRef { pub name: String }
    version 2 { pub email: Option<String> }
}

const OLD_USERS: TableDef<u64, OldUser> = TableDef::new("users");
const USERS: TableDef<u64, User> = TableDef::new("users");

const MIGRATIONS: &[Migration] = &[
    Migration::new("drop ages", |tx| {
        tx.convert(OLD_USERS, USERS, |id, user| {
            Ok(Some((id, User { name: user.name, email: None })))
        })
        .map(drop)
    }),
    Migration::new("rename users to people", |tx| {
        tx.rename_table("users", "people").map(drop)
    }),
];

fn main() -> tachyon_db::Result<()> {
    let db = Db::in_memory(Options::default())?;
    db.write(|tx| {
        let user = OldUser { name: "Ada".to_owned(), age: 36 };
        tx.open(OLD_USERS)?.insert(1, &user).map(drop)
    })?;

    assert_eq!(db.migrate(MIGRATIONS)?, 2);
    assert_eq!(db.migrate(MIGRATIONS)?, 0);
    let ada = db.read(|rx| rx.table::<u64, User>("people")?.get(1))?;
    assert_eq!(ada.map(|user| user.email), Some(None));
    Ok(())
}
```

Each step commits on its own, so a failing step is rolled back and those before
it stay done. Steps are only ever added to the end; once one has run, a list
that changes or drops it fails with `MigrationMismatch`. Readers see the tables
as they were until a step commits, but writers wait, so a step that converts a
large table holds up writes while it runs.

## Encryption

Enable a provider and pass a key. Every page is then encrypted before it leaves
the process, and the file has no recognizable header. Under `Protection::None` all
of it looks random. `Ecc` and `Mirror` store parity over the ciphertext, which
leaves the structure of their pages recognizable, and a mirror has zero-filled holes.

```rust,no_run
use tachyon_db::{Db, Encryption, EncryptionKey, Options, Provider};

fn main() -> tachyon_db::Result<()> {
    // Keep these 32 bytes safe: the file can't be opened without them.
    let key = EncryptionKey::new(rand::random());
    let db = Db::open("app.db", Options {
        encryption: Some(Encryption::new(key, Provider::Glomar)),
        ..Options::default()
    })?;
    Ok(())
}
```

`EncryptionKey::new` takes 32 bytes and uses them as they are, with no stretching.
They must be fully random, such as from a key store or a CSPRNG, and that's your
responsibility: run a password through a memory-hard KDF first. `Db::copy_to` into
a new database encrypts, decrypts or changes the key.

| Cipher | `glomar` | `aws-lc-rs` | `fips` | `rustcrypto` |
|---|:---:|:---:|:---:|:---:|
| `Aes256GcmSiv` (RFC 8452) | ✓ | ✓ | | ✓ |
| `Aes256CtrHmacSha512` | ✓ | ✓ | ✓ | ✓ |

GCM-SIV is the default and the fastest. `Aes256CtrHmacSha512` uses the page's
truncated HMAC-SHA-512 as the IV of AES-256-CTR. It's the only one
`fips` offers, as GCM-SIV isn't an approved service of that module.
Its primitives are approved, but the composition itself isn't a validated mode.

All providers write the same bytes, so a file opens under any provider that has
its cipher, which the file records.

This goes further than a per-page MAC, as in SQLCipher:

- **Pointers carry the page's tag**, so tags form a Merkle tree rooted at the
  meta page. Putting an old, genuine version of a page back in its place is
  detected, and encryption costs no space in pages.
- **There are no stored nonces.** All ciphers are SIV, where the tag is the IV.
  A crash rolls back a transaction and reuses its id for different data, which
  would be fatal to confidentiality with counter-based GCM and is harmless here.
- **There's a key per commit, per blob and per meta write**, derived with HKDF,
  so no key nears the amount its cipher may seal over a file's lifetime.
- **Blobs are authenticated page by page**, so a seek in `BlobReader` still
  returns only authentic bytes.

> [!WARNING]
> Some things are out of reach:
>
> - **Rollback of the whole file.** Restoring an entire older copy gives a valid
>   older database, and nothing inside a file can tell. Damaging the newest
>   commit likewise falls back to the previous one, as a crash would, which
>   `Db::recovery` reports.
> - **Memory.** Keys and cached pages are plaintext in RAM. Keys, nodes and blob
>   buffers are wiped when dropped, on a best-effort basis: values you read are
>   yours to wipe, short-lived key copies aren't covered, and swap and core dumps
>   are the operating system's to protect.
> - **File metadata.** Someone watching the file can see its size and which pages
>   change when. Freed pages keep their old ciphertext until they're reused.

## Backups

A backup is a consistent snapshot, taken while writers keep committing. It goes to
a file or to any `io::Write`, in constant memory. Taking one checks every page
first, so damage fails the backup rather than reaching it, and restoring verifies
all of it again.

```rust,no_run
use std::{fs::File, net::TcpStream};
use tachyon_db::{BackupMode, Db, Options};

fn main() -> tachyon_db::Result<()> {
    let db = Db::open("app.db", Options::default())?;

    db.backup_to("app.db.bak", BackupMode::AsStored)?;
    db.backup(TcpStream::connect("10.0.0.2:9000")?, BackupMode::AsStored)?;

    let restored = Db::restore(File::open("app.db.bak")?, "new.db", Options::default())?;
    Ok(())
}
```

`BackupMode::AsStored` copies pages as stored, so an encrypted database stays
encrypted under the same key and is never decrypted on the way out. Restoring needs
that key. Free pages are zeroed, so deleted rows don't travel with the backup, and
`backup_to` leaves them as holes, which take no disk space.
`BackupMode::Plaintext` is the opt-in for a decrypted copy that opens without a key.

Changing the key of a database doesn't touch earlier backups: they still open under
the old key.

## Many writers

> [!WARNING]
> The `cluster` engine is new and experimental: it has less testing behind it
> than the single-file engine, and its on-disk format may still change.

With the `cluster` feature, a database can also live in a directory: pages
change in place under a write-ahead log, and rows are versioned, so readers never
wait and writers don't wait for each other. Two writers that change the same row
conflict instead. `Db::write` reruns its closure on a conflict and gives up with
`Error::WriteConflict` after a few tries. The API is the same either way, and
`Db::open` opens whichever it finds.

```rust,ignore
use std::path::Path;
use tachyon_db::{Db, Options, io::Directory};

fn main() -> tachyon_db::Result<()> {
    let db = Db::open_dir(Directory::open(Path::new("app.d"))?, Options::default())?;
    db.write(|tx| tx.table::<str, u64>("hits")?.insert("home", 1).map(drop))?;
    drop(db);

    // Offline, either way round. The source is left as it was.
    Db::convert("app.d", "app.db", Options::default())?;
    Ok(())
}
```

A backup of a directory is a single file, which `Db::open` and `Db::restore` take as
any other; `Db::restore_dir` restores one into a directory.

Commits vacuum as they go: once no reader needs them, they free the rows that
were deleted, a bounded number of pages at a time, so a table used as a queue
stays fast. `Db::compact` vacuums everything at once, deleted tables included.

Not there yet:

- `Protection` covers the data pages, not the write-ahead log. A damaged log
  record that a later one shows was durable fails the open with
  `Error::Corruption` rather than dropping the commits after it, but nothing
  repairs it.
- `Db::check_integrity` and `Db::stage` are unsupported.
- Only `Db::compact` frees deleted tables and what rolled-back transactions
  wrote. The files never shrink.
- A missing log fails the open only if the database wasn't closed cleanly. One
  last written by 0.3.2 or older opens without the commits the log held.
- Each open reader can keep one old version of a row. A write to a row with too
  many for a page fails with `Error::WriteConflict` until readers end.
- An encrypted directory backs up only as `BackupMode::Plaintext`; `Db::restore_dir`
  encrypts it again.

## Configuration

`Options` sets the page size for new files (4 KiB by default, up to 64 KiB), the
page cache (16 MiB) and when commits reach the disk. `Durability::Immediate`, the
default, returns from a commit once an fsync covers it. Commits from many threads
share fsyncs, so threads that each commit one row don't wait in line for the
disk. `Durability::Eventual` skips that until you call
`Db::sync`, so a crash can lose recent commits but can't corrupt the file.

No feature is on by default:

| Feature | What it adds |
|---|---|
| `tokio` | `AsyncDb`, which runs transactions on tokio's blocking pool |
| `cluster` | Databases in a directory, for many concurrent writers |
| `glomar` | Encryption with [`glomar`](https://crates.io/crates/glomar) |
| `aws-lc-rs` | Encryption with [`aws-lc-rs`](https://crates.io/crates/aws-lc-rs) |
| `fips` | Encryption with the AWS-LC FIPS module; the build needs CMake and Go |
| `rustcrypto` | Encryption with the RustCrypto crates |

The encryption providers are dependencies with their own `unsafe`, and AWS-LC is
C. Without their features, none of that gets built.

## Surviving a failing disk

Checksums always detect damage. `Options::protection`, fixed when a file is
created, decides whether it can also be repaired:

| `Protection` | Repairs | File size | Bulk writes |
|---|---|---|---|
| `None`, the default | Nothing: damage is an error | 1x | 1x |
| `Ecc` | 16 bad bytes in each of a page's 16 columns, and any 240-byte burst | 1.15x | 1.5 to 2.5x slower |
| `Mirror` | The same, and a whole lost page, or a sound block that isn't the one committed | 2.3x | 2.0 to 3.5x slower |

The figures are for 4 KiB pages. Reading healthy pages and single fsynced commits
cost about the same in every mode. Any 16 bad bytes in a page are always repaired,
and far more usually are, as long as no column takes more than 16.

A repaired page is rewritten in place. `Db::stats` counts these in
`repaired_pages`, and a count that rises means the disk is failing. Damage is only
found when a page is read, so run `Db::check_integrity` regularly: it reads, and so
repairs, everything live, both copies of it under `Mirror`. It also rewrites a page
whose parity alone is damaged, which reads don't notice while the data is intact.

What can't be repaired costs as little as possible:

- **A page that can't be read:** fails what reaches it, and nothing else.
- **One in the last commit, after a kill:** the file opens for reading, and
  `begin_write` fails with `Error::Io` until the page reads, rather than give up
  a commit over what may pass.
- **Storage that can't be written**, as when it's full: the file opens for
  reading, and the same handle writes once the storage does. After a read-only
  mount, open the file again.
- **The free list:** costs nothing, as it's rebuilt from the trees.
- **Both copies of a meta slot:** if they can't be read, the open fails with
  `Error::Io` until one can. If they're damaged, the other slot is used.
- **The first 4 KiB:** a plain file's header is worked out from its metas and
  written back. An encrypted file's data is gone with its salt, except under
  `Mirror`, which has a copy elsewhere.

`Mirror` keeps both copies on one disk, so it's no substitute for a backup.

## How it stays consistent

- Committed pages are never modified. A write transaction copies the pages it
  changes to free pages, and readers keep reading the old ones.
- Every pointer carries the CRC32C (RFC 3720) of the page it points to, or its
  authentication tag in an encrypted file, and the transaction that wrote it. A
  commit writes all its pages and the meta slot in one unordered batch, then
  syncs once.
- A commit lets the next transaction start before it syncs. One sync then covers
  every commit written by the time it starts, under the newest one's meta. No meta
  is written during a sync, so a crash can't undo a commit that returned. If the
  sync fails, so does every commit that waited for it or built on one that did.
- Blobs carry a random id and the transaction that wrote them, so they share the
  commit's single sync. Each blob page ends in a CRC32C of itself and its place,
  seeded by the id, or a tag, so a read of any part of a blob is checked, and a
  page left by a rolled-back blob fails.
- On open, the newer of the two meta slots is used only if every page and blob
  written since the last durable commit reads and verifies. Otherwise the older slot, which
  is durable, is used, and `Db::recovery` says so: a commit cut short by a crash
  and one damaged later look the same, and the older state passes
  `check_integrity`, so check it if your data can't afford to lose a commit
  silently. A slot that reads damaged or blank is reported the same way. With
  neither slot whole, the older commit that's left opens damaged, and reads that
  reach the damage fail.
- Open then settles all four meta copies before anything else is written: the
  opened commit in its slot, the newest older one in the other. Each slot has
  one copy rewritten and synced before the other is touched, so a power cut that
  garbles every write in flight still leaves a file that opens. The lost commit
  can't return once later commits reuse its pages, and no copy a crash left
  behind can be older than the fallback.
- A new file gets its header only after its metas are durable. A crash before that
  starts over, and a file with a header but no meta is damaged, so it's refused
  rather than taken for a new one.
- A commit copies before it frees, so even a delete needs free space: on a full disk
  it can fail, having lost nothing committed. Once there's room the next write
  transaction recovers in place, as a reopen would, and carries on.
- After any failed commit or sync, that recovery rewrites every page it trusts
  before syncing again: Linux can leave writes a failed sync lost readable in its
  cache and marked clean, so a sync alone would never write them.
- The free list is stored as a snapshot plus each commit's changes, so a commit
  writes what it changed rather than the whole list. It only repeats what the
  trees say, so one that won't load is rebuilt from them.
- Page 0 holds four copies of the header, each an RS(255, 223) codeword in every
  mode, so one repairs up to 16 bad bytes alone. Each meta slot is written twice,
  so it survives losing a copy. A mirror keeps a spare of page 0 as well.
- Each protected page also carries its own CRC-32 (ISO/IEC 13239), which covers
  its page number, and 16 interleaved RS(255, 223) codewords. The code runs only
  if the CRC fails, and the CRC checks its result. Its polynomial differs from
  the pointers' CRC32C, so damage has to get past two independent checks.
- Pages freed by a transaction are reused only after every reader has moved past
  it and neither meta slot can still hold an older commit, on disk, so both slots
  stay whole while the next commit is written over their freed pages.
- Free space at the end of the file is cut off after a durable commit, never
  below what either meta slot reaches, so falling back on the older one always
  works. While an eighth or more of the file is free, each commit also moves a
  few pages from its end into the lowest free ones, so the end empties and is cut
  off in turn; `Db::compact` does it all at once.
- A clean close rewrites the last commit's meta slot, one copy at a time, to say
  that commit is durable, so the next open checks nothing. After a kill, recovery
  checks the last commit in full, blobs included, and under `Mirror` mends any
  second copies the crash left behind.

## License

Licensed under either [0BSD](https://opensource.org/license/0bsd) or
[Apache-2.0](https://opensource.org/license/apache-2-0), at your option. Unless
you explicitly state otherwise, any contribution intentionally submitted for
inclusion in this crate shall be licensed as above, without any additional
terms or conditions.
