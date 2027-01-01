# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Pre-1.0, a minor bump (`0.x`) is where breaking changes land; patch releases stay
compatible.

## [0.3.6] - 2027-01-01

### Changed

- Commits to a file from many threads share fsyncs under
  `Durability::Immediate`, as a commit no longer holds up the next transaction
  while it waits for the disk. On an i7-8750H, 64 threads that each commit one
  row at a time make about 6,300 durable commits a second instead of 340, and 16
  threads 2,800 instead of 260. One thread alone is as fast as before. A write
  transaction can now start on a commit whose fsync then fails, and its own
  commit fails too.
- `Db::backup_to` leaves free pages as holes, so a backup takes up little more
  disk space than the live data. After a bulk load in random order, one of a
  33 MiB file took 12 MiB. Its contents and length are unchanged.
- `Db::open` succeeds for reading when the storage can't be written, as on a
  full disk or a read-only file system, or can't read a page of the last commit.
  It used to fail. `Db::begin_write` returns `Error::Io` until the storage
  works again, and then the same handle writes, except after a read-only mount,
  which takes a reopen.
- Storing a large value no longer compares every free extent that could hold it.
  In a file with 80,000 of them, finding room for a two-page value took 8 µs
  instead of 608 µs on an i7-8750H.
- Single files write faster and allocate less. On an i7-8750H with 100,000 rows
  in memory, inserting 100-byte values in random order took 1.53 µs a row
  instead of 1.71 µs, and 51-byte keys that share a long prefix 0.63 µs instead
  of 0.78 µs. Replacing every row in one transaction took 0.58 µs a row instead
  of 0.66 µs, and no longer allocates for each.
- Reading a page that isn't cached decodes it faster. With a 1 MiB cache over
  those rows, `Table::get_ref` took 1.68 µs instead of 1.91 µs.
- Storing a value just too large for a leaf no longer takes a 256 KiB buffer,
  which an encrypted database also wiped each time. With `Provider::Glomar`, a
  3,000-byte value took 4.7 µs instead of 9.7 µs.

### Fixed

- A power cut while a file was being opened could leave it unopenable, even
  after a clean close, if the disk garbled the writes it was making. Opening
  rewrote all four copies of the meta pages at once. It now syncs one copy of
  each before touching the other.
- After a kill, one damaged page in the last commit made the whole file
  unopenable if the other meta slot was damaged too. The file now opens, reports
  it in `Db::recovery`, and only reads that reach the damage fail.
- An unreadable page of the free list failed every open, even after a clean
  close. The list is now rebuilt.
- Losing the first 4 KiB made an unencrypted file unopenable. The header is now
  worked out from the meta pages and written back.
- `Db::open` failed with `PermissionDenied` for an existing file in a directory
  that can be entered but not listed.

## [0.3.5] - 2026-12-28

### Changed

- Cluster lookups and scans borrow visible rows from cached pages. On an
  i7-8750H with 200 integer rows in memory, a million `Table::get_ref` calls
  took about 215 ms instead of 305 ms. Scanning the table 20,000 times took
  about 190 ms instead of 335 ms.
- Single files read and write faster, most of all with keys that share a long
  prefix, such as paths, tuples and index entries. On an i7-8750H with 100,000
  rows in memory, `Table::get_ref` on such keys took 530 to 660 ns instead of
  850 to 1150 ns, and inserting 20-byte values in random order 0.94 µs a row
  instead of 1.58 µs. With `u64` keys and 100-byte values, reads took 350 ns
  instead of 370 ns, and random inserts 0.92 µs instead of 1.11 µs.
- Commits to a file write neighbouring pages together, which took about a sixth
  fewer writes.

### Fixed

- Every commit to a file could copy a large value and throw the copy away, for
  as long as the file's free space was in too many pieces to hold it. With a
  16 MiB value, each one-row commit wrote 16 MiB. It now writes 21 KiB.
- Commits to a file kept searching it for pages to move after finding that none
  could be, and listed every table each time while there were some. With 10,000
  tables, such a commit took 65 µs instead of 405 µs on an i7-8750H.
- Replacing or deleting a large value in the transaction that wrote it kept its
  pages until later commits, so replacing a 200 KB value 200 times in one grew
  the file to 39 MB. It now stays at 420 KB.
- `TableMut::retain` and `IndexedMut::retain` could delete a replacement made
  through another handle in the last callback of a batch. They now return
  `Error::TableModified` before applying that batch.
- `Db::restore_dir` could mark an existing cluster as an unfinished restore
  if the directory filled up while the backup was being read.
- Restarting cluster creation could delete unrelated files named like
  `base.notes` or `wal.7`.
- `Db::convert` now creates its temporary path exclusively. A concurrent
  conversion or a dangling symbolic link could redirect the copy.
- Backup and restore keep the temporary file locked until publication so
  another attempt cannot remove it as a leftover.
- Clusters reject overlapping and out-of-bounds page frees. A failure while
  building a log record now stops further writes until the cluster reopens.
- `io::Memory` returns an error for writes beyond addressable memory, and
  empty writes no longer extend the file.
- `io::Memory::crash` could bring back bytes cut off by a truncate.

## [0.3.4] - 2026-12-27

### Changed

- Updated dependencies, with `glomar` now at 0.7. The file format is unchanged.

### Fixed

- `Db::convert` left its `.converting` copy behind when it couldn't open it, and
  every later attempt failed with `AlreadyExists` until it was removed by hand.
- A stray file in a cluster's directory named almost like a segment, such as
  `wal.7`, was taken for a real one. It is now ignored.

## [0.3.3] - 2026-12-27

### Changed

- Commits to a cluster vacuum as they go, so deleted rows give back their pages
  without `Db::compact`, and a table used as a queue no longer slows down. On an
  i7-8750H, 8,000 commits that each push and pop a row take 67 ms instead of
  2.5 s, and the gap grows with their number. `Db::compact` is still what frees
  deleted tables.
- Encrypted commits derive their page key once instead of once per page, and
  replacing a value with one no longer than it reuses its space. On an
  i7-8750H, loading an encrypted table runs about 1.25 times as fast, and
  overwriting rows in place about 1.15 times.
- Clusters read and replace large values faster. On an i7-8750H, `Table::get`
  of an 8 KB value takes 3.4 µs instead of 12.2 µs, and a durable commit that
  replaces a 20 KB one 6.4 ms instead of 15 ms.
- Commits and cluster recovery use less memory. A single-file commit of 134 MiB
  of changes peaks at 136 MiB instead of 235 MiB, and opening a cluster reads
  its log 1 MiB at a time: with 67 MiB of it, the peak is 34 MiB instead of
  85 MiB.
- Small commits under `Durability::Eventual` no longer slow down with the number
  since the last sync. On an i7-8750H, 50,000 one-row commits to a file take
  2.3 s instead of 30 s.
- Encrypted pages missing from the cache read about 1.3 times as fast, writes
  under `Protection::Mirror` run about 1.1 times as fast, and loads and commits
  to a cluster about 1.2 times (i7-8750H).

### Fixed

- A `Db::restore_dir` cut short by a crash or an error left a cluster that
  opened normally with rows missing. Opening it now fails with
  `Error::Corruption`.
- A cluster that crashed and then lost its `wal.*` files opened without the
  commits they held. It now fails with `Error::Corruption`. After a clean close
  they still aren't needed, and clusters last written by 0.3.2 or older open as
  before.
- Under `Protection::Mirror`, a read error could replace the good copy of a page
  with one that a lost write had left out of date. A copy is now replaced only
  by one that passed its check, and otherwise the read fails with `Error::Io`.
- Under `Protection::Mirror`, opening after a crash dropped the last commit if
  one copy of a data or meta page was damaged and the other couldn't be read
  just then. It now fails with `Error::Io`, and opens whole once the storage
  reads.
- Opening a cluster tries a failed read of its log again, as it does other
  reads.
- One damaged page of a file could fail writes to the rows beside it, and even
  commits to other tables, as those also move pages to shrink the file. Now
  only what needs that page fails.
- `WriteTxn::delete_table` and `rename_table` of a table with indexes, cut short
  by a storage error, left a transaction that could still commit the part done.
- Opening a block device as a database started it over each time, losing what it
  held. Only regular files open now.
- Damage to a cluster's `meta.tachyon` could pass for an unfinished creation,
  which deleted the database, or silently drop the commits since it was last
  opened. Opening now fails with `Error::Corruption`.
- A power loss while a cluster split a page, vacuumed, or created or dropped a
  table could leave pages free that were still in use, so later writes overwrote
  rows, or `Db::compact` failed from then on.
- After a panic in a cluster's storage backend during a log write, later commits
  reported success but were lost on reopening. They now fail until then. One
  during a checkpoint no longer stops all later automatic ones.
- Under `Protection::Mirror`, a lost write to the meta pages could open an older
  commit without a report, though their second copies held the newest.
- After a close whose sync failed, a power loss during the next open could lose
  the last commit.
- A crash during a commit, together with one damaged page of the commit before,
  made the whole file unopenable. Now only reads of that page fail.
- Under `Protection::Mirror`, large values could fail to read when neighbouring
  pages had lost opposite copies.
- A cluster log holding records this version doesn't know fails to open instead
  of losing the commits after them.
- `Db::convert` of a path that doesn't exist fails with `NotFound`, instead of
  creating an empty database there and converting that.
- `Db::copy_to` refuses a target that has run migrations, even without tables.
  The copy used to keep the target's history, so `Db::migrate` could skip steps
  the copied data needed.
- An open reader, such as a running backup, no longer makes repeated writes to
  one row of a cluster, or `Db::compact`, fail with `Error::WriteConflict`.
- `Db::compact` on a cluster frees the pages that deletes emptied. Before, a
  table used as a queue got slower however often it was compacted.
- Reads of a cluster table no longer wait for `Db::compact` to finish with it
  when a page splits meanwhile.
- Replacing a cluster table with very long type names in one transaction always
  failed with `Error::WriteConflict`.
- Streaming a large value with `TableMut::writer` while hundreds of blobs were
  staged could fail with a false "malformed tree page" error.
- Opening a table under its record's first `version` failed with
  `Error::TypeMismatch` for the rest of the transaction if it was first tried
  while a `BlobWriter` was open.
- A failed `Db::convert` removes its unfinished copy, which made the next attempt
  fail with `AlreadyExists`, and a directory path ending in a slash works.
- A damaged free list no longer leaks the file's free space when the commit
  before is damaged too.
- Creating a database through a symbolic link makes the real file's directory
  entry durable.
- Opening a cluster repairs a damaged header on disk, as opening a file does.
- `Directory::open` no longer fails on an existing directory whose parent can't
  be read.
- Large values written to a cluster at the same time could fail with
  `Error::WriteConflict`, as two uploads of 150 MiB side by side did.
- Cluster operations could fail with a "locked by another handle" error when two
  threads reached a new segment file together.
- After a failed write to a cluster's log, a checkpoint could still write out
  changes the log didn't hold.
- One cluster transaction, or one `Db::compact`, kept every page it changed in
  memory until it ended. Now it writes them out every 256 MiB.
- `Table::remove_range` took time quadratic in the rows removed from a cluster.
  Removing 100,000 takes 78 ms instead of 485 ms (i7-8750H).
- The page cache evicted the page read last and kept stale ones, so a database
  that fit its cache could still read from disk. After a load that rewrote its
  pages, `Table::get` took 0.5 µs instead of 3.2 µs (i7-8750H, 200,000 rows).
- `Db::compact` on a cluster could drop a table committed while it ran, and
  lose pages of other tables written at the same time. Two calls at once could
  free the same pages twice.
- A cluster table created while `Db::compact` ran could start with the row
  count of a deleted one, as could any after a crash during it, or the next one
  after a table was created and deleted again meanwhile.
- Cluster reads failed with a false "page checksum mismatch" if a checkpoint
  rewrote the page during the read.
- A cluster kept every page a large write had touched in memory, past
  `Options::cache_bytes`, until some other page was read from disk.
- `Directory::open` makes every directory it creates durable, not only the last.
- README links to repository files now work on crates.io.

## [0.3.2] - 2026-12-22

### Added

- `Table::field_reader` streams a single encoded field of a `record!` struct
  with field-relative seeks, so reading tags can skip the media in the same row.
  An unknown field name returns `Error::InvalidName`.
- The `record::Record` trait, implemented by `record!` structs.

### Changed

- `crc-turbo-rs` 0.2. Checksum values and the file format are unchanged.
- Owned records decode `Vec<u8>` fields in bulk. Blob writes avoid a batch
  copy when the pages fit in one run, and file integrity checks verify blobs
  as they visit each leaf.
- Adding the first record version and copying a database stream large values
  through fixed-size buffers. Owned reads of byte and string values reuse the
  verified buffer.
- Small random reads skip read-ahead. Sequential reads track the current
  extent and encrypted streams derive their page key once per blob.

### Fixed

- Blob reads reject malformed extent counts and lengths, return an error on
  failed buffer reservation, and stream past the 32-bit address space limit
  on 32-bit targets. Empty reads no longer fetch pages.
- Damage in read-ahead pages no longer prevents a read of healthy pages.
  A failed read or backend panic invalidates the reader's cached batch.

## [0.3.1] - 2026-12-17

### Added

- `IndexedTable::check` checks that each declared index holds exactly the
  entries the rows call for, which `Db::check_integrity`, knowing no row types,
  can't.
- `Db::check_integrity` checks the shape of every tree too: keys ascending
  within the bounds the branches above set, and every leaf at the same depth,
  which a tree a bug built wrong can break with every checksum intact.

### Fixed

- A cluster checkpoint whose save to `meta.tachyon` failed left pages on disk
  that no later checkpoint recorded, so the database failed to open after the
  next one succeeded. Checkpoints now record every page written since the last
  save.
- Opening a cluster could take a failed read of `meta.tachyon` for an unfinished
  creation and delete every segment. A missing or emptied `meta.tachyon` next to
  segments, or any failed read, is now an error, and `meta.tachyon` is durable
  before the first segment is created.
- A cluster's sync could return while another thread's sync of the same
  segment was still running, and a sync after a failed one could report
  success for writes the failure dropped. Syncs now run one at a time, and the
  first failure fails every later one until the database is reopened.
- `Db::convert` makes the copy durable before publishing it, instead of relying
  on closing it, and no longer replaces a file that appeared at `to` while it
  ran.
- `WriteTxn::rename_table` checks every index's new name before renaming any,
  so one too long for the key limit no longer leaves the indexes before it
  renamed while the table and the rest stay put, which a commit would keep.
- A cluster handed out pages a vacuum or delete had just given back, and
  wrote a blob over them, before the log recording that was durable. A crash
  could then bring back what held them, such as a version pruned for a commit
  under `Durability::Eventual` that the crash lost, over the blob's bytes, and
  reading it failed as corrupt. Blobs now take such pages only once the log is
  synced.
- A cluster log record that failed to frame after its transaction's change was
  made in memory could leave the records before it logged alone, and a later
  checkpoint write the unlogged change. The log now drops the whole append and
  fails until the database is reopened.
- Cached nodes are matched on their page's transaction too, not only its
  checksum, so a reused page whose CRC32C collides with the old one's can't be
  served from the cache.
- Under `Protection::Ecc` and `Mirror`, damage to a page's parity alone went
  unnoticed, as reads only decode a page whose CRC fails, and quietly left it
  less to repair with. `Db::check_integrity`, and recovery for the pages it
  checks, now seal each page afresh and rewrite it where the disk differs.
- Recovering in place after a failed sync checked the newest commit's pages
  against the node cache, which still held what the disk may have lost, and
  could build on a commit a reopen can't read. Recovery now reads every page
  from the disk.
- A free list that failed to load was rebuilt from the opened commit's trees
  alone, which freed pages the fallback meta slot, or a reader still open
  after a failed sync, reached. Pages only those reach now stay pending until
  they're gone, and a failed read of the free list fails the open instead of
  rebuilding it.
- A cluster checkpoint racing a commit's publication could record it as
  running, and a crash after then rolled the commit back. A commit is now
  published under the lock the checkpoint reads it under.
- An `IndexedMut` opened before another opening of the same table added or
  dropped an index kept changing the table with its old set, which left the
  new index missing rows. It now fails with `Error::TableIndexed`; open it
  again.
- Under the cluster engine, a change to a table beyond its rows ignored
  concurrent transactions it couldn't see: an index built or a table
  converted while another transaction wrote rows committed without those
  rows, and a table renamed or deleted after another transaction built an
  index left that index behind. Building or dropping an index, upgrading a
  table's record, converting, renaming and deleting a table now fail with
  `Error::WriteConflict` against unseen writes or such changes to the table,
  and those writes against them.
- A panic in an index's key function, or anywhere else in a change made of
  several, left the transaction able to commit what was done of it. The
  transaction now fails, as on an error.
- Opening a cluster took a damaged log record for the end of the log, which
  dropped every commit after it. Each commit now logs how far the log was
  synced, and opening fails as corrupt when a record past the damage says the
  damaged one was durable. Damage that also hits the record's length still
  reads as the end of the log.
- A cluster transaction's first change to a leaf after a checkpoint, logged as
  a whole page, carried no transaction id. If another commit made it durable
  and a crash came before the transaction ended, opening took the change for
  committed. Page images now name their transaction.
- Opening a cluster replayed log that a killed process wrote but never synced,
  then wrote pages over what only that log could rebuild before syncing it, so
  a power loss during that recovery could leave a cluster that fails to open.
  Opening now writes the log it read again and syncs it first, which also
  covers writes an earlier failed sync dropped.
- Recovering in place from a failed commit could fall back past a commit a
  sync had made durable, if the storage lost it, and go on writing with
  nothing reporting the loss, its traces overwritten. Writing now fails with
  `Error::Corruption` and writes nothing, so a reopen rolls back and
  `Db::recovery` reports it.
- A `BlobStager` went on taking pages after a failed commit, from the
  allocator recovery rebuilt, which could hand out pages that a reader of a
  commit the failed sync lost still reads. Stagers now fail with
  `Error::Poisoned` until a write recovers.
- Under `Protection::Mirror`, a first copy the pager refused for the second
  whose promotion then failed to write looked sound to the next scrub, which
  wrote it over the only right copy. Such pages are now remembered: reads take
  the second copy and scrubs keep it.
- Backups, restores and conversions to a file fell back on a rename where hard
  links aren't allowed, which replaces a file that appeared at the path
  meanwhile, such as a database another process has open. They now fail
  there instead.
- `TableMut::insert` and `remove` checked that the table had no indexes before
  encoding the key and value, so an `AsValue` that opened the table through
  `WriteTxn::indexed` while being encoded could commit a row the new index
  lacked. The check now comes after encoding.
- `Db::open` synced the parent directory only when it created the file, so a
  crash before that sync left a file the next open took for existing, whose
  directory entry a power loss could still drop. Every open syncs it now.

### Changed

- The test suite runs in about half the time: fewer rounds where more added
  nothing, and one crash test that another covered is gone.
- Plaintext buffers are wiped only once the process has opened an encrypted
  database, so plain ones no longer pay for it. Wiping goes through `glomar`'s
  own `zeroize` when that feature is on, and otherwise through the `zeroize`
  crate, now a dependency of `aws-lc-rs`, `fips` and `rustcrypto`.
- `rustcrypto` turns on the `zeroize` features of `aes-gcm-siv`, `hmac` and
  `sha2`, so HMAC and HKDF key state and GCM-SIV's per-nonce keys are wiped
  too.
- `aws-lc-rs` opens pages in place, without copying each into a new buffer;
  it now needs `aws-lc-rs` 1.20.
- Cluster log records are encoded straight into the log's buffer, sized up
  front, rather than built apart and copied in, and opening decrypts the log
  in place instead of copying each record out.
- Each cluster commit logs a 9-byte record of how far the log was synced, and
  page images carry their transaction's id. 0.3.0 can't read logs holding
  them: reopen a cluster that crashed with this version once before going
  back.

## [0.3.0] - 2026-11-30

### Added

- Record versions. A `version` block in `record!` adds `Option` fields, read as
  `None` from rows written before it, so adding fields rewrites nothing. A table
  written by an unversioned record is given a one-byte version per row the first
  time it's opened for writing under a versioned one; older declarations no
  longer open it.
- `record!` takes `as "Name"` to store a record under another name, so two
  declarations of the same record can live side by side during a change.
- `WriteTxn::convert` moves every row of a table through a function into a
  table of new types, deleting the old table's indexes; `WriteTxn::indexed`
  builds the new table's. `WriteTxn::rename_table` renames a table and its
  indexes.
- `Migration` and `Db::migrate`, also on `AsyncDb`, run steps once each, in
  order, each in a write transaction of its own, and record them in the
  database.
- `Error::TableExists` and `Error::MigrationMismatch`.
- The `cluster` feature, experimental: a second engine that keeps a database
  in a directory for many concurrent writers. Pages change in place under a
  write-ahead log, rows are versioned under snapshot isolation, and write
  conflicts fail with `Error::WriteConflict`. `Db::open` opens a directory
  too, and `Db::open_dir` opens any `io::Dir`. `Db::compact` runs vacuum on a
  cluster.
- `io::Dir`, with `io::Directory` and `io::MemoryDir`, the latter with crash
  simulation.
- `Db::convert` converts a database between a file and a directory, offline.
  `Db::restore_dir` restores a backup into a directory; a cluster's backup is a
  single file.
- `Error::WriteConflict` and `Error::Unsupported`.

### Changed

- The `aws-lc-rs-fips` feature is now `fips`. `Provider::AwsLcFips` keeps its
  name.
- `Db::write` and `AsyncDb::write` take `FnMut` and rerun it on a write
  conflict, with growing waits, for up to a second before returning
  `Error::WriteConflict`.
- `Table::len`, `TableMut::len` and their `is_empty` return `Result`, as a
  cluster counts rows on demand.
- `Db::stage` returns `Result`; it's unsupported on a cluster.
- Checksums come from `crc-turbo-rs`, which folds them with carry-less
  multiplication where the CPU has it. The values, and so the file format,
  are unchanged. It's the one dependency without features.

## [0.2.0] - 2026-11-18

### Added

- Secondary indexes. `Index` declares one, as a function from a row to its
  index key or, with `Index::multi`, several; `IndexedDef` lists a table's.
  `WriteTxn::indexed` opens an `IndexedMut`, which updates the indexes with
  every change, all or nothing, builds indexes newly declared from the rows
  already there, and deletes those no longer declared. `eq` and `by` on it and
  on `ReadTxn::indexed`'s `IndexedTable` return a `Query`, ordered by the
  driving index, which `Query::and` narrows by other indexes and
  `Query::keys` reads without loading rows. Index entries are keys only, in
  tables of their own.
- New errors: `Error::TableIndexed` for a change through a plain `TableMut` to
  a table with indexes, and `Error::InvalidName` for a table name holding
  `\0` or an invalid index name.
- An `index` bench against SQLite with the same indexes.
- `Db::stage` streams a value to disk without holding the write transaction, so
  commits go on during large uploads. `TableMut::attach` then stores the
  resulting `StagedBlob` atomically with the transaction's other changes,
  without copying it. Unattached blobs free their pages when dropped, and a
  crash frees them too. New `Error::StagedBlobInvalid` for a blob staged on
  another database or before a recovery from a failed commit.
- Tests on a real kernel, ext4 and XFS, run as root and ignored by default:
  power cuts replayed from a `dm-log-writes` log at every flush, with the
  unflushed writes dropped or torn; a device failing writes through
  `dm-flakey`; and a full disk.

### Changed

- Table names can't hold `\0`, which now separates a table's name from its
  indexes'. `WriteTxn::table` and `WriteTxn::delete_table` reject them.
- `list_tables` leaves out index tables, and `delete_table` deletes a table's
  indexes with it.
- Files from 0.1.0 open unchanged, encrypted ones included. A file with indexes
  shouldn't be opened with 0.1.x, which lists index tables and lets plain
  handles change indexed tables, leaving their indexes stale.
- The minimum supported Rust version is now 1.95.
- The `glomar` feature uses `glomar` 0.4.
- A failed commit or `Db::sync` no longer poisons the handle until every clone
  is dropped and the file reopened. The next write transaction recovers in
  place, as a reopen would, so the handle works again once the storage does:
  a full disk takes writes again once there's room.
- `Error::Poisoned` now only means a failed sync lost commits that readers
  still hold; writing waits until those readers end.
- Under `Durability::Eventual`, commits compact the file only while the last
  commit is durable, so the first commit after each `sync`. Pages a commit
  moves stay reserved until a sync, so compacting between syncs grew the file.

### Fixed

- `Db::compact` did nothing under `Durability::Eventual`: its rounds never
  synced, so the pages they moved off were never freed. Each round now syncs.
- `Db::compact` gave up partway through a pass over the tables once it took
  more than three rounds, as on files of more than about 12,000 nodes or with
  many tables, and left them as long as they were. It now counts whole passes.
- `Db::copy_to`, and so `BackupMode::Plaintext` backups, left the decrypted
  bytes of large values in a buffer that wasn't wiped when freed. It now is,
  like every other buffer of plaintext.
- Reading a large value, through a `Ref` too, and replacing or removing any
  value left its decrypted bytes in buffers that weren't wiped when freed, as
  did a `BlobReader` of a small value and a panic in a key's or value's
  encoding. They now are.

## [0.1.0] - 2026-11-04

Initial release of `tachyon-db`.

[0.3.6]: https://crates.io/crates/tachyon-db/0.3.6
[0.3.5]: https://crates.io/crates/tachyon-db/0.3.5
[0.3.4]: https://crates.io/crates/tachyon-db/0.3.4
[0.3.3]: https://crates.io/crates/tachyon-db/0.3.3
[0.3.2]: https://crates.io/crates/tachyon-db/0.3.2
[0.3.1]: https://crates.io/crates/tachyon-db/0.3.1
[0.3.0]: https://crates.io/crates/tachyon-db/0.3.0
[0.2.0]: https://crates.io/crates/tachyon-db/0.2.0
[0.1.0]: https://crates.io/crates/tachyon-db/0.1.0
