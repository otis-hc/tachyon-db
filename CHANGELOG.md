# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Pre-1.0, a minor bump (`0.x`) is where breaking changes land; patch releases stay
compatible.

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

## [0.1.0] - 2026-11-02

Initial release of `tachyon-db`.
