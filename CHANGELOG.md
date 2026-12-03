# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Pre-1.0, a minor bump (`0.x`) is where breaking changes land; patch releases stay
compatible.

## [Unreleased]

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

### Changed

- The test suite runs in about half the time: fewer rounds where more added
  nothing, and one crash test that another covered is gone.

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
