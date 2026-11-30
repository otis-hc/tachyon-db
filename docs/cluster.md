# The `cluster` engine

Status: implemented behind the `cluster` feature (unreleased, 0.3). The design
was approved on 2026-11-30. This document describes what was built, and lists
what was planned but isn't done yet.

A second storage engine for many concurrent writers: a directory of files,
pages updated in place under a write-ahead log, row versions, vacuum. The
single-file engine stays as it is. Both serve the same `Db` API, and the
offline conversion between them is a copy of rows.

## Scope

- **In-process.** One process opens a directory. Every file goes through
  `Posix`, which locks it, so a second process fails to open the directory.
  Concurrency comes from threads in that process. There's no server, no SQL,
  and no memory shared between processes.
- **Snapshot isolation.** Each transaction reads one snapshot and writes rows
  that no concurrent transaction has written. Write skew is allowed, as
  under PostgreSQL's `REPEATABLE READ`.
- **Crash safety and encryption** as in the file engine, with the same model
  test run across simulated power loss. The WAL is sealed, but `Protection`
  doesn't cover it (see Limitations).

## Decisions

These change the public API or the security model.

1. **One `Db`; what's on disk picks the engine.** `Db::open` opens a file or a
   directory, and `Db::open_dir` opens any `io::Dir`. After a conversion,
   the application runs unchanged.
2. **Write conflicts fail at once, and `Db::write` retries.** There's no lock
   manager, so nothing waits and nothing deadlocks.
   - `Db::write` and `AsyncDb::write` take `FnMut`.
   - They retry up to 8 times, with backoff that doubles from 100 µs, then
     return `Error::WriteConflict`.
   - `begin_write` callers get `WriteConflict` from the write itself and
     retry themselves.
3. **`len` stays exact and becomes fallible.** It returns `Result<u64>` on
   both engines.
   - Each transaction adds one count row per table it changes, keyed by its
     xid, so writers of one table don't conflict over its length.
   - `len` sums the count rows it can see.
   - Vacuum folds the rows into one.
4. **Replay detection is kept.** Every data page's check is recorded at each
   checkpoint, so a page that is rolled back, swapped or lost fails its read.

## Layout

```
app.d/
  meta.tachyon   a single-file database: control record and every page's check
  base.<n>       1 GiB segments of data pages, behind `Protected`
  wal.<n>        64 MiB segments of the write-ahead log
```

- `base.*` forms one address space with the file engine's header and page
  format, so `Protection`, encryption and the node codec are shared.
- `meta.tachyon` is an ordinary single-file database. Saving it is one
  commit, so it gets the file engine's atomicity and rollback detection
  without any new code. It holds two things:
  - The control record: where replay starts, the allocator, the next xid and
    the aborted xids, and the WAL generation.
  - The `checks` table: each page's CRC or tag, as of the last checkpoint.
- The catalog and the count rows are trees at fixed roots, the first two data
  pages. A table's tree root is allocated when the table is created and kept
  in its catalog entry.

Files go through the public `io::Dir` trait, which opens, removes, lists and
syncs files. It has two implementations:

- `Directory`: a directory on the file system, opened as `Posix` files.
- `MemoryDir`: in-memory files. With crash simulation, `crash` drops or tears
  each file's unsynced writes.

## Pages and trees

- **Buffer pool.** It holds decoded nodes in frames under a byte budget.
  Each frame has its own lock.
- **Latches.** Each tree has a latch.
  - Readers, and writers that change one leaf, take it shared. The writer
    also takes that leaf's frame lock.
  - A split takes it exclusively.
- **Reads.** A read copies out the versions its snapshot sees, a batch at a
  time.
- **No merges.** An emptied leaf stays until its tree is dropped.
- **Large values.** Payloads of `page_size / 8` bytes or more go to blob
  extents in `base.*`, so a version chain has room for several versions.

## Row versions

A leaf's value is the key's version chain, newest first:

```
0 | (xmin u64 | xmax u64 | len u32 | payload)*
```

- **Visibility.** A version is visible to a snapshot that sees `xmin`
  committed and doesn't see `xmax` committed, as in PostgreSQL. A snapshot is
  its xid, the first xid that hadn't started, and the xids still running.
- **Writes.** A write must see the newest version committed. If another
  transaction wrote it after the snapshot, or still holds it, the write fails
  with `WriteConflict`.
- **Pruning.** A writer prunes the versions no snapshot can see. An aborted
  xid's versions stay invisible until they're pruned, so the log needs no
  undo.
- **Long chains.** If a chain reaches the leaf's inline limit, because long
  readers still see its old versions, the write fails with `WriteConflict`.
  It doesn't grow an overflow page.

## Write-ahead log

- **Framing.** Each record is `len u32 | check | body`. The check is a CRC32C
  over the generation, LSN, length and body. On an encrypted database, the
  body is sealed under a per-generation key with the LSN as nonce.
- **Generations.** Every open starts a new generation, so a stale record left
  past the end of the log never passes as a new one. The first record that
  fails its check ends the log.
- **Records:**
  - leaf changes
  - page images, for splits and new roots
  - commit and abort
  - allocation and freeing
  - tree creation and removal
- **Group commit.** Concurrent committers share one `write` and one `sync`.
  `Durability::Eventual` skips the sync.

## Checkpoints and recovery

A checkpoint runs on open and on close, and once 64 MiB of log or half the
pool is dirty (`Db::sync` only syncs the log):

1. Note the redo LSN.
2. Write every dirty frame.
3. Sync `base.*`.
4. Save the control record and the pages' new checks in `meta.tachyon`.
5. Drop the WAL segments below the redo LSN.

A page written since the last checkpoint keeps its check in memory until the
next one saves it.

Recovery reads the control record, then replays the log from the redo LSN.
Leaf changes are applied over the page images they follow, and xids without a
commit record are marked aborted.

## Vacuum

`Db::compact` runs vacuum on a cluster:

- It prunes every tree of the versions no snapshot can see.
- It forgets the aborted xids that leaves no longer mention.
- It folds count rows.
- It frees the trees, blobs included, of tables no catalog version refers
  to.

A long reader holds all of this back.

## Backup, restore and conversion

All three copy rows through `Db::copy_to`, which works between any two
engines.

- **Backup.**
  - `Db::backup` copies a snapshot into a single-file database and writes its
    image, so a backup opens with `Db::open` or restores with `Db::restore`.
    Writers carry on meanwhile.
  - `BackupMode::AsStored` of an encrypted cluster is `Unsupported`. Use
    `Plaintext`.
- **Restore.** `Db::restore_dir` restores a backup into an empty `Dir`. It
  restores into memory first, so it needs memory for the whole backup.
- **Conversion.** `Db::convert(from, to, options)` is offline and works in
  either direction: a file becomes a directory, and a directory becomes a
  file.
  1. It copies into `<to>.converting`.
  2. It renames that to `to`.
  3. It syncs the parent directory.

  The source is left untouched. It refuses an existing `to` or a leftover
  `<to>.converting`.

## Limitations and next steps

- `Protection` covers `base.*` and `meta.tachyon`, but not the WAL.
- `check_integrity` and `Db::stage` return `Unsupported` on a cluster.
- Vacuum runs only from `Db::compact`. There's no autovacuum.
- Segments never shrink. Vacuum frees pages for reuse.
- Leaves never merge.
- A hot key under a long reader fails with `WriteConflict` instead of growing
  an overflow chain.
- Serializable isolation (SSI) could be added without changing the storage.
- There's no command-line tool. `Db::convert` is the API one would wrap.
- No benchmarks against the file engine yet. They should use `perf` and the
  PMU.
