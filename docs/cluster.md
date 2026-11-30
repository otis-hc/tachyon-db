# The `cluster` engine

Status: design approved 2026-11-30, implementation not started. Phases 2 and 3 of the 0.3 roadmap.

A second storage engine for many concurrent writers: a directory of files,
pages updated in place under a write-ahead log, row versions, vacuum. The
single-file engine stays as it is. Both serve the same `Db` API, and the
offline conversion between them is a copy of rows.

## Scope

- **In-process.** One process opens a directory, enforced with `File::try_lock`
  on `control`, as `Posix` locks the file today. Concurrency is threads in that
  process. No server, no SQL, no shared memory between processes.
- **Snapshot isolation.** Each transaction reads one snapshot and writes rows
  no concurrent transaction has written. Write skew is allowed, as under
  PostgreSQL's `REPEATABLE READ`. Serializable isolation (SSI, Cahill et al.)
  can be added later without changing the storage.
- **Same guarantees as the file engine**: crash safety under arbitrary torn
  and dropped unsynced writes, encryption with replay detection, and
  `Protection`, with the same crash and damage tests.

## Decisions

These change the public API or the security model. All four were decided as
recommended.

1. **One `Db`, engine chosen by what's on disk** (recommended). `Db::open` opens a
   file or a directory. `Options::engine` only matters when creating. After an
   offline conversion, the application runs unchanged.
   The alternative is a separate `Cluster` type, which needs no refactor of
   `table/` but duplicates every API and makes switching a code change.
2. **Write conflicts fail at once, and `Db::write` retries** (recommended).
   - There's no lock manager, waits or deadlock detection.
   - `Db::write` needs `FnMut` instead of `FnOnce`, which is breaking. It
     retries up to `Options::conflict_retries` times with jittered backoff, then
     returns `Error::WriteConflict`.
   - `begin_write` and `commit` return `WriteConflict` and leave retrying to
     the caller.
   - The alternative is PostgreSQL's approach: wait for the conflicting writer,
     then fail if it committed. Fewer retries under contention, at the cost of
     a lock table and deadlock detection.
3. **`len` stays exact and becomes fallible** (recommended), returning
   `Result<u64>` on both engines.
   - A single count row would make every writer of a table conflict with every
     other one.
   - Instead each transaction adds a delta row for each table it changes,
     keyed by its xid. `len` sums the visible deltas, and vacuum folds deltas
     every snapshot can see into a base count.
   - The alternatives are an O(n) scan, or an estimate as in PostgreSQL.
4. **Keep replay detection** (recommended).
   - A Merkle tree over every page's tag or CRC is updated at each checkpoint,
     so putting back an old genuine page is detected, as in the file engine.
     The cost is 16 bytes per page and some work at each checkpoint.
   - The alternative is a tag in each page with its position and LSN as
     associated data. That's what PostgreSQL's TDE proposals do, and it doesn't
     detect a page rolled back to an older copy of itself.


## Layout

```
app.d/
  control            two sealed copies: format, cipher and salt, latest checkpoint
  wal/<start LSN>    64 MiB segments, recycled after a checkpoint
  xact/<n>           transaction status, 2 bits per xid
  base/<table id>/<n>  1 GiB segments of one table's pages
  base/<table id>/tags Merkle tree of the table's page checks
```

- Tables are directories named by a `u64` id, so a rename only changes the
  catalog. The catalog is table 0, with the same versioning as any other
  table, so creating, renaming and dropping tables are transactional.
- Indexes are tables, as they are now, and get row versions with no extra
  code.
- Every file goes through a new internal `Dir` trait. It opens an `IoBackend`
  by name, and also removes, lists and syncs files. `Dir` has a posix
  implementation and an in-memory one, so the crash tests drive every file at
  once. Segments are wrapped in `Protected` as files are today, so `Ecc` and
  `Mirror` work per segment unchanged.

## Pages and the buffer pool

- A page has a header with its LSN and a node in today's format. Child
  pointers are plain page ids, because checks live in the tag tree.
- The pool holds decoded nodes under a byte budget, like today's cache, in
  frames with an `RwLock` each and CLOCK-sweep eviction. A frame is encoded
  and sealed only when it's written out.
- WAL rule: a dirty page is written only once the WAL is flushed past its LSN.
  Writes aren't synced until a checkpoint.

## B+tree concurrency

- Latch coupling with an optimistic first pass. The pass descends under
  shared latches and takes an exclusive one on the leaf only. If the leaf has
  to split, it restarts with exclusive latches from the highest node that
  might change. Splits are rare, so most writes latch one page exclusively.
- No merges. An emptied leaf stays until vacuum unlinks it, as in PostgreSQL's
  nbtree. That removes the hardest latching case.
- Range scans copy a leaf's visible entries, release it, and seek again just
  after the last key. No sibling links, and no latch held between batches.
  Every upper page is cached, so the extra descent is cheap.
- Later, if profiling shows contention at the root: Lehman–Yao right-links,
  which nbtree uses.

## Row versions

A leaf entry is a key and its versions, newest first:

```
version = xmin: u64, xmax: u64 (0 = live), value | blob ref | tombstone
```

- Versions are kept in the B+tree, not in a separate heap. In a key-value
  store, PostgreSQL's heap with item pointers only adds a lookup, and HOT
  exists to work around that.
- Visibility follows PostgreSQL: a version is visible when xmin committed
  before the snapshot and xmax didn't.
- A snapshot is `(xmin, xmax, in-progress xids)`, taken under one mutex over
  the set of active transactions.
- Xids are `u64`, so they never wrap. Freezing exists only so `xact/` can be
  truncated.
- No hint bits. They're PostgreSQL's source of page writes without WAL, and
  the reason it needs `wal_log_hints`. Status lookups go through a cache of
  `xact/` pages, and vacuum freezes.

**Writes.** To write a key, a transaction:

1. Latches the leaf.
2. Checks the newest version: its xmin and xmax must have committed within the
   snapshot. Otherwise it fails with `WriteConflict`.
3. Sets xmax on the newest version and prepends its own.

Inserting a key that has an uncommitted version conflicts the same way. Both
steps are one WAL record.

**Aborts need no undo.** An aborted xid's versions stay invisible until vacuum
removes them, as in PostgreSQL, so the WAL is redo-only.

**Pruning.** Before splitting a full leaf, a writer first removes the versions
that no snapshot can see, logged as an image of the page. PostgreSQL prunes
heap pages the same way.

## Write-ahead log

- **Records.** Each one is `(len, crc or tag, xid, kind, payload)` and changes
  one page or one piece of transaction state.
- **Two kinds of change.** The common changes, putting a version and setting
  xmax, have small records of their own. Everything rare is logged as a full
  page image: splits, pruning, vacuum, allocation, new roots.
- **Torn pages.** The first change to a page after a checkpoint logs its full
  image, as `full_page_writes` does. Replay starts from that image, so a torn
  data page never needs reading.
- **Group commit.** A committing transaction appends its commit record and
  waits. The first waiter writes and syncs everything appended so far, then
  wakes the others. This needs no WAL thread. `Durability::Eventual` skips the
  wait.
- **Encryption.**
  - A key is derived with HKDF for each segment, and the record's LSN is the
    nonce input.
  - Each flushed block's associated data includes the previous block's tag. A
    block can't be dropped or replaced without detection, though the tail can
    be cut off, which is the whole-file rollback that's out of reach already.
- **End of the log.** The first block that fails its check ends the log.

## Checkpoints and recovery

**Checkpoint**, run in the background on WAL size or time, or by `Db::sync`:

1. Note the redo LSN.
2. Write every page that was dirty at that point, in order.
3. Sync the segments.
4. Write the new tag tree.
5. Write a checkpoint record, then `control`, then recycle old WAL segments.

**Recovery:**

1. Read `control`.
2. Redo from the redo LSN, applying a record only where the page's LSN is
   older.
3. Mark xids without a commit record as aborted.
4. Free pages allocated by aborted xids.

**The tag tree.** This is the part that has no PostgreSQL counterpart.

- Each table has a copy-on-write Merkle tree of the checks of its pages, a
  CRC32C or a tag as `Check` is today. A tree over the tables' roots is sealed
  into `control` at each checkpoint.
- Copy-on-write means a crash during a checkpoint leaves the previous tree
  whole. It reuses the file engine's approach, at one write per checkpoint
  rather than per commit.
- A page written after a checkpoint has its new check kept in memory until
  the next checkpoint. The WAL size bounds how many there are.
- When a page is read from disk, it must match that in-memory check if there
  is one, and the tree otherwise.
- After a crash that map is gone. Every page written since the checkpoint
  changed after its redo LSN, so replay rebuilds it from a full page image.
  Any other page must match the tree.
- So a page rolled back, swapped or lost is detected in plain and encrypted
  directories alike. Detecting a lost write is something PostgreSQL's
  checksums can't do.

## Vacuum

Vacuum runs in background threads once a table's count of dead versions passes
a threshold, and on demand with `Db::vacuum`. The horizon is the oldest xmin of
any snapshot.

For each leaf, vacuum:

- Removes the versions that died before the horizon, and the versions of
  aborted xids.
- Freezes the xmin of versions every snapshot can see.
- Frees the blob pages of removed versions.
- Folds `len` deltas into the base count.
- Unlinks emptied leaves from their parent.

Each changed page is logged as one image. Once every version below an xid is
frozen, `xact/` is truncated below it. Dropped tables lose their directory once
the horizon passes the xid that dropped them.

A long reader, a backup included, holds the horizon back. `Db::stats` reports
the oldest snapshot's age.

## Blobs

- Blob pages are written straight into the table's segments and synced before
  the commit record. They aren't logged, as PostgreSQL skips WAL for bulk
  loads under `wal_level=minimal`.
- Their keys and per-page tags work as in the file engine, so `BlobReader`
  and `Db::stage` carry over.
- Allocations are logged, so an aborted transaction's pages are freed at
  recovery or vacuum.

## Sharing `table/`, `record!`, indexes and migrations

- `table/` and `txn/` call a small internal trait, `Tree`, instead of `btree::`
  directly:
  - get
  - put
  - remove
  - a cursor seek and next
  - blob read and write
- The file engine's COW tree and the cluster's B+tree both implement it, so
  records, indexes, `convert`, `migrate` and `copy_to` work on both engines
  without changes.
- `ReadTxn` and `WriteTxn` hold an engine enum. Dispatching through a `match`
  per call is cheaper than a trait object and keeps the types non-generic.

| API | Cluster |
|---|---|
| `Db::open`, `read`, `write`, `begin_*`, tables, indexes, `record!` | Same |
| `Db::migrate`, `convert`, `rename_table` | Same, and they block only writers of the tables they touch |
| `Table::len` | `Result<u64>` on both engines (decision 3) |
| `Db::write` | `FnMut` and retries (decision 2) |
| `Db::open_with(IoBackend)` | `Db::open_dir_with(Dir)` |
| `Db::compact` | Rewrites one table at a time under an exclusive table lock |
| `Db::vacuum` | New. A no-op on the file engine |
| `Db::backup` | Writes a single-file `.tachyon` (below) |

## Backup, restore and conversion

- **Backup.** A cluster backup is a single-file database. A read snapshot is
  bulk-loaded, bottom-up and in key order, into a new file in today's format,
  which `Db::open` can open as it is. Writers carry on during a backup.
  - The meta page can only be written at the end, so a backup goes to a path,
    or to an `io::Write` through a temporary file.
  - Rows are decrypted only in memory and sealed again under the same key, or
    left plain with `BackupMode::Plaintext`.
- **Restore** into a cluster restores the backup to a temporary single file,
  as `Db::restore` does today, then loads it.
- **Conversion** is offline and works the same way in both directions:
  1. Open the source.
  2. Bulk-load every table into `<target>.new`. Rows are frozen and pages are
     written directly and synced, with no WAL.
  3. Sync, rename the source to `<source>.old`, then rename `<target>.new` into
     place.
  The conversion can be restarted after a crash: it finds the leftovers and
  finishes or rolls back.
- **Tool.** A `tachyon` binary in a separate workspace crate, with std-only
  argument parsing: `convert`, `backup`, `restore`, `vacuum`, `check`. Keys come
  from `--key-file`.

## Testing

The bar is the current suite, run against both engines.

- **Shared suite.** `common` opens either engine, and `model`, `api`,
  `index`, `record`, `migrate`, `backup` and `encryption` run against both.
- **Concurrency invariants**, with many threads, random operations, and the
  retry counts checked:
  - **Bank.** Every snapshot sees the same total.
  - **Counters.** No increment is lost.
  - **Repeatable reads.** A reader sees the same rows twice while writers run.
  - **List-append histories**, Elle-style, checked for G0, G1 and lost updates.
    Write skew is allowed.
- **Crash.** A faulty `Dir` drops or tears any unsynced write in any file.
  Crash points cover commits, checkpoints, vacuum, splits and the tag tree.
  After recovery the state must be a prefix that includes every acknowledged
  durable commit.
- **Kill.** A multi-threaded child process is killed with SIGKILL and
  reopened.
- **Damage.** Rot within `Protection` limits in segments, the WAL and
  `control`. Swapped, rolled-back and lost pages must be detected, encrypted
  or not.
- **Benchmarks.** N threads against the file engine and the cluster, measured
  with `perf` and the PMU, not wall-clock time alone.

## Phases

Each phase ends green, behind `cluster`, before the next starts.

1. `Dir`, segments, `control`, WAL with group commit and replay, buffer pool,
   checkpoints. Single writer, no row versions. Crash tests.
2. In-place B+tree with latches, page records, full page images, splits.
3. Xids, `xact/`, snapshots, visibility, conflicts, retries.
4. The `Tree` trait. Tables, the catalog, indexes, records and migrations on
   the cluster. `len` deltas.
5. Vacuum, freezing, page reclaim, autovacuum.
6. Encryption, the tag tree, `Protection` per segment.
7. Backup, restore, conversion, the `tachyon` tool.
8. Benchmarks and hardening.

A rough size is 8 to 12 thousand lines of engine plus tests, against about 15
thousand today.

## Risks

- **Version chains.** A hot key under a long reader grows a chain that can't
  be pruned. If one key's versions outgrow a quarter page, the oldest move to
  an overflow page chained from the entry.
- **Latch bugs.** Shared-state concurrency in safe Rust can still deadlock or
  race logically. Latches are always taken top-down and left to right, and
  that order is checked in debug builds. `loom` would test the latch protocol
  exhaustively, but it's a new dev-dependency to approve.
- **Checkpoint stalls.** Writing every dirty page at once spikes I/O. Spread
  the writes over the interval, as `checkpoint_completion_target` does.
