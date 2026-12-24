//! The `cluster` engine: a database in a directory, with many writers.
//!
//! Data pages live in `base.<n>` segments and change in place, every change
//! logged first in `wal.<n>` segments; checkpoints write the changed pages and
//! record their checks in `meta.tachyon`. Rows are versioned (see [`mvcc`]),
//! so readers never wait and writers wait only on the leaf they change.

mod meta;
mod mvcc;
mod schema;
mod seg;
mod store;
mod tree;
mod txn;
mod vacuum;
mod wal;

use std::{
    collections::{BTreeSet, HashSet},
    ops::Bound,
    sync::{Arc, Mutex},
};

use self::{
    meta::{Control, Meta},
    mvcc::Xact,
    schema::Schema,
    seg::SegIo,
    store::{Space, Store, from_image},
    wal::{Record, Seal, Wal},
};
use crate::{
    Durability, Error, Options, Result,
    btree::{Node, max_inline, node::Entries},
    db::{create, read_header},
    io::{Dir, IoBackend, Protected},
    num::add,
    pager::{NodePtr, PageMap, Pager, meta::FIRST_DATA_PAGE},
};

pub(crate) use self::{
    mvcc::Snapshot,
    tree::Batch,
    txn::{ClusterRead, ClusterWrite},
};

/// The catalog tree's root, fixed at creation.
pub(crate) const CATALOG: u64 = FIRST_DATA_PAGE;
/// The root of the tree counting each tree's rows.
pub(crate) const COUNTS: u64 = FIRST_DATA_PAGE + 1;
const BASE: &str = "base";
const WAL: &str = "wal";
const BASE_SEGMENT: u64 = 1 << 30;
const WAL_SEGMENT: u64 = 64 << 20;

/// Payloads from this size on are stored as blobs, so a version chain has
/// room for several.
pub(crate) const fn max_payload(page_size: usize) -> usize {
    page_size >> 3
}

/// The longest version chain: what a leaf takes beside its key, with room for
/// two versions of the longest catalog entry, which replacing one needs.
const fn max_chain(page_size: usize) -> usize {
    max_inline(page_size).saturating_add(64)
}

/// The blob extents a payload of tree `root` refers to. Payloads of the
/// catalog and count trees are kept as they are, the others in stored form.
pub(crate) fn blob_extents(root: u64, payload: &[u8]) -> Result<Vec<(u64, u64)>> {
    if root == CATALOG || root == COUNTS {
        return Ok(Vec::new());
    }
    Ok(crate::blob::extents(payload)?
        .into_iter()
        .map(|e| (e.start, e.pages))
        .collect())
}

/// A cluster as one snapshot sees it, which is how a
/// [`Source`](crate::btree::Source) reads it.
#[derive(Clone, Copy)]
pub(crate) struct View<'a> {
    pub(crate) cluster: &'a Cluster,
    pub(crate) snap: &'a Snapshot,
}

impl View<'_> {
    /// The visible entry of `key`, alone on a leaf.
    pub(crate) fn get(&self, root: u64, key: &[u8]) -> Result<Option<Arc<Node>>> {
        self.cluster.store.get(root, key, self.snap, |payload| {
            let mut leaf = Entries::default();
            leaf.insert(0, key, payload)?;
            Ok(Arc::new(Node::Leaf(leaf)))
        })
    }

    pub(crate) fn scan(&self, root: u64, from: Bound<&[u8]>, forward: bool) -> Result<Batch> {
        self.cluster.scan(root, from, forward, self.snap)
    }
}

/// An open cluster database.
pub(crate) struct Cluster {
    pub(crate) store: Store,
    pub(crate) durability: Durability,
    pub(crate) schema: Schema,
    vacuuming: Mutex<()>,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster").finish_non_exhaustive()
    }
}

fn segment_of(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .is_some_and(|rest| rest.starts_with('.'))
}

fn ours(name: &str) -> bool {
    name == meta::FILE || segment_of(name, BASE) || segment_of(name, WAL)
}

/// `meta.tachyon` opened at a state older than its last durable one.
const fn lost_checkpoint() -> Error {
    Error::Corruption("meta.tachyon lost its last checkpoint")
}

impl Cluster {
    /// Opens the database in `dir`, creating it if `dir` holds none, and
    /// recovers what the log holds past the last checkpoint. One opened to be
    /// `restoring` opens again only after [`restored`](Self::restored).
    pub(crate) fn open(
        dir: impl Dir + 'static,
        mut options: Options,
        restoring: bool,
    ) -> Result<Self> {
        options.check()?;
        let dir: Arc<dyn Dir> = Arc::new(dir);
        let names = dir.list()?;
        if !names.iter().all(|name| ours(name)) {
            return Err(Error::InvalidOptions(
                "the directory holds files of no database",
            ));
        }
        let segments = names.iter().any(|name| name != meta::FILE);
        let meta = Meta::open(&*dir, &options, segments)?;
        // Durable before any segment exists, so a lost one is never taken
        // for an unfinished creation.
        dir.sync()?;
        if restoring {
            meta.set_restoring(true)?;
        } else if meta.restoring()? {
            return Err(Error::Corruption(
                "a restore into this directory never finished; delete it and restore again",
            ));
        }
        let encryption = options.encryption.take();
        let base = SegIo::new(Arc::clone(&dir), BASE, BASE_SEGMENT);
        let found = meta.control()?;
        let fresh = found.is_none();
        let wal_io = SegIo::new(Arc::clone(&dir), WAL, WAL_SEGMENT);
        // Records are logged only once creation is done.
        if fresh && names.iter().any(|name| segment_of(name, WAL)) && wal_io.size()? > 0 {
            return Err(lost_checkpoint());
        }
        let (mut control, (io, crypt)) = if let Some(control) = found {
            let (header, crypt, head) = read_header(&base, encryption.as_ref())?;
            (
                control,
                (Protected::new(Box::new(base), header, head), crypt),
            )
        } else {
            // An unfinished creation: start over.
            for name in dir.list()? {
                if name != meta::FILE {
                    dir.remove(&name)?;
                }
            }
            dir.sync()?;
            let control = Control {
                next_xid: 1,
                next_page: FIRST_DATA_PAGE,
                ..Control::default()
            };
            (
                control,
                create(Box::new(base), &options, encryption.as_ref())?,
            )
        };
        // Best effort: what's in memory is enough to run on.
        drop(io.heal_head());
        let pager = Pager::new(io, 0, crypt);
        let wal_key = |generation| pager.crypt().map(|c| c.wal_key(generation)).transpose();
        let seal = |generation| Ok::<_, Error>(Seal::new(generation, wal_key(generation)?));
        if meta.log_in_use(&control)? && !wal_io.reaches(control.redo)? {
            return Err(Error::Corruption(
                "the log is missing where recovery starts",
            ));
        }
        let mut replay = Replay::new(&control, pager.page_size());
        if fresh {
            for root in [CATALOG, COUNTS] {
                replay.space.take_at(root, 1)?;
                replay.pages.insert(root, Node::Leaf(Entries::default()));
            }
        }
        let log_seal = seal(control.log_generation)?;
        let end = wal::scan(&wal_io, &log_seal, control.redo, &mut |record| {
            replay.apply(record)
        })?;
        if control.log_generation != control.generation {
            // The last open got no further than this, so logged nothing.
            let last_seal = seal(control.generation)?;
            wal::scan(&wal_io, &last_seal, end, &mut |_| Err(lost_checkpoint()))?;
        }
        // The checkpoint below writes base pages over what only this log
        // can rebuild.
        wal::settle(&wal_io, control.redo, end)?;
        let (rebuilt, space, aborted, next_xid) = replay.finish()?;
        // Saved before anything is sealed under it; a creation saves it with
        // its first checkpoint.
        control.generation = add(control.generation, 1)?;
        if !fresh {
            meta.save_control(&control)?;
        }
        let generation = control.generation;
        let wal = Wal::new(wal_io, seal(generation)?, end, 0);
        let xact = Xact::new(next_xid, aborted);
        let store = Store::new(
            pager,
            wal,
            meta,
            xact,
            space,
            generation,
            options.cache_bytes,
        );
        store.install(rebuilt);
        store.checkpoint(true)?;
        Ok(Self {
            store,
            durability: options.durability,
            schema: Schema::default(),
            vacuuming: Mutex::new(()),
        })
    }

    /// Notes that a restore finished; everything it wrote must be durable.
    pub(crate) fn restored(&self) -> Result<()> {
        self.store.meta.set_restoring(false)
    }

    /// The pointer a table's metadata holds to tree `root`.
    pub(crate) const fn root(&self, page: u64) -> NodePtr {
        NodePtr {
            page,
            check: self.store.pager.pending_check(),
            txn: 0,
        }
    }

    /// The bytes of the base segments, and how many of them are free.
    pub(crate) fn space(&self) -> Result<(u64, u64)> {
        let io = self.store.pager.protected();
        let bytes = io.raw().size()?;
        let (next, free) = {
            let space = crate::num::lock(&self.store.space);
            (
                space.next,
                space
                    .free
                    .values()
                    .fold(0_u64, |sum, &n| sum.saturating_add(n)),
            )
        };
        let past_end = bytes.saturating_sub(io.stored_bytes(next));
        Ok((bytes, past_end.saturating_add(io.stored_bytes(free))))
    }

    /// Makes every commit so far durable.
    pub(crate) fn sync(&self) -> Result<()> {
        let wal = &self.store.wal;
        wal.sync(wal.end())
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        // Only shortens the next open's replay.
        self.store.close().ok();
    }
}

/// Rebuilds the state at the end of the log from the last checkpoint's.
struct Replay {
    page_size: usize,
    pages: PageMap<Node>,
    space: Space,
    committed: HashSet<u64>,
    aborted: HashSet<u64>,
    /// Ids with records past the checkpoint, or running at it.
    seen: BTreeSet<u64>,
    next_xid: u64,
}

const fn bad_log() -> Error {
    Error::Corruption("the log disagrees with the pages")
}

impl Replay {
    fn new(control: &Control, page_size: usize) -> Self {
        let space = Space {
            next: control.next_page,
            free: control.free.iter().copied().collect(),
            owned: control.owned.iter().cloned().collect(),
            trees: control.trees.iter().copied().collect(),
            ..Space::default()
        };
        Self {
            page_size,
            pages: PageMap::default(),
            space,
            committed: HashSet::new(),
            aborted: control.aborted.iter().copied().collect(),
            seen: control.owned.iter().map(|(xid, _)| *xid).collect(),
            next_xid: control.next_xid,
        }
    }

    fn apply(&mut self, record: Record) -> Result<()> {
        match record {
            Record::Image { xid, fresh, pages } => {
                if xid != 0 {
                    self.seen.insert(xid);
                }
                for page in fresh {
                    self.space.take_at(page, 1)?;
                }
                for (page, image) in pages {
                    self.pages.insert(page, from_image(&image, self.page_size)?);
                }
            }
            Record::Set {
                xid,
                page,
                key,
                value,
            } => {
                self.seen.insert(xid);
                let Some(Node::Leaf(leaf)) = self.pages.get_mut(&page) else {
                    return Err(bad_log());
                };
                match leaf.search(&key) {
                    Ok(i) => drop(leaf.replace(i, &value)?),
                    Err(i) => leaf.insert(i, &key, &value)?,
                }
            }
            Record::Commit { xid } => {
                self.seen.insert(xid);
                self.committed.insert(xid);
                self.space.owned.remove(&xid);
            }
            Record::Abort { xid } => {
                self.seen.insert(xid);
                self.aborted.insert(xid);
            }
            Record::Alloc { xid, start, pages } => {
                self.space.take_at(start, pages)?;
                self.forget(start, pages)?;
                if xid != 0 {
                    self.seen.insert(xid);
                    self.space
                        .owned
                        .entry(xid)
                        .or_default()
                        .push((start, pages));
                }
            }
            Record::Free { start, pages } => {
                self.space.give(start, pages)?;
                self.forget(start, pages)?;
            }
            Record::Tree { xid, root } => {
                self.seen.insert(xid);
                self.space.trees.insert(root, xid);
            }
            Record::Untree { root } => {
                self.space.trees.remove(&root);
            }
            Record::Synced { .. } => {}
        }
        Ok(())
    }

    /// Drops rebuilt pages that stopped being tree pages, so no checkpoint
    /// writes them over what took their place.
    fn forget(&mut self, start: u64, pages: u64) -> Result<()> {
        let end = add(start, pages)?;
        if pages <= crate::num::to_u64(self.pages.len()) {
            for page in start..end {
                self.pages.remove(&page);
            }
        } else {
            self.pages.retain(|&page, _| page < start || page >= end);
        }
        Ok(())
    }

    /// The pages, the space, the aborted ids and the next id. Whatever was
    /// running when the log ends was cut off by the crash, so it aborted.
    fn finish(mut self) -> Result<(PageMap<Node>, Space, HashSet<u64>, u64)> {
        for (xid, extents) in std::mem::take(&mut self.space.owned) {
            if self.committed.contains(&xid) {
                continue;
            }
            for (start, pages) in extents {
                self.space.give(start, pages)?;
                self.forget(start, pages)?;
            }
        }
        let next = self
            .seen
            .last()
            .map_or(Ok(0), |&x| add(x, 1))?
            .max(self.next_xid);
        for xid in &self.seen {
            if !self.committed.contains(xid) {
                self.aborted.insert(*xid);
            }
        }
        Ok((self.pages, self.space, self.aborted, next))
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;
    use crate::{Db, WriteTxn, io::MemoryDir, num::lock};

    /// Vacuums, then returns the pages in use or free, in order.
    fn pages(cluster: &Arc<Cluster>) -> (Vec<(u64, u64)>, u64) {
        cluster.vacuum().unwrap();
        let store = &cluster.store;
        let (mut pages, trees, next) = {
            let space = lock(&store.space);
            assert!(space.owned.is_empty());
            let free: Vec<_> = space.free.iter().map(|(&s, &n)| (s, n)).collect();
            let trees: Vec<u64> = space.trees.keys().copied().collect();
            (free, trees, space.next)
        };
        for root in [CATALOG, COUNTS].into_iter().chain(trees) {
            pages.extend(store.pages(root).unwrap().iter().map(|&p| (p, 1)));
            store
                .each_payload(root, &mut |payload| {
                    pages.extend(blob_extents(root, payload)?);
                    Ok(())
                })
                .unwrap();
        }
        pages.sort_unstable();
        (pages, next)
    }

    fn change(tx: &WriteTxn) -> Result<()> {
        let mut table = tx.table::<u8, [u8]>(["a", "b"][rand::random_range(0..2)])?;
        let (key, value) = (rand::random_range(0..40), vec![7; 1 << 22]);
        let long = &value[..rand::random_range(0..value.len())];
        let short = &value[..rand::random_range(0..1 << rand::random_range(1..=16))];
        match rand::random_range(0..8) {
            0 => tx.delete_table("b").map(drop),
            1 => table.remove_range(key..).map(drop),
            2 => table.remove(key).map(drop),
            // Never finished, so discarded.
            3 => Ok(table.writer(key)?.write_all(long)?),
            4 => table.insert(key, long).map(drop),
            _ => table.insert(key, short).map(drop),
        }
    }

    /// Overlapping transactions that commit, abort, conflict and abandon
    /// blobs, with vacuums and crashes, never leave a page used twice, and
    /// leak none but what a crash cuts a transaction off from freeing.
    #[test]
    fn every_page_is_used_once_or_free() {
        let options = Options {
            durability: Durability::Eventual,
            ..Options::default()
        };
        let mut dir = MemoryDir::new();
        for crashes in [0, 1, 2].repeat(4) {
            if crashes == 0 {
                dir = MemoryDir::with_crash_simulation();
            }
            let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
            let cluster = Arc::clone(db.cluster().unwrap());
            let mut open: Vec<WriteTxn> = Vec::new();
            for _ in 0..150 {
                if open.len() < 3 {
                    open.push(db.begin_write().unwrap());
                }
                let i = rand::random_range(0..open.len());
                match (change(&open[i]), rand::random_range(0..8_u8)) {
                    (Ok(()), 0) => open.swap_remove(i).commit().unwrap(),
                    (Ok(()), 1) => db.compact().unwrap(),
                    (Ok(()), 2..) => {}
                    (Err(Error::WriteConflict), _) => drop(open.swap_remove(i)),
                    (Err(e), _) => panic!("{e}"),
                }
            }
            let after = dir.crash(|_, _| rand::random_bool(0.5));
            drop(open);
            let (pages, next) = pages(&cluster);
            let mut end = FIRST_DATA_PAGE;
            for (start, n) in pages {
                assert!(start >= end, "page {start} is used twice");
                assert!(start == end || crashes > 0, "page {end} leaked");
                end = start + n;
            }
            assert!(end <= next);
            dir = after;
        }
    }

    /// Fails if a page is used twice, or used and free.
    fn check_pages(cluster: &Arc<Cluster>) {
        let mut end = FIRST_DATA_PAGE;
        for (start, n) in pages(cluster).0 {
            assert!(start >= end, "page {start} is used twice");
            end = start + n;
        }
    }

    /// One change logs several records, and a power loss can cut the log
    /// between any two of them. No page may end up used twice.
    #[test]
    fn a_log_cut_inside_a_change_reuses_no_page() {
        let options = Options {
            durability: Durability::Eventual,
            ..Options::default()
        };
        for _ in 0..8 {
            let dir = MemoryDir::new();
            let db = Db::open_dir(dir.clone(), options.clone()).unwrap();
            let fill = |name: &str| {
                db.write(|tx| {
                    let mut table = tx.table::<u16, [u8]>(name)?;
                    for _ in 0..200 {
                        let len = rand::random_range(0..1 << rand::random_range(1..=13));
                        table.insert(rand::random_range(0..300), &vec![7; len][..])?;
                    }
                    Ok(())
                })
                .unwrap();
            };
            fill("a");
            fill("b");
            db.sync().unwrap();
            db.write(|tx| tx.delete_table("a").map(drop)).unwrap();
            fill("b");
            db.write(|tx| tx.table::<u16, [u8]>("b")?.remove_range(50..250))
                .unwrap();
            db.compact().unwrap();
            db.write(|tx| tx.table::<u8, u8>("c").map(drop)).unwrap();
            let wal = &db.cluster().unwrap().store.wal;
            let durable = wal.synced();
            db.sync().unwrap();
            for _ in 0..40 {
                let cut = rand::random_range(durable..=wal.end());
                let crashed = dir.crash(|_, _| true);
                crashed.file("wal.00000000").unwrap().truncate(cut).unwrap();
                let db = Db::open_dir(crashed, options.clone()).unwrap();
                check_pages(db.cluster().unwrap());
                fill_and_check(&db);
            }
        }
    }

    /// A table with the longest metadata the catalog takes can be replaced in
    /// one transaction, which leaves two versions of its entry.
    #[test]
    fn replaces_the_longest_catalog_entry() {
        let db = Db::open_dir(MemoryDir::new(), Options::default()).unwrap();
        let create = |tx: &WriteTxn, len| tx.open_table("t", "u8", &"v".repeat(len)).map(drop);
        let longest = (1..1024)
            .rev()
            .find(|&len| create(&db.begin_write().unwrap(), len).is_ok())
            .unwrap();
        db.write(|tx| create(tx, longest)).unwrap();
        let tx = db.begin_write().unwrap();
        tx.delete_table("t").unwrap();
        create(&tx, longest).unwrap();
        tx.commit().unwrap();
    }

    /// New rows, then a vacuum, over whatever a crash left free.
    fn fill_and_check(db: &Db) {
        db.write(|tx| {
            let mut table = tx.table::<u16, [u8]>("d")?;
            (0..200).try_for_each(|k| table.insert(k, &vec![7; 600][..]).map(drop))
        })
        .unwrap();
        check_pages(db.cluster().unwrap());
    }
}
