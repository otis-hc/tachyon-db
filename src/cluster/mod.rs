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
    sync::Arc,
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
    btree::{Node, node::Entries},
    db::{create, read_header},
    io::{Dir, Protected},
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
        let Some(payload) = self.cluster.get(root, key, self.snap)? else {
            return Ok(None);
        };
        let mut leaf = Entries::default();
        leaf.insert(0, key, &payload)?;
        Ok(Some(Arc::new(Node::Leaf(leaf))))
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
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster").finish_non_exhaustive()
    }
}

fn ours(name: &str) -> bool {
    name == meta::FILE
        || [BASE, WAL]
            .iter()
            .any(|p| name.strip_prefix(p).is_some_and(|r| r.starts_with('.')))
}

impl Cluster {
    /// Opens the database in `dir`, creating it if `dir` holds none, and
    /// recovers what the log holds past the last checkpoint.
    pub(crate) fn open(dir: Arc<dyn Dir>, mut options: Options) -> Result<Self> {
        options.check()?;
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
        let encryption = options.encryption.take();
        let base = SegIo::new(Arc::clone(&dir), BASE, BASE_SEGMENT);
        let found = meta.control()?;
        let fresh = found.is_none();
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
        // Saved before anything is sealed under it; a creation saves it with
        // its first checkpoint.
        control.generation = add(control.generation, 1)?;
        if !fresh {
            meta.save(&control, &[], &[])?;
        }
        let pager = Pager::new(io, 0, crypt);
        let wal_key = |generation| pager.crypt().map(|c| c.wal_key(generation)).transpose();
        let wal_io = SegIo::new(dir, WAL, WAL_SEGMENT);
        let old_seal = Seal::new(control.log_generation, wal_key(control.log_generation)?);
        let (records, end) = wal::scan(&wal_io, &old_seal, control.redo)?;
        // The checkpoint below writes base pages over what only this log
        // can rebuild.
        wal::settle(&wal_io, control.redo, end)?;
        let mut replay = Replay::new(&control, pager.page_size());
        if fresh {
            for root in [CATALOG, COUNTS] {
                replay.space.take_at(root, 1)?;
                replay.pages.insert(root, Node::Leaf(Entries::default()));
            }
        }
        for (_, record) in records {
            replay.apply(record)?;
        }
        let (rebuilt, space, aborted, next_xid) = replay.finish()?;
        let generation = control.generation;
        let wal = Wal::new(wal_io, Seal::new(generation, wal_key(generation)?), end, 0);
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
        })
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
        self.store.checkpoint(true).ok();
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
