//! Transactions over the cluster's trees.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
    sync::Arc,
};

use super::{
    CATALOG, COUNTS, Cluster, blob_extents, max_chain,
    mvcc::{self, Change, Snapshot},
    tree::Batch,
    vacuum::Dead,
};
use crate::{
    Durability, Error, Result,
    blob::{Extent, Place},
    num::{add, lock},
    pager::Pager,
};

/// The count tree's key for a tree's rows added or removed by `xid`; 0 for
/// the folded sum of them.
const fn count_key(root: u64, xid: u64) -> [u8; 16] {
    let mut key = [0; 16];
    let (head, tail) = key.split_at_mut(8);
    head.copy_from_slice(&root.to_be_bytes());
    tail.copy_from_slice(&xid.to_be_bytes());
    key
}

fn decode_count(payload: &[u8]) -> Result<i64> {
    let bytes = payload
        .try_into()
        .map_err(|_| Error::Corruption("malformed row count"))?;
    Ok(i64::from_le_bytes(bytes))
}

impl Cluster {
    pub(crate) fn scan(
        &self,
        root: u64,
        from: Bound<&[u8]>,
        forward: bool,
        snap: &Snapshot,
    ) -> Result<Batch> {
        self.store.scan(root, from, forward, snap)
    }

    /// Every visible count row of `root`, with its key.
    pub(crate) fn counts(&self, root: u64, snap: &Snapshot) -> Result<Vec<(Vec<u8>, i64)>> {
        let first = count_key(root, 0);
        let mut from = Bound::Included(first.to_vec());
        let mut out = Vec::new();
        loop {
            let batch = self.scan(COUNTS, from.as_ref().map(Vec::as_slice), true, snap)?;
            let crate::btree::Node::Leaf(leaf) = &*batch.leaf else {
                return Err(Error::Corruption("malformed row count"));
            };
            for (key, payload) in leaf.entries() {
                if key.get(..8) != first.get(..8) {
                    return Ok(out);
                }
                out.push((key.to_vec(), decode_count(payload)?));
            }
            match batch.next {
                Some(next) => from = next,
                None => return Ok(out),
            }
        }
    }

    /// Rows in `root` as `snap` sees them, before its own changes.
    fn count(&self, root: u64, snap: &Snapshot) -> Result<i64> {
        Ok(self
            .counts(root, snap)?
            .into_iter()
            .fold(0, |sum, (_, n)| sum.saturating_add(n)))
    }
}

#[derive(Debug)]
pub(crate) struct ClusterRead {
    pub(crate) cluster: Arc<Cluster>,
    pub(crate) snap: Snapshot,
}

impl ClusterRead {
    pub(crate) fn begin(cluster: &Arc<Cluster>) -> Self {
        Self {
            snap: cluster.store.xact.begin_read(),
            cluster: Arc::clone(cluster),
        }
    }

    pub(crate) fn len(&self, root: u64) -> Result<u64> {
        let n = self.cluster.count(root, &self.snap)?;
        Ok(u64::try_from(n).unwrap_or(0))
    }
}

#[derive(Debug)]
pub(crate) struct ClusterWrite {
    pub(crate) cluster: Arc<Cluster>,
    pub(crate) snap: Snapshot,
    /// Rows added to each tree, less those removed.
    deltas: RefCell<BTreeMap<u64, i64>>,
    /// The rows this deleted, by tree.
    dead: RefCell<BTreeMap<u64, Dead>>,
    /// Trees whose rows this wrote, as noted in the cluster's schema.
    trees: RefCell<BTreeSet<u64>>,
    wrote: Cell<bool>,
    blobs: Cell<bool>,
    /// Pages taken for blobs that none has filled yet: a start and a count.
    lease: Cell<(u64, u64)>,
    done: Cell<bool>,
}

impl ClusterWrite {
    pub(crate) fn begin(cluster: &Arc<Cluster>) -> Self {
        Self {
            snap: cluster.store.xact.begin_write(),
            cluster: Arc::clone(cluster),
            deltas: RefCell::default(),
            dead: RefCell::default(),
            trees: RefCell::default(),
            wrote: Cell::new(false),
            blobs: Cell::new(false),
            lease: Cell::default(),
            done: Cell::new(false),
        }
    }

    pub(crate) const fn xid(&self) -> u64 {
        self.snap.xid
    }

    pub(crate) fn len(&self, root: u64) -> Result<u64> {
        // The snapshot may see counts of a dropped tree at a new one's root.
        let created = lock(&self.cluster.store.space).trees.get(&root) == Some(&self.snap.xid);
        let n = if created {
            0
        } else {
            self.cluster.count(root, &self.snap)?
        };
        let own = self.deltas.borrow().get(&root).copied().unwrap_or(0);
        Ok(u64::try_from(n.saturating_add(own)).unwrap_or(0))
    }

    /// Stores `stored` under `key`; returns whether it replaced a row.
    pub(crate) fn put(&self, root: u64, key: &[u8], stored: &[u8]) -> Result<bool> {
        let replaced = self.change(root, key, Change::Put(stored))?;
        if !replaced {
            self.count(root, 1);
        }
        Ok(replaced)
    }

    /// Deletes `key`; returns whether it was there.
    pub(crate) fn delete(&self, root: u64, key: &[u8]) -> Result<bool> {
        let deleted = self.change(root, key, Change::Delete)?;
        if deleted {
            self.count(root, -1);
        }
        Ok(deleted)
    }

    fn count(&self, root: u64, n: i64) {
        if root == CATALOG || root == COUNTS {
            return;
        }
        let mut deltas = self.deltas.borrow_mut();
        let delta = deltas.entry(root).or_default();
        *delta = delta.saturating_add(n);
    }

    /// Applies `change` and frees the blobs it dropped; returns whether the
    /// key had a row this transaction saw.
    fn change(&self, root: u64, key: &[u8], change: Change<'_>) -> Result<bool> {
        self.wrote.set(true);
        let store = &self.cluster.store;
        let status = store.xact.status();
        // After `status`: a commit whose sync failed is never seen, but no
        // snapshot of its own keeps what it replaced from being pruned.
        store.wal.check()?;
        let first = root != CATALOG && root != COUNTS && self.trees.borrow_mut().insert(root);
        if first && let Err(e) = self.cluster.schema.write(root, &self.snap, &status) {
            self.trees.borrow_mut().remove(&root);
            return Err(e);
        }
        let max = max_chain(store.page_size());
        let applied = store.modify(root, key, self.snap.xid, &status, |chain| {
            let mut applied = mvcc::apply(&self.snap, &status, chain, change)?;
            let chain = applied.chain.take();
            // Too many versions others may still read: the write waits for them.
            if chain.as_ref().is_some_and(|c| c.len() > max) {
                return Err(Error::WriteConflict);
            }
            Ok((chain, applied))
        })?;
        let mut dropped = Vec::new();
        for payload in &applied.dropped {
            dropped.extend(blob_extents(root, payload)?);
        }
        store.free(&dropped)?;
        // A replaced small row goes when its leaf fills up; a large one would
        // keep its pages until then.
        if applied.existed && (matches!(change, Change::Delete) || self.blobs.get()) {
            self.dead.borrow_mut().entry(root).or_default().add(key);
        }
        store.checkpoint_if_full();
        Ok(applied.existed)
    }

    /// Folds `root`'s count rows into one, or with `gone` deletes them.
    pub(crate) fn fold_counts(&self, root: u64, gone: bool) -> Result<()> {
        let rows = self.cluster.counts(root, &self.snap)?;
        let folded = count_key(root, 0);
        if !gone
            && rows.len() < 2
            && rows
                .iter()
                .all(|(key, _)| key.as_slice() == folded.as_slice())
        {
            return Ok(());
        }
        let mut sum = 0_i64;
        for (key, n) in rows {
            sum = sum.saturating_add(n);
            self.change(COUNTS, &key, Change::Delete)?;
        }
        if !gone {
            self.change(COUNTS, &folded, Change::Put(&sum.to_le_bytes()))?;
        }
        Ok(())
    }

    /// Notes that this changes the table of tree `root` beyond its rows.
    pub(crate) fn alter(&self, root: u64) -> Result<()> {
        let status = self.cluster.store.xact.status();
        self.cluster.schema.alter(root, &self.snap, &status)
    }

    /// Creates an empty tree, freed by vacuum unless the catalog refers to it.
    pub(crate) fn create_tree(&self) -> Result<u64> {
        self.wrote.set(true);
        self.cluster.store.create_tree(self.snap.xid)
    }

    /// Where this transaction's blobs go.
    pub(crate) fn place(&self) -> BlobPlace<'_> {
        self.wrote.set(true);
        self.blobs.set(true);
        BlobPlace(self)
    }

    /// Commits: once this returns, every snapshot taken after sees the
    /// changes, and with [`Durability::Immediate`] a crash doesn't lose them.
    /// Fails with nothing committed if the transaction was dropped already.
    pub(crate) fn commit(&self) -> Result<()> {
        let xid = self.snap.xid;
        let store = &self.cluster.store;
        if self.done.get() {
            return Err(Error::TransactionFailed);
        }
        if !self.wrote.get() {
            self.done.set(true);
            store.xact.end(xid, false);
            self.cluster.tidy();
            return Ok(());
        }
        let deltas = std::mem::take(&mut *self.deltas.borrow_mut());
        for (&root, &delta) in &deltas {
            if delta != 0 {
                self.change(
                    COUNTS,
                    &count_key(root, xid),
                    Change::Put(&delta.to_le_bytes()),
                )?;
            }
        }
        if self.blobs.get() {
            store.pager.sync()?;
        }
        let (start, spare) = self.lease.take();
        if spare > 0 {
            store.free(&[(start, spare)])?;
        }
        let (end, gave) = store.log_commit(xid)?;
        // Logged: no longer this transaction's to abort.
        self.done.set(true);
        if self.cluster.durability == Durability::Immediate {
            store.sync_log(end, gave)?;
        }
        store.committed(xid);
        store.checkpoint_if_due();
        store.dead.committed(self.dead.take(), deltas.into_keys());
        self.cluster.tidy();
        Ok(())
    }
}

impl Drop for ClusterWrite {
    fn drop(&mut self) {
        if self.done.get() {
            return;
        }
        let store = &self.cluster.store;
        if !self.wrote.get() {
            store.xact.end(self.snap.xid, false);
        } else if store.abort(self.snap.xid).is_err() {
            store.xact.end(self.snap.xid, true);
        }
    }
}

/// Allocates a write transaction's blob pages, growing its last extent when
/// the pages after it are free. Where another blob is in the way it takes half
/// as many as the blob has already, so blobs written side by side stay few
/// extents each, which a reference has to list; the commit frees what's left.
pub(crate) struct BlobPlace<'a>(&'a ClusterWrite);

impl Place for BlobPlace<'_> {
    fn place(&mut self, _: &Pager, extents: &[Extent], run: u64) -> Result<(u64, u64)> {
        let tx = self.0;
        let (mut start, mut left) = tx.lease.get();
        if left == 0 {
            let at = extents.last().and_then(|e| e.start.checked_add(e.pages));
            let written: u64 = extents.iter().map(|e| e.pages).sum();
            let store = &tx.cluster.store;
            (start, left) = store.alloc(tx.snap.xid, run, at, written >> 1)?;
        }
        let placed = run.min(left);
        let rest = add(start, placed)?;
        tx.lease.set((rest, left.saturating_sub(placed)));
        Ok((start, placed))
    }
}
