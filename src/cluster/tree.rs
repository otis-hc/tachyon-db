//! B+trees updated in place, at fixed roots.
//!
//! A tree's latch is shared by readers and by writers changing one leaf, who
//! take that leaf's frame lock; a split takes it exclusively. Leaves hold
//! version chains, and reads copy out the versions their snapshot sees.
//! There are no merges: an emptied leaf stays until its tree is dropped.

use std::{ops::Bound, sync::Arc};

use super::{
    mvcc::{self, Snapshot, Status},
    store::{FrameData, Store},
    wal::Record,
};
use crate::{
    Error, Result,
    btree::{MAX_DEPTH, Node, node::Branch, node::Entries, too_deep},
    num::{read, write},
    pager::NodePtr,
};

const fn corrupt() -> Error {
    Error::Corruption("malformed cluster tree")
}

/// Visible entries of one leaf, in key order, as a reader copies them out.
pub(crate) struct Batch {
    pub(crate) leaf: Arc<Node>,
    /// Where the next batch in the same direction starts, if anywhere.
    pub(crate) next: Option<Bound<Vec<u8>>>,
}

/// Which child of `branch` holds the first key a scan meets.
fn pick(branch: &Branch, from: Bound<&[u8]>, forward: bool) -> usize {
    match (from, forward) {
        (Bound::Unbounded, true) => 0,
        (Bound::Unbounded, false) => branch.children.len().saturating_sub(1),
        (Bound::Excluded(k), false) => match branch.keys.search(k) {
            Ok(i) | Err(i) => i,
        },
        (Bound::Included(k) | Bound::Excluded(k), _) => branch.child_index(k),
    }
}

fn within(key: &[u8], from: Bound<&[u8]>, forward: bool) -> bool {
    match (from, forward) {
        (Bound::Unbounded, _) => true,
        (Bound::Included(k), true) => key >= k,
        (Bound::Excluded(k), true) => key > k,
        (Bound::Included(k), false) => key <= k,
        (Bound::Excluded(k), false) => key < k,
    }
}

impl Store {
    const fn child(&self, page: u64) -> NodePtr {
        NodePtr {
            page,
            check: self.pager.pending_check(),
            txn: 0,
        }
    }

    /// Creates an empty tree for `xid` and returns its root.
    pub(crate) fn create_tree(&self, xid: u64) -> Result<u64> {
        let mut root = 0;
        self.restructure(&mut [], xid, |space| {
            root = space.take(1)?;
            space.trees.insert(root, xid);
            let leaf = Node::Leaf(Entries::default());
            Ok((vec![(root, leaf)], vec![Record::Tree { xid, root }]))
        })?;
        Ok(root)
    }

    /// The leaf that holds `key`, under a held latch.
    fn leaf_for(&self, root: u64, key: &[u8]) -> Result<(u64, Arc<super::store::Frame>)> {
        let mut page = root;
        for _ in 0..MAX_DEPTH {
            let frame = self.frame(page)?;
            let node = Arc::clone(&read(&frame.data).node);
            match &*node {
                Node::Branch(b) => page = b.child(b.child_index(key))?.page,
                Node::Leaf(_) => return Ok((page, frame)),
            }
        }
        Err(too_deep())
    }

    /// The payload of `key` that `snap` sees.
    pub(crate) fn get(&self, root: u64, key: &[u8], snap: &Snapshot) -> Result<Option<Vec<u8>>> {
        let latch = self.latch(root);
        let _shared = read(&latch);
        let (_, frame) = self.leaf_for(root, key)?;
        let node = Arc::clone(&read(&frame.data).node);
        let Node::Leaf(leaf) = &*node else {
            return Err(corrupt());
        };
        let Ok(i) = leaf.search(key) else {
            return Ok(None);
        };
        Ok(snap.visible(leaf.value(i))?.map(<[u8]>::to_vec))
    }

    /// The leaf a scan from `from` meets first, as `snap` sees it.
    pub(crate) fn scan(
        &self,
        root: u64,
        from: Bound<&[u8]>,
        forward: bool,
        snap: &Snapshot,
    ) -> Result<Batch> {
        let latch = self.latch(root);
        let _shared = read(&latch);
        let (mut page, mut low, mut high) = (root, None, None);
        for _ in 0..MAX_DEPTH {
            let frame = self.frame(page)?;
            let node = Arc::clone(&read(&frame.data).node);
            match &*node {
                Node::Branch(b) => {
                    let i = pick(b, from, forward);
                    if let Some(prev) = i.checked_sub(1) {
                        low = Some(b.keys.key(prev).to_vec());
                    }
                    if i < b.keys.len() {
                        high = Some(b.keys.key(i).to_vec());
                    }
                    page = b.child(i)?.page;
                }
                Node::Leaf(leaf) => {
                    let mut out = Entries::default();
                    for (key, chain) in leaf.entries() {
                        if within(key, from, forward)
                            && let Some(payload) = snap.visible(chain)?
                        {
                            out.insert(out.len(), key, payload)?;
                        }
                    }
                    let next = if forward {
                        high.map(Bound::Included)
                    } else {
                        low.map(Bound::Excluded)
                    };
                    return Ok(Batch {
                        leaf: Arc::new(Node::Leaf(out)),
                        next,
                    });
                }
            }
        }
        Err(too_deep())
    }

    /// Changes the chain of `key` to what `f` makes of it, if anything, and
    /// returns what else `f` returns. `f` may run more than once, so it
    /// shouldn't have effects.
    pub(crate) fn modify<T>(
        &self,
        root: u64,
        key: &[u8],
        xid: u64,
        status: &Status,
        mut f: impl FnMut(Option<&[u8]>) -> Result<(Option<Vec<u8>>, T)>,
    ) -> Result<T> {
        {
            let latch = self.latch(root);
            let _shared = read(&latch);
            let (page, frame) = self.leaf_for(root, key)?;
            let mut data = write(&frame.data);
            let Node::Leaf(leaf) = &*data.node else {
                return Err(corrupt());
            };
            let found = leaf.search(key);
            let (chain, out) = f(found.ok().map(|i| leaf.value(i)))?;
            let Some(chain) = chain else {
                return Ok(out);
            };
            let mut leaf = leaf.clone();
            match found {
                Ok(i) => drop(leaf.replace(i, &chain)?),
                Err(i) => leaf.insert(i, key, &chain)?,
            }
            let node = Node::Leaf(leaf);
            if node.encoded_size() <= self.page_size() {
                let change = Record::Set {
                    xid,
                    page,
                    key: key.to_vec(),
                    value: chain,
                };
                self.log_leaf(page, &mut data, node, xid, change)?;
                drop(data);
                return Ok(out);
            }
        }
        self.split(root, key, xid, status, f)
    }

    /// [`modify`](Self::modify) of a full leaf: prunes it, then splits it
    /// and its parents as far as they overflow, as one record.
    fn split<T>(
        &self,
        root: u64,
        key: &[u8],
        xid: u64,
        status: &Status,
        mut f: impl FnMut(Option<&[u8]>) -> Result<(Option<Vec<u8>>, T)>,
    ) -> Result<T> {
        let latch = self.latch(root);
        let _exclusive = write(&latch);
        let mut frames = Vec::new();
        let mut page = root;
        for depth in 0..=MAX_DEPTH {
            if depth == MAX_DEPTH {
                return Err(too_deep());
            }
            let frame = self.frame(page)?;
            let node = Arc::clone(&read(&frame.data).node);
            frames.push((page, frame));
            match &*node {
                Node::Branch(b) => page = b.child(b.child_index(key))?.page,
                Node::Leaf(_) => break,
            }
        }
        let mut held: Vec<(u64, std::sync::RwLockWriteGuard<'_, FrameData>)> =
            frames.iter().map(|(p, f)| (*p, write(&f.data))).collect();
        let Some((_, leaf_data)) = held.last() else {
            return Err(corrupt());
        };
        let Node::Leaf(leaf) = &*leaf_data.node else {
            return Err(corrupt());
        };
        let (mut leaf, dead) = prune(root, leaf, status)?;
        let found = leaf.search(key);
        let (chain, out) = f(found.ok().map(|i| leaf.value(i)))?;
        if let Some(chain) = &chain {
            match found {
                Ok(i) => drop(leaf.replace(i, chain)?),
                Err(i) => leaf.insert(i, key, chain)?,
            }
        }
        let page_size = self.page_size();
        let parents: Vec<(u64, Arc<Node>)> = held
            .iter()
            .rev()
            .skip(1)
            .map(|(p, d)| (*p, Arc::clone(&d.node)))
            .collect();
        let leaf_page = held.last().map_or(root, |(p, _)| *p);
        self.restructure(&mut held, xid, |space| {
            let mut nodes = Vec::new();
            let mut records = Vec::new();
            for (start, pages) in dead {
                space.give(start, pages)?;
                records.push(Record::Free { start, pages });
            }
            let mut node = Node::Leaf(leaf);
            let mut page = leaf_page;
            let mut parents = parents.into_iter();
            loop {
                let Some((parts, seps)) = node.split(page_size)? else {
                    nodes.push((page, node));
                    break;
                };
                if page == root {
                    let mut children = Vec::with_capacity(parts.len());
                    for part in parts {
                        let fresh = space.take(1)?;
                        children.push(self.child(fresh));
                        nodes.push((fresh, part));
                    }
                    nodes.push((root, Node::Branch(Branch::new(seps, children)?)));
                    break;
                }
                let mut parts = parts.into_iter();
                nodes.push((page, parts.next().ok_or_else(corrupt)?));
                let (parent_page, parent) = parents.next().ok_or_else(corrupt)?;
                let Node::Branch(parent) = &*parent else {
                    return Err(corrupt());
                };
                let mut branch = parent.clone();
                let at = branch
                    .children
                    .iter()
                    .position(|c| c.page == page)
                    .ok_or_else(corrupt)?;
                for (j, (part, sep)) in parts.zip(seps).enumerate() {
                    let fresh = space.take(1)?;
                    let slot = at.saturating_add(j);
                    branch.keys.insert(slot, &sep, &[])?;
                    branch
                        .children
                        .insert(slot.saturating_add(1), self.child(fresh));
                    nodes.push((fresh, part));
                }
                node = Node::Branch(branch);
                page = parent_page;
            }
            Ok((nodes, records))
        })?;
        Ok(out)
    }

    /// Prunes every leaf of a tree, freeing the blobs of the dead versions.
    pub(crate) fn vacuum_tree(&self, root: u64, status: &Status) -> Result<()> {
        let latch = self.latch(root);
        let _shared = read(&latch);
        for page in self.pages(root)? {
            let frame = self.frame(page)?;
            let mut held = [(page, write(&frame.data))];
            let [(_, data)] = &held;
            let changed = match &*data.node {
                Node::Leaf(leaf) => {
                    let (pruned, dead) = prune(root, leaf, status)?;
                    (!pruned.entries().eq(leaf.entries())).then_some((pruned, dead))
                }
                Node::Branch(_) => None,
            };
            let Some((pruned, dead)) = changed else {
                continue;
            };
            self.restructure(&mut held, 0, |space| {
                let mut records = Vec::new();
                for (start, pages) in dead {
                    space.give(start, pages)?;
                    records.push(Record::Free { start, pages });
                }
                Ok((vec![(page, Node::Leaf(pruned))], records))
            })?;
        }
        Ok(())
    }

    /// Every page of a tree, under a held latch.
    pub(crate) fn pages(&self, root: u64) -> Result<Vec<u64>> {
        let mut out = Vec::new();
        let mut todo = vec![(root, 0_usize)];
        while let Some((page, depth)) = todo.pop() {
            if depth > MAX_DEPTH {
                return Err(too_deep());
            }
            out.push(page);
            let node = Arc::clone(&read(&self.frame(page)?.data).node);
            if let Node::Branch(b) = &*node {
                todo.extend(b.children.iter().map(|c| (c.page, depth.saturating_add(1))));
            }
        }
        Ok(out)
    }

    /// Frees a tree no one can reach any more, with the blobs of its
    /// versions; those of aborted ones were freed by the abort.
    pub(crate) fn drop_tree(&self, root: u64, status: &Status) -> Result<()> {
        let latch = self.latch(root);
        let _exclusive = write(&latch);
        let pages = self.pages(root)?;
        let mut blobs = Vec::new();
        for &page in &pages {
            let node = Arc::clone(&read(&self.frame(page)?.data).node);
            if let Node::Leaf(leaf) = &*node {
                for (_, chain) in leaf.entries() {
                    for v in mvcc::decode(chain)? {
                        if !status.aborted(v.xmin) {
                            blobs.extend(super::blob_extents(root, v.payload)?);
                        }
                    }
                }
            }
        }
        self.release_tree(root, &pages, blobs)
    }
}

/// `leaf` without the versions `status` finds dead, and the blob extents of
/// those that were committed.
fn prune(root: u64, leaf: &Entries, status: &Status) -> Result<(Entries, Vec<(u64, u64)>)> {
    let mut out = Entries::default();
    let mut dead = Vec::new();
    for (key, chain) in leaf.entries() {
        let mut versions = mvcc::decode(chain)?;
        let mut payloads = Vec::new();
        status.prune(&mut versions, &mut |p| payloads.push(p.to_vec()));
        for p in payloads {
            dead.extend(super::blob_extents(root, &p)?);
        }
        if !versions.is_empty() {
            out.insert(out.len(), key, &mvcc::encode(&versions)?)?;
        }
    }
    Ok((out, dead))
}

impl Store {
    /// Hands `f` the payload of every version in a tree, visible or not.
    pub(crate) fn each_payload(
        &self,
        root: u64,
        f: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        let latch = self.latch(root);
        let _shared = read(&latch);
        for page in self.pages(root)? {
            let node = Arc::clone(&read(&self.frame(page)?.data).node);
            if let Node::Leaf(leaf) = &*node {
                for (_, chain) in leaf.entries() {
                    for v in mvcc::decode(chain)? {
                        f(v.payload)?;
                    }
                }
            }
        }
        Ok(())
    }
}
