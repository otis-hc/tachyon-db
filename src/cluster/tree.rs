//! B+trees updated in place, at fixed roots.
//!
//! A tree's latch is shared by readers and by writers changing one leaf, who
//! take that leaf's frame lock; a split takes it exclusively. Leaves hold
//! version chains. Readers pin a leaf and borrow the visible payloads.
//! There are no merges, but vacuum unlinks emptied leaves.

use std::{
    collections::HashSet,
    ops::Bound,
    sync::{Arc, MutexGuard},
};

use super::{
    mvcc::{self, Snapshot, Status},
    store::{Frame, FrameData, Space, Store},
    vacuum::BATCH,
    wal::Record,
};
use crate::{
    Error, Result,
    btree::{Entry, MAX_DEPTH, Node, node::Branch, node::Entries, too_deep},
    crypto::Wiped,
    num::{lock, read, write},
    pager::NodePtr,
};

const fn corrupt() -> Error {
    Error::Corruption("malformed cluster tree")
}

/// A scan pins one leaf at a time. After a split or vacuum the next leaf
/// may have moved, so resume at its separator.
pub(crate) struct Batch {
    root: u64,
    forward: bool,
    leaf: Arc<Node>,
    indices: std::ops::Range<usize>,
    last: Option<usize>,
    whole: bool,
    next: Option<Vec<u8>>,
}

impl Batch {
    pub(crate) fn last_key(&self) -> Option<&[u8]> {
        self.last.map(|i| self.leaf.key(i))
    }

    pub(crate) fn step(&mut self, view: super::View<'_>, forward: bool) -> Result<Option<Entry>> {
        if self.forward != forward {
            return Err(corrupt());
        }
        loop {
            while let Some(i) = if forward {
                self.indices.next()
            } else {
                self.indices.next_back()
            } {
                if let Some(entry) = Entry::visible(&self.leaf, i, view.snap)? {
                    self.last = Some(i);
                    return Ok(Some(entry));
                }
            }
            if self.whole
                && self.last.is_none()
                && let Node::Leaf(leaf) = &*self.leaf
            {
                view.cluster.store.dead.passed(self.root, leaf);
            }
            let Some(next) = self.next.take() else {
                return Ok(None);
            };
            let from = if forward {
                Bound::Included(next.as_slice())
            } else {
                Bound::Excluded(next.as_slice())
            };
            *self = view.scan(self.root, from, forward)?;
        }
    }
}

/// The first key and the last, if bounded.
type Range<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

/// A leaf and the separator in the scan direction.
struct Reached {
    page: u64,
    frame: Arc<Frame>,
    next: Option<Vec<u8>>,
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
    fn leaf_for(&self, root: u64, key: &[u8]) -> Result<(u64, Arc<Frame>)> {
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

    pub(crate) fn get(&self, root: u64, key: &[u8], snap: &Snapshot) -> Result<Option<Entry>> {
        let latch = self.latch(root);
        let _shared = read(&latch);
        let (_, frame) = self.leaf_for(root, key)?;
        let data = read(&frame.data);
        let Node::Leaf(leaf) = &*data.node else {
            return Err(corrupt());
        };
        let Ok(i) = leaf.search(key) else {
            return Ok(None);
        };
        Entry::visible(&data.node, i, snap)
    }

    /// The leaf a scan from `from` meets first, under a held latch.
    fn reach(&self, root: u64, from: Bound<&[u8]>, forward: bool) -> Result<Reached> {
        let (mut page, mut next) = (root, None);
        for _ in 0..MAX_DEPTH {
            let frame = self.frame(page)?;
            let node = Arc::clone(&read(&frame.data).node);
            let Node::Branch(b) = &*node else {
                return Ok(Reached { page, frame, next });
            };
            let i = pick(b, from, forward);
            let separator = if forward {
                (i < b.keys.len()).then_some(i)
            } else {
                i.checked_sub(1)
            };
            if let Some(slot) = separator {
                let key = b.keys.key(slot);
                // A bad separator must not send the scan back to this leaf.
                let advances = match (from, forward) {
                    (Bound::Unbounded, _) => true,
                    (Bound::Included(k) | Bound::Excluded(k), true) => key > k,
                    (Bound::Included(k), false) => key <= k,
                    (Bound::Excluded(k), false) => key < k,
                };
                if !advances {
                    return Err(corrupt());
                }
                key.clone_into(next.get_or_insert_default());
            }
            page = b.child(i)?.page;
        }
        Err(too_deep())
    }

    pub(crate) fn scan(&self, root: u64, from: Bound<&[u8]>, forward: bool) -> Result<Batch> {
        let latch = self.latch(root);
        let _shared = read(&latch);
        let reached = self.reach(root, from, forward)?;
        let node = Arc::clone(&read(&reached.frame.data).node);
        let Node::Leaf(leaf) = &*node else {
            return Err(corrupt());
        };
        let indices = match from {
            Bound::Unbounded => 0..leaf.len(),
            Bound::Included(key) | Bound::Excluded(key) => {
                let after = matches!(
                    (from, forward),
                    (Bound::Excluded(_), true) | (Bound::Included(_), false)
                );
                let pos = match leaf.search(key) {
                    Ok(i) if after => i.saturating_add(1),
                    Ok(i) | Err(i) => i,
                };
                if forward { pos..leaf.len() } else { 0..pos }
            }
        };
        Ok(Batch {
            root,
            forward,
            whole: indices.len() == leaf.len(),
            leaf: node,
            indices,
            last: None,
            next: reached.next,
        })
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
            let node = Arc::make_mut(&mut data.node);
            let Node::Leaf(leaf) = node else {
                return Err(corrupt());
            };
            let old = match found {
                Ok(i) => {
                    let old = Wiped(leaf.value(i).to_vec());
                    leaf.replace(i, &chain)?;
                    Some(old)
                }
                Err(i) => {
                    leaf.insert(i, key, &chain)?;
                    None
                }
            };
            if node.encoded_size() <= self.page_size() {
                let change = Record::Set {
                    xid,
                    page,
                    key: key.to_vec(),
                    value: chain,
                };
                self.log_leaf(page, &mut data, xid, change)?;
                drop(data);
                return Ok(out);
            }
            // Never logged: undone, for the split to make afresh.
            if let Node::Leaf(leaf) = node {
                match (found, old) {
                    (Ok(i), Some(old)) => leaf.replace(i, &old)?,
                    (Ok(i) | Err(i), _) => leaf.remove(i)?,
                }
            }
            drop(data);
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
                Ok(i) => leaf.replace(i, chain)?,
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
            Ok((nodes, give(space, dead)?))
        })?;
        Ok(out)
    }

    /// [`sweep`](Self::sweep)s a whole tree.
    pub(crate) fn vacuum_tree(&self, root: u64, status: &Status) -> Result<()> {
        let mut from = None;
        loop {
            self.checkpoint_if_full();
            let no_checkpoint = lock(&self.checkpointing);
            from = self.sweep(root, from.as_deref(), None, status, &no_checkpoint)?;
            if from.is_none() {
                return Ok(());
            }
        }
    }

    /// Prunes the leaves that hold the keys `from..=to`, freeing the blobs of
    /// the dead versions, and unlinks those left empty. Stops after
    /// [`BATCH`] and returns the key to go on from, if any are left.
    ///
    /// Latches the tree leaf by leaf: a split waiting for all of them would
    /// hold up every reader behind it. Splits in between only move rows within
    /// the leaves already pruned, or within those still ahead.
    pub(crate) fn sweep(
        &self,
        root: u64,
        from: Option<&[u8]>,
        to: Option<&[u8]>,
        status: &Status,
        no_checkpoint: &MutexGuard<'_, ()>,
    ) -> Result<Option<Vec<u8>>> {
        let mut next = from.map(<[u8]>::to_vec);
        let mut empty = HashSet::new();
        for _ in 0..BATCH {
            let latch = self.latch(root);
            let _shared = read(&latch);
            let at = next.as_deref().map_or(Bound::Unbounded, Bound::Included);
            let leaf = self.reach(root, at, true)?;
            if self.vacuum_leaf(root, leaf.page, &leaf.frame, status)? {
                empty.insert(leaf.page);
            }
            next = leaf
                .next
                .filter(|high| to.is_none_or(|to| high.as_slice() <= to));
            if next.is_none() {
                break;
            }
        }
        self.unlink(root, &empty, (from, next.as_deref().or(to)), no_checkpoint)?;
        Ok(next)
    }

    /// Prunes one leaf, and returns whether that leaves it empty.
    fn vacuum_leaf(&self, root: u64, page: u64, frame: &Frame, status: &Status) -> Result<bool> {
        let mut held = [(page, write(&frame.data))];
        let [(_, data)] = &held;
        let Node::Leaf(leaf) = &*data.node else {
            return Err(corrupt());
        };
        let (pruned, dead) = prune(root, leaf, status)?;
        let empty = pruned.len() == 0;
        if !pruned.entries().eq(leaf.entries()) {
            self.restructure(&mut held, 0, |space| {
                Ok((vec![(page, Node::Leaf(pruned))], give(space, dead)?))
            })?;
        }
        Ok(empty)
    }

    /// Frees those leaves of `empty`, all within `range`, that are still empty,
    /// and the branches left without children. Scans hold on to keys, not
    /// pages, so none is lost by this. No checkpoint may run, as in
    /// [`release_tree`](Self::release_tree).
    fn unlink(
        &self,
        root: u64,
        empty: &HashSet<u64>,
        range: Range<'_>,
        _no_checkpoint: &MutexGuard<'_, ()>,
    ) -> Result<()> {
        if empty.is_empty() {
            return Ok(());
        }
        let latch = self.latch(root);
        let _exclusive = write(&latch);
        let (mut page, mut height) = (root, 0_usize);
        loop {
            let node = Arc::clone(&read(&self.frame(page)?.data).node);
            let Node::Branch(b) = &*node else {
                break;
            };
            if height >= MAX_DEPTH {
                return Err(too_deep());
            }
            page = b.child(0)?.page;
            height = height.saturating_add(1);
        }
        let (mut nodes, mut freed) = (Vec::new(), Vec::new());
        let bare = self.cut(root, height, empty, range, &mut nodes, &mut freed)?;
        if freed.is_empty() {
            return Ok(());
        }
        if bare {
            nodes.push((root, Node::Leaf(Entries::default())));
        }
        let frames: Vec<(u64, Arc<Frame>)> = nodes
            .iter()
            .map(|&(page, _)| Ok((page, self.frame(page)?)))
            .collect::<Result<_>>()?;
        let mut held: Vec<_> = frames.iter().map(|(p, f)| (*p, write(&f.data))).collect();
        self.restructure(&mut held, 0, |space| {
            // Before they are free, or this drops what takes them next.
            self.forget(&freed);
            let extents = freed.into_iter().map(|page| (page, 1)).collect();
            Ok((nodes, give(space, extents)?))
        })
    }

    /// Finds what [`unlink`](Self::unlink) changes `height` levels above the
    /// leaves: branches without their empty children, and those children.
    /// Returns whether nothing is left of `page`.
    fn cut(
        &self,
        page: u64,
        height: usize,
        empty: &HashSet<u64>,
        range: Range<'_>,
        changed: &mut Vec<(u64, Node)>,
        freed: &mut Vec<u64>,
    ) -> Result<bool> {
        let Some(below) = height.checked_sub(1) else {
            return Ok(empty.contains(&page) && read(&self.frame(page)?.data).node.is_empty());
        };
        let node = Arc::clone(&read(&self.frame(page)?.data).node);
        let Node::Branch(branch) = &*node else {
            return Err(corrupt());
        };
        let first = range.0.map_or(0, |key| branch.child_index(key));
        let last = range.1.map_or(usize::MAX, |key| branch.child_index(key));
        let mut kept = Branch::default();
        for (i, child) in branch.children.iter().enumerate() {
            if (first..=last).contains(&i)
                && self.cut(child.page, below, empty, range, changed, freed)?
            {
                freed.push(child.page);
                continue;
            }
            // The child before takes over the keys of those cut in between.
            if !kept.children.is_empty() {
                let sep = branch.keys.key(i.saturating_sub(1));
                kept.keys.insert(kept.keys.len(), sep, &[])?;
            }
            kept.children.push(*child);
        }
        if kept.children.is_empty() {
            return Ok(true);
        }
        if kept.children.len() < branch.children.len() {
            changed.push((page, Node::Branch(kept)));
        }
        Ok(false)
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

/// Gives `extents` back, and returns the records of that.
fn give(space: &mut Space, extents: Vec<(u64, u64)>) -> Result<Vec<Record>> {
    extents
        .into_iter()
        .map(|(start, pages)| {
            space.give(start, pages)?;
            Ok(Record::Free { start, pages })
        })
        .collect()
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
