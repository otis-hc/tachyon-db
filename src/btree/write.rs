//! Copy-on-write mutation.
//!
//! A transaction's changed nodes live in its `WriteSet`, under freshly
//! allocated pages, and reach the disk only through [`flush`] at commit.

use std::sync::{Arc, MutexGuard};

use super::{
    MAX_DEPTH, Source,
    node::{Branch, Entries, Node},
    too_deep, walk,
};
use crate::{
    Error, Result,
    alloc::{Allocator, Shared},
    crypto::Wiped,
    io::PageWrite,
    num::lock,
    pager::{Check, NodePtr, PageMap, Pager, Sealer},
};

/// Encoded pages a flush holds before writing them out.
const FLUSH_PAGES: usize = 256;

const fn missing() -> Error {
    Error::Corruption("dirty node missing from the write set")
}

/// A write transaction's private state: its allocator and dirty nodes.
/// Pointers with `txn == self.txn` refer to dirty nodes.
pub(crate) struct WriteSet {
    pub(crate) txn: u64,
    alloc: Shared,
    /// `None` while a change to the node has [taken](Self::take) it.
    dirty: PageMap<Option<Arc<Node>>>,
    pub(crate) modified: bool,
    /// The check of pointers to dirty nodes, until flushed.
    pending: Check,
}

impl WriteSet {
    pub(crate) fn new(pager: &Pager, txn: u64, alloc: Shared) -> Self {
        Self {
            txn,
            pending: pager.pending_check(),
            alloc,
            dirty: PageMap::default(),
            modified: false,
        }
    }

    /// The allocator, locked until the guard drops. Blob stagers share it, so
    /// hold it only briefly, and never across a call that locks it again.
    pub(crate) fn alloc(&self) -> MutexGuard<'_, Allocator> {
        lock(&self.alloc)
    }

    /// Reads through the write set, for lookups before mutating.
    pub(crate) const fn view<'a>(&'a self, pager: &'a Pager) -> View<'a> {
        View {
            pager,
            txn: self.txn,
            dirty: &self.dirty,
        }
    }

    pub(crate) fn load(&self, pager: &Pager, ptr: &NodePtr) -> Result<Arc<Node>> {
        self.view(pager).node(ptr)
    }

    /// Frees every page of the tree at `root`, handing each leaf value to
    /// `value` to free what it refers to. `budget` bounds the pages visited.
    pub(crate) fn free_tree(
        &mut self,
        pager: &Pager,
        root: NodePtr,
        budget: &mut u64,
        value: &mut dyn FnMut(&mut Allocator, &[u8]) -> Result<()>,
    ) -> Result<()> {
        self.modified = true;
        let txn = self.txn;
        let Self { alloc, dirty, .. } = &mut *self;
        let mut own = Vec::new();
        let view = View { pager, txn, dirty };
        walk(&view, root, budget, &|_| true, &mut |ptr, node| {
            if ptr.txn == txn {
                own.push(ptr.page);
            } else {
                lock(alloc).free_later(txn, ptr.page, 1)?;
            }
            if let Node::Leaf(leaf) = node {
                for (_, v) in leaf.entries() {
                    value(&mut lock(alloc), v)?;
                }
            }
            Ok(())
        })?;
        for page in own {
            dirty.remove(&page);
            lock(alloc).free_now(page, 1)?;
        }
        Ok(())
    }

    fn add(&mut self, node: Node) -> Result<NodePtr> {
        let page = self.alloc().alloc(1)?;
        self.dirty.insert(page, Some(Arc::new(node)));
        self.modified = true;
        Ok(NodePtr {
            page,
            check: self.pending,
            txn: self.txn,
        })
    }

    /// Makes `ptr` writable in this transaction, copying it to a new page.
    pub(super) fn cow(&mut self, pager: &Pager, ptr: NodePtr) -> Result<NodePtr> {
        if ptr.txn == self.txn {
            return Ok(ptr);
        }
        let node = pager.node(&ptr)?;
        self.cow_loaded(ptr, node)
    }

    /// [`cow`](Self::cow) for a node already read.
    pub(super) fn cow_loaded(&mut self, ptr: NodePtr, node: Arc<Node>) -> Result<NodePtr> {
        if ptr.txn == self.txn {
            return Ok(ptr);
        }
        self.alloc().free_later(self.txn, ptr.page, 1)?;
        let page = self.alloc().alloc(1)?;
        self.dirty.insert(page, Some(node));
        self.modified = true;
        Ok(NodePtr {
            page,
            check: self.pending,
            txn: self.txn,
        })
    }

    pub(crate) fn free(&mut self, ptr: NodePtr) -> Result<()> {
        self.modified = true;
        if ptr.txn == self.txn {
            self.dirty.remove(&ptr.page);
            self.alloc().free_now(ptr.page, 1)
        } else {
            self.alloc().free_later(self.txn, ptr.page, 1)
        }
    }

    /// A node beside a change, or `None` if a committed one can't be read:
    /// damage to it is for its own reads to report, not for this change.
    fn neighbour(&self, pager: &Pager, ptr: &NodePtr) -> Result<Option<Arc<Node>>> {
        match self.load(pager, ptr) {
            Err(_) if ptr.txn != self.txn => Ok(None),
            node => node.map(Some),
        }
    }

    pub(super) fn take(&mut self, page: u64) -> Result<Arc<Node>> {
        let held = self.dirty.get_mut(&page).and_then(Option::take);
        held.ok_or_else(missing)
    }

    pub(super) fn put(&mut self, page: u64, node: Arc<Node>) {
        self.dirty.insert(page, Some(node));
    }
}

pub(crate) struct View<'a> {
    pager: &'a Pager,
    txn: u64,
    dirty: &'a PageMap<Option<Arc<Node>>>,
}

impl Source for View<'_> {
    fn pager(&self) -> &Pager {
        self.pager
    }

    fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        if ptr.txn == self.txn {
            self.pinned(ptr).cloned().ok_or_else(missing)
        } else {
            self.pager.node(ptr)
        }
    }

    fn pinned(&self, ptr: &NodePtr) -> Option<&Arc<Node>> {
        let held = self.dirty.get(&ptr.page).filter(|_| ptr.txn == self.txn);
        held.and_then(Option::as_ref)
    }
}

/// Inserts or replaces `key`, returning the old value.
pub(crate) fn insert(
    pager: &Pager,
    ws: &mut WriteSet,
    root: &mut Option<NodePtr>,
    key: &[u8],
    value: &[u8],
) -> Result<Option<Wiped<u8>>> {
    let ptr = match *root {
        Some(ptr) => ws.cow(pager, ptr)?,
        None => ws.add(Node::Leaf(Entries::default()))?,
    };
    let old = insert_at(pager, ws, ptr.page, key, value, 0)?;
    *root = Some(grow_root(pager, ws, ptr)?);
    Ok(old)
}

fn insert_at(
    pager: &Pager,
    ws: &mut WriteSet,
    page: u64,
    key: &[u8],
    value: &[u8],
    depth: usize,
) -> Result<Option<Wiped<u8>>> {
    if depth > MAX_DEPTH {
        return Err(too_deep());
    }
    let mut node = ws.take(page)?;
    let old = match Arc::make_mut(&mut node) {
        Node::Leaf(leaf) => match leaf.search(key) {
            Ok(i) => Some(leaf.replace(i, value)?),
            Err(i) => {
                leaf.insert(i, key, value)?;
                None
            }
        },
        Node::Branch(branch) => {
            let i = branch.child_index(key);
            let child = ws.cow(pager, branch.child(i)?)?;
            branch.set_child(i, child)?;
            let old = insert_at(pager, ws, child.page, key, value, depth.saturating_add(1))?;
            fix_child(pager, ws, branch, i, Some(key))?;
            old
        }
    };
    ws.put(page, node);
    Ok(old)
}

/// Removes `key`, returning its value. Copies nothing if `key` is absent.
pub(crate) fn remove(
    pager: &Pager,
    ws: &mut WriteSet,
    root: &mut Option<NodePtr>,
    key: &[u8],
) -> Result<Option<Wiped<u8>>> {
    if super::find(&ws.view(pager), *root, key, |_| ())?.is_none() {
        return Ok(None);
    }
    let Some(ptr) = *root else {
        return Ok(None);
    };
    let ptr = ws.cow(pager, ptr)?;
    let old = remove_at(pager, ws, ptr.page, key, 0)?;
    *root = shrink_root(pager, ws, ptr)?;
    Ok(old)
}

fn remove_at(
    pager: &Pager,
    ws: &mut WriteSet,
    page: u64,
    key: &[u8],
    depth: usize,
) -> Result<Option<Wiped<u8>>> {
    if depth > MAX_DEPTH {
        return Err(too_deep());
    }
    let mut node = ws.take(page)?;
    let old = match Arc::make_mut(&mut node) {
        Node::Leaf(leaf) => match leaf.search(key) {
            Ok(i) => Some(leaf.remove(i)?),
            Err(_) => None,
        },
        Node::Branch(branch) => {
            let i = branch.child_index(key);
            let child = ws.cow(pager, branch.child(i)?)?;
            branch.set_child(i, child)?;
            let old = remove_at(pager, ws, child.page, key, depth.saturating_add(1))?;
            fix_child(pager, ws, branch, i, None)?;
            old
        }
    };
    ws.put(page, node);
    Ok(old)
}

/// Restores invariants for dirty child `i` after a change below it: splits
/// it if overfull, drops it if empty, merges it if underfull. `inserted` is
/// the key just written, if any.
fn fix_child(
    pager: &Pager,
    ws: &mut WriteSet,
    branch: &mut Branch,
    i: usize,
    inserted: Option<&[u8]>,
) -> Result<()> {
    let cap = pager.page_size();
    let ptr = branch.child(i)?;
    let node = ws.dirty.get(&ptr.page).and_then(Option::as_ref);
    let node = node.ok_or_else(missing)?;
    let (size, empty) = (node.encoded_size(), node.is_empty());
    if size > cap {
        let last_child = i.saturating_add(1) == branch.children.len();
        let appended = last_child && inserted.is_some_and(|key| node.last_key_is(key));
        let shares = !appended && node.is_leaf() && branch.children.len() > 1;
        if shares && share_with_sibling(pager, ws, branch, i)? {
            return Ok(());
        }
        let node = ws.take(ptr.page)?;
        let parts = if appended {
            node.split_last()?
        } else {
            node.split(cap)?
        };
        let (parts, seps) = parts.ok_or_else(missing)?;
        let mut parts = parts.into_iter();
        ws.put(ptr.page, Arc::new(parts.next().ok_or_else(missing)?));
        return add_after(ws, branch, i, parts, seps);
    }
    if empty {
        ws.free(ptr)?;
        branch.children.remove(i);
        let key = i.saturating_sub(1);
        if key < branch.keys.len() {
            branch.keys.remove(key)?;
        }
    } else if size < super::max_entry(cap) && branch.children.len() > 1 {
        merge_with_sibling(pager, ws, branch, i)?;
    }
    Ok(())
}

/// Adds children right after child `at`, which keeps its pointer.
fn add_after(
    ws: &mut WriteSet,
    branch: &mut Branch,
    mut at: usize,
    parts: impl Iterator<Item = Node>,
    seps: Vec<Box<[u8]>>,
) -> Result<()> {
    for (part, sep) in parts.zip(seps) {
        branch.keys.insert(at, &sep, &[])?;
        at = at.saturating_add(1);
        branch.children.insert(at, ws.add(part)?);
    }
    Ok(())
}

/// Child `i` and the sibling it joins with: `(left, right)` indexes.
fn pair(branch: &Branch, i: usize) -> Result<(usize, usize)> {
    let right = if i.saturating_add(1) < branch.children.len() {
        i.saturating_add(1)
    } else {
        i
    };
    let left = right.checked_sub(1).ok_or_else(missing)?;
    if left >= branch.keys.len() {
        return Err(missing());
    }
    Ok((left, right))
}

/// Replaces children `left` and `right` with `node`, split if overfull.
fn replace_pair(
    pager: &Pager,
    ws: &mut WriteSet,
    branch: &mut Branch,
    (left, right): (usize, usize),
    node: Node,
) -> Result<()> {
    ws.free(branch.child(left)?)?;
    ws.free(branch.child(right)?)?;
    branch.children.remove(right);
    branch.keys.remove(left)?;
    let (first, rest) = match node.split(pager.page_size())? {
        Some((parts, seps)) => {
            let mut parts = parts.into_iter();
            (parts.next().ok_or_else(missing)?, Some((parts, seps)))
        }
        None => (node, None),
    };
    let ptr = ws.add(first)?;
    branch.set_child(left, ptr)?;
    match rest {
        Some((parts, seps)) => add_after(ws, branch, left, parts, seps),
        None => Ok(()),
    }
}

/// Spreads an overfull leaf over itself and a sibling, or over three leaves
/// if two cannot hold them. Before splitting a leaf in two half-empty ones,
/// this uses the room next door, as a B*-tree does: pages stay fuller. Returns
/// `false`, changing nothing, if the sibling can't be read.
fn share_with_sibling(
    pager: &Pager,
    ws: &mut WriteSet,
    branch: &mut Branch,
    i: usize,
) -> Result<bool> {
    let (left, right) = pair(branch, i)?;
    let (Some(l), Some(r)) = (
        ws.neighbour(pager, &branch.child(left)?)?,
        ws.neighbour(pager, &branch.child(right)?)?,
    ) else {
        return Ok(false);
    };
    let joined = Node::join(&l, branch.keys.key(left), &r)?;
    drop((l, r));
    replace_pair(pager, ws, branch, (left, right), joined)?;
    Ok(true)
}

fn merge_with_sibling(
    pager: &Pager,
    ws: &mut WriteSet,
    branch: &mut Branch,
    i: usize,
) -> Result<()> {
    let (left, right) = pair(branch, i)?;
    let sep = branch.keys.key(left);
    let (Some(l), Some(r)) = (
        ws.neighbour(pager, &branch.child(left)?)?,
        ws.neighbour(pager, &branch.child(right)?)?,
    ) else {
        return Ok(());
    };
    if Node::joined_size(&l, sep, &r) > pager.page_size() {
        return Ok(());
    }
    let joined = Node::join(&l, sep, &r)?;
    drop((l, r));
    replace_pair(pager, ws, branch, (left, right), joined)
}

/// Splits the root until it fits, adding levels above it.
fn grow_root(pager: &Pager, ws: &mut WriteSet, mut ptr: NodePtr) -> Result<NodePtr> {
    for _ in 0..MAX_DEPTH {
        let node = ws.take(ptr.page)?;
        let Some((parts, keys)) = node.split(pager.page_size())? else {
            ws.put(ptr.page, node);
            return Ok(ptr);
        };
        let mut parts = parts.into_iter();
        ws.put(ptr.page, Arc::new(parts.next().ok_or_else(missing)?));
        let mut children = vec![ptr];
        for part in parts {
            children.push(ws.add(part)?);
        }
        ptr = ws.add(Node::Branch(Branch::new(keys, children)?))?;
    }
    Err(too_deep())
}

/// Drops empty roots and roots with a single child.
fn shrink_root(pager: &Pager, ws: &mut WriteSet, mut ptr: NodePtr) -> Result<Option<NodePtr>> {
    for _ in 0..MAX_DEPTH {
        let Some(node) = ws.neighbour(pager, &ptr)? else {
            return Ok(Some(ptr));
        };
        let next = match &*node {
            Node::Leaf(leaf) if leaf.len() == 0 => None,
            Node::Branch(branch) if branch.children.len() <= 1 => branch.children.first().copied(),
            _ => return Ok(Some(ptr)),
        };
        ws.free(ptr)?;
        match next {
            Some(child) => ptr = child,
            None => return Ok(None),
        }
    }
    Err(too_deep())
}

/// Encodes every dirty node under `ptr`, children first so each parent
/// records its children's checksums. Returns the root's final pointer. Writes
/// `writes` out whenever they pile up, as nothing orders a commit's writes.
pub(crate) fn flush(
    pager: &Pager,
    sealer: &Sealer,
    ws: &mut WriteSet,
    ptr: NodePtr,
    writes: &mut Vec<PageWrite>,
    written: &mut Vec<(NodePtr, Arc<Node>)>,
) -> Result<NodePtr> {
    if ptr.txn != ws.txn {
        return Ok(ptr);
    }
    let mut node = ws.take(ptr.page)?;
    if let Node::Branch(branch) = Arc::make_mut(&mut node) {
        for child in &mut branch.children {
            *child = flush(pager, sealer, ws, *child, writes, written)?;
        }
    }
    let mut data = node.encode(pager.page_size())?;
    let flushed = sealer.seal(ptr.page, &mut data)?;
    writes.push(PageWrite {
        offset: pager.offset(ptr.page)?,
        data,
    });
    if writes.len() >= FLUSH_PAGES {
        pager.write(std::mem::take(writes))?;
    }
    written.push((flushed, node));
    Ok(flushed)
}
