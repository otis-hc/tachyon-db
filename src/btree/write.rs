//! Copy-on-write mutation. A transaction's changed nodes live in its
//! `WriteSet` under freshly allocated pages, and reach disk only through
//! [`flush`] at commit.

use std::sync::Arc;

use super::{
    MAX_DEPTH, Source,
    node::{Branch, Entries, Node},
    too_deep, walk,
};
use crate::{
    Error, Result,
    alloc::Allocator,
    checksum::crc32c,
    io::PageWrite,
    pager::{NodePtr, PageMap, Pager},
};

const fn missing() -> Error {
    Error::Corruption("dirty node missing from the write set")
}

/// A write transaction's private state: its allocator and dirty nodes.
/// Pointers with `txn == self.txn` refer to dirty nodes.
pub(crate) struct WriteSet {
    pub(crate) txn: u64,
    pub(crate) alloc: Allocator,
    dirty: PageMap<Arc<Node>>,
    pub(crate) modified: bool,
}

impl WriteSet {
    pub(crate) fn new(txn: u64, alloc: Allocator) -> Self {
        Self {
            txn,
            alloc,
            dirty: PageMap::default(),
            modified: false,
        }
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
                alloc.free_later(txn, ptr.page, 1)?;
            }
            if let Node::Leaf(leaf) = node {
                for (_, v) in leaf.entries() {
                    value(alloc, v)?;
                }
            }
            Ok(())
        })?;
        for page in own {
            dirty.remove(&page);
            alloc.free_now(page, 1)?;
        }
        Ok(())
    }

    fn add(&mut self, node: Node) -> Result<NodePtr> {
        let page = self.alloc.alloc(1)?;
        self.dirty.insert(page, Arc::new(node));
        self.modified = true;
        Ok(NodePtr {
            page,
            crc: 0,
            txn: self.txn,
        })
    }

    /// Makes `ptr` writable in this transaction, copying it to a new page.
    fn cow(&mut self, pager: &Pager, ptr: NodePtr) -> Result<NodePtr> {
        if ptr.txn == self.txn {
            return Ok(ptr);
        }
        let node = pager.node(&ptr)?;
        self.alloc.free_later(self.txn, ptr.page, 1)?;
        let page = self.alloc.alloc(1)?;
        self.dirty.insert(page, node);
        self.modified = true;
        Ok(NodePtr {
            page,
            crc: 0,
            txn: self.txn,
        })
    }

    pub(crate) fn free(&mut self, ptr: NodePtr) -> Result<()> {
        self.modified = true;
        if ptr.txn == self.txn {
            self.dirty.remove(&ptr.page);
            self.alloc.free_now(ptr.page, 1)
        } else {
            self.alloc.free_later(self.txn, ptr.page, 1)
        }
    }

    fn take(&mut self, page: u64) -> Result<Arc<Node>> {
        self.dirty.remove(&page).ok_or_else(missing)
    }

    fn put(&mut self, page: u64, node: Arc<Node>) {
        self.dirty.insert(page, node);
    }
}

pub(crate) struct View<'a> {
    pager: &'a Pager,
    txn: u64,
    dirty: &'a PageMap<Arc<Node>>,
}

impl Source for View<'_> {
    fn pager(&self) -> &Pager {
        self.pager
    }

    fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        if ptr.txn == self.txn {
            self.dirty.get(&ptr.page).cloned().ok_or_else(missing)
        } else {
            self.pager.node(ptr)
        }
    }
}

/// Inserts or replaces `key`, returning the old value.
pub(crate) fn insert(
    pager: &Pager,
    ws: &mut WriteSet,
    root: &mut Option<NodePtr>,
    key: &[u8],
    value: &[u8],
) -> Result<Option<Vec<u8>>> {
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
) -> Result<Option<Vec<u8>>> {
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
            fix_child(pager, ws, branch, i)?;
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
) -> Result<Option<Vec<u8>>> {
    if super::get(&ws.view(pager), *root, key)?.is_none() {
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
) -> Result<Option<Vec<u8>>> {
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
            fix_child(pager, ws, branch, i)?;
            old
        }
    };
    ws.put(page, node);
    Ok(old)
}

/// Restores invariants for dirty child `i` after a change below it:
/// splits it if overfull, drops it if empty, merges it if underfull.
fn fix_child(pager: &Pager, ws: &mut WriteSet, branch: &mut Branch, i: usize) -> Result<()> {
    let cap = pager.page_size();
    let ptr = branch.child(i)?;
    let node = ws.take(ptr.page)?;
    if let Some((parts, seps)) = node.split(cap)? {
        let mut parts = parts.into_iter();
        ws.put(ptr.page, Arc::new(parts.next().ok_or_else(missing)?));
        let mut at = i;
        for (part, sep) in parts.zip(seps) {
            branch.keys.insert(at, &sep, &[])?;
            at = at.saturating_add(1);
            branch.children.insert(at, ws.add(part)?);
        }
        return Ok(());
    }
    let (empty, underfull) = (node.is_empty(), node.encoded_size() < max_quarter(cap));
    ws.put(ptr.page, node);
    if empty {
        ws.free(ptr)?;
        branch.children.remove(i);
        let key = i.saturating_sub(1);
        if key < branch.keys.len() {
            branch.keys.remove(key)?;
        }
    } else if underfull && branch.children.len() > 1 {
        merge_with_sibling(pager, ws, branch, i)?;
    }
    Ok(())
}

const fn max_quarter(cap: usize) -> usize {
    super::max_entry(cap)
}

fn merge_with_sibling(
    pager: &Pager,
    ws: &mut WriteSet,
    branch: &mut Branch,
    i: usize,
) -> Result<()> {
    let right = if i.saturating_add(1) < branch.children.len() {
        i.saturating_add(1)
    } else {
        i
    };
    let left = right.checked_sub(1).ok_or_else(missing)?;
    let (lp, rp) = (branch.child(left)?, branch.child(right)?);
    if left >= branch.keys.len() {
        return Err(missing());
    }
    let sep = branch.keys.key(left);
    let (l, r) = (ws.load(pager, &lp)?, ws.load(pager, &rp)?);
    let Some(merged) = Node::merge(&l, sep, &r, pager.page_size())? else {
        return Ok(());
    };
    ws.free(lp)?;
    ws.free(rp)?;
    let ptr = ws.add(merged)?;
    branch.set_child(left, ptr)?;
    branch.children.remove(right);
    branch.keys.remove(left)?;
    Ok(())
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
        let node = ws.load(pager, &ptr)?;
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
/// records its children's checksums. Returns the root's final pointer.
pub(crate) fn flush(
    pager: &Pager,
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
            *child = flush(pager, ws, *child, writes, written)?;
        }
    }
    let data = node.encode(pager.page_size())?;
    let flushed = NodePtr {
        crc: crc32c(&data),
        ..ptr
    };
    writes.push(PageWrite {
        offset: pager.offset(ptr.page)?,
        data,
    });
    written.push((flushed, node));
    Ok(flushed)
}
