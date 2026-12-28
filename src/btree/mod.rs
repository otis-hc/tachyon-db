//! A copy-on-write B+tree over checksummed pages.
//!
//! The tree only stores opaque byte keys and values. Typing and blob handling
//! live above it, in [`table`](crate::table) and [`blob`](crate::blob).

mod cursor;
pub(crate) mod node;
mod relocate;
mod write;

use std::sync::Arc;

pub(crate) use cursor::{Cursor, Entry};
pub(crate) use node::Node;
pub(crate) use relocate::relocate;
pub(crate) use write::{WriteSet, flush, insert, remove};

#[cfg(feature = "cluster")]
use crate::cluster;
use crate::{Error, Result, pager::NodePtr, pager::Pager, txn::Pin};

/// Bounds descent on corrupt input, where pointers could form a cycle.
/// Even at the minimum fan-out of two, real trees stay far shallower.
pub(crate) const MAX_DEPTH: usize = 48;

pub(crate) const fn too_deep() -> Error {
    Error::Corruption("tree exceeds the depth limit")
}

/// Takes one page from a walk's budget: the pages a sound file can hold,
/// so a corrupt tree sharing subtrees cannot make a walk run unbounded.
pub(crate) fn spend(budget: &mut u64, pages: u64) -> Result<()> {
    *budget = budget.checked_sub(pages).ok_or(Error::Corruption(
        "trees reach more pages than the file holds",
    ))?;
    Ok(())
}

/// Largest key for a page size.
pub(crate) const fn max_entry(page_size: usize) -> usize {
    page_size >> 2
}

/// Largest value stored in a leaf: smaller than a page by more than a key
/// and the page's headers, so an entry always fits. Anything larger becomes
/// a blob of whole pages, which half a page at least half fills.
pub(crate) const fn max_inline(page_size: usize) -> usize {
    page_size >> 1
}

/// Where nodes come from: the page cache for committed trees, plus a write
/// transaction's own dirty nodes.
pub(crate) trait Source {
    fn pager(&self) -> &Pager;
    fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>>;

    /// `ptr`'s node, if it can be borrowed without touching shared state.
    fn pinned(&self, _ptr: &NodePtr) -> Option<&Arc<Node>> {
        None
    }

    /// Pages a walk of this source can meet, which bounds a [`Cursor`].
    fn page_limit(&self) -> u64 {
        u64::MAX
    }

    /// What keeps the committed state this source reads alive, which a write
    /// transaction doesn't read.
    fn pin(&self) -> Option<Pin> {
        None
    }

    /// The cluster snapshot this source reads, under that engine. Reads then
    /// go to it in place of [`node`](Self::node).
    #[cfg(feature = "cluster")]
    fn cluster(&self) -> Option<cluster::View<'_>> {
        None
    }

    /// A write transaction's change counter for a table; see [`Range`](crate::Range).
    fn table_generation(&self, _index: usize) -> Option<u64> {
        None
    }
}

/// Reads past the page cache, which would hide damage on disk.
pub(crate) struct Disk<'a>(pub(crate) &'a Pager);

impl Source for Disk<'_> {
    fn pager(&self) -> &Pager {
        self.0
    }

    fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        Node::decode(self.0.read_checked(ptr)?).map(Arc::new)
    }
}

pub(crate) fn get<S: Source + ?Sized>(
    src: &S,
    root: Option<NodePtr>,
    key: &[u8],
) -> Result<Option<Entry>> {
    #[cfg(feature = "cluster")]
    if let Some(view) = src.cluster() {
        return root.map_or(Ok(None), |ptr| view.get(ptr.page, key));
    }
    find_in_file(src, root, key, Entry::new)
}

/// Runs `found` on the stored value of `key`.
pub(crate) fn find<S: Source + ?Sized, T>(
    src: &S,
    root: Option<NodePtr>,
    key: &[u8],
    found: impl FnOnce(&[u8]) -> T,
) -> Result<Option<T>> {
    #[cfg(feature = "cluster")]
    if let Some(view) = src.cluster() {
        let entry = root.map_or(Ok(None), |ptr| view.get(ptr.page, key))?;
        return Ok(entry.map(|entry| found(entry.value())));
    }
    find_in_file(src, root, key, |leaf, i| found(leaf.value(i)))
}

fn find_in_file<S: Source + ?Sized, T>(
    src: &S,
    root: Option<NodePtr>,
    key: &[u8],
    found: impl FnOnce(&Arc<Node>, usize) -> T,
) -> Result<Option<T>> {
    let Some(mut ptr) = root else {
        return Ok(None);
    };
    for _ in 0..MAX_DEPTH {
        let loaded;
        let node = if let Some(node) = src.pinned(&ptr) {
            node
        } else {
            loaded = src.node(&ptr)?;
            &loaded
        };
        match &**node {
            Node::Branch(branch) => ptr = branch.child(branch.child_index(key))?,
            Node::Leaf(leaf) => return Ok(leaf.search(key).ok().map(|i| found(node, i))),
        }
    }
    Err(too_deep())
}

/// Visits every node reachable from `root` whose pointer passes `descend`,
/// taking each from `budget` (see [`spend`]).
pub(crate) fn walk<S: Source + ?Sized>(
    src: &S,
    root: NodePtr,
    budget: &mut u64,
    descend: &dyn Fn(&NodePtr) -> bool,
    visit: &mut dyn FnMut(&NodePtr, &Node) -> Result<()>,
) -> Result<()> {
    fn go<S: Source + ?Sized>(
        src: &S,
        ptr: NodePtr,
        depth: usize,
        budget: &mut u64,
        descend: &dyn Fn(&NodePtr) -> bool,
        visit: &mut dyn FnMut(&NodePtr, &Node) -> Result<()>,
    ) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(too_deep());
        }
        if !descend(&ptr) {
            return Ok(());
        }
        spend(budget, 1)?;
        let node = src.node(&ptr)?;
        visit(&ptr, &node)?;
        if let Node::Branch(branch) = &*node {
            for &child in &branch.children {
                go(src, child, depth.saturating_add(1), budget, descend, visit)?;
            }
        }
        Ok(())
    }
    go(src, root, 0, budget, descend, visit)
}
