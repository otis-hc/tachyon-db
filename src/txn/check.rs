//! The full integrity check: every checksum, every entry count, the shape of
//! every tree, and an exact account of every page in the file.

use super::WriteTxn;
use crate::{
    Durability, Error, Result,
    alloc::store,
    blob::{self, Stored},
    btree::{Disk, MAX_DEPTH, Node, Source, spend, too_deep},
    catalog::TableMeta,
    num::add,
    pager::{NodePtr, meta::FIRST_DATA_PAGE},
};

impl WriteTxn {
    /// Runs on a fresh transaction, so the state is exactly the last commit.
    pub(crate) fn check_integrity(&self) -> Result<()> {
        let db = self.db()?;
        let st = self.st()?;
        let st = st.file_ref()?;
        // Repairing a meta page while a sync writes it could undo that. With
        // the writer held and every commit durable, no sync can start.
        if db.options.durability == Durability::Immediate {
            let (epoch, last) = st.base()?;
            db.make_durable(epoch, last)?;
        }
        let state = st.state.as_ref().ok_or(Error::Poisoned)?;
        let disk = Disk(&db.pager);
        store::load(disk.0, state.stored_freelist(), state.meta.next_page)?;
        let mut used = vec![(0, FIRST_DATA_PAGE)];
        used.extend(state.freelist_pages.iter().map(|&p| (p, 1)));

        let mut tables = Vec::new();
        let mut budget = st.ws.alloc().next_page();
        if let Some(catalog) = st.catalog {
            walk_ordered(&disk, catalog, &mut budget, &mut |ptr, node, _| {
                used.push((ptr.page, 1));
                if let Node::Leaf(leaf) = node {
                    for (_, value) in leaf.entries() {
                        tables.push(TableMeta::decode(value)?);
                    }
                }
                Ok(())
            })?;
        }
        for table in tables {
            let mut entries = 0u64;
            if let Some(root) = table.root {
                walk_ordered(&disk, root, &mut budget, &mut |ptr, node, remaining| {
                    used.push((ptr.page, 1));
                    if let Node::Leaf(leaf) = node {
                        for (_, value) in leaf.entries() {
                            entries = entries.saturating_add(1);
                            if let Stored::Blob(b) = blob::decode(value)? {
                                used.extend(b.extents.iter().map(|e| (e.start, e.pages)));
                                blob::verify(&db.pager, &b, remaining)?;
                            }
                        }
                    }
                    Ok(())
                })?;
            }
            if entries != table.len {
                return Err(Error::Corruption("table entry count is wrong"));
            }
        }

        // Best effort: the check itself has passed by this point.
        let protected = db.pager.protected();
        drop(protected.scrub(&used));
        drop(protected.heal_head());

        used.extend(st.ws.alloc().unused());
        used.sort_unstable();
        let mut expected = 0;
        for (start, pages) in used {
            if start != expected {
                return Err(Error::Corruption(if start < expected {
                    "page used twice"
                } else {
                    "page leaked"
                }));
            }
            expected = add(start, pages)?;
        }
        if expected != st.ws.alloc().next_page() {
            return Err(Error::Corruption(
                "pages unaccounted for at the end of the file",
            ));
        }
        Ok(())
    }
}

/// Visits every node of a tree, checking what checksums can't vouch for when
/// a bug built it: that keys ascend within the bounds the branches above set,
/// and that every leaf is as deep as the others.
fn walk_ordered(
    disk: &Disk<'_>,
    root: NodePtr,
    budget: &mut u64,
    visit: &mut dyn FnMut(&NodePtr, &Node, &mut u64) -> Result<()>,
) -> Result<()> {
    Ordered {
        disk,
        budget,
        visit,
        leaf_depth: None,
    }
    .node(root, 0, None, None)
}

struct Ordered<'a, 'p> {
    disk: &'a Disk<'p>,
    budget: &'a mut u64,
    visit: &'a mut dyn FnMut(&NodePtr, &Node, &mut u64) -> Result<()>,
    leaf_depth: Option<usize>,
}

impl Ordered<'_, '_> {
    /// Walks the subtree at `ptr`, whose keys must lie in `[low, high)`.
    fn node(
        &mut self,
        ptr: NodePtr,
        depth: usize,
        low: Option<&[u8]>,
        high: Option<&[u8]>,
    ) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(too_deep());
        }
        spend(self.budget, 1)?;
        let node = self.disk.node(&ptr)?;
        (self.visit)(&ptr, &node, self.budget)?;
        let keys = match &*node {
            Node::Leaf(leaf) => {
                if *self.leaf_depth.get_or_insert(depth) != depth {
                    return Err(Error::Corruption("leaves at different depths"));
                }
                leaf
            }
            Node::Branch(branch) => {
                if branch.children.len() != branch.keys.len().saturating_add(1) {
                    return Err(Error::Corruption("branch children disagree with its keys"));
                }
                &branch.keys
            }
        };
        let mut last: Option<&[u8]> = None;
        for (key, _) in keys.entries() {
            let ascends = last.map_or_else(|| low.is_none_or(|low| key >= low), |last| key > last);
            if !ascends || high.is_some_and(|high| key >= high) {
                return Err(Error::Corruption("keys out of order"));
            }
            last = Some(key);
        }
        if let Node::Branch(branch) = &*node {
            for (i, &child) in branch.children.iter().enumerate() {
                let low = i.checked_sub(1).map_or(low, |j| Some(branch.keys.key(j)));
                let high = if i < branch.keys.len() {
                    Some(branch.keys.key(i))
                } else {
                    high
                };
                self.node(child, depth.saturating_add(1), low, high)?;
            }
        }
        Ok(())
    }
}
