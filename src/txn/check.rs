//! The full integrity check: every checksum, every entry count, and an exact
//! account of every page in the file.

use std::sync::Arc;

use super::WriteTxn;
use crate::{
    Error, Result,
    alloc::store,
    blob::{self, Stored},
    btree::{self, Node, Source},
    catalog::TableMeta,
    num::add,
    pager::{NodePtr, Pager, meta::FIRST_DATA_PAGE},
};

/// Reads past the page cache, which would hide damage on disk.
struct Disk<'a>(&'a Pager);

impl Source for Disk<'_> {
    fn pager(&self) -> &Pager {
        self.0
    }

    fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        Node::decode(self.0.read_checked(ptr)?).map(Arc::new)
    }
}

impl WriteTxn {
    /// Runs on a fresh transaction, so the state is exactly the last commit.
    pub(crate) fn check_integrity(&self) -> Result<()> {
        let st = self.st()?;
        let state = st.state.as_ref().ok_or(Error::Poisoned)?;
        let disk = Disk(&self.db.pager);
        store::load(disk.0, state.stored_freelist(), state.meta.next_page)?;
        let mut used = vec![(0, FIRST_DATA_PAGE)];
        used.extend(state.freelist_pages.iter().map(|&p| (p, 1)));

        let mut tables = Vec::new();
        let mut budget = st.ws.alloc.next_page();
        if let Some(catalog) = st.catalog {
            btree::walk(&disk, catalog, &mut budget, &|_| true, &mut |ptr, node| {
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
                let mut blobs = Vec::new();
                btree::walk(&disk, root, &mut budget, &|_| true, &mut |ptr, node| {
                    used.push((ptr.page, 1));
                    if let Node::Leaf(leaf) = node {
                        for (_, value) in leaf.entries() {
                            entries = entries.saturating_add(1);
                            if let Stored::Blob(b) = blob::decode(value)? {
                                used.extend(b.extents.iter().map(|e| (e.start, e.pages)));
                                blobs.push(b);
                            }
                        }
                    }
                    Ok(())
                })?;
                for b in &blobs {
                    blob::verify(&self.db.pager, b, &mut budget)?;
                }
            }
            if entries != table.len {
                return Err(Error::Corruption("table entry count is wrong"));
            }
        }

        // Best effort: the check itself has passed by this point.
        let protected = self.db.pager.protected();
        drop(protected.scrub(&used));
        drop(protected.heal_head());

        used.extend(st.ws.alloc.unused());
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
        if expected != st.ws.alloc.next_page() {
            return Err(Error::Corruption(
                "pages unaccounted for at the end of the file",
            ));
        }
        Ok(())
    }
}
