//! Full integrity check: every checksum, entry counts, and an exact
//! account of every page.

use super::WriteTxn;
use crate::{
    Error, Result, blob,
    btree::{self, Node},
    catalog::TableMeta,
    num::add,
    pager::meta::FIRST_DATA_PAGE,
};

impl WriteTxn {
    /// Runs on a fresh transaction, so the state is exactly the last commit.
    pub(crate) fn check_integrity(&self) -> Result<()> {
        let st = self.st()?;
        let state = st.state.as_ref().ok_or(Error::Poisoned)?;
        let mut used = vec![(0, FIRST_DATA_PAGE)];
        used.extend(state.freelist_pages.iter().map(|&p| (p, 1)));
        used.extend(st.ws.alloc.unused());

        let mut tables = Vec::new();
        if let Some(catalog) = st.catalog {
            btree::walk(self, catalog, &|_| true, &mut |ptr, node| {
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
                btree::walk(self, root, &|_| true, &mut |ptr, node| {
                    used.push((ptr.page, 1));
                    if let Node::Leaf(leaf) = node {
                        for (_, value) in leaf.entries() {
                            entries = entries.saturating_add(1);
                            used.extend(blob::extents(value)?.iter().map(|e| (e.start, e.pages)));
                            // Reading every blob verifies its checksum.
                            blob::load(&self.db.pager, value)?;
                        }
                    }
                    Ok(())
                })?;
            }
            if entries != table.len {
                return Err(Error::Corruption("table entry count is wrong"));
            }
        }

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
