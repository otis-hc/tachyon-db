//! Choosing the committed state to open after a crash.
//!
//! A commit writes its pages and meta slot in one batch, with no ordering
//! between them, and then syncs once. A crash can therefore leave a newer meta
//! on disk with some of its pages missing. That meta is trusted only if every
//! page written since the last durable state matches its checksum. If one
//! doesn't, the other slot holds the durable state, and that is what opens.

use std::{cmp::Reverse, io};

use super::WriterState;
use crate::{
    Error, Result,
    alloc::{Allocator, store},
    blob::{self, Stored},
    btree::{self, Node},
    catalog::TableMeta,
    pager::{
        Meta, NodePtr, Pager,
        meta::{FIRST_DATA_PAGE, meta_page},
    },
};

pub(super) fn recover(pager: &Pager) -> Result<WriterState> {
    let mut candidates = Vec::new();
    for slot in [false, true] {
        match pager.read_page(meta_page(slot)) {
            Ok(page) => {
                if let Ok(meta) = Meta::from_page(pager.crypt(), slot, page) {
                    candidates.push((slot, meta));
                }
            }
            Err(e) if is_torn(&e) => {}
            Err(e) => return Err(e),
        }
    }
    candidates.sort_by_key(|(_, meta)| Reverse(meta.txn));
    let mut last_error = Error::Corruption("no valid meta slot");
    for (slot, meta) in candidates {
        match verify(pager, &meta) {
            Ok((alloc, freelist_pages)) => {
                // What was read may still sit in volatile caches; make it the
                // durable base before any commit builds on it.
                pager.sync()?;
                return Ok(WriterState {
                    meta,
                    latest_slot: slot,
                    durable_txn: meta.txn,
                    durable_slot: slot,
                    alloc,
                    freelist_pages,
                });
            }
            Err(e) if is_torn(&e) => last_error = e,
            Err(e) => return Err(e),
        }
    }
    Err(last_error)
}

/// Damage a crash can cause, as opposed to a failing device.
fn is_torn(e: &Error) -> bool {
    match e {
        Error::Corruption(_) => true,
        Error::Io(e) => e.kind() == io::ErrorKind::UnexpectedEof,
        _ => false,
    }
}

/// Checks pages and blobs written after `meta.durable_txn` and loads the
/// allocator.
fn verify(pager: &Pager, meta: &Meta) -> Result<(Allocator, Vec<u64>)> {
    // Every page below `next_page` was written before this meta, and
    // bounding it bounds every walk below.
    if meta.next_page > pager.file_pages()?.max(FIRST_DATA_PAGE) {
        return Err(Error::Corruption("meta reaches past the end of the file"));
    }
    let floor = meta.durable_txn;
    let is_new = |ptr: &NodePtr| ptr.txn > floor;
    let mut budget = meta.next_page;
    if let Some(catalog) = meta.catalog {
        let mut roots = Vec::new();
        btree::walk(pager, catalog, &mut budget, &is_new, &mut |_, node| {
            if let Node::Leaf(leaf) = node {
                for (_, value) in leaf.entries() {
                    roots.extend(TableMeta::decode(value)?.root);
                }
            }
            Ok(())
        })?;
        for root in roots {
            let mut blobs = Vec::new();
            btree::walk(pager, root, &mut budget, &is_new, &mut |_, node| {
                if let Node::Leaf(leaf) = node {
                    for (_, value) in leaf.entries() {
                        match blob::decode(value)? {
                            Stored::Blob(b) if b.txn > floor => blobs.push(b),
                            _ => {}
                        }
                    }
                }
                Ok(())
            })?;
            for b in &blobs {
                blob::verify(pager, b, &mut budget)?;
            }
        }
    }
    store::load(pager, meta.freelist, meta.next_page)
}

impl btree::Source for Pager {
    fn pager(&self) -> &Pager {
        self
    }

    fn node(&self, ptr: &NodePtr) -> Result<std::sync::Arc<Node>> {
        Self::node(self, ptr)
    }
}
