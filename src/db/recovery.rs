//! Choosing the committed state to open after a crash.
//!
//! A commit writes its pages and meta slot in one batch, with no ordering
//! between them, and then syncs once. A crash can therefore leave a newer meta
//! on disk with some of its pages missing. That meta is trusted only if every
//! page written since the last durable state matches its checksum. If one
//! doesn't, the other slot holds the durable state, and that is what opens.
//!
//! A commit that fails its checks can't be told from one damaged after it was
//! durable, so opening never fails over it, but [`Recovery`] reports it.

use std::{cmp::Reverse, io};

use super::WriterState;
use crate::{
    Error, Result,
    alloc::{Allocator, store},
    blob::{self, Stored},
    btree::{self, Node},
    catalog::TableMeta,
    io::PageWrite,
    pager::{
        Meta, NodePtr, Pager,
        meta::{FIRST_DATA_PAGE, meta_pages},
    },
};

/// What an open gave up; see [`Db::recovery`](crate::Db::recovery).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Recovery {
    /// The commit the database opened at.
    pub restored_txn: u64,
    /// The newer commit that failed its checks. `None` if all that's known
    /// is that a meta slot couldn't be read, so a commit may be gone.
    pub discarded_txn: Option<u64>,
    /// What was wrong.
    pub reason: String,
}

pub(super) fn recover(pager: &Pager) -> Result<(WriterState, Option<Recovery>)> {
    let mut candidates = Vec::new();
    let mut unreadable = None;
    for slot in [false, true] {
        let (mut readable, mut failure) = (false, None);
        for page in meta_pages(slot) {
            match pager.read_page(page) {
                // A slot no commit has written yet.
                Ok(bytes) if bytes.iter().all(|&b| b == 0) => {}
                Ok(bytes) => match Meta::from_page(pager.crypt(), page, bytes) {
                    Ok(meta) => {
                        candidates.push((slot, meta));
                        readable = true;
                    }
                    Err(e) => failure = Some(e),
                },
                Err(e) if is_torn(&e) => {}
                // A write cut off by a power loss can leave an unreadable sector.
                Err(e) => failure = Some(e),
            }
        }
        // One copy is all a slot needs.
        if !readable {
            unreadable = failure.or(unreadable);
        }
    }
    if candidates.is_empty() {
        return match unreadable {
            Some(e) => Err(e),
            None if pager.file_pages()? <= FIRST_DATA_PAGE => unfinished_create(pager),
            None => Err(Error::Corruption("no valid meta slot")),
        };
    }
    candidates.sort_by_key(|(_, meta)| Reverse(meta.txn));
    let mut discarded = None;
    let mut last_error = None;
    for (slot, meta) in candidates {
        match verify(pager, &meta) {
            Ok((alloc, freelist_pages)) => {
                // What was read may still sit in volatile caches; make it the
                // durable base before any commit builds on it.
                pager.sync()?;
                let reason = last_error.or(unreadable).map(|e: Error| e.to_string());
                return Ok((
                    WriterState {
                        meta,
                        latest_slot: slot,
                        durable_txn: meta.txn,
                        durable_slot: slot,
                        alloc,
                        freelist_pages,
                    },
                    reason.map(|reason| Recovery {
                        restored_txn: meta.txn,
                        discarded_txn: discarded,
                        reason,
                    }),
                ));
            }
            // A write cut off by a power loss can leave an unreadable sector
            // here too, and the older slot doesn't need that page.
            Err(e) if is_torn(&e) || matches!(e, Error::Io(_)) => {
                discarded = Some(meta.txn);
                last_error = Some(e);
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_error.unwrap_or(Error::Corruption("no valid meta slot")))
}

/// Finishes a file [`create`](super::create) left without a meta, which holds
/// no commit, as a file with a commit has pages past the metas.
fn unfinished_create(pager: &Pager) -> Result<(WriterState, Option<Recovery>)> {
    let meta = Meta::empty();
    let mut writes = Vec::new();
    for page in meta_pages(false) {
        writes.push(PageWrite {
            offset: pager.offset(page)?,
            data: meta.to_page(pager.crypt(), page, pager.page_size())?,
        });
    }
    pager.write(writes)?;
    pager.sync()?;
    let (alloc, freelist_pages) = verify(pager, &meta)?;
    Ok((
        WriterState {
            meta,
            latest_slot: false,
            durable_txn: 0,
            durable_slot: false,
            alloc,
            freelist_pages,
        },
        Some(Recovery {
            restored_txn: 0,
            discarded_txn: None,
            reason: "the file ended before its first meta slot".to_owned(),
        }),
    ))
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
