//! Choosing the committed state to open after a crash.
//!
//! A commit writes its pages and meta slot in one batch, with no ordering
//! between them, and then syncs once. A crash can therefore leave a newer meta
//! on disk with some of its pages missing. That meta is trusted only if every
//! page written since the last durable state matches its checksum. If one
//! doesn't, the other slot holds the durable state, and that is what opens.
//!
//! A commit that fails its checks can't be told from one damaged after it was
//! durable, so opening never fails over it, but [`Recovery`] reports it. Every
//! slot is written when the file is created, so a blank one is damage too.
//!
//! A meta page that may hold a commit newer than the one opened is overwritten
//! before anything else is written. Later commits reuse that commit's pages, so
//! it could otherwise pass its checks at a later open with them half replaced,
//! or pass none at all if a clean close marked it durable.
//!
//! A clean close rewrites the last commit's slot to say it's durable, which
//! leaves this nothing to check for it. The other slot stays as it was.
//!
//! The free list only says which pages are free, which the trees say too, so
//! one that won't load is rebuilt from them rather than costing the commit.

use std::{cmp::Reverse, io};

use super::WriterState;
use crate::{
    Error, Result,
    alloc::{Allocator, store},
    blob::{self, BlobRef, Stored},
    btree::{self, Node},
    catalog::TableMeta,
    pager::{Meta, NodePtr, Pager, meta::meta_pages},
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
    // The commit on each meta page, if it has one.
    let mut held = Vec::new();
    let mut unreadable = None;
    for slot in [false, true] {
        let (mut readable, mut failure) = (false, None);
        for page in meta_pages(slot) {
            let read = pager
                .read_page(page)
                .map_err(|e| match e {
                    Error::Io(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                        Error::Corruption("meta page past the end of the file")
                    }
                    e => e,
                })
                .and_then(|bytes| Meta::from_page(pager.crypt(), page, bytes));
            match read {
                Ok(meta) => {
                    candidates.push((slot, meta));
                    held.push((page, Some(meta.txn)));
                    readable = true;
                }
                Err(e) => {
                    held.push((page, None));
                    failure = Some(e);
                }
            }
        }
        // One copy is all a slot needs.
        if !readable {
            unreadable = failure.or(unreadable);
        }
    }
    // A file only gets its header once its metas are durable, so this is damage.
    if candidates.is_empty() {
        return Err(unreadable.unwrap_or(Error::Corruption("no valid meta slot")));
    }
    // A crash during a clean close leaves the slot's copies disagreeing on
    // what's durable, not on what's committed.
    candidates.sort_by_key(|(_, meta)| Reverse((meta.txn, meta.durable_txn)));
    candidates.dedup_by_key(|(_, meta)| meta.txn);
    let mut discarded = None;
    let mut last_error = None;
    for (slot, meta) in candidates {
        match verify(pager, &meta) {
            Ok((alloc, freelist_pages)) => {
                retire_newer(pager, meta, &held)?;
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
                        durable_pages: meta.next_page,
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

/// Damage a crash can cause, as opposed to a failing device.
fn is_torn(e: &Error) -> bool {
    match e {
        Error::Corruption(_) => true,
        Error::Io(e) => e.kind() == io::ErrorKind::UnexpectedEof,
        _ => false,
    }
}

/// Writes `meta` over every meta page that doesn't hold it or an older commit.
fn retire_newer(pager: &Pager, meta: Meta, held: &[(u64, Option<u64>)]) -> Result<()> {
    let writes = held
        .iter()
        .filter(|&&(_, txn)| txn.is_none_or(|txn| txn > meta.txn))
        .map(|&(page, _)| pager.meta_write(meta, page))
        .collect::<Result<Vec<_>>>()?;
    if writes.is_empty() {
        return Ok(());
    }
    pager.write(writes)
}

/// Checks pages and blobs written after `meta.durable_txn` and loads the
/// allocator, returning it with the pages of the free list it came from.
fn verify(pager: &Pager, meta: &Meta) -> Result<(Allocator, Vec<u64>)> {
    let floor = meta.durable_txn;
    // Every page below `next_page` was written before this meta, and
    // bounding it bounds every walk below.
    let mut budget = meta.next_page;
    let (nodes, blobs) = walk_trees(pager, meta, &mut budget, &|ptr| ptr.txn > floor)?;
    let mut fresh: Vec<(u64, u64)> = nodes.into_iter().map(|page| (page, 1)).collect();
    for b in blobs.iter().filter(|b| b.txn > floor) {
        blob::verify(pager, b, &mut budget)?;
        fresh.extend(b.extents.iter().map(|e| (e.start, e.pages)));
    }
    let (alloc, chain) = store::load(pager, meta.freelist, meta.next_page).unwrap_or_else(|_| {
        // With no account of free pages, none get reused.
        let alloc = rebuild(pager, meta).unwrap_or_else(|_| Allocator::new(meta.next_page));
        (alloc, Vec::new())
    });
    fresh.extend(chain.iter().map(|&page| (page, 1)));
    // A crash can land a commit's first copies without the second ones.
    drop(pager.protected().scrub(&fresh));
    Ok((alloc, chain))
}

/// The allocator of `meta` as its trees have it.
pub(super) fn rebuild(pager: &Pager, meta: &Meta) -> Result<Allocator> {
    let mut budget = meta.next_page;
    let (nodes, blobs) = walk_trees(pager, meta, &mut budget, &|_| true)?;
    let mut used: Vec<(u64, u64)> = nodes.into_iter().map(|page| (page, 1)).collect();
    used.extend(
        blobs
            .iter()
            .flat_map(|b| b.extents.iter().map(|e| (e.start, e.pages))),
    );
    Allocator::rebuild(meta.next_page, used)
}

/// Walks the catalog and every table through the nodes `descend` lets in,
/// returning their pages and the blobs their leaves hold.
fn walk_trees(
    pager: &Pager,
    meta: &Meta,
    budget: &mut u64,
    descend: &dyn Fn(&NodePtr) -> bool,
) -> Result<(Vec<u64>, Vec<BlobRef>)> {
    let (mut nodes, mut roots, mut blobs) = (Vec::new(), Vec::new(), Vec::new());
    if let Some(catalog) = meta.catalog {
        btree::walk(pager, catalog, budget, descend, &mut |ptr, node| {
            nodes.push(ptr.page);
            if let Node::Leaf(leaf) = node {
                for (_, value) in leaf.entries() {
                    roots.extend(TableMeta::decode(value)?.root);
                }
            }
            Ok(())
        })?;
    }
    for root in roots {
        btree::walk(pager, root, budget, descend, &mut |ptr, node| {
            nodes.push(ptr.page);
            if let Node::Leaf(leaf) = node {
                for (_, value) in leaf.entries() {
                    if let Stored::Blob(b) = blob::decode(value)? {
                        blobs.push(b);
                    }
                }
            }
            Ok(())
        })?;
    }
    Ok((nodes, blobs))
}

impl btree::Source for Pager {
    fn pager(&self) -> &Pager {
        self
    }

    fn node(&self, ptr: &NodePtr) -> Result<std::sync::Arc<Node>> {
        Self::node(self, ptr)
    }
}
