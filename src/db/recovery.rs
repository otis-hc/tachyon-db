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
//! A read that fails, rather than reading something wrong, is another matter:
//! it may pass on a retry, so it fails the open instead of costing a commit.
//!
//! Before anything else is written, every meta page is settled on one commit
//! per slot: the opened one in its slot, and in the other the newest older
//! commit it holds. Later commits reuse the pages of a newer commit, so it
//! could otherwise pass its checks at a later open with them half replaced,
//! or pass none at all if a clean close marked it durable. And a copy a crash
//! left behind may hold a commit older than the fallback, whose pages commits
//! no longer keep.
//!
//! What opens is written again first, every page checked and every meta
//! copy, then synced. A failed sync can leave pages that never reached the
//! disk readable in the kernel's cache, and clean, so a sync alone wouldn't
//! write them: a reopen would build on a commit that isn't on the disk.
//!
//! A clean close rewrites the last commit's slot to say it's durable, which
//! leaves this nothing to check for it. The other slot stays as it was.
//!
//! The free list only says which pages are free, which the trees say too, so
//! one that is damaged is rebuilt from them rather than costing the commit.
//! The fallback slot's trees and those of `pinned` readers count too: pages
//! only they reach stay pending until they're gone.
//!
//! Every page is read past the node cache, which after a failed sync can hold
//! what the disk lost.

use std::{cmp::Reverse, io};

use super::WriterState;
use crate::{
    Error, Result,
    alloc::{Allocator, store},
    blob::{self, BlobRef, Stored},
    btree::{self, Disk, Node},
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

/// Opens the newest commit that passes its checks. Fails before writing
/// anything if that is older than `synced`, a commit known durable, so a
/// later open can still report what was lost.
pub(super) fn recover(
    pager: &Pager,
    pinned: &[Meta],
    synced: u64,
) -> Result<(WriterState, Allocator, Option<Recovery>)> {
    let mut candidates = Vec::new();
    // What each meta page holds, if it reads.
    let mut held = Vec::new();
    let mut unreadable = None;
    for slot in [false, true] {
        let (mut readable, mut failure, mut failed_read) = (false, None, None);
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
                    held.push((slot, page, Some(meta)));
                    readable = true;
                }
                Err(e) => {
                    held.push((slot, page, None));
                    if matches!(e, Error::Io(_)) {
                        failed_read = Some(e);
                    } else {
                        failure = Some(e);
                    }
                }
            }
        }
        // One copy is all a slot needs.
        if !readable {
            if let Some(e) = failed_read {
                return Err(e);
            }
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
        if meta.txn < synced {
            return Err(Error::Corruption(
                "the storage lost a commit it had made durable; reopen to roll it back",
            ));
        }
        let fallback = fallback(meta, slot, &held);
        let older: Vec<Meta> = pinned
            .iter()
            .chain([&fallback])
            .filter(|m| m.txn < meta.txn)
            .copied()
            .collect();
        match verify(pager, &meta, &older) {
            Ok((alloc, freelist_pages, fresh)) => {
                // What was read may only be in the kernel's cache, after a
                // failed sync; make it the durable base before any commit
                // builds on it.
                let kept = settle_slots(pager, meta, fallback, slot, &held)?;
                let kept = kept.into_iter().map(|page| (page, 1));
                let trusted: Vec<_> = fresh.into_iter().chain(kept).collect();
                pager.protected().rewrite(&trusted)?;
                pager.sync()?;
                let reason = last_error.or(unreadable).map(|e: Error| e.to_string());
                return Ok((
                    WriterState {
                        meta,
                        latest_slot: slot,
                        durable_txn: meta.txn,
                        durable_slot: slot,
                        durable_pages: meta.next_page,
                        oldest_slot_txn: fallback.txn,
                        compact_from: crate::txn::Resume::default(),
                        freelist_pages,
                    },
                    alloc,
                    reason.map(|reason| Recovery {
                        restored_txn: meta.txn,
                        discarded_txn: discarded,
                        reason,
                    }),
                ));
            }
            Err(e) if is_torn(&e) => {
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

/// The newest commit older than `meta` that a page of the other slot holds,
/// else `meta`.
fn fallback(meta: Meta, slot: bool, held: &[(bool, u64, Option<Meta>)]) -> Meta {
    held.iter()
        .filter_map(|&(s, _, held)| held.filter(|m| s != slot && m.txn < meta.txn))
        .max_by_key(|m| (m.txn, m.durable_txn))
        .unwrap_or(meta)
}

/// Puts `meta` on every page of `slot` and `fallback` on the other slot's;
/// returns the pages that already held what they should.
fn settle_slots(
    pager: &Pager,
    meta: Meta,
    fallback: Meta,
    slot: bool,
    held: &[(bool, u64, Option<Meta>)],
) -> Result<Vec<u64>> {
    let (mut writes, mut kept) = (Vec::new(), Vec::new());
    for &(s, page, held) in held {
        let settled = if s == slot { meta } else { fallback };
        if held == Some(settled) {
            kept.push(page);
        } else {
            writes.push(pager.meta_write(settled, page)?);
        }
    }
    if !writes.is_empty() {
        pager.write(writes)?;
    }
    Ok(kept)
}

/// `(start, pages)` runs of pages.
type Runs = Vec<(u64, u64)>;

/// Checks pages and blobs written after `meta.durable_txn` and loads the
/// allocator, returning it with the pages of the free list it came from and
/// the `(start, pages)` runs checked. `older` states still in use keep their
/// pages should the allocator need a rebuild.
fn verify(pager: &Pager, meta: &Meta, older: &[Meta]) -> Result<(Allocator, Vec<u64>, Runs)> {
    let floor = meta.durable_txn;
    // Every page below `next_page` was written before this meta, and
    // bounding it bounds every walk below.
    let mut budget = meta.next_page;
    let (nodes, blobs) = walk_trees(&Disk(pager), meta, &mut budget, &|ptr| ptr.txn > floor)?;
    let mut fresh: Vec<(u64, u64)> = nodes.into_iter().map(|page| (page, 1)).collect();
    for b in blobs.iter().filter(|b| b.txn > floor) {
        blob::verify(pager, b, &mut budget)?;
        fresh.extend(b.extents.iter().map(|e| (e.start, e.pages)));
    }
    let (alloc, chain) = match store::load(pager, meta.freelist, meta.next_page) {
        Ok(loaded) => loaded,
        Err(e) if is_torn(&e) => match rebuild(pager, meta, older) {
            Ok(alloc) => (alloc, Vec::new()),
            // With no account of free pages, none get reused.
            Err(e) if is_torn(&e) => (Allocator::new(meta.next_page), Vec::new()),
            Err(e) => return Err(e),
        },
        Err(e) => return Err(e),
    };
    fresh.extend(chain.iter().map(|&page| (page, 1)));
    // A crash can land a commit's first copies without the second ones.
    drop(pager.protected().scrub(&fresh));
    Ok((alloc, chain, fresh))
}

/// The allocator of `meta` as its trees have it, with what only `older`
/// states reach pending at `meta.txn`.
fn rebuild(pager: &Pager, meta: &Meta, older: &[Meta]) -> Result<Allocator> {
    let mut held = Vec::new();
    for state in older {
        held.extend(pages(pager, state)?);
    }
    Allocator::rebuild(meta.next_page, &pages(pager, meta)?, &held, meta.txn)
}

/// Every page `meta` reaches, as `(start, pages)` runs.
fn pages(pager: &Pager, meta: &Meta) -> Result<Runs> {
    let mut budget = meta.next_page;
    let (nodes, blobs) = walk_trees(&Disk(pager), meta, &mut budget, &|_| true)?;
    Ok(used(nodes, &blobs))
}

/// Reads and checks every page of `meta` from the disk, which in a mirror
/// also puts the right copy of each first, and returns its allocator.
pub(super) fn read_all(pager: &Pager, meta: &Meta) -> Result<Allocator> {
    let mut budget = meta.next_page;
    let (nodes, blobs) = walk_trees(&Disk(pager), meta, &mut budget, &|_| true)?;
    for b in &blobs {
        blob::verify(pager, b, &mut budget)?;
    }
    match store::load(pager, meta.freelist, meta.next_page) {
        Ok((alloc, _)) => Ok(alloc),
        Err(_) => Allocator::rebuild(meta.next_page, &used(nodes, &blobs), &[], meta.txn),
    }
}

fn used(nodes: Vec<u64>, blobs: &[BlobRef]) -> Runs {
    let mut used: Vec<(u64, u64)> = nodes.into_iter().map(|page| (page, 1)).collect();
    used.extend(
        blobs
            .iter()
            .flat_map(|b| b.extents.iter().map(|e| (e.start, e.pages))),
    );
    used
}

/// Walks the catalog and every table through the nodes `descend` lets in,
/// returning their pages and the blobs their leaves hold.
fn walk_trees(
    src: &impl btree::Source,
    meta: &Meta,
    budget: &mut u64,
    descend: &dyn Fn(&NodePtr) -> bool,
) -> Result<(Vec<u64>, Vec<BlobRef>)> {
    let (mut nodes, mut roots, mut blobs) = (Vec::new(), Vec::new(), Vec::new());
    if let Some(catalog) = meta.catalog {
        btree::walk(src, catalog, budget, descend, &mut |ptr, node| {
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
        btree::walk(src, root, budget, descend, &mut |ptr, node| {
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
