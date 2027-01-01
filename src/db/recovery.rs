//! Choosing the committed state to open after a crash.
//!
//! A commit writes its pages and meta slot in one batch, with no ordering
//! between them, and then syncs once. A crash can therefore leave a newer meta
//! on disk with some of its pages missing. That meta is trusted only if every
//! page written since the last durable state matches its checksum. If one
//! doesn't, the other slot holds the durable state, and that is what opens,
//! unchecked, as there's nothing left to fall back on.
//!
//! A commit that fails its checks can't be told from one damaged after it was
//! durable, so opening never fails over it, but [`Recovery`] reports it. Every
//! slot is written when the file is created, so a blank one is damage too.
//! Nor does it once neither slot passes: the last one tried opens as it is, and
//! reads report what it lost.
//!
//! A read that fails, rather than reading something wrong, is another matter:
//! it may pass on a retry, so it never costs a commit. The commit opens for
//! reading, and writers recover again before they change anything, as they do
//! after a failed commit. The same goes for storage that reads but can't be
//! written. Only a slot with no readable copy fails the open, as what it holds
//! could be newer than what would open.
//!
//! Before the open returns, every meta page is settled on one commit per slot:
//! the opened one in its slot, and in the other the newest older commit it
//! holds. Later commits reuse the pages of a newer commit, so it
//! could otherwise pass its checks at a later open with them half replaced,
//! or pass none at all if a clean close marked it durable. And a copy a crash
//! left behind may hold a commit older than the fallback, whose pages commits
//! no longer keep.
//!
//! What opens is written again first, every page checked and every meta
//! copy, then synced. A failed sync can leave pages that never reached the
//! disk readable in the kernel's cache, and clean, so a sync alone wouldn't
//! write them: a reopen would build on a commit that isn't on the disk. Each
//! meta slot has one copy written at a time, so that no crash, whatever it
//! leaves of the writes it cuts short, can take them all.
//!
//! A clean close rewrites the last commit's slot to say it's durable, which
//! leaves this nothing to check for it. The other slot stays as it was.
//!
//! The free list only says which pages are free, which the trees say too, so
//! one that can't be loaded is rebuilt from them rather than costing the commit.
//! What they don't reach stays pending, as the fallback slot or a reader may,
//! until those are gone.
//!
//! Every page is read past the node cache, which after a failed sync can hold
//! what the disk lost.

use std::{cmp::Reverse, io, iter};

use super::WriterState;
use crate::{
    Error, Result,
    alloc::{Allocator, store},
    blob::{self, BlobRef, Stored},
    btree::{self, Disk, Node},
    catalog::TableMeta,
    io::PageWrite,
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

/// What [`recover`] opened.
pub(super) struct Opened {
    pub(super) state: WriterState,
    pub(super) alloc: Allocator,
    pub(super) recovery: Option<Recovery>,
    /// Why this can only be read until another recovery succeeds: the storage
    /// failed to read all of the commit, or to write it again.
    pub(super) unsettled: Option<Error>,
}

/// Opens the newest commit that passes its checks. Fails before writing
/// anything if that is older than `synced`, a commit known durable, so a
/// later open can still report what was lost.
pub(super) fn recover(pager: &Pager, synced: u64) -> Result<Opened> {
    let mut candidates = Vec::new();
    // What each copy of the meta pages holds, if it reads.
    let mut held = Vec::new();
    let mut unreadable = None;
    for slot in [false, true] {
        let (mut readable, mut failure, mut failed_read) = (false, None, None);
        for page in meta_pages(slot) {
            for read in read_meta(pager, page) {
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
    let durable = candidates.iter().map(|(_, meta)| meta.durable_txn).max();
    let mut discarded = None;
    let mut last_error = None;
    let mut candidates = candidates.into_iter().peekable();
    while let Some((slot, meta)) = candidates.next() {
        if meta.txn < synced {
            return Err(Error::Corruption(
                "the storage lost a commit it had made durable; reopen to roll it back",
            ));
        }
        let fallback = fallback(meta, slot, &held);
        // A crash can't have torn what a newer commit found durable. Damage to
        // it is for reads to report, not for this to refuse the whole file.
        let floor = durable.unwrap_or(0).min(meta.txn);
        let checked = match verify(pager, &meta, floor) {
            Err(e) if e.is_torn() => {
                last_error = Some(e);
                // An open handle still has a sound commit in memory.
                if synced > 0 || candidates.peek().is_some() {
                    discarded = Some(meta.txn);
                    continue;
                }
                Ok(Runs::new())
            }
            checked => checked,
        };
        let opened = checked.and_then(|mut fresh| {
            let (alloc, chain) = load_allocator(pager, &meta);
            fresh.extend(chain.iter().map(|&page| (page, 1)));
            // A crash can land a commit's first copies without the second ones.
            drop(pager.protected().scrub(&fresh));
            settle(pager, meta, fallback, slot, &held, fresh)?;
            Ok((alloc, chain))
        });
        let ((alloc, freelist_pages), unsettled) = match opened {
            Ok(loaded) => (loaded, None),
            // Nothing is allocated until another recovery replaces this.
            Err(e) => ((Allocator::new(meta.next_page), Vec::new()), Some(e)),
        };
        let reason = last_error.or(unreadable).map(|e: Error| e.to_string());
        return Ok(Opened {
            state: WriterState {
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
            recovery: reason.map(|reason| Recovery {
                restored_txn: meta.txn,
                discarded_txn: discarded,
                reason,
            }),
            unsettled,
        });
    }
    Err(last_error.unwrap_or(Error::Corruption("no valid meta slot")))
}

/// What meta page `page` holds, and what its second copy in a mirror does if
/// that's something else: a lost write leaves the first sound but behind, and
/// no pointer's check to tell. With the first damaged, a second that can't be
/// read isn't known to be lost, so its error is what this returns.
fn read_meta(pager: &Pager, page: u64) -> Vec<Result<Meta>> {
    let open = |bytes| Meta::from_page(pager.crypt(), page, bytes);
    let first = pager.read_page(page).and_then(open).map_err(|e| match e {
        Error::Io(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            Error::Corruption("meta page past the end of the file")
        }
        e => e,
    });
    let second = match pager.read_second(page).and_then(open) {
        Err(e) if first.is_err() && !e.is_torn() => return vec![Err(e)],
        second => second.ok(),
    };
    let second = second.filter(|second| first.as_ref().ok() != Some(second));
    iter::once(first).chain(second.map(Ok)).collect()
}

/// The newest commit older than `meta` that a page of the other slot holds,
/// else `meta`.
fn fallback(meta: Meta, slot: bool, held: &[(bool, u64, Option<Meta>)]) -> Meta {
    held.iter()
        .filter_map(|&(s, _, held)| held.filter(|m| s != slot && m.txn < meta.txn))
        .max_by_key(|m| (m.txn, m.durable_txn))
        .unwrap_or(meta)
}

/// Makes what was read the durable base before any commit builds on it: it may
/// only be in the kernel's cache, after a failed sync. Writes again the pages
/// `fresh` and every meta copy, then puts right the copies that held something
/// else.
fn settle(
    pager: &Pager,
    meta: Meta,
    fallback: Meta,
    slot: bool,
    held: &[(bool, u64, Option<Meta>)],
    fresh: Runs,
) -> Result<()> {
    let (kept, unsettled) = settle_slots(pager, meta, fallback, slot, held)?;
    let first_copies = [false, true].map(|slot| meta_pages(slot)[0]);
    let (mut leading, trailing): (Runs, Runs) = kept
        .into_iter()
        .map(|page| (page, 1))
        .partition(|(page, _)| first_copies.contains(page));
    leading.extend(fresh);
    // Half the copies of each at a time, so the other half outlives a crash
    // that ruins what it cuts short.
    for second in [false, true] {
        pager.protected().rewrite(&leading, second)?;
        pager.protected().rewrite(&trailing, !second)?;
        pager.sync()?;
    }
    // Not before: the disk may hold no copy but the one replaced.
    if !unsettled.is_empty() {
        pager.write(unsettled)?;
        pager.sync()?;
    }
    Ok(())
}

/// What it takes for every page of `slot` to hold `meta`, and the other slot's
/// `fallback`: returns the pages that do, and the writes for the rest.
fn settle_slots(
    pager: &Pager,
    meta: Meta,
    fallback: Meta,
    slot: bool,
    held: &[(bool, u64, Option<Meta>)],
) -> Result<(Vec<u64>, Vec<PageWrite>)> {
    let (mut writes, mut kept) = (Vec::new(), Vec::new());
    for &(s, page, held) in held {
        let settled = if s == slot { meta } else { fallback };
        if held == Some(settled) {
            kept.push(page);
        } else {
            writes.push(pager.meta_write(settled, page)?);
        }
    }
    Ok((kept, writes))
}

/// `(start, pages)` runs of pages.
type Runs = Vec<(u64, u64)>;

/// Checks pages and blobs written after transaction `floor`, and returns them.
fn verify(pager: &Pager, meta: &Meta, floor: u64) -> Result<Runs> {
    // Every page below `next_page` was written before this meta, and
    // bounding it bounds every walk below.
    let mut budget = meta.next_page;
    let (nodes, blobs) = walk_trees(&Disk(pager), meta, &mut budget, &|ptr| ptr.txn > floor)?;
    let mut fresh: Vec<(u64, u64)> = nodes.into_iter().map(|page| (page, 1)).collect();
    for b in blobs.iter().filter(|b| b.txn > floor) {
        blob::verify(pager, b, &mut budget)?;
        fresh.extend(b.extents.iter().map(|e| (e.start, e.pages)));
    }
    Ok(fresh)
}

/// The allocator of `meta`, with the pages of the free list it came from.
fn load_allocator(pager: &Pager, meta: &Meta) -> (Allocator, Vec<u64>) {
    store::load(pager, meta.freelist, meta.next_page).unwrap_or_else(|_| {
        // With no account of free pages, none get reused.
        let rebuilt = rebuild(pager, meta).unwrap_or_else(|_| Allocator::new(meta.next_page));
        (rebuilt, Vec::new())
    })
}

/// The allocator of `meta` as its trees have it.
fn rebuild(pager: &Pager, meta: &Meta) -> Result<Allocator> {
    let mut budget = meta.next_page;
    let (nodes, blobs) = walk_trees(&Disk(pager), meta, &mut budget, &|_| true)?;
    Allocator::rebuild(meta.next_page, used(nodes, &blobs), meta.txn)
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
        Err(_) => Allocator::rebuild(meta.next_page, used(nodes, &blobs), meta.txn),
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
