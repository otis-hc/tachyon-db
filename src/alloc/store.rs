//! The allocator on disk: a chain of checksummed pages, newest first, holding a
//! snapshot followed by the change logs of later commits.
//!
//! A commit normally appends its log. It writes a fresh snapshot instead once
//! that would be smaller, or once the logs have outgrown the last one, which
//! keeps commits small without letting the chain grow forever.
//!
//! Each page is `next Option<NodePtr> | payload length u32 | payload`.

use super::Allocator;
use crate::{
    Error, Result,
    bytes::{Put, Reader},
    io::PageWrite,
    num::{overflow, to_u64, usize_from},
    pager::{NodePtr, Pager, Sealer},
};

const HEADER: usize = 1 + NodePtr::SEALED_LEN + 4;
/// Log pages tolerated beyond twice the snapshot before rewriting it.
const CHAIN_SLACK: usize = 8;

/// Loads the allocator, returning it with the pages holding it.
pub(crate) fn load(
    pager: &Pager,
    head: Option<NodePtr>,
    next_page: u64,
) -> Result<(Allocator, Vec<u64>)> {
    let (mut payloads, mut chain, mut next) = (Vec::new(), Vec::new(), head);
    while let Some(ptr) = next {
        if to_u64(chain.len()) >= next_page {
            return Err(Error::Corruption("free-list chain loops"));
        }
        let page = pager.read_checked(&ptr)?;
        let mut r = Reader::new(&page);
        next = NodePtr::decode_opt(&mut r)?;
        let len = usize_from(r.u32()?);
        payloads.push(r.take(len)?.to_vec());
        chain.push(ptr.page);
    }
    payloads.reverse();
    Ok((Allocator::decode(&payloads.concat(), next_page)?, chain))
}

/// Persists `alloc` on top of the chain at `head`, queueing the pages in
/// `writes`; returns the new head and the pages of the whole chain. With
/// `rewrite`, the chain is replaced by a fresh snapshot, in the lowest pages.
pub(crate) fn store(
    pager: &Pager,
    alloc: &mut Allocator,
    sealer: &Sealer,
    (head, chain): (Option<NodePtr>, &[u64]),
    rewrite: bool,
    writes: &mut Vec<PageWrite>,
) -> Result<(Option<NodePtr>, Vec<u64>)> {
    let room = pager.page_size().saturating_sub(HEADER);
    let pages_for = |bytes: usize| bytes.div_ceil(room).max(1);
    let append = head.is_some() && !rewrite;
    if append && alloc.log_len() == 0 {
        alloc.clear_log();
        return Ok((head, chain.to_vec()));
    }
    let (log, snapshot) = (pages_for(alloc.log_len()), pages_for(alloc.snapshot_len()));
    if append
        && log < snapshot
        && chain.len().saturating_add(log) <= snapshot.saturating_mul(2).saturating_add(CHAIN_SLACK)
    {
        let mut fresh = Vec::with_capacity(log);
        // Allocating logs changes as well, which must fit too.
        while fresh.len() < pages_for(alloc.log_len()) {
            fresh.push(alloc.alloc(1)?);
        }
        let head = write_chain(pager, sealer, head, &fresh, &alloc.encode_log(), writes)?;
        alloc.clear_log();
        return Ok((Some(head), [chain, &fresh].concat()));
    }
    for &page in chain {
        alloc.free_later(sealer.txn, page, 1)?;
    }
    // Growing the file past a staged lease adds extents, which must fit too.
    let mut fresh = Vec::new();
    while fresh.len() < pages_for(alloc.snapshot_len()) {
        fresh.push(alloc.alloc(1)?);
    }
    let head = write_chain(
        pager,
        sealer,
        None,
        &fresh,
        &alloc.encode_snapshot(),
        writes,
    )?;
    alloc.clear_log();
    Ok((Some(head), fresh))
}

/// Spreads `bytes` over `fresh` pages ahead of the chain at `tail`: the
/// last page becomes the head, so reading from the tail keeps byte order.
fn write_chain(
    pager: &Pager,
    sealer: &Sealer,
    tail: Option<NodePtr>,
    fresh: &[u64],
    bytes: &[u8],
    writes: &mut Vec<PageWrite>,
) -> Result<NodePtr> {
    let page_size = pager.page_size();
    let mut chunks = bytes.chunks(page_size.saturating_sub(HEADER));
    let mut next = tail;
    for &page in fresh {
        let chunk = chunks.next().unwrap_or_default();
        let mut data = Vec::with_capacity(page_size);
        NodePtr::encode_opt(next, &mut data);
        data.put_u32(u32::try_from(chunk.len()).map_err(|_| overflow())?);
        data.extend_from_slice(chunk);
        data.resize(page_size, 0);
        let ptr = sealer.seal(page, &mut data)?;
        writes.push(PageWrite {
            offset: pager.offset(page)?,
            data,
        });
        next = Some(ptr);
    }
    if chunks.next().is_some() {
        return Err(overflow());
    }
    next.ok_or_else(overflow)
}
