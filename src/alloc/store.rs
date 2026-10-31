//! The allocator on disk: a chain of checksummed pages, rewritten each
//! commit.
//!
//! Page layout: next `Option<NodePtr>` | payload length u32 | payload.

use super::Allocator;
use crate::{
    Error, Result,
    bytes::{Put, Reader},
    checksum::crc32c,
    io::PageWrite,
    num::{overflow, to_u64, usize_from},
    pager::{NodePtr, Pager},
};

const HEADER: usize = 1 + NodePtr::LEN + 4;

/// Loads the allocator, returning it with the pages holding it.
pub(crate) fn load(
    pager: &Pager,
    head: Option<NodePtr>,
    next_page: u64,
) -> Result<(Allocator, Vec<u64>)> {
    if head.is_none() {
        return Ok((Allocator::new(next_page), Vec::new()));
    }
    let (mut bytes, mut chain, mut next) = (Vec::new(), Vec::new(), head);
    while let Some(ptr) = next {
        if to_u64(chain.len()) >= next_page {
            return Err(Error::Corruption("free-list chain loops"));
        }
        let page = pager.read_checked(&ptr)?;
        let mut r = Reader::new(&page);
        next = NodePtr::decode_opt(&mut r)?;
        let len = usize_from(r.u32()?);
        bytes.extend_from_slice(r.take(len)?);
        chain.push(ptr.page);
    }
    Ok((Allocator::decode(&bytes, next_page)?, chain))
}

/// Allocates pages for `alloc` from itself and queues them in `writes`.
///
/// Allocating never adds extents, so the encoding cannot outgrow the pages
/// counted before allocating them.
pub(crate) fn store(
    pager: &Pager,
    alloc: &mut Allocator,
    txn: u64,
    writes: &mut Vec<PageWrite>,
) -> Result<(Option<NodePtr>, Vec<u64>)> {
    let page_size = pager.page_size();
    let room = page_size.saturating_sub(HEADER);
    let count = alloc.encode().len().div_ceil(room).max(1);
    let chain = (0..count)
        .map(|_| alloc.alloc(1))
        .collect::<Result<Vec<_>>>()?;
    let bytes = alloc.encode();
    let mut chunks = bytes.chunks(room);
    let chunks: Vec<&[u8]> = chain
        .iter()
        .map(|_| chunks.next().unwrap_or_default())
        .collect();
    if chunks.len() != count || bytes.len() > room.saturating_mul(count) {
        return Err(overflow());
    }
    let mut next = None;
    for (&page, chunk) in chain.iter().zip(chunks).rev() {
        let mut data = Vec::with_capacity(page_size);
        NodePtr::encode_opt(next, &mut data);
        data.put_u32(u32::try_from(chunk.len()).map_err(|_| overflow())?);
        data.extend_from_slice(chunk);
        data.resize(page_size, 0);
        let ptr = NodePtr {
            page,
            crc: crc32c(&data),
            txn,
        };
        writes.push(PageWrite {
            offset: pager.offset(page)?,
            data,
        });
        next = Some(ptr);
    }
    Ok((next, chain))
}
