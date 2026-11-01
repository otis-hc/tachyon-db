//! Streams a value to fresh extents through one fixed-size buffer.

use std::mem;

use super::{BlobRef, Extent, inline, max_extents};
use crate::{
    Result,
    btree::{WriteSet, max_inline},
    checksum,
    io::PageWrite,
    num::{add, to_u64},
    pager::Pager,
};

/// Bytes buffered between writes; a multiple of every page size.
const CHUNK: usize = 256 << 10;

pub(crate) struct ExtentWriter {
    buf: Vec<u8>,
    blob: BlobRef,
}

impl ExtentWriter {
    pub(crate) fn new() -> Self {
        Self {
            buf: Vec::with_capacity(CHUNK),
            blob: BlobRef::default(),
        }
    }

    pub(crate) fn write(
        &mut self,
        pager: &Pager,
        ws: &mut WriteSet,
        mut data: &[u8],
    ) -> Result<()> {
        while !data.is_empty() {
            let room = CHUNK.saturating_sub(self.buf.len());
            let (head, rest) = data.split_at(room.min(data.len()));
            self.buf.extend_from_slice(head);
            self.blob.crc = checksum::update(self.blob.crc, head);
            self.blob.len = add(self.blob.len, to_u64(head.len()))?;
            data = rest;
            if self.buf.len() >= CHUNK {
                self.flush(pager, ws)?;
            }
        }
        Ok(())
    }

    /// The stored form: inline if it fits in a leaf, else a blob reference.
    pub(crate) fn finish(mut self, pager: &Pager, ws: &mut WriteSet) -> Result<Vec<u8>> {
        if self.blob.extents.is_empty() && self.buf.len() < max_inline(pager.page_size()) {
            return Ok(inline(&self.buf));
        }
        self.flush(pager, ws)?;
        self.blob.txn = ws.txn;
        self.blob.encode()
    }

    /// Returns the pages of an unfinished value.
    pub(crate) fn abort(self, ws: &mut WriteSet) -> Result<()> {
        self.blob
            .extents
            .iter()
            .try_for_each(|e| ws.alloc.free_now(e.start, e.pages))
    }

    fn flush(&mut self, pager: &Pager, ws: &mut WriteSet) -> Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let page_size = pager.page_size();
        let count = self.buf.len().div_ceil(page_size);
        self.buf.resize(count.saturating_mul(page_size), 0);
        let start = self.place(pager, ws, to_u64(count))?;
        let data = mem::replace(&mut self.buf, Vec::with_capacity(CHUNK));
        ws.modified = true;
        pager.write(vec![PageWrite {
            offset: pager.offset(start)?,
            data,
        }])
    }

    /// Extends the last extent in place when possible; once the reference
    /// nears its extent limit, grows at the file's end, which always extends.
    fn place(&mut self, pager: &Pager, ws: &mut WriteSet, run: u64) -> Result<u64> {
        if let Some(last) = self.blob.extents.last_mut() {
            let end = add(last.start, last.pages)?;
            if ws.alloc.alloc_at(end, run)? {
                last.pages = add(last.pages, run)?;
                return Ok(end);
            }
        }
        let start = if self.blob.extents.len().saturating_add(1) >= max_extents(pager.page_size()) {
            ws.alloc.alloc_tail(run)?
        } else {
            ws.alloc.alloc(run)?
        };
        self.blob.extents.push(Extent { start, pages: run });
        Ok(start)
    }
}
