//! Streaming writes: a value goes to fresh extents through one fixed-size
//! buffer, so its size never reaches memory.

use super::{BlobId, BlobRef, Extent, inline, max_extents, seal_crc_pages};
use crate::{
    Error, Result,
    btree::{WriteSet, max_inline},
    crypto::{self, Wiped},
    io::PageWrite,
    num::{add, to_u64, to_usize},
    pager::Pager,
};

/// Bytes buffered between writes; a multiple of every page size.
const CHUNK: usize = 256 << 10;

pub(crate) struct ExtentWriter {
    buf: Wiped<u8>,
    blob: BlobRef,
    /// Pages written so far.
    pages: u64,
    /// Fill the lowest free pages below this one first, whatever their runs.
    below: Option<u64>,
}

impl ExtentWriter {
    pub(crate) fn new() -> Self {
        Self {
            buf: Wiped(Vec::with_capacity(CHUNK)),
            blob: BlobRef {
                len: 0,
                // Replaced on the first flush.
                id: BlobId::Plain(0),
                txn: 0,
                extents: Vec::new(),
            },
            pages: 0,
            below: None,
        }
    }

    /// A writer that fills the lowest free pages below page `below` first,
    /// however short their runs, to move a blob toward the front of the file.
    pub(crate) fn below(below: u64) -> Self {
        Self {
            below: Some(below),
            ..Self::new()
        }
    }

    pub(crate) fn write(
        &mut self,
        pager: &Pager,
        ws: &mut WriteSet,
        mut data: &[u8],
    ) -> Result<()> {
        // Whole pages, as only the last one may be padded.
        let payload = pager.blob_payload();
        let limit = CHUNK
            .checked_div(pager.page_size())
            .unwrap_or(0)
            .saturating_mul(payload);
        while !data.is_empty() {
            let room = limit.saturating_sub(self.buf.len());
            let (head, rest) = data.split_at(room.min(data.len()));
            self.buf.extend_from_slice(head);
            self.blob.len = add(self.blob.len, to_u64(head.len()))?;
            data = rest;
            if self.buf.len() >= limit {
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
        let payload = pager.blob_payload();
        let count = self.buf.len().div_ceil(payload);
        self.buf.resize(count.saturating_mul(payload), 0);
        if self.pages == 0 {
            self.blob.id = BlobId::new(pager)?;
        }
        let data = match (self.blob.id, pager.crypt()) {
            (BlobId::Sealed(id), Some(crypt)) => {
                crypto::seal_blob_pages(&*crypt.blob_key(&id)?, self.pages, &self.buf, payload)?
            }
            (BlobId::Plain(id), None) => seal_crc_pages(id, self.pages, &self.buf, payload),
            _ => return Err(Error::Corruption("blob of the wrong kind")),
        };
        self.buf.clear();
        self.pages = add(self.pages, to_u64(count))?;
        ws.modified = true;
        let mut writes = Vec::new();
        let mut left = &data[..];
        while !left.is_empty() {
            let run = to_u64(left.len().div_ceil(pager.page_size()));
            let (start, placed) = self.place(pager, ws, run)?;
            let (head, rest) = left.split_at(to_usize(placed)?.saturating_mul(pager.page_size()));
            writes.push(PageWrite {
                offset: pager.offset(start)?,
                data: head.to_vec(),
            });
            left = rest;
        }
        pager.write(writes)
    }

    /// Puts up to `run` pages somewhere, returning where and how many.
    fn place(&mut self, pager: &Pager, ws: &mut WriteSet, run: u64) -> Result<(u64, u64)> {
        let room = self.blob.extents.len().saturating_add(1) < max_extents(pager.page_size());
        if let Some(below) = self.below.filter(|_| room)
            && let Some((start, pages)) = ws.alloc.alloc_below(run, below)?
        {
            match self.blob.extents.last_mut() {
                Some(last) if add(last.start, last.pages)? == start => {
                    last.pages = add(last.pages, pages)?;
                }
                _ => self.blob.extents.push(Extent { start, pages }),
            }
            return Ok((start, pages));
        }
        Ok((self.place_whole(pager, ws, run)?, run))
    }

    /// Extends the last extent in place when possible; once the reference
    /// nears its extent limit, grows at the file's end, which always extends.
    fn place_whole(&mut self, pager: &Pager, ws: &mut WriteSet, run: u64) -> Result<u64> {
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
