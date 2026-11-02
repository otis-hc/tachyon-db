//! Streaming writes: a value goes to fresh extents through one fixed-size
//! buffer, so its size never reaches memory.

use super::{BlobRef, Extent, inline, max_extents, page_seed, seal_crc_pages};
use crate::{
    Error, Result,
    btree::{WriteSet, max_inline},
    crypto::{self, Wiped},
    io::PageWrite,
    num::{add, to_u64},
    pager::{Check, Pager},
};

/// Bytes buffered between writes; a multiple of every page size.
const CHUNK: usize = 256 << 10;

pub(crate) struct ExtentWriter {
    buf: Wiped<u8>,
    blob: BlobRef,
    /// Pages written so far.
    pages: u64,
}

impl ExtentWriter {
    pub(crate) fn new() -> Self {
        Self {
            buf: Wiped(Vec::with_capacity(CHUNK)),
            blob: BlobRef {
                len: 0,
                check: Check::Crc(0),
                txn: 0,
                extents: Vec::new(),
            },
            pages: 0,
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
        let start = self.place(pager, ws, to_u64(count))?;
        let data = if let Some(crypt) = pager.crypt() {
            let id = match self.blob.check {
                Check::Tag(id) => id,
                Check::Crc(_) => crypt.random_id()?,
            };
            self.blob.check = Check::Tag(id);
            crypto::seal_blob_pages(&*crypt.blob_key(&id)?, self.pages, &self.buf, payload)?
        } else {
            let Check::Crc(mut whole) = self.blob.check else {
                return Err(Error::Corruption("blob of the wrong kind"));
            };
            let first = self.blob.extents.first().map_or(start, |e| e.start);
            let seed = page_seed(ws.txn, first);
            let sealed = seal_crc_pages(seed, self.pages, &self.buf, payload, &mut whole);
            self.blob.check = Check::Crc(whole);
            sealed
        };
        self.buf.clear();
        self.pages = add(self.pages, to_u64(count))?;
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
