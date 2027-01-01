//! Streaming writes: a value goes to fresh extents through one fixed-size
//! buffer, so its size never reaches memory.

use std::mem;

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
pub(crate) const CHUNK: usize = 256 << 10;

/// Where a blob's pages go.
pub(crate) trait Place {
    /// Room for the next pages of a blob laid out in `extents`: where it
    /// starts and how many pages it has, which can be fewer or more than `run`.
    fn place(&mut self, pager: &Pager, extents: &[Extent], run: u64) -> Result<(u64, u64)>;

    /// Takes back room placed past the blob's end, from places that give more
    /// than asked for.
    fn give_back(&mut self, _spare: Extent) -> Result<()> {
        Ok(())
    }
}

impl Place for WriteSet {
    /// Extends the last extent in place when possible. Once the reference
    /// nears its extent limit, grows at the file's end by half the blob's size,
    /// so staged blobs' leases can get in the way only a few more times.
    fn place(&mut self, pager: &Pager, extents: &[Extent], run: u64) -> Result<(u64, u64)> {
        self.modified = true;
        let mut alloc = self.alloc();
        if let Some(last) = extents.last() {
            let end = add(last.start, last.pages)?;
            if alloc.alloc_at(end, run)? {
                return Ok((end, run));
            }
        }
        if extents.len().saturating_add(1) < max_extents(pager.page_size()) {
            return Ok((alloc.alloc(run)?, run));
        }
        let written: u64 = extents.iter().map(|e| e.pages).sum();
        let room = run.max(written >> 1);
        Ok((alloc.alloc_tail(room)?, room))
    }

    fn give_back(&mut self, spare: Extent) -> Result<()> {
        self.alloc().free_now(spare.start, spare.pages)
    }
}

/// Fills the lowest free pages below a page first, however short their runs,
/// to move a blob toward the front of the file.
pub(crate) struct Below<'a>(pub(crate) &'a mut WriteSet, pub(crate) u64);

impl Below<'_> {
    /// Whether a blob of `size` pages fits below the page, in as many extents
    /// as a reference holds.
    pub(crate) fn fits(&self, pager: &Pager, size: u64) -> bool {
        let extents = max_extents(pager.page_size()).saturating_sub(1);
        self.0.alloc().free_below(self.1, extents) >= size
    }
}

impl Place for Below<'_> {
    fn place(&mut self, pager: &Pager, extents: &[Extent], run: u64) -> Result<(u64, u64)> {
        if extents.len().saturating_add(1) < max_extents(pager.page_size()) {
            let low = self.0.alloc().alloc_below(run, self.1)?;
            if let Some(found) = low {
                self.0.modified = true;
                return Ok(found);
            }
        }
        self.0.place(pager, extents, run)
    }

    fn give_back(&mut self, spare: Extent) -> Result<()> {
        self.0.give_back(spare)
    }
}

/// A value once written: in a leaf, or a blob whose `txn` is left to whoever
/// stores the reference.
pub(crate) enum Written {
    Inline(Wiped<u8>),
    Blob(BlobRef),
}

impl Written {
    /// The stored form, as written by transaction `txn`.
    pub(crate) fn stored(self, txn: u64) -> Result<Vec<u8>> {
        match self {
            Self::Inline(value) => Ok(inline(&value)),
            Self::Blob(mut blob) => {
                blob.txn = txn;
                blob.encode()
            }
        }
    }

    pub(crate) fn len(&self) -> u64 {
        match self {
            Self::Inline(value) => to_u64(value.0.len()),
            Self::Blob(blob) => blob.len,
        }
    }
}

const fn unwritten() -> BlobRef {
    BlobRef {
        len: 0,
        // Replaced on the first flush.
        id: BlobId::Plain(0),
        txn: 0,
        extents: Vec::new(),
    }
}

pub(crate) struct ExtentWriter {
    buf: Wiped<u8>,
    blob: BlobRef,
    key: Option<Box<dyn crypto::PageKey>>,
    /// Pages written so far.
    pages: u64,
    /// Room already placed for the pages after those.
    spare: Option<Extent>,
    /// Values shorter stay inline; by default, those that fit a leaf.
    inline: Option<usize>,
    /// The value's length, if it's known up front.
    expected: Option<u64>,
}

impl ExtentWriter {
    pub(crate) fn new() -> Self {
        Self {
            buf: Wiped::default(),
            key: None,
            blob: unwritten(),
            pages: 0,
            spare: None,
            inline: None,
            expected: None,
        }
    }

    /// Buffers no more than a value of `len` bytes needs, which then must be
    /// its length.
    pub(crate) const fn expecting(mut self, len: u64) -> Self {
        self.expected = Some(len);
        self
    }

    /// Keeps only values shorter than `limit` inline.
    pub(crate) const fn inline_below(mut self, limit: usize) -> Self {
        self.inline = Some(limit);
        self
    }

    pub(crate) fn write(
        &mut self,
        pager: &Pager,
        to: &mut dyn Place,
        mut data: &[u8],
    ) -> Result<()> {
        // Whole pages, as only the last one may be padded.
        let payload = pager.blob_payload();
        let limit = CHUNK
            .checked_div(pager.page_size())
            .unwrap_or(0)
            .saturating_mul(payload);
        self.blob.len = add(self.blob.len, to_u64(data.len()))?;
        while !data.is_empty() {
            if self.buf.is_empty() && data.len() >= limit {
                let (chunk, rest) = data.split_at(limit);
                self.write_pages(pager, to, chunk)?;
                data = rest;
                continue;
            }
            if self.buf.capacity() == 0 {
                let room = self.room(payload, limit)?;
                self.buf.reserve_exact(room);
            }
            let room = limit.saturating_sub(self.buf.len());
            let (head, rest) = data.split_at(room.min(data.len()));
            self.buf.extend_from_slice(head);
            data = rest;
            if self.buf.len() >= limit {
                self.flush(pager, to)?;
            }
        }
        Ok(())
    }

    /// What to reserve for the buffer: `limit`, or the whole pages that hold
    /// the value if that's less, as the last one gets padded.
    fn room(&self, payload: usize, limit: usize) -> Result<usize> {
        match self.expected {
            Some(len) if len < to_u64(limit) => {
                Ok(to_usize(len)?.div_ceil(payload).saturating_mul(payload))
            }
            _ => Ok(limit),
        }
    }

    /// Inline if it fits in a leaf, else a blob. Leaves the writer empty.
    pub(crate) fn finish(&mut self, pager: &Pager, to: &mut dyn Place) -> Result<Written> {
        let limit = self.inline.unwrap_or_else(|| max_inline(pager.page_size()));
        if self.blob.extents.is_empty() && self.buf.len() < limit {
            self.blob.len = 0;
            return Ok(Written::Inline(mem::take(&mut self.buf)));
        }
        self.flush(pager, to)?;
        if let Some(spare) = self.spare.take() {
            to.give_back(spare)?;
        }
        self.pages = 0;
        self.key = None;
        Ok(Written::Blob(mem::replace(&mut self.blob, unwritten())))
    }

    /// Returns the pages of an unfinished value.
    pub(crate) fn abort(self, ws: &WriteSet) -> Result<()> {
        let mut alloc = ws.alloc();
        self.blob
            .extents
            .iter()
            .chain(&self.spare)
            .try_for_each(|e| alloc.free_now(e.start, e.pages))
    }

    /// The pages of an unfinished value, as `(start, pages)`.
    #[cfg(feature = "cluster")]
    pub(crate) fn extents(&self) -> Vec<(u64, u64)> {
        self.blob
            .extents
            .iter()
            .map(|e| (e.start, e.pages))
            .collect()
    }

    fn flush(&mut self, pager: &Pager, to: &mut dyn Place) -> Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let payload = pager.blob_payload();
        let count = self.buf.len().div_ceil(payload);
        self.buf.resize(count.saturating_mul(payload), 0);
        let mut buf = mem::take(&mut self.buf);
        self.write_pages(pager, to, &buf)?;
        buf.clear();
        self.buf = buf;
        Ok(())
    }

    fn write_pages(&mut self, pager: &Pager, to: &mut dyn Place, plain: &[u8]) -> Result<()> {
        let payload = pager.blob_payload();
        let count = plain.len().div_ceil(payload);
        if self.pages == 0 {
            self.blob.id = BlobId::new(pager)?;
            if let (BlobId::Sealed(id), Some(crypt)) = (self.blob.id, pager.crypt()) {
                self.key = Some(crypt.blob_key(&id)?);
            }
        }
        let data = match (self.blob.id, self.key.as_deref()) {
            (BlobId::Sealed(_), Some(key)) => {
                crypto::seal_blob_pages(key, self.pages, plain, payload)?
            }
            (BlobId::Plain(id), None) => seal_crc_pages(id, self.pages, plain, payload),
            _ => return Err(Error::Corruption("blob of the wrong kind")),
        };
        self.pages = add(self.pages, to_u64(count))?;
        let mut writes = Vec::new();
        let mut left = &data[..];
        while !left.is_empty() {
            let run = to_u64(left.len().div_ceil(pager.page_size()));
            let (start, room) = match self.spare.take() {
                Some(spare) => (spare.start, spare.pages),
                None => to.place(pager, &self.blob.extents, run)?,
            };
            let placed = room.min(run);
            if room > placed {
                self.spare = Some(Extent {
                    start: add(start, placed)?,
                    pages: room.saturating_sub(placed),
                });
            }
            match self.blob.extents.last_mut() {
                Some(last) if add(last.start, last.pages)? == start => {
                    last.pages = add(last.pages, placed)?;
                }
                _ => self.blob.extents.push(Extent {
                    start,
                    pages: placed,
                }),
            }
            if placed == run && writes.is_empty() {
                return pager.write(vec![PageWrite {
                    offset: pager.offset(start)?,
                    data,
                }]);
            }
            let (head, rest) = left.split_at(to_usize(placed)?.saturating_mul(pager.page_size()));
            writes.push(PageWrite {
                offset: pager.offset(start)?,
                data: head.to_vec(),
            });
            left = rest;
        }
        pager.write(writes)
    }
}
