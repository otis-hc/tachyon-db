//! Values too large for a leaf, stored as a list of contiguous page runs.
//!
//! A stored value is tagged: `0 | bytes` inline, or `1 | BlobRef`:
//! `len u64 | crc32c u32 | txn u64 | count u16 | (start page u64, pages u32) * count`.
//!
//! Blob pages are written before commit, outside the page checksum chain;
//! `txn` lets recovery check the blobs a torn commit may have written.

mod reader;
mod writer;

pub use reader::BlobReader;
pub(crate) use writer::ExtentWriter;

use std::borrow::Cow;

use crate::{
    Error, Result,
    btree::{WriteSet, spend},
    bytes::{Put, Reader},
    checksum,
    num::{add, mul, overflow, to_u64, to_usize},
    pager::{Pager, meta::FIRST_DATA_PAGE},
};

pub(crate) const INLINE: u8 = 0;
const BLOB: u8 = 1;
const REF_HEADER: usize = 1 + 8 + 4 + 8 + 2;
const EXTENT_LEN: usize = 12;
/// Upper bound on one read while loading a blob, so a corrupt length runs
/// into the end of the file before it can exhaust memory.
const READ_CHUNK: usize = 1 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Extent {
    pub(crate) start: u64,
    pub(crate) pages: u64,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct BlobRef {
    pub(crate) len: u64,
    pub(crate) crc: u32,
    /// The transaction that wrote it.
    pub(crate) txn: u64,
    pub(crate) extents: Vec<Extent>,
}

pub(crate) enum Stored<'a> {
    Inline(&'a [u8]),
    Blob(BlobRef),
}

pub(crate) fn inline(value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(value.len().saturating_add(1));
    out.push(INLINE);
    out.extend_from_slice(value);
    out
}

#[inline]
pub(crate) fn decode(stored: &[u8]) -> Result<Stored<'_>> {
    match stored.split_first() {
        Some((&INLINE, value)) => Ok(Stored::Inline(value)),
        Some((&BLOB, body)) => BlobRef::decode(body).map(Stored::Blob),
        _ => Err(Error::Corruption("bad value tag")),
    }
}

/// Extents a stored value refers to; none for inline values.
pub(crate) fn extents(stored: &[u8]) -> Result<Vec<Extent>> {
    Ok(match decode(stored)? {
        Stored::Inline(_) => Vec::new(),
        Stored::Blob(blob) => blob.extents,
    })
}

/// Frees the pages of a replaced or deleted value once no reader needs them.
pub(crate) fn release(ws: &mut WriteSet, stored: &[u8]) -> Result<()> {
    extents(stored)?
        .iter()
        .try_for_each(|e| ws.alloc.free_later(ws.txn, e.start, e.pages))
}

/// A blob's bytes, checking their checksum; `None` for an inline value,
/// which is `stored` past its tag.
#[inline]
pub(crate) fn load_blob(pager: &Pager, stored: &[u8]) -> Result<Option<Vec<u8>>> {
    match decode(stored)? {
        Stored::Inline(_) => Ok(None),
        Stored::Blob(blob) => read_all(pager, &blob).map(Some),
    }
}

/// The value's bytes, reading blobs fully and checking their checksum.
#[inline]
pub(crate) fn load<'a>(pager: &Pager, stored: &'a [u8]) -> Result<Cow<'a, [u8]>> {
    match decode(stored)? {
        Stored::Inline(value) => Ok(Cow::Borrowed(value)),
        Stored::Blob(blob) => read_all(pager, &blob).map(Cow::Owned),
    }
}

/// Checks a blob's checksum, reading it through a fixed-size buffer and
/// taking its pages from `budget` (see [`spend`]).
pub(crate) fn verify(pager: &Pager, blob: &BlobRef, budget: &mut u64) -> Result<()> {
    spend(budget, blob.extents.iter().map(|e| e.pages).sum())?;
    let mut buf = vec![0; to_usize(blob.len)?.min(READ_CHUNK)];
    let mut crc = 0;
    for (offset, bytes) in blob.segments(pager)? {
        let mut done = 0;
        while done < bytes {
            let n = to_usize(bytes.saturating_sub(done))?.min(buf.len());
            let chunk = buf.get_mut(..n).ok_or_else(overflow)?;
            pager.io().read_at(add(offset, done)?, chunk)?;
            crc = checksum::update(crc, chunk);
            done = add(done, to_u64(n))?;
        }
    }
    if crc != blob.crc {
        return Err(Error::Corruption("blob checksum mismatch"));
    }
    Ok(())
}

/// Most extents a reference may hold and still fit inline.
pub(crate) fn max_extents(page_size: usize) -> usize {
    crate::btree::max_entry(page_size)
        .saturating_sub(REF_HEADER)
        .checked_div(EXTENT_LEN)
        .unwrap_or(0)
}

impl BlobRef {
    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(
            REF_HEADER.saturating_add(self.extents.len().saturating_mul(EXTENT_LEN)),
        );
        out.put_u8(BLOB);
        out.put_u64(self.len);
        out.put_u32(self.crc);
        out.put_u64(self.txn);
        out.put_u16(u16::try_from(self.extents.len()).map_err(|_| overflow())?);
        for e in &self.extents {
            out.put_u64(e.start);
            out.put_u32(u32::try_from(e.pages).map_err(|_| overflow())?);
        }
        Ok(out)
    }

    // Out of line, so the inline case stays cheap to reach in `decode`.
    #[inline(never)]
    fn decode(body: &[u8]) -> Result<Self> {
        let mut r = Reader::new(body);
        let (len, crc, txn, count) = (r.u64()?, r.u32()?, r.u64()?, r.u16()?);
        let extents = (0..count)
            .map(|_| {
                Ok(Extent {
                    start: r.u64()?,
                    pages: u64::from(r.u32()?),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if len == 0
            || extents
                .iter()
                .any(|e| e.pages == 0 || e.start < FIRST_DATA_PAGE)
        {
            return Err(Error::Corruption("malformed blob reference"));
        }
        Ok(Self {
            len,
            crc,
            txn,
            extents,
        })
    }

    /// Each extent's file offset and the blob bytes it holds.
    pub(crate) fn segments(&self, pager: &Pager) -> Result<Vec<(u64, u64)>> {
        let page_size = to_u64(pager.page_size());
        let mut left = self.len;
        let segments = self
            .extents
            .iter()
            .map(|e| {
                let bytes = mul(e.pages, page_size)?.min(left);
                left = left.saturating_sub(bytes);
                Ok((pager.offset(e.start)?, bytes))
            })
            .collect::<Result<Vec<_>>>()?;
        if left != 0 {
            return Err(Error::Corruption("blob longer than its extents"));
        }
        Ok(segments)
    }
}

fn read_all(pager: &Pager, blob: &BlobRef) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for (offset, bytes) in blob.segments(pager)? {
        let mut done = 0;
        while done < bytes {
            let n = to_usize(bytes.saturating_sub(done))?.min(READ_CHUNK);
            let start = out.len();
            out.resize(start.saturating_add(n), 0);
            let buf = out.get_mut(start..).ok_or_else(overflow)?;
            pager.io().read_at(add(offset, done)?, buf)?;
            done = add(done, to_u64(n))?;
        }
    }
    if checksum::crc32c(&out) != blob.crc {
        return Err(Error::Corruption("blob checksum mismatch"));
    }
    Ok(out)
}
