//! Values too large for a leaf, stored as a list of contiguous page runs.
//!
//! A stored value is tagged: `0 | bytes` inline, or `1 | BlobRef`:
//! `len u64 | crc32c u32 | count u16 | (start page u64, pages u32) * count`.

mod reader;
mod writer;

pub use reader::BlobReader;
pub(crate) use writer::ExtentWriter;

use crate::{
    Error, Result,
    btree::WriteSet,
    bytes::{Put, Reader},
    checksum,
    num::{add, mul, overflow, to_u64, to_usize},
    pager::Pager,
};

const INLINE: u8 = 0;
const BLOB: u8 = 1;
const REF_HEADER: usize = 1 + 8 + 4 + 2;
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
    for e in extents(stored)? {
        ws.alloc.free_later(ws.txn, e.start, e.pages);
    }
    Ok(())
}

/// The value's bytes, reading blobs fully and checking their checksum.
pub(crate) fn load(pager: &Pager, stored: &[u8]) -> Result<Vec<u8>> {
    match decode(stored)? {
        Stored::Inline(value) => Ok(value.to_vec()),
        Stored::Blob(blob) => read_all(pager, &blob),
    }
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
        out.put_u16(u16::try_from(self.extents.len()).map_err(|_| overflow())?);
        for e in &self.extents {
            out.put_u64(e.start);
            out.put_u32(u32::try_from(e.pages).map_err(|_| overflow())?);
        }
        Ok(out)
    }

    fn decode(body: &[u8]) -> Result<Self> {
        let mut r = Reader::new(body);
        let (len, crc, count) = (r.u64()?, r.u32()?, r.u16()?);
        let extents = (0..count)
            .map(|_| {
                Ok(Extent {
                    start: r.u64()?,
                    pages: u64::from(r.u32()?),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if len == 0 || extents.iter().any(|e| e.pages == 0) {
            return Err(Error::Corruption("malformed blob reference"));
        }
        Ok(Self { len, crc, extents })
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
