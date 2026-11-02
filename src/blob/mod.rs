//! Values too large for a leaf, stored outside the tree as a list of
//! contiguous page runs.
//!
//! Every stored value starts with a tag. `0 | bytes` is an inline value, and
//! `1 | BlobRef` points at a blob:
//!
//! ```text
//! len u64 | crc32c u32 | txn u64 | count u16 | (start page u64, pages u32) * count
//! ```
//!
//! In an encrypted file the top bit of `len` is set, and a random 16-byte id
//! takes the CRC's place.
//!
//! Blob pages are written ahead of the commit, outside the checksum chain of
//! the tree. The reference's `txn` is what lets recovery find and check the
//! blobs a torn commit may have written.
//!
//! In an encrypted file each blob page holds `page size - 16` bytes and ends in
//! its own tag, sealed under a key derived from the blob's id, with the page's
//! index in the blob as the nonce. Pages therefore can't move within a blob or
//! between blobs, and every read is authenticated wherever it starts. A plain
//! blob has one checksum over all of it, which only a full read can verify.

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
    crypto::{self, TAG_LEN, Tag, Wiped},
    num::{add, mul, overflow, to_u64, to_usize},
    pager::{Check, Pager, meta::FIRST_DATA_PAGE},
};

pub(crate) const INLINE: u8 = 0;
const BLOB: u8 = 1;
/// In a reference's `len`: the blob is encrypted.
const SEALED: u64 = 1 << 63;
/// With a blob id, the longer of the two forms.
const REF_HEADER: usize = 1 + 8 + TAG_LEN + 8 + 2;
const EXTENT_LEN: usize = 12;
/// Upper bound on one read while loading a blob, so a corrupt length runs
/// into the end of the file before it can exhaust memory.
const READ_CHUNK: usize = 1 << 20;
/// Pages of an encrypted blob read at once.
pub(crate) const BATCH_PAGES: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Extent {
    pub(crate) start: u64,
    pub(crate) pages: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct BlobRef {
    pub(crate) len: u64,
    /// The running CRC32C, or the id of an encrypted blob.
    pub(crate) check: Check,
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
    if let Check::Tag(id) = blob.check {
        return for_each_batch(pager, blob, &id, |_| {});
    }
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
    if Check::Crc(crc) != blob.check {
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
        match self.check {
            Check::Crc(crc) => {
                out.put_u64(self.len);
                out.put_u32(crc);
            }
            Check::Tag(id) => {
                out.put_u64(self.len | SEALED);
                out.extend_from_slice(&id);
            }
        }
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
        let raw_len = r.u64()?;
        let len = raw_len & !SEALED;
        let check = if raw_len & SEALED != 0 {
            let id: Tag = r.take(TAG_LEN)?.try_into().map_err(|_| overflow())?;
            Check::Tag(id)
        } else {
            Check::Crc(r.u32()?)
        };
        let (txn, count) = (r.u64()?, r.u16()?);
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
            check,
            txn,
            extents,
        })
    }

    /// Each extent's file offset and the blob bytes it holds.
    pub(crate) fn segments(&self, pager: &Pager) -> Result<Vec<(u64, u64)>> {
        let page_size = to_u64(pager.blob_payload());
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

/// Reads and opens contiguous pages of an encrypted blob from its page
/// `first`, at most a batch, into `out`.
pub(crate) fn load_sealed(
    pager: &Pager,
    blob: &BlobRef,
    id: &Tag,
    first: u64,
    out: &mut Vec<u8>,
) -> Result<()> {
    let crypt = pager.crypt().ok_or(Error::Corruption("encrypted blob"))?;
    let mut skip = first;
    for e in &blob.extents {
        if skip >= e.pages {
            skip = skip.saturating_sub(e.pages);
            continue;
        }
        let run = e.pages.saturating_sub(skip).min(to_u64(BATCH_PAGES));
        out.resize(to_usize(mul(run, to_u64(pager.page_size()))?)?, 0);
        pager
            .io()
            .read_at(pager.offset(add(e.start, skip)?)?, out)?;
        return crypto::open_blob_pages(&*crypt.blob_key(id)?, first, out, pager.page_size());
    }
    Err(Error::Corruption("blob longer than its extents"))
}

/// Hands every batch of an encrypted blob's plaintext to `f`, in order.
fn for_each_batch(pager: &Pager, blob: &BlobRef, id: &Tag, mut f: impl FnMut(&[u8])) -> Result<()> {
    let mut left = blob.len;
    let mut page = 0;
    let mut batch = Wiped::default();
    while left > 0 {
        load_sealed(pager, blob, id, page, &mut batch)?;
        let bytes = to_u64(batch.len()).min(left);
        f(batch.get(..to_usize(bytes)?).ok_or_else(overflow)?);
        left = left.saturating_sub(bytes);
        let run = batch.len().div_ceil(pager.blob_payload().max(1));
        page = add(page, to_u64(run))?;
    }
    Ok(())
}

fn read_all(pager: &Pager, blob: &BlobRef) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    if let Check::Tag(id) = blob.check {
        out.reserve_exact(to_usize(blob.len)?);
        for_each_batch(pager, blob, &id, |plain| out.extend_from_slice(plain))?;
        return Ok(out);
    }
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
    if Check::Crc(checksum::crc32c(&out)) != blob.check {
        return Err(Error::Corruption("blob checksum mismatch"));
    }
    Ok(out)
}
