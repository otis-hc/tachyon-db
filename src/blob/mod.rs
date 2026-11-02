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
//! Every blob page ends in a check of itself, so a read is verified wherever it
//! starts. In an encrypted file that's a tag: the page holds `page size - 16`
//! bytes, sealed under a key derived from the blob's id, with the page's index
//! in the blob as the nonce, so pages can't move within a blob or between blobs.
//! In a plain file it's a CRC32C over the page and its place, which is the
//! blob's transaction, first page and the page's index. The reference's CRC32C
//! covers those checks in order, which a full read and recovery compare too:
//! transaction ids repeat after a rollback, so a stale page can pass its own.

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
    pager::{BLOB_CRC_LEN, Check, Pager, meta::FIRST_DATA_PAGE},
};

pub(crate) const INLINE: u8 = 0;
const BLOB: u8 = 1;
/// In a reference's `len`: the blob is encrypted.
const SEALED: u64 = 1 << 63;
/// With a blob id, the longer of the two forms.
const REF_HEADER: usize = 1 + 8 + TAG_LEN + 8 + 2;
const EXTENT_LEN: usize = 12;
/// Pages of a blob read at once.
pub(crate) const BATCH_PAGES: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Extent {
    pub(crate) start: u64,
    pub(crate) pages: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct BlobRef {
    pub(crate) len: u64,
    /// The CRC32C of its pages' checks, or the id of an encrypted blob.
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

/// Checks a blob, reading it through a fixed-size buffer and taking its pages
/// from `budget` (see [`spend`]).
pub(crate) fn verify(pager: &Pager, blob: &BlobRef, budget: &mut u64) -> Result<()> {
    spend(budget, blob.extents.iter().map(|e| e.pages).sum())?;
    for_each_batch(pager, blob, |_| {})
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

    /// Checks that the extents have room for the length.
    pub(crate) fn check_len(&self, pager: &Pager) -> Result<()> {
        let payload = to_u64(pager.blob_payload());
        let total = self
            .extents
            .iter()
            .try_fold(0, |sum, e| add(sum, e.pages))?;
        if mul(total, payload)? < self.len {
            return Err(Error::Corruption("blob longer than its extents"));
        }
        Ok(())
    }

    /// What ties a plain blob's pages to it, from its transaction and first page.
    fn page_seed(&self, txn: u64) -> u32 {
        page_seed(txn, self.extents.first().map_or(0, |e| e.start))
    }
}

fn page_seed(txn: u64, first_page: u64) -> u32 {
    checksum::update(
        checksum::crc32c(&txn.to_le_bytes()),
        &first_page.to_le_bytes(),
    )
}

fn page_crc(seed: u32, index: u64, body: &[u8]) -> u32 {
    checksum::update(checksum::update(seed, &index.to_le_bytes()), body)
}

/// Appends `plain`, cut into `payload`-sized pieces, as whole plain pages that
/// end in their checks, which it adds to `whole`; `first` is the first piece's
/// index in the blob.
fn seal_crc_pages(seed: u32, first: u64, plain: &[u8], payload: usize, whole: &mut u32) -> Vec<u8> {
    let pages = plain.len().div_ceil(payload.max(1));
    let mut out = Vec::with_capacity(pages.saturating_mul(payload.saturating_add(BLOB_CRC_LEN)));
    for (index, piece) in (first..).zip(plain.chunks(payload.max(1))) {
        out.extend_from_slice(piece);
        let crc = page_crc(seed, index, piece).to_le_bytes();
        out.extend_from_slice(&crc);
        *whole = checksum::update(*whole, &crc);
    }
    out
}

/// Checks whole plain pages and closes the gaps their checks leave, shrinking
/// `pages` to the bytes they hold; adds the checks to `whole`.
fn open_crc_pages(
    seed: u32,
    first: u64,
    pages: &mut Vec<u8>,
    page_size: usize,
    whole: &mut u32,
) -> Result<()> {
    let payload = page_size.saturating_sub(BLOB_CRC_LEN);
    let (mut start, mut kept, mut index) = (0, 0, first);
    while start < pages.len() {
        let end = start.saturating_add(page_size);
        let page = pages
            .get(start..end)
            .ok_or(Error::Corruption("short blob page"))?;
        let (body, stored) = page.split_at(payload);
        if stored != page_crc(seed, index, body).to_le_bytes() {
            return Err(Error::Corruption("blob page checksum mismatch"));
        }
        *whole = checksum::update(*whole, stored);
        pages.copy_within(start..start.saturating_add(payload), kept);
        kept = kept.saturating_add(payload);
        start = end;
        index = index.saturating_add(1);
    }
    pages.truncate(kept);
    Ok(())
}

/// Reads and checks contiguous pages of a blob from its page `first`, at most
/// a batch, leaving what they hold in `out` and adding a plain blob's page
/// checks to `whole`.
pub(crate) fn load_pages(
    pager: &Pager,
    blob: &BlobRef,
    first: u64,
    out: &mut Vec<u8>,
    whole: &mut u32,
) -> Result<()> {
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
        return match (blob.check, pager.crypt()) {
            (Check::Tag(id), Some(crypt)) => {
                crypto::open_blob_pages(&*crypt.blob_key(&id)?, first, out, pager.page_size())
            }
            (Check::Crc(_), None) => open_crc_pages(
                blob.page_seed(blob.txn),
                first,
                out,
                pager.page_size(),
                whole,
            ),
            _ => Err(Error::Corruption("blob of the wrong kind")),
        };
    }
    Err(Error::Corruption("blob longer than its extents"))
}

/// Hands every batch of a blob's bytes to `f`, in order, then checks the
/// whole of a plain blob.
fn for_each_batch(pager: &Pager, blob: &BlobRef, mut f: impl FnMut(&[u8])) -> Result<()> {
    let mut left = blob.len;
    let mut page = 0;
    let mut crc = 0;
    let mut batch = Wiped::default();
    while left > 0 {
        load_pages(pager, blob, page, &mut batch, &mut crc)?;
        let bytes = to_u64(batch.len()).min(left);
        let held = batch.get(..to_usize(bytes)?).ok_or_else(overflow)?;
        f(held);
        left = left.saturating_sub(bytes);
        let run = batch.len().div_ceil(pager.blob_payload().max(1));
        page = add(page, to_u64(run))?;
    }
    if matches!(blob.check, Check::Crc(whole) if whole != crc) {
        return Err(Error::Corruption("blob checksum mismatch"));
    }
    Ok(())
}

fn read_all(pager: &Pager, blob: &BlobRef) -> Result<Vec<u8>> {
    blob.check_len(pager)?;
    // Checked first, as a corrupt length must not reach the allocator.
    if blob.len > pager.io().size()? {
        return Err(Error::Corruption("blob longer than the file"));
    }
    let mut out = Vec::new();
    out.reserve_exact(to_usize(blob.len)?);
    for_each_batch(pager, blob, |bytes| out.extend_from_slice(bytes))?;
    Ok(out)
}
