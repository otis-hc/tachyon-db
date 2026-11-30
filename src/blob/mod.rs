//! Values too large for a leaf, stored outside the tree as a list of
//! contiguous page runs.
//!
//! Every stored value starts with a tag. `0 | bytes` is an inline value, and
//! `1 | BlobRef` points at a blob:
//!
//! ```text
//! len u64 | id u64 | txn u64 | count u16 | (start page u64, pages u32) * count
//! ```
//!
//! In an encrypted file the top bit of `len` is set, and the id takes 16 bytes.
//!
//! Blob pages are written ahead of the commit, outside the checksum chain of
//! the tree. The reference's `txn` is what lets recovery find and check the
//! blobs a torn commit may have written.
//!
//! Every blob page ends in a check of itself, so a read is verified wherever it
//! starts. In an encrypted file that's a tag: the page holds `page size - 16`
//! bytes, sealed under a key derived from the blob's id, with the page's index
//! in the blob as the nonce, so pages can't move within a blob or between blobs.
//! In a plain file it's a CRC32C over the blob's id, the page's index and the
//! page. Ids are random, because transaction ids and pages repeat after a
//! rollback: a page left by a blob that was rolled back must fail its check,
//! which also lets a mirror's other copy take its place.

mod reader;
mod stage;
mod writer;

pub use reader::BlobReader;
pub use stage::{BlobStager, StagedBlob};
pub(crate) use writer::{Below, ExtentWriter, Place, Written};

use std::{
    hash::{BuildHasher, RandomState},
    sync::atomic::{AtomicU64, Ordering},
};

use crate::{
    Error, Result,
    btree::{WriteSet, spend},
    bytes::{Put, Reader},
    checksum::CRC32C,
    crypto::{self, TAG_LEN, Tag, Wiped},
    num::{add, mul, overflow, to_u64, to_usize},
    pager::{BLOB_CRC_LEN, Pager, meta::FIRST_DATA_PAGE},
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

/// What ties a blob's pages to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BlobId {
    Plain(u64),
    /// Derives the key that seals the pages.
    Sealed(Tag),
}

impl BlobId {
    /// A fresh id: random for an encrypted blob, and for a plain one unlike
    /// any a process before a rollback could have picked, as the hasher's keys
    /// are random per process.
    pub(crate) fn new(pager: &Pager) -> Result<Self> {
        static COUNT: AtomicU64 = AtomicU64::new(0);
        Ok(match pager.crypt() {
            Some(crypt) => Self::Sealed(crypt.random_id()?),
            None => Self::Plain(RandomState::new().hash_one(COUNT.fetch_add(1, Ordering::Relaxed))),
        })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct BlobRef {
    pub(crate) len: u64,
    pub(crate) id: BlobId,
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
pub(crate) fn release(ws: &WriteSet, stored: &[u8]) -> Result<()> {
    extents(stored)?
        .iter()
        .try_for_each(|e| ws.alloc().free_later(ws.txn, e.start, e.pages))
}

/// Runs `f` on the value's bytes, reading a blob fully and checking its
/// checksum into a buffer wiped afterwards.
#[inline]
pub(crate) fn with_value<T>(
    pager: &Pager,
    stored: &[u8],
    f: impl FnOnce(&[u8]) -> Result<T>,
) -> Result<T> {
    match decode(stored)? {
        Stored::Inline(value) => f(value),
        Stored::Blob(blob) => f(&read_all(pager, &blob)?),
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
        match self.id {
            BlobId::Plain(id) => {
                out.put_u64(self.len);
                out.put_u64(id);
            }
            BlobId::Sealed(id) => {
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
        let id = if raw_len & SEALED != 0 {
            BlobId::Sealed(r.take(TAG_LEN)?.try_into().map_err(|_| overflow())?)
        } else {
            BlobId::Plain(r.u64()?)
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
            id,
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
}

fn page_crc(id: u64, index: u64, body: &[u8]) -> u32 {
    let mut crc = CRC32C.digest();
    crc.update(&id.to_le_bytes());
    crc.update(&index.to_le_bytes());
    crc.update(body);
    crc.finalize()
}

/// Appends `plain`, cut into `payload`-sized pieces, as whole plain pages that
/// end in their checks; `first` is the first piece's index in the blob.
fn seal_crc_pages(id: u64, first: u64, plain: &[u8], payload: usize) -> Vec<u8> {
    let pages = plain.len().div_ceil(payload.max(1));
    let mut out = Vec::with_capacity(pages.saturating_mul(payload.saturating_add(BLOB_CRC_LEN)));
    for (index, piece) in (first..).zip(plain.chunks(payload.max(1))) {
        out.extend_from_slice(piece);
        out.extend_from_slice(&page_crc(id, index, piece).to_le_bytes());
    }
    out
}

/// Checks whole plain pages and closes the gaps their checks leave, shrinking
/// `pages` to the bytes they hold.
fn open_crc_pages(id: u64, first: u64, pages: &mut Vec<u8>, page_size: usize) -> Result<()> {
    let payload = page_size.saturating_sub(BLOB_CRC_LEN);
    let (mut start, mut kept, mut index) = (0, 0, first);
    while start < pages.len() {
        let end = start.saturating_add(page_size);
        let page = pages
            .get(start..end)
            .ok_or(Error::Corruption("short blob page"))?;
        let (body, stored) = page.split_at(payload);
        if stored != page_crc(id, index, body).to_le_bytes() {
            return Err(Error::Corruption("blob page checksum mismatch"));
        }
        pages.copy_within(start..start.saturating_add(payload), kept);
        kept = kept.saturating_add(payload);
        start = end;
        index = index.saturating_add(1);
    }
    pages.truncate(kept);
    Ok(())
}

/// Reads and checks contiguous pages of a blob from its page `first`, at most
/// a batch, leaving what they hold in `out`.
pub(crate) fn load_pages(
    pager: &Pager,
    blob: &BlobRef,
    first: u64,
    out: &mut Vec<u8>,
) -> Result<()> {
    let mut skip = first;
    for e in &blob.extents {
        if skip >= e.pages {
            skip = skip.saturating_sub(e.pages);
            continue;
        }
        let run = e.pages.saturating_sub(skip).min(to_u64(BATCH_PAGES));
        out.resize(to_usize(mul(run, to_u64(pager.page_size()))?)?, 0);
        return pager.read_verified(add(e.start, skip)?, out, |pages| {
            match (blob.id, pager.crypt()) {
                (BlobId::Sealed(id), Some(crypt)) => {
                    crypto::open_blob_pages(&*crypt.blob_key(&id)?, first, pages, pager.page_size())
                }
                (BlobId::Plain(id), None) => open_crc_pages(id, first, pages, pager.page_size()),
                _ => Err(Error::Corruption("blob of the wrong kind")),
            }
        });
    }
    Err(Error::Corruption("blob longer than its extents"))
}

/// Hands every batch of a blob's bytes to `f`, in order.
pub(crate) fn for_each_batch(
    pager: &Pager,
    blob: &BlobRef,
    mut f: impl FnMut(&[u8]),
) -> Result<()> {
    let mut left = blob.len;
    let mut page = 0;
    let mut batch = Wiped::default();
    while left > 0 {
        load_pages(pager, blob, page, &mut batch)?;
        let bytes = to_u64(batch.len()).min(left);
        let held = batch.get(..to_usize(bytes)?).ok_or_else(overflow)?;
        f(held);
        left = left.saturating_sub(bytes);
        let run = batch.len().div_ceil(pager.blob_payload().max(1));
        page = add(page, to_u64(run))?;
    }
    Ok(())
}

pub(crate) fn read_all(pager: &Pager, blob: &BlobRef) -> Result<Wiped<u8>> {
    blob.check_len(pager)?;
    // Checked first, as a corrupt length must not reach the allocator.
    if blob.len > pager.io().size()? {
        return Err(Error::Corruption("blob longer than the file"));
    }
    // Exact, so filling it never leaves a copy behind in a smaller one.
    let mut out = Wiped(Vec::new());
    out.reserve_exact(to_usize(blob.len)?);
    for_each_batch(pager, blob, |bytes| out.extend_from_slice(bytes))?;
    Ok(out)
}
