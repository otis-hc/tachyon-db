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
    alloc::Allocator,
    btree::spend,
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
#[cfg(feature = "cluster")]
pub(crate) fn extents(stored: &[u8]) -> Result<Vec<Extent>> {
    Ok(match decode(stored)? {
        Stored::Inline(_) => Vec::new(),
        Stored::Blob(blob) => blob.extents,
    })
}

/// Frees the pages of a value that transaction `txn` replaced or deleted, once
/// no reader needs them. None ever saw a value `txn` itself wrote.
pub(crate) fn release(alloc: &mut Allocator, txn: u64, stored: &[u8]) -> Result<()> {
    let Stored::Blob(blob) = decode(stored)? else {
        return Ok(());
    };
    blob.extents.iter().try_for_each(|e| {
        if blob.txn == txn {
            alloc.free_now(e.start, e.pages)
        } else {
            alloc.free_later(txn, e.start, e.pages)
        }
    })
}

/// Decodes a value, letting byte and string types take the blob buffer.
#[inline]
pub(crate) fn owned<V: crate::Value + ?Sized>(pager: &Pager, stored: &[u8]) -> Result<V::Owned> {
    match decode(stored)? {
        Stored::Inline(value) => V::decode(value),
        Stored::Blob(blob) => V::decode_buffer(&mut read_all(pager, &blob)?.0),
    }
}

/// Checks a blob, reading it through a fixed-size buffer and taking its pages
/// from `budget` (see [`spend`]).
pub(crate) fn verify(pager: &Pager, blob: &BlobRef, budget: &mut u64) -> Result<()> {
    spend(budget, blob.extents.iter().map(|e| e.pages).sum())?;
    let mut batches = Batches::new(pager, blob)?;
    while batches.next()?.is_some() {}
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
        if count == 0 || r.remaining() != usize::from(count).saturating_mul(EXTENT_LEN) {
            return Err(Error::Corruption("bad blob extent count"));
        }
        let extents = (0..count)
            .map(|_| {
                Ok(Extent {
                    start: r.u64()?,
                    pages: u64::from(r.u32()?),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if len == 0
            || extents.iter().any(|e| {
                e.pages == 0 || e.start < FIRST_DATA_PAGE || e.start.checked_add(e.pages).is_none()
            })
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

    /// Only the final page may have padding.
    pub(crate) fn check_len(&self, pager: &Pager) -> Result<()> {
        let payload = to_u64(pager.blob_payload());
        let total = self
            .extents
            .iter()
            .try_fold(0, |sum, e| add(sum, e.pages))?;
        if total != self.len.div_ceil(payload) {
            return Err(Error::Corruption("blob length disagrees with its extents"));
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

/// One verified batch and its location in the extent list.
struct Pages {
    check: Check,
    bytes: Wiped<u8>,
    extent: usize,
    first: u64,
}

enum Check {
    Plain(u64),
    Sealed(Box<dyn crypto::PageKey>),
}

impl Pages {
    fn new(pager: &Pager, blob: &BlobRef) -> Result<Self> {
        blob.check_len(pager)?;
        let check = match (blob.id, pager.crypt()) {
            (BlobId::Sealed(id), Some(crypt)) => Check::Sealed(crypt.blob_key(&id)?),
            (BlobId::Plain(id), None) => Check::Plain(id),
            _ => return Err(Error::Corruption("blob of the wrong kind")),
        };
        Ok(Self {
            check,
            bytes: Wiped::default(),
            extent: 0,
            first: 0,
        })
    }

    /// Reads up to `limit` pages starting at blob page `page`.
    fn load(&mut self, pager: &Pager, extents: &[Extent], page: u64, limit: u64) -> Result<()> {
        if page < self.first {
            self.extent = 0;
            self.first = 0;
        }
        let (start, run) = loop {
            let e = extents
                .get(self.extent)
                .ok_or(Error::Corruption("blob longer than its extents"))?;
            let skip = page.saturating_sub(self.first);
            if skip < e.pages {
                break (
                    add(e.start, skip)?,
                    e.pages
                        .saturating_sub(skip)
                        .min(to_u64(BATCH_PAGES))
                        .min(limit),
                );
            }
            self.first = add(self.first, e.pages)?;
            self.extent = self.extent.saturating_add(1);
        };
        let size = to_usize(mul(run, to_u64(pager.page_size()))?)?;
        if size > self.bytes.capacity() {
            crypto::wipe_plaintext(&mut self.bytes);
        }
        self.bytes.resize(size, 0);
        pager.read_verified(start, &mut self.bytes, |skip, pages| {
            let (first, size) = (add(page, skip)?, pager.page_size());
            match &self.check {
                Check::Plain(id) => open_crc_pages(*id, first, pages, size),
                Check::Sealed(key) => crypto::open_blob_pages(&**key, first, pages, size),
            }
        })
    }
}

/// Sequential batches borrow one reusable buffer.
pub(crate) struct Batches<'a> {
    pager: &'a Pager,
    blob: &'a BlobRef,
    pages: Pages,
    pos: u64,
}

impl<'a> Batches<'a> {
    pub(crate) fn new(pager: &'a Pager, blob: &'a BlobRef) -> Result<Self> {
        Ok(Self {
            pager,
            blob,
            pages: Pages::new(pager, blob)?,
            pos: 0,
        })
    }

    pub(crate) fn next(&mut self) -> Result<Option<&[u8]>> {
        let left = self.blob.len.saturating_sub(self.pos);
        if left == 0 {
            return Ok(None);
        }
        let page = self
            .pos
            .checked_div(to_u64(self.pager.blob_payload()))
            .ok_or_else(overflow)?;
        self.pages
            .load(self.pager, &self.blob.extents, page, to_u64(BATCH_PAGES))?;
        let bytes = to_u64(self.pages.bytes.len()).min(left);
        self.pos = add(self.pos, bytes)?;
        Ok(Some(
            self.pages
                .bytes
                .get(..to_usize(bytes)?)
                .ok_or_else(overflow)?,
        ))
    }
}

pub(crate) fn read_all(pager: &Pager, blob: &BlobRef) -> Result<Wiped<u8>> {
    let mut batches = Batches::new(pager, blob)?;
    // Checked first, as a corrupt length must not reach the allocator.
    if blob.len > pager.io().size()? {
        return Err(Error::Corruption("blob longer than the file"));
    }
    // Exact, so filling it never leaves a copy behind in a smaller one.
    let mut out = Wiped(Vec::new());
    out.try_reserve_exact(to_usize(blob.len)?)
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::OutOfMemory))?;
    while let Some(bytes) = batches.next()? {
        out.extend_from_slice(bytes);
    }
    Ok(out)
}
