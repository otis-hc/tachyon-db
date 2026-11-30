//! The file header (page 0) and the two alternating meta slots (pages 1, 2).

use super::NodePtr;
use crate::{
    Error, Protection, Result,
    bytes::{Put, Reader},
    checksum::CRC32C,
    crypto::{Crypt, META_OVERHEAD, Wiped},
    ecc::{self, CODEWORD, MESSAGE},
};

const MAGIC: [u8; 8] = *b"TACHYDB\0";
const META_MAGIC: [u8; 8] = *b"TACHMETA";
const FORMAT_VERSION: u32 = 8;
pub(crate) const HEADER_LEN: usize = 24;
/// Where page 0 holds the header, in the first 4 KiB, which every page size
/// has. A file is unusable without one, so one must survive. Each copy is an
/// RS codeword of its first [`MESSAGE`] bytes, in every mode: reading the header
/// is what tells a file's mode, so the code can't depend on it.
pub(crate) const HEADER_COPIES: [usize; 4] = [0, 1024, 2048, 3072];
/// Bytes at the start of a file that matter, whatever its page size.
pub(crate) const HEAD_BYTES: usize = 4096;
pub(crate) const FIRST_DATA_PAGE: u64 = 5;
pub(crate) const MIN_PAGE_SIZE: u32 = 4096;
const MAX_PAGE_SIZE: u32 = 65536;
/// Every page size a file can have.
pub(crate) const PAGE_SIZES: [u32; 5] = [MIN_PAGE_SIZE, 8192, 16384, 32768, MAX_PAGE_SIZE];

/// The two copies of a meta slot, written in one batch.
pub(crate) const fn meta_pages(slot: bool) -> [u64; 2] {
    if slot { [2, 4] } else { [1, 3] }
}

/// What the file header records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Header {
    pub(crate) page_size: u32,
    pub(crate) protection: Protection,
}

pub(crate) fn check_page_size(size: u32) -> Result<()> {
    if size.is_power_of_two() && (MIN_PAGE_SIZE..=MAX_PAGE_SIZE).contains(&size) {
        Ok(())
    } else {
        Err(Error::InvalidOptions(
            "page size must be a power of two from 4 KiB to 64 KiB",
        ))
    }
}

/// Writes the first copy in `head`, with its parity, over all four.
pub(crate) fn spread_header(head: &mut [u8]) {
    let mut word = [0; CODEWORD];
    for (w, &b) in word.iter_mut().zip(head.iter()) {
        *w = b;
    }
    let parity = ecc::encode(word.iter().copied().take(MESSAGE));
    for (w, p) in word.iter_mut().skip(MESSAGE).zip(parity) {
        *w = p;
    }
    for offset in HEADER_COPIES {
        if let Some(copy) = head.get_mut(offset..offset.saturating_add(CODEWORD)) {
            copy.copy_from_slice(&word);
        }
    }
}

pub(crate) fn is_plain_header(buf: &[u8]) -> bool {
    buf.starts_with(&MAGIC)
}

pub(crate) fn encode_header(header: Header) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN);
    out.extend_from_slice(&MAGIC);
    out.put_u32(FORMAT_VERSION);
    out.put_u32(header.page_size);
    out.put_u32(header.protection.id());
    out.put_u32(CRC32C.checksum(&out));
    out
}

pub(crate) fn decode_header(buf: &[u8]) -> Result<Header> {
    let mut r = Reader::new(buf);
    if r.take(MAGIC.len())? != MAGIC {
        return Err(Error::Corruption("not a tachyon-db file"));
    }
    let version = r.u32()?;
    let page_size = r.u32()?;
    let protection = r.u32()?;
    let body = buf.get(..HEADER_LEN.saturating_sub(4)).unwrap_or_default();
    if r.u32()? != CRC32C.checksum(body) {
        return Err(Error::Corruption("header checksum mismatch"));
    }
    if version != FORMAT_VERSION {
        return Err(Error::Corruption("unsupported format version"));
    }
    check_page_size(page_size).map_err(|_| Error::Corruption("bad page size in header"))?;
    let protection =
        Protection::from_id(protection).ok_or(Error::Corruption("unknown protection in header"))?;
    Ok(Header {
        page_size,
        protection,
    })
}

/// A committed state: the roots of everything live in the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Meta {
    pub(crate) txn: u64,
    /// Newest transaction known durable when this one committed; recovery
    /// verifies only pages written after it.
    pub(crate) durable_txn: u64,
    /// Pages in use, as a count from page 0.
    pub(crate) next_page: u64,
    pub(crate) catalog: Option<NodePtr>,
    pub(crate) freelist: Option<NodePtr>,
}

impl Meta {
    pub(crate) const fn empty() -> Self {
        Self {
            txn: 0,
            durable_txn: 0,
            next_page: FIRST_DATA_PAGE,
            catalog: None,
            freelist: None,
        }
    }

    pub(crate) fn encode(&self, page_size: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(page_size);
        out.extend_from_slice(&META_MAGIC);
        out.put_u64(self.txn);
        out.put_u64(self.durable_txn);
        out.put_u64(self.next_page);
        NodePtr::encode_opt(self.catalog, &mut out);
        NodePtr::encode_opt(self.freelist, &mut out);
        out.put_u32(CRC32C.checksum(&out));
        out.resize(page_size, 0);
        out
    }

    /// The whole of meta page `page`.
    pub(crate) fn to_page(
        self,
        crypt: Option<&Crypt>,
        page: u64,
        page_size: usize,
    ) -> Result<Vec<u8>> {
        crypt.map_or_else(
            || Ok(self.encode(page_size)),
            |crypt| {
                let plain = self.encode(page_size.saturating_sub(META_OVERHEAD));
                crypt.seal_meta(page, plain)
            },
        )
    }

    pub(crate) fn from_page(crypt: Option<&Crypt>, page: u64, bytes: Vec<u8>) -> Result<Self> {
        let mut bytes = Wiped(bytes);
        match crypt {
            None => Self::decode(&bytes),
            Some(crypt) => Self::decode(crypt.open_meta(page, &mut bytes)?),
        }
    }

    pub(crate) fn decode(buf: &[u8]) -> Result<Self> {
        let mut r = Reader::new(buf);
        if r.take(META_MAGIC.len())? != META_MAGIC {
            return Err(Error::Corruption("bad meta magic"));
        }
        let meta = Self {
            txn: r.u64()?,
            durable_txn: r.u64()?,
            next_page: r.u64()?,
            catalog: NodePtr::decode_opt(&mut r)?,
            freelist: NodePtr::decode_opt(&mut r)?,
        };
        let end = buf.len().saturating_sub(r.remaining());
        let body = buf.get(..end).unwrap_or_default();
        if r.u32()? != CRC32C.checksum(body) {
            return Err(Error::Corruption("meta checksum mismatch"));
        }
        if meta.next_page < FIRST_DATA_PAGE || meta.durable_txn > meta.txn {
            return Err(Error::Corruption("inconsistent meta"));
        }
        Ok(meta)
    }
}
