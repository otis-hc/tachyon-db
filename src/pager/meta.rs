//! The file header (page 0) and the two alternating meta slots (pages 1, 2).

use super::NodePtr;
use crate::{
    Error, Result,
    bytes::{Put, Reader},
    checksum::crc32c,
};

const MAGIC: [u8; 8] = *b"TACHYDB\0";
const META_MAGIC: [u8; 8] = *b"TACHMETA";
const FORMAT_VERSION: u32 = 1;
pub(crate) const HEADER_LEN: usize = 20;
pub(crate) const FIRST_DATA_PAGE: u64 = 3;
pub(crate) const MIN_PAGE_SIZE: u32 = 4096;
pub(crate) const MAX_PAGE_SIZE: u32 = 65536;

pub(crate) const fn meta_page(slot: bool) -> u64 {
    if slot { 2 } else { 1 }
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

pub(crate) fn encode_header(page_size: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN);
    out.extend_from_slice(&MAGIC);
    out.put_u32(FORMAT_VERSION);
    out.put_u32(page_size);
    out.put_u32(crc32c(&out));
    out
}

/// Returns the page size.
pub(crate) fn decode_header(buf: &[u8]) -> Result<u32> {
    let mut r = Reader::new(buf);
    if r.take(MAGIC.len())? != MAGIC {
        return Err(Error::Corruption("not a tachyon-db file"));
    }
    let version = r.u32()?;
    let page_size = r.u32()?;
    let body = buf.get(..HEADER_LEN.saturating_sub(4)).unwrap_or_default();
    if r.u32()? != crc32c(body) {
        return Err(Error::Corruption("header checksum mismatch"));
    }
    if version != FORMAT_VERSION {
        return Err(Error::Corruption("unsupported format version"));
    }
    check_page_size(page_size).map_err(|_| Error::Corruption("bad page size in header"))?;
    Ok(page_size)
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
        out.put_u32(crc32c(&out));
        out.resize(page_size, 0);
        out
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
        let body_len = META_MAGIC
            .len()
            .saturating_add(24)
            .saturating_add(NodePtr::LEN.saturating_add(1).saturating_mul(2));
        let body = buf.get(..body_len).unwrap_or_default();
        if r.u32()? != crc32c(body) {
            return Err(Error::Corruption("meta checksum mismatch"));
        }
        if meta.next_page < FIRST_DATA_PAGE || meta.durable_txn > meta.txn {
            return Err(Error::Corruption("inconsistent meta"));
        }
        Ok(meta)
    }
}
