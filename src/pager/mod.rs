//! Pages: how they're addressed, checksummed reads, the node cache, and the
//! file's fixed pages, which are the header and the two meta slots.

mod cache;
pub(crate) mod meta;
mod ptr;

use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
    sync::Arc,
};

pub(crate) use meta::Meta;
pub(crate) use ptr::{Check, NodePtr};

use crate::{
    Error, Result,
    btree::Node,
    checksum::crc32c,
    crypto::{Crypt, TAG_LEN, Wiped},
    io::{IoBackend, PageWrite, Protected, read_retrying},
    num::{mul, to_u64},
};

/// A map keyed by page id.
pub(crate) type PageMap<V> = HashMap<u64, V, BuildHasherDefault<PageHasher>>;

/// One multiply instead of `SipHash`: page ids come from the engine or a
/// checksummed file, never from callers, and are spread by allocation.
#[derive(Default)]
pub(crate) struct PageHasher(u64);

impl Hasher for PageHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.write_u64(self.0.rotate_left(8) ^ u64::from(b));
        }
    }

    fn write_u64(&mut self, v: u64) {
        // Fibonacci hashing; the fold brings the mixed high bits down to
        // the low bits that pick a bucket.
        let h = v.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        self.0 = h ^ h.rotate_left(32);
    }
}

/// What ends each page of a plain blob, as a tag ends those of an encrypted one.
pub(crate) const BLOB_CRC_LEN: usize = 4;

pub(crate) struct Pager {
    io: Protected,
    page_size: usize,
    cache: cache::Cache,
    crypt: Option<Crypt>,
}

impl Pager {
    pub(crate) fn new(io: Protected, cache_bytes: usize, crypt: Option<Crypt>) -> Self {
        let page_size = io.payload();
        Self {
            io,
            page_size,
            cache: cache::Cache::new(cache_bytes, page_size),
            crypt,
        }
    }

    pub(crate) const fn page_size(&self) -> usize {
        self.page_size
    }

    pub(crate) fn io(&self) -> &dyn IoBackend {
        &self.io
    }

    pub(crate) const fn protected(&self) -> &Protected {
        &self.io
    }

    /// Whole pages in the file.
    pub(crate) fn file_pages(&self) -> Result<u64> {
        Ok(self
            .io
            .size()?
            .checked_div(to_u64(self.page_size))
            .unwrap_or(0))
    }

    pub(crate) fn offset(&self, page: u64) -> Result<u64> {
        mul(page, to_u64(self.page_size))
    }

    pub(crate) fn read_into(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        Ok(read_retrying(&self.io, offset, buf)?)
    }

    pub(crate) fn read_page(&self, page: u64) -> Result<Vec<u8>> {
        let mut buf = vec![0; self.page_size];
        self.read_into(self.offset(page)?, &mut buf)?;
        Ok(buf)
    }

    /// Fills `buf` with the pages from `page` and has `check` accept them. If
    /// it refuses, a mirror's other copies get their turn: a block can be
    /// sound and still not the one that was committed.
    pub(crate) fn read_verified(
        &self,
        page: u64,
        buf: &mut Vec<u8>,
        mut check: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let (offset, len) = (self.offset(page)?, buf.len());
        self.read_into(offset, buf)?;
        let Err(refused) = check(buf) else {
            return Ok(());
        };
        buf.resize(len, 0);
        if !matches!(self.io.read_second(offset, buf), Ok(true)) {
            return Err(refused);
        }
        check(buf).map_err(|_| refused)?;
        Ok(self.io.promote_second(offset, len)?)
    }

    pub(crate) fn read_checked(&self, ptr: &NodePtr) -> Result<Wiped<u8>> {
        let mut buf = Wiped(vec![0; self.page_size]);
        self.read_verified(ptr.page, &mut buf, |page| self.check(ptr, page))?;
        Ok(buf)
    }

    fn check(&self, ptr: &NodePtr, buf: &mut [u8]) -> Result<()> {
        match (&self.crypt, ptr.check) {
            (None, Check::Crc(crc)) if crc32c(buf) == crc => {}
            (None, Check::Crc(_)) => return Err(Error::Corruption("page checksum mismatch")),
            (Some(crypt), Check::Tag(tag)) => {
                crypt.commit_key(ptr.txn)?.open(ptr.page, &tag, buf)?;
            }
            _ => return Err(Error::Corruption("pointer of the wrong kind")),
        }
        Ok(())
    }

    /// Checksums or encrypts a page, in place, returning its pointer.
    pub(crate) fn seal(&self, page: u64, txn: u64, data: &mut [u8]) -> Result<NodePtr> {
        let check = match &self.crypt {
            None => Check::Crc(crc32c(data)),
            Some(crypt) => Check::Tag(crypt.commit_key(txn)?.seal(page, data)?),
        };
        Ok(NodePtr { page, check, txn })
    }

    pub(crate) const fn crypt(&self) -> Option<&Crypt> {
        self.crypt.as_ref()
    }

    /// The pointer to a node not written yet, of the size it will have.
    pub(crate) const fn pending_check(&self) -> Check {
        if self.crypt.is_some() {
            Check::Tag([0; TAG_LEN])
        } else {
            Check::Crc(0)
        }
    }

    /// Bytes of a blob each of its pages holds.
    pub(crate) const fn blob_payload(&self) -> usize {
        let trailer = if self.crypt.is_some() {
            TAG_LEN
        } else {
            BLOB_CRC_LEN
        };
        self.page_size.saturating_sub(trailer)
    }

    pub(crate) fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        if let Some(node) = self.cache.get(ptr.page, ptr.check) {
            return Ok(node);
        }
        let node = Arc::new(Node::decode(self.read_checked(ptr)?)?);
        self.cache.insert(ptr.page, ptr.check, Arc::clone(&node));
        Ok(node)
    }

    /// Caches a node this process just wrote.
    pub(crate) fn cache(&self, ptr: &NodePtr, node: Arc<Node>) {
        self.cache.insert(ptr.page, ptr.check, node);
    }

    pub(crate) fn write(&self, writes: Vec<PageWrite>) -> Result<()> {
        Ok(self.io.write_batch(writes)?)
    }

    pub(crate) fn sync(&self) -> Result<()> {
        Ok(self.io.sync()?)
    }

    /// The write that puts `meta` on meta page `page`.
    pub(crate) fn meta_write(&self, meta: Meta, page: u64) -> Result<PageWrite> {
        Ok(PageWrite {
            offset: self.offset(page)?,
            data: meta.to_page(self.crypt(), page, self.page_size)?,
        })
    }

    /// Best effort: a file that stays longer loses nothing. `keep` must cover
    /// `next_page` in both meta slots, or falling back on the older one finds
    /// its pages gone, and nothing above it may be needed by a reader, which
    /// holds as pages are reclaimed only once no reader can see them.
    pub(crate) fn trim(&self, keep: u64, slack: u64) {
        drop(self.io.trim(keep, slack));
    }
}
