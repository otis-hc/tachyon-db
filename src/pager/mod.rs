//! Pages: addressing, checksummed reads, the node cache, and the file's
//! fixed pages (header and meta slots).

mod cache;
pub(crate) mod meta;
mod ptr;

use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
    sync::Arc,
};

pub(crate) use meta::Meta;
pub(crate) use ptr::NodePtr;

use crate::{
    Error, Result,
    btree::Node,
    checksum::crc32c,
    io::{IoBackend, PageWrite},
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

pub(crate) struct Pager {
    io: Box<dyn IoBackend>,
    page_size: usize,
    cache: cache::Cache,
}

impl Pager {
    pub(crate) fn new(io: Box<dyn IoBackend>, page_size: usize, cache_bytes: usize) -> Self {
        Self {
            io,
            page_size,
            cache: cache::Cache::new(cache_bytes, page_size),
        }
    }

    pub(crate) const fn page_size(&self) -> usize {
        self.page_size
    }

    pub(crate) fn io(&self) -> &dyn IoBackend {
        &*self.io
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

    pub(crate) fn read_page(&self, page: u64) -> Result<Vec<u8>> {
        let mut buf = vec![0; self.page_size];
        self.io.read_at(self.offset(page)?, &mut buf)?;
        Ok(buf)
    }

    pub(crate) fn read_checked(&self, ptr: &NodePtr) -> Result<Vec<u8>> {
        let buf = self.read_page(ptr.page)?;
        if crc32c(&buf) != ptr.crc {
            return Err(Error::Corruption("page checksum mismatch"));
        }
        Ok(buf)
    }

    pub(crate) fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        if let Some(node) = self.cache.get(ptr.page, ptr.crc) {
            return Ok(node);
        }
        let node = Arc::new(Node::decode(self.read_checked(ptr)?)?);
        self.cache.insert(ptr.page, ptr.crc, Arc::clone(&node));
        Ok(node)
    }

    /// Caches a node this process just wrote.
    pub(crate) fn cache(&self, ptr: &NodePtr, node: Arc<Node>) {
        self.cache.insert(ptr.page, ptr.crc, node);
    }

    pub(crate) fn write(&self, writes: Vec<PageWrite>) -> Result<()> {
        Ok(self.io.write_batch(writes)?)
    }

    pub(crate) fn sync(&self) -> Result<()> {
        Ok(self.io.sync()?)
    }
}
