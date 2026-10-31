//! Pages: addressing, checksummed reads, the node cache, and the file's
//! fixed pages (header and meta slots).

mod cache;
pub(crate) mod meta;
mod ptr;

use std::sync::Arc;

pub(crate) use meta::Meta;
pub(crate) use ptr::NodePtr;

use crate::{
    Error, Result,
    btree::Node,
    checksum::crc32c,
    io::{IoBackend, PageWrite},
    num::{mul, to_u64},
};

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
            cache: cache::Cache::new(cache_bytes),
        }
    }

    pub(crate) const fn page_size(&self) -> usize {
        self.page_size
    }

    pub(crate) fn io(&self) -> &dyn IoBackend {
        &*self.io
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
