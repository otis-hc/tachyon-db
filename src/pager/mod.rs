//! Pages: how they're addressed, checksummed reads, the node cache, and the
//! file's fixed pages, which are the header and the two meta slots.

mod cache;
pub(crate) mod meta;
mod ptr;

use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
    sync::{Arc, Mutex},
};

pub(crate) use meta::Meta;
pub(crate) use ptr::{Check, NodePtr};

use crate::{
    Error, Protection, Result,
    btree::Node,
    checksum::CRC32C,
    crypto::{Crypt, PageKey, TAG_LEN, Wiped},
    io::{IoBackend, PageWrite, Protected},
    num::{add, lock, mul, overflow, to_u64, to_usize},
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
    /// The keys of commits read lately, by transaction: deriving one takes
    /// longer than opening a page.
    keys: [Mutex<Option<ReadKey>>; READ_KEYS],
}

const READ_KEYS: usize = 16;
/// Boxed within, as moving a key would leave a copy of it behind.
type ReadKey = (u64, Arc<Box<dyn PageKey>>);

/// Seals one transaction's pages, under a key derived once.
pub(crate) struct Sealer {
    pub(crate) txn: u64,
    key: Option<Box<dyn PageKey>>,
}

impl Sealer {
    /// Checksums or encrypts a page, in place, returning its pointer.
    pub(crate) fn seal(&self, page: u64, data: &mut [u8]) -> Result<NodePtr> {
        let check = match &self.key {
            None => Check::Crc(CRC32C.checksum(data)),
            Some(key) => Check::Tag(key.seal(page, data)?),
        };
        Ok(NodePtr {
            page,
            check,
            txn: self.txn,
        })
    }
}

impl Pager {
    pub(crate) fn new(io: Protected, cache_bytes: usize, crypt: Option<Crypt>) -> Self {
        let page_size = io.payload();
        Self {
            io,
            page_size,
            cache: cache::Cache::new(cache_bytes, page_size),
            crypt,
            keys: Default::default(),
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

    pub(crate) fn offset(&self, page: u64) -> Result<u64> {
        mul(page, to_u64(self.page_size))
    }

    pub(crate) fn read_into(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        Ok(self.io.read_at(offset, buf)?)
    }

    pub(crate) fn read_page(&self, page: u64) -> Result<Vec<u8>> {
        let mut buf = vec![0; self.page_size];
        self.read_into(self.offset(page)?, &mut buf)?;
        Ok(buf)
    }

    /// A mirror's second copy of `page`.
    pub(crate) fn read_second(&self, page: u64) -> Result<Vec<u8>> {
        let mut buf = vec![0; self.page_size];
        if !self.io.read_second(self.offset(page)?, &mut buf)? {
            return Err(Error::Corruption("no sound second copy"));
        }
        Ok(buf)
    }

    /// Fills `buf` with the pages from `page` and has `check` accept them, given
    /// how many of them it passed before. If it refuses, a mirror's other copy
    /// of each page gets its turn: a block can be sound and still not the one
    /// that was committed. A copy that can't be read isn't known to be lost,
    /// which could cost a commit, so then its error is what this returns.
    pub(crate) fn read_verified(
        &self,
        page: u64,
        buf: &mut Vec<u8>,
        mut check: impl FnMut(u64, &mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let len = buf.len();
        let unread = self.io.read(self.offset(page)?, buf)?;
        let checked = check(0, buf);
        // An unread first copy is replaced below, alone: the second copies of
        // the pages beside it may be stale.
        if checked.is_ok() && unread.is_none() || self.io.header().protection != Protection::Mirror
        {
            return checked;
        }
        let mut accepted = Wiped(Vec::with_capacity(len));
        for index in 0..to_u64(len.div_ceil(self.page_size)) {
            let page = add(page, index)?;
            let offset = self.offset(page)?;
            let mut one = Wiped(vec![0; self.page_size]);
            let unread = self.io.read(offset, &mut one)?;
            let second_is_right = match (check(index, &mut one), unread) {
                (Ok(()), unread) => unread.is_some(),
                (Err(_), Some(e)) => return Err(e.into()),
                (Err(refused), None) => {
                    *one = match self.read_second(page) {
                        Ok(second) => second,
                        Err(e) if !e.is_torn() => return Err(e),
                        Err(_) => return Err(refused),
                    };
                    check(index, &mut one)?;
                    true
                }
            };
            if second_is_right {
                self.io.promote_second(offset, self.page_size)?;
            }
            accepted.extend_from_slice(&one);
        }
        std::mem::swap(buf, &mut accepted);
        Ok(())
    }

    pub(crate) fn read_checked(&self, ptr: &NodePtr) -> Result<Wiped<u8>> {
        let mut buf = Wiped(vec![0; self.page_size]);
        self.read_verified(ptr.page, &mut buf, |_, page| self.check(ptr, page))?;
        Ok(buf)
    }

    fn check(&self, ptr: &NodePtr, buf: &mut [u8]) -> Result<()> {
        match (&self.crypt, ptr.check) {
            (None, Check::Crc(crc)) if CRC32C.checksum(buf) == crc => {}
            (None, Check::Crc(_)) => return Err(Error::Corruption("page checksum mismatch")),
            (Some(crypt), Check::Tag(tag)) => {
                self.read_key(crypt, ptr.txn)?.open(ptr.page, &tag, buf)?;
            }
            _ => return Err(Error::Corruption("pointer of the wrong kind")),
        }
        Ok(())
    }

    fn read_key(&self, crypt: &Crypt, txn: u64) -> Result<Arc<Box<dyn PageKey>>> {
        let slot = to_usize(txn.checked_rem(to_u64(READ_KEYS)).unwrap_or(0))?;
        let mut held = lock(self.keys.get(slot).ok_or_else(overflow)?);
        if let Some((_, key)) = held.as_ref().filter(|(of, _)| *of == txn) {
            return Ok(Arc::clone(key));
        }
        let key = Arc::new(crypt.commit_key(txn)?);
        *held = Some((txn, Arc::clone(&key)));
        drop(held);
        Ok(key)
    }

    /// What seals the pages `txn` writes.
    pub(crate) fn sealer(&self, txn: u64) -> Result<Sealer> {
        let key = self
            .crypt
            .as_ref()
            .map(|crypt| crypt.commit_key(txn))
            .transpose()?;
        Ok(Sealer { txn, key })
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
        if let Some(node) = self.cache.get(ptr) {
            return Ok(node);
        }
        let node = Arc::new(Node::decode(self.read_checked(ptr)?)?);
        self.cache.insert(ptr, Arc::clone(&node));
        Ok(node)
    }

    /// Caches a node this process just wrote.
    pub(crate) fn cache(&self, ptr: &NodePtr, node: Arc<Node>) {
        self.cache.insert(ptr, node);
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

    /// The writes that put `meta` in `slot`.
    pub(crate) fn meta_writes(&self, meta: Meta, slot: bool) -> Result<Vec<PageWrite>> {
        let pages = meta::meta_pages(slot).into_iter();
        pages.map(|page| self.meta_write(meta, page)).collect()
    }

    /// Best effort: a file that stays longer loses nothing. `keep` must cover
    /// `next_page` in both meta slots, or falling back on the older one finds
    /// its pages gone, and nothing above it may be needed by a reader, which
    /// holds as pages are reclaimed only once no reader can see them.
    pub(crate) fn trim(&self, keep: u64, slack: u64) {
        drop(self.io.trim(keep, slack));
    }
}
