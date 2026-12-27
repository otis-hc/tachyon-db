//! Repairing what the storage damages, between the pager and the backend.
//!
//! Above this layer a page is just smaller. Below it, a page is
//! `payload | crc | padding | parity`, read as a matrix of `stripes` columns
//! and [`CODEWORD`] rows: each column is one Reed-Solomon codeword, so damage
//! that's contiguous on disk spreads over all of them.
//!
//! A read checks the CRC and touches the code only if that fails. The CRC then
//! checks the repair, since a page damaged past the code's limit can decode
//! into a wrong one. What can't be repaired is passed up as it is, for the
//! pager's checks to refuse. Damage the CRC doesn't cover, such as to parity,
//! waits for [`scrub`](Protected::scrub), which seals each page afresh.
//!
//! Repaired pages are rewritten where they are, which breaks no promise of
//! copy-on-write: the bytes are the ones committed, and a crash during the
//! rewrite leaves no more damage than was there.
//!
//! [`Protection::Mirror`] also keeps each page a group's distance away, so
//! that damage to a region of the disk doesn't take both copies. Page 0 is the
//! caller's, so its slot in the first group's copies holds a spare of the
//! first 4 KiB of the file instead.
//!
//! A block's CRC covers its page number too, so a block written to the wrong
//! place reads as damaged. A copy that is valid but stale can only be caught
//! by the pager's checks, which then ask for the other through
//! [`read_second`](Protected::read_second).

use std::{
    collections::BTreeSet,
    fmt, io,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use super::{IoBackend, PageWrite, read_retrying};
use crate::{
    Protection,
    checksum::ISO_HDLC,
    ecc::{self, CODEWORD, MESSAGE},
    num::{lock, to_u64, usize_from},
    pager::meta::{FIRST_DATA_PAGE, Header},
};

const CRC_LEN: usize = 4;
/// Pages in a mirror group, whose copies fill the next group's space.
const GROUP_PAGES: u64 = 256;
const GROUP_SHIFT: u32 = GROUP_PAGES.trailing_zeros();
const COPY_BIT: u64 = GROUP_PAGES;

/// Codeword columns in a page.
const fn stripes(page_size: usize) -> usize {
    match page_size.checked_div(CODEWORD) {
        Some(stripes) => stripes,
        None => 0,
    }
}

/// What a page of `header` holds above this layer.
fn payload(header: Header) -> usize {
    let page_size = usize_from(header.page_size);
    match header.protection {
        Protection::None => page_size,
        Protection::Ecc | Protection::Mirror => stripes(page_size)
            .saturating_mul(MESSAGE)
            .saturating_sub(CRC_LEN),
    }
}

/// Where the spare of the file's head is, in a mirrored file of `page_size`.
pub(crate) fn spare_offset(page_size: u32) -> u64 {
    COPY_BIT.saturating_mul(u64::from(page_size))
}

/// Which stored pages can hold anything once `pages` are written.
pub(crate) fn stored_pages(protection: Protection, pages: &[u64]) -> Vec<u64> {
    let mut stored = pages.to_vec();
    if protection == Protection::Mirror {
        stored.extend(pages.iter().map(|page| page | COPY_BIT));
    }
    stored
}

/// Under another polynomial than the pager's CRC32C over the same bytes, so
/// damage must defeat both.
fn block_crc(page: u64, payload: &[u8]) -> u32 {
    let mut crc = ISO_HDLC.digest();
    crc.update(payload);
    crc.update(&page.to_le_bytes());
    crc.finalize()
}

/// A backend, with [`Protection`] applied to everything but page 0, which the
/// caller writes in full through [`raw`](Self::raw).
pub(crate) struct Protected {
    backend: Box<dyn IoBackend>,
    header: Header,
    /// The file's first 4 KiB as they should be.
    head: Vec<u8>,
    page_size: usize,
    payload: usize,
    repaired: AtomicU64,
    /// Mirrored pages whose first copy a check refused for the second, and
    /// which no write has replaced since: both may look sound, and only the
    /// second is right.
    stale: Mutex<BTreeSet<u64>>,
}

impl fmt::Debug for Protected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Protected")
            .field("backend", &self.backend)
            .field("header", &self.header)
            .finish_non_exhaustive()
    }
}

fn misaligned() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "protected I/O must cover whole pages",
    )
}

impl Protected {
    pub(crate) fn new(backend: Box<dyn IoBackend>, header: Header, head: Vec<u8>) -> Self {
        Self {
            backend,
            header,
            head,
            page_size: usize_from(header.page_size),
            payload: payload(header),
            repaired: AtomicU64::new(0),
            stale: Mutex::default(),
        }
    }

    pub(crate) fn into_inner(self) -> Box<dyn IoBackend> {
        self.backend
    }

    pub(crate) fn raw(&self) -> &dyn IoBackend {
        &*self.backend
    }

    pub(crate) const fn header(&self) -> Header {
        self.header
    }

    pub(crate) const fn payload(&self) -> usize {
        self.payload
    }

    pub(crate) fn head(&self) -> &[u8] {
        &self.head
    }

    /// Writes the spare of a new file's head, if this mode keeps one.
    pub(crate) fn write_spare(&self) -> io::Result<()> {
        if self.header.protection != Protection::Mirror {
            return Ok(());
        }
        self.backend.write_batch(vec![PageWrite {
            offset: spare_offset(self.header.page_size),
            data: self.head.clone(),
        }])
    }

    /// Rewrites the head, and its spare, wherever they've drifted.
    pub(crate) fn heal_head(&self) -> io::Result<()> {
        let mut held = vec![0; self.head.len()];
        let mirrored = self.header.protection == Protection::Mirror;
        let spare = mirrored.then(|| spare_offset(self.header.page_size));
        for offset in std::iter::once(0).chain(spare) {
            if self.backend.read_at(offset, &mut held).is_err() || held != self.head {
                self.repaired.fetch_add(1, Ordering::Relaxed);
                self.backend.write_batch(vec![PageWrite {
                    offset,
                    data: self.head.clone(),
                }])?;
            }
        }
        Ok(())
    }

    /// Pages repaired since this handle was opened.
    pub(crate) fn repaired(&self) -> u64 {
        self.repaired.load(Ordering::Relaxed)
    }

    /// Bytes of the file that `pages` pages take up.
    pub(crate) fn stored_bytes(&self, pages: u64) -> u64 {
        let copies = if self.header.protection == Protection::Mirror {
            2
        } else {
            1
        };
        pages
            .saturating_mul(to_u64(self.page_size))
            .saturating_mul(copies)
    }

    /// Cuts the file down to the first `pages` pages if that gives back more
    /// than `slack` bytes.
    pub(crate) fn trim(&self, pages: u64, slack: u64) -> io::Result<()> {
        let last = pages.saturating_sub(1);
        let stored = match self.header.protection {
            Protection::None | Protection::Ecc => pages,
            // Copies come last, and this also keeps the spare of the head.
            Protection::Mirror => (self.place(last) | COPY_BIT).saturating_add(1),
        };
        let end = self.offset_of(stored)?;
        if self.backend.size()? > end.saturating_add(slack) {
            self.backend.truncate(end)?;
        }
        Ok(())
    }

    /// Where the first copy of `page` is, in pages.
    const fn place(&self, page: u64) -> u64 {
        match self.header.protection {
            Protection::None | Protection::Ecc => page,
            Protection::Mirror => {
                ((page >> GROUP_SHIFT) << (GROUP_SHIFT + 1)) | (page & (GROUP_PAGES - 1))
            }
        }
    }

    fn offset_of(&self, placed: u64) -> io::Result<u64> {
        placed
            .checked_mul(to_u64(self.page_size))
            .ok_or_else(misaligned)
    }

    /// The page at the start of `offset`, which must be on a page boundary.
    fn page_at(&self, offset: u64) -> io::Result<u64> {
        let payload = to_u64(self.payload);
        let page = offset.checked_div(payload).ok_or_else(misaligned)?;
        if page.checked_mul(payload) == Some(offset) {
            Ok(page)
        } else {
            Err(misaligned())
        }
    }

    /// Turns a payload into the page that holds it.
    fn seal(&self, page: u64, payload: &[u8], out: &mut Vec<u8>) {
        let start = out.len();
        out.extend_from_slice(payload);
        out.extend_from_slice(&block_crc(page, payload).to_le_bytes());
        out.resize(start.saturating_add(self.page_size), 0);
        let Some(block) = out.get_mut(start..) else {
            return;
        };
        ecc::encode_columns(block, stripes(self.page_size));
    }

    fn intact(&self, page: u64, block: &[u8]) -> bool {
        let (payload, rest) = block.split_at(self.payload.min(block.len()));
        rest.first_chunk() == Some(&block_crc(page, payload).to_le_bytes())
    }

    /// Repairs `block` in place if it's damaged, returning whether it holds
    /// the page now, and whether it had to be repaired.
    fn restore(&self, page: u64, block: &mut [u8]) -> (bool, bool) {
        if self.intact(page, block) {
            return (true, false);
        }
        let stripes = stripes(self.page_size);
        for stripe in 0..stripes {
            let mut word = [0; CODEWORD];
            let column = block.iter().skip(stripe).step_by(stripes);
            for (w, &b) in word.iter_mut().zip(column) {
                *w = b;
            }
            if ecc::decode(&mut word) {
                let column = block.iter_mut().skip(stripe).step_by(stripes);
                for (b, w) in column.zip(word) {
                    *b = w;
                }
            }
        }
        (self.intact(page, block), true)
    }

    /// Reads one copy, repairing it on the disk if needed. An error that passes
    /// must not have the other copy replace this one, which may be the only
    /// right one.
    fn read_copy(&self, page: u64, offset: u64, block: &mut [u8]) -> io::Result<bool> {
        read_retrying(&*self.backend, offset, block)?;
        let (good, changed) = self.restore(page, block);
        if good && changed {
            self.write_back(offset, block);
        }
        Ok(good)
    }

    /// Best effort: the page was read, so a failure here loses nothing yet.
    fn write_back(&self, offset: u64, block: &[u8]) {
        drop(self.repair(offset, block));
    }

    fn repair(&self, offset: u64, block: &[u8]) -> io::Result<()> {
        self.repaired.fetch_add(1, Ordering::Relaxed);
        self.backend.write_batch(vec![PageWrite {
            offset,
            data: block.to_vec(),
        }])
    }

    fn is_stale(&self, page: u64) -> bool {
        lock(&self.stale).contains(&page)
    }

    /// Returns why the first copy couldn't be read, if `block` holds a second
    /// one that may be stale: the caller checks it, and only then has
    /// [`promote_second`](Self::promote_second) replace the first.
    fn read_page(&self, page: u64, block: &mut [u8]) -> io::Result<Option<io::Error>> {
        let placed = self.place(page);
        let offset = self.offset_of(placed)?;
        if self.is_stale(page) {
            let copy = self.offset_of(placed | COPY_BIT)?;
            if matches!(self.read_copy(page, copy, block), Ok(true)) {
                return Ok(None);
            }
        }
        let first = self.read_copy(page, offset, block);
        if matches!(first, Ok(true)) || self.header.protection != Protection::Mirror {
            return first.map(|_| None);
        }
        let mut other = vec![0; self.page_size];
        let copy = self.offset_of(placed | COPY_BIT)?;
        if matches!(self.read_copy(page, copy, &mut other), Ok(true)) {
            block.copy_from_slice(&other);
            if first.is_ok() {
                self.write_back(offset, block);
            }
            return Ok(first.err());
        }
        first.map(|_| None)
    }

    /// Fills `buf` with the pages from `offset`. Returns why a first copy
    /// couldn't be read, if that left `buf` with a second one, which may be
    /// stale.
    pub(crate) fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<Option<io::Error>> {
        if self.header.protection == Protection::None {
            return read_retrying(&*self.backend, offset, buf).map(|()| None);
        }
        let first = self.page_at(offset)?;
        let mut block = vec![0; self.page_size];
        let mut unread = None;
        for (page, out) in (first..).zip(buf.chunks_mut(self.payload)) {
            unread = self.read_page(page, &mut block)?.or(unread);
            let held = block.get(..out.len()).ok_or_else(misaligned)?;
            out.copy_from_slice(held);
        }
        Ok(unread)
    }

    /// Fills `buf` with the second copies of the pages from `offset`, or
    /// returns `false` if there aren't any good ones to offer.
    pub(crate) fn read_second(&self, offset: u64, buf: &mut [u8]) -> io::Result<bool> {
        if self.header.protection != Protection::Mirror {
            return Ok(false);
        }
        let first = self.page_at(offset)?;
        let mut block = vec![0; self.page_size];
        for (page, out) in (first..).zip(buf.chunks_mut(self.payload)) {
            let copy = self.offset_of(self.place(page) | COPY_BIT)?;
            if !self.read_copy(page, copy, &mut block)? {
                return Ok(false);
            }
            out.copy_from_slice(block.get(..out.len()).ok_or_else(misaligned)?);
        }
        Ok(true)
    }

    /// Replaces first copies with the second ones, which the caller has
    /// found to be the right ones. A first copy that fails to be replaced is
    /// remembered as stale, so neither reads nor [`scrub`](Self::scrub) take
    /// it for the right one.
    pub(crate) fn promote_second(&self, offset: u64, len: usize) -> io::Result<()> {
        let first = self.page_at(offset)?;
        let (mut held, mut block) = (vec![0; self.page_size], vec![0; self.page_size]);
        for page in (first..).take(len.div_ceil(self.payload)) {
            let placed = self.place(page);
            let (at, copy) = (self.offset_of(placed)?, self.offset_of(placed | COPY_BIT)?);
            let good = self.read_copy(page, copy, &mut block)?;
            if !good {
                continue;
            }
            let first_held = self.backend.read_at(at, &mut held).is_ok();
            let promoted = first_held && held == block || self.repair(at, &block).is_ok();
            if promoted {
                lock(&self.stale).remove(&page);
            } else {
                lock(&self.stale).insert(page);
            }
        }
        Ok(())
    }

    /// Reads every copy of the `(start, pages)` runs and rewrites each that
    /// isn't as sealed. Damage past the CRC, such as to parity, is only found
    /// this way, as reads don't look at the code while the CRC passes.
    ///
    /// Under [`Protection::Mirror`] a good copy replaces a bad one. Data pages
    /// have just passed the pager's checks, which put the right copy first,
    /// so those win if both look good, unless that failed and left the first
    /// stale.
    pub(crate) fn scrub(&self, runs: &[(u64, u64)]) -> io::Result<()> {
        if self.header.protection == Protection::None {
            return Ok(());
        }
        let mirrored = self.header.protection == Protection::Mirror;
        let (mut first, mut second) = (vec![0; self.page_size], vec![0; self.page_size]);
        for &(start, pages) in runs {
            for page in (start..start.saturating_add(pages)).filter(|&page| page != 0) {
                let placed = self.place(page);
                let at = self.offset_of(placed)?;
                let first_good = matches!(self.read_copy(page, at, &mut first), Ok(true));
                let first_sealed = first_good.then(|| self.sealed(page, &first));
                if !mirrored {
                    if let Some(sealed) = first_sealed.filter(|sealed| *sealed != first) {
                        self.write_back(at, &sealed);
                    }
                    continue;
                }
                let copy = self.offset_of(placed | COPY_BIT)?;
                let second_good = matches!(self.read_copy(page, copy, &mut second), Ok(true));
                let second_sealed = second_good.then(|| self.sealed(page, &second));
                let stale = self.is_stale(page);
                let (want_first, want_second) = match (first_sealed, second_sealed) {
                    (Some(f), Some(s)) if page < FIRST_DATA_PAGE => (f, s),
                    (Some(_), Some(s)) if stale => (s.clone(), s),
                    (Some(_), None) if stale => continue,
                    (Some(f), _) => (f.clone(), f),
                    (None, Some(s)) => (s.clone(), s),
                    (None, None) => continue,
                };
                if want_first != first {
                    let repaired = self.repair(at, &want_first).is_ok();
                    if repaired && stale {
                        lock(&self.stale).remove(&page);
                    }
                }
                if want_second != second {
                    self.write_back(copy, &want_second);
                }
            }
        }
        Ok(())
    }

    /// The page holding the payload of `block`, sealed afresh.
    fn sealed(&self, page: u64, block: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.page_size);
        self.seal(
            page,
            block.get(..self.payload).unwrap_or_default(),
            &mut out,
        );
        out
    }

    /// Writes every copy of the `(start, pages)` runs back as it's stored, a
    /// copy that can't be read taking the other's bytes.
    ///
    /// After a failed sync, Linux keeps pages that never reached the disk in
    /// its cache, marked clean: they read back as written, and no later sync
    /// writes them. Writing them again is what makes the next sync cover them.
    pub(crate) fn rewrite(&self, runs: &[(u64, u64)]) -> io::Result<()> {
        for &(start, pages) in runs {
            for page in start..start.saturating_add(pages) {
                let placed = self.place(page);
                let mut copies = vec![self.offset_of(placed)?];
                if self.header.protection == Protection::Mirror {
                    copies.push(self.offset_of(placed | COPY_BIT)?);
                }
                let mut held = Vec::with_capacity(copies.len());
                let mut failure = None;
                for &offset in &copies {
                    let mut block = vec![0; self.page_size];
                    match read_retrying(&*self.backend, offset, &mut block) {
                        Ok(()) => held.push(Some(block)),
                        Err(e) => {
                            held.push(None);
                            failure = Some(e);
                        }
                    }
                }
                let readable = held.iter().flatten().next().cloned();
                let Some(readable) = readable else {
                    return Err(failure.unwrap_or_else(|| io::Error::other("no copy to rewrite")));
                };
                let writes = copies
                    .into_iter()
                    .zip(held)
                    .map(|(offset, block)| PageWrite {
                        offset,
                        data: block.unwrap_or_else(|| readable.clone()),
                    })
                    .collect();
                self.backend.write_batch(writes)?;
            }
        }
        Ok(())
    }
}

impl IoBackend for Protected {
    /// Pages this layer can address, as bytes above it.
    fn size(&self) -> io::Result<u64> {
        let size = self.backend.size()?;
        if self.header.protection == Protection::None {
            return Ok(size);
        }
        let mut pages = size.checked_div(to_u64(self.page_size)).unwrap_or(0);
        if self.header.protection == Protection::Mirror {
            let group = (pages >> (GROUP_SHIFT + 1)) << GROUP_SHIFT;
            let within = pages & (2 * GROUP_PAGES - 1);
            pages = group.saturating_add(within.min(GROUP_PAGES));
        }
        Ok(pages.saturating_mul(to_u64(self.payload)))
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.read(offset, buf).map(drop)
    }

    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        if self.header.protection == Protection::None {
            return self.backend.write_batch(writes);
        }
        let mut sealed = Vec::with_capacity(writes.len());
        let mut written = Vec::new();
        for write in writes {
            let first = self.page_at(write.offset)?;
            let count = write.data.len().div_ceil(self.payload);
            if count.checked_mul(self.payload) != Some(write.data.len()) {
                return Err(misaligned());
            }
            let mut data = Vec::with_capacity(count.saturating_mul(self.page_size));
            for (page, payload) in (first..).zip(write.data.chunks(self.payload)) {
                self.seal(page, payload, &mut data);
            }
            if self.header.protection == Protection::Mirror {
                written.push((first, to_u64(count)));
                for (page, block) in (first..).zip(data.chunks(self.page_size)) {
                    let placed = self.place(page);
                    for at in [placed, placed | COPY_BIT] {
                        sealed.push(PageWrite {
                            offset: self.offset_of(at)?,
                            data: block.to_vec(),
                        });
                    }
                }
            } else {
                sealed.push(PageWrite {
                    offset: self.offset_of(first)?,
                    data,
                });
            }
        }
        self.backend.write_batch(sealed)?;
        lock(&self.stale).retain(|page| {
            !written
                .iter()
                .any(|&(first, count)| (first..first.saturating_add(count)).contains(page))
        });
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        self.backend.sync()
    }

    fn name(&self) -> &'static str {
        self.backend.name()
    }
}

/// Bytes of a stream that fit in `size` whole payloads, for buffers.
pub(crate) fn whole_pages(size: usize, payload: usize) -> usize {
    size.checked_div(payload)
        .unwrap_or(0)
        .saturating_mul(payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{io::Memory, pager::meta::Header};

    fn protected(protection: Protection) -> (Memory, Protected) {
        let memory = Memory::new();
        let header = Header {
            page_size: 4096,
            protection,
        };
        let io = Protected::new(Box::new(memory.clone()), header, Vec::new());
        (memory, io)
    }

    fn write_random(io: &Protected) -> Vec<u8> {
        let mut data = vec![0; io.payload()];
        rand::fill(&mut data[..]);
        let write = PageWrite {
            offset: to_u64(io.payload()),
            data: data.clone(),
        };
        io.write_batch(vec![write]).unwrap();
        data
    }

    fn read(io: &Protected) -> Vec<u8> {
        let mut out = vec![0; io.payload()];
        io.read_at(to_u64(io.payload()), &mut out).unwrap();
        out
    }

    fn damage(memory: &Memory, offset: usize, bytes: &[u8]) {
        memory
            .write_batch(vec![PageWrite {
                offset: to_u64(offset),
                data: bytes.to_vec(),
            }])
            .unwrap();
    }

    /// Up to the code's limit in every column, anywhere in the page, or a
    /// burst, and the repair reaches the disk. Damage to parity alone only a
    /// scrub finds.
    #[test]
    fn repairs_flips_and_bursts_and_heals_the_disk() {
        let (memory, io) = protected(Protection::Ecc);
        let data = write_random(&io);
        let healthy = memory.to_bytes();
        let columns = stripes(4096);
        for column in 0..columns {
            let rows = rand::seq::index::sample(&mut rand::rng(), CODEWORD, 16);
            for row in rows {
                let at = 4096 + row * columns + column;
                damage(
                    &memory,
                    at,
                    &[memory.to_bytes()[at] ^ (1 << rand::random_range(0..8))],
                );
            }
        }
        assert_eq!(read(&io), data);
        assert_eq!(io.repaired(), 1);
        assert_eq!(memory.to_bytes(), healthy);

        let mut burst = [0; 240];
        rand::fill(&mut burst[..]);
        // Starting in the payload: damage to parity alone passes the CRC, so
        // nothing reads it until the payload is damaged too.
        damage(&memory, 4096 + rand::random_range(0..io.payload()), &burst);
        assert_eq!(read(&io), data);
        assert_eq!(memory.to_bytes(), healthy);

        let past_crc = io.payload() + CRC_LEN;
        damage(
            &memory,
            4096 + rand::random_range(past_crc..=4096 - burst.len()),
            &burst,
        );
        assert_eq!(read(&io), data);
        assert_ne!(memory.to_bytes(), healthy);
        io.scrub(&[(1, 1)]).unwrap();
        assert_eq!(memory.to_bytes(), healthy);
    }

    /// Beyond repair it hands back something the pager's check refuses, and
    /// never a page that passes for intact.
    #[test]
    fn a_ruined_page_is_passed_up_unrepaired() {
        let (memory, io) = protected(Protection::Ecc);
        let data = write_random(&io);
        let mut ruin = [0; 2048];
        rand::fill(&mut ruin[..]);
        damage(&memory, 4096, &ruin);
        assert_ne!(read(&io), data);
        assert_eq!(io.repaired(), 0);
    }

    #[test]
    fn a_mirror_replaces_a_ruined_page() {
        let (memory, io) = protected(Protection::Mirror);
        let data = write_random(&io);
        let mut ruin = [0; 4096];
        rand::fill(&mut ruin[..]);
        damage(&memory, 4096, &ruin);
        assert_eq!(read(&io), data);
        assert_eq!(io.repaired(), 1);
        assert_eq!(
            memory.to_bytes()[4096..8192],
            memory.to_bytes()[257 * 4096..258 * 4096]
        );
    }

    /// Another page's sound block reads as damage, which pages with no
    /// pointer to check them, such as metas, have no other way of noticing.
    #[test]
    fn a_block_from_another_page_is_not_taken_for_its_own() {
        let (memory, io) = protected(Protection::Mirror);
        let data = write_random(&io);
        let image = memory.to_bytes();
        io.write_batch(vec![PageWrite {
            offset: 2 * to_u64(io.payload()),
            data: data.clone(),
        }])
        .unwrap();
        let block = memory.to_bytes()[2 * 4096..3 * 4096].to_vec();
        damage(&memory, 4096, &block);
        assert_ne!(block, image[4096..2 * 4096]);
        assert_eq!(read(&io), data);
        assert_eq!(io.repaired(), 1);
    }

    /// [`Memory`] whose writes fail while `failing`.
    #[derive(Clone, Debug, Default)]
    struct Unwritable {
        memory: Memory,
        failing: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl IoBackend for Unwritable {
        fn size(&self) -> io::Result<u64> {
            self.memory.size()
        }

        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
            self.memory.read_at(offset, buf)
        }

        fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
            if self.failing.load(Ordering::Relaxed) {
                return Err(io::ErrorKind::StorageFull.into());
            }
            self.memory.write_batch(writes)
        }

        fn sync(&self) -> io::Result<()> {
            Ok(())
        }

        fn name(&self) -> &'static str {
            "unwritable"
        }
    }

    /// Both copies sound, the first a generation behind: once the pager has
    /// taken the second, a promotion that fails must not let reads or a
    /// scrub take the first for the right one.
    #[test]
    fn a_failed_promotion_never_lets_the_stale_copy_win() {
        let disk = Unwritable::default();
        let header = Header {
            page_size: 4096,
            protection: Protection::Mirror,
        };
        let io = Protected::new(Box::new(disk.clone()), header, Vec::new());
        let page = FIRST_DATA_PAGE;
        let at = page * to_u64(io.payload());
        let block = |copy: u64| {
            let offset = io.offset_of(io.place(page) | copy).unwrap();
            usize::try_from(offset).unwrap()..usize::try_from(offset).unwrap() + 4096
        };
        let write = || {
            let mut data = vec![0; io.payload()];
            rand::fill(&mut data[..]);
            let write = PageWrite {
                offset: at,
                data: data.clone(),
            };
            io.write_batch(vec![write]).unwrap();
            data
        };
        let read = || {
            let mut out = vec![0; io.payload()];
            io.read_at(at, &mut out).unwrap();
            out
        };
        let old = write();
        let stale = disk.memory.to_bytes()[block(0)].to_vec();
        let new = write();
        damage(&disk.memory, block(0).start, &stale);
        assert_eq!(read(), old);
        let mut second = vec![0; io.payload()];
        assert!(io.read_second(at, &mut second).unwrap());
        assert_eq!(second, new);

        disk.failing.store(true, Ordering::Relaxed);
        io.promote_second(at, io.payload()).unwrap();
        disk.failing.store(false, Ordering::Relaxed);
        assert_eq!(read(), new);
        io.scrub(&[(page, 1)]).unwrap();
        let image = disk.memory.to_bytes();
        assert_eq!(image[block(0)], image[block(COPY_BIT)]);
        assert_eq!(read(), new);
    }

    #[test]
    fn places_copies_apart_without_overlap() {
        let (_, io) = protected(Protection::Mirror);
        let mut seen = BTreeSet::new();
        for page in 0..4 * GROUP_PAGES {
            assert!(seen.insert(io.place(page)));
            assert!(seen.insert(io.place(page) | COPY_BIT));
        }
    }

    #[test]
    fn none_adds_nothing() {
        let (memory, io) = protected(Protection::None);
        let data = write_random(&io);
        assert_eq!(io.payload(), 4096);
        assert_eq!(memory.size().unwrap(), 8192);
        assert_eq!(memory.to_bytes()[4096..], data);
    }
}
