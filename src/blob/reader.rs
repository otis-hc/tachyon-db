//! Streaming reads of stored values, with random access through [`Seek`].

use std::{
    fmt,
    io::{self, Read, Seek, SeekFrom},
};

use super::{BlobRef, Pages, Stored, decode};
use crate::{
    Result,
    crypto::Wiped,
    num::{add, mul, to_u64, to_usize},
    txn::Pin,
};

/// Reads one value, or one record field, as a stream through [`Read`] and
/// [`Seek`], using the same memory however large it is. See
/// [`Table::reader`](crate::Table::reader) and
/// [`Table::field_reader`](crate::Table::field_reader).
///
/// Every page is checked as it's read, wherever the read starts, so no damaged
/// byte is returned.
///
/// The reader holds its transaction's snapshot, so it stays valid on its own,
/// and keeps that snapshot's pages from being reused for as long as it lives.
/// While one stays open, a writer replacing large values grows the file by each
/// of them. For long-lived streams such as video, open a short reader per range
/// request instead of keeping one per client: a seek costs next to nothing, so
/// this reads no slower, and later requests see the newest value.
///
/// ```
/// use std::io::{Read, Seek, SeekFrom};
/// use tachyon_db::{Db, Options, Result};
///
/// fn read_range(db: &Db, key: &str, start: u64, out: &mut [u8]) -> Result<()> {
///     let rx = db.begin_read();
///     if let Some(mut reader) = rx.table::<str, [u8]>("videos")?.reader(key)? {
///         reader.seek(SeekFrom::Start(start))?;
///         reader.read_exact(out)?;
///     }
///     Ok(())
/// }
///
/// # fn main() -> Result<()> {
/// let db = Db::in_memory(Options::default())?;
/// db.write(|tx| tx.table::<str, [u8]>("videos")?.insert("a.mkv", vec![7; 1 << 20]).map(drop))?;
/// let mut range = [0; 4096];
/// read_range(&db, "a.mkv", 65_536, &mut range)?;
/// assert_eq!(range, [7; 4096]);
/// # Ok(())
/// # }
/// ```
pub struct BlobReader {
    pin: Pin,
    data: Data,
    base: u64,
    len: u64,
    pos: u64,
}

enum Data {
    Inline(Wiped<u8>),
    Paged(Box<Paged>),
}

/// A blob and the pages last read.
struct Paged {
    blob: BlobRef,
    pages: Pages,
    /// Blob offset of the first buffered byte.
    start: Option<u64>,
}

impl BlobReader {
    pub(crate) fn new(pin: Pin, stored: &[u8]) -> Result<Self> {
        let (data, len) = match decode(stored)? {
            Stored::Inline(value) => (Data::Inline(Wiped(value.to_vec())), to_u64(value.len())),
            Stored::Blob(blob) => {
                let len = blob.len;
                let paged = Paged {
                    pages: Pages::new(pin.pager(), &blob)?,
                    blob,
                    start: None,
                };
                (Data::Paged(Box::new(paged)), len)
            }
        };
        Ok(Self {
            pin,
            data,
            base: 0,
            len,
            pos: 0,
        })
    }

    /// Narrows the stream to `range`, relative to its current start.
    pub(crate) fn restrict(mut self, range: std::ops::Range<u64>) -> Result<Self> {
        if !(range.start..=self.len).contains(&range.end) {
            return Err(crate::Error::Corruption("field outside record"));
        }
        self.base = add(self.base, range.start)?;
        self.len = range.end.saturating_sub(range.start);
        Ok(self)
    }

    /// Reads at `pos` without moving the cursor, stopping at `limit`.
    pub(crate) fn read_at(&mut self, pos: u64, limit: u64, buf: &mut [u8]) -> Result<usize> {
        let len = limit.min(self.len);
        if pos >= len || buf.is_empty() {
            return Ok(0);
        }
        let start = self.base.saturating_add(pos);
        let end = self.base.saturating_add(len);
        match &mut self.data {
            Data::Paged(paged) => read_paged(&self.pin, paged, start, end, buf),
            Data::Inline(value) => {
                let rest = value
                    .get(to_usize(start)?..to_usize(end)?)
                    .unwrap_or_default();
                let n = rest.len().min(buf.len());
                buf.get_mut(..n)
                    .unwrap_or_default()
                    .copy_from_slice(rest.get(..n).unwrap_or_default());
                Ok(n)
            }
        }
    }

    /// The stream's total length in bytes.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.len
    }

    /// Returns whether the stream is empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

fn read_paged(pin: &Pin, paged: &mut Paged, pos: u64, len: u64, buf: &mut [u8]) -> Result<usize> {
    let db_pager = pin.pager();
    let offset = paged.start.and_then(|start| pos.checked_sub(start));
    let buffered = to_u64(paged.pages.bytes.len());
    let within = if let Some(within) = offset.filter(|&n| n < buffered) {
        within
    } else {
        let payload = to_u64(db_pager.blob_payload());
        let page = pos.checked_div(payload).unwrap_or(0);
        let end = len.min(pos.saturating_add(to_u64(buf.len())));
        let requested = end.div_ceil(payload).saturating_sub(page);
        let sequential = offset == Some(buffered) || (pos == 0 && to_u64(buf.len()) >= payload);
        let limit = if sequential {
            len.div_ceil(payload).saturating_sub(page)
        } else {
            requested
        };
        // Invalidate before I/O, including when a custom backend unwinds.
        paged.start = None;
        let mut load = |count| paged.pages.load(db_pager, &paged.blob.extents, page, count);
        if let Err(e) = load(limit) {
            // Damage confined to read-ahead must not hide a good requested page.
            if requested >= limit.min(to_u64(super::BATCH_PAGES)) {
                return Err(e);
            }
            load(requested)?;
        }
        let start = mul(page, payload)?;
        paged.start = Some(start);
        pos.saturating_sub(start)
    };
    let rest = paged
        .pages
        .bytes
        .get(to_usize(within)?..)
        .unwrap_or_default();
    let n = rest
        .len()
        .min(buf.len())
        .min(usize::try_from(len.saturating_sub(pos)).unwrap_or(usize::MAX));
    buf.get_mut(..n)
        .unwrap_or_default()
        .copy_from_slice(rest.get(..n).unwrap_or_default());
    Ok(n)
}

impl Read for BlobReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.read_at(self.pos, self.len, buf)?;
        self.pos = self.pos.saturating_add(to_u64(n));
        Ok(n)
    }
}

impl Seek for BlobReader {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let pos = match to {
            SeekFrom::Start(n) => Some(n),
            SeekFrom::End(d) => self.len.checked_add_signed(d),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek out of range"))?;
        self.pos = pos;
        Ok(pos)
    }
}

impl fmt::Debug for BlobReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobReader")
            .field("len", &self.len)
            .field("pos", &self.pos)
            .finish_non_exhaustive()
    }
}
