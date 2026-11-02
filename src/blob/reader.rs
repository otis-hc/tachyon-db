//! Streaming reads of stored values, with random access through [`Seek`].

use std::{
    fmt,
    io::{self, Read, Seek, SeekFrom},
};

use super::{BlobRef, Stored, decode, load_pages};
use crate::{
    Result,
    crypto::Wiped,
    num::{mul, to_u64, to_usize},
    txn::Snapshot,
};

/// Reads one value as a stream through [`Read`] and [`Seek`], using the same
/// memory however large it is. See [`Table::reader`](crate::Table::reader).
///
/// Every page is checked as it's read, wherever the read starts, so no damaged
/// byte is returned.
///
/// The reader holds its transaction's snapshot, so it stays valid on its own,
/// and keeps that snapshot's pages from being reused for as long as it lives.
pub struct BlobReader {
    snapshot: Snapshot,
    data: Data,
    len: u64,
    pos: u64,
}

enum Data {
    Inline(Vec<u8>),
    Paged(Box<Paged>),
}

/// A blob and the pages last read.
struct Paged {
    blob: BlobRef,
    held: Wiped<u8>,
    /// Blob offset of `held`'s first byte.
    start: u64,
}

impl BlobReader {
    pub(crate) fn new(snapshot: Snapshot, stored: &[u8]) -> Result<Self> {
        let (data, len) = match decode(stored)? {
            Stored::Inline(value) => (Data::Inline(value.to_vec()), to_u64(value.len())),
            Stored::Blob(blob) => {
                blob.check_len(&snapshot.db.pager)?;
                let len = blob.len;
                let paged = Paged {
                    blob,
                    held: Wiped::default(),
                    start: 0,
                };
                (Data::Paged(Box::new(paged)), len)
            }
        };
        Ok(Self {
            snapshot,
            data,
            len,
            pos: 0,
        })
    }

    /// The value's total length in bytes.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.len
    }

    /// Returns whether the value is empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

fn read_paged(
    snapshot: &Snapshot,
    paged: &mut Paged,
    pos: u64,
    len: u64,
    buf: &mut [u8],
) -> Result<usize> {
    if pos >= len {
        return Ok(0);
    }
    let db_pager = &snapshot.db.pager;
    let held = pos
        .checked_sub(paged.start)
        .filter(|&within| within < to_u64(paged.held.len()));
    let within = if let Some(within) = held {
        within
    } else {
        let payload = to_u64(db_pager.blob_payload());
        let page = pos.checked_div(payload).unwrap_or(0);
        if let Err(e) = load_pages(db_pager, &paged.blob, page, &mut paged.held, &mut 0) {
            // What's there failed its check, and a retry must not be served it.
            paged.held.clear();
            return Err(e);
        }
        paged.start = mul(page, payload)?;
        pos.saturating_sub(paged.start)
    };
    let rest = paged.held.get(to_usize(within)?..).unwrap_or_default();
    let n = rest
        .len()
        .min(buf.len())
        .min(to_usize(len.saturating_sub(pos))?);
    buf.get_mut(..n)
        .unwrap_or_default()
        .copy_from_slice(rest.get(..n).unwrap_or_default());
    Ok(n)
}

impl Read for BlobReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = match &mut self.data {
            Data::Paged(paged) => read_paged(&self.snapshot, paged, self.pos, self.len, buf)?,
            Data::Inline(value) => {
                let rest = usize::try_from(self.pos)
                    .ok()
                    .and_then(|pos| value.get(pos..))
                    .unwrap_or_default();
                let n = rest.len().min(buf.len());
                buf.get_mut(..n)
                    .unwrap_or_default()
                    .copy_from_slice(rest.get(..n).unwrap_or_default());
                n
            }
        };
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
