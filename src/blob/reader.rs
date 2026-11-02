//! Streaming reads of stored values, with random access through [`Seek`].

use std::{
    fmt,
    io::{self, Read, Seek, SeekFrom},
};

use super::{BlobRef, Stored, decode, load_sealed};
use crate::{
    Result, checksum,
    crypto::{Tag, Wiped},
    num::{add, mul, to_u64, to_usize},
    pager::Check,
    txn::Snapshot,
};

/// Reads one value as a stream through [`Read`] and [`Seek`], using the same
/// memory however large it is. See [`Table::reader`](crate::Table::reader).
///
/// In a plain file, the checksum is only verified when the value is read
/// sequentially from its start to its end, and reads after a seek elsewhere
/// aren't verified at all. In an encrypted file, every read is authenticated.
///
/// The reader holds its transaction's snapshot, so it stays valid on its own,
/// and keeps that snapshot's pages from being reused for as long as it lives.
pub struct BlobReader {
    snapshot: Snapshot,
    data: Data,
    len: u64,
    pos: u64,
    /// Checksum so far while reads have been sequential from the start.
    running: Option<u32>,
}

enum Data {
    Inline(Vec<u8>),
    /// File offset and length of each extent's bytes, in blob order.
    Extents {
        segments: Vec<(u64, u64)>,
        crc: u32,
    },
    Sealed(Box<Sealed>),
}

/// An encrypted blob and the pages last opened.
struct Sealed {
    blob: BlobRef,
    id: Tag,
    plain: Wiped<u8>,
    /// Blob offset of `plain`'s first byte.
    start: u64,
}

impl BlobReader {
    pub(crate) fn new(snapshot: Snapshot, stored: &[u8]) -> Result<Self> {
        let (data, len) = match decode(stored)? {
            Stored::Inline(value) => (Data::Inline(value.to_vec()), to_u64(value.len())),
            Stored::Blob(blob) => {
                let segments = blob.segments(&snapshot.db.pager)?;
                let len = blob.len;
                match blob.check {
                    Check::Crc(crc) => (Data::Extents { segments, crc }, len),
                    Check::Tag(id) => (
                        Data::Sealed(Box::new(Sealed {
                            blob,
                            id,
                            plain: Wiped::default(),
                            start: 0,
                        })),
                        len,
                    ),
                }
            }
        };
        Ok(Self {
            snapshot,
            data,
            len,
            pos: 0,
            running: Some(0),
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

    fn read_extents(
        snapshot: &Snapshot,
        pos: u64,
        segments: &[(u64, u64)],
        buf: &mut [u8],
    ) -> Result<usize> {
        let mut base = 0;
        for &(offset, bytes) in segments {
            let end = add(base, bytes)?;
            if pos < end {
                let within = pos.saturating_sub(base);
                let n = to_usize(bytes.saturating_sub(within))?.min(buf.len());
                let buf = buf.get_mut(..n).unwrap_or_default();
                snapshot.db.pager.io().read_at(add(offset, within)?, buf)?;
                return Ok(n);
            }
            base = end;
        }
        Ok(0)
    }
}

fn read_sealed(
    snapshot: &Snapshot,
    sealed: &mut Sealed,
    pos: u64,
    len: u64,
    buf: &mut [u8],
) -> Result<usize> {
    if pos >= len {
        return Ok(0);
    }
    let pager = &snapshot.db.pager;
    let held = pos
        .checked_sub(sealed.start)
        .filter(|&within| within < to_u64(sealed.plain.len()));
    let within = if let Some(within) = held {
        within
    } else {
        let payload = to_u64(pager.blob_payload());
        let page = pos.checked_div(payload).unwrap_or(0);
        load_sealed(pager, &sealed.blob, &sealed.id, page, &mut sealed.plain)?;
        sealed.start = mul(page, payload)?;
        pos.saturating_sub(sealed.start)
    };
    let rest = sealed.plain.get(to_usize(within)?..).unwrap_or_default();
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
            Data::Sealed(sealed) => read_sealed(&self.snapshot, sealed, self.pos, self.len, buf)?,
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
            Data::Extents { segments, .. } => {
                Self::read_extents(&self.snapshot, self.pos, segments, buf)?
            }
        };
        self.pos = self.pos.saturating_add(to_u64(n));
        if let (Some(crc), Data::Extents { crc: expected, .. }) = (&mut self.running, &self.data) {
            *crc = checksum::update(*crc, buf.get(..n).unwrap_or_default());
            if self.pos == self.len && *crc != *expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "blob checksum mismatch",
                ));
            }
        }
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
        if pos != self.pos {
            self.running = (pos == 0).then_some(0);
        }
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
