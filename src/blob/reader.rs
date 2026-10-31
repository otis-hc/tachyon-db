//! Streaming reads of stored values, with random access.

use std::{
    fmt,
    io::{self, Read, Seek, SeekFrom},
    sync::Arc,
};

use super::{Stored, decode};
use crate::{
    Result, checksum,
    num::{add, to_u64, to_usize},
    txn::Snapshot,
};

/// Reads one value as a stream, in memory independent of its size.
///
/// The checksum is verified when the value is read sequentially from the
/// start to its end; after a seek elsewhere, reads are unverified.
///
/// Holds its read transaction's snapshot, so it stays valid on its own.
pub struct BlobReader {
    snapshot: Arc<Snapshot>,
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
}

impl BlobReader {
    pub(crate) fn new(snapshot: Arc<Snapshot>, stored: &[u8]) -> Result<Self> {
        let (data, len) = match decode(stored)? {
            Stored::Inline(value) => (Data::Inline(value.to_vec()), to_u64(value.len())),
            Stored::Blob(blob) => {
                let segments = blob.segments(&snapshot.db.pager)?;
                (
                    Data::Extents {
                        segments,
                        crc: blob.crc,
                    },
                    blob.len,
                )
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

    /// Total length in bytes.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.len
    }

    /// Whether the value is empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn read_extents(&self, segments: &[(u64, u64)], buf: &mut [u8]) -> Result<usize> {
        let mut base = 0;
        for &(offset, bytes) in segments {
            let end = add(base, bytes)?;
            if self.pos < end {
                let within = self.pos.saturating_sub(base);
                let n = to_usize(bytes.saturating_sub(within))?.min(buf.len());
                let buf = buf.get_mut(..n).unwrap_or_default();
                self.snapshot
                    .db
                    .pager
                    .io()
                    .read_at(add(offset, within)?, buf)?;
                return Ok(n);
            }
            base = end;
        }
        Ok(0)
    }
}

impl Read for BlobReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = match &self.data {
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
            Data::Extents { segments, .. } => self.read_extents(segments, buf)?,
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
