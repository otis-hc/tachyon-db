//! The write-ahead log: records framed as `len u32 | check | body`, at byte
//! offsets (LSNs) of one stream over `wal.<n>` segments.
//!
//! The check is a CRC32C over the generation, LSN, length and body, or the
//! body is sealed under the generation's key with the LSN as nonce. Every
//! open starts a new generation, so a stale record left past the end of the
//! log never passes as a new one. The first record failing its check ends
//! the log.

use std::{
    mem,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use super::seg::SegIo;
use crate::{
    Error, Result,
    bytes::{Put, Reader},
    checksum::CRC32C,
    crypto::{PageKey, TAG_LEN, Wiped},
    io::{IoBackend, PageWrite},
    num::{add, lock, to_u64, to_usize},
};

const CHECK_LEN: usize = TAG_LEN;
const FRAME: usize = 4 + CHECK_LEN;

/// Buffered bytes past which an appender writes them out, durable or not.
const SPILL: usize = 1 << 20;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Record {
    /// Whole pages, as a page's first change after a checkpoint and every
    /// structural change log them, at once; `fresh` were free before.
    Image {
        fresh: Vec<u64>,
        pages: Vec<(u64, Vec<u8>)>,
    },
    /// Puts `value` under `key` in a leaf.
    Set {
        xid: u64,
        page: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Commit {
        xid: u64,
    },
    Abort {
        xid: u64,
    },
    /// Pages taken by `xid`, or for good with `xid` 0.
    Alloc {
        xid: u64,
        start: u64,
        pages: u64,
    },
    Free {
        start: u64,
        pages: u64,
    },
    /// A tree created by `xid` at `root`.
    Tree {
        xid: u64,
        root: u64,
    },
    /// A tree whose pages were freed.
    Untree {
        root: u64,
    },
}

const IMAGE: u8 = 1;
const SET: u8 = 2;
const COMMIT: u8 = 3;
const ABORT: u8 = 4;
const ALLOC: u8 = 5;
const FREE: u8 = 6;
const TREE: u8 = 7;
const UNTREE: u8 = 8;

const fn corrupt() -> Error {
    Error::Corruption("malformed log record")
}

impl Record {
    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Image { fresh, pages } => {
                out.put_u8(IMAGE);
                out.put_u32(u32::try_from(fresh.len()).map_err(|_| corrupt())?);
                for page in fresh {
                    out.put_u64(*page);
                }
                out.put_u32(u32::try_from(pages.len()).map_err(|_| corrupt())?);
                for (page, node) in pages {
                    out.put_u64(*page);
                    out.put_u32(u32::try_from(node.len()).map_err(|_| corrupt())?);
                    out.extend_from_slice(node);
                }
            }
            Self::Set {
                xid,
                page,
                key,
                value,
            } => {
                out.put_u8(SET);
                out.put_u64(*xid);
                out.put_u64(*page);
                out.put_short_bytes(key)?;
                out.extend_from_slice(value);
            }
            Self::Commit { xid } => {
                out.put_u8(COMMIT);
                out.put_u64(*xid);
            }
            Self::Abort { xid } => {
                out.put_u8(ABORT);
                out.put_u64(*xid);
            }
            Self::Alloc { xid, start, pages } => {
                out.put_u8(ALLOC);
                out.put_u64(*xid);
                out.put_u64(*start);
                out.put_u64(*pages);
            }
            Self::Free { start, pages } => {
                out.put_u8(FREE);
                out.put_u64(*start);
                out.put_u64(*pages);
            }
            Self::Tree { xid, root } => {
                out.put_u8(TREE);
                out.put_u64(*xid);
                out.put_u64(*root);
            }
            Self::Untree { root } => {
                out.put_u8(UNTREE);
                out.put_u64(*root);
            }
        }
        Ok(())
    }

    fn decode(body: &[u8]) -> Result<Self> {
        let mut r = Reader::new(body);
        let record = match r.u8()? {
            IMAGE => Self::Image {
                fresh: (0..r.u32()?).map(|_| r.u64()).collect::<Result<_>>()?,
                pages: (0..r.u32()?)
                    .map(|_| {
                        let page = r.u64()?;
                        let len = to_usize(u64::from(r.u32()?))?;
                        Ok((page, r.take(len)?.to_vec()))
                    })
                    .collect::<Result<_>>()?,
            },
            SET => Self::Set {
                xid: r.u64()?,
                page: r.u64()?,
                key: r.short_bytes()?.to_vec(),
                value: r.take(r.remaining())?.to_vec(),
            },
            COMMIT => Self::Commit { xid: r.u64()? },
            ABORT => Self::Abort { xid: r.u64()? },
            ALLOC => Self::Alloc {
                xid: r.u64()?,
                start: r.u64()?,
                pages: r.u64()?,
            },
            FREE => Self::Free {
                start: r.u64()?,
                pages: r.u64()?,
            },
            TREE => Self::Tree {
                xid: r.u64()?,
                root: r.u64()?,
            },
            UNTREE => Self::Untree { root: r.u64()? },
            _ => return Err(corrupt()),
        };
        if !r.is_empty() {
            return Err(corrupt());
        }
        Ok(record)
    }
}

/// How records are checked: by CRC, or sealed under a key.
pub(crate) struct Seal {
    generation: u64,
    key: Option<Box<dyn PageKey>>,
}

impl Seal {
    pub(crate) fn new(generation: u64, key: Option<Box<dyn PageKey>>) -> Self {
        Self { generation, key }
    }

    fn crc(&self, lsn: u64, len: u32, body: &[u8]) -> u32 {
        let mut crc = CRC32C.digest();
        crc.update(&self.generation.to_le_bytes());
        crc.update(&lsn.to_le_bytes());
        crc.update(&len.to_le_bytes());
        crc.update(body);
        crc.finalize()
    }

    fn frame(&self, lsn: u64, record: &Record, out: &mut Vec<u8>) -> Result<()> {
        let mut body = Wiped(Vec::new());
        record.encode(&mut body.0)?;
        let len = u32::try_from(body.0.len()).map_err(|_| corrupt())?;
        let check = if let Some(key) = &self.key {
            key.seal(lsn, &mut body.0)?
        } else {
            let mut check = [0; CHECK_LEN];
            let crc = self.crc(lsn, len, &body.0).to_le_bytes();
            check
                .get_mut(..4)
                .ok_or_else(corrupt)?
                .copy_from_slice(&crc);
            check
        };
        out.put_u32(len);
        out.extend_from_slice(&check);
        out.extend_from_slice(&body.0);
        Ok(())
    }

    /// The record at the start of `bytes` and its framed length, if it's
    /// whole and passes its check.
    fn unframe(&self, lsn: u64, bytes: &[u8]) -> Option<(Record, usize)> {
        let mut r = Reader::new(bytes);
        let len = r.u32().ok()?;
        let check: [u8; CHECK_LEN] = r.take(CHECK_LEN).ok()?.try_into().ok()?;
        let mut body = Wiped(r.take(usize::try_from(len).ok()?).ok()?.to_vec());
        if let Some(key) = &self.key {
            key.open(lsn, &check, &mut body.0).ok()?;
        } else {
            let crc = self.crc(lsn, len, &body.0).to_le_bytes();
            (check.get(..4)? == crc.as_slice()).then_some(())?;
        }
        let record = Record::decode(&body.0).ok()?;
        Some((record, FRAME.checked_add(body.0.len())?))
    }
}

struct Tail {
    /// Appended and not yet written, from `start`.
    buf: Vec<u8>,
    start: u64,
    epoch: u64,
}

pub(crate) struct Wal {
    io: SegIo,
    seal: Seal,
    tail: Mutex<Tail>,
    written: AtomicU64,
    synced: AtomicU64,
    /// Held by whoever writes the tail out; the rest wait on it.
    writing: Mutex<()>,
    failed: AtomicBool,
}

impl Wal {
    /// Appends after `end`, the end of the log as [`scan`] found it.
    pub(crate) const fn new(io: SegIo, seal: Seal, end: u64, epoch: u64) -> Self {
        Self {
            io,
            seal,
            tail: Mutex::new(Tail {
                buf: Vec::new(),
                start: end,
                epoch,
            }),
            written: AtomicU64::new(end),
            synced: AtomicU64::new(end),
            writing: Mutex::new(()),
            failed: AtomicBool::new(false),
        }
    }

    /// Appends the records `f` returns, given the current epoch, as one
    /// atomic step against [`begin_checkpoint`](Self::begin_checkpoint).
    /// Returns the end of the log after them.
    pub(crate) fn append<T>(
        &self,
        f: impl FnOnce(u64) -> Result<(Vec<Record>, T)>,
    ) -> Result<(u64, T)> {
        if self.failed.load(Ordering::Acquire) {
            return Err(failed());
        }
        let (end, out, spill) = {
            let mut tail = lock(&self.tail);
            let (records, out) = f(tail.epoch)?;
            for record in &records {
                let lsn = add(tail.start, to_u64(tail.buf.len()))?;
                self.seal.frame(lsn, record, &mut tail.buf)?;
            }
            let end = add(tail.start, to_u64(tail.buf.len()))?;
            (end, out, tail.buf.len() >= SPILL)
        };
        if spill {
            self.write_out(end, false)?;
        }
        Ok((end, out))
    }

    /// Starts a new epoch, running `f` in the same step, and returns it with
    /// the LSN recovery will start from.
    pub(crate) fn begin_checkpoint<T>(&self, f: impl FnOnce() -> T) -> (u64, u64, T) {
        let mut tail = lock(&self.tail);
        tail.epoch = tail.epoch.wrapping_add(1);
        let redo = tail.start.saturating_add(to_u64(tail.buf.len()));
        (tail.epoch, redo, f())
    }

    pub(crate) fn end(&self) -> u64 {
        let tail = lock(&self.tail);
        tail.start.saturating_add(to_u64(tail.buf.len()))
    }

    /// Makes the log durable up to `lsn`. Concurrent callers share one sync.
    pub(crate) fn sync(&self, lsn: u64) -> Result<()> {
        self.write_out(lsn, true)
    }

    fn write_out(&self, lsn: u64, sync: bool) -> Result<()> {
        let done = |wal: &Self| {
            let reached = if sync { &wal.synced } else { &wal.written };
            reached.load(Ordering::Acquire) >= lsn
        };
        if done(self) {
            return Ok(());
        }
        let _writing = lock(&self.writing);
        if done(self) {
            return Ok(());
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(failed());
        }
        let (start, buf) = {
            let mut tail = lock(&self.tail);
            let buf = mem::take(&mut tail.buf);
            let start = tail.start;
            tail.start = start.saturating_add(to_u64(buf.len()));
            drop(tail);
            (start, buf)
        };
        let end = start.saturating_add(to_u64(buf.len()));
        let result = (|| {
            if !buf.is_empty() {
                self.io.write_batch(vec![PageWrite {
                    offset: start,
                    data: buf,
                }])?;
            }
            self.written.store(end, Ordering::Release);
            if sync {
                self.io.sync()?;
                self.synced.store(end, Ordering::Release);
            }
            Ok(())
        })();
        if result.is_err() {
            // The tail is gone from memory; nothing after it can be logged.
            self.failed.store(true, Ordering::Release);
        }
        result
    }

    /// Removes the segments recovery no longer needs.
    pub(crate) fn truncate_below(&self, redo: u64) -> Result<()> {
        Ok(self.io.drop_below(redo)?)
    }
}

fn failed() -> Error {
    Error::Io(std::io::Error::other(
        "a write of the log failed; reopen the database",
    ))
}

/// The records from `from` to the end of the log, with their LSNs, and where
/// the log ends.
pub(crate) fn scan(io: &SegIo, seal: &Seal, from: u64) -> Result<(Vec<(u64, Record)>, u64)> {
    let bytes = Wiped(io.read_from(from)?);
    let (mut records, mut at) = (Vec::new(), 0_usize);
    while let Some((record, len)) = bytes.0.get(at..).and_then(|rest| {
        let lsn = from.checked_add(to_u64(at))?;
        seal.unframe(lsn, rest)
    }) {
        records.push((add(from, to_u64(at))?, record));
        at = at.saturating_add(len);
    }
    Ok((records, add(from, to_u64(at))?))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::io::MemoryDir;

    fn bytes(n: usize) -> Vec<u8> {
        (0..n).map(|_| rand::random()).collect()
    }

    fn random_record() -> Record {
        match rand::random_range(0..3) {
            0 => Record::Image {
                fresh: vec![rand::random()],
                pages: vec![(rand::random(), bytes(300)), (rand::random(), bytes(9))],
            },
            1 => Record::Set {
                xid: rand::random(),
                page: rand::random(),
                key: bytes(20),
                value: bytes(50),
            },
            _ => Record::Commit {
                xid: rand::random(),
            },
        }
    }

    /// Records survive a crash up to the last sync, and those after it come
    /// back as a prefix, never past a torn one.
    #[test]
    fn recovers_a_prefix_through_the_last_sync() {
        let dir = MemoryDir::with_crash_simulation();
        let io = || SegIo::new(Arc::new(dir.clone()), "wal", 512);
        let wal = Wal::new(io(), Seal::new(7, None), 0, 1);
        let records: Vec<Record> = (0..40).map(|_| random_record()).collect();
        let (synced, unsynced) = records.split_at(20);
        let (lsn, ()) = wal.append(|_| Ok((synced.to_vec(), ()))).unwrap();
        wal.sync(lsn).unwrap();
        let (end, ()) = wal.append(|_| Ok((unsynced.to_vec(), ()))).unwrap();
        wal.write_out(end, false).unwrap();

        let crashed = dir.crash(|_, _| rand::random_bool(0.5));
        let io = SegIo::new(Arc::new(crashed), "wal", 512);
        let (found, _) = scan(&io, &Seal::new(7, None), 0).unwrap();
        let found: Vec<Record> = found.into_iter().map(|(_, r)| r).collect();
        assert!(found.len() >= synced.len());
        assert_eq!(found, records[..found.len()]);
        assert_eq!(scan(&io, &Seal::new(8, None), 0).unwrap().0, []);
    }
}
