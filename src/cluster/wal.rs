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
    crypto::{PageKey, TAG_LEN, Wiped, wipe},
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
    /// structural change log them, at once; `fresh` were free before. `xid`
    /// is the transaction whose change they carry, or 0 for none.
    Image {
        xid: u64,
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
    /// The log was durable up to `upto` when this was appended.
    Synced {
        upto: u64,
    },
}

/// An image without its `xid`, as 0.3.0 logged it.
const IMAGE_V0: u8 = 1;
const SET: u8 = 2;
const COMMIT: u8 = 3;
const ABORT: u8 = 4;
const ALLOC: u8 = 5;
const FREE: u8 = 6;
const TREE: u8 = 7;
const UNTREE: u8 = 8;
const SYNCED: u8 = 9;
const IMAGE: u8 = 10;

const fn corrupt() -> Error {
    Error::Corruption("malformed log record")
}

impl Record {
    /// Bytes [`encode`](Self::encode) appends.
    fn encoded_len(&self) -> usize {
        match self {
            Self::Image { fresh, pages, .. } => pages.iter().fold(
                17_usize.saturating_add(fresh.len().saturating_mul(8)),
                |sum, (_, node)| sum.saturating_add(12).saturating_add(node.len()),
            ),
            Self::Set { key, value, .. } => 19_usize
                .saturating_add(key.len())
                .saturating_add(value.len()),
            Self::Commit { .. }
            | Self::Abort { .. }
            | Self::Untree { .. }
            | Self::Synced { .. } => 9,
            Self::Free { .. } | Self::Tree { .. } => 17,
            Self::Alloc { .. } => 25,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Image { xid, fresh, pages } => {
                out.put_u8(IMAGE);
                out.put_u64(*xid);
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
            Self::Synced { upto } => {
                out.put_u8(SYNCED);
                out.put_u64(*upto);
            }
        }
        Ok(())
    }

    fn decode(body: &[u8]) -> Result<Self> {
        let mut r = Reader::new(body);
        let tag = r.u8()?;
        let record = match tag {
            IMAGE | IMAGE_V0 => Self::Image {
                xid: if tag == IMAGE { r.u64()? } else { 0 },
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
            SYNCED => Self::Synced { upto: r.u64()? },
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

    /// Appends `record` framed. The body is encoded in place, into room
    /// reserved for it, so no reallocation leaves plaintext behind; on an
    /// error `out` may hold part of it, which the caller cuts and wipes.
    fn frame(&self, lsn: u64, record: &Record, out: &mut Vec<u8>) -> Result<()> {
        let start = out.len();
        out.reserve(FRAME.saturating_add(record.encoded_len()));
        out.resize(start.saturating_add(FRAME), 0);
        record.encode(out)?;
        debug_assert_eq!(
            out.len().saturating_sub(start),
            FRAME.saturating_add(record.encoded_len())
        );
        let (head, body) = out
            .get_mut(start..)
            .ok_or_else(corrupt)?
            .split_at_mut(FRAME);
        let len = u32::try_from(body.len()).map_err(|_| corrupt())?;
        let check = if let Some(key) = &self.key {
            key.seal(lsn, body)?
        } else {
            let mut check = [0; CHECK_LEN];
            let crc = self.crc(lsn, len, body).to_le_bytes();
            check
                .get_mut(..4)
                .ok_or_else(corrupt)?
                .copy_from_slice(&crc);
            check
        };
        let (len_out, check_out) = head.split_at_mut(4);
        len_out.copy_from_slice(&len.to_le_bytes());
        check_out.copy_from_slice(&check);
        Ok(())
    }

    /// The body of the record at the start of `bytes`, if it's whole and
    /// passes its check. A sealed one is opened in place.
    fn unframe<'a>(&self, lsn: u64, bytes: &'a mut [u8]) -> Option<&'a [u8]> {
        let (head, rest) = bytes.split_at_mut_checked(FRAME)?;
        let (len, check) = head.split_at(4);
        let len = u32::from_le_bytes(len.try_into().ok()?);
        let check: [u8; CHECK_LEN] = check.try_into().ok()?;
        let body = rest.get_mut(..usize::try_from(len).ok()?)?;
        if let Some(key) = &self.key {
            key.open(lsn, &check, body).ok()?;
        } else {
            let crc = self.crc(lsn, len, body).to_le_bytes();
            (check.get(..4)? == crc.as_slice()).then_some(())?;
        }
        Some(body)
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
        let mut tail = lock(&self.tail);
        self.check()?;
        let mark = tail.buf.len();
        let append = || -> Result<_> {
            let (records, out) = f(tail.epoch)?;
            for record in &records {
                let lsn = add(tail.start, to_u64(tail.buf.len()))?;
                self.seal.frame(lsn, record, &mut tail.buf)?;
            }
            let end = add(tail.start, to_u64(tail.buf.len()))?;
            Ok((end, out, tail.buf.len() >= SPILL))
        };
        let (end, out, spill) = append().inspect_err(|_| {
            // Even building the records can leave memory ahead of the log.
            self.failed.store(true, Ordering::Release);
            wipe(tail.buf.get_mut(mark..).unwrap_or_default());
            tail.buf.truncate(mark);
        })?;
        drop(tail);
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

    /// Where the log is known durable up to.
    pub(crate) fn synced(&self) -> u64 {
        self.synced.load(Ordering::Acquire)
    }

    /// Where the log is written out up to, durable or not.
    pub(crate) fn written(&self) -> u64 {
        self.written.load(Ordering::Acquire)
    }

    /// Fails if memory may hold changes the log doesn't, as after a panic in
    /// an append or in the backend.
    pub(crate) fn check(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire)
            || self.tail.is_poisoned()
            || self.writing.is_poisoned()
        {
            return Err(failed());
        }
        Ok(())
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
            return self.check();
        }
        let _writing = lock(&self.writing);
        if done(self) {
            return self.check();
        }
        let (start, buf) = {
            let mut tail = lock(&self.tail);
            self.check()?;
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

    /// Makes sure a segment holds the log from `redo` on, even if it's empty,
    /// so that a missing one means a lost log.
    pub(crate) fn start_at(&self, redo: u64) -> Result<()> {
        Ok(self.io.reach(redo)?)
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

/// Hands `apply` the records from `from` to the end of the log, and returns
/// where that is.
///
/// The log ends at the first record that fails its check, which a crash
/// leaves where the log wasn't durable. Records past it saying the log was
/// durable beyond it make it damage instead, which fails the scan.
pub(crate) fn scan(
    io: &SegIo,
    seal: &Seal,
    from: u64,
    apply: &mut dyn FnMut(Record) -> Result<()>,
) -> Result<u64> {
    if io.lost_at(from)? {
        return Err(Error::Corruption(
            "the log is missing where recovery starts",
        ));
    }
    let end = read_frames(io, seal, from, apply)?;
    // Only found if the bad record's length survived.
    if let Some(len) = framed_len(&io.read_from(end, FRAME)?) {
        let mut durable = false;
        read_frames(io, seal, add(end, to_u64(len))?, &mut |record| {
            durable |= matches!(record, Record::Synced { upto } if upto > end);
            Ok(())
        })?;
        if durable {
            return Err(Error::Corruption("the log is damaged where it was durable"));
        }
    }
    Ok(end)
}

/// Makes the log from `from` to `end` durable as it reads now, before
/// recovery builds on it. It's written again first: what a crashed process
/// wrote reads back from the kernel's cache even if it never reached the
/// disk, and after a sync that failed it's marked clean, so a sync alone
/// wouldn't write it.
pub(crate) fn settle(io: &SegIo, from: u64, end: u64) -> Result<()> {
    if from == end {
        return Ok(());
    }
    let mut at = from;
    while at < end {
        let left = to_usize(end.saturating_sub(at))?;
        let data = io.read_from(at, left.min(io.window()))?;
        if data.is_empty() {
            return Err(Error::Corruption("the log shrank while it was read"));
        }
        let offset = at;
        at = add(at, to_u64(data.len()))?;
        io.write_batch(vec![PageWrite { offset, data }])?;
    }
    Ok(io.sync()?)
}

/// The length of the record that starts `bytes`, as its frame has it.
fn framed_len(bytes: &[u8]) -> Option<usize> {
    let len = u32::from_le_bytes(*bytes.first_chunk()?);
    FRAME.checked_add(to_usize(len.into()).ok()?)
}

/// Hands `apply` the records from LSN `at` on, and returns the LSN of the
/// first that fails its check. Reads the log a window at a time.
fn read_frames(
    io: &SegIo,
    seal: &Seal,
    mut at: u64,
    apply: &mut dyn FnMut(Record) -> Result<()>,
) -> Result<u64> {
    let mut want = io.window();
    loop {
        let mut bytes = Wiped(io.read_from(at, want)?);
        let mut used = 0_usize;
        while let Some(body) = bytes.get_mut(used..).and_then(|rest| {
            let lsn = at.checked_add(to_u64(used))?;
            seal.unframe(lsn, rest)
        }) {
            // Not the end of the log: a newer version may have written it.
            apply(Record::decode(body)?)?;
            used = used.saturating_add(FRAME).saturating_add(body.len());
        }
        at = add(at, to_u64(used))?;
        let rest = bytes.get(used..).unwrap_or_default();
        let len = framed_len(rest);
        if bytes.len() < want || len.is_some_and(|len| len <= rest.len()) {
            return Ok(at);
        }
        // Only cut off by the window, which a long record needs to be larger.
        want = io.window().max(len.unwrap_or(0));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::io::{Dir, MemoryDir};

    fn bytes(n: usize) -> Vec<u8> {
        (0..n).map(|_| rand::random()).collect()
    }

    fn random_record() -> Record {
        match rand::random_range(0..3) {
            0 => Record::Image {
                xid: rand::random(),
                fresh: vec![rand::random()],
                // Up to several times what is read at once.
                pages: vec![
                    (rand::random(), bytes(rand::random_range(0..2000))),
                    (rand::random(), bytes(9)),
                ],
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

    fn scanned(io: &SegIo, seal: &Seal) -> Result<Vec<Record>> {
        let mut found = Vec::new();
        scan(io, seal, 0, &mut |record| {
            found.push(record);
            Ok(())
        })?;
        Ok(found)
    }

    #[test]
    fn a_failed_change_cannot_be_followed_by_a_commit() {
        let io = SegIo::new(Arc::new(MemoryDir::new()), "wal", 512);
        let wal = Wal::new(io, Seal::new(7, None), 0, 1);
        assert!(wal.append::<()>(|_| Err(corrupt())).is_err());
        assert!(wal.sync(wal.end()).is_err());
        assert!(
            wal.append(|_| Ok((vec![Record::Commit { xid: 1 }], ())))
                .is_err()
        );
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
        let found = scanned(&io, &Seal::new(7, None)).unwrap();
        assert!(found.len() >= synced.len());
        assert_eq!(found, records[..found.len()]);
        assert_eq!(scanned(&io, &Seal::new(8, None)).unwrap(), []);
    }

    /// A sound record of a kind this version doesn't know, or no segment where
    /// the scan starts, fails it instead of passing for the end of the log.
    #[test]
    fn a_log_it_cannot_follow_fails_the_scan() {
        let dir = MemoryDir::new();
        let io = || SegIo::new(Arc::new(dir.clone()), "wal", 512);
        let seal = Seal::new(7, None);
        let wal = Wal::new(io(), Seal::new(7, None), 0, 1);
        let (end, ()) = wal
            .append(|_| Ok(((0..40).map(|_| random_record()).collect(), ())))
            .unwrap();
        wal.sync(end).unwrap();

        let unknown = [u8::MAX];
        let mut frame = 1_u32.to_le_bytes().to_vec();
        frame.extend(seal.crc(end, 1, &unknown).to_le_bytes());
        frame.resize(FRAME, 0);
        frame.extend(unknown);
        let blank = vec![0; frame.len()];
        let write = |data| io().write_batch(vec![PageWrite { offset: end, data }]);
        write(frame).unwrap();
        assert!(matches!(scanned(&io(), &seal), Err(Error::Corruption(_))));

        write(blank).unwrap();
        assert_eq!(scanned(&io(), &seal).unwrap().len(), 40);
        dir.remove("wal.00000000").unwrap();
        let found = scan(&io(), &seal, 1, &mut |_| Ok(()));
        assert!(matches!(found, Err(Error::Corruption(_))));
    }

    /// Damage past the last durable point reads as a crash's torn end, and
    /// damage before it, which a later record vouches for, fails the scan.
    #[test]
    fn damage_where_the_log_was_durable_fails_the_scan() {
        let dir = MemoryDir::new();
        let io = SegIo::new(Arc::new(dir.clone()), "wal", 512);
        let seal = Seal::new(7, None);
        let wal = Wal::new(
            SegIo::new(Arc::new(dir), "wal", 512),
            Seal::new(7, None),
            0,
            1,
        );
        let durable: Vec<Record> = (0..20).map(|_| random_record()).collect();
        let (lsn, ()) = wal.append(|_| Ok((durable.clone(), ()))).unwrap();
        wal.sync(lsn).unwrap();
        let claim = Record::Synced { upto: wal.synced() };
        let (end, ()) = wal
            .append(|_| Ok((vec![claim, random_record()], ())))
            .unwrap();
        wal.sync(end).unwrap();
        let flip = |at: u64| {
            let byte = io.read_from(at, 1).unwrap()[0];
            io.write_batch(vec![PageWrite {
                offset: at,
                data: vec![byte ^ 1],
            }])
            .unwrap();
        };

        flip(end - 1);
        let found = scanned(&io, &seal).unwrap();
        assert_eq!(found.len(), durable.len() + 1);

        flip(to_u64(FRAME));
        assert!(matches!(scanned(&io, &seal), Err(Error::Corruption(_))));
    }
}
