//! One address space over a directory's segment files, `<prefix>.<n>`, each
//! `seg` bytes but the last.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    io::{self, ErrorKind},
    mem,
    sync::{Arc, Mutex},
};

use crate::{
    io::{Dir, IoBackend, PageWrite, read_retrying},
    num::{lock, to_u64},
};

/// See [`SegIo::window`].
const WINDOW: usize = 1 << 20;

pub(crate) struct SegIo {
    dir: Arc<dyn Dir>,
    prefix: &'static str,
    seg: u64,
    state: Mutex<State>,
    /// Held across a whole sync, so none returns before one in flight ends.
    syncing: Mutex<()>,
}

#[derive(Default)]
struct State {
    open: BTreeMap<u64, Arc<dyn IoBackend>>,
    unsynced: BTreeSet<u64>,
    /// A segment was opened, which may have created it, since the directory
    /// was last synced.
    opened: bool,
    /// The last segment, once listed.
    last: Option<u64>,
    /// A failed sync may have dropped writes no later one can vouch for.
    failed: bool,
}

impl fmt::Debug for SegIo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegIo")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

fn invalid(what: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, what)
}

impl SegIo {
    pub(crate) fn new(dir: Arc<dyn Dir>, prefix: &'static str, seg: u64) -> Self {
        Self {
            dir,
            prefix,
            seg,
            state: Mutex::new(State::default()),
            syncing: Mutex::new(()),
        }
    }

    fn name(&self, n: u64) -> String {
        format!("{}.{n:08}", self.prefix)
    }

    /// The segments on disk, by number.
    pub(crate) fn segments(&self) -> io::Result<Vec<u64>> {
        let dot = format!("{}.", self.prefix);
        let mut found: Vec<u64> = self
            .dir
            .list()?
            .iter()
            .filter_map(|name| name.strip_prefix(&dot)?.parse().ok())
            .collect();
        found.sort_unstable();
        Ok(found)
    }

    /// Opens under the lock: a second handle would find the file locked.
    fn file(&self, n: u64) -> io::Result<Arc<dyn IoBackend>> {
        let mut state = lock(&self.state);
        if let Some(file) = state.open.get(&n) {
            return Ok(Arc::clone(file));
        }
        let file: Arc<dyn IoBackend> = Arc::from(self.dir.open(&self.name(n))?);
        state.open.insert(n, Arc::clone(&file));
        state.opened = true;
        state.last = state.last.map(|last| last.max(n));
        drop(state);
        Ok(file)
    }

    fn last(&self) -> io::Result<Option<u64>> {
        let mut state = lock(&self.state);
        if state.last.is_none() {
            state.last = self.segments()?.last().copied();
        }
        Ok(state.last)
    }

    /// Splits `[offset, offset + len)` at segment boundaries.
    fn pieces(&self, offset: u64, len: usize) -> io::Result<Vec<(u64, u64, usize)>> {
        let mut out = Vec::new();
        let (mut at, mut left) = (offset, len);
        while left > 0 {
            let (n, inner) = self.locate(at)?;
            let room = usize::try_from(self.seg.saturating_sub(inner)).unwrap_or(usize::MAX);
            let take = room.min(left);
            out.push((n, inner, take));
            at = at
                .checked_add(to_u64(take))
                .ok_or_else(|| invalid("offset"))?;
            left = left.saturating_sub(take);
        }
        Ok(out)
    }

    /// Whether the segment around `offset` is missing though a later one isn't.
    /// None may be there yet if `offset` starts it.
    pub(crate) fn lost_at(&self, offset: u64) -> io::Result<bool> {
        let n = offset.checked_div(self.seg).unwrap_or(0);
        if offset.checked_rem(self.seg) == Some(0) {
            return Ok(false);
        }
        let segments = self.segments()?;
        Ok(!segments.contains(&n) && segments.last().is_some_and(|&last| last > n))
    }

    /// Whether the segment around `offset` exists and reaches it.
    pub(crate) fn reaches(&self, offset: u64) -> io::Result<bool> {
        let (n, inner) = self.locate(offset)?;
        Ok(self.segments()?.contains(&n) && self.file(n)?.size()? >= inner)
    }

    /// Makes [`reaches`](Self::reaches) true of `offset`, durably. Nothing may
    /// be writing before `offset`.
    pub(crate) fn reach(&self, offset: u64) -> io::Result<()> {
        let (n, inner) = self.locate(offset)?;
        if lock(&self.state).open.contains_key(&n) && self.file(n)?.size()? >= inner {
            return Ok(());
        }
        if let Some(last) = inner.checked_sub(1)
            && !self.reaches(offset)?
        {
            let write = PageWrite {
                offset: last,
                data: vec![0],
            };
            self.file(n)?.write_batch(vec![write])?;
            lock(&self.state).unsynced.insert(n);
        } else {
            self.file(n)?;
        }
        self.sync()
    }

    /// The segment around `offset`, and where in it that is.
    fn locate(&self, offset: u64) -> io::Result<(u64, u64)> {
        offset
            .checked_div(self.seg)
            .zip(offset.checked_rem(self.seg))
            .ok_or_else(|| invalid("segment size"))
    }

    /// How much to read at once of what may be long.
    pub(crate) fn window(&self) -> usize {
        usize::try_from(self.seg).map_or(WINDOW, |seg| seg.min(WINDOW))
    }

    /// Up to `max` bytes from `offset`: fewer only at the end, or at the first
    /// segment cut short or missing, as a crash can leave them.
    pub(crate) fn read_from(&self, offset: u64, max: usize) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut at = offset;
        while out.len() < max {
            let (n, inner) = self.locate(at)?;
            if !self.segments()?.contains(&n) {
                return Ok(out);
            }
            let file = self.file(n)?;
            let len = file.size()?.min(self.seg);
            if len <= inner {
                return Ok(out);
            }
            let left = len.saturating_sub(inner);
            let start = out.len();
            let more = usize::try_from(left)
                .map_err(|_| invalid("size"))?
                .min(max.saturating_sub(start));
            out.reserve_exact(more);
            out.resize(start.saturating_add(more), 0);
            read_retrying(&*file, inner, out.get_mut(start..).unwrap_or_default())?;
            if len < self.seg {
                return Ok(out);
            }
            at = at.checked_add(left).ok_or_else(|| invalid("offset"))?;
        }
        Ok(out)
    }

    /// Removes the segments wholly below `offset`.
    pub(crate) fn drop_below(&self, offset: u64) -> io::Result<()> {
        let below = offset.checked_div(self.seg).unwrap_or(0);
        for n in self.segments()? {
            if n >= below {
                break;
            }
            {
                let mut st = lock(&self.state);
                st.open.remove(&n);
                st.unsynced.remove(&n);
                st.last = None;
            }
            self.dir.remove(&self.name(n))?;
        }
        self.dir.sync()
    }
}

impl IoBackend for SegIo {
    fn size(&self) -> io::Result<u64> {
        let Some(last) = self.last()? else {
            return Ok(0);
        };
        let len = self.file(last)?.size()?;
        last.checked_mul(self.seg)
            .and_then(|base| base.checked_add(len))
            .ok_or_else(|| invalid("size"))
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let mut rest = buf;
        for (n, inner, len) in self.pieces(offset, rest.len())? {
            let (head, tail) = rest.split_at_mut(len);
            self.file(n)?.read_at(inner, head)?;
            rest = tail;
        }
        Ok(())
    }

    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        let mut by_file: BTreeMap<u64, Vec<PageWrite>> = BTreeMap::new();
        for w in writes {
            let pieces = self.pieces(w.offset, w.data.len())?;
            if let [(n, offset, _)] = pieces[..] {
                let data = w.data;
                by_file
                    .entry(n)
                    .or_default()
                    .push(PageWrite { offset, data });
                continue;
            }
            let mut data = &w.data[..];
            for (n, inner, len) in pieces {
                let (head, tail) = data.split_at(len);
                by_file.entry(n).or_default().push(PageWrite {
                    offset: inner,
                    data: head.to_vec(),
                });
                data = tail;
            }
        }
        for (n, writes) in by_file {
            self.file(n)?.write_batch(writes)?;
            lock(&self.state).unsynced.insert(n);
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let failed = || io::Error::other("an earlier sync failed");
        // Poisoned by a panic in the backend, which counts as a failure.
        let _one = self.syncing.lock().map_err(|_| failed())?;
        let (unsynced, opened) = {
            let mut state = lock(&self.state);
            if state.failed {
                return Err(failed());
            }
            (mem::take(&mut state.unsynced), mem::take(&mut state.opened))
        };
        let synced = unsynced
            .iter()
            .try_for_each(|&n| self.file(n)?.sync())
            .and_then(|()| if opened { self.dir.sync() } else { Ok(()) });
        if synced.is_err() {
            lock(&self.state).failed = true;
        }
        synced
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        let keep = len.checked_div(self.seg).unwrap_or(0);
        for n in self.segments()? {
            if n > keep {
                let mut state = lock(&self.state);
                state.open.remove(&n);
                state.last = None;
                drop(state);
                self.dir.remove(&self.name(n))?;
            }
        }
        let inner = len.checked_rem(self.seg).unwrap_or(0);
        self.file(keep)?.truncate(inner)
    }

    fn name(&self) -> &'static str {
        "segments"
    }
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use std::{sync::Barrier, thread};

    use super::*;
    use crate::io::Directory;

    /// Threads that reach a segment together share its one handle, as the
    /// file is locked against a second.
    #[test]
    fn threads_share_a_new_segment() {
        let path = std::env::temp_dir().join(format!("tachyon-seg-{:x}", rand::random::<u64>()));
        let io = SegIo::new(Arc::new(Directory::open(&path).unwrap()), "base", 64);
        for segment in 0..50_u64 {
            let gate = Barrier::new(4);
            let write = |t: u64| {
                gate.wait();
                let (offset, data) = (segment * 64 + t, vec![rand::random()]);
                io.write_batch(vec![PageWrite { offset, data }])
            };
            let write = &write;
            thread::scope(|s| {
                let threads = [0, 1, 2, 3].map(|t| s.spawn(move || write(t)));
                for t in threads {
                    t.join().unwrap().unwrap();
                }
            });
        }
        assert_eq!(io.size().unwrap(), 49 * 64 + 4);
        std::fs::remove_dir_all(path).unwrap();
    }
}
