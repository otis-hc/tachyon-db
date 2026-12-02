//! One address space over a directory's segment files, `<prefix>.<n>`, each
//! `seg` bytes but the last.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    io::{self, ErrorKind},
    sync::{Arc, Mutex},
};

use crate::{
    io::{Dir, IoBackend, PageWrite},
    num::{lock, to_u64},
};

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

    fn file(&self, n: u64) -> io::Result<Arc<dyn IoBackend>> {
        let open = lock(&self.state).open.get(&n).cloned();
        if let Some(file) = open {
            return Ok(file);
        }
        let file: Arc<dyn IoBackend> = Arc::from(self.dir.open(&self.name(n))?);
        Ok(Arc::clone(lock(&self.state).open.entry(n).or_insert(file)))
    }

    /// Splits `[offset, offset + len)` at segment boundaries.
    fn pieces(&self, offset: u64, len: usize) -> io::Result<Vec<(u64, u64, usize)>> {
        let mut out = Vec::new();
        let (mut at, mut left) = (offset, len);
        while left > 0 {
            let n = at
                .checked_div(self.seg)
                .ok_or_else(|| invalid("segment size"))?;
            let inner = at
                .checked_rem(self.seg)
                .ok_or_else(|| invalid("segment size"))?;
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

    /// The bytes from `offset` up to the end, or to the first segment cut
    /// short or missing, as a crash can leave them.
    pub(crate) fn read_from(&self, offset: u64) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut at = offset;
        loop {
            let n = at
                .checked_div(self.seg)
                .ok_or_else(|| invalid("segment size"))?;
            let inner = at
                .checked_rem(self.seg)
                .ok_or_else(|| invalid("segment size"))?;
            if !self.segments()?.contains(&n) {
                return Ok(out);
            }
            let file = self.file(n)?;
            let len = file.size()?.min(self.seg);
            if len <= inner {
                return Ok(out);
            }
            let mut buf =
                vec![0; usize::try_from(len.saturating_sub(inner)).map_err(|_| invalid("size"))?];
            file.read_at(inner, &mut buf)?;
            out.extend_from_slice(&buf);
            if len < self.seg {
                return Ok(out);
            }
            at = at
                .checked_add(to_u64(buf.len()))
                .ok_or_else(|| invalid("offset"))?;
        }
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
            }
            self.dir.remove(&self.name(n))?;
        }
        self.dir.sync()
    }
}

impl IoBackend for SegIo {
    fn size(&self) -> io::Result<u64> {
        let Some(&last) = self.segments()?.last() else {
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
            let mut data = &w.data[..];
            for (n, inner, len) in self.pieces(w.offset, data.len())? {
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
        let _one = lock(&self.syncing);
        let unsynced = {
            let mut state = lock(&self.state);
            if state.failed {
                return Err(io::Error::other("an earlier sync failed"));
            }
            std::mem::take(&mut state.unsynced)
        };
        let synced = unsynced
            .iter()
            .try_for_each(|&n| self.file(n)?.sync())
            .and_then(|()| {
                if unsynced.is_empty() {
                    Ok(())
                } else {
                    self.dir.sync()
                }
            });
        if synced.is_err() {
            lock(&self.state).failed = true;
        }
        synced
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        let keep = len.checked_div(self.seg).unwrap_or(0);
        for n in self.segments()? {
            if n > keep {
                lock(&self.state).open.remove(&n);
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
