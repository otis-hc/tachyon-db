//! The in-memory backend, which doubles as the crash simulator for tests.

use std::{
    io,
    sync::{Arc, Mutex},
};

use super::{IoBackend, PageWrite};
use crate::num::lock;

/// Unit a crash keeps or loses whole, as disks guarantee for sectors.
const SECTOR: usize = 512;

/// Storage in a `Vec<u8>`. Clones share the same storage.
///
/// With [`with_crash_simulation`](Self::with_crash_simulation) it also records
/// the writes since the last sync, so [`crash`](Self::crash) can produce what a
/// disk might hold after a power loss.
#[derive(Clone, Debug, Default)]
pub struct Memory {
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    data: Vec<u8>,
    /// Contents as of the last sync; `None` when not simulating crashes.
    durable: Option<Vec<u8>>,
    unsynced: Vec<PageWrite>,
}

impl Memory {
    /// Creates empty storage.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates empty storage that tracks unsynced writes for
    /// [`crash`](Self::crash).
    #[must_use]
    pub fn with_crash_simulation() -> Self {
        Self::from_state(Vec::new(), true)
    }

    /// Creates storage holding `bytes`, such as a database image to inspect.
    #[must_use]
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self::from_state(bytes, false)
    }

    fn from_state(data: Vec<u8>, simulate: bool) -> Self {
        let state = State {
            durable: simulate.then(|| data.clone()),
            data,
            unsynced: Vec::new(),
        };
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }

    /// Returns a copy of the current contents.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        lock(&self.state).data.clone()
    }

    /// Returns new storage holding what would survive a power loss right now:
    /// the synced contents, plus each 512-byte sector of the unsynced writes
    /// for which `keep(i)` is true. `i` counts sectors from 0 within each
    /// write. Without crash simulation, everything survives.
    #[must_use]
    pub fn crash(&self, mut keep: impl FnMut(usize) -> bool) -> Self {
        let state = lock(&self.state);
        let Some(mut image) = state.durable.clone() else {
            let data = state.data.clone();
            drop(state);
            return Self::from_state(data, false);
        };
        for w in &state.unsynced {
            let mut offset = w.offset;
            for (i, sector) in w.data.chunks(SECTOR).enumerate() {
                if keep(i) {
                    // Cannot fail: the same write succeeded on `data`.
                    drop(write_into(&mut image, offset, sector));
                }
                offset = offset.saturating_add(crate::num::to_u64(sector.len()));
            }
        }
        drop(state);
        Self::from_state(image, true)
    }
}

fn write_into(data: &mut Vec<u8>, offset: u64, bytes: &[u8]) -> io::Result<()> {
    if bytes.is_empty() {
        return Ok(());
    }
    let start = usize::try_from(offset).map_err(io::Error::other)?;
    let end = start
        .checked_add(bytes.len())
        .ok_or_else(|| io::Error::other("write past addressable memory"))?;
    if data.len() < end {
        data.try_reserve(end.saturating_sub(data.len()))
            .map_err(|_| io::ErrorKind::OutOfMemory)?;
        data.resize(end, 0);
    }
    if let Some(target) = data.get_mut(start..end) {
        target.copy_from_slice(bytes);
    }
    Ok(())
}

impl IoBackend for Memory {
    fn size(&self) -> io::Result<u64> {
        Ok(crate::num::to_u64(lock(&self.state).data.len()))
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let state = lock(&self.state);
        let src = usize::try_from(offset)
            .ok()
            .and_then(|start| state.data.get(start..)?.get(..buf.len()))
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        buf.copy_from_slice(src);
        Ok(())
    }

    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        let mut state = lock(&self.state);
        for w in writes {
            write_into(&mut state.data, w.offset, &w.data)?;
            if state.durable.is_some() && !w.data.is_empty() {
                state.unsynced.push(w);
            }
        }
        drop(state);
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let mut state = lock(&self.state);
        let State {
            data,
            durable,
            unsynced,
        } = &mut *state;
        if let Some(image) = durable {
            image.clone_from(data);
            unsynced.clear();
        }
        drop(state);
        Ok(())
    }

    /// At once and for good, the worst a crash can make of it.
    fn truncate(&self, len: u64) -> io::Result<()> {
        let len = usize::try_from(len).map_err(io::Error::other)?;
        let mut state = lock(&self.state);
        state.data.truncate(len);
        if let Some(durable) = &mut state.durable {
            durable.truncate(len);
            state.unsynced.retain_mut(|write| {
                let start = usize::try_from(write.offset).unwrap_or(usize::MAX);
                write.data.truncate(len.saturating_sub(start));
                !write.data.is_empty()
            });
        }
        drop(state);
        Ok(())
    }

    fn name(&self) -> &'static str {
        "memory"
    }
}
