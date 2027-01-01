//! Storage that misbehaves on demand.

use std::{
    io,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
};

use tachyon_db::io::{IoBackend, Memory, PageWrite};

/// How many times the engine tries a read.
pub(crate) const READ_TRIES: u64 = 4;

/// [`Memory`] with faults to switch on. Clones share the disk and the faults,
/// so a test keeps one to steer the copy it hands to the database.
#[derive(Clone, Debug)]
pub(crate) struct Faulty {
    pub(crate) disk: Memory,
    faults: Arc<Faults>,
}

#[derive(Debug)]
struct Faults {
    /// Every sync fails once this reaches zero, as after a power cut.
    syncs_left: AtomicU64,
    /// Reads that pass before `failing_reads` fail in a row.
    reads_left: AtomicU64,
    failing_reads: AtomicU64,
    /// Reads covering these offsets fail until they're written, which is when
    /// a disk remaps a bad sector.
    bad_sectors: Mutex<Vec<u64>>,
    panic_on_write: AtomicBool,
    /// Writes fail as on a full disk.
    full: AtomicBool,
    /// Where the writes since the last good sync went, and their lengths.
    in_flight: Mutex<Vec<(u64, usize)>>,
    bytes_read: AtomicU64,
}

impl Faulty {
    pub(crate) fn new(disk: Memory) -> Self {
        let faults = Faults {
            syncs_left: AtomicU64::new(u64::MAX),
            reads_left: AtomicU64::new(0),
            failing_reads: AtomicU64::new(0),
            bad_sectors: Mutex::default(),
            panic_on_write: AtomicBool::new(false),
            full: AtomicBool::new(false),
            in_flight: Mutex::default(),
            bytes_read: AtomicU64::new(0),
        };
        Self {
            disk,
            faults: Arc::new(faults),
        }
    }

    pub(crate) fn fail_syncs_after(&self, syncs: u64) {
        self.faults.syncs_left.store(syncs, Relaxed);
    }

    pub(crate) fn fail_reads(&self, after: u64, count: u64) {
        self.faults.reads_left.store(after, Relaxed);
        self.faults.failing_reads.store(count, Relaxed);
    }

    pub(crate) fn bad_sectors(&self, offsets: &[u64]) {
        *self.sectors() = offsets.to_vec();
    }

    pub(crate) fn panic_on_write(&self, on: bool) {
        self.faults.panic_on_write.store(on, Relaxed);
    }

    pub(crate) fn full(&self, on: bool) {
        self.faults.full.store(on, Relaxed);
    }

    /// What a power cut leaves if it ruins every write it catches.
    pub(crate) fn ruined(&self) -> Vec<u8> {
        let mut image = self.disk.to_bytes();
        for &(at, len) in &*self.in_flight() {
            let at = usize::try_from(at).unwrap();
            rand::fill(&mut image[at..at + len]);
        }
        image
    }

    /// Bytes read since the last call.
    pub(crate) fn take_bytes_read(&self) -> u64 {
        self.faults.bytes_read.swap(0, Relaxed)
    }

    fn sectors(&self) -> MutexGuard<'_, Vec<u64>> {
        self.faults.bad_sectors.lock().unwrap()
    }

    fn in_flight(&self) -> MutexGuard<'_, Vec<(u64, usize)>> {
        self.faults.in_flight.lock().unwrap()
    }
}

/// Takes one from `count`, unless none are left.
fn take_one(count: &AtomicU64) -> bool {
    let left = count.load(Relaxed);
    count.store(left.saturating_sub(1), Relaxed);
    left > 0
}

fn eio() -> io::Error {
    io::Error::from_raw_os_error(5)
}

impl IoBackend for Faulty {
    fn size(&self) -> io::Result<u64> {
        self.disk.size()
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let range = offset..offset + buf.len() as u64;
        if self.sectors().iter().any(|o| range.contains(o)) {
            return Err(eio());
        }
        if !take_one(&self.faults.reads_left) && take_one(&self.faults.failing_reads) {
            return Err(eio());
        }
        self.faults.bytes_read.fetch_add(buf.len() as u64, Relaxed);
        self.disk.read_at(offset, buf)
    }

    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        assert!(!self.faults.panic_on_write.load(Relaxed), "backend panic");
        if self.faults.full.load(Relaxed) {
            return Err(io::ErrorKind::StorageFull.into());
        }
        for w in &writes {
            let range = w.offset..w.offset + w.data.len() as u64;
            self.sectors().retain(|o| !range.contains(o));
            self.in_flight().push((w.offset, w.data.len()));
        }
        self.disk.write_batch(writes)
    }

    fn sync(&self) -> io::Result<()> {
        if !take_one(&self.faults.syncs_left) {
            return Err(io::Error::other("power cut"));
        }
        self.in_flight().clear();
        self.disk.sync()
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        self.disk.truncate(len)
    }

    fn name(&self) -> &'static str {
        "faulty"
    }
}

/// Linux after a failed sync: the writes it lost stay readable from the
/// kernel's cache, marked clean, so no later sync writes them. Unless
/// `forget_lost`, when they go from the cache too, as some file systems do;
/// with `tear_lost` as well, a random part of them reached the disk.
#[derive(Clone, Debug, Default)]
pub(crate) struct LostOnFailedSync {
    cached: Memory,
    pub(crate) durable: Memory,
    unsynced: Arc<Mutex<Vec<PageWrite>>>,
    pub(crate) fail_next_sync: Arc<AtomicBool>,
    pub(crate) forget_lost: Arc<AtomicBool>,
    pub(crate) tear_lost: Arc<AtomicBool>,
}

impl LostOnFailedSync {
    fn unsynced(&self) -> MutexGuard<'_, Vec<PageWrite>> {
        self.unsynced.lock().unwrap()
    }
}

/// `write`, cut into the sectors a disk keeps or loses whole.
fn sectors(write: &PageWrite) -> Vec<PageWrite> {
    let offsets = (write.offset..).step_by(512);
    let sectors = offsets.zip(write.data.chunks(512));
    sectors
        .map(|(offset, data)| PageWrite {
            offset,
            data: data.to_vec(),
        })
        .collect()
}

impl IoBackend for LostOnFailedSync {
    fn size(&self) -> io::Result<u64> {
        self.cached.size()
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.cached.read_at(offset, buf)
    }

    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        let copies = writes.iter().map(|w| PageWrite {
            offset: w.offset,
            data: w.data.clone(),
        });
        self.unsynced().extend(copies);
        self.cached.write_batch(writes)
    }

    fn sync(&self) -> io::Result<()> {
        let writes = std::mem::take(&mut *self.unsynced());
        if self.fail_next_sync.swap(false, Relaxed) {
            if self.forget_lost.load(Relaxed) {
                let durable = self.durable.to_bytes();
                self.cached.truncate(durable.len() as u64)?;
                self.cached.write_batch(vec![PageWrite {
                    offset: 0,
                    data: durable,
                }])?;
                if self.tear_lost.load(Relaxed) {
                    let mut torn: Vec<PageWrite> = writes.iter().flat_map(sectors).collect();
                    torn.retain(|_| rand::random());
                    let copies = torn.iter().map(|w| PageWrite {
                        offset: w.offset,
                        data: w.data.clone(),
                    });
                    self.durable.write_batch(copies.collect())?;
                    self.cached.write_batch(torn)?;
                }
            }
            return Err(eio());
        }
        self.durable.write_batch(writes)
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        self.cached.truncate(len)?;
        self.durable.truncate(len)
    }

    fn name(&self) -> &'static str {
        "lost on failed sync"
    }
}
