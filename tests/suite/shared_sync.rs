//! Commits from many threads at once, which share syncs: each that returned
//! must survive a power cut or a failed sync, whoever ran the sync.

use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
        mpsc,
    },
    thread,
    time::Duration,
};

use tachyon_db::{
    Db, Error, Options, Protection, ReadTxn, Result,
    io::{IoBackend, Memory, PageWrite},
};

use crate::{
    common::{FIRST_DATA_PAGE, PAGE, none_or_ecc, options},
    faulty::LostOnFailedSync,
};

const THREADS: usize = 8;
const COMMITS: u64 = 40;

/// Storage whose syncs take a while, so commits pile up behind them.
#[derive(Clone, Debug)]
struct Slow<B> {
    disk: B,
    syncing: Arc<AtomicBool>,
    syncs: Arc<AtomicU64>,
}

impl<B> Slow<B> {
    fn new(disk: B) -> Self {
        Self {
            disk,
            syncing: Arc::default(),
            syncs: Arc::default(),
        }
    }
}

impl<B: IoBackend> IoBackend for Slow<B> {
    fn size(&self) -> io::Result<u64> {
        self.disk.size()
    }

    /// A meta read during a sync could be repaired to what it was before.
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let meta = (PAGE as u64..(FIRST_DATA_PAGE * PAGE) as u64).contains(&offset);
        assert!(!meta || !self.syncing.load(SeqCst));
        self.disk.read_at(offset, buf)
    }

    /// A meta written during a sync could replace the one being made durable.
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        let data = (FIRST_DATA_PAGE * PAGE) as u64;
        let meta = writes.iter().any(|w| w.offset < data);
        assert!(!meta || !self.syncing.load(SeqCst));
        self.disk.write_batch(writes)
    }

    fn sync(&self) -> io::Result<()> {
        assert!(!self.syncing.swap(true, SeqCst), "two syncs at once");
        self.syncs.fetch_add(1, SeqCst);
        thread::sleep(Duration::from_micros(rand::random_range(200..1000)));
        let synced = self.disk.sync();
        self.syncing.store(false, SeqCst);
        synced
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        self.disk.truncate(len)
    }

    fn name(&self) -> &'static str {
        "slow"
    }
}

/// The last commit of `thread` in the snapshot, which must be there whole.
fn last(rx: &ReadTxn, thread: usize) -> u64 {
    let of = |half: &str| match rx.table::<u64, u64>(&format!("{half}{thread}")) {
        Ok(table) => table.get(0).unwrap().unwrap_or(0),
        Err(Error::TableNotFound(_)) => 0,
        Err(e) => panic!("{e}"),
    };
    let n = of("first");
    assert_eq!(n, of("second"), "a commit is half there");
    n
}

fn commit(db: &Db, thread: usize, n: u64) -> Result<()> {
    db.write(|tx| {
        for half in ["first", "second"] {
            let mut table = tx.table::<u64, u64>(&format!("{half}{thread}"))?;
            table.insert(0, n)?;
        }
        // Frees and reuses pages, and grows the file for a while.
        let mut log = tx.table::<u64, [u8]>("log")?;
        log.insert(
            rand::random_range(0..64),
            vec![7; rand::random_range(0..9000)],
        )?;
        Ok(())
    })
}

#[test]
fn a_power_cut_loses_no_commit_that_returned() {
    let options = options(none_or_ecc());
    let mem = Memory::with_crash_simulation();
    let disk = Slow::new(mem.clone());
    let db = Db::open_with(disk.clone(), options.clone()).unwrap();
    let acked: [AtomicU64; THREADS] = Default::default();
    let before = disk.syncs.load(SeqCst);

    let images = thread::scope(|s| {
        for (thread, acked) in acked.iter().enumerate() {
            let db = &db;
            s.spawn(move || {
                for n in 1..=COMMITS {
                    commit(db, thread, n).unwrap();
                    acked.store(n, SeqCst);
                    assert_eq!(last(&db.begin_read(), thread), n);
                }
            });
        }
        let cut = |_| {
            thread::sleep(Duration::from_micros(rand::random_range(0..3000)));
            let acked = acked.each_ref().map(|n| n.load(SeqCst));
            (acked, mem.crash(|_| rand::random()))
        };
        (0..30).map(cut).collect::<Vec<_>>()
    });

    let syncs = disk.syncs.load(SeqCst) - before;
    assert!(syncs * 2 < THREADS as u64 * COMMITS, "{syncs} syncs");
    db.check_integrity().unwrap();
    for (acked, image) in images {
        let db = Db::open_with(image, options.clone()).unwrap();
        let rx = db.begin_read();
        for (thread, acked) in acked.into_iter().enumerate() {
            assert!(last(&rx, thread) >= acked);
        }
        db.check_integrity().unwrap();
    }
}

/// The check repairs meta pages, so it must not run into a sync writing one,
/// which [`Slow`] asserts.
#[test]
fn an_integrity_check_keeps_clear_of_syncs() {
    let db = Db::open_with(Slow::new(Memory::new()), options(Protection::Ecc)).unwrap();
    thread::scope(|s| {
        for thread in 0..THREADS {
            let db = &db;
            s.spawn(move || (1..=COMMITS).for_each(|n| commit(db, thread, n).unwrap()));
        }
        for _ in 0..30 {
            db.check_integrity().unwrap();
        }
    });
}

/// A failed sync fails every commit that waited for it, and none that had
/// returned is lost, whatever the disk kept of its writes.
#[test]
fn a_failed_sync_fails_all_it_was_for() {
    for _ in 0..8 {
        let options = options(none_or_ecc());
        let disk = LostOnFailedSync::default();
        disk.forget_lost.store(rand::random(), SeqCst);
        disk.tear_lost.store(rand::random(), SeqCst);
        let db = Db::open_with(Slow::new(disk.clone()), options.clone()).unwrap();
        let failures = AtomicU64::new(0);
        thread::scope(|s| {
            for thread in 0..THREADS {
                let (db, disk, failures) = (&db, &disk, &failures);
                s.spawn(move || {
                    for n in 1..=COMMITS {
                        if rand::random_bool(0.03) {
                            disk.fail_next_sync.store(true, SeqCst);
                        }
                        while let Err(e) = commit(db, thread, n) {
                            assert!(matches!(e, Error::Io(_)), "{e}");
                            failures.fetch_add(1, SeqCst);
                        }
                        assert_eq!(last(&db.begin_read(), thread), n);
                    }
                });
            }
        });
        assert!(failures.into_inner() > 0);
        disk.fail_next_sync.store(false, SeqCst);
        db.check_integrity().unwrap();
        // What the disk holds, without a clean close.
        let rebooted = Memory::from_bytes(disk.durable.to_bytes());
        let db = Db::open_with(rebooted, options).unwrap();
        let rx = db.begin_read();
        assert!((0..THREADS).all(|thread| last(&rx, thread) == COMMITS));
        db.check_integrity().unwrap();
    }
}

/// A commit returns while a later transaction holds the writer, or a thread
/// waiting for both would deadlock.
#[test]
fn a_commit_waits_for_no_later_transaction() {
    let db = Db::in_memory(Options::default()).unwrap();
    let first = db.begin_write().unwrap();
    first.table::<u64, u64>("t").unwrap().insert(1, 1).unwrap();
    thread::scope(|s| {
        let (returned, wait) = mpsc::channel();
        let db = &db;
        s.spawn(move || {
            let later = db.begin_write().unwrap();
            wait.recv().unwrap();
            assert_eq!(later.table::<u64, u64>("t").unwrap().len().unwrap(), 1);
        });
        first.commit().unwrap();
        returned.send(()).unwrap();
    });
}
