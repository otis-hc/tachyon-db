//! Power cuts under a real file system. dm-log-writes records every write and
//! flush the kernel sends the disk while the engine commits, and replaying
//! that log rebuilds the disk as a power cut at any point could leave it:
//! everything before the last flush, plus any of the writes since, some of
//! them torn, as a disk's volatile cache may keep. Every such disk must mount
//! and open whole, at a commit no older than the last one acknowledged.

use std::{
    collections::hash_map::DefaultHasher,
    fs::{File, OpenOptions},
    hash::{Hash, Hasher},
    io::Write,
    os::unix::fs::FileExt,
    path::Path,
};

use tachyon_db::{Db, Durability, Options};

use super::{Dm, Fs, Loop, Mount, SECTOR, Scratch};
use crate::common::{Model, commit_random, contents, options, random_protection};

/// The log's on-disk format, from the kernel's `device-mapper/log-writes.rst`.
const MAGIC: u64 = 0x006a_7366_7773_6872;
const FLUSH: u64 = 1;
const FUA: u64 = 2;
const DISCARD: u64 = 4;
const MARK: u64 = 8;
const ENTRY_LEN: usize = 32;

const DISK_BYTES: u64 = 512 << 20;
const LOG_BYTES: u64 = 8 << 30;
/// Random subsets of the unflushed writes tried at each flush.
const SUBSETS: usize = 2;
/// Log sectors a disk writes whole: 4 KiB physical sectors, which file
/// systems rely on. Tearing smaller is left to the in-memory crash tests.
const ATOMIC_SECTORS: u64 = 8;

/// One logged write, flush or mark.
struct Entry {
    sector: u64,
    sectors: u64,
    flags: u64,
    /// Where the data is in the log.
    data: u64,
    mark: String,
}

impl Entry {
    const fn is(&self, flag: u64) -> bool {
        self.flags & flag != 0
    }
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

/// The log's sector size and entries.
fn read_log(log: &File) -> (u64, Vec<Entry>) {
    let mut sup = [0; ENTRY_LEN];
    log.read_exact_at(&mut sup, 0).unwrap();
    assert_eq!(u64_at(&sup, 0), MAGIC, "not a dm-log-writes log");
    let count = u64_at(&sup, 16);
    let sector = u64::from(u32::from_le_bytes(sup[24..28].try_into().unwrap()));
    let mut header = vec![0; usize::try_from(sector).unwrap()];
    let mut at = sector;
    let entries = (0..count)
        .map(|_| {
            log.read_exact_at(&mut header, at).unwrap();
            let flags = u64_at(&header, 16);
            let mark_len = usize::try_from(u64_at(&header, 24)).unwrap();
            let entry = Entry {
                sector: u64_at(&header, 0),
                sectors: u64_at(&header, 8),
                flags,
                data: at + sector,
                mark: String::from_utf8_lossy(&header[ENTRY_LEN..ENTRY_LEN + mark_len]).into(),
            };
            at += sector;
            if !entry.is(DISCARD) && !entry.is(MARK) {
                at += entry.sectors * sector;
            }
            entry
        })
        .collect();
    (sector, entries)
}

fn digest(model: &Model) -> u64 {
    let mut h = DefaultHasher::new();
    model.hash(&mut h);
    h.finish()
}

/// Commits at random, marking the log once each is durable with how many
/// came before it; returns the digest of the state after each.
fn workload(lw: &Dm, path: &Path, options: &Options, commits: usize) -> Vec<u64> {
    let mut model = Model::new();
    let mut digests = vec![digest(&model)];
    let mut db = Db::open(path, options.clone()).unwrap();
    lw.message("mark 0");
    for i in 1..=commits {
        commit_random(&db, &mut model, rand::random_range(1..40));
        digests.push(digest(&model));
        if options.durability == Durability::Immediate || rand::random_bool(0.3) {
            db.sync().unwrap();
            lw.message(&format!("mark {i}"));
        }
        // A clean close and an open in the middle of it all.
        if i == commits.div_ceil(2) {
            drop(db);
            db = Db::open(path, options.clone()).unwrap();
        }
    }
    digests
}

/// Disks a power cut could leave, built on `base`, the replayed log up to
/// its last flush; checked by mounting a snapshot of it.
struct Replay<'a> {
    log: File,
    sector: u64,
    base: File,
    origin: &'a Loop,
    cow: &'a Loop,
    fs: Fs,
    scratch: &'a Scratch,
    options: &'a Options,
    digests: &'a [u64],
    checks: usize,
}

impl Replay<'_> {
    /// Writes the sectors of `entry` that `keep` picks, all if `None`.
    fn apply(&self, to: &File, entry: &Entry, keep: Option<&[bool]>) {
        let mut data = vec![0; usize::try_from(self.sector).unwrap()];
        for i in 0..entry.sectors {
            if keep.is_some_and(|keep| !keep[usize::try_from(i).unwrap()]) {
                continue;
            }
            if entry.is(DISCARD) {
                data.fill(0);
            } else {
                self.log
                    .read_exact_at(&mut data, entry.data + i * self.sector)
                    .unwrap();
            }
            to.write_all_at(&data, (entry.sector + i) * self.sector)
                .unwrap();
        }
    }

    /// Checks `base` with `writes` on top: the disk must open at a commit no
    /// older than `acked`.
    fn check(&mut self, writes: &[(&Entry, Option<Vec<bool>>)], acked: usize) {
        let sectors = DISK_BYTES.div_ceil(SECTOR);
        let snap = Dm::new(&format!(
            "0 {sectors} snapshot {} {} N 8\n",
            self.origin.dev, self.cow.dev
        ));
        if !writes.is_empty() {
            let dev = OpenOptions::new().write(true).open(snap.path()).unwrap();
            for (entry, keep) in writes {
                self.apply(&dev, entry, keep.as_deref());
            }
            dev.sync_all().unwrap();
        }
        let mount = Mount::new(&snap.path(), self.fs, self.scratch.path("check"));
        let db = Db::open(mount.path("db"), self.options.clone()).unwrap();
        db.check_integrity().unwrap();
        let found = digest(&contents(&db));
        let at = self.digests.iter().rposition(|&d| d == found);
        assert!(
            at.is_some_and(|at| at >= acked),
            "{:?}: opened at commit {at:?}, but #{acked} was acknowledged",
            self.fs
        );
        drop(db);
        drop(mount);
        self.checks += 1;
    }

    /// At a flush: the writes since the one before may have landed in any
    /// part, but not out of order with a write that bypassed the cache.
    fn check_window(&mut self, window: &[&Entry], acked: usize) {
        if window.is_empty() {
            return;
        }
        for _ in 0..SUBSETS {
            let writes: Vec<_> = window
                .iter()
                .filter_map(|&e| {
                    let keep = match rand::random_range(0..3) {
                        _ if e.is(FUA) => None,
                        0 => return None,
                        1 => None,
                        _ => Some(torn(e)),
                    };
                    Some((e, keep))
                })
                .collect();
            self.check(&writes, acked);
        }
        let all: Vec<_> = window.iter().map(|&e| (e, None)).collect();
        self.check(&all, acked);
    }
}

/// Which sectors of `entry` a torn write keeps, whole atomic units at a time.
fn torn(entry: &Entry) -> Vec<bool> {
    let unit = |i| (entry.sector + i) >> ATOMIC_SECTORS.trailing_zeros();
    let first = unit(0);
    let kept: Vec<bool> = (first..=unit(entry.sectors - 1))
        .map(|_| rand::random())
        .collect();
    (0..entry.sectors)
        .map(|i| kept[usize::try_from(unit(i) - first).unwrap()])
        .collect()
}

#[test]
#[ignore = "needs root and device-mapper"]
fn every_power_cut_recovers() {
    let commits = std::env::var("TACHYON_POWER_COMMITS").map_or(150, |n| n.parse().unwrap());
    for fs in Fs::ALL {
        for durability in [Durability::Immediate, Durability::Eventual] {
            let options = Options {
                durability,
                ..options(random_protection())
            };
            let scratch = Scratch::new("power");
            let data = Loop::new(scratch.path("data"), DISK_BYTES);
            let log = Loop::new(scratch.path("log"), LOG_BYTES);
            let lw = Dm::new(&format!(
                "0 {} log-writes {} {}\n",
                DISK_BYTES.div_ceil(SECTOR),
                data.dev,
                log.dev
            ));
            fs.make(&lw.path());
            let mount = Mount::new(&lw.path(), fs, scratch.path("mnt"));
            super::run("sync", &["-f", mount.path("").to_str().unwrap()]);
            lw.message("mark fs");
            let digests = workload(&lw, &mount.path("db"), &options, commits);
            drop(mount);
            drop(lw);

            let origin = Loop::new(scratch.path("origin"), DISK_BYTES);
            let cow = Loop::new(scratch.path("cow"), DISK_BYTES);
            let (sector, entries) = read_log(&File::open(&log.file).unwrap());
            let mut replay = Replay {
                log: File::open(&log.file).unwrap(),
                sector,
                base: OpenOptions::new().write(true).open(&origin.file).unwrap(),
                origin: &origin,
                cow: &cow,
                fs,
                scratch: &scratch,
                options: &options,
                digests: &digests,
                checks: 0,
            };
            let (mut started, mut acked) = (false, 0);
            let mut window: Vec<&Entry> = Vec::new();
            for entry in &entries {
                if entry.is(MARK) {
                    // The kernel adds marks of its own, such as at the end.
                    if entry.mark == "fs" {
                        started = true;
                    } else if let Ok(n) = entry.mark.parse() {
                        acked = n;
                    }
                    continue;
                }
                if entry.is(FLUSH) {
                    if started {
                        replay.check_window(&window, acked);
                    }
                    for e in std::mem::take(&mut window) {
                        replay.apply(&replay.base, e, None);
                    }
                }
                // A flush comes before its own write, if any.
                if entry.sectors > 0 {
                    window.push(entry);
                }
            }
            replay.check_window(&window, acked);
            writeln!(
                std::io::stderr(),
                "{fs:?} {durability:?} {:?}: {} log entries, {} disks checked, {} commits",
                options.protection,
                entries.len(),
                replay.checks,
                digests.len() - 1
            )
            .unwrap();
        }
    }
}
