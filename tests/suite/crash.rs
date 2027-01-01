//! Power loss, where each unsynced write survives whole, torn, or not at all,
//! and storage that fails mid-commit. Recovery must yield a committed state
//! no older than the last durable one.

use std::{
    io,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::atomic::Ordering,
};

use tachyon_db::{
    Db, Durability, Error, Options, Protection,
    io::{IoBackend, Memory, PageWrite},
};

use crate::{
    common::{
        FIRST_DATA_PAGE, MIRROR_DISTANCE, Model, PAGE, TABLE, assert_whole, commit_random,
        contents, filled, is_first_copy, meta_slots, meta_txn, none_or_ecc, options, page,
        page_mut, pages, random_key, random_protection, random_txn, random_value, rot,
    },
    faulty::{Faulty, LostOnFailedSync, READ_TRIES},
};

const ROUNDS: usize = 60;

/// Each write is lost, kept, or torn into a random subset of sectors.
fn crash(mem: &Memory) -> Memory {
    let mut fate = 0;
    mem.crash(|sector| {
        if sector == 0 {
            fate = rand::random_range(0..3);
        }
        match fate {
            0 => false,
            1 => true,
            _ => rand::random_bool(0.5),
        }
    })
}

#[test]
fn recovers_a_committed_state() {
    // Both outcomes must occur, or the test is not exercising recovery.
    let (mut kept_latest, mut fell_back) = (false, false);
    for _ in 0..ROUNDS {
        let durability = if rand::random_bool(0.3) {
            Durability::Immediate
        } else {
            Durability::Eventual
        };
        let options = Options {
            durability,
            ..options(random_protection())
        };
        let mem = Memory::with_crash_simulation();
        let disk = Faulty::new(mem.clone());
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();

        let mut states = vec![Model::new()];
        let mut durable = 0;
        for _ in 0..rand::random_range(1..12) {
            let mut next = states.last().unwrap().clone();
            commit_random(&db, &mut next, rand::random_range(1..30));
            states.push(next);
            if durability == Durability::Immediate || rand::random_bool(0.2) {
                db.sync().unwrap();
                durable = states.len() - 1;
            }
        }

        // The crash can also catch a transaction open, or inside its commit.
        let mut open = None;
        if rand::random_bool(0.5) {
            let mut next = states.last().unwrap().clone();
            let tx = random_txn(&db, &mut next, rand::random_range(1..30));
            if rand::random() {
                open = Some(tx);
            } else {
                disk.fail_syncs_after(0);
                drop(tx.commit());
                states.push(next);
            }
        }

        let crashed = crash(&mem);
        drop((open, db));
        // The disk that lost power also rots: nothing durable may go with it.
        let mut image = crashed.to_bytes();
        if options.protection != Protection::None {
            rot(&mut image);
        }
        let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
        let recovered = contents(&db);
        assert!(
            states[durable..].contains(&recovered),
            "recovered {} entries; durable state was #{durable} of {}",
            recovered.len(),
            states.len() - 1
        );
        db.check_integrity().unwrap();
        if &recovered == states.last().unwrap() {
            kept_latest = true;
        } else {
            fell_back = true;
        }

        // The recovered database keeps working.
        let mut next = recovered;
        commit_random(&db, &mut next, 1);
        assert_eq!(contents(&db), next);
        db.check_integrity().unwrap();
    }
    assert!(kept_latest && fell_back);
}

/// A crash anywhere in creation opens as a new database, whatever the mode,
/// and whichever sectors of the unsynced writes made it.
#[test]
fn interrupted_creation_starts_over() {
    for _ in 0..ROUNDS {
        let options = options(random_protection());
        let mem = Memory::with_crash_simulation();
        let disk = Faulty::new(mem.clone());
        disk.fail_syncs_after(rand::random_range(0..4));
        drop(Db::open_with(disk, options.clone()));

        let db = Db::open_with(mem.crash(|_| rand::random()), options).unwrap();
        assert_eq!(db.recovery(), None);
        assert_eq!(contents(&db), Model::new());
        db.check_integrity().unwrap();
        let mut next = Model::new();
        commit_random(&db, &mut next, 1);
        assert_eq!(contents(&db), next);
    }
    // Lost data under a size the file system kept.
    let db = Db::open_with(Memory::from_bytes(vec![0; 512]), Options::default()).unwrap();
    assert_eq!(contents(&db), Model::new());
}

/// A file that lost its end or its start has lost data, so it's refused and
/// kept as it is, never taken for one that's still being created.
#[test]
fn a_damaged_file_is_never_started_over() {
    let options = Options {
        protection: none_or_ecc(),
        ..Options::default()
    };
    let page_size = options.page_size as usize;
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    db.write(|tx| {
        let mut table = tx.table::<u64, [u8]>(TABLE)?;
        (0..64u64).try_for_each(|key| table.insert(key, [7; 1500]).map(drop))
    })
    .unwrap();
    drop(db);

    let image = mem.to_bytes();
    let cut = image[..rand::random_range(512..2 * page_size)].to_vec();
    // Too few metas are left to tell the header from.
    let mut no_head = image.clone();
    no_head[..3 * page_size].fill(0);
    // Opened with larger pages, its data sits where their metas would, and its
    // lost start is all zeros, as an unfinished file's is.
    let larger = Options {
        page_size: 65536,
        ..options.clone()
    };
    let mut no_large_head = image;
    assert!(no_large_head.len() > 65536 && no_large_head.len() <= 5 * 65536);
    no_large_head[..65536].fill(0);
    for (image, options) in [
        (cut, &options),
        (no_head, &options),
        (no_large_head, &larger),
    ] {
        let disk = Memory::from_bytes(image.clone());
        match Db::open_with(disk.clone(), options.clone()) {
            Err(Error::Corruption(_)) => {}
            Err(_) if options.page_size == 65536 => {}
            opened => panic!("{opened:?}"),
        }
        assert_eq!(disk.to_bytes(), image);
    }
}

/// Opens `disk`, which can't read all of its newest commit, `model`: nothing is
/// given up, and writers wait until it reads. Returns whether any had to.
fn opens_unread(disk: &Faulty, options: &Options, model: &Model) -> bool {
    let db = Db::open_with(disk.clone(), options.clone()).unwrap();
    assert_eq!(db.recovery(), None);
    let refused = match db.begin_write().map(drop) {
        Err(Error::Io(_)) => true,
        // A page the commit replaced again, which nothing reads.
        written => {
            written.unwrap();
            false
        }
    };
    disk.bad_sectors(&[]);
    drop(db.begin_write().unwrap());
    assert_eq!(&contents(&db), model);
    refused
}

/// A page that can't be read never costs a commit. One meta page costs nothing,
/// as its slot has a second copy, and neither does any page with a mirror.
/// Otherwise a page of the newest commit makes writers wait until it reads, and
/// both copies of its meta slot fail the open.
#[test]
fn an_unreadable_page_never_costs_a_commit() {
    for protection in [none_or_ecc(), Protection::Mirror] {
        let options = Options {
            protection,
            ..Options::default()
        };
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options.clone()).unwrap();
        let mut model = Model::new();
        commit_random(&db, &mut model, 30);
        let before = mem.to_bytes();
        commit_random(&db, &mut model, 30);
        // Killed, so opening checks the newest commit.
        let after = mem.to_bytes();
        drop(db);

        let written: Vec<usize> = (FIRST_DATA_PAGE..pages(&after))
            .filter(|&p| before.get(p * PAGE..(p + 1) * PAGE) != Some(page(&after, p)))
            .collect();
        let mirrored = protection == Protection::Mirror;
        let unreadable = |pages: &[usize]| {
            let disk = Faulty::new(Memory::from_bytes(after.clone()));
            let offsets: Vec<_> = pages.iter().map(|&p| (p * PAGE) as u64).collect();
            disk.bad_sectors(&offsets);
            disk
        };
        let meta = rand::random_range(1..FIRST_DATA_PAGE);
        assert!(!opens_unread(&unreadable(&[meta]), &options, &model));
        let refused = written
            .iter()
            .filter(|&&p| opens_unread(&unreadable(&[p]), &options, &model));
        assert_eq!(refused.count() > 0, !mirrored);
        // Mirrored metas are spread over the file, so this is for the others.
        if !mirrored {
            let disk = unreadable(&meta_slots(&after)[0]);
            let refused = Db::open_with(disk.clone(), options.clone());
            assert!(matches!(refused, Err(Error::Io(_))), "{refused:?}");
            disk.bad_sectors(&[]);
            assert_whole(&Db::open_with(disk, options).unwrap(), model);
        }
    }
}

/// With one copy of a mirrored page torn and the other unreadable for now,
/// the newest commit isn't known to be lost, so writers wait and it's kept.
#[test]
fn an_unreadable_mirror_copy_never_costs_a_commit() {
    let options = options(Protection::Mirror);
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    commit_random(&db, &mut model, 30);
    let before = mem.to_bytes();
    commit_random(&db, &mut model, 30);
    // Killed, so opening checks the newest commit.
    let after = mem.to_bytes();
    drop(db);
    let written = (FIRST_DATA_PAGE..pages(&after))
        .filter(|&p| is_first_copy(p))
        .filter(|&p| before.get(p * PAGE..(p + 1) * PAGE) != Some(page(&after, p)));
    let mut refused = 0;
    for p in written {
        let mut image = after.clone();
        rand::fill(page_mut(&mut image, p));
        let disk = Faulty::new(Memory::from_bytes(image));
        disk.bad_sectors(&[((p + MIRROR_DISTANCE) * PAGE) as u64]);
        refused += usize::from(opens_unread(&disk, &options, &model));
        if refused == 5 {
            break;
        }
    }
    assert!(refused > 0);
}

/// As above, for the pages of the newest meta slot.
#[test]
fn an_unreadable_mirror_copy_of_a_meta_never_costs_a_commit() {
    // Unencrypted, to find the newest slot.
    let options = Options {
        protection: Protection::Mirror,
        ..Options::default()
    };
    let (mem, model) = filled(&options);
    let mut image = mem.to_bytes();
    let newest = meta_slots(&image)[0];
    for p in newest {
        rand::fill(page_mut(&mut image, p));
    }
    let disk = Faulty::new(Memory::from_bytes(image));
    disk.bad_sectors(&newest.map(|p| ((p + MIRROR_DISTANCE) * PAGE) as u64));
    let refused = Db::open_with(disk.clone(), options.clone());
    assert!(matches!(refused, Err(Error::Io(_))), "{refused:?}");
    disk.bad_sectors(&[]);
    assert_whole(&Db::open_with(disk, options).unwrap(), model);
}

/// Read errors that pass cost nothing, wherever in the open they fall. Past
/// the retries, a report must name a commit that was really lost.
#[test]
fn passing_read_errors_lose_no_commit() {
    let options = options(none_or_ecc());
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    commit_random(&db, &mut model, 30);
    commit_random(&db, &mut model, 30);
    drop(db);
    for after in 0..30 {
        let disk = Faulty::new(mem.clone());
        disk.fail_reads(after, 2);
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        assert_eq!(db.recovery(), None);
        assert_eq!(contents(&db), model);
        drop(db);

        disk.fail_reads(after, READ_TRIES);
        if let Some(report) = Db::open_with(disk, options.clone())
            .ok()
            .and_then(|db| db.recovery().cloned())
        {
            assert_ne!(report.discarded_txn, Some(report.restored_txn));
        }
    }
}

/// A commit lost after it was durable falls back on the one before, even
/// once a kill cut the next commit short: none writes over what either meta
/// slot still needs.
#[test]
fn a_lost_commit_and_a_kill_keep_the_one_before() {
    let options = options(none_or_ecc());
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    commit_random(&db, &mut model, 60);
    let older = model.clone();
    let durable = mem.to_bytes();
    commit_random(&db, &mut model, 60);
    let lost = mem.to_bytes();
    commit_random(&db, &mut model, 60);
    let mut image = mem.to_bytes();
    drop(db);

    let metas = PAGE..FIRST_DATA_PAGE * PAGE;
    image[metas.clone()].copy_from_slice(&lost[metas]);
    for p in FIRST_DATA_PAGE..pages(&lost) {
        if durable.get(p * PAGE..(p + 1) * PAGE) != Some(page(&lost, p)) {
            rand::fill(page_mut(&mut image, p));
        }
    }
    let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
    let report = db.recovery().unwrap();
    assert_eq!(report.discarded_txn, Some(report.restored_txn + 1));
    assert_eq!(contents(&db), older);
    db.check_integrity().unwrap();
    let mut next = older;
    commit_random(&db, &mut next, 60);
    assert_eq!(contents(&db), next);
}

/// A page of the last durable commit lost, next to a commit a kill cut short,
/// only fails the reads that reach it: the file still opens.
#[test]
fn a_torn_commit_and_a_lost_page_leave_a_file_openable() {
    let options = options(none_or_ecc());
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    commit_random(&db, &mut model, 30);
    let before = mem.to_bytes();
    commit_random(&db, &mut model, 5);
    let durable = mem.to_bytes();
    commit_random(&db, &mut model, 30);
    let mut torn = mem.to_bytes();
    drop(db);

    let written = |from: &[u8], to: &[u8]| -> Vec<usize> {
        (FIRST_DATA_PAGE..pages(to))
            .filter(|&p| from.get(p * PAGE..(p + 1) * PAGE) != Some(page(to, p)))
            .collect()
    };
    for p in written(&durable, &torn.clone()) {
        page_mut(&mut torn, p).fill(0xA5);
    }
    for p in written(&before, &durable) {
        let mut lost = torn.clone();
        page_mut(&mut lost, p).fill(0xA5);
        let db = Db::open_with(Memory::from_bytes(lost), options.clone()).unwrap();
        assert!(db.recovery().is_some());
    }
}

/// The same with the commit before it lost to the crash: nothing is left to fall
/// back on, so the last one opens with what it has, says so, and goes on.
#[test]
fn a_lost_page_and_a_lost_slot_leave_a_file_openable() {
    let options = options(none_or_ecc());
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    commit_random(&db, &mut model, 30);
    let before = mem.to_bytes();
    commit_random(&db, &mut model, 30);
    let image = mem.to_bytes();
    drop(db);
    for p in FIRST_DATA_PAGE..pages(&image) {
        if before.get(p * PAGE..(p + 1) * PAGE) == Some(page(&image, p)) {
            continue;
        }
        let mut lost = image.clone();
        let [_, [older, copy]] = meta_slots(&image);
        for p in [p, older, copy] {
            rand::fill(page_mut(&mut lost, p));
        }
        let mem = Memory::from_bytes(lost);
        let db = Db::open_with(mem.clone(), options.clone()).unwrap();
        assert_eq!(db.recovery().unwrap().discarded_txn, None);
        let insert = |tx: &tachyon_db::WriteTxn| tx.table::<u8, u8>("new")?.insert(1, 1);
        // Only the catalog's own page stops new tables.
        if db.begin_read().list_tables().is_ok() {
            db.write(insert).unwrap();
            drop(db);
            let db = Db::open_with(mem, options.clone()).unwrap();
            assert_eq!(
                db.read(|rx| rx.table::<u8, u8>("new")?.get(1)).unwrap(),
                Some(1)
            );
        }
    }
}

/// A power cut during an open can ruin all it was writing, in the middle of
/// sectors too, which never leaves a file without a commit to open. After a
/// clean close or with a mirror, that's the last one.
#[test]
fn a_power_cut_while_opening_ruins_no_file() {
    for _ in 0..ROUNDS {
        let options = options(random_protection());
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options.clone()).unwrap();
        let mut model = Model::new();
        commit_random(&db, &mut model, 30);
        let older = model.clone();
        commit_random(&db, &mut model, 30);
        let killed = mem.to_bytes();
        drop(db);
        let clean = rand::random();
        let image = if clean { mem.to_bytes() } else { killed };
        for syncs in 0..3 {
            let disk = Faulty::new(Memory::from_bytes(image.clone()));
            disk.fail_syncs_after(syncs);
            drop(Db::open_with(disk.clone(), options.clone()));
            let db = Db::open_with(Memory::from_bytes(disk.ruined()), options.clone()).unwrap();
            let opened = contents(&db);
            let whole = clean || options.protection == Protection::Mirror;
            assert!(opened == model || !whole && opened == older);
            db.check_integrity().unwrap();
        }
    }
}

/// Storage that can't be written still opens for reading, and the same handle
/// writes once it can be.
#[test]
fn unwritable_storage_opens_for_reading() {
    for fault in [Fault::Full, Fault::FailedSync] {
        let options = options(random_protection());
        let (mem, mut model) = filled(&options);
        let disk = Faulty::new(mem.clone());
        match fault {
            Fault::Full => disk.full(true),
            _ => disk.fail_syncs_after(0),
        }
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        assert_eq!(contents(&db), model);
        assert!(matches!(db.begin_write(), Err(Error::Io(_))), "{fault:?}");
        assert_eq!(contents(&db), model);
        disk.full(false);
        disk.fail_syncs_after(u64::MAX);
        commit_random(&db, &mut model, 30);
        drop(db);
        assert_whole(&Db::open_with(mem, options).unwrap(), model);
    }
}

/// A crash can land one copy of a meta slot and not the other. Opening puts
/// one commit on both copies of each slot, so the stale one can't be fallen
/// back on once commits have reused its pages.
#[test]
fn opening_settles_both_copies_of_each_meta_slot() {
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), Options::default()).unwrap();
    let mut model = Model::new();
    for _ in 0..3 {
        commit_random(&db, &mut model, 30);
    }
    drop(db);
    let before = mem.to_bytes();
    let db = Db::open_with(mem.clone(), Options::default()).unwrap();
    commit_random(&db, &mut model, 1);
    let mut image = mem.to_bytes();
    drop(db);

    let missed = meta_slots(&image)[0][rand::random_range(0..2)];
    page_mut(&mut image, missed).copy_from_slice(page(&before, missed));
    let disk = Memory::from_bytes(image);
    let db = Db::open_with(disk.clone(), Options::default()).unwrap();
    assert_eq!(contents(&db), model);
    // Before a clean close, which would rewrite the opened slot anyway.
    let image = disk.to_bytes();
    assert_eq!(meta_txn(&image, 1), meta_txn(&image, 3));
    assert_eq!(meta_txn(&image, 2), meta_txn(&image, 4));
}

/// Opens `image` with each meta slot in turn ruined, in every copy.
fn open_each_slot(image: &[u8], options: &Options) -> [Db; 2] {
    [[1, 3], [2, 4]].map(|slot| {
        let mut image = image.to_vec();
        for p in slot {
            page_mut(&mut image, p).fill(0xA5);
            if options.protection == Protection::Mirror {
                page_mut(&mut image, p | MIRROR_DISTANCE).fill(0xA5);
            }
        }
        Db::open_with(Memory::from_bytes(image), options.clone()).unwrap()
    })
}

/// The catch in giving back the tail: a cut must leave what either meta slot
/// reaches, so losing the newest slot right after any commit opens the older.
#[test]
fn a_trimmed_file_opens_from_either_slot() {
    let options = options(random_protection());
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let blob = crate::common::bytes(3 << 20);
    let mut largest = 0;
    let mut states = vec![contents(&db)];
    for round in 0..24_u32 {
        db.write(|tx| {
            let mut table = tx.table::<str, [u8]>(TABLE)?;
            // Filling and draining the file moves its end both ways.
            if round & 7 < 4 {
                table.insert(round.to_string().as_str(), &blob).map(drop)
            } else {
                table.pop_last().map(drop)
            }
        })
        .unwrap();
        states.push(contents(&db));
        let image = mem.to_bytes();
        largest = largest.max(image.len());
        for db in open_each_slot(&image, &options) {
            assert!(states[states.len() - 2..].contains(&contents(&db)));
            db.check_integrity().unwrap();
        }
    }
    assert!(mem.to_bytes().len() < largest, "the file never shrank");
}

/// A crash anywhere in a clean close keeps the commit and reports nothing, and
/// a close that finishes spends no fallback: the commit before stays openable.
#[test]
fn a_clean_close_loses_nothing() {
    // Closing syncs once per meta copy it writes.
    for syncs in 0..=2 {
        let options = options(none_or_ecc());
        let mem = Memory::with_crash_simulation();
        let disk = Faulty::new(mem.clone());
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        let mut states = vec![Model::new()];
        for _ in 0..2 {
            let mut next = states.last().unwrap().clone();
            commit_random(&db, &mut next, 1);
            states.push(next);
        }
        disk.fail_syncs_after(syncs);
        drop(db);
        let crashed = mem.crash(|_| rand::random()).to_bytes();
        let db = Db::open_with(Memory::from_bytes(crashed.clone()), options.clone()).unwrap();
        assert_eq!(db.recovery(), None);
        assert_eq!(&contents(&db), states.last().unwrap());
        db.check_integrity().unwrap();
        if syncs == 2 {
            let opened = open_each_slot(&crashed, &options).map(|db| contents(&db));
            assert!(opened.contains(&states[1]) && opened.contains(&states[2]));
        }
    }
}

/// A close whose sync failed leaves the kernel's cache ahead of the disk. A
/// power loss while the next open settles that keeps the commit.
#[test]
fn reopening_after_a_failed_close_keeps_the_commit() {
    for _ in 0..ROUNDS {
        let options = options(random_protection());
        let disk = LostOnFailedSync::default();
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        let mut model = Model::new();
        for _ in 0..2 {
            commit_random(&db, &mut model, 1);
        }
        disk.fail_next_sync.store(true, Ordering::Relaxed);
        drop(db);

        for lost in [&disk.fail_next_sync, &disk.forget_lost, &disk.tear_lost] {
            lost.store(true, Ordering::Relaxed);
        }
        drop(Db::open_with(disk.clone(), options.clone()).unwrap());
        let rebooted = Memory::from_bytes(disk.durable.to_bytes());
        let db = Db::open_with(rebooted, options).unwrap();
        assert_eq!(contents(&db), model);
    }
}

/// The newest meta slot lost to zeros is reported. Its commit can't come back
/// later either, once a commit has reused its pages but crashed before its own
/// meta landed: that commit was durable, so nothing would check it.
#[test]
fn a_lost_meta_slot_is_reported_and_stays_lost() {
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), Options::default()).unwrap();
    let mut model = Model::new();
    commit_random(&db, &mut model, 30);
    let older = model.clone();
    commit_random(&db, &mut model, 30);
    drop(db);

    let mut image = mem.to_bytes();
    let [newest, other] = meta_slots(&image);
    let restored = meta_txn(&image, other[0]);
    for p in newest {
        page_mut(&mut image, p).fill(0);
    }
    let disk = Memory::from_bytes(image);
    let db = Db::open_with(disk.clone(), Options::default()).unwrap();
    let report = db.recovery().unwrap();
    assert_eq!(
        (report.restored_txn, report.discarded_txn),
        (restored, None)
    );
    assert_eq!(contents(&db), older);

    let metas = PAGE..FIRST_DATA_PAGE * PAGE;
    let settled = disk.to_bytes()[metas.clone()].to_vec();
    commit_random(&db, &mut older.clone(), 30);
    let mut crashed = disk.to_bytes();
    crashed[metas].copy_from_slice(&settled);
    drop(db);
    let db = Db::open_with(Memory::from_bytes(crashed), Options::default()).unwrap();
    assert_eq!(contents(&db), older);
    db.check_integrity().unwrap();
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    Full,
    FailedSync,
    Panic,
}

/// A commit cut short by a full disk, a failed sync or a panic leaves memory
/// out of step with the disk. The next writer recovers from the disk as a
/// reopen would, failing while the storage does, and then carries on.
#[test]
fn a_failed_commit_recovers_in_place() {
    for fault in [Fault::Full, Fault::FailedSync, Fault::Panic] {
        let options = options(none_or_ecc());
        let mem = Memory::new();
        let disk = Faulty::new(mem.clone());
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        let mut model = Model::new();
        commit_random(&db, &mut model, 30);

        let mut next = model.clone();
        let tx = random_txn(&db, &mut next, 30);
        let waiter = {
            let db = db.clone();
            // It may start before the sync fails, but then can't commit.
            std::thread::spawn(move || db.begin_write()?.commit())
        };
        match fault {
            Fault::Full => {
                disk.full(true);
                let full = tx.commit().unwrap_err();
                assert!(matches!(full, Error::Io(e) if e.kind() == io::ErrorKind::StorageFull));
            }
            Fault::FailedSync => {
                disk.fail_syncs_after(0);
                tx.commit().unwrap_err();
            }
            Fault::Panic => {
                disk.panic_on_write(true);
                assert!(catch_unwind(AssertUnwindSafe(|| tx.commit())).is_err());
                disk.panic_on_write(false);
            }
        }
        if !matches!(fault, Fault::Panic) {
            waiter.join().unwrap().unwrap_err();
            assert!(matches!(db.begin_write(), Err(Error::Io(_))), "{fault:?}");
            disk.full(false);
            disk.fail_syncs_after(u64::MAX);
        }

        // Readers see what landed once a writer has recovered.
        drop(db.begin_write().unwrap());
        let mut acked = contents(&db);
        assert!(acked == model || acked == next, "{fault:?}");
        commit_random(&db, &mut acked, 30);
        db.check_integrity().unwrap();
        drop(db);
        let db = Db::open_with(mem, options).unwrap();
        assert_eq!(contents(&db), acked, "{fault:?}");
    }
}

/// After a failed sync, the lost commit reads back from the kernel's cache, to
/// a reopen with no reboot in between and to the handle itself. Commits built
/// on it must still survive the power loss that drops that cache.
#[test]
fn a_failed_sync_is_never_trusted() {
    for protection in [Protection::None, Protection::Ecc, Protection::Mirror] {
        let options = options(protection);
        let disk = LostOnFailedSync::default();
        let mut db = Db::open_with(disk.clone(), options.clone()).unwrap();
        let mut scratch = Model::new();
        for _ in 0..rand::random_range(1..5) {
            commit_random(&db, &mut scratch, rand::random_range(1..30));
        }
        disk.fail_next_sync.store(true, Ordering::Relaxed);
        random_txn(&db, &mut scratch, 30).commit().unwrap_err();
        if rand::random() {
            drop(db);
            db = Db::open_with(disk.clone(), options.clone()).unwrap();
        }

        drop(db.begin_write().unwrap());
        let mut acked = contents(&db);
        for _ in 0..3 {
            commit_random(&db, &mut acked, 1);
        }
        drop(db);

        let rebooted = Memory::from_bytes(disk.durable.to_bytes());
        let db = Db::open_with(rebooted, options).unwrap();
        assert_eq!(contents(&db), acked, "{protection:?}");
        db.check_integrity().unwrap();
    }
}

/// A failed sync can leave a commit's meta on disk without all its pages,
/// while this process still caches them. Recovery must check the disk, or it
/// builds on a commit a reopen can't read.
#[test]
fn recovery_reads_past_the_node_cache() {
    for _ in 0..32 {
        let options = Options {
            durability: Durability::Eventual,
            ..options(random_protection())
        };
        let disk = LostOnFailedSync::default();
        disk.forget_lost.store(true, Ordering::Relaxed);
        disk.tear_lost.store(true, Ordering::Relaxed);
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        let mut model = Model::new();
        commit_random(&db, &mut model, 30);
        db.sync().unwrap();
        commit_random(&db, &mut model, 30);
        disk.fail_next_sync.store(true, Ordering::Relaxed);
        db.sync().unwrap_err();

        drop(db.begin_write().unwrap());
        db.check_integrity().unwrap();
        let recovered = contents(&db);
        drop(db);
        let db = Db::open_with(disk, options).unwrap();
        assert_eq!(contents(&db), recovered);
    }
}

/// A failed sync whose writes the kernel drops costs the commits since the
/// last good one, which readers may have seen. Their pages are free once
/// rolled back, so writing resumes only after those readers end.
#[test]
fn commits_lost_to_a_failed_sync_wait_for_their_readers() {
    let options = Options {
        durability: Durability::Eventual,
        ..options(random_protection())
    };
    let disk = LostOnFailedSync::default();
    disk.forget_lost.store(true, Ordering::Relaxed);
    let db = Db::open_with(disk.clone(), options.clone()).unwrap();
    let mut durable = Model::new();
    commit_random(&db, &mut durable, 30);
    db.sync().unwrap();
    commit_random(&db, &mut durable.clone(), 30);
    let reader = db.begin_read();

    disk.fail_next_sync.store(true, Ordering::Relaxed);
    db.sync().unwrap_err();
    assert!(matches!(db.begin_write(), Err(Error::Poisoned)));
    // Staging takes pages from the allocator recovery rebuilt, which can be
    // the reader's.
    assert!(matches!(db.stage().unwrap().finish(), Err(Error::Poisoned)));
    assert_eq!(contents(&db), durable);
    drop(reader);
    let mut acked = durable;
    commit_random(&db, &mut acked, 30);
    db.sync().unwrap();
    drop(db);
    let rebooted = Memory::from_bytes(disk.durable.to_bytes());
    let db = Db::open_with(rebooted, options).unwrap();
    assert_eq!(contents(&db), acked);
    db.check_integrity().unwrap();
}

/// Commits that compact a file move live pages, so a power cut amid them must
/// still recover a committed state, which keeps working and compacting.
#[test]
fn compaction_survives_a_crash() {
    for _ in 0..4 {
        let options = options(random_protection());
        let mem = Memory::with_crash_simulation();
        let disk = Faulty::new(mem.clone());
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        let mut model = Model::new();
        db.write(|tx| {
            let mut table = tx.table::<str, [u8]>(TABLE)?;
            for _ in 0..2000 {
                let (key, value) = (random_key(), random_value());
                table.insert(&key, &value)?;
                model.insert(key, value);
            }
            Ok(())
        })
        .unwrap();
        db.write(|tx| {
            let mut table = tx.table::<str, [u8]>(TABLE)?;
            let gone: Vec<String> = model
                .keys()
                .filter(|_| rand::random_bool(0.9))
                .cloned()
                .collect();
            for key in gone {
                table.remove(&key)?;
                model.remove(&key);
            }
            Ok(())
        })
        .unwrap();

        // Enough is unused that the commits below compact.
        let usage = db.stats().unwrap();
        assert!(usage.free_bytes >= usage.file_bytes >> 3 && usage.free_bytes > 1 << 20);
        let mut states = vec![model];
        for _ in 0..rand::random_range(1..20) {
            let mut next = states.last().unwrap().clone();
            commit_random(&db, &mut next, 1);
            states.push(next);
        }
        let mut next = states.last().unwrap().clone();
        let tx = random_txn(&db, &mut next, 1);
        disk.fail_syncs_after(0);
        drop(tx.commit());
        let durable = states.len() - 1;
        states.push(next);

        let crashed = mem.crash(|_| rand::random());
        drop(db);
        let db = Db::open_with(crashed, options).unwrap();
        let recovered = contents(&db);
        assert!(states[durable..].contains(&recovered));
        db.check_integrity().unwrap();
        db.compact().unwrap();
        assert_eq!(contents(&db), recovered);
        db.check_integrity().unwrap();
    }
}

/// Every table's rows, by table.
type Tables = std::collections::BTreeMap<String, Model>;

fn all_tables(rx: &tachyon_db::ReadTxn) -> Tables {
    let names = rx.list_tables().unwrap();
    names
        .into_iter()
        .map(|name| {
            let table = rx.table::<str, [u8]>(&name).unwrap();
            let rows = table.iter().collect::<Result<_, _>>().unwrap();
            (name, rows)
        })
        .collect()
}

/// Commits random changes across a few tables, deleting some outright.
fn commit_tables(db: &Db, tables: &mut Tables) {
    let tx = db.begin_write().unwrap();
    for _ in 0..rand::random_range(1..40) {
        let name = ["a", "b", "c"][rand::random_range(0..3)];
        if rand::random_bool(0.03) {
            assert_eq!(
                tx.delete_table(name).unwrap(),
                tables.remove(name).is_some()
            );
            continue;
        }
        let (mut table, key) = (tx.table::<str, [u8]>(name).unwrap(), random_key());
        let rows = tables.entry(name.to_owned()).or_default();
        if rand::random_bool(0.7) {
            let value = random_value();
            table.insert(&key, &value).unwrap();
            rows.insert(key, value);
        } else {
            assert_eq!(table.remove(&key).unwrap(), rows.remove(&key).is_some());
        }
    }
    tx.commit().unwrap();
}

/// Crash after crash, some during the open that recovers from the last, with
/// either durability, compaction, held readers and deleted tables in between.
/// Each recovery keeps a state no older than the last durable one, and what
/// only the syncs left must open from either meta slot alone.
#[test]
fn every_crash_in_a_series_recovers() {
    for _ in 0..12 {
        let mut options = options(random_protection());
        let mut mem = Memory::with_crash_simulation();
        let (mut history, mut durable) = (vec![Tables::new()], 0);
        for _ in 0..rand::random_range(1..6) {
            options.durability = if rand::random() {
                Durability::Immediate
            } else {
                Durability::Eventual
            };
            if rand::random_bool(0.2) {
                let disk = Faulty::new(mem.clone());
                disk.fail_syncs_after(rand::random_range(0..2));
                drop(Db::open_with(disk, options.clone()));
                mem = crash(&mem);
            }
            let db = Db::open_with(mem.clone(), options.clone()).unwrap();
            let mut tables = all_tables(&db.begin_read());
            assert!(history[durable..].contains(&tables));
            db.check_integrity().unwrap();
            // Opening makes what it opened durable.
            history.push(tables.clone());
            durable = history.len() - 1;

            let mut readers = Vec::new();
            for _ in 0..rand::random_range(0..30) {
                match rand::random_range(0..10) {
                    0..7 => {
                        commit_tables(&db, &mut tables);
                        history.push(tables.clone());
                        if options.durability == Durability::Immediate {
                            durable = history.len() - 1;
                        }
                    }
                    7 => {
                        db.sync().unwrap();
                        durable = history.len() - 1;
                    }
                    8 => {
                        db.compact().unwrap();
                        durable = history.len() - 1;
                    }
                    _ => readers.push((db.begin_read(), tables.clone())),
                }
                for (rx, seen) in &readers {
                    assert_eq!(&all_tables(rx), seen);
                }
            }

            let synced = mem.crash(|_| false).to_bytes();
            for db in open_each_slot(&synced, &options) {
                assert!(history.contains(&all_tables(&db.begin_read())));
                db.check_integrity().unwrap();
            }
            let crashed = crash(&mem);
            drop((readers, db));
            mem = crashed;
        }
        let db = Db::open_with(mem, options).unwrap();
        assert!(history[durable..].contains(&all_tables(&db.begin_read())));
        db.check_integrity().unwrap();
    }
}

/// Storage that loses a synced commit's pages makes recovering from a later
/// failed commit fall back past it. That fails writing instead of going on
/// quietly, and leaves the loss for the next open to report.
#[test]
fn in_place_recovery_never_drops_a_synced_commit() {
    let options = Options {
        durability: Durability::Immediate,
        ..options(Protection::None)
    };
    let mem = Memory::new();
    let disk = Faulty::new(mem.clone());
    let db = Db::open_with(disk.clone(), options.clone()).unwrap();
    let mut kept = Model::new();
    commit_random(&db, &mut kept, 30);
    let before = mem.to_bytes();
    let insert = |db: &Db| db.write(|tx| tx.table::<str, [u8]>(TABLE)?.insert("new", &[1][..]));
    insert(&db).unwrap();
    let after = mem.to_bytes();
    for p in FIRST_DATA_PAGE..pages(&after) {
        if p >= pages(&before) || page(&after, p) != page(&before, p) {
            let mut rotten = page(&after, p).to_vec();
            rot(&mut rotten);
            let offset = u64::try_from(p * PAGE).unwrap();
            mem.write_batch(vec![PageWrite {
                offset,
                data: rotten,
            }])
            .unwrap();
        }
    }

    disk.full(true);
    insert(&db).unwrap_err();
    disk.full(false);
    assert!(matches!(db.begin_write(), Err(Error::Corruption(_))));
    drop(db);
    let db = Db::open_with(disk, options).unwrap();
    assert!(db.recovery().is_some());
    assert_eq!(contents(&db), kept);
}
