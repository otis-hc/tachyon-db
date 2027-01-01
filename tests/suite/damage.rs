//! A disk that rots: damage up to each mode's limit, on every page of the file,
//! must cost nothing at all, and later commits must carry on.

use tachyon_db::{BackupMode, Db, Error, Options, Protection, io::Memory};

use crate::{
    common::{
        FIRST_DATA_PAGE, MIRROR_DISTANCE, Model, PAGE, TABLE, assert_whole, bytes, commit_random,
        contents, filled, is_first_copy, none_or_ecc, options, page, page_mut, pages,
        plain_and_each_provider, rot,
    },
    faulty::Faulty,
};

/// Every random round fills a new file, which is what takes the time.
const ROUNDS: usize = 4;

/// The bytes from before one more commit.
fn committed_again(mem: &Memory, options: &Options, model: &mut Model) -> Vec<u8> {
    let before = mem.to_bytes();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    commit_random(&db, model, 40);
    before
}

/// Pages that are first copies, past the header.
fn first_copies(image: &[u8]) -> Vec<usize> {
    (1..pages(image)).filter(|&p| is_first_copy(p)).collect()
}

/// Puts what `history` last had there, if anything else, over each second copy
/// in `image`, as lost writes do. Returns the pages.
fn lose_second_writes(image: &mut [u8], history: &[Vec<u8>]) -> Vec<usize> {
    let mut stale = first_copies(image);
    stale.retain(|p| {
        let copy = (p + MIRROR_DISTANCE) * PAGE..(p + MIRROR_DISTANCE + 1) * PAGE;
        let Some(held) = image.get_mut(copy.clone()) else {
            return false;
        };
        let older = history.iter().rev().filter_map(|old| old.get(copy.clone()));
        let written = |old: &&[u8]| **old != *held && old.iter().any(|&b| b != 0);
        older
            .into_iter()
            .find(written)
            .map(|old| held.copy_from_slice(old))
            .is_some()
    });
    stale
}

/// Every page can rot at once, and the repairs reach the disk, so the same
/// damage can't add up across opens.
#[test]
fn rot_is_repaired_and_does_not_add_up() {
    for protection in [Protection::Ecc, Protection::Mirror] {
        let options = options(protection);
        let (mem, mut model) = filled(&options);
        let mut image = mem.to_bytes();
        for _ in 0..ROUNDS {
            rot(&mut image);
            let disk = Memory::from_bytes(image);
            let db = Db::open_with(disk.clone(), options.clone()).unwrap();
            model = assert_whole(&db, model);
            assert!(db.stats().unwrap().repaired_pages > 0);
            drop(db);
            image = disk.to_bytes();
        }
    }
}

/// Either copy of a page can go entirely, and the other brings it back. Once
/// `check_integrity` has restored them all, losing every first copy costs
/// nothing either.
#[test]
fn a_mirror_survives_whole_lost_pages() {
    for _ in 0..ROUNDS {
        let options = options(Protection::Mirror);
        let (mem, model) = filled(&options);
        let mut image = mem.to_bytes();
        let count = pages(&image);
        for p in (0..count).filter(|&p| is_first_copy(p) && rand::random()) {
            let lost = p + if rand::random() { 0 } else { MIRROR_DISTANCE };
            if lost < count {
                rand::fill(page_mut(&mut image, lost));
            }
        }
        let disk = Memory::from_bytes(image);
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        let model = assert_whole(&db, model);
        drop(db);

        let mut image = disk.to_bytes();
        for p in (1..pages(&image)).filter(|&p| is_first_copy(p)) {
            rand::fill(page_mut(&mut image, p));
        }
        let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
        assert_whole(&db, model);
    }
}

/// All of page 0 can go, the only place a file's salt was, at any page size.
/// Each of it and its spare restores the other.
#[test]
fn a_mirror_survives_losing_its_head() {
    for _ in 0..ROUNDS {
        let mut options = options(Protection::Mirror);
        options.page_size = 4096 << rand::random_range(0..5);
        let (mem, model) = filled(&options);
        let healthy = mem.to_bytes();
        let spare = MIRROR_DISTANCE * options.page_size as usize;
        for lost in [0, spare] {
            let mut image = healthy.clone();
            rand::fill(&mut image[lost..lost + PAGE]);
            let disk = Memory::from_bytes(image);
            let db = Db::open_with(disk.clone(), options.clone()).unwrap();
            assert_eq!(db.stats().unwrap().repaired_pages, 1);
            assert_whole(&db, model.clone());
            drop(db);
            assert_eq!(
                disk.to_bytes()[lost..lost + PAGE],
                healthy[lost..lost + PAGE]
            );
        }
    }
}

/// A plain file's metas tell what its header said, so it can lose page 0 whole,
/// at any page size, even with the spare a mirror has, and opening restores it.
#[test]
fn a_plain_file_survives_losing_its_head() {
    for protection in [Protection::None, Protection::Ecc, Protection::Mirror] {
        let options = Options {
            protection,
            page_size: 4096 << rand::random_range(0..5),
            ..Options::default()
        };
        let (mem, model) = filled(&options);
        let healthy = mem.to_bytes();
        let mut image = healthy.clone();
        rand::fill(&mut image[..PAGE]);
        if protection == Protection::Mirror {
            let spare = MIRROR_DISTANCE * options.page_size as usize;
            rand::fill(&mut image[spare..spare + PAGE]);
        }
        let disk = Memory::from_bytes(image);
        // Whatever the options say, the file decides.
        let db = Db::open_with(disk.clone(), Options::default()).unwrap();
        assert_eq!(contents(&db), model);
        db.check_integrity().unwrap();
        drop(db);
        assert!(disk.to_bytes() == healthy);
        assert_whole(&Db::open_with(disk, options).unwrap(), model);
    }
}

/// Flips in every copy of the header cost nothing, encrypted or not, as does
/// losing all but one copy, and the open puts the head back. Without parity
/// the flips would read as a wrong key.
#[test]
fn a_header_repairs_itself() {
    for encryption in plain_and_each_provider() {
        let options = Options {
            protection: none_or_ecc(),
            encryption,
            ..Options::default()
        };
        let (mem, model) = filled(&options);
        let healthy = mem.to_bytes();
        let survivor = rand::random_range(0..4);
        for flips_only in [true, false] {
            let mut image = healthy.clone();
            for copy in 0..4 {
                let header = &mut image[copy * 1024..];
                if flips_only {
                    // Within what a copy holds, as flips past it change nothing.
                    for at in rand::seq::index::sample(&mut rand::rng(), 73, 16) {
                        header[at] ^= 1 << rand::random_range(0..8);
                    }
                } else if copy != survivor {
                    rand::fill(&mut header[..255]);
                }
            }
            let disk = Memory::from_bytes(image);
            let db = Db::open_with(disk.clone(), options.clone()).unwrap();
            assert_eq!(db.recovery(), None);
            assert_eq!(contents(&db), model);
            drop(db);
            assert_eq!(page(&disk.to_bytes(), 0), page(&healthy, 0));
        }
    }
}

/// A sound block that isn't the one committed, as a misdirected write leaves at
/// both ends, reads as damage that the second copy repairs, though that of a
/// page next to it is ruined.
#[test]
fn a_mirror_replaces_misplaced_and_stale_blocks() {
    for _ in 0..ROUNDS {
        let options = options(Protection::Mirror);
        let (mem, mut model) = filled(&options);
        let before = committed_again(&mem, &options, &mut model);
        let mut image = mem.to_bytes();
        let first_copies = first_copies(&image);
        let pick = || first_copies[rand::random_range(0..first_copies.len())];
        let (source, target) = (pick(), pick());
        image.copy_within(source * PAGE..(source + 1) * PAGE, target * PAGE);
        for p in first_copies.into_iter().filter(|&p| p != target) {
            let stale = before.get(p * PAGE..(p + 1) * PAGE);
            if let Some(stale) = stale.filter(|_| rand::random()) {
                page_mut(&mut image, p).copy_from_slice(stale);
            } else if rand::random() && p + MIRROR_DISTANCE < pages(&image) {
                rand::fill(page_mut(&mut image, p + MIRROR_DISTANCE));
            }
        }
        let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
        assert_whole(&db, model);
    }
}

/// A read error that passes doesn't let a second copy that a lost write left
/// behind replace the first, the only right one.
#[test]
fn a_passing_read_error_never_costs_the_right_copy() {
    let options = options(Protection::Mirror);
    let (mem, mut model) = filled(&options);
    let before = committed_again(&mem, &options, &mut model);
    let mut image = mem.to_bytes();
    lose_second_writes(&mut image, &[before]);
    for after in 0..30 {
        let disk = Faulty::new(Memory::from_bytes(image.clone()));
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        disk.fail_reads(after, 1);
        assert_eq!(contents(&db), model);
        disk.fail_reads(after, 1);
        db.check_integrity().unwrap();
        assert_eq!(contents(&db), model);
    }
}

/// Nor does an error that stays: the read fails until the first copy reads.
#[test]
fn an_unreadable_right_copy_is_never_replaced_by_a_stale_one() {
    let options = options(Protection::Mirror);
    let (mem, mut model) = filled(&options);
    let history = [(); 4].map(|()| committed_again(&mem, &options, &mut model));
    let mut image = mem.to_bytes();
    let mut stale = lose_second_writes(&mut image, &history);
    stale.retain(|&p| p >= FIRST_DATA_PAGE);
    let mut refused = 0;
    for p in stale {
        let disk = Faulty::new(Memory::from_bytes(image.clone()));
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        disk.bad_sectors(&[(p * PAGE) as u64]);
        match db.check_integrity() {
            Err(Error::Io(_)) => refused += 1,
            // A free page, which nothing reads.
            checked => checked.unwrap(),
        }
        disk.bad_sectors(&[]);
        db.check_integrity().unwrap();
        assert_eq!(contents(&db), model);
        if refused == 5 {
            break;
        }
    }
    assert!(refused > 0);
}

/// An unreadable page is replaced by its second copy alone: those of the pages
/// read with it, as the pages of a large value are, may be stale.
#[test]
fn replacing_an_unreadable_copy_leaves_its_neighbours_alone() {
    const VALUE_PAGES: usize = 40;
    let options = options(Protection::Mirror);
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let write = |value: &[u8]| {
        db.write(|tx| tx.table::<u8, [u8]>("blob")?.insert(0, value))
            .unwrap();
    };
    let (mut value, mut history) = (Vec::new(), Vec::new());
    for _ in 0..8 {
        history.push(mem.to_bytes());
        value = bytes(VALUE_PAGES * PAGE);
        write(&value);
    }
    drop(db);
    let mut image = mem.to_bytes();
    let stale = lose_second_writes(&mut image, &history);
    assert!(stale.len() > VALUE_PAGES);
    for p in stale {
        let mut image = image.clone();
        let right = page(&image, p).to_vec();
        page_mut(&mut image, p + MIRROR_DISTANCE).copy_from_slice(&right);
        let disk = Faulty::new(Memory::from_bytes(image));
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        disk.bad_sectors(&[(p * PAGE) as u64]);
        for _ in 0..2 {
            let read = db.read(|rx| rx.table::<u8, [u8]>("blob")?.get(0));
            assert!(read.unwrap().unwrap() == value, "page {p}");
        }
    }
}

/// A lost leaf costs its own rows only: those around it can still be replaced
/// and removed, though that would join their leaves with it.
#[test]
fn a_lost_leaf_blocks_no_write_beside_it() {
    let options = options(none_or_ecc());
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let keys = 0..200_u64;
    db.write(|tx| {
        tx.table::<u64, [u8]>("rows")?
            .extend(keys.clone().map(|key| (key, bytes(300))))
    })
    .unwrap();
    drop(db);
    let image = mem.to_bytes();
    let mut blocked = 0;
    for p in FIRST_DATA_PAGE..pages(&image) {
        let mut lost = image.clone();
        rand::fill(page_mut(&mut lost, p));
        let db = Db::open_with(Memory::from_bytes(lost), options.clone()).unwrap();
        let rx = db.begin_read();
        let Ok(rows) = rx.table::<u64, [u8]>("rows") else {
            continue;
        };
        let (kept, gone): (Vec<u64>, Vec<u64>) =
            keys.clone().partition(|&key| rows.get(key).is_ok());
        if kept.is_empty() || gone.is_empty() {
            continue;
        }
        blocked += 1;
        for len in [900, 0] {
            let value = bytes(len);
            db.write(|tx| {
                let mut rows = tx.table::<u64, [u8]>("rows")?;
                rows.extend(kept.iter().map(|&key| (key, &value[..])))
            })
            .unwrap();
        }
        db.write(|tx| {
            let mut rows = tx.table::<u64, [u8]>("rows")?;
            for &key in &kept {
                assert!(rows.remove(key)?);
            }
            Ok(())
        })
        .unwrap();
        let lost = db.read(|rx| rx.table::<u64, [u8]>("rows")?.get(gone[0]));
        assert!(matches!(lost, Err(Error::Corruption(_))), "{lost:?}");
    }
    assert!(blocked > 5, "{blocked}");
}

/// A backup takes what reads take: repaired pages, the second copy where a
/// lost write left a sound but stale first one, and nothing at all from a file
/// that's damaged past repair. A restore gets the source's protection back.
#[test]
fn backups_take_only_what_passes_its_checks() {
    let take_backup = |image: Vec<u8>, options: &Options| {
        let db = Db::open_with(Memory::from_bytes(image), options.clone()).unwrap();
        let mut backup = Vec::new();
        db.backup(&mut backup, BackupMode::AsStored)
            .map(|()| backup)
    };
    for protection in [Protection::Ecc, Protection::Mirror] {
        let options = options(protection);
        let (mem, model) = filled(&options);
        let mut image = mem.to_bytes();
        rot(&mut image);
        let backup = take_backup(image, &options).unwrap();
        assert!(backup.len() < mem.to_bytes().len());

        let restored = Memory::new();
        drop(Db::restore_with(backup.as_slice(), restored.clone(), options.clone()).unwrap());
        let mut image = restored.to_bytes();
        rot(&mut image);
        assert_whole(
            &Db::open_with(Memory::from_bytes(image), options).unwrap(),
            model,
        );
    }

    let mirror = options(Protection::Mirror);
    let (mem, mut model) = filled(&mirror);
    let before = committed_again(&mem, &mirror, &mut model);
    let mut image = mem.to_bytes();
    for p in first_copies(&image) {
        if let Some(stale) = before.get(p * PAGE..(p + 1) * PAGE) {
            page_mut(&mut image, p).copy_from_slice(stale);
        }
    }
    let backup = take_backup(image, &mirror).unwrap();
    assert_whole(
        &Db::restore_with(backup.as_slice(), Memory::new(), mirror).unwrap(),
        model,
    );

    let plain = options(Protection::None);
    let (mem, _) = filled(&plain);
    let mut image = mem.to_bytes();
    rand::fill(&mut image[FIRST_DATA_PAGE * PAGE..]);
    assert!(take_backup(image, &plain).is_err());
}

/// A lost page only fails the reads that reach it, wherever it is: none makes
/// the file unopenable, nor does losing its end. Page 0 is the exception both
/// modes accept. Holes stretch the free list over pages both meta slots share.
#[test]
fn no_lost_page_makes_a_file_unopenable() {
    let insert = |db: &Db, rows: Vec<(u64, usize)>| {
        db.write(|tx| {
            let mut table = tx.table::<u64, [u8]>("holes")?;
            rows.iter()
                .try_for_each(|&(key, len)| table.insert(key, bytes(len)).map(drop))
        })
        .unwrap();
    };
    for protection in [Protection::None, Protection::Ecc] {
        let options = options(protection);
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options.clone()).unwrap();
        // Blobs of two pages and one, then the two-page ones go.
        let sizes = (0..600u64).map(|key| (key, if key.is_multiple_of(2) { 6000 } else { 3000 }));
        insert(&db, sizes.collect());
        db.write(|tx| {
            let mut table = tx.table::<u64, [u8]>("holes")?;
            (0..600)
                .step_by(2)
                .try_for_each(|key| table.remove(key).map(drop))
        })
        .unwrap();
        for key in 600..610 {
            insert(&db, vec![(key, 8)]);
        }
        // Larger than any hole, so it ends the file.
        insert(&db, vec![(610, 40_000)]);
        drop(db);

        let image = mem.to_bytes();
        for p in 1..pages(&image) {
            let mut lost = image.clone();
            rand::fill(page_mut(&mut lost, p));
            Db::open_with(Memory::from_bytes(lost), options.clone()).unwrap();
        }
        let cut = image.len() - PAGE * rand::random_range(1..=8);
        Db::open_with(Memory::from_bytes(image[..cut].to_vec()), options).unwrap();
    }
}

/// Losing every page the last commit doesn't read, its free list and the commit
/// before it included, costs nothing, and leaks no space either.
#[test]
fn a_lost_free_list_leaks_nothing() {
    let options = options(none_or_ecc());
    let (mem, model) = filled(&options);
    let mut image = mem.to_bytes();
    let open = |image: &[u8]| {
        let db = Db::open_with(Memory::from_bytes(image.to_vec()), options.clone()).unwrap();
        let rows = db.read(|rx| rx.table::<str, [u8]>(TABLE)?.iter().collect());
        (db, rows.ok() == Some(model.clone()))
    };
    for p in FIRST_DATA_PAGE..pages(&image) {
        let held = page(&image, p).to_vec();
        rand::fill(page_mut(&mut image, p));
        if !open(&image).1 {
            page_mut(&mut image, p).copy_from_slice(&held);
        }
    }
    let (db, intact) = open(&image);
    assert!(intact);
    db.check_integrity().unwrap();
    assert_whole(&db, model.clone());
}

/// After a clean close, no page that can't be read keeps writers waiting: the
/// free list is rebuilt, and the rest is for reads to report.
#[test]
fn an_unreadable_page_blocks_no_writer_after_a_clean_close() {
    let options = options(none_or_ecc());
    let (mem, model) = filled(&options);
    let image = mem.to_bytes();
    for p in FIRST_DATA_PAGE..pages(&image) {
        let disk = Faulty::new(Memory::from_bytes(image.clone()));
        disk.bad_sectors(&[(p * PAGE) as u64]);
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        drop(db.begin_write().unwrap());
        disk.bad_sectors(&[]);
        assert_eq!(contents(&db), model);
        db.check_integrity().unwrap();
    }
}

/// A crash can land a commit's first copies without their mirrors. Opening
/// mends the mirrors, so the commit survives losing a first copy afterwards.
#[test]
fn opening_mends_a_half_mirrored_commit() {
    let options = options(Protection::Mirror);
    let (mem, mut model) = filled(&options);
    let mut image = mem.to_bytes();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    commit_random(&db, &mut model, 40);
    // Before a clean close, after which opening wouldn't check the commit.
    let after = mem.to_bytes();
    drop(db);
    image.resize(after.len(), 0);
    let landed: Vec<usize> = (0..pages(&after))
        .filter(|&p| is_first_copy(p) && page(&image, p) != page(&after, p))
        .collect();
    for &p in &landed {
        page_mut(&mut image, p).copy_from_slice(page(&after, p));
    }
    let disk = Memory::from_bytes(image);
    let db = Db::open_with(disk.clone(), options.clone()).unwrap();
    assert_eq!(contents(&db), model);
    drop(db);

    let mended = disk.to_bytes();
    for p in landed.into_iter().filter(|&p| p >= FIRST_DATA_PAGE) {
        let mut lost = mended.clone();
        rand::fill(page_mut(&mut lost, p));
        let db = Db::open_with(Memory::from_bytes(lost), options.clone()).unwrap();
        assert_eq!(contents(&db), model);
    }
}
