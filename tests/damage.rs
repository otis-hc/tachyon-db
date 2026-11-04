//! A disk that rots: damage up to each mode's limit, on every page of the file,
//! must cost nothing at all, and later commits must carry on.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "tests report failure by panicking"
)]

mod common;

use common::{Model, contents, random_op};
use tachyon_db::{
    BackupMode, Db, Encryption, EncryptionKey, Options, Protection, Provider, io::Memory,
};

const ROUNDS: usize = 30;
const PAGE: usize = 4096;
/// What the code can repair for certain, wherever in a page they land.
const BAD_BYTES_PER_PAGE: usize = 16;
/// The first mirror copy: page 1 of a file with 256 pages to a group.
const MIRROR_DISTANCE: usize = 256;
const FIRST_DATA_PAGE: usize = 5;

/// Plain half the time, when a provider is built in.
fn options(protection: Protection) -> Options {
    let provider = Provider::ALL
        .get(rand::random_range(0..2 * Provider::ALL.len().max(1)))
        .copied();
    Options {
        protection,
        encryption: provider.map(|p| Encryption::new(EncryptionKey::new(rand::random()), p)),
        ..Options::default()
    }
}

/// A database with some history, and its bytes.
fn filled(options: &Options) -> (Memory, Model) {
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    for _ in 0..8 {
        let tx = db.begin_write().unwrap();
        for _ in 0..40 {
            random_op(&tx, &mut model);
        }
        tx.commit().unwrap();
    }
    (mem, model)
}

fn rot(image: &mut [u8]) {
    for page in image.chunks_mut(PAGE) {
        for _ in 0..rand::random_range(1..=BAD_BYTES_PER_PAGE) {
            let at = rand::random_range(0..page.len());
            page[at] ^= 1 << rand::random_range(0..8);
        }
    }
}

/// A database with one more commit, and the bytes from before it.
fn committed_again(mem: &Memory, options: &Options, model: &mut Model) -> Vec<u8> {
    let before = mem.to_bytes();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let tx = db.begin_write().unwrap();
    for _ in 0..40 {
        random_op(&tx, model);
    }
    tx.commit().unwrap();
    before
}

const fn is_first_copy(page: usize) -> bool {
    page & (2 * MIRROR_DISTANCE - 1) < MIRROR_DISTANCE
}

/// Nothing was lost, and everything still works.
fn assert_whole(db: &Db, model: Model) {
    assert_eq!(db.recovery(), None);
    assert_eq!(contents(db), model);
    db.check_integrity().unwrap();
    let tx = db.begin_write().unwrap();
    let mut next = model;
    random_op(&tx, &mut next);
    tx.commit().unwrap();
    assert_eq!(contents(db), next);
    db.check_integrity().unwrap();
}

#[test]
fn every_page_can_rot_at_once() {
    for _ in 0..ROUNDS {
        for protection in [Protection::Ecc, Protection::Mirror] {
            let options = options(protection);
            let (mem, model) = filled(&options);
            let mut image = mem.to_bytes();
            rot(&mut image);
            let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
            assert_whole(&db, model);
            assert!(db.stats().unwrap().repaired_pages > 0);
        }
    }
}

/// Repairs reach the disk, so the same damage can't add up across rounds.
#[test]
fn rot_does_not_add_up_over_time() {
    let options = options(Protection::Ecc);
    let (mem, model) = filled(&options);
    let mut image = mem.to_bytes();
    for _ in 0..ROUNDS {
        rot(&mut image);
        let disk = Memory::from_bytes(image);
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        db.check_integrity().unwrap();
        assert_eq!(contents(&db), model);
        drop(db);
        image = disk.to_bytes();
    }
}

/// Either copy of a page can go entirely, and the other brings it back.
#[test]
fn a_mirror_survives_whole_lost_pages() {
    for _ in 0..ROUNDS {
        let options = options(Protection::Mirror);
        let (mem, model) = filled(&options);
        let mut image = mem.to_bytes();
        let pages = image.chunks(PAGE).count();
        for page in 0..pages {
            // Each pair loses one member, whichever group it's in.
            if is_first_copy(page) && rand::random_bool(0.5) {
                let lost = if rand::random() {
                    page
                } else {
                    page + MIRROR_DISTANCE
                };
                if lost < pages {
                    rand::fill(&mut image[lost * PAGE..(lost + 1) * PAGE]);
                }
            }
        }
        let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
        assert_whole(&db, model);
    }
}

/// With every copy of three of the four headers gone, the last one opens it
/// and restores the others.
#[test]
fn one_header_copy_is_enough() {
    let options = options(Protection::Ecc);
    let (mem, model) = filled(&options);
    let healthy = mem.to_bytes();
    let survivor = rand::random_range(0..4);
    let mut image = healthy.clone();
    for copy in (0..4).filter(|&copy| copy != survivor) {
        image[copy * 1024] ^= 0xFF;
    }
    let disk = Memory::from_bytes(image);
    let db = Db::open_with(disk.clone(), options).unwrap();
    assert_whole(&db, model);
    drop(db);
    assert_eq!(disk.to_bytes()[..PAGE], healthy[..PAGE]);
}

/// All of page 0 can go, the only place a file's salt was, at any page size.
/// Each of it and its spare restores the other.
#[test]
fn a_mirror_survives_losing_its_head() {
    for _ in 0..ROUNDS {
        let mut options = options(Protection::Mirror);
        options.page_size = 4096 << rand::random_range(0..5);
        let page = usize::try_from(options.page_size).unwrap();
        let (mem, model) = filled(&options);
        let healthy = mem.to_bytes();
        let spare = MIRROR_DISTANCE * page;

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

/// A sound block that isn't the one committed, as a misdirected write leaves at
/// both ends, reads as damage that the second copy repairs.
#[test]
fn a_mirror_replaces_misplaced_and_stale_blocks() {
    for _ in 0..ROUNDS {
        let options = options(Protection::Mirror);
        let (mem, mut model) = filled(&options);
        let before = committed_again(&mem, &options, &mut model);
        let mut image = mem.to_bytes();
        let first_copies: Vec<usize> = (FIRST_DATA_PAGE..image.chunks(PAGE).len())
            .filter(|&page| is_first_copy(page))
            .collect();

        let (source, target) = (
            first_copies[rand::random_range(0..first_copies.len())],
            first_copies[rand::random_range(0..first_copies.len())],
        );
        image.copy_within(source * PAGE..(source + 1) * PAGE, target * PAGE);
        for &page in &first_copies {
            let stale = before.get(page * PAGE..(page + 1) * PAGE);
            if let Some(stale) = stale.filter(|_| rand::random_bool(0.5)) {
                image[page * PAGE..(page + 1) * PAGE].copy_from_slice(stale);
            }
        }

        let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
        assert_whole(&db, model);
    }
}

/// `check_integrity` restores second copies too, so losing every first copy
/// afterwards costs nothing.
#[test]
fn integrity_checks_scrub_second_copies() {
    for _ in 0..ROUNDS {
        let options = options(Protection::Mirror);
        let (mem, model) = filled(&options);
        let mut image = mem.to_bytes();
        for (page, block) in image.chunks_mut(PAGE).enumerate() {
            if !is_first_copy(page) {
                rand::fill(block);
            }
        }
        let disk = Memory::from_bytes(image);
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        db.check_integrity().unwrap();
        assert!(db.stats().unwrap().repaired_pages > 0);
        drop(db);

        let mut image = disk.to_bytes();
        for (page, block) in image.chunks_mut(PAGE).enumerate().skip(1) {
            if is_first_copy(page) {
                rand::fill(block);
            }
        }
        let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
        assert_whole(&db, model);
    }
}

/// Damage on the way in isn't carried into a backup, and a restore gets the
/// source's protection back.
#[test]
fn backups_leave_damage_behind() {
    for protection in [Protection::Ecc, Protection::Mirror] {
        let options = options(protection);
        let (mem, model) = filled(&options);
        let mut image = mem.to_bytes();
        rot(&mut image);
        let db = Db::open_with(Memory::from_bytes(image), options.clone()).unwrap();
        let mut backup = Vec::new();
        db.backup(&mut backup, BackupMode::AsStored).unwrap();
        assert!(backup.len() < mem.to_bytes().len());

        let restored = Memory::new();
        let db = Db::restore_with(backup.as_slice(), restored.clone(), options.clone()).unwrap();
        drop(db);
        let mut image = restored.to_bytes();
        rot(&mut image);
        let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
        assert_whole(&db, model);
    }
}

/// A backup takes what reads take: the second copy where a lost write left a
/// sound but stale first one, and nothing at all from a file that's damaged
/// past repair.
#[test]
fn backups_copy_only_what_passes_its_checks() {
    let mirror = options(Protection::Mirror);
    let (mem, mut model) = filled(&mirror);
    let before = committed_again(&mem, &mirror, &mut model);
    let mut image = mem.to_bytes();
    for page in (FIRST_DATA_PAGE..image.chunks(PAGE).len()).filter(|&page| is_first_copy(page)) {
        if let Some(stale) = before.get(page * PAGE..(page + 1) * PAGE) {
            image[page * PAGE..(page + 1) * PAGE].copy_from_slice(stale);
        }
    }
    let db = Db::open_with(Memory::from_bytes(image), mirror.clone()).unwrap();
    let mut backup = Vec::new();
    db.backup(&mut backup, BackupMode::AsStored).unwrap();
    let restored = Db::restore_with(backup.as_slice(), Memory::new(), mirror).unwrap();
    assert_whole(&restored, model);

    let plain = options(Protection::None);
    let (mem, _) = filled(&plain);
    let mut image = mem.to_bytes();
    rand::fill(&mut image[FIRST_DATA_PAGE * PAGE..]);
    let db = Db::open_with(Memory::from_bytes(image), plain).unwrap();
    assert!(db.backup(&mut Vec::new(), BackupMode::AsStored).is_err());
}

/// Flips in every copy of the header cost nothing, encrypted or not, and the
/// open puts the head back. Without parity this reads as a wrong key.
#[test]
fn a_header_repairs_itself() {
    for provider in std::iter::once(None).chain(Provider::ALL.iter().copied().map(Some)) {
        let options = Options {
            encryption: provider.map(|p| Encryption::new(EncryptionKey::new(rand::random()), p)),
            ..Options::default()
        };
        let mem = Memory::new();
        drop(Db::open_with(mem.clone(), options.clone()).unwrap());
        let healthy = mem.to_bytes();

        let mut image = healthy.clone();
        for copy in 0..4 {
            for at in rand::seq::index::sample(&mut rand::rng(), 73, 16) {
                image[copy * 1024 + at] ^= 1 << rand::random_range(0..8);
            }
        }
        let damaged = Memory::from_bytes(image);
        let db = Db::open_with(damaged.clone(), options).unwrap();
        assert_eq!(db.recovery(), None);
        assert_eq!(damaged.to_bytes()[..4096], healthy[..4096]);
    }
}

/// A lost page only fails the reads that reach it, wherever it is: none makes
/// the file unopenable, nor does losing its end. Page 0 is the exception both
/// modes accept. Holes stretch the free list over pages both meta slots share.
#[test]
fn no_lost_page_makes_a_file_unopenable() {
    let value = |len| {
        let mut value = vec![0; len];
        rand::fill(&mut value[..]);
        value
    };
    let insert = |db: &Db, rows: Vec<(u64, usize)>| {
        db.write(|tx| {
            let mut table = tx.table::<u64, [u8]>("holes")?;
            for (key, len) in rows {
                table.insert(key, value(len))?;
            }
            Ok(())
        })
        .unwrap();
    };
    for protection in [Protection::None, Protection::Ecc] {
        let options = options(protection);
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options.clone()).unwrap();
        // Blobs of two pages and one, then the two-page ones go.
        insert(
            &db,
            (0..600)
                .map(|key: u64| (key, if key.is_multiple_of(2) { 6000 } else { 3000 }))
                .collect(),
        );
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
        for page in 1..image.chunks(PAGE).count() {
            let mut lost = image.clone();
            rand::fill(&mut lost[page * PAGE..(page + 1) * PAGE]);
            Db::open_with(Memory::from_bytes(lost), options.clone()).unwrap();
        }
        let cut = image.len() - PAGE * rand::random_range(1..=8);
        Db::open_with(Memory::from_bytes(image[..cut].to_vec()), options).unwrap();
    }
}

/// A crash can land a commit's first copies without their mirrors. Opening
/// mends the mirrors, so the commit survives losing a first copy afterwards.
#[test]
fn opening_mends_a_half_mirrored_commit() {
    let options = options(Protection::Mirror);
    let (mem, mut model) = filled(&options);
    let before = mem.to_bytes();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let tx = db.begin_write().unwrap();
    for _ in 0..40 {
        random_op(&tx, &mut model);
    }
    tx.commit().unwrap();
    let after = mem.to_bytes();
    drop(db);

    let mut image = before;
    image.resize(after.len(), 0);
    let landed: Vec<usize> = (0..after.chunks(PAGE).count())
        .filter(|&page| is_first_copy(page))
        .filter(|&page| image[page * PAGE..][..PAGE] != after[page * PAGE..][..PAGE])
        .collect();
    for &page in &landed {
        image[page * PAGE..][..PAGE].copy_from_slice(&after[page * PAGE..][..PAGE]);
    }
    let disk = Memory::from_bytes(image);
    let db = Db::open_with(disk.clone(), options.clone()).unwrap();
    assert_eq!(contents(&db), model);
    drop(db);

    let mended = disk.to_bytes();
    for page in landed.into_iter().filter(|&page| page >= FIRST_DATA_PAGE) {
        let mut lost = mended.clone();
        rand::fill(&mut lost[page * PAGE..][..PAGE]);
        let db = Db::open_with(Memory::from_bytes(lost), options.clone()).unwrap();
        assert_eq!(contents(&db), model);
    }
}
