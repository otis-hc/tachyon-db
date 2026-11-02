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
        for page in 1..pages {
            // Each pair loses one member, whichever group it's in.
            let in_group = page & (2 * MIRROR_DISTANCE - 1) < MIRROR_DISTANCE;
            if in_group && rand::random_bool(0.5) {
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
