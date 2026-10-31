//! Crash test: random transactions, then power loss where each unsynced
//! write survives whole, torn, or not at all. Recovery must yield a
//! committed state no older than the last durable one.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "tests report failure by panicking"
)]

mod common;

use common::{Model, TABLE, contents, random_key, random_op, random_value};
use tachyon_db::{Db, Durability, Options, io::Memory};

const ROUNDS: usize = if cfg!(miri) { 2 } else { 150 };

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
            ..Options::default()
        };
        let mem = Memory::with_crash_simulation();
        let db = Db::open_with(mem.clone(), options.clone()).unwrap();

        let mut states = vec![Model::new()];
        let mut durable = 0;
        for _ in 0..rand::random_range(1..12) {
            let tx = db.begin_write().unwrap();
            let mut next = states.last().unwrap().clone();
            for _ in 0..rand::random_range(1..30) {
                random_op(&tx, &mut next);
            }
            tx.commit().unwrap();
            states.push(next);
            if durability == Durability::Immediate {
                durable = states.len() - 1;
            } else if rand::random_bool(0.2) {
                db.sync().unwrap();
                durable = states.len() - 1;
            }
        }

        // Each write is lost, kept, or torn into a random subset of sectors.
        let mut fate = 0;
        let crashed = mem.crash(|sector| {
            if sector == 0 {
                fate = rand::random_range(0..3);
            }
            match fate {
                0 => false,
                1 => true,
                _ => rand::random_bool(0.5),
            }
        });
        drop(db);
        let db = Db::open_with(crashed, options).unwrap();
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
        let tx = db.begin_write().unwrap();
        let mut next = recovered;
        random_op(&tx, &mut next);
        tx.commit().unwrap();
        assert_eq!(contents(&db), next);
        db.check_integrity().unwrap();
    }
    assert!(cfg!(miri) || (kept_latest && fell_back));
}

/// Creation writes the header last, so a file without one never stored
/// anything and is created again; a committed file missing only its
/// header is refused instead.
#[test]
fn interrupted_creation_starts_over() {
    let options = Options::default();
    let page = usize::try_from(options.page_size).unwrap();
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut created = mem.to_bytes();
    let tx = db.begin_write().unwrap();
    tx.table::<str, [u8]>(TABLE)
        .unwrap()
        .insert(random_key(), random_value())
        .unwrap();
    tx.commit().unwrap();
    drop(db);

    created[..page].fill(0);
    let db = Db::open_with(Memory::from_bytes(created), options.clone()).unwrap();
    assert_eq!(contents(&db), Model::new());

    let mut committed = mem.to_bytes();
    committed[..page].fill(0);
    assert!(Db::open_with(Memory::from_bytes(committed), options).is_err());
}
