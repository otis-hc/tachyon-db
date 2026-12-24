//! Blobs staged outside the write transaction and attached by a later one.

use std::{io::Write, thread};

use tachyon_db::{Db, Error, Options, StagedBlob, TableDef, io::Memory};

use crate::{
    common::{
        Model, assert_whole, bytes, commit_random, contents, options, random_protection, temp_path,
    },
    faulty::Faulty,
};

const STAGED: &str = "staged";

/// Writes `value` through a stager, in random-sized pieces.
fn stage(db: &Db, value: &[u8]) -> StagedBlob {
    let mut stager = db.stage().unwrap();
    let mut left = value;
    while !left.is_empty() {
        let (piece, rest) = left.split_at(rand::random_range(1..=left.len().min(300_000)));
        stager.write_all(piece).unwrap();
        left = rest;
    }
    stager.finish().unwrap()
}

/// Values from inline-sized to a few MiB.
fn random_staged_value() -> Vec<u8> {
    bytes(match rand::random_range(0..4) {
        0 => rand::random_range(0..100),
        1 => rand::random_range(100..20_000),
        _ => rand::random_range(20_000..3_000_000),
    })
}

fn staged(db: &Db) -> Model {
    let rx = db.begin_read();
    let table = rx.table::<str, [u8]>(STAGED).unwrap();
    table.iter().collect::<Result<_, _>>().unwrap()
}

#[test]
fn staged_blobs_attach_while_commits_go_on() {
    let options = options(random_protection());
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let values: Vec<Vec<u8>> = (0..4).map(|_| random_staged_value()).collect();

    let (model, blobs) = thread::scope(|s| {
        let stagers: Vec<_> = values
            .iter()
            .map(|value| s.spawn(|| stage(&db, value)))
            .collect();
        let mut model = Model::new();
        while !stagers.iter().all(thread::ScopedJoinHandle::is_finished) {
            commit_random(&db, &mut model, rand::random_range(1..20));
        }
        let blobs: Vec<_> = stagers.into_iter().map(|t| t.join().unwrap()).collect();
        (model, blobs)
    });
    let mut expected = Model::new();
    let tx = db.begin_write().unwrap();
    let mut table = tx.table::<str, [u8]>(STAGED).unwrap();
    for (i, (blob, value)) in blobs.into_iter().zip(&values).enumerate() {
        assert_eq!(blob.len(), value.len() as u64);
        table.attach(i.to_string(), blob).unwrap();
        expected.insert(i.to_string(), value.clone());
    }
    tx.commit().unwrap();

    assert_eq!(staged(&db), expected);
    let model = assert_whole(&db, model);
    drop(db);
    let db = Db::open_with(mem, options).unwrap();
    assert_eq!(staged(&db), expected);
    assert_eq!(contents(&db), model);
    db.check_integrity().unwrap();
}

/// Staged blobs that never commit give their pages back: staging the same
/// again reuses them instead of growing the file.
#[test]
fn unattached_staged_blobs_free_their_pages() {
    let db = Db::in_memory(options(random_protection())).unwrap();
    let other = Db::in_memory(Options::default()).unwrap();
    let mut model = Model::new();
    commit_random(&db, &mut model, 20);
    let values: Vec<Vec<u8>> = (0..3)
        .map(|_| bytes(rand::random_range(1..3_000_000)))
        .collect();
    let mut file_bytes = Vec::new();
    for _ in 0..2 {
        drop(stage(&db, &values[0]));

        let blob = stage(&db, &values[1]);
        let tx = db.begin_write().unwrap();
        tx.table::<str, [u8]>(STAGED)
            .unwrap()
            .attach("x", blob)
            .unwrap();
        drop(tx);

        let blob = stage(&db, &values[2]);
        let tx = other.begin_write().unwrap();
        let attached = tx.table::<str, [u8]>(STAGED).unwrap().attach("x", blob);
        assert!(matches!(attached, Err(Error::StagedBlobInvalid)));

        // A stager dropped mid-write.
        let mut stager = db.stage().unwrap();
        stager.write_all(&values[0]).unwrap();
        drop(stager);

        file_bytes.push(db.stats().unwrap().file_bytes);
    }
    assert_eq!(file_bytes[0], file_bytes[1]);
    assert!(staged_is_missing(&db));
    assert_whole(&db, model);
}

fn staged_is_missing(db: &Db) -> bool {
    matches!(
        db.begin_read().table::<str, [u8]>(STAGED),
        Err(Error::TableNotFound(_))
    )
}

/// A crash loses what's staged and not attached, and nothing else; recovering
/// from a failed commit ends staging the same way.
#[test]
fn staging_survives_crashes_and_recoveries() {
    for _ in 0..8 {
        let options = options(random_protection());
        let mem = Memory::with_crash_simulation();
        let disk = Faulty::new(mem.clone());
        let db = Db::open_with(disk.clone(), options.clone()).unwrap();
        let mut model = Model::new();
        commit_random(&db, &mut model, 20);
        let kept = random_staged_value();
        let blob = stage(&db, &kept);
        let tx = db.begin_write().unwrap();
        tx.table::<str, [u8]>(STAGED)
            .unwrap()
            .attach("kept", blob)
            .unwrap();
        tx.commit().unwrap();
        db.sync().unwrap();

        let lost = stage(&db, &random_staged_value());
        let mut open = db.stage().unwrap();
        open.write_all(&random_staged_value()).unwrap();
        let crashed = mem.crash(|_| rand::random());

        // A failed commit poisons the writer; the next one recovers.
        disk.fail_syncs_after(0);
        let tx = db.begin_write().unwrap();
        tx.table::<str, [u8]>(STAGED)
            .unwrap()
            .insert("x", [])
            .unwrap();
        assert!(tx.commit().is_err());
        disk.fail_syncs_after(u64::MAX);
        let tx = db.begin_write().unwrap();
        let attached = tx.table::<str, [u8]>(STAGED).unwrap().attach("lost", lost);
        assert!(
            matches!(attached, Err(Error::StagedBlobInvalid)),
            "{attached:?}"
        );
        assert!(open.write_all(&[1]).is_err());
        drop((tx, open, db));

        let db = Db::open_with(crashed, options).unwrap();
        assert_eq!(staged(&db), Model::from([("kept".into(), kept)]));
        assert_whole(&db, model);
    }
}

/// Blobs staged while a value streams in take the pages it would grow into.
/// Its reference still lists few enough extents for a leaf, beside the longest
/// key, and the room taken to manage that is given back.
#[test]
fn a_value_streams_between_many_staged_blobs() {
    const VALUES: TableDef<str, [u8]> = TableDef::new("values");
    const CHUNK: usize = 256 << 10;
    // A file, as its unwritten leases take no space.
    let path = temp_path("staging");
    let db = Db::open(&path, Options::default()).unwrap();
    let (key, value) = ("k".repeat(1024), bytes(270 * CHUNK));
    for finished in [false, true] {
        let tx = db.begin_write().unwrap();
        let mut values = tx.open(VALUES).unwrap();
        let mut writer = values.writer(&key).unwrap();
        let mut staged = Vec::new();
        for chunk in value.chunks(CHUNK) {
            writer.write_all(chunk).unwrap();
            staged.push(stage(&db, &bytes(3000)));
        }
        if finished {
            writer.finish().unwrap();
        } else {
            drop(writer);
        }
        tx.commit().unwrap();
        drop(staged);
        db.check_integrity().unwrap();
    }
    let stored = db.read(|rx| rx.open(VALUES)?.get(&key)).unwrap();
    assert!(stored.is_some_and(|stored| stored == value));
    std::fs::remove_file(path).unwrap();
}
