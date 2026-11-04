//! How much file a database takes: ascending loads, compaction, and space
//! accounting.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::as_conversions,
    reason = "tests report failure by panicking"
)]

use std::io::Write;

use tachyon_db::{
    Db, Encryption, EncryptionKey, Options, Protection, Provider, TableDef, io::Memory,
};

const ROWS: TableDef<u64, [u8]> = TableDef::new("rows");
const BLOBS: TableDef<u64, [u8]> = TableDef::new("blobs");
const VALUE: usize = 100;

fn value() -> Vec<u8> {
    let mut value = vec![0; VALUE];
    rand::fill(&mut value[..]);
    value
}

/// Ascending keys fill pages: entries this size cost well under the 113
/// bytes of a fixed-width leaf, including all tree overhead.
#[test]
fn ascending_inserts_pack_pages() {
    let rows = 20_000;
    let options = Options {
        protection: Protection::None,
        ..Options::default()
    };
    let db = Db::open_with(Memory::new(), options).unwrap();
    db.write(|tx| {
        let mut table = tx.open(ROWS)?;
        for key in 0..rows {
            table.insert(key, value())?;
        }
        Ok(())
    })
    .unwrap();
    let stats = db.stats().unwrap();
    let live = stats.file_bytes - stats.free_bytes;
    assert!(live <= rows * (VALUE as u64 + 12), "{live} bytes");
}

/// A copy keeps everything, drops free space, and repacks random-order
/// inserts; blobs survive it.
#[test]
fn copy_to_compacts() {
    let rows = 20_000;
    let db = Db::open_with(Memory::new(), Options::default()).unwrap();
    let mut keys: Vec<u64> = (0..rows).map(|_| rand::random()).collect();
    keys.sort_unstable();
    keys.dedup();
    for chunk in keys.chunks(2000) {
        db.write(|tx| {
            let mut table = tx.open(ROWS)?;
            table.extend(chunk.iter().map(|&key| (key, value())))?;
            Ok(())
        })
        .unwrap();
    }
    let blob = vec![rand::random::<u8>(); rand::random_range(10_000..700_000)];
    let tx = db.begin_write().unwrap();
    let mut blobs = tx.open(BLOBS).unwrap();
    let mut writer = blobs.writer(1).unwrap();
    writer.write_all(&blob).unwrap();
    writer.finish().unwrap();
    tx.commit().unwrap();

    let copy = Db::open_with(Memory::new(), Options::default()).unwrap();
    db.copy_to(&copy).unwrap();
    copy.check_integrity().unwrap();
    assert!(db.copy_to(&copy).is_err());

    let (old, new) = (db.begin_read(), copy.begin_read());
    assert_eq!(new.open(ROWS).unwrap().len(), keys.len() as u64);
    let (old_rows, new_rows) = (old.open(ROWS).unwrap(), new.open(ROWS).unwrap());
    assert!(
        old_rows
            .iter()
            .map(Result::unwrap)
            .eq(new_rows.iter().map(Result::unwrap))
    );
    assert_eq!(new.open(BLOBS).unwrap().get(1).unwrap().unwrap(), blob);
    assert!(copy.stats().unwrap().file_bytes < db.stats().unwrap().file_bytes);
}

/// A copy into smaller pages re-stores values by the target's limits, and
/// reports keys it cannot hold.
#[test]
fn copy_to_crosses_page_sizes() {
    const LONG: TableDef<[u8], ()> = TableDef::new("long");

    let wide = Options {
        page_size: 65536,
        ..Options::default()
    };
    let db = Db::open_with(Memory::new(), wide).unwrap();
    let mut large = vec![0; rand::random_range(5_000..30_000)];
    rand::fill(&mut large[..]);
    db.write(|tx| tx.open(ROWS)?.insert(1, &large)).unwrap();

    let narrow = Db::open_with(Memory::new(), Options::default()).unwrap();
    db.copy_to(&narrow).unwrap();
    narrow.check_integrity().unwrap();
    assert_eq!(
        narrow.begin_read().open(ROWS).unwrap().get(1).unwrap(),
        Some(large)
    );

    db.write(|tx| tx.open(LONG)?.insert([7u8; 8000], ()))
        .unwrap();
    let narrow = Db::open_with(Memory::new(), Options::default()).unwrap();
    assert!(matches!(
        db.copy_to(&narrow),
        Err(tachyon_db::Error::KeyTooLarge { .. })
    ));
}

/// Files that were never a database are refused, however short.
#[test]
fn open_leaves_foreign_files_alone() {
    let bytes = vec![rand::random_range(1..=255); rand::random_range(1..20)];
    let mem = Memory::from_bytes(bytes.clone());
    assert!(Db::open_with(mem.clone(), Options::default()).is_err());
    assert_eq!(mem.to_bytes(), bytes);

    // Not even with leading zeros, which a crash during creation can't leave
    // on a file this long, and with or without a key.
    let mut bytes = vec![0; 64];
    bytes.extend((0..rand::random_range(1000..100_000)).map(|_| rand::random::<u8>()));
    let keyed = Provider::ALL.first().map(|&provider| Options {
        encryption: Some(Encryption::new(
            EncryptionKey::new(rand::random()),
            provider,
        )),
        ..Options::default()
    });
    for options in std::iter::once(Options::default()).chain(keyed) {
        let mem = Memory::from_bytes(bytes.clone());
        assert!(Db::open_with(mem.clone(), options).is_err());
        assert_eq!(mem.to_bytes(), bytes);
    }
}

/// The check reads the disk, not the cache that would hide damage to it.
#[test]
fn check_integrity_sees_past_the_cache() {
    use tachyon_db::io::{IoBackend, PageWrite};

    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), Options::default()).unwrap();
    db.write(|tx| tx.open(ROWS)?.insert(1, value())).unwrap();
    db.check_integrity().unwrap();
    let page = u64::from(Options::default().page_size);
    let garbage = |offset| PageWrite {
        offset,
        data: vec![rand::random_range(1..=255); 4096],
    };
    let offsets = (3 * page..mem.size().unwrap()).step_by(4096);
    mem.write_batch(offsets.map(garbage).collect()).unwrap();
    assert!(db.check_integrity().is_err());
}

/// A real file gives its tail back once deleted blobs are out of both meta
/// slots, and stays sound.
#[test]
fn a_file_shrinks_after_a_delete() {
    let path = std::env::temp_dir().join(format!("tachyon-trim-{:x}.db", rand::random::<u64>()));
    let db = Db::open(&path, Options::default()).unwrap();
    let small = |n: u64| {
        db.write(|tx| tx.open(ROWS)?.insert(0, n.to_le_bytes()).map(drop))
            .unwrap();
    };
    small(0);
    small(1);
    let mut blob = vec![0; 8 << 20];
    rand::fill(&mut blob[..]);
    db.write(|tx| tx.open(BLOBS)?.insert(1, &blob).map(drop))
        .unwrap();
    small(2);
    let full = std::fs::metadata(&path).unwrap().len();
    db.write(|tx| tx.open(BLOBS)?.remove(1).map(drop)).unwrap();
    (3..8).for_each(small);
    assert!(std::fs::metadata(&path).unwrap().len() < full >> 1);
    db.check_integrity().unwrap();
    drop(db);
    Db::open(&path, Options::default())
        .unwrap()
        .check_integrity()
        .unwrap();
    std::fs::remove_file(&path).unwrap();
}

fn random_options() -> Options {
    let encryption = Provider::ALL
        .get(rand::random_range(0..2 * Provider::ALL.len().max(1)))
        .map(|&provider| Encryption::new(EncryptionKey::new(rand::random()), provider));
    Options {
        protection: if rand::random() {
            Protection::None
        } else {
            Protection::Ecc
        },
        encryption,
        ..Options::default()
    }
}

fn blob_value() -> Vec<u8> {
    let mut value = vec![0; rand::random_range(5_000..200_000)];
    rand::fill(&mut value[..]);
    value
}

/// Fills rows and blobs, the blobs going last so they hold the end of the file.
fn fill(db: &Db) -> std::collections::BTreeMap<u64, Vec<u8>> {
    let mut model = std::collections::BTreeMap::new();
    for chunk in 0..20u64 {
        db.write(|tx| {
            let mut rows = tx.open(ROWS)?;
            for key in chunk * 2000..(chunk + 1) * 2000 {
                let value = value();
                rows.insert(key, &value)?;
                model.insert(key, value);
            }
            Ok(())
        })
        .unwrap();
    }
    db.write(|tx| {
        let mut blobs = tx.open(BLOBS)?;
        for key in 0..60 {
            blobs.insert(key, blob_value())?;
        }
        Ok(())
    })
    .unwrap();
    model
}

fn rows(db: &Db) -> std::collections::BTreeMap<u64, Vec<u8>> {
    db.read(|rx| rx.open(ROWS)?.iter().collect()).unwrap()
}

/// Within a quarter of the live pages, plus the slack a trim leaves.
fn assert_tight(db: &Db) {
    let stats = db.stats().unwrap();
    let live = stats.file_bytes - stats.free_bytes;
    assert!(
        stats.file_bytes <= live + (live >> 2) + (2 << 20),
        "{} bytes for {live} live",
        stats.file_bytes
    );
}

/// Deleting most of a file and then writing on, as a delete-heavy workload
/// does, brings the file back near its live size.
#[test]
fn a_delete_heavy_file_shrinks_as_it_commits() {
    let db = Db::open_with(Memory::new(), random_options()).unwrap();
    let mut model = fill(&db);
    let mut keys: Vec<u64> = model.keys().copied().collect();
    for i in (1..keys.len()).rev() {
        keys.swap(i, rand::random_range(0..=i));
    }
    let (gone, kept) = keys.split_at(keys.len() - keys.len().div_ceil(10));
    for chunk in gone.chunks(2000) {
        db.write(|tx| {
            let mut rows = tx.open(ROWS)?;
            for key in chunk {
                rows.remove(key)?;
                model.remove(key);
            }
            Ok(())
        })
        .unwrap();
    }
    db.write(|tx| {
        tx.open(BLOBS)?
            .retain(|key, _| key.is_multiple_of(10))
            .map(drop)
    })
    .unwrap();
    for _ in 0..100 {
        let key = *rand::seq::IndexedRandom::choose(kept, &mut rand::rng()).unwrap();
        let value = value();
        db.write(|tx| tx.open(ROWS)?.insert(key, &value).map(drop))
            .unwrap();
        model.insert(key, value);
    }
    assert_tight(&db);
    assert_eq!(rows(&db), model);
    db.check_integrity().unwrap();
}

/// `compact` shrinks a file with no commits to follow, and leaves a reader's
/// snapshot as it was, pages and all, until the reader is done.
#[test]
fn compact_shrinks_what_no_commit_will() {
    let mem = Memory::new();
    let options = random_options();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let model = fill(&db);
    let snapshot = db.begin_read();
    let blobs: Vec<(u64, Vec<u8>)> = snapshot
        .open(BLOBS)
        .unwrap()
        .iter()
        .map(Result::unwrap)
        .collect();
    db.write(|tx| {
        tx.open(BLOBS)?.retain(|key, _| key.is_multiple_of(10))?;
        tx.open(ROWS)?.remove_range(1000..).map(drop)
    })
    .unwrap();
    db.compact().unwrap();
    let held: Vec<(u64, Vec<u8>)> = snapshot
        .open(BLOBS)
        .unwrap()
        .iter()
        .map(Result::unwrap)
        .collect();
    assert_eq!(held, blobs);
    assert_eq!(
        snapshot
            .open(ROWS)
            .unwrap()
            .iter()
            .map(Result::unwrap)
            .collect::<std::collections::BTreeMap<_, _>>(),
        model
    );
    drop(snapshot);

    db.compact().unwrap();
    assert_tight(&db);
    let kept: std::collections::BTreeMap<u64, Vec<u8>> =
        model.into_iter().filter(|&(key, _)| key < 1000).collect();
    assert_eq!(rows(&db), kept);
    db.check_integrity().unwrap();
    drop(db);
    let db = Db::open_with(mem, options).unwrap();
    assert_eq!(db.recovery(), None);
    assert_eq!(rows(&db), kept);
    let blobs: Vec<(u64, Vec<u8>)> = blobs
        .into_iter()
        .filter(|(key, _)| key.is_multiple_of(10))
        .collect();
    assert_eq!(
        db.read(|rx| rx.open(BLOBS)?.iter().collect::<Result<Vec<_>, _>>())
            .unwrap(),
        blobs
    );
}
