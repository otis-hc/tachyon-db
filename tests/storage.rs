//! How much file a database takes: ascending loads, compaction, and space
//! accounting.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::as_conversions,
    reason = "tests report failure by panicking"
)]

use std::io::Write;

use tachyon_db::{Db, Options, TableDef, io::Memory};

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
    let rows = if cfg!(miri) { 500 } else { 20_000 };
    let db = Db::open_with(Memory::new(), Options::default()).unwrap();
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
    let rows = if cfg!(miri) { 300 } else { 20_000 };
    let db = Db::open_with(Memory::new(), Options::default()).unwrap();
    let mut keys: Vec<u64> = (0..rows).map(|_| rand::random()).collect();
    keys.sort_unstable();
    keys.dedup();
    for chunk in keys.chunks(if cfg!(miri) { 40 } else { 2000 }) {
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
