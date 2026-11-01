//! The table API: several handles at once, tuple keys, reverse ranges, and
//! the runtime guards for what the borrow checker cannot see.

#![allow(clippy::unwrap_used, reason = "tests report failure by panicking")]

use std::io::Write;

use tachyon_db::{Db, Error, Options, TableDef};

const COUNTS: TableDef<str, u64> = TableDef::new("counts");

#[test]
fn handles_side_by_side() {
    let db = Db::in_memory(Options::default()).unwrap();
    let tx = db.begin_write().unwrap();

    // Build an index ordered by value while iterating the source table.
    let mut src = tx.table::<u64, u64>("src").unwrap();
    for i in 0..rand::random_range(10..500u64) {
        src.insert(i, rand::random::<u64>()).unwrap();
    }
    let mut index = tx.table::<(u64, u64), ()>("by_value").unwrap();
    for entry in &src {
        let (id, value) = entry.unwrap();
        index.insert((value, id), ()).unwrap();
    }
    let mut want: Vec<(u64, u64)> = src
        .iter()
        .map(|e| e.unwrap())
        .map(|(k, v)| (v, k))
        .collect();
    want.sort_unstable();
    let got: Vec<(u64, u64)> = index.iter().map(|e| e.unwrap().0).collect();
    assert_eq!(got, want);
    want.reverse();
    let got: Vec<(u64, u64)> = index.iter().rev().map(|e| e.unwrap().0).collect();
    assert_eq!(got, want);

    // Another handle changing a table stops an iterator over it.
    let mut entries = src.iter();
    entries.next().unwrap().unwrap();
    tx.table::<u64, u64>("src")
        .unwrap()
        .insert(u64::MAX, 0)
        .unwrap();
    assert!(matches!(entries.next(), Some(Err(Error::TableModified))));

    // An open blob writer refuses other changes without failing the
    // transaction.
    let mut blobs = tx.table::<str, [u8]>("blobs").unwrap();
    let mut writer = blobs.writer("a").unwrap();
    writer.write_all(&[7; 10_000]).unwrap();
    assert!(matches!(src.insert(1, 1), Err(Error::BlobWriterOpen)));
    writer.finish().unwrap();
    src.insert(1, 1).unwrap();

    assert!(tx.delete_table("by_value").unwrap());
    assert!(matches!(
        index.insert((0, 0), ()),
        Err(Error::TableNotFound(_))
    ));

    assert!(db.try_begin_write().unwrap().is_none());
    tx.commit().unwrap();
    let tx = db.try_begin_write().unwrap().unwrap();
    assert_eq!(tx.list_tables().unwrap(), ["blobs", "src"]);
}

#[test]
fn closures_commit_or_roll_back() {
    let db = Db::in_memory(Options::default()).unwrap();
    let key = format!("{:x}", rand::random::<u64>());
    let value = rand::random::<u64>();
    db.write(|tx| tx.open(COUNTS)?.insert(&key, value)).unwrap();

    let failed = db.write(|tx| {
        tx.open(COUNTS)?.remove(&key)?;
        Err::<(), _>(Error::TableModified)
    });
    assert!(matches!(failed, Err(Error::TableModified)));

    db.read(|rx| {
        let table = rx.open(COUNTS)?;
        assert!(table.contains_key(&key)?);
        assert!(!table.contains_key("")?);
        assert_eq!(table.get_ref(&key)?.unwrap().value()?, value);
        assert_eq!(table.iter().refs().next().unwrap()?.key()?, key);
        Ok(())
    })
    .unwrap();
}

/// A view outlives its transaction, and a write transaction's view is
/// unaffected by later changes.
#[test]
fn refs_keep_their_page() {
    let db = Db::in_memory(Options::default()).unwrap();
    let text = format!("{:x}", rand::random::<u128>());
    let tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, str>("t").unwrap();
    table.insert(1, text.as_str()).unwrap();
    let held = table.get_ref(1).unwrap().unwrap();
    table.insert(1, "changed").unwrap();
    table.remove(1).unwrap();
    assert_eq!(held.value().unwrap(), text);
    tx.abort();
    assert_eq!(held.value().unwrap(), text);
    assert_eq!(db.begin_read().list_tables().unwrap(), Vec::<String>::new());
}
