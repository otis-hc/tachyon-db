//! The table API: several handles at once, tuple keys, reverse ranges, and
//! the runtime guards for what the borrow checker cannot see.

use std::io::Write;

use tachyon_db::{Db, Error, Options, TableDef};

use crate::common::temp_path;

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
    assert!(!tx.delete_table("missing").unwrap());
    assert!(!tx.rename_table("missing", "other").unwrap());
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

/// Values written after their table is gone must not leave blob pages
/// behind in a transaction that goes on to commit.
#[test]
fn writes_to_a_deleted_table_leak_nothing() {
    let db = Db::in_memory(Options::default()).unwrap();
    let tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, [u8]>("gone").unwrap();
    assert!(tx.delete_table("gone").unwrap());
    let big = vec![rand::random::<u8>(); rand::random_range(10_000..100_000)];
    assert!(matches!(
        table.insert(1, &big),
        Err(Error::TableNotFound(_))
    ));
    assert!(matches!(table.writer(1), Err(Error::TableNotFound(_))));
    tx.commit().unwrap();
    db.check_integrity().unwrap();
}

/// A forgotten writer never ran its cleanup; committing would leak its pages.
#[test]
fn commit_refuses_a_forgotten_blob_writer() {
    let db = Db::in_memory(Options::default()).unwrap();
    let tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, [u8]>("t").unwrap();
    let mut writer = std::mem::ManuallyDrop::new(table.writer(1).unwrap());
    writer.write_all(&vec![rand::random(); 300_000]).unwrap();
    assert!(matches!(tx.commit(), Err(Error::BlobWriterOpen)));
    db.begin_write().unwrap().abort();
    db.check_integrity().unwrap();
}

/// Options no open can use are refused before the file is created.
#[test]
fn bad_options_leave_no_file() {
    let path = temp_path("bad");
    let options = Options {
        page_size: rand::random_range(4097..8192),
        ..Options::default()
    };
    assert!(matches!(
        Db::open(&path, options),
        Err(Error::InvalidOptions(_))
    ));
    assert!(!path.exists());
}

#[test]
fn retain_does_not_delete_a_replacement_at_the_batch_boundary() {
    let db = Db::in_memory(Options::default()).unwrap();
    let tx = db.begin_write().unwrap();
    let mut rows = tx.table::<u64, u64>("rows").unwrap();
    let mut other = tx.table::<u64, u64>("rows").unwrap();
    rows.extend((0..256u64).map(|k| (k, k))).unwrap();
    let replacement = rand::random::<u64>();
    let result = rows.retain(|&key, _| {
        if key == 255 {
            other.insert(key, replacement).unwrap();
            return false;
        }
        true
    });
    assert!(matches!(result, Err(Error::TableModified)));
    assert_eq!(rows.get(255).unwrap(), Some(replacement));
}
