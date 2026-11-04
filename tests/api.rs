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

/// Waiters on the write lock must all fail once a commit poisons the
/// database, however they interleave with it.
#[test]
fn poison_wakes_every_writer() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use tachyon_db::io::{IoBackend, Memory, PageWrite};

    #[derive(Debug)]
    struct Failing(Memory, Arc<AtomicBool>);

    impl IoBackend for Failing {
        fn size(&self) -> std::io::Result<u64> {
            self.0.size()
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
            self.0.read_at(offset, buf)
        }
        fn write_batch(&self, writes: Vec<PageWrite>) -> std::io::Result<()> {
            self.0.write_batch(writes)
        }
        fn sync(&self) -> std::io::Result<()> {
            if self.1.load(Ordering::Relaxed) {
                return Err(std::io::Error::other("injected"));
            }
            self.0.sync()
        }
        fn name(&self) -> &'static str {
            "failing"
        }
    }

    let fail = Arc::new(AtomicBool::new(false));
    let backend = Failing(Memory::new(), Arc::clone(&fail));
    let db = Db::open_with(backend, Options::default()).unwrap();
    let tx = db.begin_write().unwrap();
    let waiters: Vec<_> = (0..4)
        .map(|_| {
            let db = db.clone();
            std::thread::spawn(move || matches!(db.begin_write(), Err(Error::Poisoned)))
        })
        .collect();
    fail.store(true, Ordering::Relaxed);
    tx.table::<u64, u64>("t").unwrap().insert(1, 1).unwrap();
    assert!(tx.commit().is_err());
    for waiter in waiters {
        assert!(waiter.join().unwrap());
    }
}

/// Options no open can use are refused before the file is created.
#[test]
fn bad_options_leave_no_file() {
    let path = std::env::temp_dir().join(format!("tachyon-bad-{:x}.db", rand::random::<u64>()));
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
