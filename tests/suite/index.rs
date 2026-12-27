//! Secondary indexes: queries agree with filtering every row, and indexes
//! follow their declarations without falling out of step.

use std::collections::BTreeMap;

use tachyon_db::{
    AsValue, Db, Error, Index, IndexedDef, Options, TableDef, Value, WriteTxn, io::Memory, record,
};

use crate::faulty::{Faulty, READ_TRIES};

record! {
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct Row => RowRef {
        pub author: u8,
        pub name: String,
        pub labels: Vec<u8>,
    }
}

const BY_AUTHOR: Index<Row, u8> = Index::new("by_author", |row| row.author);
const BY_NAME: Index<Row, String> = Index::new("by_name", |row| row.name.clone());
const BY_LABEL: Index<Row, u8> = Index::multi("by_label", |row| row.labels.clone());
const ROWS: IndexedDef<u64, Row> =
    IndexedDef::new(TableDef::new("rows"), &[&BY_AUTHOR, &BY_NAME, &BY_LABEL]);

/// A row whose encoding indexes the table it's inserted into.
struct Indexing<'t>(&'t WriteTxn, Row);

impl AsValue<Row> for Indexing<'_> {
    fn encode_into(self, out: &mut Vec<u8>) {
        const FRESH: IndexedDef<u64, Row> = IndexedDef::new(TableDef::new("fresh"), &[&BY_AUTHOR]);
        drop(self.0.indexed(FRESH));
        self.1.encode(out);
    }
}

fn random_row() -> Row {
    let name_len = rand::random_range(0..3);
    Row {
        author: rand::random_range(0..6),
        // Zero bytes and prefixes of one another exercise the part encoding.
        name: (0..name_len)
            .map(|_| ['\0', 'a', 'b'][rand::random_range(0..3)])
            .collect(),
        labels: (0..rand::random_range(0..4))
            .map(|_| rand::random_range(0..5))
            .collect(),
    }
}

/// Random changes in many transactions; after each, every kind of query
/// returns exactly what filtering the model does, in the same order.
#[test]
fn queries_match_filtering_every_row() {
    queries_match(&Db::in_memory(Options::default()).unwrap());
    #[cfg(feature = "cluster")]
    queries_match(&Db::open_dir(tachyon_db::io::MemoryDir::new(), Options::default()).unwrap());
}

fn queries_match(db: &Db) {
    let mut model = BTreeMap::<u64, Row>::new();
    for _ in 0..40 {
        let tx = db.begin_write().unwrap();
        let mut rows = tx.indexed(ROWS).unwrap();
        for _ in 0..rand::random_range(1..60) {
            let key = rand::random_range(0..200);
            match rand::random_range(0..20) {
                0 => {
                    let end = key + rand::random_range(0..20);
                    let removed = rows.remove_range(key..end).unwrap();
                    let before = model.len();
                    model.retain(|k, _| !(key..end).contains(k));
                    assert_eq!(usize::try_from(removed).unwrap(), before - model.len());
                }
                1 => {
                    let author = rand::random_range(0..6);
                    rows.retain(|_, row| row.author != author).unwrap();
                    model.retain(|_, row| row.author != author);
                }
                2..=6 => assert_eq!(rows.remove(key).unwrap(), model.remove(&key).is_some()),
                _ => {
                    let row = random_row();
                    let replaced = rows.insert(key, &row).unwrap();
                    assert_eq!(replaced, model.insert(key, row).is_some());
                }
            }
        }
        // Inside the transaction, through the write handle.
        let label = rand::random_range(0..5);
        let found: Vec<u64> = rows
            .eq(&BY_LABEL, label)
            .keys()
            .map(Result::unwrap)
            .collect();
        let expected: Vec<u64> = model
            .iter()
            .filter(|(_, row)| row.labels.contains(&label))
            .map(|(k, _)| *k)
            .collect();
        assert_eq!(found, expected);
        drop(rows);
        tx.commit().unwrap();

        let rx = db.begin_read();
        let rows = rx.indexed(ROWS).unwrap();
        let (author, label) = (rand::random_range(0..6), rand::random_range(0..5));

        let found: Vec<(u64, Row)> = rows
            .eq(&BY_AUTHOR, author)
            .and(&BY_LABEL, label)
            .map(Result::unwrap)
            .collect();
        let expected: Vec<(u64, Row)> = model
            .iter()
            .filter(|(_, row)| row.author == author && row.labels.contains(&label))
            .map(|(k, row)| (*k, row.clone()))
            .collect();
        assert_eq!(found, expected);

        let (low, high) = (rand::random_range(0..6), rand::random_range(0..6));
        let found: Vec<u64> = rows
            .by(&BY_AUTHOR, low..high)
            .keys()
            .rev()
            .map(Result::unwrap)
            .collect();
        let mut expected: Vec<(u8, u64)> = model
            .iter()
            .filter(|(_, row)| (low..high).contains(&row.author))
            .map(|(k, row)| (row.author, *k))
            .collect();
        expected.sort_unstable();
        let expected: Vec<u64> = expected.into_iter().rev().map(|(_, k)| k).collect();
        assert_eq!(found, expected);

        let name = random_row().name;
        let found: Vec<u64> = rows
            .by(&BY_NAME, name.clone()..=name.clone())
            .keys()
            .map(Result::unwrap)
            .collect();
        let expected: Vec<u64> = model
            .iter()
            .filter(|(_, row)| row.name == name)
            .map(|(k, _)| *k)
            .collect();
        assert_eq!(found, expected);
        rows.check().unwrap();
    }
    match db.check_integrity() {
        Ok(()) | Err(Error::Unsupported(_)) => {}
        Err(e) => panic!("{e}"),
    }
}

/// Indexes are built from rows already there, dropped once undeclared, and
/// deleted with their table, while plain handles can't change an indexed
/// table and an oversized index key changes nothing.
#[test]
fn indexes_follow_their_declaration() {
    const PLAIN: TableDef<u64, Row> = TableDef::new("rows");
    const ONLY_NAME: IndexedDef<u64, Row> = IndexedDef::new(PLAIN, &[&BY_NAME]);
    let db = Db::in_memory(Options::default()).unwrap();
    let rows: Vec<Row> = (0..300).map(|_| random_row()).collect();
    db.write(|tx| {
        tx.open(PLAIN)?
            .extend(rows.iter().enumerate().map(|(k, r)| (k as u64, r)))
    })
    .unwrap();

    let author = rows[0].author;
    let expected = rows.iter().filter(|row| row.author == author).count();
    db.write(|tx| {
        let early = tx.open(PLAIN)?;
        let indexed = tx.indexed(ROWS)?;
        assert_eq!(indexed.eq(&BY_AUTHOR, author).keys().count(), expected);
        drop(indexed);
        let mut early = early;
        assert!(matches!(
            early.insert(0, &rows[0]),
            Err(Error::TableIndexed(_))
        ));
        assert!(matches!(
            early.remove_range(0u64..),
            Err(Error::TableIndexed(_))
        ));
        Ok(())
    })
    .unwrap();
    assert_eq!(db.begin_read().list_tables().unwrap(), ["rows"]);

    let tx = db.begin_write().unwrap();
    let mut indexed = tx.indexed(ROWS).unwrap();
    let mut huge = rows[0].clone();
    huge.name = "x".repeat(4096);
    assert!(matches!(
        indexed.insert(0, &huge),
        Err(Error::KeyTooLarge { .. })
    ));
    assert_eq!(indexed.get(0).unwrap(), Some(rows[0].clone()));
    assert!(matches!(
        tx.table::<u64, Row>("a\0b"),
        Err(Error::InvalidName(_))
    ));
    drop(indexed);
    tx.commit().unwrap();

    db.write(|tx| tx.indexed(ONLY_NAME).map(drop)).unwrap();
    let rx = db.begin_read();
    let missing = rx.indexed(ROWS).unwrap().eq(&BY_AUTHOR, author).next();
    assert!(matches!(missing, Some(Err(Error::TableNotFound(_)))));
    let name = &rows[0].name;
    let named = rows.iter().filter(|row| &row.name == name).count();
    assert_eq!(
        rx.indexed(ONLY_NAME)
            .unwrap()
            .eq(&BY_NAME, name)
            .keys()
            .count(),
        named
    );
    drop(rx);

    db.write(|tx| tx.delete_table("rows").map(drop)).unwrap();
    db.write(|tx| {
        let rows = tx.indexed(ONLY_NAME)?;
        assert_eq!(rows.eq(&BY_NAME, name).keys().count(), 0);
        Ok(())
    })
    .unwrap();
    db.check_integrity().unwrap();
}

/// A handle opened before another changed the table's indexes can't change
/// it, an extractor panicking part-way through a build fails the
/// transaction, and `check` catches an index another extractor filled.
#[test]
fn indexes_stay_whole() {
    const PLAIN: TableDef<u64, Row> = TableDef::new("rows");
    const ONLY_NAME: IndexedDef<u64, Row> = IndexedDef::new(PLAIN, &[&BY_NAME]);
    const PANICKY: Index<Row, u8> = Index::new("panicky", |row| {
        assert_ne!(row.name, "panic", "extractor panicked");
        row.author
    });
    const UPPER: Index<Row, String> = Index::new("by_name", |row| row.name.to_uppercase());
    let db = Db::in_memory(Options::default()).unwrap();
    db.write(|tx| tx.open(PLAIN)?.extend((0..300).map(|k| (k, random_row()))))
        .unwrap();

    db.write(|tx| {
        let mut stale = tx.indexed(ONLY_NAME)?;
        drop(tx.indexed(ROWS)?);
        let row = random_row();
        assert!(matches!(stale.insert(0, &row), Err(Error::TableIndexed(_))));
        tx.indexed(ROWS)?.insert(0, &row).map(drop)
    })
    .unwrap();
    db.begin_read().indexed(ROWS).unwrap().check().unwrap();

    let tx = db.begin_write().unwrap();
    let panics = Row {
        name: "panic".into(),
        ..random_row()
    };
    tx.indexed(ROWS).unwrap().insert(u64::MAX, &panics).unwrap();
    let build = || tx.indexed(IndexedDef::new(PLAIN, &[&PANICKY])).map(drop);
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(build)).is_err());
    assert!(matches!(tx.commit(), Err(Error::TransactionFailed)));

    let lower = Row {
        name: "a".into(),
        ..random_row()
    };
    // A fresh key: replacing a row already named "a" would leave its entry right.
    db.write(|tx| {
        tx.indexed(IndexedDef::new(PLAIN, &[&UPPER]))?
            .insert(u64::MAX, &lower)
            .map(drop)
    })
    .unwrap();
    assert!(matches!(
        db.begin_read().indexed(ONLY_NAME).unwrap().check(),
        Err(Error::Corruption(_))
    ));

    let tx = db.begin_write().unwrap();
    let mut fresh = tx.open(TableDef::<u64, Row>::new("fresh")).unwrap();
    let indexing = Indexing(&tx, random_row());
    assert!(matches!(
        fresh.insert(0, indexing),
        Err(Error::TableIndexed(_))
    ));
}

/// Deleting or renaming a table with its indexes is one change: cut short by
/// the storage, it can't be committed in part.
#[test]
fn a_change_of_table_and_indexes_never_commits_in_part() {
    // So long that the table and its indexes lie on several catalog pages.
    let name: &'static str = "r".repeat(700).leak();
    let def = IndexedDef::new(TableDef::new(name), &[&BY_AUTHOR, &BY_LABEL, &BY_NAME]);
    let disk = Faulty::new(Memory::new());
    let options = Options {
        cache_bytes: 0,
        ..Options::default()
    };
    let db = Db::open_with(disk.clone(), options).unwrap();
    db.write(|tx| {
        for i in 0..4 {
            tx.table::<u64, u64>(&format!("{i:a<900}"))?;
        }
        tx.indexed(def)?.insert(1, random_row()).map(drop)
    })
    .unwrap();
    for rename in [false, true] {
        for reads in 0.. {
            let tx = db.begin_write().unwrap();
            disk.fail_reads(reads, READ_TRIES);
            let result = if rename {
                tx.rename_table(name, "zzz")
            } else {
                tx.delete_table(name)
            };
            disk.fail_reads(0, 0);
            if result.is_ok() {
                break;
            }
            // Failing before it changed anything leaves it usable.
            drop(tx.commit());
            db.read(|rx| rx.indexed(def)?.check()).unwrap();
        }
    }
}
