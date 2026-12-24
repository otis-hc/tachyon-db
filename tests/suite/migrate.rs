//! Changing tables in place: record versions, conversions, renames, and
//! migrations that run once.

use std::collections::BTreeMap;

use tachyon_db::{Db, Error, Index, IndexedDef, Migration, Options, TableDef, record};

record! {
    pub struct UserV1 as "User" => UserV1Ref { pub id: u64, pub name: String }
}

record! {
    pub struct UserV2 as "User" => UserV2Ref { pub id: u64, pub name: String }
    version 2 { pub email: Option<String> }
}

record! {
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct User => UserRef { pub id: u64, pub name: String }
    version 2 { pub email: Option<String> }
    version 3 { pub age: Option<u8>, pub tags: Option<Vec<String>> }
}

/// Up to a few pages, so some rows are stored as blobs.
fn text() -> String {
    let len = [rand::random_range(0..40), rand::random_range(0..12_000)][rand::random_range(0..2)];
    (0..len)
        .map(|_| rand::random_range(b'a'..=b'z') as char)
        .collect()
}

fn maybe<T>(value: impl FnOnce() -> T) -> Option<T> {
    rand::random::<bool>().then(value)
}

/// Rows written by each version read back under the newest, with the fields
/// they predate as `None`; reads can't add version bytes, an open blob writer
/// only delays it, and older declarations no longer open once a table is
/// written by a newer one.
#[test]
fn versions_add_fields_to_existing_rows() {
    let db = Db::in_memory(Options::default()).unwrap();
    let mut model = BTreeMap::new();
    let random_user = |id| User {
        id,
        name: text(),
        email: None,
        age: None,
        tags: None,
    };

    db.write(|tx| {
        let mut users = tx.table::<u64, UserV1>("users")?;
        for id in 0..rand::random_range(50..300) {
            let mut user = random_user(id);
            if id == 0 {
                user.name = rand::random::<u64>().to_string().repeat(65_536);
            }
            users.insert(
                id,
                UserV1 {
                    id,
                    name: user.name.clone(),
                },
            )?;
            model.insert(id, user);
        }
        Ok(())
    })
    .unwrap();
    let read_as_v2 = db.read(|rx| rx.table::<u64, UserV2>("users").map(drop));
    assert!(matches!(read_as_v2, Err(Error::TypeMismatch { .. })));

    db.write(|tx| {
        let mut blobs = tx.table::<u64, [u8]>("blobs")?;
        let writer = blobs.writer(0)?;
        let blocked = tx.table::<u64, UserV2>("users").map(drop);
        assert!(matches!(blocked, Err(Error::BlobWriterOpen)));
        drop(writer);
        let mut users = tx.table::<u64, UserV2>("users")?;
        for _ in 0..rand::random_range(1..100) {
            let id = rand::random_range(0..400);
            let user = User {
                email: maybe(text),
                ..random_user(id)
            };
            let v2 = UserV2 {
                id,
                name: user.name.clone(),
                email: user.email.clone(),
            };
            users.insert(id, v2)?;
            model.insert(id, user);
        }
        Ok(())
    })
    .unwrap();
    db.write(|tx| {
        let mut users = tx.table::<u64, User>("users")?;
        for _ in 0..rand::random_range(1..100) {
            let id = rand::random_range(0..400);
            let user = User {
                email: maybe(text),
                age: maybe(rand::random),
                tags: maybe(|| (0..rand::random_range(0..4)).map(|_| text()).collect()),
                ..random_user(id)
            };
            users.insert(id, &user)?;
            model.insert(id, user);
        }
        Ok(())
    })
    .unwrap();

    let rx = db.begin_read();
    let users = rx.table::<u64, User>("users").unwrap();
    let stored: BTreeMap<_, _> = users.range::<u64, _>(..).map(Result::unwrap).collect();
    assert_eq!(stored, model);
    for (id, user) in &model {
        let view = users.get_ref(*id).unwrap().unwrap();
        let view = view.value().unwrap();
        assert_eq!(
            view.email().unwrap().map(Result::unwrap),
            user.email.as_deref()
        );
        assert_eq!(view.age().unwrap(), user.age);
        let age = users.field_reader(*id, "age").unwrap().unwrap();
        assert_eq!(age.is_empty(), user.age.is_none());
    }
    for older in [
        rx.table::<u64, UserV1>("users").map(drop),
        rx.table::<u64, UserV2>("users").map(drop),
    ] {
        assert!(matches!(older, Err(Error::TypeMismatch { .. })));
    }
    db.check_integrity().unwrap();
}

record! {
    pub struct ItemV1 as "Item" => ItemV1Ref { pub name: String, pub price: u32 }
}

record! {
    #[derive(Debug, PartialEq, Eq)]
    pub struct Item => ItemRef { pub name: String, pub cents: u64 }
}

const OLD_BY_NAME: Index<ItemV1, String> = Index::new("by_name", |item| item.name.clone());
const BY_NAME: Index<Item, String> = Index::new("by_name", |item| item.name.clone());
const BY_PRICE: Index<Item, u64> = Index::new("by_price", |item| item.cents);
const OLD_ITEMS: IndexedDef<u64, ItemV1> = IndexedDef::new(TableDef::new("items"), &[&OLD_BY_NAME]);
const ITEMS: IndexedDef<u64, Item> =
    IndexedDef::new(TableDef::new("items"), &[&BY_NAME, &BY_PRICE]);
const GOODS: IndexedDef<u64, Item> =
    IndexedDef::new(TableDef::new("goods"), &[&BY_NAME, &BY_PRICE]);

/// A conversion that fails leaves the table as it was; one that succeeds
/// rewrites every row it keeps, and a rename carries the rebuilt indexes,
/// or, with a name too long for one of them, none of them.
#[test]
fn convert_retypes_rows_and_rename_moves_indexes() {
    let db = Db::in_memory(Options::default()).unwrap();
    let old: BTreeMap<u64, (String, u32)> = (0..rand::random_range(1..500))
        .map(|id| (id, (format!("{:x}", rand::random::<u16>()), rand::random())))
        .collect();
    db.write(|tx| {
        let mut items = tx.indexed(OLD_ITEMS)?;
        for (id, (name, price)) in &old {
            items.insert(
                *id,
                ItemV1 {
                    name: name.clone(),
                    price: *price,
                },
            )?;
        }
        Ok(())
    })
    .unwrap();

    let tx = db.begin_write().unwrap();
    let failed = tx.convert(OLD_ITEMS.table(), ITEMS.table(), |_, _| {
        Err::<Option<(u64, Item)>, _>(Error::InvalidName("stop".to_owned()))
    });
    assert!(matches!(failed, Err(Error::InvalidName(_))));
    assert!(matches!(tx.commit(), Err(Error::TransactionFailed)));

    let kept = db
        .write(|tx| {
            tx.convert(OLD_ITEMS.table(), ITEMS.table(), |id, item| {
                let cents = u64::from(item.price) * 100;
                let item = Item {
                    name: item.name,
                    cents,
                };
                Ok(cents.is_multiple_of(200).then_some((id, item)))
            })
        })
        .unwrap();
    let expected: BTreeMap<u64, (String, u64)> = old
        .into_iter()
        .filter(|(_, (_, price))| price.is_multiple_of(2))
        .map(|(id, (name, price))| (id, (name, u64::from(price) * 100)))
        .collect();
    assert_eq!(kept, expected.len() as u64);

    db.write(|tx| tx.indexed(ITEMS).map(drop)).unwrap();
    // Fits the 1024-byte key limit with `\0by_name`, not with `\0by_price`.
    let overlong = "x".repeat(1016);
    db.write(|tx| {
        let renamed = tx.rename_table("items", &overlong);
        assert!(matches!(renamed, Err(Error::KeyTooLarge { .. })));
        Ok(())
    })
    .unwrap();
    db.write(|tx| {
        assert!(tx.rename_table("items", "goods")?);
        tx.table::<u64, u64>("items")?;
        assert!(matches!(
            tx.rename_table("goods", "items"),
            Err(Error::TableExists(_))
        ));
        tx.delete_table("items").map(drop)
    })
    .unwrap();

    let rx = db.begin_read();
    assert_eq!(rx.list_tables().unwrap(), ["goods"]);
    let goods = rx.indexed(GOODS).unwrap();
    for (id, (name, cents)) in &expected {
        let found: Vec<(u64, Item)> = goods.eq(&BY_NAME, name).map(Result::unwrap).collect();
        assert!(found.contains(&(
            *id,
            Item {
                name: name.clone(),
                cents: *cents
            }
        )));
    }
    db.check_integrity().unwrap();
}

fn increment(tx: &tachyon_db::WriteTxn) -> tachyon_db::Result<()> {
    let mut counter = tx.table::<str, u64>("counter")?;
    let n = counter.get("n")?.unwrap_or(0);
    counter.insert("n", n + 1).map(drop)
}

const STEPS: &[Migration] = &[
    Migration::new("one", increment),
    Migration::new("two", increment),
    Migration::new("three", increment),
    Migration::new("four", increment),
];

/// Steps run once each, in order, from wherever the database is; a failing
/// step is rolled back alone, a history that doesn't match is refused, and one
/// without tables still keeps another database's from being copied over it.
#[test]
fn migrations_run_once_in_order() {
    let db = Db::in_memory(Options::default()).unwrap();
    let count = |db: &Db| {
        db.read(|rx| rx.table::<str, u64>("counter")?.get("n"))
            .unwrap()
    };

    let first = rand::random_range(0..=STEPS.len());
    assert_eq!(db.migrate(&STEPS[..first]).unwrap(), first);
    assert_eq!(db.migrate(STEPS).unwrap(), STEPS.len() - first);
    assert_eq!(db.migrate(STEPS).unwrap(), 0);
    assert_eq!(count(&db), Some(STEPS.len() as u64));

    let failing = Migration::new("fails", |tx| {
        increment(tx)?;
        Err(Error::TableNotFound("missing".to_owned()))
    });
    let with_failing = [STEPS, &[failing]].concat();
    assert!(matches!(
        db.migrate(&with_failing),
        Err(Error::TableNotFound(_))
    ));
    assert_eq!(count(&db), Some(STEPS.len() as u64));

    let swapped = [STEPS[1], STEPS[0], STEPS[2], STEPS[3]];
    assert!(matches!(
        db.migrate(&swapped),
        Err(Error::MigrationMismatch { step: 1, .. })
    ));
    let older = &STEPS[..STEPS.len() - 1];
    assert!(matches!(
        db.migrate(older),
        Err(Error::MigrationMismatch {
            step: 4,
            declared: None,
            ..
        })
    ));
    assert_eq!(
        db.read(tachyon_db::ReadTxn::list_tables).unwrap(),
        ["counter"]
    );

    let target = Db::in_memory(Options::default()).unwrap();
    target
        .migrate(&[Migration::new("nothing", |_| Ok(()))])
        .unwrap();
    assert!(matches!(db.copy_to(&target), Err(Error::InvalidOptions(_))));
}
