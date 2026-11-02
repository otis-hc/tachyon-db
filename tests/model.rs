//! Model-based test: random transactions run against the engine and a
//! `BTreeMap`; any difference is a bug. Old snapshots are checked too.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "tests report failure by panicking"
)]

mod common;

use common::{Model, TABLE, contents, random_key, random_op};
use tachyon_db::{Db, Durability, Options, ReadTxn, io::Memory};

const ROUNDS: usize = 400;

fn open(mem: &Memory) -> Db {
    let durability = if rand::random_bool(0.5) {
        Durability::Immediate
    } else {
        Durability::Eventual
    };
    let options = Options {
        durability,
        // Small enough that eviction runs constantly.
        cache_bytes: 64 << 10,
        ..Options::default()
    };
    Db::open_with(mem.clone(), options).unwrap()
}

fn check_queries(rx: &ReadTxn, model: &Model) {
    let Ok(table) = rx.table::<str, [u8]>(TABLE) else {
        assert!(model.is_empty());
        return;
    };
    assert_eq!(table.len(), u64::try_from(model.len()).unwrap());
    let key = random_key();
    assert_eq!(table.get(&key).unwrap().as_ref(), model.get(&key));
    let found = table.get_ref(&key).unwrap();
    assert_eq!(
        found.as_ref().map(|entry| entry.value_bytes().unwrap()),
        model.get(&key).map(|v| &v[..])
    );

    let (mut lo, mut hi) = (random_key(), random_key());
    if lo > hi {
        std::mem::swap(&mut lo, &mut hi);
    }
    let got: Model = table
        .range(lo.as_str()..hi.as_str())
        .collect::<Result<_, _>>()
        .unwrap();
    let want: Model = model
        .range(lo.clone()..hi.clone())
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(got, want);
    let refs: Vec<_> = table
        .range(lo.as_str()..hi.as_str())
        .refs()
        .rev()
        .map(Result::unwrap)
        .collect();
    assert_eq!(refs.len(), want.len());
    for (entry, (k, v)) in refs.iter().zip(want.iter().rev()) {
        assert_eq!(entry.key().unwrap(), k);
        assert_eq!(entry.value().unwrap(), v);
    }

    // Both ends at once meet in the middle without overlap.
    let (mut front, mut back) = (Vec::new(), Vec::new());
    let mut both = table.range(lo.as_str()..hi.as_str());
    loop {
        let item = if rand::random_bool(0.5) {
            both.next().map(|kv| front.push(kv.unwrap()))
        } else {
            both.next_back().map(|kv| back.push(kv.unwrap()))
        };
        if item.is_none() {
            break;
        }
    }
    front.extend(back.into_iter().rev());
    assert_eq!(front, want.into_iter().collect::<Vec<_>>());

    let prefix: String = lo.chars().take(2).collect();
    let prefix = prefix.as_str();
    let got: Model = table.prefix(prefix).collect::<Result<_, _>>().unwrap();
    let want: Model = model
        .iter()
        .filter(|(k, _)| k.starts_with(prefix))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(got, want);

    let first = model.first_key_value().map(|(k, v)| (k.clone(), v.clone()));
    let last = model.last_key_value().map(|(k, v)| (k.clone(), v.clone()));
    assert_eq!(table.first().unwrap(), first);
    assert_eq!(table.last().unwrap(), last);
}

#[test]
fn matches_btreemap() {
    let mem = Memory::new();
    let mut db = open(&mem);
    let mut model = Model::new();
    let mut snapshot: Option<(ReadTxn, Model)> = None;

    for round in 0..ROUNDS {
        let tx = db.begin_write().unwrap();
        let mut next = model.clone();
        for _ in 0..rand::random_range(1..40) {
            random_op(&tx, &mut next);
        }
        // The transaction sees its own writes.
        let key = random_key();
        assert_eq!(
            tx.table::<str, [u8]>(TABLE)
                .unwrap()
                .get(&key)
                .unwrap()
                .as_ref(),
            next.get(&key)
        );
        if rand::random_bool(0.9) {
            tx.commit().unwrap();
            model = next;
        } else {
            tx.abort();
        }

        check_queries(&db.begin_read(), &model);
        if let Some((rx, frozen)) = &snapshot {
            check_queries(rx, frozen);
        }
        if rand::random_bool(0.05) {
            snapshot = Some((db.begin_read(), model.clone()));
        }
        if rand::random_bool(0.1) {
            db.sync().unwrap();
        }
        if (round + 1).is_multiple_of(50) {
            assert_eq!(contents(&db), model);
            db.check_integrity().unwrap();
        }
        if rand::random_bool(0.02) {
            snapshot = None;
            drop(db);
            db = open(&mem);
        }
    }

    // Deleting everything returns every page: the file stops growing.
    drop(snapshot);
    let tx = db.begin_write().unwrap();
    assert!(tx.delete_table(TABLE).unwrap());
    tx.commit().unwrap();
    db.sync().unwrap();
    db.check_integrity().unwrap();
    assert_eq!(db.begin_read().list_tables().unwrap(), Vec::<String>::new());
}
