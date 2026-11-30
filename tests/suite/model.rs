//! Model-based test: random transactions run against the engine and a
//! `BTreeMap`; any difference is a bug. Old snapshots are checked too.

use tachyon_db::{Db, Durability, Options, ReadTxn, io::Memory};

use crate::common::{Model, TABLE, contents, random_key, random_txn};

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

pub(crate) fn check_queries(rx: &ReadTxn, model: &Model) {
    let Ok(table) = rx.table::<str, [u8]>(TABLE) else {
        assert!(model.is_empty());
        return;
    };
    assert_eq!(table.len().unwrap(), u64::try_from(model.len()).unwrap());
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
        let mut next = model.clone();
        let tx = random_txn(&db, &mut next, rand::random_range(1..40));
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

/// Readers on other threads keep whole snapshots while the writer rewrites,
/// deletes, compacts and syncs: each commit stamps every row it keeps with
/// one version, so a page reused under a reader shows up as a mix.
#[test]
fn readers_on_other_threads_see_whole_commits() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let stamp = |key: u64, version: u64| (key ^ version).to_le_bytes()[0];
    let db = open(&Memory::new());
    let done = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (db, done) = (db.clone(), Arc::clone(&done));
            std::thread::spawn(move || {
                let mut reads = 0_u64;
                while !done.load(Ordering::Relaxed) {
                    let rx = db.begin_read();
                    let Ok(table) = rx.table::<u64, [u8]>(TABLE) else {
                        continue;
                    };
                    let mut versions = std::collections::BTreeSet::new();
                    for entry in &table {
                        let (key, value) = entry.unwrap();
                        let version = u64::from_le_bytes(value[..8].try_into().unwrap());
                        assert!(value[8..].iter().all(|&b| b == stamp(key, version)));
                        versions.insert(version);
                    }
                    assert!(versions.len() <= 1, "rows of commits {versions:?}");
                    reads += 1;
                }
                reads
            })
        })
        .collect();

    for version in 0..300_u64 {
        db.write(|tx| {
            let mut table = tx.table::<u64, [u8]>(TABLE)?;
            table.retain(|_, _| rand::random_bool(0.8))?;
            for key in 0..rand::random_range(50..400) {
                // Some past the inline limit, so blobs get reused too.
                let len = if rand::random_bool(0.05) { 9000 } else { 40 };
                let mut value = version.to_le_bytes().to_vec();
                value.resize(len, stamp(key, version));
                table.insert(key, value)?;
            }
            table.retain(|_, v| v[..8] == version.to_le_bytes())
        })
        .unwrap();
        if rand::random_bool(0.1) {
            db.sync().unwrap();
        }
        if rand::random_bool(0.04) {
            db.compact().unwrap();
        }
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.join().unwrap() > 0);
    }
    db.check_integrity().unwrap();
}
