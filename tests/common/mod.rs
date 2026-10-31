//! Helpers shared by the integration tests.

use std::collections::BTreeMap;

use tachyon_db::{Db, Error, WriteTxn};

pub(crate) type Model = BTreeMap<String, Vec<u8>>;

pub(crate) const TABLE: &str = "t";

/// Mostly small values, some past the inline limit, a few multi-chunk blobs.
pub(crate) fn random_value() -> Vec<u8> {
    let len = match rand::random_range(0..100) {
        0..85 => rand::random_range(0..64),
        85..98 => rand::random_range(64..5000),
        _ if cfg!(miri) => rand::random_range(5000..20_000),
        _ => rand::random_range(5000..600_000),
    };
    let mut value = vec![0; len];
    rand::fill(&mut value[..]);
    value
}

/// Hex keys, so short prefixes select real subsets.
pub(crate) fn random_key() -> String {
    format!("{:x}", rand::random_range(0..4096u32))
}

/// Applies a random change to both the transaction and `model`.
pub(crate) fn random_op(tx: &WriteTxn, model: &mut Model) {
    let mut table = tx.table::<str, [u8]>(TABLE).unwrap();
    let key = random_key();
    match rand::random_range(0..100) {
        0..70 => {
            let value = random_value();
            let replaced = table.insert(&key, &value).unwrap();
            assert_eq!(replaced, model.insert(key, value).is_some());
        }
        70..94 => assert_eq!(table.remove(&key).unwrap(), model.remove(&key).is_some()),
        94..96 => assert_eq!(table.pop_first().unwrap(), model.pop_first()),
        96..98 => assert_eq!(table.pop_last().unwrap(), model.pop_last()),
        98 => {
            let end = random_key();
            let removed = table.remove_range(key.as_str()..end.as_str()).unwrap();
            let before = model.len();
            model.retain(|k, _| !(key.as_str()..end.as_str()).contains(&k.as_str()));
            assert_eq!(removed, u64::try_from(before - model.len()).unwrap());
        }
        _ => {
            let keep = |k: &String, v: &Vec<u8>| (k.len() + v.len()).is_multiple_of(3);
            let before = model.len();
            model.retain(|k, v| keep(k, v));
            let removed = table.retain(keep).unwrap();
            assert_eq!(removed, u64::try_from(before - model.len()).unwrap());
        }
    }
}

/// Everything in the table, or nothing if it does not exist yet.
pub(crate) fn contents(db: &Db) -> Model {
    let rx = db.begin_read();
    match rx.table::<str, [u8]>(TABLE) {
        Ok(table) => table.iter().collect::<Result<_, _>>().unwrap(),
        Err(Error::TableNotFound(_)) => Model::new(),
        Err(e) => panic!("{e}"),
    }
}
