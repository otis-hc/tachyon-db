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

/// Applies a random insert or remove to both the transaction and `model`.
pub(crate) fn random_op(tx: &mut WriteTxn, model: &mut Model) {
    let mut table = tx.table::<str, [u8]>(TABLE).unwrap();
    let key = random_key();
    if rand::random_bool(0.7) {
        let value = random_value();
        table.insert(&key, &value).unwrap();
        model.insert(key, value);
    } else {
        assert_eq!(table.remove(&key).unwrap(), model.remove(&key).is_some());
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
