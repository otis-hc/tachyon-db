//! The record shared by the `record` and `size` benches.

use tachyon_db::record;

record! {
    /// A typical row: a few numbers, short text and a short list.
    #[derive(Clone)]
    pub(crate) struct Account => AccountRef {
        pub(crate) id: u64,
        pub(crate) created: u64,
        pub(crate) balance: i64,
        pub(crate) age: u32,
        pub(crate) active: bool,
        pub(crate) name: String,
        pub(crate) email: String,
        pub(crate) tags: Vec<String>,
    }
}

fn random_text(len: usize) -> String {
    (0..len)
        .map(|_| char::from(rand::random_range(b'a'..=b'z')))
        .collect()
}

pub(crate) fn random_account(id: u64) -> Account {
    Account {
        id,
        created: rand::random(),
        balance: rand::random(),
        age: rand::random_range(18..90),
        active: rand::random(),
        name: random_text(rand::random_range(6..16)),
        email: random_text(rand::random_range(12..28)),
        tags: (0..rand::random_range(0..4))
            .map(|_| random_text(5))
            .collect(),
    }
}
