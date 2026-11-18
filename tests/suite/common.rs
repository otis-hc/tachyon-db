//! Helpers shared by the tests: random data, options, a model of one table,
//! and the layout of a file's first pages.

use std::{collections::BTreeMap, path::PathBuf};

use tachyon_db::{
    Db, Encryption, EncryptionKey, Error, Options, Protection, Provider, WriteTxn, io::Memory,
};

pub(crate) type Model = BTreeMap<String, Vec<u8>>;

pub(crate) const TABLE: &str = "t";
pub(crate) const PAGE: usize = 4096;
/// Past the header and the two copies of each meta slot.
pub(crate) const FIRST_DATA_PAGE: usize = 5;
/// Where a mirror's second copy of page 0 goes, at 4 KiB pages.
pub(crate) const MIRROR_DISTANCE: usize = 256;
/// What the code can repair for certain, wherever in a page they land.
pub(crate) const BAD_BYTES_PER_PAGE: usize = 16;

pub(crate) fn bytes(len: usize) -> Vec<u8> {
    let mut out = vec![0; len];
    rand::fill(&mut out[..]);
    out
}

pub(crate) fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// A unique path in the temp directory.
pub(crate) fn temp_path(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!("tachyon-{tag}-{:x}.db", rand::random::<u64>()))
}

/// Whole or partial pages in `image`.
pub(crate) const fn pages(image: &[u8]) -> usize {
    image.len().div_ceil(PAGE)
}

pub(crate) fn page(image: &[u8], page: usize) -> &[u8] {
    &image[page * PAGE..][..PAGE]
}

pub(crate) fn page_mut(image: &mut [u8], page: usize) -> &mut [u8] {
    &mut image[page * PAGE..][..PAGE]
}

/// The commit a meta page of a plain 4 KiB file holds.
pub(crate) fn meta_txn(image: &[u8], page: usize) -> u64 {
    u64::from_le_bytes(self::page(image, page)[8..16].try_into().unwrap())
}

/// The meta pages of the newest slot, then the older one's.
pub(crate) fn meta_slots(image: &[u8]) -> [[usize; 2]; 2] {
    if meta_txn(image, 1) > meta_txn(image, 2) {
        [[1, 3], [2, 4]]
    } else {
        [[2, 4], [1, 3]]
    }
}

/// Up to [`BAD_BYTES_PER_PAGE`] flipped bits in every page.
pub(crate) fn rot(image: &mut [u8]) {
    for page in image.chunks_mut(PAGE) {
        for _ in 0..rand::random_range(1..=BAD_BYTES_PER_PAGE) {
            page[rand::random_range(0..page.len())] ^= 1 << rand::random_range(0..8);
        }
    }
}

pub(crate) const fn is_first_copy(page: usize) -> bool {
    page & (2 * MIRROR_DISTANCE - 1) < MIRROR_DISTANCE
}

pub(crate) fn random_protection() -> Protection {
    [Protection::None, Protection::Ecc, Protection::Mirror][rand::random_range(0..3)]
}

/// The modes that keep pages where they are, unlike a mirror.
pub(crate) fn none_or_ecc() -> Protection {
    [Protection::None, Protection::Ecc][rand::random_range(0..2)]
}

/// Every provider and cipher in the build, each with a fresh key.
pub(crate) fn every_cipher() -> impl Iterator<Item = Encryption> {
    Provider::ALL.iter().flat_map(|&provider| {
        provider.ciphers().iter().map(move |&cipher| Encryption {
            key: EncryptionKey::new(rand::random()),
            provider,
            cipher,
        })
    })
}

/// No encryption, then each provider in the build with its default cipher.
pub(crate) fn plain_and_each_provider() -> impl Iterator<Item = Option<Encryption>> {
    let keyed = Provider::ALL
        .iter()
        .map(|&p| Some(Encryption::new(EncryptionKey::new(rand::random()), p)));
    std::iter::once(None).chain(keyed)
}

/// A plain file half the time, else any cipher in the build.
pub(crate) fn random_encryption() -> Option<Encryption> {
    let ciphers: Vec<Encryption> = every_cipher().collect();
    ciphers
        .get(rand::random_range(0..2 * ciphers.len().max(1)))
        .cloned()
}

/// `protection`, and encryption half the time.
pub(crate) fn options(protection: Protection) -> Options {
    Options {
        protection,
        encryption: random_encryption(),
        ..Options::default()
    }
}

/// Mostly small values, some past the inline limit, a few multi-chunk blobs.
pub(crate) fn random_value() -> Vec<u8> {
    bytes(match rand::random_range(0..100) {
        0..85 => rand::random_range(0..64),
        85..98 => rand::random_range(64..5000),
        _ => rand::random_range(5000..600_000),
    })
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
            assert_eq!(removed, (before - model.len()) as u64);
        }
        _ => {
            let keep = |k: &String, v: &Vec<u8>| (k.len() + v.len()).is_multiple_of(3);
            let before = model.len();
            model.retain(|k, v| keep(k, v));
            assert_eq!(table.retain(keep).unwrap(), (before - model.len()) as u64);
        }
    }
}

/// `ops` random changes, uncommitted.
pub(crate) fn random_txn(db: &Db, model: &mut Model, ops: usize) -> WriteTxn {
    let tx = db.begin_write().unwrap();
    for _ in 0..ops {
        random_op(&tx, model);
    }
    tx
}

/// Commits `ops` random changes.
pub(crate) fn commit_random(db: &Db, model: &mut Model, ops: usize) {
    random_txn(db, model, ops).commit().unwrap();
}

/// A database with a few commits of history, and what it holds.
pub(crate) fn filled(options: &Options) -> (Memory, Model) {
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    let mut model = Model::new();
    for _ in 0..8 {
        commit_random(&db, &mut model, 40);
    }
    (mem, model)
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

/// Checks that `db` holds `model`, whole and with nothing to report, and that
/// it takes another commit; returns what it holds after that.
pub(crate) fn assert_whole(db: &Db, model: Model) -> Model {
    assert_eq!(db.recovery(), None);
    assert_eq!(contents(db), model);
    db.check_integrity().unwrap();
    let mut next = model;
    commit_random(db, &mut next, 1);
    assert_eq!(contents(db), next);
    db.check_integrity().unwrap();
    next
}
