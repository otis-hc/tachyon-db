//! Encrypted files: what reaches the disk, and what tampering achieves.
//! Runs over every provider and cipher in the build.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::as_conversions,
    reason = "tests report failure by panicking"
)]

use std::io::{Read, Seek, SeekFrom, Write};

use tachyon_db::{
    Cipher, Db, Encryption, EncryptionKey, Error, Options, Provider, TableDef,
    io::{IoBackend, Memory, PageWrite},
};

const ROWS: TableDef<u64, [u8]> = TableDef::new("rows");
const PAGE: usize = 4096;
/// Past the header and the two copies of each meta slot.
const FIRST_DATA_PAGE: usize = 5;

fn every_cipher() -> impl Iterator<Item = Encryption> {
    Provider::ALL.iter().flat_map(|&provider| {
        provider.ciphers().iter().map(move |&cipher| Encryption {
            key: EncryptionKey::new(rand::random()),
            provider,
            cipher,
        })
    })
}

fn options(encryption: &Encryption) -> Options {
    Options {
        encryption: Some(encryption.clone()),
        ..Options::default()
    }
}

fn bytes(len: usize) -> Vec<u8> {
    let mut out = vec![0; len];
    rand::fill(&mut out[..]);
    out
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

fn page_of_mut(file: &mut [u8], page: usize) -> &mut [u8] {
    &mut file[page * PAGE..(page + 1) * PAGE]
}

/// A marker in a key, a small value, a blob and a table name, and every
/// on-disk structure's magic, must all be absent from the raw file.
#[test]
fn nothing_readable_reaches_the_disk() {
    for encryption in every_cipher() {
        let marker = hex(&bytes(16));
        let table: TableDef<str, [u8]> = TableDef::new("secret_table_name");
        let value = marker.as_bytes().repeat(3);
        let blob = marker.as_bytes().repeat(2000);
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options(&encryption)).unwrap();
        db.write(|tx| {
            let mut rows = tx.open(table)?;
            rows.insert(marker.as_str(), value.as_slice())?;
            rows.insert("blob", blob.as_slice())?;
            Ok(())
        })
        .unwrap();

        let file = mem.to_bytes();
        for needle in [
            marker.as_bytes(),
            b"secret_table_name",
            b"TACHYDB",
            b"TACHMETA",
        ] {
            assert!(!contains(&file, needle), "{encryption:?}");
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::new(), |out, b| out + &format!("{b:02x}"))
}

#[test]
fn reopens_with_the_key_only() {
    for encryption in every_cipher() {
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options(&encryption)).unwrap();
        let (value, blob) = (bytes(50), bytes(300_000));
        db.write(|tx| {
            let mut rows = tx.open(ROWS)?;
            rows.insert(1, value.as_slice())?;
            rows.insert(2, blob.as_slice())?;
            Ok(())
        })
        .unwrap();
        drop(db);

        let mut wrong = encryption.clone();
        wrong.key = EncryptionKey::new(rand::random());
        let open = |o| Db::open_with(mem.clone(), o);
        assert!(matches!(open(options(&wrong)), Err(Error::WrongKey)));
        assert!(matches!(
            open(Options::default()),
            Err(Error::Corruption(_))
        ));

        let db = open(options(&encryption)).unwrap();
        db.check_integrity().unwrap();
        let rx = db.begin_read();
        let rows = rx.open(ROWS).unwrap();
        assert_eq!(rows.get(1).unwrap(), Some(value));
        assert_eq!(rows.get(2).unwrap(), Some(blob));
    }
}

#[test]
fn plain_files_refuse_a_key() {
    let Some(encryption) = every_cipher().next() else {
        return;
    };
    let mem = Memory::new();
    drop(Db::open_with(mem.clone(), Options::default()).unwrap());
    assert!(matches!(
        Db::open_with(mem, options(&encryption)),
        Err(Error::InvalidOptions(_))
    ));
}

/// Every provider writes the same format, so each opens the others' files.
#[test]
fn providers_share_one_format() {
    for encryption in every_cipher() {
        let mem = Memory::new();
        let (value, blob) = (bytes(50), bytes(300_000));
        let db = Db::open_with(mem.clone(), options(&encryption)).unwrap();
        db.write(|tx| {
            let mut rows = tx.open(ROWS)?;
            rows.insert(1, value.as_slice())?;
            rows.insert(2, blob.as_slice())?;
            Ok(())
        })
        .unwrap();
        drop(db);

        let readers = Provider::ALL
            .iter()
            .filter(|p| p.ciphers().contains(&encryption.cipher));
        for &provider in readers {
            let mut other = encryption.clone();
            other.provider = provider;
            let db = Db::open_with(mem.clone(), options(&other)).unwrap();
            db.check_integrity().unwrap();
            let rx = db.begin_read();
            let rows = rx.open(ROWS).unwrap();
            assert_eq!(rows.get(2).unwrap().as_ref(), Some(&blob));
        }
    }
}

#[test]
fn opening_needs_the_files_cipher() {
    let lacks = |c| Provider::ALL.iter().find(|p| !p.ciphers().contains(&c));
    for encryption in every_cipher() {
        if let Some(&provider) = lacks(encryption.cipher) {
            let mem = Memory::new();
            drop(Db::open_with(mem.clone(), options(&encryption)).unwrap());
            let other = Encryption {
                provider,
                ..encryption
            };
            assert!(matches!(
                Db::open_with(mem, options(&other)),
                Err(Error::InvalidOptions(_))
            ));
        }
    }
}

/// `copy_to` encrypts, decrypts and changes keys.
#[test]
fn copy_to_converts_between_keys() {
    for encryption in every_cipher() {
        let value = bytes(300_000);
        let source = Db::in_memory(Options::default()).unwrap();
        source
            .write(|tx| tx.open(ROWS)?.insert(1, value.as_slice()))
            .unwrap();
        let sealed = Db::in_memory(options(&encryption)).unwrap();
        source.copy_to(&sealed).unwrap();
        let plain = Db::in_memory(Options::default()).unwrap();
        sealed.copy_to(&plain).unwrap();
        let rx = plain.begin_read();
        assert_eq!(rx.open(ROWS).unwrap().get(1).unwrap(), Some(value));
    }
}

#[test]
fn seeks_read_authenticated_bytes() {
    for encryption in every_cipher() {
        let value = bytes(rand::random_range(10_000..2_000_000));
        let db = Db::in_memory(options(&encryption)).unwrap();
        let tx = db.begin_write().unwrap();
        {
            let mut table = tx.open(ROWS).unwrap();
            let mut writer = table.writer(1).unwrap();
            writer.write_all(&value).unwrap();
            writer.finish().unwrap();
        }
        tx.commit().unwrap();

        let rx = db.begin_read();
        let table = rx.open(ROWS).unwrap();
        let mut reader = table.reader(1).unwrap().unwrap();
        for _ in 0..50 {
            let start = rand::random_range(0..value.len());
            let len = rand::random_range(0..(value.len() - start).min(100_000));
            let mut out = vec![0; len];
            reader.seek(SeekFrom::Start(start as u64)).unwrap();
            reader.read_exact(&mut out).unwrap();
            assert_eq!(out, value[start..start + len]);
        }
    }
}

/// Any flipped bit in a used page is an error, never altered data.
#[test]
fn tampering_is_detected() {
    for encryption in every_cipher() {
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options(&encryption)).unwrap();
        let mut model = std::collections::BTreeMap::new();
        for key in 0..20 {
            let value = bytes(3000);
            db.write(|tx| tx.open(ROWS)?.insert(key, value.as_slice()))
                .unwrap();
            model.insert(key, value);
        }
        let file = mem.to_bytes();
        drop(db);
        let pages = file.len().div_ceil(PAGE);
        for _ in 0..pages.min(40) {
            let mut bad = file.clone();
            let page = rand::random_range(FIRST_DATA_PAGE..pages);
            let byte = rand::random_range(0..PAGE);
            page_of_mut(&mut bad, page)[byte] ^= 1 << rand::random_range(0..8);
            let reopened = Db::open_with(Memory::from_bytes(bad), options(&encryption));
            // Free pages may hold anything; live ones must never pass altered.
            if let Ok(db) = reopened {
                let rx = db.begin_read();
                if let Ok(rows) = rx.open(ROWS) {
                    for (key, value) in (&rows).into_iter().flatten() {
                        assert_eq!(value, model[&key]);
                    }
                }
            }
        }
    }
}

/// Unlike per-page MACs, a pointer's tag catches an old version of a page put
/// back where it was: it is genuine, but not the one the parent names.
#[test]
fn replayed_pages_are_detected() {
    for encryption in every_cipher() {
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options(&encryption)).unwrap();
        for key in 0..300 {
            db.write(|tx| tx.open(ROWS)?.insert(key, bytes(100).as_slice()))
                .unwrap();
        }
        let old = mem.to_bytes();
        for key in 0..300 {
            db.write(|tx| tx.open(ROWS)?.insert(key, bytes(100).as_slice()))
                .unwrap();
        }
        db.write(|tx| tx.open(ROWS)?.insert(1000, bytes(100).as_slice()))
            .unwrap();
        db.check_integrity().unwrap();

        // Old pages under the new metas.
        let mut replayed = mem.to_bytes();
        for page in FIRST_DATA_PAGE..old.len().div_ceil(PAGE) {
            let source = page * PAGE..(page + 1) * PAGE;
            replayed[source.clone()].copy_from_slice(&old[source]);
        }
        let result = Db::open_with(Memory::from_bytes(replayed), options(&encryption))
            .and_then(|db| db.check_integrity());
        assert!(result.is_err(), "{encryption:?}");
        drop(db);
    }
}

/// Pages of one blob cannot stand in for another's, though both are genuine.
#[test]
fn blob_pages_do_not_move() {
    for encryption in every_cipher() {
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options(&encryption)).unwrap();
        db.write(|tx| {
            let mut rows = tx.open(ROWS)?;
            rows.insert(1, bytes(PAGE * 8).as_slice())?;
            rows.insert(2, bytes(PAGE * 8).as_slice())?;
            Ok(())
        })
        .unwrap();
        // Swap two adjacent data pages of the first blob.
        let (a, b) = (
            FIRST_DATA_PAGE as u64 * PAGE as u64,
            (FIRST_DATA_PAGE as u64 + 1) * PAGE as u64,
        );
        let (mut first, mut second) = (vec![0; PAGE], vec![0; PAGE]);
        mem.read_at(a, &mut first).unwrap();
        mem.read_at(b, &mut second).unwrap();
        mem.write_batch(vec![
            PageWrite {
                offset: a,
                data: second,
            },
            PageWrite {
                offset: b,
                data: first,
            },
        ])
        .unwrap();
        assert!(db.check_integrity().is_err());
    }
}

#[test]
fn ciphers_are_listed_honestly() {
    for &provider in Provider::ALL {
        assert!(provider.ciphers().contains(&Cipher::Aes256CtrHmacSha512));
    }
}
