//! Encrypted files: what reaches the disk, what opens them, and what
//! tampering achieves. Runs over every provider and cipher in the build.

use std::{
    collections::BTreeMap,
    io::{Read, Seek, SeekFrom, Write},
};

use tachyon_db::{
    Cipher, Db, Encryption, EncryptionKey, Error, Options, Provider, TableDef,
    io::{IoBackend, Memory, PageWrite},
};

use crate::common::{FIRST_DATA_PAGE, PAGE, bytes, contains, every_cipher, page, page_mut, pages};

const ROWS: TableDef<u64, [u8]> = TableDef::new("rows");

fn options(encryption: &Encryption) -> Options {
    Options {
        encryption: Some(encryption.clone()),
        ..Options::default()
    }
}

/// A marker in a key, a small value, a blob and a table name, and every
/// on-disk structure's magic, are all absent from the raw file. Only the key
/// opens it, through any provider with its cipher.
#[test]
fn an_encrypted_file_shows_nothing_and_opens_with_its_key() {
    for encryption in every_cipher() {
        let marker = format!("{:032x}", rand::random::<u128>());
        let table: TableDef<str, [u8]> = TableDef::new("secret_table_name");
        let blob = marker.as_bytes().repeat(2000);
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options(&encryption)).unwrap();
        db.write(|tx| {
            let mut rows = tx.open(table)?;
            rows.insert(marker.as_str(), marker.as_bytes().repeat(3).as_slice())?;
            rows.insert("blob", blob.as_slice())?;
            Ok(())
        })
        .unwrap();
        drop(db);
        let file = mem.to_bytes();
        for needle in [
            marker.as_bytes(),
            b"secret_table_name",
            b"TACHYDB",
            b"TACHMETA",
        ] {
            assert!(!contains(&file, needle), "{encryption:?}");
        }

        let open = |encryption: Option<Encryption>| {
            let options = Options {
                encryption,
                ..Options::default()
            };
            Db::open_with(mem.clone(), options)
        };
        let wrong_key = Encryption {
            key: EncryptionKey::new(rand::random()),
            ..encryption.clone()
        };
        assert!(matches!(open(Some(wrong_key)), Err(Error::WrongKey)));
        assert!(matches!(open(None), Err(Error::Corruption(_))));
        for &provider in Provider::ALL {
            let other = Encryption {
                provider,
                ..encryption.clone()
            };
            if !provider.ciphers().contains(&encryption.cipher) {
                assert!(matches!(open(Some(other)), Err(Error::InvalidOptions(_))));
                continue;
            }
            let db = open(Some(other)).unwrap();
            db.check_integrity().unwrap();
            let rx = db.begin_read();
            assert_eq!(
                rx.open(table).unwrap().get("blob").unwrap(),
                Some(blob.clone())
            );
        }
    }

    // Every provider has the cipher the header is sealed with.
    for &provider in Provider::ALL {
        assert!(provider.ciphers().contains(&Cipher::Aes256CtrHmacSha512));
    }
    if let Some(encryption) = every_cipher().next() {
        let mem = Memory::new();
        drop(Db::open_with(mem.clone(), Options::default()).unwrap());
        let keyed = Db::open_with(mem, options(&encryption));
        assert!(matches!(keyed, Err(Error::InvalidOptions(_))));
    }
}

/// `copy_to` encrypts, decrypts and changes keys, and seeks into a blob read
/// authenticated bytes.
#[test]
fn copies_and_seeks_read_what_was_written() {
    for encryption in every_cipher() {
        let value = bytes(rand::random_range(10_000..2_000_000));
        let source = Db::in_memory(Options::default()).unwrap();
        let tx = source.begin_write().unwrap();
        let mut table = tx.open(ROWS).unwrap();
        let mut writer = table.writer(1).unwrap();
        writer.write_all(&value).unwrap();
        writer.finish().unwrap();
        tx.commit().unwrap();
        let sealed = Db::in_memory(options(&encryption)).unwrap();
        source.copy_to(&sealed).unwrap();
        let plain = Db::in_memory(Options::default()).unwrap();
        sealed.copy_to(&plain).unwrap();
        let rx = plain.begin_read();
        assert_eq!(
            rx.open(ROWS).unwrap().get(1).unwrap().as_ref(),
            Some(&value)
        );

        let rx = sealed.begin_read();
        let table = rx.open(ROWS).unwrap();
        let mut reader = table.reader(1).unwrap().unwrap();
        for _ in 0..50 {
            let start = rand::random_range(0..value.len());
            let mut out = vec![0; rand::random_range(0..(value.len() - start).min(100_000))];
            reader.seek(SeekFrom::Start(start as u64)).unwrap();
            reader.read_exact(&mut out).unwrap();
            assert_eq!(out, value[start..start + out.len()]);
        }
    }
}

/// Any flipped bit in a used page is an error, never altered data.
#[test]
fn tampering_is_detected() {
    for encryption in every_cipher() {
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options(&encryption)).unwrap();
        let model: BTreeMap<u64, Vec<u8>> = (0..20).map(|key| (key, bytes(3000))).collect();
        for (&key, value) in &model {
            db.write(|tx| tx.open(ROWS)?.insert(key, value.as_slice()))
                .unwrap();
        }
        drop(db);
        let file = mem.to_bytes();
        for _ in 0..pages(&file).min(40) {
            let mut bad = file.clone();
            let p = rand::random_range(FIRST_DATA_PAGE..pages(&file));
            page_mut(&mut bad, p)[rand::random_range(0..PAGE)] ^= 1 << rand::random_range(0..8);
            // Free pages may hold anything; live ones must never pass altered.
            let Ok(db) = Db::open_with(Memory::from_bytes(bad), options(&encryption)) else {
                continue;
            };
            let rx = db.begin_read();
            if let Ok(rows) = rx.open(ROWS) {
                for (key, value) in rows.iter().flatten() {
                    assert_eq!(value, model[&key]);
                }
            }
        }
    }
}

/// Unlike per-page MACs, a pointer's tag catches a genuine page in the wrong
/// place: an old version of a page put back where it was, or one of a blob's
/// pages where another of them belongs.
#[test]
fn genuine_pages_in_the_wrong_place_are_detected() {
    for encryption in every_cipher() {
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options(&encryption)).unwrap();
        let rewrite = || {
            for key in 0..300 {
                db.write(|tx| tx.open(ROWS)?.insert(key, bytes(100).as_slice()))
                    .unwrap();
            }
        };
        rewrite();
        let old = mem.to_bytes();
        rewrite();
        db.write(|tx| tx.open(ROWS)?.insert(1000, bytes(100).as_slice()))
            .unwrap();
        db.check_integrity().unwrap();
        let mut replayed = mem.to_bytes();
        for p in FIRST_DATA_PAGE..pages(&old) {
            page_mut(&mut replayed, p).copy_from_slice(page(&old, p));
        }
        let result = Db::open_with(Memory::from_bytes(replayed), options(&encryption))
            .and_then(|db| db.check_integrity());
        assert!(result.is_err(), "{encryption:?}");

        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options(&encryption)).unwrap();
        db.write(|tx| {
            let mut rows = tx.open(ROWS)?;
            rows.insert(1, bytes(PAGE * 8).as_slice())?;
            rows.insert(2, bytes(PAGE * 8).as_slice())?;
            Ok(())
        })
        .unwrap();
        let image = mem.to_bytes();
        let swap = |p, with| PageWrite {
            offset: (p * PAGE) as u64,
            data: page(&image, with).to_vec(),
        };
        let (first, second) = (FIRST_DATA_PAGE, FIRST_DATA_PAGE + 1);
        let swapped = vec![swap(first, second), swap(second, first)];
        mem.write_batch(swapped).unwrap();
        assert!(db.check_integrity().is_err());
    }
}
