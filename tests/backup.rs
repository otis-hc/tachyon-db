//! Backups: what leaves the process, and what a restore accepts.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "tests report failure by panicking"
)]

use std::{
    fs,
    io::{self, Write},
    path::PathBuf,
};

use tachyon_db::{
    BackupMode, Db, Encryption, EncryptionKey, Error, Options, Provider, TableDef, io::Memory,
};

const ROWS: TableDef<u64, [u8]> = TableDef::new("rows");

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

fn put(db: &Db, key: u64, value: &[u8]) {
    db.write(|tx| tx.open(ROWS)?.insert(key, value).map(drop))
        .unwrap();
}

fn get(db: &Db, key: u64) -> Option<Vec<u8>> {
    db.read(|rx| rx.open(ROWS)?.get(key)).unwrap()
}

fn image(db: &Db, mode: BackupMode) -> Vec<u8> {
    let mut out = Vec::new();
    db.backup(&mut out, mode).unwrap();
    out
}

fn temp_path() -> PathBuf {
    std::env::temp_dir().join(format!("tachyon-backup-{:x}.db", rand::random::<u64>()))
}

#[test]
fn encrypted_backup_needs_the_same_key_and_shows_nothing() {
    for encryption in every_cipher() {
        let (small, blob) = (bytes(32), bytes(100_000));
        let db = Db::in_memory(options(&encryption)).unwrap();
        put(&db, 1, &small);
        put(&db, 2, &blob);

        let backup = image(&db, BackupMode::default());
        assert!(!contains(&backup, &small));
        assert!(!contains(&backup, &blob[..64]));

        let other = Encryption {
            key: EncryptionKey::new(rand::random()),
            ..encryption
        };
        let wrong =
            Db::restore_with(backup.as_slice(), Memory::new(), options(&other)).unwrap_err();
        assert!(matches!(wrong, Error::WrongKey));

        let restored =
            Db::restore_with(backup.as_slice(), Memory::new(), options(&encryption)).unwrap();
        assert_eq!(get(&restored, 1), Some(small));
        assert_eq!(get(&restored, 2), Some(blob));

        put(&restored, 3, b"after");
        restored.check_integrity().unwrap();
    }
}

#[test]
fn plaintext_is_opt_in_and_opens_without_a_key() {
    for encryption in every_cipher() {
        let value = bytes(32);
        let db = Db::in_memory(options(&encryption)).unwrap();
        put(&db, 1, &value);

        let backup = image(&db, BackupMode::Plaintext);
        assert!(contains(&backup, &value));
        let restored =
            Db::restore_with(backup.as_slice(), Memory::new(), Options::default()).unwrap();
        assert_eq!(get(&restored, 1), Some(value));
    }
}

#[test]
fn deleted_rows_stay_behind() {
    let (secret, kept) = (bytes(32), bytes(32));
    let memory = Memory::new();
    let db = Db::open_with(memory.clone(), Options::default()).unwrap();
    put(&db, 1, &secret);
    put(&db, 2, &kept);
    db.write(|tx| tx.open(ROWS)?.remove(1).map(drop)).unwrap();
    assert!(contains(&memory.to_bytes(), &secret));

    let backup = image(&db, BackupMode::AsStored);
    assert!(!contains(&backup, &secret));
    let restored = Db::restore_with(backup.as_slice(), Memory::new(), Options::default()).unwrap();
    assert_eq!(get(&restored, 2), Some(kept));
}

/// Rewrites every row after the first page has gone out.
struct CommitsMidway {
    db: Db,
    out: Vec<u8>,
    rows: u64,
}

impl Write for CommitsMidway {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.out.is_empty() {
            let junk = bytes(500);
            for round in 0..4 {
                self.db.write(|tx| {
                    let mut table = tx.open(ROWS)?;
                    for key in 0..self.rows {
                        table.insert(key, junk.as_slice())?;
                    }
                    table.insert(self.rows + round, junk.as_slice()).map(drop)
                })?;
            }
        }
        self.out.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn commits_during_a_backup_do_not_disturb_it() {
    for encryption in every_cipher().map(Some).chain([None]) {
        let options = Options {
            encryption,
            ..Options::default()
        };
        let rows = 500;
        let db = Db::in_memory(options.clone()).unwrap();
        let values: Vec<_> = (0..rows).map(|_| bytes(500)).collect();
        db.write(|tx| {
            let mut table = tx.open(ROWS)?;
            for (key, value) in (0..).zip(&values) {
                table.insert(key, value.as_slice())?;
            }
            Ok(())
        })
        .unwrap();

        let mut sink = CommitsMidway {
            db: db.clone(),
            out: Vec::new(),
            rows,
        };
        db.backup(&mut sink, BackupMode::AsStored).unwrap();

        let restored = Db::restore_with(sink.out.as_slice(), Memory::new(), options).unwrap();
        assert_eq!(restored.read(|rx| Ok(rx.open(ROWS)?.len())).unwrap(), rows);
        for (key, value) in (0..).zip(values) {
            assert_eq!(get(&restored, key), Some(value));
        }
    }
}

#[test]
fn a_damaged_backup_is_refused() {
    let db = Db::in_memory(Options::default()).unwrap();
    put(&db, 1, &bytes(100_000));
    let backup = image(&db, BackupMode::AsStored);
    let restore = |image: &[u8]| Db::restore_with(image, Memory::new(), Options::default());

    assert!(restore(&[]).is_err());
    assert!(restore(&vec![0; 8192]).is_err());
    for pages in 1..backup.chunks(4096).len() {
        assert!(restore(&backup[..pages * 4096]).is_err());
    }

    let mut flipped = backup.clone();
    let last = flipped.len() - 1;
    let page = 4096 * 3 + rand::random_range(0..last - 4096 * 3);
    flipped[page] ^= 1;
    assert!(restore(&flipped).is_err());

    let occupied = Memory::from_bytes(backup.clone());
    let refused = Db::restore_with(backup.as_slice(), occupied, Options::default());
    assert!(matches!(refused, Err(Error::InvalidOptions(_))));
}

#[test]
fn files_appear_whole_and_never_replace_anything() {
    let encryption = every_cipher().next();
    let options = Options {
        encryption,
        ..Options::default()
    };
    let (source, backup, target) = (temp_path(), temp_path(), temp_path());
    let tmp = backup.with_added_extension("tmp");
    let value = bytes(32);

    let db = Db::open(&source, options.clone()).unwrap();
    put(&db, 1, &value);
    db.backup_to(&backup, BackupMode::AsStored).unwrap();
    assert!(!tmp.exists());

    let live = db.backup_to(&source, BackupMode::AsStored).unwrap_err();
    assert!(matches!(&live, Error::Io(e) if e.kind() == io::ErrorKind::AlreadyExists));

    let restored = Db::restore(fs::File::open(&backup).unwrap(), &target, options.clone()).unwrap();
    assert_eq!(get(&restored, 1), Some(value.clone()));
    drop(restored);

    let again = Db::restore(fs::File::open(&backup).unwrap(), &target, options);
    assert!(again.is_err());
    assert!(!target.with_added_extension("tmp").exists());

    let plain = temp_path();
    db.backup_to(&plain, BackupMode::Plaintext).unwrap();
    assert_eq!(
        get(&Db::open(&plain, Options::default()).unwrap(), 1),
        Some(value)
    );

    for path in [source, backup, target, plain] {
        fs::remove_file(path).unwrap();
    }
}
