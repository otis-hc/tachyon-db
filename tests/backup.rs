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
    path::{Path, PathBuf},
    process,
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

/// Temporary files beside `path`.
fn leftovers(path: &Path) -> Vec<PathBuf> {
    let name = path.file_name().unwrap().to_string_lossy().into_owned();
    fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|p| {
            let file = p.file_name().unwrap().to_string_lossy();
            file.starts_with(&name) && file.ends_with(".tmp")
        })
        .collect()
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
    let value = bytes(100_000);
    put(&db, 1, &value);
    let backup = image(&db, BackupMode::AsStored);
    let restore = |image: &[u8]| Db::restore_with(image, Memory::new(), Options::default());

    assert!(restore(&[]).is_err());
    assert!(restore(&vec![0; 8192]).is_err());
    // A cut that only takes the free list loses nothing, which is rebuilt.
    for pages in 1..backup.chunks(4096).len() {
        if let Ok(db) = restore(&backup[..pages * 4096]) {
            assert_eq!(get(&db, 1).as_ref(), Some(&value));
        }
    }

    // Meta copies and free pages are redundant, so a restore may take a flip
    // there, but never with different data.
    let mut flipped = backup.clone();
    flipped[rand::random_range(4096..backup.len())] ^= 1 << rand::random_range(0..8);
    if let Ok(db) = restore(&flipped) {
        assert_eq!(get(&db, 1), Some(value));
    }
    let mut flipped = backup.clone();
    let at = rand::random_range(0..4096);
    for page in flipped.chunks_mut(4096).skip(5) {
        page[at] ^= 1;
    }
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
    let value = bytes(32);

    let db = Db::open(&source, options.clone()).unwrap();
    put(&db, 1, &value);
    // Crashed backups left these under the names this process tries first,
    // beside one that another backup still has open.
    let crashed: Vec<PathBuf> = (0..8)
        .map(|attempt| backup.with_added_extension(format!("{}-{attempt}.tmp", process::id())))
        .collect();
    for path in &crashed {
        fs::write(path, b"left by a crash").unwrap();
    }
    let running = &crashed[rand::random_range(0..crashed.len())];
    let held = fs::File::open(running).unwrap();
    held.try_lock().unwrap();
    db.backup_to(&backup, BackupMode::AsStored).unwrap();
    assert_eq!(leftovers(&backup), std::slice::from_ref(running));
    drop(held);
    fs::remove_file(running).unwrap();

    let live = db.backup_to(&source, BackupMode::AsStored).unwrap_err();
    assert!(matches!(&live, Error::Io(e) if e.kind() == io::ErrorKind::AlreadyExists));

    let restored = Db::restore(fs::File::open(&backup).unwrap(), &target, options.clone()).unwrap();
    assert_eq!(get(&restored, 1), Some(value.clone()));
    drop(restored);

    let again = Db::restore(fs::File::open(&backup).unwrap(), &target, options.clone());
    assert!(again.is_err());
    let failed = temp_path();
    assert!(Db::restore(&b"not a backup"[..], &failed, options).is_err());
    assert!(!failed.exists() && leftovers(&failed).is_empty());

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
