//! Backups: what leaves the process, and what a restore accepts.

use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process,
};

use tachyon_db::{BackupMode, Db, Encryption, EncryptionKey, Error, Options, TableDef, io::Memory};

use crate::common::{
    FIRST_DATA_PAGE, PAGE, bytes, contains, every_cipher, random_encryption, temp_path,
};

const ROWS: TableDef<u64, [u8]> = TableDef::new("rows");

fn keyed(encryption: Option<Encryption>) -> Options {
    Options {
        encryption,
        ..Options::default()
    }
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

/// An encrypted backup shows nothing and restores only with the same key,
/// while a plaintext one has to be asked for and opens without one.
#[test]
fn an_encrypted_backup_stays_encrypted_unless_asked() {
    for encryption in every_cipher() {
        let (small, blob) = (bytes(32), bytes(100_000));
        let db = Db::in_memory(keyed(Some(encryption.clone()))).unwrap();
        put(&db, 1, &small);
        put(&db, 2, &blob);

        let backup = image(&db, BackupMode::default());
        assert!(!contains(&backup, &small) && !contains(&backup, &blob[..64]));
        let other = Encryption {
            key: EncryptionKey::new(rand::random()),
            ..encryption
        };
        let restore = |options| Db::restore_with(backup.as_slice(), Memory::new(), options);
        assert!(matches!(restore(keyed(Some(other))), Err(Error::WrongKey)));
        let restored = restore(keyed(Some(encryption))).unwrap();
        assert_eq!(get(&restored, 1).as_ref(), Some(&small));
        assert_eq!(get(&restored, 2), Some(blob));
        put(&restored, 3, b"after");
        restored.check_integrity().unwrap();

        let backup = image(&db, BackupMode::Plaintext);
        assert!(contains(&backup, &small));
        let restored = Db::restore_with(backup.as_slice(), Memory::new(), keyed(None)).unwrap();
        assert_eq!(get(&restored, 1), Some(small));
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
    let options = keyed(random_encryption());
    let rows = 500;
    let db = Db::in_memory(options.clone()).unwrap();
    let values: Vec<_> = (0..rows).map(|_| bytes(500)).collect();
    db.write(|tx| {
        let mut table = tx.open(ROWS)?;
        (0..)
            .zip(&values)
            .try_for_each(|(key, value)| table.insert(key, value.as_slice()).map(drop))
    })
    .unwrap();

    let mut sink = CommitsMidway {
        db: db.clone(),
        out: Vec::new(),
        rows,
    };
    db.backup(&mut sink, BackupMode::AsStored).unwrap();

    let restored = Db::restore_with(sink.out.as_slice(), Memory::new(), options).unwrap();
    let held = restored.read(|rx| rx.open(ROWS)?.iter().collect::<Result<Vec<_>, _>>());
    assert!(held.unwrap().into_iter().map(|(_, v)| v).eq(values));
}

#[test]
fn a_damaged_backup_is_refused() {
    let db = Db::in_memory(Options::default()).unwrap();
    let value = bytes(100_000);
    put(&db, 1, &value);
    let backup = image(&db, BackupMode::AsStored);
    let restore = |image: &[u8]| Db::restore_with(image, Memory::new(), Options::default());

    assert!(restore(&[]).is_err());
    assert!(restore(&[0; 8192]).is_err());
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
    let options = keyed(every_cipher().next());
    let [source, backup, target, plain, failed] = ["src", "backup", "target", "plain", "failed"]
        .map(|tag| temp_path(&format!("backup-{tag}")));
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
    // Leaves free pages, which are holes in one and zeros in the other.
    put(&db, 2, &bytes(1 << 20));
    db.write(|tx| tx.open(ROWS)?.remove(2)).unwrap();
    db.backup_to(&backup, BackupMode::AsStored).unwrap();
    assert_eq!(leftovers(&backup), std::slice::from_ref(running));
    let mut streamed = Vec::new();
    db.backup(&mut streamed, BackupMode::AsStored).unwrap();
    let written = fs::read(&backup).unwrap();
    assert!(streamed.len() > 1 << 20 && written.len() == streamed.len());
    // The metas before are sealed with a fresh salt each time.
    assert!(written[FIRST_DATA_PAGE * PAGE..] == streamed[FIRST_DATA_PAGE * PAGE..]);
    drop(held);
    fs::remove_file(running).unwrap();

    let live = db.backup_to(&source, BackupMode::AsStored).unwrap_err();
    assert!(matches!(&live, Error::Io(e) if e.kind() == io::ErrorKind::AlreadyExists));

    let restored = Db::restore(fs::File::open(&backup).unwrap(), &target, options.clone()).unwrap();
    assert_eq!(get(&restored, 1).as_ref(), Some(&value));
    drop(restored);

    let again = Db::restore(fs::File::open(&backup).unwrap(), &target, options.clone());
    assert!(again.is_err());
    assert!(Db::restore(&b"not a backup"[..], &failed, options).is_err());
    assert!(!failed.exists() && leftovers(&failed).is_empty());

    db.backup_to(&plain, BackupMode::Plaintext).unwrap();
    assert_eq!(
        get(&Db::open(&plain, Options::default()).unwrap(), 1),
        Some(value)
    );

    for path in [source, backup, target, plain] {
        fs::remove_file(path).unwrap();
    }
}
