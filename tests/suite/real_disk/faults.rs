//! Storage that fails and then works again, under one open handle.

use std::{fmt::Write, fs, io};

use tachyon_db::{Db, Error, Options};

use super::{Dm, Fs, Loop, Mount, SECTOR, Scratch, extents, linear};
use crate::common::{Model, TABLE, bytes, commit_random, contents, random_op};

/// Tries to commit `ops` random changes; returns what the database would
/// then hold, and how it went.
fn try_commit(db: &Db, model: &Model, ops: usize) -> (Model, tachyon_db::Result<()>) {
    let mut next = model.clone();
    let result = db.begin_write().and_then(|tx| {
        for _ in 0..ops {
            random_op(&tx, &mut next);
        }
        tx.commit()
    });
    (next, result)
}

/// Tries to remove what filled the disk; returns what would be left, and how
/// it went.
fn drop_filler(db: &Db, model: &Model) -> (Model, tachyon_db::Result<()>) {
    let mut left = model.clone();
    left.retain(|k, _| !k.starts_with("big"));
    let result = db.begin_write().and_then(|tx| {
        {
            let mut table = tx.table::<str, [u8]>(TABLE)?;
            for key in model.keys().filter(|k| k.starts_with("big")) {
                table.remove(key)?;
            }
        }
        tx.commit()
    });
    (left, result)
}

/// Mounts `dev` again, which leaves nothing of the file in the kernel's cache,
/// and checks the database holds `model`.
fn assert_on_disk(dev: &str, fs: Fs, scratch: &Scratch, options: Options, model: &Model) {
    let mount = Mount::new(dev, fs, scratch.path("again"));
    let db = Db::open(mount.path("db"), options).unwrap();
    assert_eq!(db.recovery(), None, "{fs:?}");
    assert_eq!(&contents(&db), model, "{fs:?}");
    db.check_integrity().unwrap();
}

/// The kernel fails the writeback of the file's blocks, so fsync returns
/// EIO and the pages it lost stay in the cache, clean. Once the device works
/// again the same handle carries on, and nothing it acknowledged is lost
/// when the cache goes.
#[test]
#[ignore = "needs root and device-mapper"]
fn a_failing_device_is_survived() {
    for fs in Fs::ALL {
        let scratch = Scratch::new("eio");
        let disk = Loop::new(scratch.path("disk"), fs.bytes());
        let sectors = fs.bytes().div_ceil(SECTOR);
        let dm = Dm::new(&linear(&disk.dev, sectors));
        fs.make(&dm.path());
        let options = Options::default();
        let mount = Mount::new(&dm.path(), fs, scratch.path("mnt"));
        let db = Db::open(mount.path("db"), options.clone()).unwrap();
        let mut model = Model::new();
        for _ in 0..20 {
            commit_random(&db, &mut model, 40);
        }

        // Writes to the file's blocks fail; the rest of the file system works.
        let mut table = String::new();
        let mut at = 0;
        let mut file = extents(&mount.path("db"));
        file.sort_unstable();
        for (start, len) in file.into_iter().chain([(sectors, 0)]) {
            if start > at {
                writeln!(table, "{at} {} linear {} {at}", start - at, disk.dev).unwrap();
            }
            if len > 0 {
                let dev = &disk.dev;
                writeln!(
                    table,
                    "{start} {len} flakey {dev} {start} 0 3600 1 error_writes"
                )
                .unwrap();
            }
            at = start + len;
        }
        dm.reload(&table);

        let (next, failed) = try_commit(&db, &model, 40);
        let failed = failed.unwrap_err();
        assert!(
            matches!(&failed, Error::Io(e) if e.raw_os_error() == Some(5)),
            "{failed}"
        );
        // Recovering rewrites what the cache holds, which fails as well.
        assert!(matches!(db.begin_write(), Err(Error::Io(_))), "{fs:?}");

        dm.reload(&linear(&disk.dev, sectors));
        drop(db.begin_write().unwrap());
        // ext4 and XFS keep the writes they failed readable, and clean, which
        // is what makes trusting them unsafe.
        model = contents(&db);
        assert_eq!(model, next, "{fs:?}");
        // One small commit, so what recovery took from the cache stays needed.
        commit_random(&db, &mut model, 1);
        drop(db);
        drop(mount);
        assert_on_disk(&dm.path(), fs, &scratch, options, &model);
    }
}

/// A file system the kernel made read-only, as it does after an error, still
/// opens for reading.
#[test]
#[ignore = "needs root and device-mapper"]
fn a_read_only_file_system_opens_for_reading() {
    for fs in Fs::ALL {
        let scratch = Scratch::new("erofs");
        let disk = Loop::new(scratch.path("disk"), fs.bytes());
        fs.make(&disk.dev);
        let mount = Mount::new(&disk.dev, fs, scratch.path("mnt"));
        let db = Db::open(mount.path("db"), Options::default()).unwrap();
        let mut model = Model::new();
        commit_random(&db, &mut model, 40);
        drop(db);

        let at = scratch.path("mnt");
        let remount = |how| super::run("mount", &["-o", how, at.to_str().unwrap()]);
        remount("remount,ro");
        let db = Db::open(mount.path("db"), Options::default()).unwrap();
        assert_eq!(contents(&db), model, "{fs:?}");
        let refused = db.begin_write().unwrap_err();
        assert!(
            matches!(&refused, Error::Io(e) if e.kind() == io::ErrorKind::ReadOnlyFilesystem),
            "{refused}"
        );
        assert!(Db::open(mount.path("new"), Options::default()).is_err());
        drop(db);
        remount("remount,rw");
        let db = Db::open(mount.path("db"), Options::default()).unwrap();
        commit_random(&db, &mut model, 40);
        assert_eq!(contents(&db), model, "{fs:?}");
    }
}

/// A full disk fails the commit, not the handle: it still reads, writes what
/// fits, and takes everything once there's room again.
#[test]
#[ignore = "needs root and device-mapper"]
fn a_full_disk_is_survived() {
    for fs in Fs::ALL {
        let scratch = Scratch::new("enospc");
        let disk = Loop::new(scratch.path("disk"), fs.bytes());
        fs.make(&disk.dev);
        let options = Options::default();
        let mount = Mount::new(&disk.dev, fs, scratch.path("mnt"));
        let db = Db::open(mount.path("db"), options.clone()).unwrap();
        let mut model = Model::new();
        for _ in 0..20 {
            commit_random(&db, &mut model, 40);
        }

        let ballast = mount.path("ballast");
        let mut file = fs::File::create(&ballast).unwrap();
        let chunk = bytes(1 << 20);
        while io::Write::write_all(&mut file, &chunk).is_ok() {}
        drop(file.sync_all());
        drop(file);

        // Small values, so it's the commit that writes them.
        let full = (0..1000)
            .find_map(|i| {
                let mut next = model.clone();
                let filled = db.begin_write().and_then(|tx| {
                    {
                        let mut table = tx.table::<str, [u8]>(TABLE)?;
                        for j in 0..2000 {
                            let (key, value) = (format!("big{i}-{j}"), bytes(200));
                            table.insert(&key, &value[..])?;
                            next.insert(key, value);
                        }
                    }
                    tx.commit()
                });
                match filled {
                    Ok(()) => {
                        model = next;
                        None
                    }
                    Err(e) => Some(e),
                }
            })
            .unwrap_or_else(|| panic!("{fs:?} never filled up"));
        assert!(
            matches!(&full, Error::Io(e) if e.kind() == io::ErrorKind::StorageFull),
            "{full}"
        );

        // Recovering needs no room, so the handle keeps working. Dropping the
        // filler may need some too, as it copies pages before freeing them.
        assert_eq!(contents(&db), model, "{fs:?}");
        let (emptied, dropped) = drop_filler(&db, &model);
        if let Err(e) = dropped {
            assert!(
                matches!(&e, Error::Io(e) if e.kind() == io::ErrorKind::StorageFull),
                "{e}"
            );
        }

        fs::remove_file(&ballast).unwrap();
        drop(db.begin_write().unwrap());
        let now = contents(&db);
        assert!(now == model || now == emptied, "{fs:?}");
        let (emptied, dropped) = drop_filler(&db, &now);
        dropped.unwrap();
        model = emptied;
        for _ in 0..10 {
            commit_random(&db, &mut model, 40);
        }
        assert_eq!(contents(&db), model, "{fs:?}");
        drop(db);
        drop(mount);
        assert_on_disk(&disk.dev, fs, &scratch, options, &model);
    }
}
