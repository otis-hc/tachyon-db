//! Streaming blobs on a real file: chunked writes, sequential and random
//! reads, abandoned writers, and space reuse after deletion.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "tests report failure by panicking"
)]

use std::io::{self, Read, Seek, SeekFrom, Write};

use tachyon_db::{Db, Encryption, EncryptionKey, Options, Protection, Provider, io::Memory};

fn write_blob(db: &Db, key: u64, data: &[u8]) {
    let tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, [u8]>("blobs").unwrap();
    let mut w = table.writer(key).unwrap();
    let mut rest = data;
    while !rest.is_empty() {
        let n = rand::random_range(1..=rest.len().min(300_000));
        w.write_all(&rest[..n]).unwrap();
        rest = &rest[n..];
    }
    w.finish().unwrap();
    tx.commit().unwrap();
}

#[test]
fn streams_and_reuses_space() {
    let path = std::env::temp_dir().join(format!("tachyon-blob-{:x}.db", rand::random::<u64>()));
    let db = Db::open(&path, Options::default()).unwrap();
    let locked = Db::open(&path, Options::default()).unwrap_err();
    assert!(matches!(locked, tachyon_db::Error::Io(e) if e.kind() == io::ErrorKind::WouldBlock));

    let mut data = vec![0; rand::random_range(2_000_000..4_000_000)];
    rand::fill(&mut data[..]);
    write_blob(&db, 1, &data);

    let rx = db.begin_read();
    let mut reader = rx
        .table::<u64, [u8]>("blobs")
        .unwrap()
        .reader(1)
        .unwrap()
        .unwrap();
    assert_eq!(reader.len(), u64::try_from(data.len()).unwrap());
    let mut back = Vec::new();
    let mut buf = vec![0; 70_000];
    loop {
        let n = reader
            .read(&mut buf[..rand::random_range(1..=70_000)])
            .unwrap();
        if n == 0 {
            break;
        }
        back.extend_from_slice(&buf[..n]);
    }
    assert!(back == data, "sequential read differs");
    for _ in 0..50 {
        let at = rand::random_range(0..data.len());
        let len = rand::random_range(0..=(data.len() - at).min(50_000));
        reader
            .seek(SeekFrom::Start(u64::try_from(at).unwrap()))
            .unwrap();
        let mut part = vec![0; len];
        reader.read_exact(&mut part).unwrap();
        assert!(part == data[at..at + len], "read at {at} differs");
    }
    drop((reader, rx));

    // An abandoned writer stores nothing and leaks nothing.
    let tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, [u8]>("blobs").unwrap();
    table
        .writer(2)
        .unwrap()
        .write_all(&data[..1_000_000])
        .unwrap();
    assert_eq!(table.get(2).unwrap(), None);
    tx.commit().unwrap();
    db.check_integrity().unwrap();

    // A freed blob's pages are reused instead of growing the file.
    let size = std::fs::metadata(&path).unwrap().len();
    let tx = db.begin_write().unwrap();
    assert!(tx.table::<u64, [u8]>("blobs").unwrap().remove(1).unwrap());
    tx.commit().unwrap();
    write_blob(&db, 3, &data);
    assert!(std::fs::metadata(&path).unwrap().len() < size + 1_000_000);
    db.check_integrity().unwrap();

    drop(db);
    let db = Db::open(&path, Options::default()).unwrap();
    assert_eq!(
        db.begin_read()
            .table::<u64, [u8]>("blobs")
            .unwrap()
            .get(3)
            .unwrap()
            .unwrap(),
        data
    );
    drop(db);
    std::fs::remove_file(&path).unwrap();
}

/// A damaged page fails every read that touches it, wherever the read starts
/// and however often it's retried, and the pages around it still read.
#[test]
fn damage_fails_every_read_of_its_page() {
    const PAGE: usize = 4096;
    const PIECE: usize = 2048;
    let keyed = Provider::ALL.first().map(|&provider| Options {
        encryption: Some(Encryption::new(
            EncryptionKey::new(rand::random()),
            provider,
        )),
        ..Options::default()
    });
    for mut options in std::iter::once(Options::default()).chain(keyed) {
        // The other modes would repair the damage.
        options.protection = Protection::None;
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options.clone()).unwrap();
        let mut data = vec![0; 100 * PAGE];
        rand::fill(&mut data[..]);
        db.write(|tx| tx.table::<u64, [u8]>("blobs")?.insert(1, data.as_slice()))
            .unwrap();
        // So the blob is older than the commit recovery checks.
        for key in 2..4 {
            db.write(|tx| tx.table::<u64, [u8]>("blobs")?.insert(key, &[0][..]))
                .unwrap();
        }
        drop(db);

        let mut image = mem.to_bytes();
        let damaged = rand::random_range(40..60);
        image[(5 + damaged) * PAGE + rand::random_range(0..PAGE)] ^= 1;
        let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
        let rx = db.begin_read();
        let table = rx.table::<u64, [u8]>("blobs").unwrap();
        let mut reader = table.reader(1).unwrap().unwrap();

        let mut failed = 0;
        let mut piece = [0; PIECE];
        for (i, want) in data.as_chunks::<PIECE>().0.iter().enumerate() {
            let at = u64::try_from(i * PIECE).unwrap();
            reader.seek(SeekFrom::Start(at)).unwrap();
            if reader.read_exact(&mut piece).is_ok() {
                assert_eq!(piece, *want);
            } else {
                failed += 1;
                // A retry can batch its pages differently and stop short of
                // the damage, but it must not be served what failed.
                reader.seek(SeekFrom::Start(at)).unwrap();
                if reader.read_exact(&mut piece).is_ok() {
                    assert_eq!(piece, *want);
                }
            }
        }
        assert!(failed > 0);
        assert!(table.get(1).is_err());
        assert!(db.check_integrity().is_err());
    }
}
