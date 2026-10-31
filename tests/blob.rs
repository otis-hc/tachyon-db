//! Streaming blobs on a real file: chunked writes, sequential and random
//! reads, abandoned writers, and space reuse after deletion.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "tests report failure by panicking"
)]

use std::io::{self, Read, Seek, SeekFrom, Write};

use tachyon_db::{Db, Options};

fn write_blob(db: &Db, key: u64, data: &[u8]) {
    let mut tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, [u8]>("blobs").unwrap();
    let mut w = table.writer(&key).unwrap();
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
        .reader(&1)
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
    let mut tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, [u8]>("blobs").unwrap();
    table
        .writer(&2)
        .unwrap()
        .write_all(&data[..1_000_000])
        .unwrap();
    assert_eq!(table.get(&2).unwrap(), None);
    tx.commit().unwrap();
    db.check_integrity().unwrap();

    // A freed blob's pages are reused instead of growing the file.
    let size = std::fs::metadata(&path).unwrap().len();
    let mut tx = db.begin_write().unwrap();
    assert!(tx.table::<u64, [u8]>("blobs").unwrap().remove(&1).unwrap());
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
            .get(&3)
            .unwrap()
            .unwrap(),
        data
    );
    drop(db);
    std::fs::remove_file(&path).unwrap();
}
