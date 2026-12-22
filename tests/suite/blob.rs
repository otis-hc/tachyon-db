//! Streaming blobs: chunked writes, sequential and random reads, abandoned
//! writers, space reuse, and what reads a blob from the disk and when.

use std::io::{self, Read, Seek, SeekFrom, Write};

use tachyon_db::{Db, Durability, Options, Protection, io::Memory};

use crate::{
    common::{
        FIRST_DATA_PAGE, MIRROR_DISTANCE, PAGE, bytes, contains, page, plain_and_each_provider,
        temp_path,
    },
    faulty::Faulty,
};

const LARGE: usize = 4 << 20;

fn write_blob(db: &Db, key: u64, data: &[u8]) {
    let tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, [u8]>("blobs").unwrap();
    let mut w = table.writer(key).unwrap();
    let mut rest = data;
    while !rest.is_empty() {
        let (chunk, tail) = rest.split_at(rand::random_range(1..=rest.len().min(300_000)));
        w.write_all(chunk).unwrap();
        rest = tail;
    }
    w.finish().unwrap();
    tx.commit().unwrap();
}

fn insert(db: &Db, key: u64, value: &[u8]) {
    db.write(|tx| tx.table::<u64, [u8]>("blobs")?.insert(key, value).map(drop))
        .unwrap();
}

#[test]
fn streams_and_reuses_space() {
    let path = temp_path("blob");
    let db = Db::open(&path, Options::default()).unwrap();
    let locked = Db::open(&path, Options::default()).unwrap_err();
    assert!(matches!(locked, tachyon_db::Error::Io(e) if e.kind() == io::ErrorKind::WouldBlock));

    let data = bytes(rand::random_range(2_000_000..4_000_000));
    write_blob(&db, 1, &data);

    let rx = db.begin_read();
    let table = rx.table::<u64, [u8]>("blobs").unwrap();
    let mut reader = table.reader(1).unwrap().unwrap();
    assert_eq!(reader.len(), data.len() as u64);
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
        let mut part = vec![0; rand::random_range(0..=(data.len() - at).min(50_000))];
        reader.seek(SeekFrom::Start(at as u64)).unwrap();
        reader.read_exact(&mut part).unwrap();
        assert!(part == data[at..at + part.len()], "read at {at} differs");
    }
    drop((reader, rx));

    // An abandoned writer stores nothing and leaks nothing.
    let tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, [u8]>("blobs").unwrap();
    let mut abandoned = table.writer(2).unwrap();
    abandoned.write_all(&data[..1_000_000]).unwrap();
    drop(abandoned);
    assert_eq!(table.get(2).unwrap(), None);
    tx.commit().unwrap();
    db.check_integrity().unwrap();

    // A freed blob's pages are reused instead of growing the file, once
    // another commit has moved the older meta slot past them.
    let size = std::fs::metadata(&path).unwrap().len();
    db.write(|tx| tx.table::<u64, [u8]>("blobs")?.remove(1).map(drop))
        .unwrap();
    insert(&db, 4, &[0; 8]);
    write_blob(&db, 3, &data);
    assert!(std::fs::metadata(&path).unwrap().len() < size + 1_000_000);
    db.check_integrity().unwrap();

    drop(db);
    let db = Db::open(&path, Options::default()).unwrap();
    let rx = db.begin_read();
    assert_eq!(
        rx.table::<u64, [u8]>("blobs").unwrap().get(3).unwrap(),
        Some(data)
    );
    drop((rx, db));
    std::fs::remove_file(&path).unwrap();
}

/// A damaged page fails every read that touches it, wherever the read starts
/// and however often it's retried, and the pages around it still read.
#[test]
fn damage_fails_every_read_of_its_page() {
    const PIECE: usize = 2048;
    for encryption in plain_and_each_provider().take(2) {
        let payload = PAGE - if encryption.is_some() { 16 } else { 4 };
        // The other modes would repair the damage.
        let options = Options {
            encryption,
            ..Options::default()
        };
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options.clone()).unwrap();
        let data = bytes(100 * PAGE);
        insert(&db, 1, &data);
        // So the blob is older than the commit recovery checks.
        insert(&db, 2, &[0]);
        insert(&db, 3, &[0]);
        drop(db);

        let mut image = mem.to_bytes();
        let damaged = FIRST_DATA_PAGE + rand::random_range(40..60);
        image[damaged * PAGE + rand::random_range(0..PAGE)] ^= 1;
        let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
        let rx = db.begin_read();
        let table = rx.table::<u64, [u8]>("blobs").unwrap();
        let mut reader = table.reader(1).unwrap().unwrap();

        // The second read reaches the damaged page only through read-ahead.
        let start = (damaged - FIRST_DATA_PAGE - 4) * payload;
        reader.seek(SeekFrom::Start(start as u64)).unwrap();
        let mut good = vec![0; payload];
        reader.read_exact(&mut good).unwrap();
        reader.read_exact(&mut good).unwrap();
        assert_eq!(good, data[start + payload..start + 2 * payload]);

        let mut failed = 0;
        let mut piece = [0; PIECE];
        for (i, want) in data.as_chunks::<PIECE>().0.iter().enumerate() {
            let at = (i * PIECE) as u64;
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

/// Listing leaves blobs on the disk: keys and refs read none of them until a
/// value is asked for, which then comes from the snapshot the `Ref` was made
/// in, even once the blob is replaced and freed.
#[test]
fn scans_leave_blobs_unread() {
    let disk = Faulty::new(Memory::new());
    let options = Options {
        cache_bytes: 0,
        ..Options::default()
    };
    let db = Db::open_with(disk.clone(), options).unwrap();
    let value = bytes(LARGE);
    for key in 0..4 {
        write_blob(&db, key, &value);
    }

    let rx = db.begin_read();
    let table = rx.table::<u64, [u8]>("blobs").unwrap();
    disk.take_bytes_read();
    let keys: Vec<u64> = table.iter().keys().rev().map(Result::unwrap).collect();
    assert_eq!(keys, [3, 2, 1, 0]);
    let refs: Vec<_> = table.iter().refs().map(Result::unwrap).collect();
    assert_eq!(refs[0].value_len(), LARGE as u64);
    assert!(disk.take_bytes_read() < 1 << 20);
    drop(rx);

    for _ in 0..3 {
        write_blob(&db, 0, &bytes(LARGE));
    }
    assert_eq!(refs[0].value_bytes().unwrap(), value);
    assert_eq!(refs[0].clone().value().unwrap(), value);
}

/// A `Ref` from a write transaction can see what no snapshot covers, so it
/// stands on its own once the transaction is gone.
#[test]
fn a_ref_outlives_the_transaction_that_wrote_its_blob() {
    let db = Db::in_memory(Options::default()).unwrap();
    let value = bytes(LARGE);
    let tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, [u8]>("blobs").unwrap();
    table.insert(1, &value).unwrap();
    let held = table.get_ref(1).unwrap().unwrap();
    tx.abort();
    write_blob(&db, 2, &bytes(LARGE));
    assert_eq!(held.value_bytes().unwrap(), value);
}

/// A clean close spares the next open the last commit's blobs, in the same
/// file a kill would have them all read again from.
#[test]
fn reopening_after_a_clean_close_reads_no_blobs() {
    for durability in [Durability::Immediate, Durability::Eventual] {
        let options = Options {
            durability,
            ..Options::default()
        };
        let mem = Memory::new();
        let db = Db::open_with(mem.clone(), options.clone()).unwrap();
        write_blob(&db, 1, &bytes(LARGE));
        let killed = Memory::from_bytes(mem.to_bytes());
        drop(db);

        let read_by_open = |disk: Memory| {
            let disk = Faulty::new(disk);
            let db = Db::open_with(disk.clone(), options.clone()).unwrap();
            assert_eq!(db.recovery(), None);
            disk.take_bytes_read()
        };
        assert!(read_by_open(killed) >= LARGE as u64);
        assert!(read_by_open(mem.clone()) < 1 << 20);
        // Closing without a commit writes nothing, so this holds from now on.
        let settled = mem.to_bytes();
        assert!(read_by_open(mem.clone()) < 1 << 20);
        assert_eq!(mem.to_bytes(), settled);
    }
}

/// `insert` hands `[u8]` and `str` straight to the blob, which must store what
/// the copying path stored, encrypted or not.
#[test]
fn large_inserts_match_streamed_ones() {
    for encryption in plain_and_each_provider() {
        let db = Db::in_memory(Options {
            encryption,
            ..Options::default()
        })
        .unwrap();
        let value = bytes(LARGE);
        let text = "tachyon ".repeat(LARGE >> 3);
        db.write(|tx| {
            tx.table::<u64, [u8]>("bytes")?.insert(1, &value)?;
            tx.table::<u64, str>("text")?.insert(1, text.as_str())?;
            Ok(())
        })
        .unwrap();
        db.check_integrity().unwrap();
        let rx = db.begin_read();
        let bytes = rx.table::<u64, [u8]>("bytes").unwrap().get(1).unwrap();
        assert_eq!(bytes, Some(value));
        assert_eq!(
            rx.table::<u64, str>("text").unwrap().get(1).unwrap(),
            Some(text)
        );
    }
}

/// A crash that rolls a commit back hands its transaction id and pages out
/// again, so a lost write can leave a page of the rolled-back blob where the
/// new one's belongs. A stream refuses it as a whole read does, or under a
/// mirror takes the other copy.
#[test]
fn a_rolled_back_blob_page_is_never_streamed() {
    let mirrored = rand::random();
    let options = Options {
        protection: if mirrored {
            Protection::Mirror
        } else {
            Protection::None
        },
        ..Options::default()
    };
    let (old, new) = (bytes(300_000), bytes(300_000));
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    insert(&db, 0, b"first");
    let committed = mem.to_bytes();
    insert(&db, 1, &old);
    let mut rolled_back = mem.to_bytes();
    drop(db);
    // Killed before its meta landed, in both copies under a mirror.
    for base in if mirrored {
        vec![0, MIRROR_DISTANCE]
    } else {
        vec![0]
    } {
        let metas = (base + 1) * PAGE..(base + FIRST_DATA_PAGE) * PAGE;
        rolled_back[metas.clone()].copy_from_slice(&committed[metas]);
    }

    let disk = Memory::from_bytes(rolled_back.clone());
    let db = Db::open_with(disk.clone(), options.clone()).unwrap();
    insert(&db, 1, &new);
    drop(db);
    let mut image = disk.to_bytes();
    // The first copy, under a mirror, comes first.
    let lost = loop {
        let o = rand::random_range(0..new.len() - 32);
        if let Some(p) = image
            .chunks(PAGE)
            .position(|p| contains(p, &new[o..o + 32]))
        {
            assert!(
                contains(page(&rolled_back, p), &old[o..o + 32]),
                "pages reused differently"
            );
            break p * PAGE..(p + 1) * PAGE;
        }
    };
    image[lost.clone()].copy_from_slice(&rolled_back[lost]);

    let db = Db::open_with(Memory::from_bytes(image), options).unwrap();
    let rx = db.begin_read();
    let table = rx.table::<u64, [u8]>("blobs").unwrap();
    let mut streamed = Vec::new();
    let read = table.reader(1).unwrap().unwrap().read_to_end(&mut streamed);
    if mirrored {
        read.unwrap();
        assert_eq!(streamed, new);
        assert_eq!(table.get(1).unwrap().unwrap(), new);
    } else {
        assert!(read.is_err());
        assert!(table.get(1).is_err());
    }
}

tachyon_db::record! {
    pub struct Track => TrackRef {
        pub duration: u32,
        pub title: String,
        pub audio: Vec<u8>,
        pub artist: String,
    }
}

#[test]
fn stream_record_fields_without_loading_the_track() {
    let disk = Faulty::new(Memory::new());
    let db = Db::open_with(disk.clone(), Options::default()).unwrap();
    for size in [23, LARGE] {
        let song = Track {
            duration: rand::random(),
            title: "Title".into(),
            audio: bytes(size),
            artist: "Artist".into(),
        };
        db.write(|tx| tx.table::<u64, Track>("music")?.insert(1, &song).map(drop))
            .unwrap();
        let rx = db.begin_read();
        let table = rx.table::<u64, Track>("music").unwrap();
        disk.take_bytes_read();
        for (name, expected) in [("title", &song.title), ("artist", &song.artist)] {
            let mut text = String::new();
            table
                .field_reader(1, name)
                .unwrap()
                .unwrap()
                .read_to_string(&mut text)
                .unwrap();
            assert_eq!(&text, expected);
        }
        assert!(disk.take_bytes_read() <= 5 * PAGE as u64);
        let mut audio = table.field_reader(1, "audio").unwrap().unwrap();
        assert_eq!(audio.len(), size as u64);
        audio.seek(SeekFrom::End(-10)).unwrap();
        let mut tail = Vec::new();
        audio.read_to_end(&mut tail).unwrap();
        assert_eq!(tail, song.audio[size - 10..]);
        audio.rewind().unwrap();
        let mut data = Vec::new();
        audio.read_to_end(&mut data).unwrap();
        assert!(data == song.audio);
        for key in [1, 2] {
            assert!(matches!(
                table.field_reader(key, "missing"),
                Err(tachyon_db::Error::InvalidName(_))
            ));
        }
        assert!(table.field_reader(2, "audio").unwrap().is_none());
    }
}

#[test]
fn short_seeks_across_staged_extents_retry_at_the_same_offset() {
    let disk = Faulty::new(Memory::new());
    let db = Db::open_with(disk.clone(), Options::default()).unwrap();
    let data = bytes(LARGE);
    let mut stager = db.stage().unwrap();
    let mut other = db.stage().unwrap();
    for part in data.chunks(1 << 20) {
        stager.write_all(part).unwrap();
        other.write_all(part).unwrap();
    }
    let tx = db.begin_write().unwrap();
    tx.table::<u64, [u8]>("blobs")
        .unwrap()
        .attach(1, stager.finish().unwrap())
        .unwrap();
    tx.commit().unwrap();
    drop(other);
    let rx = db.begin_read();
    let mut reader = rx
        .table::<u64, [u8]>("blobs")
        .unwrap()
        .reader(1)
        .unwrap()
        .unwrap();
    disk.take_bytes_read();
    for at in [3 << 20, 17, 2 << 20] {
        reader.seek(SeekFrom::Start(at as u64)).unwrap();
        let mut sample = [0; 24];
        if at == 17 {
            disk.fail_reads(0, 4);
            assert_eq!(reader.read(&mut []).unwrap(), 0);
            assert!(reader.read(&mut sample).is_err());
            assert_eq!(reader.stream_position().unwrap(), at as u64);
        }
        reader.read_exact(&mut sample).unwrap();
        assert_eq!(sample, data[at..at + sample.len()]);
        assert!(disk.take_bytes_read() <= 2 * PAGE as u64);
    }
    db.check_integrity().unwrap();
}
