//! Streaming blobs on a real file: chunked writes, sequential and random
//! reads, abandoned writers, and space reuse after deletion.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::as_conversions,
    reason = "tests report failure by panicking"
)]

use std::{
    io::{self, Read, Seek, SeekFrom, Write},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use tachyon_db::{
    Db, Durability, Encryption, EncryptionKey, Options, Protection, Provider,
    io::{IoBackend, Memory, PageWrite},
};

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

    // A freed blob's pages are reused instead of growing the file, once
    // another commit has moved the older meta slot past them.
    let size = std::fs::metadata(&path).unwrap().len();
    let tx = db.begin_write().unwrap();
    assert!(tx.table::<u64, [u8]>("blobs").unwrap().remove(1).unwrap());
    tx.commit().unwrap();
    db.write(|tx| tx.table::<u64, [u8]>("blobs")?.insert(4, [0; 8]).map(drop))
        .unwrap();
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

/// A disk that counts the bytes read from it.
#[derive(Debug)]
struct Metered(Memory, Arc<AtomicU64>);

impl IoBackend for Metered {
    fn size(&self) -> io::Result<u64> {
        self.0.size()
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.1.fetch_add(buf.len() as u64, Ordering::Relaxed);
        self.0.read_at(offset, buf)
    }
    fn write_batch(&self, writes: Vec<PageWrite>) -> io::Result<()> {
        self.0.write_batch(writes)
    }
    fn sync(&self) -> io::Result<()> {
        self.0.sync()
    }
    fn truncate(&self, len: u64) -> io::Result<()> {
        self.0.truncate(len)
    }
    fn name(&self) -> &'static str {
        "metered"
    }
}

const LARGE: usize = 4 << 20;

fn large_value() -> Vec<u8> {
    let mut value = vec![0; LARGE];
    rand::fill(&mut value[..]);
    value
}

/// Listing leaves blobs on the disk: keys and refs read none of them until a
/// value is asked for, which then comes from the snapshot the `Ref` was made in.
#[test]
fn scans_leave_blobs_unread() {
    let read = Arc::new(AtomicU64::new(0));
    let db = Db::open_with(
        Metered(Memory::new(), Arc::clone(&read)),
        Options {
            cache_bytes: 0,
            ..Options::default()
        },
    )
    .unwrap();
    let value = large_value();
    for key in 0..4 {
        write_blob(&db, key, &value);
    }

    let rx = db.begin_read();
    let table = rx.table::<u64, [u8]>("blobs").unwrap();
    read.store(0, Ordering::Relaxed);
    let keys: Vec<u64> = table.iter().keys().rev().map(Result::unwrap).collect();
    assert_eq!(keys, [3, 2, 1, 0]);
    let refs: Vec<_> = table.iter().refs().map(Result::unwrap).collect();
    assert_eq!(refs[0].value_len(), LARGE as u64);
    assert!(read.load(Ordering::Relaxed) < 1 << 20);
    drop(rx);

    // Replaced and freed, but the `Ref` keeps its snapshot's pages from reuse.
    let other = large_value();
    for _ in 0..3 {
        write_blob(&db, 0, &other);
    }
    assert_eq!(refs[0].value_bytes().unwrap(), value);
    assert_eq!(refs[0].clone().value().unwrap(), value);
}

/// A `Ref` from a write transaction can see what no snapshot covers, so it
/// stands on its own once the transaction is gone.
#[test]
fn a_ref_outlives_the_transaction_that_wrote_its_blob() {
    let db = Db::in_memory(Options::default()).unwrap();
    let value = large_value();
    let tx = db.begin_write().unwrap();
    let mut table = tx.table::<u64, [u8]>("blobs").unwrap();
    table.insert(1, &value).unwrap();
    let held = table.get_ref(1).unwrap().unwrap();
    tx.abort();
    write_blob(&db, 2, &large_value());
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
        write_blob(&db, 1, &large_value());
        let killed = Memory::from_bytes(mem.to_bytes());
        drop(db);

        let opened = |disk: Memory| {
            let read = Arc::new(AtomicU64::new(0));
            let backend = Metered(disk, Arc::clone(&read));
            let db = Db::open_with(backend, options.clone()).unwrap();
            assert_eq!(db.recovery(), None);
            read.load(Ordering::Relaxed)
        };
        assert!(opened(killed) >= LARGE as u64);
        assert!(opened(mem.clone()) < 1 << 20);
        // Closing without a commit writes nothing, so this holds from now on.
        let settled = mem.to_bytes();
        assert!(opened(mem.clone()) < 1 << 20);
        assert_eq!(mem.to_bytes(), settled);
    }
}

/// `insert` hands `[u8]` and `str` straight to the blob, which must store what
/// the copying path stored, encrypted or not.
#[test]
fn large_inserts_match_streamed_ones() {
    for provider in std::iter::once(None).chain(Provider::ALL.iter().copied().map(Some)) {
        let options = Options {
            encryption: provider.map(|p| Encryption::new(EncryptionKey::new(rand::random()), p)),
            ..Options::default()
        };
        let db = Db::open_with(Memory::new(), options).unwrap();
        let value = large_value();
        let text = "tachyon ".repeat(LARGE >> 3);
        db.write(|tx| {
            tx.table::<u64, [u8]>("bytes")?.insert(1, &value)?;
            tx.table::<u64, str>("text")?.insert(1, text.as_str())?;
            Ok(())
        })
        .unwrap();
        db.check_integrity().unwrap();
        let rx = db.begin_read();
        assert_eq!(
            rx.table::<u64, [u8]>("bytes").unwrap().get(1).unwrap(),
            Some(value)
        );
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
    const PAGE: usize = 4096;
    let mirrored = rand::random();
    let options = Options {
        protection: if mirrored {
            Protection::Mirror
        } else {
            Protection::None
        },
        ..Options::default()
    };
    let random_blob = || {
        let mut data = vec![0; 300_000];
        rand::fill(&mut data[..]);
        data
    };
    let insert = |db: &Db, key: u64, value: &[u8]| {
        db.write(|tx| tx.table::<u64, [u8]>("blobs")?.insert(key, value).map(drop))
            .unwrap();
    };
    let (old, new) = (random_blob(), random_blob());
    let mem = Memory::new();
    let db = Db::open_with(mem.clone(), options.clone()).unwrap();
    insert(&db, 0, b"first");
    let committed = mem.to_bytes();
    insert(&db, 1, &old);
    let mut rolled_back = mem.to_bytes();
    drop(db);
    // Killed before its meta landed, in both copies under a mirror.
    for base in if mirrored { vec![0, 256] } else { vec![0] } {
        let metas = (base + 1) * PAGE..(base + 5) * PAGE;
        rolled_back[metas.clone()].copy_from_slice(&committed[metas]);
    }

    let disk = Memory::from_bytes(rolled_back.clone());
    let db = Db::open_with(disk.clone(), options.clone()).unwrap();
    insert(&db, 1, &new);
    drop(db);
    let mut image = disk.to_bytes();
    let holds = |page: &[u8], bytes: &[u8]| page.windows(bytes.len()).any(|w| w == bytes);
    // The first copy, under a mirror, comes first.
    let page = loop {
        let o = rand::random_range(0..new.len() - 32);
        if let Some(page) = image.chunks(PAGE).position(|p| holds(p, &new[o..o + 32])) {
            let before = &rolled_back[page * PAGE..][..PAGE];
            assert!(holds(before, &old[o..o + 32]), "pages reused differently");
            break page;
        }
    };
    let lost = page * PAGE..(page + 1) * PAGE;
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
