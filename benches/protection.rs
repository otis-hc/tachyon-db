//! What `Protection` costs when nothing is wrong, and what repairing a page
//! costs when something is. Healthy reads run on a small cache, as a cached page
//! never reaches the code that checks it.
//!
//! Repairs measure `Db::check_integrity` walking an image with every page
//! damaged. It stays in memory, so they show the code rather than the disk.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "benches report setup failure by panicking"
)]

mod common;
#[path = "common/engine.rs"]
mod engine;

use common::{Group, PAGE, PROTECTIONS, Scratch, bytes, group, options};
use criterion::{BatchSize, BenchmarkId, Criterion, criterion_group, criterion_main};
use engine::{Tachyon, blob_read, blob_write, commit, get, load, loaded, scan, write_batch};
use tachyon_db::io::Memory;
use tachyon_db::{Db, Options, Protection};

const SMALL_CACHE_BYTES: usize = 1 << 20;
/// All `Protection::Ecc` is sure to repair, wherever in a page they land.
const MAX_BAD_BYTES: usize = 16;
/// A mirror stores this many pages, then their copies, and so on.
const MIRROR_DISTANCE: usize = 256;

fn healthy(scratch: &Scratch) -> Vec<Tachyon> {
    PROTECTIONS
        .iter()
        .map(|&protection| {
            let name = format!("{protection:?}");
            let options = Options {
                cache_bytes: SMALL_CACHE_BYTES,
                ..options(protection)
            };
            let db = Db::open(scratch.file(&format!("{name}.db")), options).unwrap();
            Tachyon::new(db, name)
        })
        .collect()
}

/// Skips page 0, which holds the header rather than a protected page.
fn rot(image: &mut [u8], bad_bytes: usize) {
    for page in image.chunks_mut(PAGE).skip(1) {
        for _ in 0..bad_bytes {
            let at = rand::random_range(0..page.len());
            page[at] ^= 1 << rand::random_range(0..8);
        }
    }
}

/// Every page of a mirror loses its first copy.
fn lose_first_copies(image: &mut [u8]) {
    let pages = image.chunks_mut(PAGE).enumerate().skip(1);
    for (_, page) in pages.filter(|(index, _)| index & MIRROR_DISTANCE == 0) {
        rand::fill(page);
    }
}

fn repair(
    group: &mut Group<'_>,
    id: BenchmarkId,
    options: &Options,
    image: &[u8],
    damage: impl Fn(&mut [u8]),
) {
    group.throughput(bytes(image.len()));
    group.bench_function(id, |b| {
        b.iter_batched(
            || {
                let mut damaged = image.to_vec();
                damage(&mut damaged);
                Db::open_with(Memory::from_bytes(damaged), options.clone()).unwrap()
            },
            |db| {
                db.check_integrity().unwrap();
                db
            },
            BatchSize::PerIteration,
        );
    });
}

fn bench_repairs(group: &mut Group<'_>) {
    for protection in [Protection::Ecc, Protection::Mirror] {
        let options = options(protection);
        let (disk, engine) = loaded(&options);
        drop(engine);
        let image = disk.to_bytes();

        let name = format!("{protection:?}");
        for bad_bytes in [1, MAX_BAD_BYTES] {
            let id = BenchmarkId::new(format!("Repair-{bad_bytes}-Bad-Bytes"), &name);
            repair(group, id, &options, &image, |i| rot(i, bad_bytes));
        }
        if protection == Protection::Mirror {
            let id = BenchmarkId::new("Repair-Lost-Pages", &name);
            repair(group, id, &options, &image, lose_first_copies);
        }
    }
}

fn bench(c: &mut Criterion) {
    let mut group = group(c, "Protection");
    let scratch = Scratch::new();
    let engines = healthy(&scratch);

    for engine in &engines {
        load(engine);
        get(&mut group, engine);
        scan(&mut group, engine);
    }
    // Every sample waits on fsync or walks the file, so fewer of them keep the
    // run short.
    group.sample_size(10);
    for engine in &engines {
        write_batch(&mut group, engine);
        commit(&mut group, engine);
        blob_write(&mut group, engine);
        blob_read(&mut group, engine);
    }
    bench_repairs(&mut group);

    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
