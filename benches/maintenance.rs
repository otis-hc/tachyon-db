//! The work around the data, under each `Protection`: opening a closed file,
//! opening what a kill left behind, checking a file, and backing up and
//! restoring it.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    reason = "benches report setup failure by panicking"
)]

mod common;
#[path = "common/engine.rs"]
mod engine;

use common::{Group, PROTECTIONS, Scratch, bytes, elements, group, options};
use criterion::{BatchSize, BenchmarkId, Criterion, criterion_group, criterion_main};
use engine::{Tachyon, killed_image, load};
use std::fs::{self, File};
use std::path::Path;
use tachyon_db::io::Memory;
use tachyon_db::{BackupMode, Db, Options, Protection};

/// A closed file holding every key.
fn create(path: &Path, options: &Options) {
    load(&Tachyon::new(Db::open(path, options.clone()).unwrap(), ""));
}

fn open(group: &mut Group<'_>, name: &str, path: &Path, options: &Options) {
    group.throughput(elements(1));
    group.bench_function(BenchmarkId::new("Open", name), |b| {
        b.iter(|| Db::open(path, options.clone()).unwrap());
    });
}

fn open_killed(group: &mut Group<'_>, name: &str, options: &Options) {
    let image = killed_image(options);
    let db = Db::open_with(Memory::from_bytes(image.clone()), options.clone()).unwrap();
    assert!(db.recovery().is_some(), "the image must cost a commit");

    group.throughput(bytes(image.len()));
    group.bench_function(BenchmarkId::new("Open-Killed", name), |b| {
        b.iter_batched(
            || Memory::from_bytes(image.clone()),
            |disk| Db::open_with(disk, options.clone()).unwrap(),
            BatchSize::PerIteration,
        );
    });
}

fn check(group: &mut Group<'_>, name: &str, db: &Db, len: usize) {
    group.throughput(bytes(len));
    group.bench_function(BenchmarkId::new("Check-Integrity", name), |b| {
        b.iter(|| db.check_integrity().unwrap());
    });
}

fn backup(group: &mut Group<'_>, name: &str, db: &Db, target: &Path, len: usize) {
    group.throughput(bytes(len));
    group.bench_function(BenchmarkId::new("Backup", name), |b| {
        b.iter_batched(
            || fs::remove_file(target).ok(),
            |_| db.backup_to(target, BackupMode::AsStored).unwrap(),
            BatchSize::PerIteration,
        );
    });
}

fn restore(group: &mut Group<'_>, name: &str, source: &Path, target: &Path, options: &Options) {
    group.throughput(bytes(
        fs::metadata(source).unwrap().len().try_into().unwrap(),
    ));
    group.bench_function(BenchmarkId::new("Restore", name), |b| {
        b.iter_batched(
            || {
                fs::remove_file(target).ok();
                File::open(source).unwrap()
            },
            |backup| Db::restore(backup, target, options.clone()).unwrap(),
            BatchSize::PerIteration,
        );
    });
}

fn bench_protection(group: &mut Group<'_>, scratch: &Scratch, protection: Protection) {
    let name = format!("{protection:?}");
    let options = options(protection);
    let path = scratch.file(&format!("{name}.db"));
    let backup_path = scratch.file(&format!("{name}.bak"));
    let restored_path = scratch.file(&format!("{name}-restored.db"));

    create(&path, &options);
    let len = fs::metadata(&path).unwrap().len().try_into().unwrap();
    open(group, &name, &path, &options);
    open_killed(group, &name, &options);

    let db = Db::open(&path, options.clone()).unwrap();
    check(group, &name, &db, len);
    backup(group, &name, &db, &backup_path, len);
    restore(group, &name, &backup_path, &restored_path, &options);
}

fn bench(c: &mut Criterion) {
    let mut group = group(c, "Maintenance");
    // Every sample walks the file or waits on fsync.
    group.sample_size(10);
    let scratch = Scratch::new();
    for protection in PROTECTIONS {
        bench_protection(&mut group, &scratch, protection);
    }
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
