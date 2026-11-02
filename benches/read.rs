//! Point reads, 1000-entry range scans and point reads from every core,
//! against SQLite and redb.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    reason = "benches report setup failure by panicking"
)]

mod common;
#[path = "common/engine.rs"]
mod engine;

use common::{Group, KEYS, Scratch, elements, group, should_run};
use criterion::{Criterion, criterion_group, criterion_main};
use engine::{Engine, Tachyon, engines, get, load, scan};
use std::hint::black_box;

const GETS_PER_THREAD: usize = 10_000;

/// Shows contention on shared state. tachyon-db only, as
/// `rusqlite::Connection` is not `Sync`.
fn get_parallel(group: &mut Group<'_>) {
    let scratch = Scratch::new();
    let tachyon = Tachyon::open(&scratch);
    load(&tachyon);

    let threads = std::thread::available_parallelism().map_or(4, std::num::NonZero::get);
    group.throughput(elements(threads * GETS_PER_THREAD));
    group.bench_function("Get-Parallel/Tachyon", |b| {
        b.iter(|| {
            std::thread::scope(|s| {
                for _ in 0..threads {
                    s.spawn(|| {
                        for _ in 0..GETS_PER_THREAD {
                            black_box(tachyon.get(rand::random_range(0..KEYS)));
                        }
                    });
                }
            });
        });
    });
}

fn bench(c: &mut Criterion) {
    let mut group = group(c, "Read");
    let scratch = Scratch::new();
    let engines = engines(&scratch);

    for engine in &engines {
        load(engine.as_ref());
        get(&mut group, engine.as_ref());
        scan(&mut group, engine.as_ref());
    }
    if should_run("tachyon") {
        group.sample_size(20);
        get_parallel(&mut group);
    }

    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
