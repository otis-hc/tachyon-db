//! Durable writes against SQLite and redb: 1000-row transactions over a
//! loaded table, and single-row commits.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    reason = "benches report setup failure by panicking"
)]

mod common;
#[path = "common/engine.rs"]
mod engine;

use common::{Scratch, group};
use criterion::{Criterion, criterion_group, criterion_main};
use engine::{commit, engines, load, write_batch};

fn bench(c: &mut Criterion) {
    let mut group = group(c, "Write");
    // Every sample waits on fsync, so fewer of them keep the run short.
    group.sample_size(10);
    let scratch = Scratch::new();
    let engines = engines(&scratch);

    for engine in &engines {
        load(engine.as_ref());
        write_batch(&mut group, engine.as_ref());
        commit(&mut group, engine.as_ref());
    }

    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
