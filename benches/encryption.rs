//! What encryption costs: the `read` and `write` workloads on a plain file
//! and on every provider and cipher in the build. Without an encryption
//! feature, only the plain file runs:
//!
//! ```sh
//! cargo bench --bench encryption --features glomar,aws-lc-rs,rustcrypto
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    reason = "benches report setup failure by panicking"
)]

mod common;
#[path = "common/engine.rs"]
mod engine;

use common::{CACHE_BYTES, Scratch, group};
use criterion::{Criterion, criterion_group, criterion_main};
use engine::{Tachyon, commit, get, load, scan, write_batch};
use tachyon_db::{Db, Encryption, EncryptionKey, Options, Provider};

fn encrypted(scratch: &Scratch) -> Vec<Tachyon> {
    let suites = Provider::ALL
        .iter()
        .flat_map(|&p| p.ciphers().iter().map(move |&c| (p, c)));
    suites
        .map(|(provider, cipher)| {
            let name = format!("{provider:?}-{cipher:?}");
            let options = Options {
                cache_bytes: CACHE_BYTES,
                encryption: Some(Encryption {
                    key: EncryptionKey::new(rand::random()),
                    provider,
                    cipher,
                }),
                ..Options::default()
            };
            let db = Db::open(scratch.file(&format!("{name}.db")), options).unwrap();
            Tachyon::new(db, name)
        })
        .collect()
}

fn bench(c: &mut Criterion) {
    let mut group = group(c, "Encryption");
    let scratch = Scratch::new();
    let mut engines = encrypted(&scratch);
    engines.insert(0, Tachyon::open(&scratch));

    for engine in &engines {
        load(engine);
        get(&mut group, engine);
        scan(&mut group, engine);
    }
    // Every sample waits on fsync, so fewer of them keep the run short.
    group.sample_size(10);
    for engine in &engines {
        write_batch(&mut group, engine);
        commit(&mut group, engine);
    }

    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
