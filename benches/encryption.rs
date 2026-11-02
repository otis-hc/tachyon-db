//! What encryption costs: the `read` and `write` workloads, streamed blobs and
//! decrypting backups, on a plain file and on every provider and cipher in the
//! build. Without an encryption feature, only the plain file runs:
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

use common::{CACHE_BYTES, Group, Scratch, elements, group};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use engine::{Engine, Tachyon, blob_read, blob_write, commit, get, load, scan, write_batch};
use tachyon_db::{BackupMode, Db, Encryption, EncryptionKey, Options, Provider};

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

/// Goes through `Db::copy_to`, as only stored pages can leave without it.
fn backup_plaintext(group: &mut Group<'_>, engine: &Tachyon) {
    group.throughput(elements(1));
    group.bench_function(BenchmarkId::new("Backup-Plaintext", engine.name()), |b| {
        b.iter(|| {
            engine
                .db
                .backup(std::io::sink(), BackupMode::Plaintext)
                .unwrap();
        });
    });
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
        blob_write(&mut group, engine);
        blob_read(&mut group, engine);
        backup_plaintext(&mut group, engine);
    }

    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
