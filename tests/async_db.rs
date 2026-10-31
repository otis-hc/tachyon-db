//! Concurrent transactions through `AsyncDb` on a tokio runtime.

#![cfg(feature = "tokio")]
#![allow(clippy::unwrap_used, reason = "tests report failure by panicking")]

use tachyon_db::{AsyncDb, Db, Options};

#[test]
fn concurrent_tasks() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        let db = AsyncDb::new(Db::in_memory(Options::default()).unwrap());
        let tasks: Vec<_> = (0..32u64)
            .map(|i| {
                let db = db.clone();
                tokio::spawn(async move {
                    db.write(move |tx| tx.table::<u64, u64>("n")?.insert(&i, &i.saturating_mul(i)))
                        .await
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        let sum: u64 = db
            .read(|rx| {
                rx.table::<u64, u64>("n")?
                    .iter()
                    .map(|kv| kv.map(|(_, v)| v))
                    .sum()
            })
            .await
            .unwrap();
        assert_eq!(sum, (0..32u64).map(|i| i * i).sum::<u64>());
    });
}
