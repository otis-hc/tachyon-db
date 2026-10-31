//! Async access for tokio servers.
//!
//! Transactions run on tokio's blocking pool, so a slow disk never stalls
//! the reactor. `io_uring` stays inside the engine as synchronous batches;
//! a ring-driven runtime such as `tokio-uring` would not run on the standard
//! multi-threaded runtime web frameworks use.

use std::{io, path::PathBuf};

use crate::{Db, Error, Options, ReadTxn, Result, WriteTxn};

/// A [`Db`] for async code. Cheap to clone.
#[derive(Clone, Debug)]
pub struct AsyncDb {
    db: Db,
}

impl AsyncDb {
    /// Opens or creates the database file at `path` without blocking.
    ///
    /// # Errors
    /// As for [`Db::open`].
    ///
    /// # Panics
    /// Outside a tokio runtime.
    pub async fn open(path: impl Into<PathBuf>, options: Options) -> Result<Self> {
        let path = path.into();
        run(move || Db::open(path, options)).await.map(Self::new)
    }

    /// Wraps an open database.
    #[must_use]
    pub const fn new(db: Db) -> Self {
        Self { db }
    }

    /// The blocking handle, for use inside `spawn_blocking`.
    #[must_use]
    pub const fn blocking(&self) -> &Db {
        &self.db
    }

    /// Runs `f` in a read transaction.
    ///
    /// # Errors
    /// Whatever `f` returns.
    ///
    /// # Panics
    /// Outside a tokio runtime, or if `f` panics.
    pub async fn read<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&ReadTxn) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let db = self.db.clone();
        run(move || f(&db.begin_read())).await
    }

    /// Runs `f` in a write transaction, committing if it returns `Ok`.
    ///
    /// # Errors
    /// Whatever `f` returns, or commit failures.
    ///
    /// # Panics
    /// Outside a tokio runtime, or if `f` panics.
    pub async fn write<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut WriteTxn) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let db = self.db.clone();
        run(move || {
            let mut tx = db.begin_write()?;
            let out = f(&mut tx)?;
            tx.commit()?;
            Ok(out)
        })
        .await
    }

    /// [`Db::sync`] without blocking.
    ///
    /// # Errors
    /// As for [`Db::sync`].
    ///
    /// # Panics
    /// Outside a tokio runtime.
    pub async fn sync(&self) -> Result<()> {
        let db = self.db.clone();
        run(move || db.sync()).await
    }
}

async fn run<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    match tokio::task::spawn_blocking(f).await {
        Ok(result) => result,
        Err(e) => match e.try_into_panic() {
            Ok(payload) => std::panic::resume_unwind(payload),
            Err(e) => Err(Error::Io(io::Error::other(e))),
        },
    }
}
