//! Access from async code, for tokio servers.
//!
//! Transactions run on tokio's blocking pool, so a slow disk never stalls the
//! reactor.

use std::{io, path::PathBuf};

use crate::{Db, Error, Migration, Options, ReadTxn, Result, WriteTxn};

/// A [`Db`] for async code. Cloning is cheap, and clones share everything.
///
/// Transactions are closures rather than values, as they run on another
/// thread, and a [`ReadTxn`] or [`WriteTxn`] can't be held across an `.await`.
///
/// ```
/// use tachyon_db::{AsyncDb, Db, Options};
///
/// # fn main() -> tachyon_db::Result<()> {
/// let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// runtime.block_on(async {
///     let db = AsyncDb::new(Db::in_memory(Options::default())?);
///
///     db.write(|tx| tx.table::<str, u64>("counters")?.insert("visits", 1))
///         .await?;
///
///     let visits = db
///         .read(|rx| rx.table::<str, u64>("counters")?.get("visits"))
///         .await?;
///     assert_eq!(visits, Some(1));
///     Ok(())
/// })
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct AsyncDb {
    db: Db,
}

impl AsyncDb {
    /// Opens the database file at `path` without blocking, creating it if it
    /// doesn't exist.
    ///
    /// # Errors
    /// Fails as [`Db::open`] does.
    ///
    /// # Panics
    /// Panics outside a tokio runtime.
    pub async fn open(path: impl Into<PathBuf>, options: Options) -> Result<Self> {
        let path = path.into();
        run(move || Db::open(path, options)).await.map(Self::new)
    }

    /// Wraps an open database.
    #[must_use]
    pub const fn new(db: Db) -> Self {
        Self { db }
    }

    /// Returns the blocking handle, for use inside `spawn_blocking`.
    #[must_use]
    pub const fn blocking(&self) -> &Db {
        &self.db
    }

    /// Runs `f` in a read transaction on the blocking pool.
    ///
    /// # Errors
    /// Passes on any error from `f`.
    ///
    /// # Panics
    /// Panics outside a tokio runtime, or if `f` panics.
    pub async fn read<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&ReadTxn) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let db = self.db.clone();
        run(move || f(&db.begin_read())).await
    }

    /// Runs `f` in a write transaction on the blocking pool, committing if it
    /// returns `Ok` and rolling back if it returns an error.
    ///
    /// # Errors
    /// Passes on any error from `f` or the commit.
    ///
    /// # Panics
    /// Panics outside a tokio runtime, or if `f` panics.
    pub async fn write<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&WriteTxn) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let db = self.db.clone();
        run(move || db.write(f)).await
    }

    /// Runs [`Db::migrate`] on the blocking pool.
    ///
    /// # Errors
    /// Fails as [`Db::migrate`] does.
    ///
    /// # Panics
    /// Panics outside a tokio runtime, or if a step panics.
    pub async fn migrate(&self, migrations: &'static [Migration]) -> Result<usize> {
        let db = self.db.clone();
        run(move || db.migrate(migrations)).await
    }

    /// Runs [`Db::sync`] on the blocking pool.
    ///
    /// # Errors
    /// Fails as [`Db::sync`] does.
    ///
    /// # Panics
    /// Panics outside a tokio runtime.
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
