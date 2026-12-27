//! Compaction by copying. Rewriting a snapshot in key order into a new
//! database fills every page and leaves no free space behind, which also makes
//! it the way to change a file's page size, cipher or key.

use std::{borrow::Cow, ops::Bound};

use super::Db;
use crate::{
    Error, Result, WriteTxn,
    blob::{self, Stored},
    btree::{Cursor, Entry},
    catalog::TableMeta,
    num::to_u64,
    txn::Pin,
};

/// Bytes copied per commit: a commit holds what it changed in memory.
const COMMIT_BYTES: u64 = 64 << 20;

impl Db {
    /// Copies the latest committed state into `target`, an empty database,
    /// with its pages packed full.
    ///
    /// Commits and [`compact`](Self::compact) shrink a file in place; a copy
    /// also packs every page full, so a new file can replace the old one.
    /// `target`'s options apply, so this is also how to encrypt or decrypt a
    /// database, change its key, or change its page size. Writers can keep
    /// committing to `self` in the meantime, but those commits aren't copied.
    /// For a backup, see [`backup`](Self::backup).
    ///
    /// ```
    /// use tachyon_db::{Db, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// db.write(|tx| tx.table::<u64, str>("users")?.insert(7, "Ada"))?;
    ///
    /// let packed = Db::in_memory(Options::default())?;
    /// db.copy_to(&packed)?;
    ///
    /// let name = packed.read(|rx| rx.table::<u64, str>("users")?.get(7))?;
    /// assert_eq!(name.as_deref(), Some("Ada"));
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Fails with [`Error::InvalidOptions`] if `target` holds tables or has run
    /// migrations, with [`Error::KeyTooLarge`] for a key longer than `target`'s
    /// pages allow, if the backend does, or if stored data fails its checks. A
    /// failed copy can leave `target` partly filled.
    pub fn copy_to(&self, target: &Self) -> Result<()> {
        // Not `list_tables`, which leaves out a migration history.
        let held = target.begin_read();
        if Cursor::front(&held, held.catalog(), Bound::Unbounded)?
            .next(&held)?
            .is_some()
        {
            return Err(Error::InvalidOptions("copy target is not empty"));
        }
        drop(held);
        let rx = self.begin_read();
        let mut tables = Cursor::front(&rx, rx.catalog(), Bound::Unbounded)?;
        while let Some(entry) = tables.next(&rx)? {
            let name = std::str::from_utf8(entry.key())
                .map_err(|_| Error::Corruption("table name is not UTF-8"))?;
            let meta = TableMeta::decode(entry.value())?;
            let mut cursor = Cursor::front(&rx, meta.root, Bound::Unbounded)?;
            loop {
                let tx = target.begin_write()?;
                let table = tx.open_table(name, meta.key_type(), meta.value_type())?;
                let mut left = COMMIT_BYTES;
                let mut more = false;
                while left > 0 {
                    let Some(entry) = cursor.next(&rx)? else {
                        break;
                    };
                    let size = copy_entry(rx.pin(), &tx, table, &entry)?;
                    left = left.saturating_sub(size);
                    more = true;
                }
                tx.commit()?;
                if !more {
                    break;
                }
            }
        }
        target.sync()
    }

    /// Converts the database at `from`, a file or a `cluster` directory, into
    /// a new one of the other engine at `to`, with `options` for both. This
    /// is offline: `from` stays locked, so nothing else writes to it meanwhile.
    ///
    /// The copy is built at `to` with a `.converting` suffix, and renamed into
    /// place once complete and durable. `from` is left as it was, for the
    /// caller to remove or move aside once the application runs on `to`.
    ///
    /// ```no_run
    /// use tachyon_db::{Db, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// // From one file to many writers, and back.
    /// Db::convert("app.tachyon", "app.d", Options::default())?;
    /// Db::convert("app.d", "app.tachyon", Options::default())?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Fails as [`open`](Self::open) and [`copy_to`](Self::copy_to) do, with
    /// [`std::io::ErrorKind::NotFound`] if `from` doesn't exist, and with
    /// [`std::io::ErrorKind::AlreadyExists`] if `to` exists or a crashed
    /// conversion left its `.converting` copy, which is the caller's to
    /// remove. A file at `to` appears through a hard link, as with
    /// [`backup_to`](Self::backup_to), so converting to one fails where the
    /// file system allows none.
    #[cfg(all(feature = "cluster", any(unix, windows)))]
    pub fn convert(
        from: impl AsRef<std::path::Path>,
        to: impl AsRef<std::path::Path>,
        options: crate::Options,
    ) -> Result<()> {
        let (from, to) = (from.as_ref(), to.as_ref());
        // Opening it would create it.
        if !from.try_exists()? {
            return Err(std::io::Error::from(std::io::ErrorKind::NotFound).into());
        }
        let building = to.with_added_extension("converting");
        for path in [to, &building] {
            if path.try_exists()? {
                return Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists).into());
            }
        }
        let source = Self::open(from, options.clone())?;
        let to_file = from.is_dir();
        let copied = (|| {
            let target = if to_file {
                Self::open(&building, options)?
            } else {
                Self::open_dir(crate::io::Directory::open(&building)?, options)?
            };
            // Synced by the copy, as closing `target` only tries. Closed before
            // it's published, as it holds the files' locks.
            source.copy_to(&target)
        })();
        let published = copied.and_then(|()| {
            if to_file {
                super::backup::publish(&building, to)
            } else {
                Ok(std::fs::rename(&building, to)?)
            }
        });
        // Then another conversion to the same path is writing it.
        let locked =
            matches!(&published, Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::WouldBlock);
        if published.is_err() && !locked {
            // Best effort, so that it doesn't stand in the next attempt's way.
            drop(if to_file {
                std::fs::remove_file(&building)
            } else {
                std::fs::remove_dir_all(&building)
            });
        }
        published?;
        #[cfg(unix)]
        crate::io::sync_parent_dir(to)?;
        Ok(())
    }
}

/// Copies one entry and returns the bytes it copied.
fn copy_entry(pin: &Pin, tx: &WriteTxn, table: usize, entry: &Entry) -> Result<u64> {
    let value = entry.value();
    tx.check_key(entry.key())?;
    let (stored, size): (Cow<'_, [u8]>, _) = match blob::decode(value)? {
        // Stored again, as `target` may have smaller pages.
        Stored::Inline(_) => (tx.store_value(table, value)?, to_u64(value.len())),
        Stored::Blob(source) => (
            tx.copy_blob(table, pin.pager(), &source, &[])?.into(),
            source.len,
        ),
    };
    tx.put(table, entry.key(), &stored)?;
    Ok(size.saturating_add(to_u64(entry.key().len())))
}
