//! Compaction by copying: rewriting a snapshot in key order into a new
//! database packs every page and leaves no free space behind.

use std::{io::Read, ops::Bound};

use super::Db;
use crate::{
    BlobReader, Error, Result, WriteTxn,
    blob::{self, ExtentWriter, Stored},
    btree::{Cursor, Entry},
    catalog::TableMeta,
    num::to_u64,
    txn::Snapshot,
};

/// Bytes copied per commit: a commit holds what it changed in memory.
const COMMIT_BYTES: u64 = 64 << 20;
const BUF: usize = 256 << 10;

impl Db {
    /// Copies the latest committed state into `target`, an empty database,
    /// with its pages packed full. To shrink a file, copy it to a new one
    /// and replace the old one with it. Writers can keep committing here
    /// meanwhile; their changes are not copied.
    ///
    /// # Errors
    /// [`Error::InvalidOptions`] if `target` holds tables, or I/O failures
    /// and corruption. A failed copy can leave `target` partly filled.
    pub fn copy_to(&self, target: &Self) -> Result<()> {
        if !target.begin_read().list_tables()?.is_empty() {
            return Err(Error::InvalidOptions("copy target is not empty"));
        }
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
                    let size = copy_entry(rx.snapshot(), &tx, table, &entry)?;
                    left = left.saturating_sub(size);
                    more = true;
                }
                tx.commit()?;
                if !more {
                    break;
                }
            }
        }
        Ok(())
    }
}

/// Returns the bytes copied.
fn copy_entry(snapshot: &Snapshot, tx: &WriteTxn, table: usize, entry: &Entry) -> Result<u64> {
    let value = entry.value();
    let (stored, size) = match blob::decode(value)? {
        Stored::Inline(_) => (value.into(), to_u64(value.len())),
        Stored::Blob(source) => (copy_blob(snapshot.clone(), tx, value)?.into(), source.len),
    };
    let stored: std::borrow::Cow<'_, [u8]> = stored;
    tx.put(table, entry.key(), &stored)?;
    Ok(size.saturating_add(to_u64(entry.key().len())))
}

/// Streams a blob across, so its size does not matter here.
fn copy_blob(snapshot: Snapshot, tx: &WriteTxn, stored: &[u8]) -> Result<Vec<u8>> {
    let mut reader = BlobReader::new(snapshot, stored)?;
    let mut writer = ExtentWriter::new();
    let mut buf = vec![0; BUF];
    tx.blob_start()?;
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            return tx.blob_finish(writer);
        }
        tx.blob_write(&mut writer, buf.get(..n).unwrap_or_default())?;
    }
}
