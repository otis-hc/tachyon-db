//! The write transaction.

use std::{fmt, sync::Arc};

use crate::{
    Error, Key, Result, TableMut, Value,
    alloc::Allocator,
    blob::{self, ExtentWriter},
    btree::{self, Node, Source, WriteSet, max_entry},
    catalog::TableMeta,
    db::{Inner, WriterState},
    pager::{NodePtr, Pager},
};

/// The single write transaction. Changes become visible to new readers
/// only on [`commit`](Self::commit); dropping it rolls them back.
pub struct WriteTxn {
    pub(super) db: Arc<Inner>,
    /// Returned to the database when the transaction ends.
    pub(super) state: Option<WriterState>,
    pub(super) ws: WriteSet,
    pub(super) catalog: Option<NodePtr>,
    pub(super) tables: Vec<OpenTable>,
    /// A mutation failed part-way, so the transaction cannot commit.
    failed: bool,
}

pub(super) struct OpenTable {
    pub(super) name: String,
    pub(super) meta: TableMeta,
    pub(super) changed: bool,
}

impl WriteTxn {
    pub(crate) fn begin(db: &Arc<Inner>) -> Result<Self> {
        let state = db.acquire_writer()?;
        let mut alloc = state.alloc.clone();
        // Pages freed by transaction N are unreachable from snapshot N on,
        // but stay needed until N is durable: a crash falls back to the
        // durable state.
        let reusable = db
            .oldest_reader()
            .map_or(state.durable_txn, |r| r.min(state.durable_txn));
        let mut tx = Self {
            db: Arc::clone(db),
            ws: WriteSet::new(state.meta.txn.saturating_add(1), Allocator::default()),
            catalog: state.meta.catalog,
            state: Some(state),
            tables: Vec::new(),
            failed: false,
        };
        alloc.reclaim(reusable)?;
        tx.ws.alloc = alloc;
        Ok(tx)
    }

    /// Opens table `name`, creating it if needed.
    ///
    /// # Errors
    /// [`Error::TypeMismatch`] if it exists with other key or value types,
    /// or [`Error::KeyTooLarge`] for an overlong name.
    pub fn table<K: Key + ?Sized, V: Value + ?Sized>(
        &mut self,
        name: &str,
    ) -> Result<TableMut<'_, K, V>> {
        let index = self.open_table(name, K::TYPE_NAME, V::TYPE_NAME)?;
        Ok(TableMut::new(self, index))
    }

    /// Deletes table `name` and everything in it; returns whether it existed.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn delete_table(&mut self, name: &str) -> Result<bool> {
        self.check_failed()?;
        let meta = if let Some(i) = self.tables.iter().position(|t| t.name == name) {
            self.tables.remove(i).meta
        } else if let Some(entry) = btree::get(self, self.catalog, name.as_bytes())? {
            TableMeta::decode(entry.value())?
        } else {
            return Ok(false);
        };
        // Collect first: walking borrows the transaction, freeing mutates it.
        let (mut nodes, mut blobs) = (Vec::new(), Vec::new());
        if let Some(root) = meta.root {
            btree::walk(self, root, &|_| true, &mut |ptr, node| {
                nodes.push(*ptr);
                if let Node::Leaf(leaf) = node {
                    for (_, value) in leaf.entries() {
                        blobs.extend(blob::extents(value)?);
                    }
                }
                Ok(())
            })?;
        }
        self.guard(|tx| {
            let Self {
                db, ws, catalog, ..
            } = tx;
            btree::remove(&db.pager, ws, catalog, name.as_bytes())?;
            for ptr in nodes {
                ws.free(ptr)?;
            }
            for e in blobs {
                ws.alloc.free_later(ws.txn, e.start, e.pages);
            }
            Ok(true)
        })
    }

    /// Names of all tables, sorted.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn list_tables(&self) -> Result<Vec<String>> {
        super::list_tables(self, self.catalog)
    }

    /// Discards every change; the same as dropping the transaction.
    pub fn abort(self) {}

    pub(crate) fn open_table(
        &mut self,
        name: &str,
        key_type: &str,
        value_type: &str,
    ) -> Result<usize> {
        self.check_failed()?;
        if let Some(i) = self.tables.iter().position(|t| t.name == name) {
            let table = self
                .tables
                .get(i)
                .ok_or(Error::Corruption("open table vanished"))?;
            table.meta.check_types(name, key_type, value_type)?;
            return Ok(i);
        }
        let meta = if let Some(entry) = btree::get(self, self.catalog, name.as_bytes())? {
            let meta = TableMeta::decode(entry.value())?;
            meta.check_types(name, key_type, value_type)?;
            meta
        } else {
            self.check_key(name.as_bytes())?;
            let meta = TableMeta::new(key_type, value_type);
            let encoded = meta.encode()?;
            self.guard(|tx| {
                let Self {
                    db, ws, catalog, ..
                } = tx;
                btree::insert(&db.pager, ws, catalog, name.as_bytes(), &encoded).map(drop)
            })?;
            meta
        };
        self.tables.push(OpenTable {
            name: name.to_owned(),
            meta,
            changed: false,
        });
        Ok(self.tables.len().saturating_sub(1))
    }

    pub(crate) fn table_meta(&self, index: usize) -> Result<&TableMeta> {
        self.tables
            .get(index)
            .map(|t| &t.meta)
            .ok_or(Error::Corruption("unknown table handle"))
    }

    pub(crate) fn check_key(&self, key: &[u8]) -> Result<()> {
        let max = max_entry(self.db.pager.page_size());
        if key.len() > max {
            return Err(Error::KeyTooLarge {
                len: key.len(),
                max,
            });
        }
        Ok(())
    }

    /// Inserts a stored value (see [`blob`]), releasing any old one.
    pub(crate) fn put(&mut self, index: usize, key: &[u8], stored: &[u8]) -> Result<()> {
        self.check_failed()?;
        self.guard(|tx| {
            let Self { db, ws, tables, .. } = tx;
            let table = tables
                .get_mut(index)
                .ok_or(Error::Corruption("unknown table handle"))?;
            match btree::insert(&db.pager, ws, &mut table.meta.root, key, stored)? {
                Some(old) => blob::release(ws, &old)?,
                None => table.meta.len = table.meta.len.saturating_add(1),
            }
            table.changed = true;
            Ok(())
        })
    }

    pub(crate) fn delete(&mut self, index: usize, key: &[u8]) -> Result<bool> {
        self.check_failed()?;
        self.guard(|tx| {
            let Self { db, ws, tables, .. } = tx;
            let table = tables
                .get_mut(index)
                .ok_or(Error::Corruption("unknown table handle"))?;
            let Some(old) = btree::remove(&db.pager, ws, &mut table.meta.root, key)? else {
                return Ok(false);
            };
            blob::release(ws, &old)?;
            table.meta.len = table.meta.len.saturating_sub(1);
            table.changed = true;
            Ok(true)
        })
    }

    /// Encodes a value for a leaf: inline, or written out as a blob.
    pub(crate) fn store_value(&mut self, value: &[u8]) -> Result<Vec<u8>> {
        if value.len() < max_entry(self.db.pager.page_size()) {
            return Ok(blob::inline(value));
        }
        let mut writer = ExtentWriter::new();
        self.blob_write(&mut writer, value)?;
        self.blob_finish(writer)
    }

    pub(crate) fn blob_write(&mut self, writer: &mut ExtentWriter, data: &[u8]) -> Result<()> {
        self.check_failed()?;
        let Self { db, ws, .. } = self;
        writer.write(&db.pager, ws, data)
    }

    pub(crate) fn blob_finish(&mut self, writer: ExtentWriter) -> Result<Vec<u8>> {
        self.check_failed()?;
        let Self { db, ws, .. } = self;
        writer.finish(&db.pager, ws)
    }

    pub(crate) fn blob_abort(&mut self, writer: ExtentWriter) {
        if writer.abort(&mut self.ws).is_err() {
            self.failed = true;
        }
    }

    pub(crate) fn sync(mut self) -> Result<()> {
        if let Err(e) = self.db.pager.sync() {
            // After a failed fsync the kernel may have dropped dirty pages.
            self.db.poison();
            return Err(e);
        }
        if let Some(state) = &mut self.state {
            state.durable_txn = state.meta.txn;
            state.durable_slot = state.latest_slot;
        }
        Ok(())
    }

    pub(super) const fn check_failed(&self) -> Result<()> {
        if self.failed {
            return Err(Error::Corruption(
                "transaction failed part-way and cannot continue",
            ));
        }
        Ok(())
    }

    fn guard<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let result = f(self);
        self.failed |= result.is_err();
        result
    }
}

impl Source for WriteTxn {
    fn pager(&self) -> &Pager {
        &self.db.pager
    }

    fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        self.ws.load(&self.db.pager, ptr)
    }
}

impl Drop for WriteTxn {
    fn drop(&mut self) {
        if let Some(state) = self.state.take() {
            self.db.release_writer(state);
        }
    }
}

impl fmt::Debug for WriteTxn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteTxn")
            .field("txn", &self.ws.txn)
            .finish_non_exhaustive()
    }
}
