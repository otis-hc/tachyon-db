//! The write transaction.

use std::{
    cell::{Ref, RefCell, RefMut},
    fmt,
    sync::Arc,
};

use crate::{
    Error, Key, Result, TableMut, Value,
    alloc::Allocator,
    blob::{self, ExtentWriter},
    btree::{self, Node, Source, View, WriteSet, max_entry},
    catalog::TableMeta,
    db::{Inner, WriterState},
    pager::{NodePtr, Pager},
};

/// The single write transaction. Changes become visible to new readers
/// only on [`commit`](Self::commit); dropping it rolls them back.
///
/// Any number of tables can be open and used side by side.
pub struct WriteTxn {
    pub(super) db: Arc<Inner>,
    /// Shared by every [`TableMut`]; borrowed only within a call.
    pub(super) cell: RefCell<TxState>,
}

pub(super) struct TxState {
    /// Returned to the database when the transaction ends.
    pub(super) state: Option<WriterState>,
    pub(super) ws: WriteSet,
    pub(super) catalog: Option<NodePtr>,
    /// Indexed by table handles, so entries are never removed.
    pub(super) tables: Vec<OpenTable>,
    /// A mutation failed part-way, so the transaction cannot commit.
    failed: bool,
    /// Other mutations would break the writer's contiguous extents.
    blob_open: bool,
}

pub(super) struct OpenTable {
    pub(super) name: String,
    pub(super) meta: TableMeta,
    pub(super) changed: bool,
    pub(super) deleted: bool,
    /// Bumped on every change, so iterators notice changes made through
    /// another handle.
    generation: u64,
}

impl TxState {
    pub(super) const fn check_failed(&self) -> Result<()> {
        if self.failed {
            return Err(Error::Corruption(
                "transaction failed part-way and cannot continue",
            ));
        }
        Ok(())
    }

    fn position(&self, name: &str) -> Option<usize> {
        self.tables
            .iter()
            .position(|t| !t.deleted && t.name == name)
    }

    fn table(&self, index: usize) -> Result<&OpenTable> {
        match self.tables.get(index) {
            Some(table) if table.deleted => Err(Error::TableNotFound(table.name.clone())),
            Some(table) => Ok(table),
            None => Err(Error::Corruption("unknown table handle")),
        }
    }

    /// The table for a change, marked as changed.
    fn change(&mut self, index: usize) -> Result<&mut OpenTable> {
        self.table(index)?;
        let table = self
            .tables
            .get_mut(index)
            .ok_or(Error::Corruption("unknown table handle"))?;
        table.changed = true;
        table.generation = table.generation.wrapping_add(1);
        Ok(table)
    }

    /// Runs `f`, failing the transaction if it fails part-way.
    fn guard<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.check_failed()?;
        let result = f(self);
        self.failed |= result.is_err();
        result
    }

    /// As [`guard`](Self::guard), for changes that allocate pages.
    fn mutate<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.blob_open {
            return Err(Error::BlobWriterOpen);
        }
        self.guard(f)
    }
}

impl WriteTxn {
    pub(crate) fn begin(db: &Arc<Inner>, state: WriterState) -> Result<Self> {
        let mut alloc = state.alloc.clone();
        // Pages freed by transaction N are unreachable from snapshot N on,
        // but stay needed until N is durable: a crash falls back to the
        // durable state.
        let reusable = db
            .oldest_reader()
            .map_or(state.durable_txn, |r| r.min(state.durable_txn));
        let mut tx = Self {
            db: Arc::clone(db),
            cell: RefCell::new(TxState {
                ws: WriteSet::new(state.meta.txn.saturating_add(1), Allocator::default()),
                catalog: state.meta.catalog,
                state: Some(state),
                tables: Vec::new(),
                failed: false,
                blob_open: false,
            }),
        };
        alloc.reclaim(reusable)?;
        tx.cell.get_mut().ws.alloc = alloc;
        Ok(tx)
    }

    /// Opens table `name`, creating it if needed.
    ///
    /// # Errors
    /// [`Error::TypeMismatch`] if it exists with other key or value types,
    /// or [`Error::KeyTooLarge`] for an overlong name.
    pub fn table<K: Key + ?Sized, V: Value + ?Sized>(
        &self,
        name: &str,
    ) -> Result<TableMut<'_, K, V>> {
        let index = self.open_table(name, &K::type_name(), &V::type_name())?;
        Ok(TableMut::new(self, index))
    }

    /// Deletes table `name` and everything in it; returns whether it existed.
    /// Handles to it fail with [`Error::TableNotFound`] from then on.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn delete_table(&self, name: &str) -> Result<bool> {
        let (slot, meta) = {
            let st = self.st()?;
            st.check_failed()?;
            if let Some(i) = st.position(name) {
                (Some(i), st.table(i)?.meta.clone())
            } else {
                let view = View {
                    pager: &self.db.pager,
                    ws: &st.ws,
                };
                let Some(entry) = btree::get(&view, st.catalog, name.as_bytes())? else {
                    return Ok(false);
                };
                (None, TableMeta::decode(entry.value())?)
            }
        };
        // Collect first, so nothing changes if reading fails.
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
        self.st_mut()?.mutate(|st| {
            if let Some(i) = slot {
                st.change(i)?.deleted = true;
            }
            btree::remove(&self.db.pager, &mut st.ws, &mut st.catalog, name.as_bytes())?;
            for ptr in nodes {
                st.ws.free(ptr)?;
            }
            for e in blobs {
                st.ws.alloc.free_later(st.ws.txn, e.start, e.pages);
            }
            Ok(true)
        })
    }

    /// Names of all tables, sorted.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn list_tables(&self) -> Result<Vec<String>> {
        let catalog = self.st()?.catalog;
        super::list_tables(self, catalog)
    }

    /// Discards every change; the same as dropping the transaction.
    pub fn abort(self) {}

    pub(super) fn st(&self) -> Result<Ref<'_, TxState>> {
        self.cell
            .try_borrow()
            .map_err(|_| Error::Corruption("transaction state borrowed re-entrantly"))
    }

    fn st_mut(&self) -> Result<RefMut<'_, TxState>> {
        self.cell
            .try_borrow_mut()
            .map_err(|_| Error::Corruption("transaction state borrowed re-entrantly"))
    }

    fn open_table(&self, name: &str, key_type: &str, value_type: &str) -> Result<usize> {
        let mut st = self.st_mut()?;
        st.check_failed()?;
        if let Some(i) = st.position(name) {
            st.table(i)?.meta.check_types(name, key_type, value_type)?;
            return Ok(i);
        }
        let view = View {
            pager: &self.db.pager,
            ws: &st.ws,
        };
        let meta = if let Some(entry) = btree::get(&view, st.catalog, name.as_bytes())? {
            let meta = TableMeta::decode(entry.value())?;
            meta.check_types(name, key_type, value_type)?;
            meta
        } else {
            self.check_key(name.as_bytes())?;
            let meta = TableMeta::new(key_type, value_type);
            let encoded = meta.encode()?;
            st.mutate(|st| {
                let TxState { ws, catalog, .. } = st;
                btree::insert(&self.db.pager, ws, catalog, name.as_bytes(), &encoded).map(drop)
            })?;
            meta
        };
        st.tables.push(OpenTable {
            name: name.to_owned(),
            meta,
            changed: false,
            deleted: false,
            generation: 0,
        });
        Ok(st.tables.len().saturating_sub(1))
    }

    /// The table's root and generation, read together.
    pub(crate) fn table_state(&self, index: usize) -> Result<(Option<NodePtr>, u64)> {
        let st = self.st()?;
        let table = st.table(index)?;
        Ok((table.meta.root, table.generation))
    }

    pub(crate) fn table_len(&self, index: usize) -> Result<u64> {
        Ok(self.st()?.table(index)?.meta.len)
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

    /// Inserts a stored value (see [`blob`]), releasing any old one; returns
    /// whether one was replaced.
    pub(crate) fn put(&self, index: usize, key: &[u8], stored: &[u8]) -> Result<bool> {
        let mut st = self.st_mut()?;
        st.table(index)?;
        st.mutate(|st| {
            st.change(index)?;
            let TxState { ws, tables, .. } = &mut *st;
            let table = tables
                .get_mut(index)
                .ok_or(Error::Corruption("unknown table handle"))?;
            let old = btree::insert(&self.db.pager, ws, &mut table.meta.root, key, stored)?;
            if let Some(old) = &old {
                blob::release(ws, old)?;
            } else {
                table.meta.len = table.meta.len.saturating_add(1);
            }
            Ok(old.is_some())
        })
    }

    pub(crate) fn delete(&self, index: usize, key: &[u8]) -> Result<bool> {
        let mut st = self.st_mut()?;
        st.table(index)?;
        st.mutate(|st| {
            let TxState { ws, tables, .. } = &mut *st;
            let table = tables
                .get_mut(index)
                .ok_or(Error::Corruption("unknown table handle"))?;
            let Some(old) = btree::remove(&self.db.pager, ws, &mut table.meta.root, key)? else {
                return Ok(false);
            };
            blob::release(ws, &old)?;
            table.meta.len = table.meta.len.saturating_sub(1);
            st.change(index)?;
            Ok(true)
        })
    }

    /// Encodes a value for a leaf: inline, or written out as a blob.
    pub(crate) fn store_value(&self, value: &[u8]) -> Result<Vec<u8>> {
        let pager = &self.db.pager;
        if value.len() < max_entry(pager.page_size()) {
            return Ok(blob::inline(value));
        }
        self.st_mut()?.mutate(|st| {
            let mut writer = ExtentWriter::new();
            writer.write(pager, &mut st.ws, value)?;
            writer.finish(pager, &mut st.ws)
        })
    }

    pub(crate) fn blob_start(&self) -> Result<()> {
        let mut st = self.st_mut()?;
        st.check_failed()?;
        if st.blob_open {
            return Err(Error::BlobWriterOpen);
        }
        st.blob_open = true;
        Ok(())
    }

    pub(crate) fn blob_write(&self, writer: &mut ExtentWriter, data: &[u8]) -> Result<()> {
        self.st_mut()?
            .guard(|st| writer.write(&self.db.pager, &mut st.ws, data))
    }

    pub(crate) fn blob_finish(&self, writer: ExtentWriter) -> Result<Vec<u8>> {
        let mut st = self.st_mut()?;
        st.blob_open = false;
        st.guard(|st| writer.finish(&self.db.pager, &mut st.ws))
    }

    pub(crate) fn blob_abort(&self, writer: ExtentWriter) {
        if let Ok(mut st) = self.cell.try_borrow_mut() {
            st.blob_open = false;
            if writer.abort(&mut st.ws).is_err() {
                st.failed = true;
            }
        }
    }

    pub(crate) fn sync(mut self) -> Result<()> {
        if let Err(e) = self.db.pager.sync() {
            // After a failed fsync the kernel may have dropped dirty pages.
            self.db.poison();
            return Err(e);
        }
        if let Some(state) = &mut self.cell.get_mut().state {
            state.durable_txn = state.meta.txn;
            state.durable_slot = state.latest_slot;
        }
        Ok(())
    }
}

impl Source for WriteTxn {
    fn pager(&self) -> &Pager {
        &self.db.pager
    }

    fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        self.st()?.ws.load(&self.db.pager, ptr)
    }

    fn table_generation(&self, index: usize) -> Option<u64> {
        let st = self.st().ok()?;
        st.table(index).ok().map(|t| t.generation)
    }
}

impl Drop for WriteTxn {
    fn drop(&mut self) {
        if let Some(state) = self.cell.get_mut().state.take() {
            self.db.release_writer(state);
        }
    }
}

impl fmt::Debug for WriteTxn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let txn = self.cell.try_borrow().map(|st| st.ws.txn).ok();
        f.debug_struct("WriteTxn")
            .field("txn", &txn)
            .finish_non_exhaustive()
    }
}
