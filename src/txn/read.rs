//! Read transactions: a pinned committed state.

use std::{fmt, sync::Arc};

use crate::{
    Error, Key, Result, Table, Value,
    btree::{self, Node, Source},
    catalog::TableMeta,
    db::Inner,
    pager::{Meta, NodePtr, Pager},
};

/// A committed state kept alive, and its pages kept from reuse, until the
/// last holder drops it.
pub(crate) struct Snapshot {
    pub(crate) db: Arc<Inner>,
    pub(crate) meta: Meta,
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.db.release_reader(self.meta.txn);
    }
}

/// A consistent, read-only view of the database as of its start.
///
/// Readers never block the writer or each other. A reader held open for a
/// long time keeps the pages it can see from being reused, so the file
/// grows meanwhile.
pub struct ReadTxn {
    snapshot: Arc<Snapshot>,
}

impl ReadTxn {
    pub(crate) fn begin(db: &Arc<Inner>) -> Self {
        let meta = db.register_reader();
        Self {
            snapshot: Arc::new(Snapshot {
                db: Arc::clone(db),
                meta,
            }),
        }
    }

    /// Opens table `name`.
    ///
    /// # Errors
    /// [`Error::TableNotFound`], or [`Error::TypeMismatch`] if it was created
    /// with other key or value types.
    pub fn table<K: Key + ?Sized, V: Value + ?Sized>(&self, name: &str) -> Result<Table<'_, K, V>> {
        let entry = btree::get(self, self.snapshot.meta.catalog, name.as_bytes())?
            .ok_or_else(|| Error::TableNotFound(name.to_owned()))?;
        let meta = TableMeta::decode(entry.value())?;
        meta.check_types(name, &K::type_name(), &V::type_name())?;
        Ok(Table::new(self, meta))
    }

    /// Names of all tables, sorted.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn list_tables(&self) -> Result<Vec<String>> {
        super::list_tables(self, self.snapshot.meta.catalog)
    }

    pub(crate) const fn snapshot(&self) -> &Arc<Snapshot> {
        &self.snapshot
    }
}

impl Source for ReadTxn {
    fn pager(&self) -> &Pager {
        &self.snapshot.db.pager
    }

    fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        self.snapshot.db.pager.node(ptr)
    }
}

impl fmt::Debug for ReadTxn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadTxn")
            .field("txn", &self.snapshot.meta.txn)
            .finish_non_exhaustive()
    }
}
