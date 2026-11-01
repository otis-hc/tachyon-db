//! Read transactions: a pinned committed state.

use std::{fmt, sync::Arc};

use crate::{
    Error, Key, Result, Table, TableDef, Value,
    btree::{self, Node, Source},
    catalog::TableMeta,
    db::Inner,
    pager::{Meta, NodePtr, Pager},
};

/// A committed state kept alive, and its pages kept from reuse, until the
/// last clone drops it.
#[derive(Clone)]
pub(crate) struct Snapshot {
    pub(crate) db: Arc<Inner>,
    /// Shared with the database, which sees it pinned while clones live.
    pub(crate) meta: Arc<Meta>,
}

/// A consistent, read-only view of the database as of its start.
///
/// Readers never block the writer or each other. A reader held open for a
/// long time keeps the pages it can see from being reused, so the file
/// grows meanwhile.
pub struct ReadTxn {
    snapshot: Snapshot,
}

impl ReadTxn {
    pub(crate) fn begin(db: &Arc<Inner>) -> Self {
        Self {
            snapshot: Snapshot {
                db: Arc::clone(db),
                meta: db.pin_latest(),
            },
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
        let (root, len) = TableMeta::open(entry.value(), name, &K::type_name(), &V::type_name())?;
        Ok(Table::new(self, root, len))
    }

    /// Opens the table `def` declares.
    ///
    /// # Errors
    /// As for [`table`](Self::table).
    pub fn open<K: Key + ?Sized, V: Value + ?Sized>(
        &self,
        def: TableDef<K, V>,
    ) -> Result<Table<'_, K, V>> {
        self.table(def.name())
    }

    /// Names of all tables, sorted.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn list_tables(&self) -> Result<Vec<String>> {
        super::list_tables(self, self.snapshot.meta.catalog)
    }

    pub(crate) fn catalog(&self) -> Option<NodePtr> {
        self.snapshot.meta.catalog
    }

    pub(crate) const fn snapshot(&self) -> &Snapshot {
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
