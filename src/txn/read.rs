//! Read transactions. A reader pins one committed state, which keeps its pages
//! from being reused until the last thing reading them is gone.

use std::{
    fmt,
    sync::{Arc, OnceLock},
};

use crate::{
    Error, IndexedDef, IndexedTable, Key, Result, Table, TableDef, Value,
    btree::{self, Node, Source},
    catalog::TableMeta,
    db::Inner,
    num::to_u64,
    pager::{Meta, NodePtr, Pager},
};

/// Slots of [`Published::top`]; enough for a tree's upper levels.
const TOP_SLOTS: usize = 64;

/// A committed state, as readers share it.
pub(crate) struct Published {
    pub(crate) meta: Meta,
    /// Upper tree nodes of this state, filled by the first reader of each.
    /// Every lookup passes through them, and borrowing one from here costs
    /// none of the shared-line traffic a cache hit does.
    top: [OnceLock<(NodePtr, Arc<Node>)>; TOP_SLOTS],
}

impl Published {
    pub(crate) const fn new(meta: Meta) -> Self {
        Self {
            meta,
            top: [const { OnceLock::new() }; TOP_SLOTS],
        }
    }

    fn slot(&self, page: u64) -> Option<&OnceLock<(NodePtr, Arc<Node>)>> {
        let index = usize::try_from(page & to_u64(TOP_SLOTS.saturating_sub(1))).ok()?;
        self.top.get(index)
    }
}

/// A committed state kept alive, and its pages kept from reuse, until the
/// last clone drops it.
#[derive(Clone)]
pub(crate) struct Snapshot {
    pub(crate) db: Arc<Inner>,
    /// Shared with the database, which sees it pinned while clones live.
    pub(crate) published: Arc<Published>,
}

/// A consistent, read-only view of the database as it was when the transaction
/// started.
///
/// Readers never block the writer or each other. The catch is that a reader
/// keeps every page it can see from being reused, so the file grows for as
/// long as a reader stays open behind a busy writer. Keep them short.
pub struct ReadTxn {
    snapshot: Snapshot,
}

impl ReadTxn {
    pub(crate) fn begin(db: &Arc<Inner>) -> Self {
        Self {
            snapshot: Snapshot {
                db: Arc::clone(db),
                published: db.pin_latest(),
            },
        }
    }

    /// Opens table `name` with key type `K` and value type `V`.
    ///
    /// # Errors
    /// Fails with [`Error::TableNotFound`] if there's no such table, and with
    /// [`Error::TypeMismatch`] if it was created with other key or value types.
    pub fn table<K: Key + ?Sized, V: Value + ?Sized>(&self, name: &str) -> Result<Table<'_, K, V>> {
        let (root, len) = self.open_table(name, &K::type_name(), &V::type_name())?;
        Ok(Table::new(self, root, len))
    }

    /// The root and length of table `name`, which must hold `key_type -> value_type`.
    pub(crate) fn open_table(
        &self,
        name: &str,
        key_type: &str,
        value_type: &str,
    ) -> Result<(Option<NodePtr>, u64)> {
        let catalog = self.snapshot.published.meta.catalog;
        btree::find(self, catalog, name.as_bytes(), |leaf, i| {
            TableMeta::open(leaf.value(i), name, key_type, value_type)
        })?
        .ok_or_else(|| Error::TableNotFound(name.to_owned()))?
    }

    /// Opens the table `def` declares.
    ///
    /// # Errors
    /// Fails as [`table`](Self::table) does.
    pub fn open<K: Key + ?Sized, V: Value + ?Sized>(
        &self,
        def: TableDef<K, V>,
    ) -> Result<Table<'_, K, V>> {
        self.table(def.name())
    }

    /// Opens the table `def` declares along with its indexes, for lookups by
    /// them; see [`IndexedDef`].
    ///
    /// # Errors
    /// Fails as [`table`](Self::table) does, and with [`Error::InvalidName`]
    /// for an invalid table or index name. A lookup by an index that no write
    /// transaction has built yet fails with [`Error::TableNotFound`].
    pub fn indexed<K: Key + ?Sized, V: Value + ?Sized + 'static>(
        &self,
        def: IndexedDef<K, V>,
    ) -> Result<IndexedTable<'_, K, V>> {
        IndexedTable::open(self, def)
    }

    /// The names of all tables, in sorted order. Index tables aren't listed.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn list_tables(&self) -> Result<Vec<String>> {
        super::list_tables(self, self.snapshot.published.meta.catalog)
    }

    pub(crate) fn catalog(&self) -> Option<NodePtr> {
        self.snapshot.published.meta.catalog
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
        let node = self.snapshot.db.pager.node(ptr)?;
        let published = &self.snapshot.published;
        if (!node.is_leaf() || published.meta.catalog.is_some_and(|c| c.page == ptr.page))
            && let Some(slot) = published.slot(ptr.page)
        {
            // A taken slot just leaves this node to the cache.
            slot.set((*ptr, Arc::clone(&node))).ok();
        }
        Ok(node)
    }

    fn page_limit(&self) -> u64 {
        self.snapshot.published.meta.next_page
    }

    fn snapshot(&self) -> Option<&Snapshot> {
        Some(&self.snapshot)
    }

    fn pinned(&self, ptr: &NodePtr) -> Option<&Arc<Node>> {
        let (held, node) = self.snapshot.published.slot(ptr.page)?.get()?;
        (held.page == ptr.page && held.check == ptr.check).then_some(node)
    }
}

impl fmt::Debug for ReadTxn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadTxn")
            .field("txn", &self.snapshot.published.meta.txn)
            .finish_non_exhaustive()
    }
}
