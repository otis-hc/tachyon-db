//! Read transactions. A reader pins one committed state, which keeps its pages
//! from being reused until the last thing reading them is gone.

use std::{
    fmt,
    sync::{Arc, OnceLock},
};

#[cfg(feature = "cluster")]
use crate::cluster::{self, Cluster, ClusterRead, View};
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

/// What keeps a reader's state from being reclaimed until the last clone
/// drops it, under either engine.
#[derive(Clone)]
pub(crate) enum Pin {
    File(Snapshot),
    #[cfg(feature = "cluster")]
    Cluster(Arc<ClusterRead>),
}

impl Pin {
    pub(crate) fn pager(&self) -> &Pager {
        match self {
            Self::File(snapshot) => &snapshot.db.pager,
            #[cfg(feature = "cluster")]
            Self::Cluster(read) => &read.cluster.store.pager,
        }
    }
}

/// A consistent, read-only view of the database as it was when the transaction
/// started.
///
/// Readers never block writers or each other. The catch is that a reader
/// keeps everything it can see from being reclaimed, so the database grows
/// for as long as a reader stays open behind busy writers. Keep them short.
pub struct ReadTxn {
    pin: Pin,
}

impl ReadTxn {
    pub(crate) fn begin(db: &Arc<Inner>) -> Self {
        Self {
            pin: Pin::File(Snapshot {
                db: Arc::clone(db),
                published: db.pin_latest(),
            }),
        }
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn begin_cluster(cluster: &Arc<Cluster>) -> Self {
        Self {
            pin: Pin::Cluster(Arc::new(ClusterRead::begin(cluster))),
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

    /// The length of the table at `root`, which the file engine stores as
    /// `stored`.
    #[cfg_attr(
        not(feature = "cluster"),
        expect(
            clippy::unnecessary_wraps,
            clippy::missing_const_for_fn,
            reason = "always succeeds without `cluster`"
        )
    )]
    pub(crate) fn table_len(&self, root: Option<NodePtr>, stored: u64) -> Result<u64> {
        match (&self.pin, root) {
            (Pin::File(_), _) => Ok(stored),
            #[cfg(feature = "cluster")]
            (Pin::Cluster(read), root) => root.map_or(Ok(0), |root| read.len(root.page)),
        }
    }

    /// The root and length of table `name`, which must hold `key_type -> value_type`.
    pub(crate) fn open_table(
        &self,
        name: &str,
        key_type: &str,
        value_type: &str,
    ) -> Result<(Option<NodePtr>, u64)> {
        btree::find(self, self.catalog(), name.as_bytes(), |leaf, i| {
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
        super::list_tables(self, self.catalog())
    }

    pub(crate) fn catalog(&self) -> Option<NodePtr> {
        match &self.pin {
            Pin::File(snapshot) => snapshot.published.meta.catalog,
            #[cfg(feature = "cluster")]
            Pin::Cluster(read) => Some(read.cluster.root(cluster::CATALOG)),
        }
    }

    pub(crate) const fn pin(&self) -> &Pin {
        &self.pin
    }

    /// The file engine's snapshot.
    #[cfg_attr(
        not(feature = "cluster"),
        expect(
            clippy::unnecessary_wraps,
            reason = "always succeeds without `cluster`"
        )
    )]
    pub(crate) const fn snapshot(&self) -> Result<&Snapshot> {
        match &self.pin {
            Pin::File(snapshot) => Ok(snapshot),
            #[cfg(feature = "cluster")]
            Pin::Cluster(_) => Err(Error::Unsupported("a file snapshot of a cluster")),
        }
    }

    fn published(&self) -> Option<&Arc<Published>> {
        Some(&self.snapshot().ok()?.published)
    }
}

impl Source for ReadTxn {
    fn pager(&self) -> &Pager {
        self.pin.pager()
    }

    fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        let snapshot = self.snapshot()?;
        let node = snapshot.db.pager.node(ptr)?;
        let published = &snapshot.published;
        if (!node.is_leaf() || published.meta.catalog.is_some_and(|c| c.page == ptr.page))
            && let Some(slot) = published.slot(ptr.page)
        {
            // A taken slot just leaves this node to the cache.
            slot.set((*ptr, Arc::clone(&node))).ok();
        }
        Ok(node)
    }

    fn page_limit(&self) -> u64 {
        self.published().map_or(u64::MAX, |p| p.meta.next_page)
    }

    fn pin(&self) -> Option<Pin> {
        Some(self.pin.clone())
    }

    fn pinned(&self, ptr: &NodePtr) -> Option<&Arc<Node>> {
        let (held, node) = self.published()?.slot(ptr.page)?.get()?;
        (held.page == ptr.page && held.check == ptr.check).then_some(node)
    }

    #[cfg(feature = "cluster")]
    fn cluster(&self) -> Option<View<'_>> {
        match &self.pin {
            Pin::Cluster(read) => Some(View {
                cluster: &read.cluster,
                snap: &read.snap,
            }),
            Pin::File(_) => None,
        }
    }
}

impl fmt::Debug for ReadTxn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadTxn")
            .field("txn", &self.published().map(|p| p.meta.txn))
            .finish_non_exhaustive()
    }
}
