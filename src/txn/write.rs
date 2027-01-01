//! The write transaction, and the state its table handles share.

use std::{
    borrow::Cow,
    cell::{Ref, RefCell, RefMut},
    fmt,
    sync::Arc,
};

#[cfg(feature = "cluster")]
use crate::cluster::{self, Cluster, ClusterWrite, View};
use crate::{
    AsValue, Error, IndexedDef, IndexedMut, Key, Result, TableDef, TableMut, Value,
    blob::{self, ExtentWriter, StagedBlob},
    btree::{self, Node, Source, WriteSet, max_entry, max_inline},
    catalog::{TableMeta, Upgrade},
    db::{Inner, WriterState},
    num::{lock, to_u64},
    pager::{NodePtr, Pager},
    table::{INDEX_SEP, check_name},
};

/// The one write transaction of a database.
///
/// Changes become visible to new readers only on [`commit`](Self::commit), and
/// dropping the transaction rolls them back. Any number of tables can be open
/// and in use side by side, for instance to build an index while iterating its
/// source:
///
/// ```
/// use tachyon_db::{Db, Options};
///
/// # fn main() -> tachyon_db::Result<()> {
/// let db = Db::in_memory(Options::default())?;
/// let tx = db.begin_write()?;
///
/// let mut users = tx.table::<u64, str>("users")?;
/// users.insert(7, "Ada")?;
///
/// let mut by_name = tx.table::<(String, u64), ()>("users_by_name")?;
/// for entry in &users {
///     let (id, name) = entry?;
///     by_name.insert((name, id), ())?;
/// }
///
/// tx.commit()?;
/// # Ok(())
/// # }
/// ```
pub struct WriteTxn {
    pub(super) engine: Engine,
    /// Shared by every [`TableMut`]; borrowed only within a call.
    pub(super) cell: RefCell<TxState>,
}

pub(super) enum Engine {
    File(Arc<Inner>),
    #[cfg(feature = "cluster")]
    Cluster(ClusterWrite),
}

impl Engine {
    #[cfg_attr(
        not(feature = "cluster"),
        expect(
            clippy::unnecessary_wraps,
            reason = "always succeeds without `cluster`"
        )
    )]
    const fn file(&self) -> Option<&Arc<Inner>> {
        match self {
            Self::File(db) => Some(db),
            #[cfg(feature = "cluster")]
            Self::Cluster(_) => None,
        }
    }

    #[cfg(feature = "cluster")]
    const fn cluster(&self) -> Option<&ClusterWrite> {
        match self {
            Self::Cluster(tx) => Some(tx),
            Self::File(_) => None,
        }
    }
}

const fn file_only() -> Error {
    Error::Unsupported("file engine operation on a cluster")
}

/// The file engine's part of a write transaction.
pub(super) struct FileTx {
    /// Returned to the database when the transaction ends.
    pub(super) state: Option<WriterState>,
    pub(super) ws: WriteSet,
    pub(super) catalog: Option<NodePtr>,
}

impl FileTx {
    /// The last commit, as [`Inner::make_durable`] takes it.
    pub(super) fn base(&self) -> Result<(usize, u64)> {
        let state = self.state.as_ref().ok_or(Error::Poisoned)?;
        Ok((state.epoch, state.meta.txn))
    }
}

pub(super) struct TxState {
    /// `None` under the cluster engine.
    pub(super) file: Option<FileTx>,
    /// Indexed by table handles, so entries are never removed.
    pub(super) tables: Vec<OpenTable>,
    /// A mutation failed part-way, so the transaction cannot commit.
    failed: bool,
    /// Other mutations would break the writer's contiguous extents.
    pub(super) blob_open: bool,
}

pub(super) struct OpenTable {
    pub(super) name: String,
    pub(super) meta: TableMeta,
    pub(super) changed: bool,
    pub(super) deleted: bool,
    /// Has indexes, which only an [`IndexedMut`] keeps in step.
    indexed: bool,
    /// Bumped whenever the set of indexes changes, which makes the
    /// [`IndexedMut`]s opened before it stale.
    indexes: u64,
    /// Bumped on every change, so iterators notice changes made through
    /// another handle.
    generation: u64,
}

impl TxState {
    pub(super) fn file_ref(&self) -> Result<&FileTx> {
        self.file.as_ref().ok_or_else(file_only)
    }

    pub(super) fn file_mut(&mut self) -> Result<&mut FileTx> {
        self.file.as_mut().ok_or_else(file_only)
    }

    pub(super) const fn check_failed(&self) -> Result<()> {
        if self.failed {
            return Err(Error::TransactionFailed);
        }
        Ok(())
    }

    pub(super) fn position(&self, name: &str) -> Option<usize> {
        self.tables
            .iter()
            .position(|t| !t.deleted && t.name == name)
    }

    pub(super) fn table(&self, index: usize) -> Result<&OpenTable> {
        match self.tables.get(index) {
            Some(table) if table.deleted => Err(Error::TableNotFound(table.name.clone())),
            Some(table) => Ok(table),
            None => Err(Error::Corruption("unknown table handle")),
        }
    }

    /// The table for a change, marked as changed.
    pub(super) fn change(&mut self, index: usize) -> Result<&mut OpenTable> {
        self.table(index)?;
        let table = self
            .tables
            .get_mut(index)
            .ok_or(Error::Corruption("unknown table handle"))?;
        table.changed = true;
        table.generation = table.generation.wrapping_add(1);
        Ok(table)
    }

    /// Takes in a table changed without a handle, as compaction changes them.
    pub(super) fn adopt(&mut self, name: &str, meta: TableMeta) {
        self.tables.push(OpenTable {
            name: name.to_owned(),
            meta,
            changed: true,
            deleted: false,
            indexed: false,
            indexes: 0,
            generation: 0,
        });
    }

    /// Runs `f`, failing the transaction if it fails or panics part-way.
    fn guard<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.check_failed()?;
        self.failed = true;
        let result = f(self);
        self.failed = result.is_err();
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

/// Fails the transaction when dropped armed, as it is when unwinding.
struct FailOnDrop<'a>(Option<&'a WriteTxn>);

impl Drop for FailOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(Ok(mut st)) = self.0.map(WriteTxn::st_mut) {
            st.failed = true;
        }
    }
}

impl WriteTxn {
    /// Dropping the transaction undoes its uncommitted changes.
    pub(crate) fn begin(db: &Arc<Inner>, state: WriterState) -> Result<Self> {
        // Pages freed by transaction N are unreachable from snapshot N on,
        // but stay needed while a meta slot may hold an older commit: open
        // falls back to it if the newer one fails its checks.
        let oldest_slot = lock(&db.slots).oldest_txn();
        let reusable = db
            .oldest_reader()
            .map_or(oldest_slot, |reader| reader.min(oldest_slot));
        let ws = WriteSet::new(
            &db.pager,
            state.meta.txn.saturating_add(1),
            Arc::clone(&db.alloc),
        );
        let file = FileTx {
            ws,
            catalog: state.meta.catalog,
            state: Some(state),
        };
        let tx = Self::new(Engine::File(Arc::clone(db)), Some(file));
        tx.st()?.file_ref()?.ws.alloc().reclaim(reusable)?;
        Ok(tx)
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn begin_cluster(cluster: &Arc<Cluster>) -> Self {
        Self::new(Engine::Cluster(ClusterWrite::begin(cluster)), None)
    }

    const fn new(engine: Engine, file: Option<FileTx>) -> Self {
        Self {
            engine,
            cell: RefCell::new(TxState {
                file,
                tables: Vec::new(),
                failed: false,
                blob_open: false,
            }),
        }
    }

    pub(super) fn db(&self) -> Result<&Arc<Inner>> {
        self.engine.file().ok_or_else(file_only)
    }

    /// Opens table `name` with key type `K` and value type `V`, creating it if
    /// it doesn't exist.
    ///
    /// # Errors
    /// Fails with [`Error::TypeMismatch`] if it exists with other key or value
    /// types, and with [`Error::KeyTooLarge`] for an overlong name.
    pub fn table<K: Key + ?Sized, V: Value + ?Sized>(
        &self,
        name: &str,
    ) -> Result<TableMut<'_, K, V>> {
        check_name(name)?;
        let index = self.open_table(name, &K::type_name(), &V::type_name())?;
        Ok(TableMut::new(self, index))
    }

    /// Opens the table `def` declares, creating it if it doesn't exist.
    ///
    /// # Errors
    /// Fails as [`table`](Self::table) does.
    pub fn open<K: Key + ?Sized, V: Value + ?Sized>(
        &self,
        def: TableDef<K, V>,
    ) -> Result<TableMut<'_, K, V>> {
        self.table(def.name())
    }

    /// Opens the table `def` declares, creating it if it doesn't exist, with
    /// its indexes. Indexes `def` lists that the file doesn't have yet are
    /// built from the rows, and those it no longer lists are deleted; see
    /// [`IndexedDef`].
    ///
    /// Once a table has indexes, changing it through [`table`](Self::table)
    /// fails with [`Error::TableIndexed`], so they can't fall out of step.
    ///
    /// # Errors
    /// Fails as [`table`](Self::table) does, with [`Error::InvalidName`] for an
    /// invalid table or index name, and with [`Error::TypeMismatch`] if an
    /// index exists with another key type. Failing to build or delete an index
    /// fails the transaction.
    pub fn indexed<K: Key + ?Sized, V: Value + ?Sized + 'static>(
        &self,
        def: IndexedDef<K, V>,
    ) -> Result<IndexedMut<'_, K, V>> {
        IndexedMut::open(self, def)
    }

    /// Deletes table `name`, everything in it and its indexes, and returns
    /// whether it existed. Open handles to it fail with
    /// [`Error::TableNotFound`] from then on.
    ///
    /// # Errors
    /// Fails with [`Error::InvalidName`] for a name holding `\0`, if the
    /// backend does, or if stored data fails its checks.
    pub fn delete_table(&self, name: &str) -> Result<bool> {
        check_name(name)?;
        if !self.exists(name)? {
            return Ok(false);
        }
        #[cfg(feature = "cluster")]
        self.alter_named(name)?;
        let indexes = self.index_tables(name)?;
        self.all_or_nothing(|| {
            for index in &indexes {
                self.delete_one(index)?;
            }
            self.delete_one(name)
        })
    }

    pub(crate) fn delete_one(&self, name: &str) -> Result<bool> {
        let mut st = self.st_mut()?;
        st.check_failed()?;
        let (slot, root) = if let Some(i) = st.position(name) {
            (Some(i), st.table(i)?.meta.root)
        } else {
            let Some(meta) = self.catalog_get(&st, name)? else {
                return Ok(false);
            };
            (None, meta.root)
        };
        // A failure part-way fails the transaction, which undoes it all.
        st.mutate(|st| {
            if let Some(i) = slot {
                st.change(i)?.deleted = true;
            }
            self.catalog_remove(st, name)?;
            // A cluster's vacuum frees trees no catalog version refers to.
            if let Some(root) = root
                && let Some(db) = self.engine.file()
            {
                let ws = &mut st.file_mut()?.ws;
                let (txn, mut budget) = (ws.txn, ws.alloc().next_page());
                ws.free_tree(&db.pager, root, &mut budget, &mut |alloc, value| {
                    blob::release(alloc, txn, value)
                })?;
            }
            Ok(true)
        })
    }

    /// Renames table `from` to `to`, its indexes with it, and returns whether
    /// it existed. Open handles to it fail with [`Error::TableNotFound`] from
    /// then on.
    ///
    /// # Errors
    /// Fails with [`Error::InvalidName`] for a name holding `\0`, with
    /// [`Error::TableExists`] if `to` exists, with [`Error::KeyTooLarge`] for
    /// an overlong name, if the backend does, or if stored data fails its
    /// checks.
    pub fn rename_table(&self, from: &str, to: &str) -> Result<bool> {
        check_name(from)?;
        check_name(to)?;
        self.rename(from, to)
    }

    /// Rewrites table `from` as table `to` through `f`, which returns each
    /// row as it should be, or `None` to drop it. Returns how many rows `f`
    /// kept.
    ///
    /// `to` may have the same name, for a change of types, or a new one; a
    /// missing `from` converts nothing. Either way `from` is deleted, indexes
    /// included, and `to`'s are built when it's next opened with
    /// [`indexed`](Self::indexed). To change a record, keep its old fields
    /// under another Rust name that stores as the original:
    ///
    /// ```
    /// use tachyon_db::{Db, Options, TableDef, record};
    ///
    /// record! {
    ///     pub struct UserV1 as "User" => UserV1Ref { pub name: String }
    /// }
    /// record! {
    ///     pub struct User => UserRef { pub first: String, pub last: String }
    /// }
    ///
    /// const USERS_V1: TableDef<u64, UserV1> = TableDef::new("users");
    /// const USERS: TableDef<u64, User> = TableDef::new("users");
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// let ada = UserV1 { name: "Ada Lovelace".to_owned() };
    /// db.write(|tx| tx.open(USERS_V1)?.insert(1, &ada))?;
    ///
    /// db.write(|tx| {
    ///     tx.convert(USERS_V1, USERS, |id, old| {
    ///         let (first, last) = old.name.split_once(' ').unwrap_or((&old.name, ""));
    ///         let user = User { first: first.to_owned(), last: last.to_owned() };
    ///         Ok(Some((id, user)))
    ///     })
    /// })?;
    /// let user = db.read(|rx| rx.open(USERS)?.get(1))?.expect("converted");
    /// assert_eq!((user.first.as_str(), user.last.as_str()), ("Ada", "Lovelace"));
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// The whole rewrite is one change: if `f` or a write fails, so does the
    /// transaction.
    ///
    /// # Errors
    /// Fails with [`Error::TableExists`] if `to` is another table that
    /// exists, with [`Error::TypeMismatch`] if `from` holds other types, as
    /// [`TableMut::insert`] does, and with any error from `f`.
    pub fn convert<K0, V0, K1, V1, KO, VO>(
        &self,
        from: TableDef<K0, V0>,
        to: TableDef<K1, V1>,
        mut f: impl FnMut(K0::Owned, V0::Owned) -> Result<Option<(KO, VO)>>,
    ) -> Result<u64>
    where
        K0: Key + ?Sized,
        V0: Value + ?Sized,
        K1: Key + ?Sized,
        V1: Value + ?Sized,
        KO: AsValue<K1>,
        VO: AsValue<V1>,
    {
        check_name(from.name())?;
        check_name(to.name())?;
        if to.name() != from.name() && self.exists(to.name())? {
            return Err(Error::TableExists(to.name().to_owned()));
        }
        let old_name = format!("{}{INDEX_SEP}{INDEX_SEP}convert", from.name());
        self.all_or_nothing(|| {
            if !self.rename(from.name(), &old_name)? {
                return Ok(0);
            }
            let index = self.open_table(&old_name, &K0::type_name(), &V0::type_name())?;
            let old = TableMut::<K0, V0>::new(self, index);
            let mut new = self.open(to)?;
            let mut kept = 0u64;
            for entry in &old {
                let (key, row) = entry?;
                if let Some((key, row)) = f(key, row)? {
                    new.insert(key, row)?;
                    kept = kept.saturating_add(1);
                }
            }
            for index in self.index_tables(&old_name)? {
                self.delete_one(&index)?;
            }
            self.delete_one(&old_name)?;
            Ok(kept)
        })
    }

    /// The names of all tables, in sorted order. Index tables aren't listed.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn list_tables(&self) -> Result<Vec<String>> {
        let st = self.st()?;
        self.with_catalog(&st, super::list_tables)
    }

    /// Discards every change. Dropping the transaction does the same; this
    /// just says so out loud.
    pub fn abort(self) {}

    /// Runs `f`, a change made of several, and fails the transaction if `f`
    /// fails or panics, as part of it may have been made.
    pub(crate) fn all_or_nothing<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        {
            let st = self.st()?;
            st.check_failed()?;
            if st.blob_open {
                return Err(Error::BlobWriterOpen);
            }
        }
        let mut failing = FailOnDrop(Some(self));
        let result = f();
        if result.is_ok() {
            failing.0 = None;
        }
        result
    }

    /// The whole names of `table`'s index tables.
    pub(crate) fn index_tables(&self, table: &str) -> Result<Vec<String>> {
        let st = self.st()?;
        self.with_catalog(&st, |src, catalog| super::index_tables(src, catalog, table))
    }

    /// Runs `f` on the catalog as this transaction sees it.
    fn with_catalog<T>(
        &self,
        st: &TxState,
        f: impl FnOnce(&dyn Source, Option<NodePtr>) -> Result<T>,
    ) -> Result<T> {
        #[cfg(feature = "cluster")]
        if let Some(tx) = self.engine.cluster() {
            return f(self, Some(tx.cluster.root(cluster::CATALOG)));
        }
        let file = st.file_ref()?;
        f(&file.ws.view(self.pager()), file.catalog)
    }

    /// Table `name`'s metadata as the catalog holds it.
    fn catalog_get(&self, st: &TxState, name: &str) -> Result<Option<TableMeta>> {
        self.with_catalog(st, |src, catalog| {
            btree::get(src, catalog, name.as_bytes())?
                .map(|entry| TableMeta::decode(entry.value()))
                .transpose()
        })
    }

    fn catalog_put(&self, st: &mut TxState, name: &str, meta: &[u8]) -> Result<()> {
        #[cfg(feature = "cluster")]
        if let Some(tx) = self.engine.cluster() {
            return tx.put(cluster::CATALOG, name.as_bytes(), meta).map(drop);
        }
        let pager = self.pager();
        let FileTx { ws, catalog, .. } = st.file_mut()?;
        btree::insert(
            pager,
            ws,
            catalog,
            name.as_bytes(),
            meta,
            &mut |_, _| Ok(()),
        )
        .map(drop)
    }

    fn catalog_remove(&self, st: &mut TxState, name: &str) -> Result<()> {
        #[cfg(feature = "cluster")]
        if let Some(tx) = self.engine.cluster() {
            return tx.delete(cluster::CATALOG, name.as_bytes()).map(drop);
        }
        let pager = self.pager();
        let FileTx { ws, catalog, .. } = st.file_mut()?;
        btree::remove(pager, ws, catalog, name.as_bytes(), &mut |_, _| Ok(())).map(drop)
    }

    /// Sets whether the table may change only through an [`IndexedMut`],
    /// and with `altered` that its set of indexes changed. Returns the
    /// version of that set an [`IndexedMut`] must hold to change the table.
    pub(crate) fn set_indexes(&self, index: usize, indexed: bool, altered: bool) -> Result<u64> {
        #[cfg(feature = "cluster")]
        if altered {
            self.alter(index)?;
        }
        let mut st = self.st_mut()?;
        st.table(index)?;
        let table = st
            .tables
            .get_mut(index)
            .ok_or(Error::Corruption("unknown table handle"))?;
        table.indexed = indexed;
        if altered {
            table.indexes = table.indexes.wrapping_add(1);
        }
        Ok(table.indexes)
    }

    /// Fails unless `indexes` is the table's version of its set of indexes,
    /// so an [`IndexedMut`] opened before another changed it can't skip one.
    pub(crate) fn check_indexes(&self, index: usize, indexes: u64) -> Result<()> {
        let st = self.st()?;
        let table = st.table(index)?;
        if table.indexes != indexes {
            return Err(Error::TableIndexed(table.name.clone()));
        }
        Ok(())
    }

    /// Notes that the table changes beyond its rows, which under the
    /// cluster engine no concurrent write to its rows, nor other such
    /// change, may race. Every change to a table's indexes, types, name or
    /// existence notes it, so its indexes can't change unseen either.
    #[cfg(feature = "cluster")]
    fn alter(&self, index: usize) -> Result<()> {
        let root = self.st()?.table(index)?.meta.root;
        self.alter_root(root)
    }

    /// [`alter`](Self::alter) for table `name`, open or not, if it exists.
    #[cfg(feature = "cluster")]
    fn alter_named(&self, name: &str) -> Result<()> {
        if self.engine.cluster().is_none() {
            return Ok(());
        }
        let root = {
            let st = self.st()?;
            match st.position(name) {
                Some(i) => st.table(i)?.meta.root,
                None => self.catalog_get(&st, name)?.and_then(|meta| meta.root),
            }
        };
        self.alter_root(root)
    }

    #[cfg(feature = "cluster")]
    fn alter_root(&self, root: Option<NodePtr>) -> Result<()> {
        if let Some(tx) = self.engine.cluster()
            && let Some(root) = root
        {
            tx.alter(root.page)?;
        }
        Ok(())
    }

    /// Fails unless a plain [`TableMut`] may change the table.
    pub(crate) fn check_unindexed(&self, index: usize) -> Result<()> {
        let st = self.st()?;
        let table = st.table(index)?;
        if table.indexed {
            return Err(Error::TableIndexed(table.name.clone()));
        }
        Ok(())
    }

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

    /// Opens table `name` as `key_type -> value_type`, creating it, or
    /// upgrading it to a newer version of its record.
    pub(crate) fn open_table(&self, name: &str, key_type: &str, value_type: &str) -> Result<usize> {
        let (index, upgrade) = self.find_table(name, key_type, value_type)?;
        if upgrade != Upgrade::None {
            #[cfg(feature = "cluster")]
            self.alter(index)?;
            self.all_or_nothing(|| {
                if upgrade == Upgrade::Rows {
                    crate::table::version_rows(self, index)?;
                }
                let mut st = self.st_mut()?;
                let table = st.change(index)?;
                table.meta.set_value_type(value_type);
                let (name, encoded) = (table.name.clone(), table.meta.encode()?);
                self.check_key(&encoded)?;
                self.catalog_put(&mut st, &name, &encoded)
            })?;
        }
        Ok(index)
    }

    fn find_table(&self, name: &str, key_type: &str, value_type: &str) -> Result<(usize, Upgrade)> {
        let mut st = self.st_mut()?;
        st.check_failed()?;
        if let Some(i) = st.position(name) {
            let meta = &st.table(i)?.meta;
            // Handles already open would go on writing rows without versions.
            return match meta.upgrade(name, key_type, value_type)? {
                Upgrade::Rows => Err(Error::TypeMismatch {
                    table: name.to_owned(),
                    stored: format!("{} -> {}", meta.key_type(), meta.value_type()),
                    requested: format!("{key_type} -> {value_type}"),
                }),
                upgrade => Ok((i, upgrade)),
            };
        }
        let mut indexed = false;
        let mut upgrade = Upgrade::None;
        let meta = if let Some(meta) = self.catalog_get(&st, name)? {
            upgrade = meta.upgrade(name, key_type, value_type)?;
            // Before the table counts as open, which rules some upgrades out.
            if upgrade != Upgrade::None && st.blob_open {
                return Err(Error::BlobWriterOpen);
            }
            indexed = !self
                .with_catalog(&st, |src, catalog| super::index_tables(src, catalog, name))?
                .is_empty();
            meta
        } else {
            self.check_key(name.as_bytes())?;
            let meta = TableMeta::new(key_type, value_type);
            self.check_key(&meta.encode()?)?;
            st.mutate(|st| {
                // A file's tree starts with its first entry, a cluster's here.
                #[cfg(feature = "cluster")]
                let meta = {
                    let mut meta = meta;
                    if let Some(tx) = self.engine.cluster() {
                        meta.root = Some(tx.cluster.root(tx.create_tree()?));
                    }
                    meta
                };
                let encoded = meta.encode()?;
                self.check_key(&encoded)?;
                self.catalog_put(st, name, &encoded)?;
                Ok(meta)
            })?
        };
        st.tables.push(OpenTable {
            name: name.to_owned(),
            meta,
            changed: false,
            deleted: false,
            indexed,
            indexes: 0,
            generation: 0,
        });
        Ok((st.tables.len().saturating_sub(1), upgrade))
    }

    fn exists(&self, name: &str) -> Result<bool> {
        let st = self.st()?;
        st.check_failed()?;
        if st.position(name).is_some() {
            return Ok(true);
        }
        Ok(self.catalog_get(&st, name)?.is_some())
    }

    /// Moves the catalog entry of one table, which may be open, to `to`.
    fn rename_one(&self, from: &str, to: &str) -> Result<bool> {
        let mut st = self.st_mut()?;
        st.check_failed()?;
        let open = st.position(from);
        let encoded = match open {
            Some(i) => st.table(i)?.meta.encode()?,
            None => match self.catalog_get(&st, from)? {
                Some(meta) => meta.encode()?,
                None => return Ok(false),
            },
        };
        self.check_key(to.as_bytes())?;
        st.mutate(|st| {
            if let Some(i) = open {
                let table = st.change(i)?;
                table.deleted = true;
                let (meta, indexed) = (table.meta.clone(), table.indexed);
                st.tables.push(OpenTable {
                    name: to.to_owned(),
                    meta,
                    changed: true,
                    deleted: false,
                    indexed,
                    indexes: 0,
                    generation: 0,
                });
            }
            self.catalog_remove(st, from)?;
            self.catalog_put(st, to, &encoded)
        })?;
        Ok(true)
    }

    fn rename(&self, from: &str, to: &str) -> Result<bool> {
        if from == to {
            return self.exists(from);
        }
        if self.exists(to)? {
            return Err(Error::TableExists(to.to_owned()));
        }
        if !self.exists(from)? {
            return Ok(false);
        }
        #[cfg(feature = "cluster")]
        self.alter_named(from)?;
        let indexes = self
            .index_tables(from)?
            .into_iter()
            .map(|index| {
                let suffix = index
                    .strip_prefix(from)
                    .ok_or(Error::Corruption("index table outside its table's prefix"))?;
                let renamed = format!("{to}{suffix}");
                Ok((index, renamed))
            })
            .collect::<Result<Vec<_>>>()?;
        // Checked before any is renamed, so an overlong name changes nothing.
        for (_, renamed) in &indexes {
            self.check_key(renamed.as_bytes())?;
        }
        self.all_or_nothing(|| {
            for (index, renamed) in &indexes {
                self.rename_one(index, renamed)?;
            }
            self.rename_one(from, to)
        })
    }

    /// Bytes in the file, and those that hold nothing live.
    pub(crate) fn space(&self) -> Result<(u64, u64)> {
        let io = self.db()?.pager.protected();
        let st = self.st()?;
        let file = io.raw().size()?;
        let (next, unused) = {
            let alloc = st.file_ref()?.ws.alloc();
            let unused: u64 = alloc.unused().map(|(_, pages)| pages).sum();
            (alloc.next_page(), unused)
        };
        let live_end = io.stored_bytes(next);
        let free = file
            .saturating_sub(live_end)
            .saturating_add(io.stored_bytes(unused));
        Ok((file, free))
    }

    /// The table's root and generation, read together.
    pub(crate) fn table_state(&self, index: usize) -> Result<(Option<NodePtr>, u64)> {
        let st = self.st()?;
        let table = st.table(index)?;
        Ok((table.meta.root, table.generation))
    }

    pub(crate) fn table_len(&self, index: usize) -> Result<u64> {
        let st = self.st()?;
        let meta = &st.table(index)?.meta;
        #[cfg(feature = "cluster")]
        if let Some(tx) = self.engine.cluster() {
            return meta.root.map_or(Ok(0), |root| tx.len(root.page));
        }
        Ok(meta.len)
    }

    pub(crate) fn check_key(&self, key: &[u8]) -> Result<()> {
        let max = max_entry(self.pager().page_size());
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
            #[cfg(feature = "cluster")]
            if let Some(tx) = self.engine.cluster() {
                return tx.put(cluster_root(st, index)?, key, stored);
            }
            let TxState { file, tables, .. } = &mut *st;
            let ws = &mut file.as_mut().ok_or_else(file_only)?.ws;
            let table = tables
                .get_mut(index)
                .ok_or(Error::Corruption("unknown table handle"))?;
            let (txn, root) = (ws.txn, &mut table.meta.root);
            let replaced =
                btree::insert(self.pager(), ws, root, key, stored, &mut |alloc, old| {
                    blob::release(alloc, txn, old)
                })?;
            if !replaced {
                table.meta.len = table.meta.len.saturating_add(1);
            }
            Ok(replaced)
        })
    }

    pub(crate) fn delete(&self, index: usize, key: &[u8]) -> Result<bool> {
        let mut st = self.st_mut()?;
        st.table(index)?;
        st.mutate(|st| {
            #[cfg(feature = "cluster")]
            if let Some(tx) = self.engine.cluster() {
                let deleted = tx.delete(cluster_root(st, index)?, key)?;
                if deleted {
                    st.change(index)?;
                }
                return Ok(deleted);
            }
            let TxState { file, tables, .. } = &mut *st;
            let ws = &mut file.as_mut().ok_or_else(file_only)?.ws;
            let table = tables
                .get_mut(index)
                .ok_or(Error::Corruption("unknown table handle"))?;
            let (txn, root) = (ws.txn, &mut table.meta.root);
            let removed = btree::remove(self.pager(), ws, root, key, &mut |alloc, old| {
                blob::release(alloc, txn, old)
            })?;
            if !removed {
                return Ok(false);
            }
            table.meta.len = table.meta.len.saturating_sub(1);
            st.change(index)?;
            Ok(true)
        })
    }

    /// Turns a value encoded inline into its stored form: unchanged if it
    /// fits a leaf, else written out as a blob.
    pub(crate) fn store_value<'a>(&self, index: usize, inline: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        self.st()?.table(index)?;
        let value = inline.get(1..).unwrap_or_default();
        if self.fits_leaf(value) {
            return Ok(inline.into());
        }
        self.store_blob(index, value).map(Into::into)
    }

    pub(crate) fn fits_leaf(&self, value: &[u8]) -> bool {
        value.len() < self.inline_limit()
    }

    /// Values shorter than this stay in the tree; the rest become blobs.
    fn inline_limit(&self) -> usize {
        let page_size = self.pager().page_size();
        #[cfg(feature = "cluster")]
        if self.engine.cluster().is_some() {
            return cluster::max_payload(page_size);
        }
        max_inline(page_size)
    }

    /// Writes encoded `value` out as a blob and returns its stored form.
    pub(crate) fn store_blob(&self, index: usize, value: &[u8]) -> Result<Vec<u8>> {
        // Checked first: `put` failing later would strand the blob's pages.
        self.st()?.table(index)?;
        self.st_mut()?.mutate(|st| {
            let mut writer = self.extent_writer().expecting(to_u64(value.len()));
            self.write_blob(st, &mut writer, value)?;
            self.finish_blob(st, writer)
        })
    }

    /// Streams a stored blob into this transaction, optionally prepending
    /// a record version. Source and destination page sizes may differ.
    pub(crate) fn copy_blob(
        &self,
        index: usize,
        source: &Pager,
        blob: &blob::BlobRef,
        prefix: &[u8],
    ) -> Result<Vec<u8>> {
        self.st()?.table(index)?;
        self.st_mut()?.mutate(|st| {
            let len = blob.len.saturating_add(to_u64(prefix.len()));
            let mut writer = self.extent_writer().expecting(len);
            self.write_blob(st, &mut writer, prefix)?;
            let mut batches = blob::Batches::new(source, blob)?;
            while let Some(bytes) = batches.next()? {
                self.write_blob(st, &mut writer, bytes)?;
            }
            self.finish_blob(st, writer)
        })
    }

    /// Takes a staged blob into the transaction and returns its stored form.
    pub(crate) fn attach_blob(&self, index: usize, mut blob: StagedBlob) -> Result<Vec<u8>> {
        let mut st = self.st_mut()?;
        st.table(index)?;
        blob.check(self.db()?)?;
        st.mutate(|st| {
            let ws = &mut st.file_mut()?.ws;
            ws.modified = true;
            let txn = ws.txn;
            blob.attach(&mut ws.alloc(), txn)
        })
    }

    /// Opens a blob for `index`, returning the writer for it.
    pub(crate) fn blob_start(&self, index: usize) -> Result<ExtentWriter> {
        let mut st = self.st_mut()?;
        st.check_failed()?;
        st.table(index)?;
        if st.blob_open {
            return Err(Error::BlobWriterOpen);
        }
        st.blob_open = true;
        Ok(self.extent_writer())
    }

    pub(crate) fn blob_write(&self, writer: &mut ExtentWriter, data: &[u8]) -> Result<()> {
        self.st_mut()?.guard(|st| self.write_blob(st, writer, data))
    }

    pub(crate) fn blob_finish(&self, writer: ExtentWriter) -> Result<Vec<u8>> {
        let mut st = self.st_mut()?;
        st.blob_open = false;
        st.guard(|st| self.finish_blob(st, writer))
    }

    pub(crate) fn blob_abort(&self, writer: ExtentWriter) {
        if let Ok(mut st) = self.cell.try_borrow_mut() {
            st.blob_open = false;
            #[cfg(feature = "cluster")]
            let aborted = match self.engine.cluster() {
                Some(tx) => tx.cluster.store.free(&writer.extents()),
                None => st.file_ref().and_then(|file| writer.abort(&file.ws)),
            };
            #[cfg(not(feature = "cluster"))]
            let aborted = st.file_ref().and_then(|file| writer.abort(&file.ws));
            st.failed |= aborted.is_err();
        }
    }

    /// A writer whose values below the engine's limit stay inline.
    fn extent_writer(&self) -> ExtentWriter {
        ExtentWriter::new().inline_below(self.inline_limit())
    }

    fn write_blob(&self, st: &mut TxState, writer: &mut ExtentWriter, data: &[u8]) -> Result<()> {
        #[cfg(feature = "cluster")]
        if let Some(tx) = self.engine.cluster() {
            return writer.write(self.pager(), &mut tx.place(), data);
        }
        writer.write(self.pager(), &mut st.file_mut()?.ws, data)
    }

    fn finish_blob(&self, st: &mut TxState, mut writer: ExtentWriter) -> Result<Vec<u8>> {
        #[cfg(feature = "cluster")]
        if let Some(tx) = self.engine.cluster() {
            return writer
                .finish(self.pager(), &mut tx.place())?
                .stored(tx.xid());
        }
        let ws = &mut st.file_mut()?.ws;
        writer.finish(self.pager(), ws)?.stored(ws.txn)
    }

    pub(crate) fn sync(self) -> Result<()> {
        let db = self.db()?;
        let (epoch, txn) = self.st()?.file_ref()?.base()?;
        db.make_durable(epoch, txn)?;
        db.trim();
        Ok(())
    }
}

/// The cluster tree of an open table.
#[cfg(feature = "cluster")]
fn cluster_root(st: &TxState, index: usize) -> Result<u64> {
    let root = st.table(index)?.meta.root;
    root.map(|r| r.page)
        .ok_or(Error::Corruption("a cluster table without a tree"))
}

impl Source for WriteTxn {
    fn pager(&self) -> &Pager {
        match &self.engine {
            Engine::File(db) => &db.pager,
            #[cfg(feature = "cluster")]
            Engine::Cluster(tx) => &tx.cluster.store.pager,
        }
    }

    fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
        self.st()?.file_ref()?.ws.load(self.pager(), ptr)
    }

    fn page_limit(&self) -> u64 {
        self.st()
            .ok()
            .and_then(|st| Some(st.file.as_ref()?.ws.alloc().next_page()))
            .unwrap_or(u64::MAX)
    }

    fn table_generation(&self, index: usize) -> Option<u64> {
        let st = self.st().ok()?;
        st.table(index).ok().map(|t| t.generation)
    }

    #[cfg(feature = "cluster")]
    fn cluster(&self) -> Option<View<'_>> {
        let tx = self.engine.cluster()?;
        Some(View {
            cluster: &tx.cluster,
            snap: &tx.snap,
        })
    }
}

impl Drop for WriteTxn {
    fn drop(&mut self) {
        // A cluster transaction aborts as its `ClusterWrite` drops.
        if let Some(file) = &mut self.cell.get_mut().file
            && let Some(state) = file.state.take()
            && let Some(db) = self.engine.file()
        {
            // A no-op after a commit, which persisted the log.
            file.ws.alloc().rollback();
            db.release_writer(state);
        }
    }
}

impl fmt::Debug for WriteTxn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let txn = match &self.engine {
            Engine::File(_) => self
                .cell
                .try_borrow()
                .ok()
                .and_then(|st| Some(st.file.as_ref()?.ws.txn)),
            #[cfg(feature = "cluster")]
            Engine::Cluster(tx) => Some(tx.xid()),
        };
        f.debug_struct("WriteTxn")
            .field("txn", &txn)
            .finish_non_exhaustive()
    }
}
