//! Secondary indexes. Each one is a table of its own, named after the indexed
//! table, whose keys are an index key's part encoding followed by a row's key
//! and whose values are empty. The rows under one index key so sit together,
//! in key order.

use std::{
    borrow::{Borrow, Cow},
    fmt,
    ops::{Bound, Deref, RangeBounds},
};

use super::{
    Range, Table, TableDef, TableMut, Tree, VALUE_BUF, get, prefix_bounds, prefix_end,
    query::{Indexes, Query},
    range_bounds, with_buf, with_key,
};
use crate::{
    AsValue, Error, Key, KeyPart, ReadTxn, Result, Value, WriteTxn, blob,
    btree::{Entry, Source},
    crypto::wipe_plaintext,
};

/// Separates a table's name from an index's in the catalog, so table names
/// can't hold it.
pub(crate) const INDEX_SEP: char = '\0';

/// Rows `remove_range` and `retain` collect per seek.
const BATCH: usize = 256;

/// Rejects a table name only an index table may have.
pub(crate) fn check_name(name: &str) -> Result<()> {
    if name.contains(INDEX_SEP) {
        return Err(Error::InvalidName(name.to_owned()));
    }
    Ok(())
}

/// An index of rows of type `V` by keys of type `I`, which can be integers,
/// `bool`, `String`, `Vec<u8>`, or tuples of these.
///
/// An index is declared once as a constant, then listed in an
/// [`IndexedDef`]. Its function sees each row as it's written and returns
/// the row's index key, or with [`multi`](Self::multi), any number of them.
///
/// The name identifies the index in the file. An index listed under a new
/// name is built from the rows already there, and one no longer listed is
/// dropped, so **give an index a new name whenever its function changes**:
/// keeping the name keeps the entries the old function made.
///
/// ```
/// use tachyon_db::{Index, IndexedDef, TableDef, record};
///
/// record! {
///     pub struct Issue => IssueRef {
///         pub author: u64,
///         pub open: bool,
///         pub labels: Vec<u32>,
///     }
/// }
///
/// const BY_AUTHOR: Index<Issue, u64> = Index::new("by_author", |issue| issue.author);
/// const BY_LABEL: Index<Issue, u32> = Index::multi("by_label", |issue| issue.labels.clone());
/// const ISSUES: IndexedDef<u64, Issue> =
///     IndexedDef::new(TableDef::new("issues"), &[&BY_AUTHOR, &BY_LABEL]);
/// ```
pub struct Index<V: Value + ?Sized, I: KeyPart> {
    name: &'static str,
    keys: Extract<V, I>,
}

enum Extract<V: Value + ?Sized, I> {
    One(fn(&V) -> I),
    Many(fn(&V) -> Vec<I>),
}

impl<V: Value + ?Sized, I: KeyPart> Index<V, I> {
    /// Declares an index called `name` that files each row under `key(row)`.
    #[must_use]
    pub const fn new(name: &'static str, key: fn(&V) -> I) -> Self {
        Self {
            name,
            keys: Extract::One(key),
        }
    }

    /// Declares an index called `name` that files each row under every key
    /// `keys(row)` returns, such as each of its tags. A row is found once per
    /// distinct key.
    #[must_use]
    pub const fn multi(name: &'static str, keys: fn(&V) -> Vec<I>) -> Self {
        Self {
            name,
            keys: Extract::Many(keys),
        }
    }

    /// The index's name.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        self.name
    }
}

impl<V: Value + ?Sized, I: KeyPart> fmt::Debug for Index<V, I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Index")
            .field("name", &self.name)
            .field("key", &I::type_name())
            .finish_non_exhaustive()
    }
}

mod sealed {
    pub trait Sealed {}
}

impl<V: Value + ?Sized, I: KeyPart> sealed::Sealed for Index<V, I> {}

/// An [`Index`] of rows of type `V`, whatever its key type, as
/// [`IndexedDef::new`] lists them. Only `Index` implements it.
pub trait AnyIndex<V: Value + ?Sized>: sealed::Sealed {
    #[doc(hidden)]
    fn name(&self) -> &'static str;
    #[doc(hidden)]
    fn key_type(&self) -> Cow<'static, str>;
    /// Appends the part encodings of `row`'s index keys.
    #[doc(hidden)]
    fn parts(&self, row: &V::Owned, out: &mut Vec<Vec<u8>>);
}

impl<V: Value + ?Sized, I: KeyPart> AnyIndex<V> for Index<V, I>
where
    V::Owned: Borrow<V>,
{
    fn name(&self) -> &'static str {
        self.name
    }

    fn key_type(&self) -> Cow<'static, str> {
        I::type_name()
    }

    fn parts(&self, row: &V::Owned, out: &mut Vec<Vec<u8>>) {
        match self.keys {
            Extract::One(key) => out.push(part(&key(row.borrow()))),
            Extract::Many(keys) => out.extend(keys(row.borrow()).iter().map(part)),
        }
    }
}

pub(super) fn part<I: KeyPart>(key: &I) -> Vec<u8> {
    let mut out = Vec::new();
    key.encode_part(&mut out);
    out
}

/// A table and its indexes, declared in one place. [`ReadTxn::indexed`] and
/// [`WriteTxn::indexed`] open it.
///
/// ```
/// use tachyon_db::{Db, Index, IndexedDef, Options, TableDef};
///
/// const BY_LEN: Index<str, u32> = Index::new("by_len", |name| name.len() as u32);
/// const NAMES: IndexedDef<u64, str> = IndexedDef::new(TableDef::new("names"), &[&BY_LEN]);
///
/// # fn main() -> tachyon_db::Result<()> {
/// let db = Db::in_memory(Options::default())?;
/// db.write(|tx| {
///     let mut names = tx.indexed(NAMES)?;
///     names.insert(1, "Ada")?;
///     names.insert(2, "Grace")?;
///     names.insert(3, "Alan")?;
///     Ok(())
/// })?;
///
/// let rx = db.begin_read();
/// let names = rx.indexed(NAMES)?;
/// let short: Vec<String> = names
///     .by(&BY_LEN, ..=4)
///     .map(|row| row.map(|(_, name)| name))
///     .collect::<Result<_, _>>()?;
/// assert_eq!(short, ["Ada", "Alan"]);
/// # Ok(())
/// # }
/// ```
pub struct IndexedDef<K: Key + ?Sized, V: Value + ?Sized + 'static> {
    table: TableDef<K, V>,
    indexes: &'static [&'static dyn AnyIndex<V>],
}

impl<K: Key + ?Sized, V: Value + ?Sized + 'static> IndexedDef<K, V> {
    /// Declares `table` with `indexes`.
    #[must_use]
    pub const fn new(table: TableDef<K, V>, indexes: &'static [&'static dyn AnyIndex<V>]) -> Self {
        Self { table, indexes }
    }

    /// The indexed table.
    #[must_use]
    pub const fn table(&self) -> TableDef<K, V> {
        self.table
    }

    fn check(&self) -> Result<()> {
        check_name(self.table.name())?;
        for (i, index) in self.indexes.iter().enumerate() {
            let name = index.name();
            let repeated = self
                .indexes
                .get(..i)
                .unwrap_or_default()
                .iter()
                .any(|o| o.name() == name);
            if name.is_empty() || name.contains(INDEX_SEP) || repeated {
                return Err(Error::InvalidName(name.to_owned()));
            }
        }
        Ok(())
    }

    fn index_table(&self, index: &str) -> String {
        format!("{}{INDEX_SEP}{index}", self.table.name())
    }

    /// The type an index table is created with, so changing the index key's
    /// type under the same name fails to open rather than misreads.
    fn key_type(index_key: &str) -> String {
        format!("{index_key}+{}", K::type_name())
    }

    /// The declared index called `name`, which must have keys of `key_type`.
    fn find(&self, name: &str, key_type: &str) -> Result<&'static dyn AnyIndex<V>> {
        let Some(index) = self.indexes.iter().find(|i| i.name() == name) else {
            return Err(Error::TableNotFound(self.index_table(name)));
        };
        if index.key_type() != key_type {
            return Err(Error::TypeMismatch {
                table: self.index_table(name),
                stored: index.key_type().into_owned(),
                requested: key_type.to_owned(),
            });
        }
        Ok(*index)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized + 'static> Clone for IndexedDef<K, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized + 'static> Copy for IndexedDef<K, V> {}

impl<K: Key + ?Sized, V: Value + ?Sized + 'static> fmt::Debug for IndexedDef<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<_> = self.indexes.iter().map(|i| i.name()).collect();
        f.debug_struct("IndexedDef")
            .field("table", &self.table)
            .field("indexes", &names)
            .finish()
    }
}

/// An indexed table in a [`ReadTxn`]. It reads like a [`Table`], which it
/// dereferences to, and adds lookups by index; see [`IndexedDef`].
pub struct IndexedTable<'t, K: Key + ?Sized, V: Value + ?Sized + 'static> {
    table: Table<'t, K, V>,
    txn: &'t ReadTxn,
    def: IndexedDef<K, V>,
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized + 'static> IndexedTable<'t, K, V> {
    pub(crate) fn open(txn: &'t ReadTxn, def: IndexedDef<K, V>) -> Result<Self> {
        def.check()?;
        Ok(Self {
            table: txn.open(def.table)?,
            txn,
            def,
        })
    }

    /// The rows filed under `key` in `index`, in key order. Narrow them with
    /// [`Query::and`].
    #[must_use]
    pub fn eq<I: KeyPart>(&self, index: &Index<V, I>, key: impl Borrow<I>) -> Query<'_, K, V> {
        Query::new(
            self,
            index.name,
            &I::type_name(),
            Some(eq_bounds(key.borrow())),
            skip::<I>,
        )
    }

    /// The rows filed under keys in `range` of `index`, in index key order
    /// and then key order. With [`Index::multi`], a row is found once per
    /// matching key.
    #[must_use]
    pub fn by<I: KeyPart, R: RangeBounds<I>>(
        &self,
        index: &Index<V, I>,
        range: R,
    ) -> Query<'_, K, V> {
        Query::new(
            self,
            index.name,
            &I::type_name(),
            part_bounds(&range),
            skip::<I>,
        )
    }

    /// Checks that each declared index holds exactly the entries the rows
    /// call for. [`Db::check_integrity`](crate::Db::check_integrity) checks every table's
    /// structure, but knows no row types, so it can't tell an index that
    /// misses a row from one that doesn't.
    ///
    /// # Errors
    /// Fails with [`Error::Corruption`] if an index disagrees with the rows,
    /// if the backend fails, or if a row doesn't decode as `V`.
    pub fn check(&self) -> Result<()> {
        for &index in self.def.indexes {
            let name = self.def.index_table(index.name());
            let key_type = IndexedDef::<K, V>::key_type(&index.key_type());
            let (root, len) = self.txn.open_table(&name, &key_type, &<()>::type_name())?;
            let mut expected = 0_u64;
            let mut rows = self.table.iter();
            while let Some(entry) = rows.next_entry()? {
                let row = blob::owned::<V>(self.txn.pager(), entry.value())?;
                let mut parts = Parts::default();
                index.parts(&row, &mut parts.0);
                parts.0.sort_unstable();
                parts.0.dedup_by(|a, b| {
                    let same = a == b;
                    if same {
                        wipe_plaintext(a);
                    }
                    same
                });
                for part in &mut parts.0 {
                    part.extend_from_slice(entry.key());
                    if crate::btree::get(self.txn, root, part)?.is_none() {
                        return Err(Error::Corruption("an index misses a row"));
                    }
                }
                expected = expected.saturating_add(crate::num::to_u64(parts.0.len()));
            }
            // Every entry the rows call for is there, so any more are extra.
            if self.txn.table_len(root, len)? != expected {
                return Err(Error::Corruption("an index holds entries no row calls for"));
            }
        }
        Ok(())
    }
}

impl<'a, K: Key + ?Sized, V: Value + ?Sized + 'static> Indexes<'a> for IndexedTable<'_, K, V> {
    fn rows(&'a self) -> Result<Tree<'a>> {
        Ok(self.table.tree())
    }

    fn index(&'a self, name: &str, key_type: &str) -> Result<Tree<'a>> {
        let index = self.def.find(name, key_type)?;
        let table = self.def.index_table(name);
        let key_type = IndexedDef::<K, V>::key_type(&index.key_type());
        let (root, _) = self.txn.open_table(&table, &key_type, &<()>::type_name())?;
        Ok(Tree {
            src: self.txn,
            root,
            watch: None,
        })
    }
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized + 'static> Deref for IndexedTable<'t, K, V> {
    type Target = Table<'t, K, V>;

    fn deref(&self) -> &Self::Target {
        &self.table
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized + 'static> fmt::Debug for IndexedTable<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexedTable")
            .field("def", &self.def)
            .finish_non_exhaustive()
    }
}

/// An indexed table in a [`WriteTxn`]. Every change through it updates the
/// indexes in the same transaction. It reads like a [`TableMut`], which it
/// dereferences to, and adds lookups by index; see [`IndexedDef`].
///
/// A change is all or nothing: if one fails part-way, the transaction fails
/// with it, as with [`Error::TransactionFailed`].
pub struct IndexedMut<'t, K: Key + ?Sized, V: Value + ?Sized + 'static> {
    table: TableMut<'t, K, V>,
    indexes: Vec<OpenIndex<'t, V>>,
    /// The table's version of its set of indexes this handle keeps.
    version: u64,
    def: IndexedDef<K, V>,
}

/// An index and its table.
type OpenIndex<'t, V> = (&'static dyn AnyIndex<V>, TableMut<'t, [u8], ()>);

/// One index entry to add or remove.
struct Change {
    index: usize,
    key: Vec<u8>,
    add: bool,
}

/// Index entries hold row data, so they're wiped like any other plaintext.
impl Drop for Change {
    fn drop(&mut self) {
        wipe_plaintext(&mut self.key);
    }
}

/// Index entries, wiped when dropped.
#[derive(Default)]
struct Parts(Vec<Vec<u8>>);

impl Drop for Parts {
    fn drop(&mut self) {
        self.0.iter_mut().for_each(wipe_plaintext);
    }
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized + 'static> IndexedMut<'t, K, V> {
    /// Opens the table, builds the indexes it doesn't have yet from its rows,
    /// and drops those `def` no longer lists.
    pub(crate) fn open(txn: &'t WriteTxn, def: IndexedDef<K, V>) -> Result<Self> {
        def.check()?;
        let table_index = txn.open_table(def.table.name(), &K::type_name(), &V::type_name())?;
        let table = TableMut::keeping_indexes(txn, table_index);
        let stored = txn.index_tables(def.table.name())?;
        let index_table = |index: &dyn AnyIndex<V>| {
            let name = def.index_table(index.name());
            let key_type = IndexedDef::<K, V>::key_type(&index.key_type());
            (name, key_type)
        };
        // Type checks of existing indexes come first, as they change nothing.
        for index in def.indexes {
            let (name, key_type) = index_table(*index);
            if stored.contains(&name) {
                txn.open_table(&name, &key_type, &<()>::type_name())?;
            }
        }
        txn.all_or_nothing(|| {
            let declared: Vec<_> = def.indexes.iter().map(|i| index_table(*i).0).collect();
            let mut altered = false;
            for stale in stored.iter().filter(|name| !declared.contains(name)) {
                txn.delete_one(stale)?;
                altered = true;
            }
            let mut indexes = Vec::with_capacity(def.indexes.len());
            for index in def.indexes {
                let (name, key_type) = index_table(*index);
                let handle = txn.open_table(&name, &key_type, &<()>::type_name())?;
                let handle = TableMut::keeping_indexes(txn, handle);
                if !stored.contains(&name) {
                    build(&table, *index, &handle)?;
                    altered = true;
                }
                indexes.push((*index, handle));
            }
            let version = txn.set_indexes(table_index, !indexes.is_empty(), altered)?;
            Ok(Self {
                table,
                indexes,
                version,
                def,
            })
        })
    }

    /// Inserts or replaces the row under `key`, updates the indexes, and
    /// returns whether a row was replaced.
    ///
    /// # Errors
    /// Fails with [`Error::KeyTooLarge`] for a key, or an index key followed
    /// by the key, over a quarter of a page, or if the backend does.
    pub fn insert(&mut self, key: impl AsValue<K>, row: impl AsValue<V>) -> Result<bool> {
        with_key(key, |key| {
            self.table.txn().check_key(key)?;
            with_buf(&VALUE_BUF, |value| {
                row.encode_into(value);
                let row = V::decode(value)?;
                let old = self.get_encoded(key)?;
                let changes = self.changes(key, old.as_ref(), Some(&row))?;
                self.table.txn().all_or_nothing(|| {
                    self.apply(&changes)?;
                    self.table.put_encoded(key, value)
                })
            })
        })
    }

    /// Removes the row under `key` and its index entries, and returns whether
    /// it was present.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn remove(&mut self, key: impl AsValue<K>) -> Result<bool> {
        with_key(key, |key| self.remove_encoded(key))
    }

    /// Removes every row with a key in `range`, and returns how many there
    /// were.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn remove_range<KR: Borrow<K>, R: RangeBounds<KR>>(&mut self, range: R) -> Result<u64> {
        let (mut start, end) = range_bounds::<K, _>(&range);
        let mut removed = 0u64;
        loop {
            let keys = batch(self.table.scan(start, end.clone()), |_| Ok(true))?;
            let Some(last) = keys.last() else {
                return Ok(removed);
            };
            // As in `TableMut::remove_range`.
            start = Bound::Excluded(last.clone());
            for key in &keys {
                self.remove_found(key)?;
                removed = removed.saturating_add(1);
            }
        }
    }

    /// Keeps only the rows for which `keep` returns true, visiting them in key
    /// order, and returns how many were removed.
    ///
    /// # Errors
    /// Fails if the backend does, if stored data fails its checks, or if a row
    /// doesn't decode as `K` and `V`.
    pub fn retain(&mut self, mut keep: impl FnMut(&K::Owned, &V::Owned) -> bool) -> Result<u64> {
        let (mut after, mut removed) = (Bound::Unbounded, 0u64);
        loop {
            let mut last = None::<Vec<u8>>;
            let pager = self.table.txn().pager();
            let doomed = batch(self.table.scan(after, Bound::Unbounded), |entry| {
                let last = last.get_or_insert_default();
                last.clear();
                last.extend_from_slice(entry.key());
                let row = blob::owned::<V>(pager, entry.value())?;
                Ok(!keep(&K::decode(entry.key())?, &row))
            })?;
            let Some(last) = last else {
                return Ok(removed);
            };
            for key in &doomed {
                self.remove_found(key)?;
                removed = removed.saturating_add(1);
            }
            after = Bound::Excluded(last);
        }
    }

    /// The rows filed under `key` in `index`; see [`IndexedTable::eq`].
    #[must_use]
    pub fn eq<I: KeyPart>(&self, index: &Index<V, I>, key: impl Borrow<I>) -> Query<'_, K, V> {
        Query::new(
            self,
            index.name,
            &I::type_name(),
            Some(eq_bounds(key.borrow())),
            skip::<I>,
        )
    }

    /// The rows filed under keys in `range` of `index`; see
    /// [`IndexedTable::by`].
    #[must_use]
    pub fn by<I: KeyPart, R: RangeBounds<I>>(
        &self,
        index: &Index<V, I>,
        range: R,
    ) -> Query<'_, K, V> {
        Query::new(
            self,
            index.name,
            &I::type_name(),
            part_bounds(&range),
            skip::<I>,
        )
    }

    fn remove_encoded(&self, key: &[u8]) -> Result<bool> {
        let Some(old) = self.get_encoded(key)? else {
            return Ok(false);
        };
        let changes = self.changes(key, Some(&old), None)?;
        self.table.txn().all_or_nothing(|| {
            self.apply(&changes)?;
            self.table.delete_encoded(key)
        })
    }

    /// Removes a row a scan just found; see `TableMut::delete_found`.
    fn remove_found(&self, key: &[u8]) -> Result<()> {
        if self.remove_encoded(key)? {
            Ok(())
        } else {
            Err(Error::Corruption("key found by a scan but not by a lookup"))
        }
    }

    fn get_encoded(&self, key: &[u8]) -> Result<Option<V::Owned>> {
        let rows = self.table.tree()?;
        get::<V>(rows.src, rows.root, key)
    }

    /// The index entries that replacing `old` with `new` under `key` adds and
    /// removes, with the added ones' lengths checked.
    fn changes(
        &self,
        key: &[u8],
        old: Option<&V::Owned>,
        new: Option<&V::Owned>,
    ) -> Result<Vec<Change>> {
        self.table
            .txn()
            .check_indexes(self.table.index(), self.version)?;
        let entries = |index: &dyn AnyIndex<V>, row: Option<&V::Owned>| {
            let mut parts = Parts::default();
            if let Some(row) = row {
                index.parts(row, &mut parts.0);
            }
            for part in &mut parts.0 {
                part.extend_from_slice(key);
            }
            parts.0.sort_unstable();
            parts.0.dedup_by(|a, b| {
                let same = a == b;
                if same {
                    wipe_plaintext(a);
                }
                same
            });
            parts
        };
        let mut changes = Vec::new();
        for (i, (index, _)) in self.indexes.iter().enumerate() {
            let (before, after) = (entries(*index, old), entries(*index, new));
            for entry in &before.0 {
                if after.0.binary_search(entry).is_err() {
                    changes.push(Change {
                        index: i,
                        key: entry.clone(),
                        add: false,
                    });
                }
            }
            for entry in &after.0 {
                if before.0.binary_search(entry).is_err() {
                    self.table.txn().check_key(entry)?;
                    changes.push(Change {
                        index: i,
                        key: entry.clone(),
                        add: true,
                    });
                }
            }
        }
        Ok(changes)
    }

    fn apply(&self, changes: &[Change]) -> Result<()> {
        for change in changes {
            let (_, table) = self
                .indexes
                .get(change.index)
                .ok_or(Error::Corruption("unknown index"))?;
            if change.add {
                table.put_encoded(&change.key, &[])?;
            } else {
                // An entry missing already needs no removing.
                table.delete_encoded(&change.key)?;
            }
        }
        Ok(())
    }
}

/// The keys among the next [`BATCH`] entries of `rows` for which `pick`
/// returns true. The range is dropped before anything changes, so its
/// nodes can change in place.
fn batch<K: Key + ?Sized, V: Value + ?Sized>(
    mut rows: Range<'_, K, V>,
    mut pick: impl FnMut(&Entry) -> Result<bool>,
) -> Result<Vec<Vec<u8>>> {
    let mut keys = Vec::new();
    for _ in 0..BATCH {
        let Some(entry) = rows.next_entry()? else {
            break;
        };
        if pick(&entry)? {
            keys.push(entry.key().to_vec());
        }
    }
    Ok(keys)
}

/// Files every row of `table` in `index`.
fn build<K: Key + ?Sized, V: Value + ?Sized>(
    table: &TableMut<'_, K, V>,
    index: &dyn AnyIndex<V>,
    into: &TableMut<'_, [u8], ()>,
) -> Result<()> {
    let mut rows = table.scan(Bound::Unbounded, Bound::Unbounded);
    while let Some(entry) = rows.next_entry()? {
        let row = blob::owned::<V>(table.txn().pager(), entry.value())?;
        let mut parts = Parts::default();
        index.parts(&row, &mut parts.0);
        for part in &mut parts.0 {
            part.extend_from_slice(entry.key());
            into.put_encoded(part, &[])?;
        }
    }
    Ok(())
}

impl<'a, K: Key + ?Sized, V: Value + ?Sized + 'static> Indexes<'a> for IndexedMut<'_, K, V> {
    fn rows(&'a self) -> Result<Tree<'a>> {
        self.table.tree()
    }

    fn index(&'a self, name: &str, key_type: &str) -> Result<Tree<'a>> {
        self.def.find(name, key_type)?;
        self.indexes
            .iter()
            .find(|(index, _)| index.name() == name)
            .ok_or(Error::Corruption("declared index not open"))?
            .1
            .tree()
    }
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized + 'static> Deref for IndexedMut<'t, K, V> {
    type Target = TableMut<'t, K, V>;

    fn deref(&self) -> &Self::Target {
        &self.table
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized + 'static> fmt::Debug for IndexedMut<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexedMut")
            .field("def", &self.def)
            .finish_non_exhaustive()
    }
}

/// Advances past an index key's part encoding, to the row's key.
fn skip<I: KeyPart>(bytes: &mut &[u8]) -> Result<()> {
    I::decode_part(bytes).map(drop)
}

type Bounds = (Bound<Vec<u8>>, Bound<Vec<u8>>);

fn eq_bounds<I: KeyPart>(key: &I) -> Bounds {
    prefix_bounds(part(key))
}

/// The bounds of the index entries with keys in `range`, or `None` if none
/// can be. Part encodings are prefix-free, so the entries for one key are
/// exactly those starting with its encoding.
fn part_bounds<I: KeyPart>(range: &impl RangeBounds<I>) -> Option<Bounds> {
    let start = match range.start_bound() {
        Bound::Included(key) => Bound::Included(part(key)),
        Bound::Excluded(key) => match prefix_end(&part(key)) {
            Bound::Excluded(after) | Bound::Included(after) => Bound::Included(after),
            Bound::Unbounded => return None,
        },
        Bound::Unbounded => Bound::Unbounded,
    };
    let end = match range.end_bound() {
        Bound::Included(key) => prefix_end(&part(key)),
        Bound::Excluded(key) => Bound::Excluded(part(key)),
        Bound::Unbounded => Bound::Unbounded,
    };
    Some((start, end))
}
