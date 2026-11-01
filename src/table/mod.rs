//! Typed tables over the byte-level B+tree.

mod guard;
mod range;
mod write;

use std::{
    borrow::Borrow,
    cell::Cell,
    fmt,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
    thread::LocalKey,
};

pub use guard::Ref;
pub use range::{Range, Refs};
pub use write::{BlobWriter, TableMut};

use crate::{
    AsValue, BlobReader, Key, ReadTxn, Result, Value, blob,
    btree::{self, Source},
    pager::NodePtr,
};

/// A table's name and types, for declaring it once:
///
/// ```
/// use tachyon_db::TableDef;
///
/// const USERS: TableDef<u64, str> = TableDef::new("users");
/// ```
///
/// Then [`ReadTxn::open`] and [`WriteTxn::open`](crate::WriteTxn::open) take
/// it in place of a name and a turbofish.
pub struct TableDef<K: Key + ?Sized, V: Value + ?Sized> {
    name: &'static str,
    types: PhantomData<fn(&K, &V)>,
}

impl<K: Key + ?Sized, V: Value + ?Sized> TableDef<K, V> {
    /// A table called `name`.
    #[must_use]
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            types: PhantomData,
        }
    }

    /// The table's name.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        self.name
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> Clone for TableDef<K, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> Copy for TableDef<K, V> {}

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for TableDef<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableDef")
            .field("name", &self.name)
            .field("types", &(K::type_name(), V::type_name()))
            .finish()
    }
}

/// A table in a [`ReadTxn`].
pub struct Table<'t, K: Key + ?Sized, V: Value + ?Sized> {
    txn: &'t ReadTxn,
    root: Option<NodePtr>,
    len: u64,
    types: PhantomData<fn(&K, &V)>,
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized> Table<'t, K, V> {
    pub(crate) const fn new(txn: &'t ReadTxn, root: Option<NodePtr>, len: u64) -> Self {
        Self {
            txn,
            root,
            len,
            types: PhantomData,
        }
    }

    /// The value stored under `key`.
    ///
    /// # Errors
    /// I/O failures, corruption, or a value that does not decode as `V`.
    pub fn get(&self, key: impl AsValue<K>) -> Result<Option<V::Owned>> {
        with_key(key, |key| get::<V>(self.txn, self.root, key))
    }

    /// The entry under `key`, read in place from the cached page: this
    /// allocates nothing unless the value is large enough to be a blob.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn get_ref(&self, key: impl AsValue<K>) -> Result<Option<Ref<K, V>>> {
        with_key(key, |key| get_ref(self.txn, self.root, key))
    }

    /// Whether an entry exists under `key`.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn contains_key(&self, key: impl AsValue<K>) -> Result<bool> {
        with_key(key, |key| {
            Ok(btree::get(self.txn, self.root, key)?.is_some())
        })
    }

    /// Entries with keys in `range`, in key order; `.rev()` for descending.
    /// [`refs`](Range::refs) reads them in place.
    #[must_use]
    pub fn range<KR: Borrow<K>, R: RangeBounds<KR>>(&self, range: R) -> Range<'t, K, V> {
        Range::new(self.txn, Ok(self.root), &range)
    }

    /// Every entry, in key order; `.rev()` for descending.
    #[must_use]
    pub fn iter(&self) -> Range<'t, K, V> {
        Range::seek(self.txn, Ok(self.root), Bound::Unbounded, Bound::Unbounded)
    }

    /// Entries whose encoded key starts with the encoding of `prefix`:
    /// a prefix search for `str` and `[u8]` keys.
    #[must_use]
    pub fn prefix(&self, prefix: impl AsValue<K>) -> Range<'t, K, V> {
        prefix_range(self.txn, Ok(self.root), encode_arg(prefix))
    }

    /// The entry with the smallest key.
    ///
    /// # Errors
    /// I/O failures, corruption, or undecodable entries.
    pub fn first(&self) -> Result<Option<(K::Owned, V::Owned)>> {
        self.iter().next().transpose()
    }

    /// The entry with the largest key.
    ///
    /// # Errors
    /// I/O failures, corruption, or undecodable entries.
    pub fn last(&self) -> Result<Option<(K::Owned, V::Owned)>> {
        self.iter().next_back().transpose()
    }

    /// Number of entries.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.len
    }

    /// Whether the table has no entries.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl<K: Key + ?Sized> Table<'_, K, [u8]> {
    /// Streams the value under `key`, however large, in constant memory.
    /// The reader keeps this transaction's snapshot alive by itself.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn reader(&self, key: impl AsValue<K>) -> Result<Option<BlobReader>> {
        let Some(entry) = with_key(key, |key| btree::get(self.txn, self.root, key))? else {
            return Ok(None);
        };
        BlobReader::new(self.txn.snapshot().clone(), entry.value()).map(Some)
    }
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized> IntoIterator for &Table<'t, K, V> {
    type Item = Result<(K::Owned, V::Owned)>;
    type IntoIter = Range<'t, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for Table<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Table")
            .field("types", &(K::type_name(), V::type_name()))
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

fn encode<T: Value + ?Sized>(value: &T) -> Vec<u8> {
    let mut out = Vec::new();
    value.encode(&mut out);
    out
}

fn encode_arg<T: ?Sized>(value: impl AsValue<T>) -> Vec<u8> {
    let mut out = Vec::new();
    value.encode_into(&mut out);
    out
}

/// Larger buffers go back to the allocator rather than stay on the thread.
const MAX_KEPT: usize = 1 << 20;

thread_local! {
    static KEY_BUF: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
    static VALUE_BUF: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

/// Runs `f` on a buffer the thread keeps, so encoding needs no allocation
/// past the first. A nested call just gets a fresh one.
fn with_buf<R>(cell: &'static LocalKey<Cell<Vec<u8>>>, f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    let mut buf = cell.try_with(Cell::take).unwrap_or_default();
    buf.clear();
    let out = f(&mut buf);
    if buf.capacity() <= MAX_KEPT {
        cell.try_with(|kept| kept.set(buf)).ok();
    }
    out
}

/// Runs `f` on the encoding of `key`.
fn with_key<T: ?Sized, R>(key: impl AsValue<T>, f: impl FnOnce(&[u8]) -> R) -> R {
    with_buf(&KEY_BUF, |buf| {
        key.encode_into(buf);
        f(buf)
    })
}

fn decode_entry<K: Key + ?Sized, V: Value + ?Sized>(
    src: &dyn Source,
    entry: &btree::Entry,
) -> Result<(K::Owned, V::Owned)> {
    let key = K::decode(entry.key())?;
    let value = V::decode(&blob::load(src.pager(), entry.value())?)?;
    Ok((key, value))
}

// Shared by `Table` and `TableMut`, which differ only in their source.

fn get<V: Value + ?Sized>(
    src: &dyn Source,
    root: Option<NodePtr>,
    key: &[u8],
) -> Result<Option<V::Owned>> {
    btree::get(src, root, key)?
        .map(|entry| V::decode(&blob::load(src.pager(), entry.value())?))
        .transpose()
}

fn get_ref<K: Key + ?Sized, V: Value + ?Sized>(
    src: &dyn Source,
    root: Option<NodePtr>,
    key: &[u8],
) -> Result<Option<Ref<K, V>>> {
    btree::get(src, root, key)?
        .map(|entry| Ref::new(src.pager(), entry))
        .transpose()
}

fn prefix_range<K: Key + ?Sized, V: Value + ?Sized>(
    src: &dyn Source,
    root: Result<Option<NodePtr>>,
    start: Vec<u8>,
) -> Range<'_, K, V> {
    let end = prefix_end(&start);
    Range::seek(src, root, Bound::Included(start), end)
}

/// The smallest key after every key that starts with `prefix`: drop
/// trailing 0xFF bytes, then increment the last byte.
fn prefix_end(prefix: &[u8]) -> Bound<Vec<u8>> {
    let kept = prefix.iter().rposition(|&b| b != 0xFF);
    let Some(mut end) = kept.and_then(|i| prefix.get(..=i)).map(<[u8]>::to_vec) else {
        return Bound::Unbounded;
    };
    if let Some(last) = end.last_mut() {
        *last = last.saturating_add(1);
    }
    Bound::Excluded(end)
}
