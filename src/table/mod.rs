//! Typed tables over the B+tree, which itself only knows about bytes.

mod guard;
mod index;
mod query;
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
pub use index::{AnyIndex, Index, IndexedDef, IndexedMut, IndexedTable};
pub(crate) use index::{INDEX_SEP, check_name};
pub use query::{Query, QueryKeys};
pub use range::{Keys, Range, Refs};
pub(crate) use write::version_rows;
pub use write::{BlobWriter, TableMut};

use crate::{
    AsValue, BlobReader, Key, ReadTxn, Result, Value, blob,
    btree::{self, Source},
    crypto::wipe_plaintext,
    pager::NodePtr,
};

/// A table's name and types, for declaring them in one place:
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
    /// Declares a table called `name`.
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
///
/// ```
/// use tachyon_db::{Db, Options};
///
/// # fn main() -> tachyon_db::Result<()> {
/// let db = Db::in_memory(Options::default())?;
/// db.write(|tx| {
///     let mut scores = tx.table::<u64, u32>("scores")?;
///     scores.extend((0..10_u64).map(|id| (id, 100)))?;
///     Ok(())
/// })?;
///
/// let rx = db.begin_read();
/// let scores = rx.table::<u64, u32>("scores")?;
/// assert_eq!(scores.len()?, 10);
/// assert_eq!(scores.get(3)?, Some(100));
///
/// let newest: Vec<u64> = scores
///     .range(2u64..5)
///     .rev()
///     .map(|entry| entry.map(|(id, _)| id))
///     .collect::<Result<_, _>>()?;
/// assert_eq!(newest, [4, 3, 2]);
/// # Ok(())
/// # }
/// ```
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

    const fn tree(&self) -> Tree<'t> {
        Tree {
            src: self.txn,
            root: self.root,
            watch: None,
        }
    }

    /// Returns a copy of the value stored under `key`, decoded.
    ///
    /// # Errors
    /// Fails if the backend does, if stored data fails its checks, or if the
    /// value doesn't decode as `V`.
    pub fn get(&self, key: impl AsValue<K>) -> Result<Option<V::Owned>> {
        with_key(key, |key| get::<V>(self.txn, self.root, key))
    }

    /// Returns the entry under `key`, read in place from the cached page. This
    /// allocates nothing, and a value too large to lie on a leaf is read when
    /// it's first asked for.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn get_ref(&self, key: impl AsValue<K>) -> Result<Option<Ref<K, V>>> {
        with_key(key, |key| get_ref(self.txn, self.root, key))
    }

    /// Returns whether an entry exists under `key`.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn contains_key(&self, key: impl AsValue<K>) -> Result<bool> {
        with_key(key, |key| {
            Ok(btree::find(self.txn, self.root, key, |_, _| ())?.is_some())
        })
    }

    /// Iterates over the entries with keys in `range`, in key order. Call
    /// `.rev()` for descending, [`refs`](Range::refs) to read them in place, or
    /// [`keys`](Range::keys) to leave values unread.
    #[must_use]
    pub fn range<KR: Borrow<K>, R: RangeBounds<KR>>(&self, range: R) -> Range<'t, K, V> {
        let (start, end) = range_bounds::<K, _>(&range);
        Range::seek(self.txn, Ok(self.root), start, end)
    }

    /// Iterates over every entry in key order. Call `.rev()` for descending.
    #[must_use]
    pub fn iter(&self) -> Range<'t, K, V> {
        Range::seek(self.txn, Ok(self.root), Bound::Unbounded, Bound::Unbounded)
    }

    /// Iterates over the entries whose encoded key starts with the encoding of
    /// `prefix`, which makes this a prefix search on `str` and `[u8]` keys.
    /// Integers encode to their full width, so on them it only matches `prefix`
    /// itself.
    #[must_use]
    pub fn prefix(&self, prefix: impl AsValue<K>) -> Range<'t, K, V> {
        let (start, end) = prefix_bounds(encode_arg(prefix));
        Range::seek(self.txn, Ok(self.root), start, end)
    }

    /// Returns the entry with the smallest key.
    ///
    /// # Errors
    /// Fails if the backend does, if stored data fails its checks, or if the
    /// entry doesn't decode as `K` and `V`.
    pub fn first(&self) -> Result<Option<(K::Owned, V::Owned)>> {
        self.iter().next().transpose()
    }

    /// Returns the entry with the largest key.
    ///
    /// # Errors
    /// Fails if the backend does, if stored data fails its checks, or if the
    /// entry doesn't decode as `K` and `V`.
    pub fn last(&self) -> Result<Option<(K::Owned, V::Owned)>> {
        self.iter().next_back().transpose()
    }

    /// The number of entries. Under the `cluster` engine this reads the
    /// table's row counts.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn len(&self) -> Result<u64> {
        self.txn.table_len(self.root, self.len)
    }

    /// Returns whether the table has no entries.
    ///
    /// # Errors
    /// Fails as [`len`](Self::len) does.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }
}

impl<K: Key + ?Sized, V: crate::record::Record> Table<'_, K, V> {
    /// Opens one struct field as a seekable stream of its encoded bytes.
    /// Positions are relative to the field. Strings contain UTF-8 and
    /// `Vec<u8>` contains the raw bytes. An absent optional field is empty.
    /// Returns `None` for a missing key.
    ///
    /// ```
    /// use std::io::Read;
    /// use tachyon_db::{Db, Options, record};
    /// record! {
    ///     pub struct Track => TrackRef {
    ///         pub title: String,
    ///         pub audio: Vec<u8>,
    ///     }
    /// }
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// let track = Track { title: "Blue".into(), audio: vec![7; 1 << 20] };
    /// db.write(|tx| tx.table::<u64, Track>("music")?.insert(1, &track).map(drop))?;
    /// let rx = db.begin_read();
    /// let music = rx.table::<u64, Track>("music")?;
    /// let mut title = String::new();
    /// music.field_reader(1, "title")?.unwrap().read_to_string(&mut title)?;
    /// assert_eq!(title, "Blue");
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Returns [`InvalidName`](crate::Error::InvalidName) for a field `V`
    /// doesn't declare, and fails if the backend does or stored data fails
    /// its checks.
    pub fn field_reader(&self, key: impl AsValue<K>, field: &str) -> Result<Option<BlobReader>> {
        let index = crate::record::field_index::<V>(field)?;
        self.encoded_reader(key)?
            .map(|reader| crate::record::field_reader::<V>(reader, index))
            .transpose()
    }
}

impl<K: Key + ?Sized> Table<'_, K, [u8]> {
    /// Opens the value under `key` as a stream, which reads it in constant
    /// memory however large it is. The reader keeps this transaction's snapshot
    /// alive by itself, so it can outlive the transaction.
    ///
    /// ```
    /// use std::io::{Read, Seek, SeekFrom, Write};
    /// use tachyon_db::{Db, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// let tx = db.begin_write()?;
    /// let mut files = tx.table::<str, [u8]>("files")?;
    /// let mut writer = files.writer("log")?;
    /// writer.write_all(b"hello, world")?;
    /// writer.finish()?;
    /// drop(files);
    /// tx.commit()?;
    ///
    /// let rx = db.begin_read();
    /// let mut reader = rx.table::<str, [u8]>("files")?.reader("log")?.unwrap();
    /// reader.seek(SeekFrom::Start(7))?;
    /// let mut tail = String::new();
    /// reader.read_to_string(&mut tail)?;
    /// assert_eq!(tail, "world");
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn reader(&self, key: impl AsValue<K>) -> Result<Option<BlobReader>> {
        self.encoded_reader(key)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> Table<'_, K, V> {
    fn encoded_reader(&self, key: impl AsValue<K>) -> Result<Option<BlobReader>> {
        let Some(entry) = with_key(key, |key| btree::get(self.txn, self.root, key))? else {
            return Ok(None);
        };
        BlobReader::new(self.txn.pin().clone(), entry.value()).map(Some)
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
            .finish_non_exhaustive()
    }
}

/// A table's tree as a query reads it, and in a write transaction, the
/// table's handle index and generation, which tell when it changed.
#[derive(Clone, Copy)]
struct Tree<'t> {
    src: &'t dyn Source,
    root: Option<NodePtr>,
    watch: Option<(usize, u64)>,
}

impl Tree<'_> {
    fn changed(&self) -> bool {
        self.watch
            .is_some_and(|(index, generation)| self.src.table_generation(index) != Some(generation))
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
    #[allow(clippy::missing_const_for_thread_local, reason = "false positive on Android")]
    static KEY_BUF: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
    #[allow(clippy::missing_const_for_thread_local, reason = "false positive on Android")]
    static VALUE_BUF: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

/// Runs `f` on a buffer the thread keeps, so encoding needs no allocation
/// past the first. A nested call just gets a fresh one. Wiped after each use,
/// a panic in a caller's encoding included, or the thread would keep plaintext
/// long after the database is gone.
fn with_buf<R>(cell: &'static LocalKey<Cell<Vec<u8>>>, f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    struct Lease(&'static LocalKey<Cell<Vec<u8>>>, Vec<u8>);

    impl Drop for Lease {
        fn drop(&mut self) {
            let mut buf = std::mem::take(&mut self.1);
            wipe_plaintext(&mut buf);
            if buf.capacity() <= MAX_KEPT {
                self.0.try_with(|kept| kept.set(buf)).ok();
            }
        }
    }

    let mut lease = Lease(cell, cell.try_with(Cell::take).unwrap_or_default());
    lease.1.clear();
    f(&mut lease.1)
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
    let value = blob::owned::<V>(src.pager(), entry.value())?;
    Ok((key, value))
}

// Shared by `Table` and `TableMut`, which differ only in their source.

fn get<V: Value + ?Sized>(
    src: &dyn Source,
    root: Option<NodePtr>,
    key: &[u8],
) -> Result<Option<V::Owned>> {
    btree::find(src, root, key, |leaf, i| {
        blob::owned::<V>(src.pager(), leaf.value(i))
    })?
    .transpose()
}

fn get_ref<K: Key + ?Sized, V: Value + ?Sized>(
    src: &dyn Source,
    root: Option<NodePtr>,
    key: &[u8],
) -> Result<Option<Ref<K, V>>> {
    btree::get(src, root, key)?
        .map(|entry| Ref::new(src, entry))
        .transpose()
}

/// A key range's bounds, encoded.
type Bounds = (Bound<Vec<u8>>, Bound<Vec<u8>>);

fn range_bounds<K: Key + ?Sized, KR: Borrow<K>>(range: &impl RangeBounds<KR>) -> Bounds {
    let encode = |key: &KR| encode::<K>(key.borrow());
    (
        range.start_bound().map(encode),
        range.end_bound().map(encode),
    )
}

/// The bounds of every key that starts with `prefix`.
fn prefix_bounds(prefix: Vec<u8>) -> Bounds {
    let end = prefix_end(&prefix);
    (Bound::Included(prefix), end)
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
