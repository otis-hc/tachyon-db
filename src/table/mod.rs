//! Typed tables over the byte-level B+tree.

mod range;
mod write;

use std::{
    borrow::Borrow,
    fmt,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
};

pub use range::Range;
pub use write::{BlobWriter, TableMut};

use crate::{
    BlobReader, Key, ReadTxn, Result, Value, blob,
    btree::{self, Source},
    catalog::TableMeta,
    pager::NodePtr,
};

/// A table in a [`ReadTxn`].
pub struct Table<'t, K: Key + ?Sized, V: Value + ?Sized> {
    txn: &'t ReadTxn,
    meta: TableMeta,
    types: PhantomData<fn(&K, &V)>,
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized> Table<'t, K, V> {
    pub(crate) const fn new(txn: &'t ReadTxn, meta: TableMeta) -> Self {
        Self {
            txn,
            meta,
            types: PhantomData,
        }
    }

    /// The value stored under `key`.
    ///
    /// # Errors
    /// I/O failures, corruption, or a value that does not decode as `V`.
    pub fn get(&self, key: &K) -> Result<Option<V::Owned>> {
        get::<K, V>(self.txn, self.meta.root, key)
    }

    /// Entries with keys in `range`, in key order.
    #[must_use]
    pub fn range<KR: Borrow<K>, R: RangeBounds<KR>>(&self, range: R) -> Range<'t, K, V> {
        Range::new(self.txn, Ok(self.meta.root), &range)
    }

    /// Every entry, in key order.
    #[must_use]
    pub fn iter(&self) -> Range<'t, K, V> {
        Range::seek(
            self.txn,
            Ok(self.meta.root),
            Bound::Unbounded,
            Bound::Unbounded,
        )
    }

    /// Entries whose encoded key starts with the encoding of `prefix`:
    /// a prefix search for `str` and `[u8]` keys.
    #[must_use]
    pub fn prefix(&self, prefix: &K) -> Range<'t, K, V> {
        prefix_range(self.txn, Ok(self.meta.root), prefix)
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
        last::<K, V>(self.txn, self.meta.root)
    }

    /// Number of entries.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.meta.len
    }

    /// Whether the table has no entries.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.meta.len == 0
    }
}

impl<K: Key + ?Sized> Table<'_, K, [u8]> {
    /// Streams the value under `key`, however large, in constant memory.
    /// The reader keeps this transaction's snapshot alive by itself.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn reader(&self, key: &K) -> Result<Option<BlobReader>> {
        let Some(entry) = btree::get(self.txn, self.meta.root, &encode(key))? else {
            return Ok(None);
        };
        BlobReader::new(std::sync::Arc::clone(self.txn.snapshot()), entry.value()).map(Some)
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
            .field("types", &(K::TYPE_NAME, V::TYPE_NAME))
            .field("len", &self.meta.len)
            .finish_non_exhaustive()
    }
}

fn encode<T: Value + ?Sized>(value: &T) -> Vec<u8> {
    let mut out = Vec::new();
    value.encode(&mut out);
    out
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

fn get<K: Key + ?Sized, V: Value + ?Sized>(
    src: &dyn Source,
    root: Option<NodePtr>,
    key: &K,
) -> Result<Option<V::Owned>> {
    btree::get(src, root, &encode(key))?
        .map(|entry| V::decode(&blob::load(src.pager(), entry.value())?))
        .transpose()
}

fn last<K: Key + ?Sized, V: Value + ?Sized>(
    src: &dyn Source,
    root: Option<NodePtr>,
) -> Result<Option<(K::Owned, V::Owned)>> {
    btree::last(src, root)?
        .map(|entry| decode_entry::<K, V>(src, &entry))
        .transpose()
}

fn prefix_range<'s, K: Key + ?Sized, V: Value + ?Sized>(
    src: &'s dyn Source,
    root: Result<Option<NodePtr>>,
    prefix: &K,
) -> Range<'s, K, V> {
    let start = encode(prefix);
    let end = prefix_end(&start);
    Range::seek(src, root, Bound::Included(&start), end)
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
