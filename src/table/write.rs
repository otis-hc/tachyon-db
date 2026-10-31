//! Tables in a write transaction.

use std::{
    borrow::Borrow,
    fmt, io,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
};

use super::{Range, encode, get, last, prefix_range};
use crate::{Key, Result, Value, WriteTxn, blob::ExtentWriter, btree::Source, pager::NodePtr};

/// A table in a [`WriteTxn`]. Reads see the transaction's own changes.
pub struct TableMut<'t, K: Key + ?Sized, V: Value + ?Sized> {
    txn: &'t mut WriteTxn,
    index: usize,
    types: PhantomData<fn(&K, &V)>,
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized> TableMut<'t, K, V> {
    pub(crate) const fn new(txn: &'t mut WriteTxn, index: usize) -> Self {
        Self {
            txn,
            index,
            types: PhantomData,
        }
    }

    fn root(&self) -> Result<Option<NodePtr>> {
        Ok(self.txn.table_meta(self.index)?.root)
    }

    fn src(&self) -> &dyn Source {
        &*self.txn
    }

    /// Inserts or replaces the value under `key`. Large values are stored
    /// as blobs automatically.
    ///
    /// # Errors
    /// [`Error::KeyTooLarge`](crate::Error::KeyTooLarge), or I/O failures.
    pub fn insert(&mut self, key: &K, value: &V) -> Result<()> {
        let key = encode(key);
        self.txn.check_key(&key)?;
        let stored = self.txn.store_value(&encode(value))?;
        self.txn.put(self.index, &key, &stored)
    }

    /// Removes `key`; returns whether it was present.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn remove(&mut self, key: &K) -> Result<bool> {
        self.txn.delete(self.index, &encode(key))
    }

    /// The value stored under `key`.
    ///
    /// # Errors
    /// I/O failures, corruption, or a value that does not decode as `V`.
    pub fn get(&self, key: &K) -> Result<Option<V::Owned>> {
        get::<K, V>(self.src(), self.root()?, key)
    }

    /// Entries with keys in `range`, in key order.
    #[must_use]
    pub fn range<KR: Borrow<K>, R: RangeBounds<KR>>(&self, range: R) -> Range<'_, K, V> {
        Range::new(self.src(), self.root(), &range)
    }

    /// Every entry, in key order.
    #[must_use]
    pub fn iter(&self) -> Range<'_, K, V> {
        Range::seek(self.src(), self.root(), Bound::Unbounded, Bound::Unbounded)
    }

    /// Entries whose encoded key starts with the encoding of `prefix`.
    #[must_use]
    pub fn prefix(&self, prefix: &K) -> Range<'_, K, V> {
        prefix_range(self.src(), self.root(), prefix)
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
        last::<K, V>(self.src(), self.root()?)
    }

    /// Number of entries.
    ///
    /// # Errors
    /// Only on internal inconsistency.
    pub fn len(&self) -> Result<u64> {
        Ok(self.txn.table_meta(self.index)?.len)
    }

    /// Whether the table has no entries.
    ///
    /// # Errors
    /// Only on internal inconsistency.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }
}

impl<K: Key + ?Sized> TableMut<'_, K, [u8]> {
    /// Streams a value of any size into `key`, through a fixed 256 KiB
    /// buffer. Nothing is stored until [`BlobWriter::finish`].
    ///
    /// # Errors
    /// [`Error::KeyTooLarge`](crate::Error::KeyTooLarge).
    pub fn writer(&mut self, key: &K) -> Result<BlobWriter<'_>> {
        let key = encode(key);
        self.txn.check_key(&key)?;
        Ok(BlobWriter {
            txn: self.txn,
            index: self.index,
            key,
            inner: Some(ExtentWriter::new()),
        })
    }
}

impl<'a, K: Key + ?Sized, V: Value + ?Sized> IntoIterator for &'a TableMut<'_, K, V> {
    type Item = Result<(K::Owned, V::Owned)>;
    type IntoIter = Range<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for TableMut<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableMut")
            .field("types", &(K::TYPE_NAME, V::TYPE_NAME))
            .finish_non_exhaustive()
    }
}

/// Streams one value into a table; see [`TableMut::writer`]. Dropping it
/// without [`finish`](Self::finish) discards what was written.
pub struct BlobWriter<'t> {
    txn: &'t mut WriteTxn,
    index: usize,
    key: Vec<u8>,
    /// `None` once finished.
    inner: Option<ExtentWriter>,
}

impl BlobWriter<'_> {
    /// Stores the value under its key, replacing any old value.
    ///
    /// # Errors
    /// I/O failures.
    pub fn finish(mut self) -> Result<()> {
        let Some(writer) = self.inner.take() else {
            return Ok(());
        };
        let stored = self.txn.blob_finish(writer)?;
        self.txn.put(self.index, &self.key, &stored)
    }
}

impl io::Write for BlobWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let writer = self
            .inner
            .as_mut()
            .ok_or_else(|| io::Error::other("blob writer already finished"))?;
        self.txn.blob_write(writer, buf)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for BlobWriter<'_> {
    fn drop(&mut self) {
        if let Some(writer) = self.inner.take() {
            self.txn.blob_abort(writer);
        }
    }
}

impl fmt::Debug for BlobWriter<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobWriter").finish_non_exhaustive()
    }
}
