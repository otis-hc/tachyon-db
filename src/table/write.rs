//! Tables in a write transaction.

use std::{
    borrow::Borrow,
    fmt, io,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
};

use super::{Range, decode_entry, encode, encode_arg, get, prefix_end};
use crate::{
    AsValue, Key, Result, Value, WriteTxn,
    blob::{self, ExtentWriter},
    btree::Source,
    pager::NodePtr,
};

/// Entries `remove_range` and `retain` collect per seek.
const BATCH: usize = 256;

/// A table in a [`WriteTxn`]. Reads see the transaction's own changes.
///
/// Handles can be used side by side, e.g. iterating one table while
/// inserting into another. A [`Range`] fails with
/// [`Error::TableModified`](crate::Error::TableModified) if another handle
/// changes its table mid-iteration.
pub struct TableMut<'t, K: Key + ?Sized, V: Value + ?Sized> {
    txn: &'t WriteTxn,
    index: usize,
    types: PhantomData<fn(&K, &V)>,
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized> TableMut<'t, K, V> {
    pub(crate) const fn new(txn: &'t WriteTxn, index: usize) -> Self {
        Self {
            txn,
            index,
            types: PhantomData,
        }
    }

    fn root(&self) -> Result<Option<NodePtr>> {
        Ok(self.txn.table_state(self.index)?.0)
    }

    /// A range over this table that fails if another handle changes it.
    fn scan(&self, start: Bound<Vec<u8>>, end: Bound<Vec<u8>>) -> Range<'_, K, V> {
        match self.txn.table_state(self.index) {
            Ok((root, generation)) => {
                Range::seek(self.src(), Ok(root), start, end).watch(self.index, generation)
            }
            Err(e) => Range::seek(self.src(), Err(e), start, end),
        }
    }

    fn src(&self) -> &dyn Source {
        self.txn
    }

    /// Inserts or replaces the value under `key`; returns whether a value
    /// was replaced. Large values are stored as blobs automatically.
    ///
    /// # Errors
    /// [`Error::KeyTooLarge`](crate::Error::KeyTooLarge), or I/O failures.
    pub fn insert(&mut self, key: impl AsValue<K>, value: impl AsValue<V>) -> Result<bool> {
        let key = encode_arg(key);
        self.txn.check_key(&key)?;
        let mut inline = vec![blob::INLINE];
        value.encode_into(&mut inline);
        let stored = self.txn.store_value(inline)?;
        self.txn.put(self.index, &key, &stored)
    }

    /// Removes `key`; returns whether it was present.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn remove(&mut self, key: impl AsValue<K>) -> Result<bool> {
        self.txn.delete(self.index, &encode_arg(key))
    }

    /// Removes every entry with a key in `range`; returns how many.
    ///
    /// # Errors
    /// I/O failures or corruption.
    pub fn remove_range<KR: Borrow<K>, R: RangeBounds<KR>>(&mut self, range: R) -> Result<u64> {
        let start = range.start_bound().map(|k| encode(k.borrow()));
        let end = range.end_bound().map(|k| encode(k.borrow()));
        let mut removed = 0u64;
        loop {
            let mut range = self.scan(start.clone(), end.clone());
            let mut keys = Vec::with_capacity(BATCH);
            while keys.len() < BATCH {
                let Some(entry) = range.next_entry()? else {
                    break;
                };
                keys.push(entry.key().to_vec());
            }
            // Unshared, the nodes can be changed in place.
            drop(range);
            if keys.is_empty() {
                return Ok(removed);
            }
            for key in &keys {
                self.txn.delete(self.index, key)?;
                removed = removed.saturating_add(1);
            }
        }
    }

    /// Keeps only the entries for which `keep` returns true, visiting them
    /// in key order; returns how many were removed.
    ///
    /// # Errors
    /// I/O failures, corruption, or undecodable entries.
    pub fn retain(&mut self, mut keep: impl FnMut(&K::Owned, &V::Owned) -> bool) -> Result<u64> {
        let (mut after, mut removed) = (Bound::Unbounded, 0u64);
        loop {
            let mut range = self.scan(after, Bound::Unbounded);
            let (mut doomed, mut last) = (Vec::new(), None);
            for _ in 0..BATCH {
                let Some(entry) = range.next_entry()? else {
                    break;
                };
                let (k, v) = decode_entry::<K, V>(self.src(), &entry)?;
                let key = entry.key().to_vec();
                if !keep(&k, &v) {
                    doomed.push(key.clone());
                }
                last = Some(key);
            }
            // Unshared, the nodes can be changed in place.
            drop(range);
            let Some(last) = last else {
                return Ok(removed);
            };
            for key in &doomed {
                self.txn.delete(self.index, key)?;
                removed = removed.saturating_add(1);
            }
            after = Bound::Excluded(last);
        }
    }

    /// Removes and returns the entry with the smallest key.
    ///
    /// # Errors
    /// I/O failures, corruption, or undecodable entries.
    pub fn pop_first(&mut self) -> Result<Option<(K::Owned, V::Owned)>> {
        self.pop(true)
    }

    /// Removes and returns the entry with the largest key.
    ///
    /// # Errors
    /// I/O failures, corruption, or undecodable entries.
    pub fn pop_last(&mut self) -> Result<Option<(K::Owned, V::Owned)>> {
        self.pop(false)
    }

    fn pop(&self, first: bool) -> Result<Option<(K::Owned, V::Owned)>> {
        let mut entries = self.iter();
        let entry = if first {
            entries.next_entry()?
        } else {
            entries.next_back_entry()?
        };
        let Some(entry) = entry else {
            return Ok(None);
        };
        let item = decode_entry::<K, V>(self.src(), &entry)?;
        let key = entry.key().to_vec();
        drop(entry);
        self.txn.delete(self.index, &key)?;
        Ok(Some(item))
    }

    /// The value stored under `key`.
    ///
    /// # Errors
    /// I/O failures, corruption, or a value that does not decode as `V`.
    pub fn get(&self, key: impl AsValue<K>) -> Result<Option<V::Owned>> {
        get::<V>(self.src(), self.root()?, &encode_arg(key))
    }

    /// Entries with keys in `range`, in key order; `.rev()` for descending.
    #[must_use]
    pub fn range<KR: Borrow<K>, R: RangeBounds<KR>>(&self, range: R) -> Range<'_, K, V> {
        let start = range.start_bound().map(|k| encode(k.borrow()));
        let end = range.end_bound().map(|k| encode(k.borrow()));
        self.scan(start, end)
    }

    /// Every entry, in key order; `.rev()` for descending.
    #[must_use]
    pub fn iter(&self) -> Range<'_, K, V> {
        self.scan(Bound::Unbounded, Bound::Unbounded)
    }

    /// Entries whose encoded key starts with the encoding of `prefix`.
    #[must_use]
    pub fn prefix(&self, prefix: impl AsValue<K>) -> Range<'_, K, V> {
        let start = encode_arg(prefix);
        let end = prefix_end(&start);
        self.scan(Bound::Included(start), end)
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
    pub fn len(&self) -> u64 {
        // Zero once the table is deleted.
        self.txn.table_len(self.index).unwrap_or(0)
    }

    /// Whether the table has no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<K: Key + ?Sized> TableMut<'_, K, [u8]> {
    /// Streams a value of any size into `key`, through a fixed 256 KiB
    /// buffer. Nothing is stored until [`BlobWriter::finish`], and the
    /// transaction makes no other changes while the writer is open.
    ///
    /// # Errors
    /// [`Error::KeyTooLarge`](crate::Error::KeyTooLarge), or
    /// [`Error::BlobWriterOpen`](crate::Error::BlobWriterOpen).
    pub fn writer(&mut self, key: impl AsValue<K>) -> Result<BlobWriter<'_>> {
        let key = encode_arg(key);
        self.txn.check_key(&key)?;
        self.txn.blob_start()?;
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
            .field("types", &(K::type_name(), V::type_name()))
            .finish_non_exhaustive()
    }
}

/// Streams one value into a table; see [`TableMut::writer`]. Dropping it
/// without [`finish`](Self::finish) discards what was written.
pub struct BlobWriter<'t> {
    txn: &'t WriteTxn,
    index: usize,
    key: Vec<u8>,
    /// `None` once finished.
    inner: Option<ExtentWriter>,
}

impl BlobWriter<'_> {
    /// Stores the value under its key; returns whether a value was replaced.
    ///
    /// # Errors
    /// I/O failures.
    pub fn finish(mut self) -> Result<bool> {
        let Some(writer) = self.inner.take() else {
            return Ok(false);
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
