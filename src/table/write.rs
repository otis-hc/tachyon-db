//! Tables in a write transaction.

use std::{
    borrow::Borrow,
    fmt, io,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
};

use super::{
    Range, Ref, Tree, VALUE_BUF, decode_entry, encode_arg, get, get_ref, prefix_bounds,
    range_bounds, with_buf, with_key,
};
use crate::{
    AsValue, Error, Key, Result, StagedBlob, Value, WriteTxn,
    blob::{self, ExtentWriter},
    btree::{self, Source},
    crypto::Wiped,
    pager::NodePtr,
};

/// Entries `remove_range` and `retain` collect per seek.
const BATCH: usize = 256;

/// Puts version 1 before every row of a table whose record was just given
/// versions, as a versioned record's rows start with theirs.
pub(crate) fn version_rows(txn: &WriteTxn, index: usize) -> Result<()> {
    let table = TableMut::<[u8], [u8]>::new(txn, index);
    let mut after = Bound::Unbounded;
    loop {
        let mut range = table.scan(after, Bound::Unbounded);
        let mut rows = Vec::new();
        for _ in 0..BATCH {
            let Some(entry) = range.next_entry()? else {
                break;
            };
            rows.push((entry.key().to_vec(), Wiped(entry.value().to_vec())));
        }
        // Unshared, the nodes can be changed in place.
        drop(range);
        let Some((last, _)) = rows.last() else {
            return Ok(());
        };
        after = Bound::Excluded(last.clone());
        for (key, mut row) in rows {
            match blob::decode(&row)? {
                blob::Stored::Inline(_) => {
                    // Replace the inline tag with the record version.
                    *row.first_mut()
                        .ok_or(Error::Corruption("empty stored row"))? = 1;
                    table.put_encoded(&key, &row)?;
                }
                blob::Stored::Blob(source) => {
                    let stored = txn.copy_blob(index, txn.pager(), &source, &[1])?;
                    txn.put(index, &key, &stored)?;
                }
            }
        }
    }
}

/// A table in a [`WriteTxn`]. Reads through it see the transaction's own
/// changes.
///
/// Handles can be used side by side, such as iterating one table while
/// inserting into another. If another handle changes a table in the middle of
/// iterating it, the [`Range`] fails with
/// [`Error::TableModified`].
///
/// A table with indexes can be read through a `TableMut`, but changing it
/// fails with [`Error::TableIndexed`]; [`WriteTxn::indexed`] changes it.
///
/// ```
/// use tachyon_db::{Db, Options};
///
/// # fn main() -> tachyon_db::Result<()> {
/// let db = Db::in_memory(Options::default())?;
/// let tx = db.begin_write()?;
/// let mut jobs = tx.table::<u64, str>("jobs")?;
///
/// jobs.insert(1, "index")?;
/// jobs.insert(2, "compact")?;
/// jobs.insert(3, "report")?;
///
/// assert_eq!(jobs.pop_first()?, Some((1, "index".to_owned())));
/// assert_eq!(jobs.remove_range(3u64..)?, 1);
/// assert_eq!(jobs.len()?, 1);
/// # Ok(())
/// # }
/// ```
pub struct TableMut<'t, K: Key + ?Sized, V: Value + ?Sized> {
    txn: &'t WriteTxn,
    index: usize,
    /// Owned by an [`IndexedMut`](super::IndexedMut), which keeps the indexes in step.
    keeps_indexes: bool,
    types: PhantomData<fn(&K, &V)>,
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized> TableMut<'t, K, V> {
    pub(crate) const fn new(txn: &'t WriteTxn, index: usize) -> Self {
        Self {
            txn,
            index,
            keeps_indexes: false,
            types: PhantomData,
        }
    }

    pub(super) const fn keeping_indexes(txn: &'t WriteTxn, index: usize) -> Self {
        Self {
            txn,
            index,
            keeps_indexes: true,
            types: PhantomData,
        }
    }

    pub(super) const fn txn(&self) -> &'t WriteTxn {
        self.txn
    }

    pub(super) const fn index(&self) -> usize {
        self.index
    }

    pub(super) fn tree(&self) -> Result<Tree<'_>> {
        let (root, generation) = self.txn.table_state(self.index)?;
        Ok(Tree {
            src: self.src(),
            root,
            watch: Some((self.index, generation)),
        })
    }

    fn check_writable(&self) -> Result<()> {
        if self.keeps_indexes {
            return Ok(());
        }
        self.txn.check_unindexed(self.index)
    }

    /// Stores the encoding of a `V` under an encoded key.
    pub(super) fn put_encoded(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        self.txn.check_key(key)?;
        if !self.txn.fits_leaf(value) {
            let stored = self.txn.store_blob(self.index, value)?;
            return self.txn.put(self.index, key, &stored);
        }
        with_buf(&VALUE_BUF, |inline| {
            inline.push(blob::INLINE);
            inline.extend_from_slice(value);
            self.txn.put(self.index, key, inline)
        })
    }

    pub(super) fn delete_encoded(&self, key: &[u8]) -> Result<bool> {
        self.txn.delete(self.index, key)
    }

    fn root(&self) -> Result<Option<NodePtr>> {
        Ok(self.txn.table_state(self.index)?.0)
    }

    /// A range over this table that fails if another handle changes it.
    pub(super) fn scan(&self, start: Bound<Vec<u8>>, end: Bound<Vec<u8>>) -> Range<'_, K, V> {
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

    /// Inserts or replaces the value under `key`, and returns whether a value
    /// was replaced. Values too large for a leaf become blobs automatically.
    ///
    /// # Errors
    /// Fails with [`Error::KeyTooLarge`] for a key over a quarter of a page, or
    /// if the backend does.
    pub fn insert(&mut self, key: impl AsValue<K>, value: impl AsValue<V>) -> Result<bool> {
        // Checked once encoding, which may reach the transaction, is done.
        with_key(key, |key| {
            self.txn.check_key(key)?;
            if let Some(bytes) = value.encoded().filter(|b| !self.txn.fits_leaf(b)) {
                self.check_writable()?;
                let stored = self.txn.store_blob(self.index, bytes)?;
                return self.txn.put(self.index, key, &stored);
            }
            with_buf(&VALUE_BUF, |inline| {
                inline.push(blob::INLINE);
                value.encode_into(inline);
                self.check_writable()?;
                let stored = self.txn.store_value(self.index, inline)?;
                self.txn.put(self.index, key, &stored)
            })
        })
    }

    /// Inserts every pair in order, and returns how many replaced a value.
    /// Ascending keys fill pages completely.
    ///
    /// # Errors
    /// Fails as [`insert`](Self::insert) does.
    pub fn extend<A: AsValue<K>, B: AsValue<V>>(
        &mut self,
        entries: impl IntoIterator<Item = (A, B)>,
    ) -> Result<u64> {
        let mut replaced = 0u64;
        for (key, value) in entries {
            replaced = replaced.saturating_add(u64::from(self.insert(key, value)?));
        }
        Ok(replaced)
    }

    /// Removes `key` and returns whether it was present.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn remove(&mut self, key: impl AsValue<K>) -> Result<bool> {
        with_key(key, |key| {
            self.check_writable()?;
            self.txn.delete(self.index, key)
        })
    }

    /// Removes every entry with a key in `range`, and returns how many there
    /// were.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn remove_range<KR: Borrow<K>, R: RangeBounds<KR>>(&mut self, range: R) -> Result<u64> {
        let (mut start, end) = range_bounds::<K, _>(&range);
        let mut removed = 0u64;
        loop {
            let mut range = self.scan(start, end.clone());
            let mut keys = Vec::with_capacity(BATCH);
            while keys.len() < BATCH {
                let Some(entry) = range.next_entry()? else {
                    break;
                };
                keys.push(entry.key().to_vec());
            }
            // Unshared, the nodes can be changed in place.
            drop(range);
            let Some(last) = keys.last() else {
                return Ok(removed);
            };
            // A cluster keeps the rows deleted so far, which a scan from the
            // start would step over again.
            start = Bound::Excluded(last.clone());
            for key in &keys {
                self.delete_found(key)?;
                removed = removed.saturating_add(1);
            }
        }
    }

    /// Keeps only the entries for which `keep` returns true, visiting them in
    /// key order, and returns how many were removed.
    ///
    /// # Errors
    /// Fails if the backend does, if stored data fails its checks, or if the
    /// entry doesn't decode as `K` and `V`.
    pub fn retain(&mut self, mut keep: impl FnMut(&K::Owned, &V::Owned) -> bool) -> Result<u64> {
        let (mut after, mut removed) = (Bound::Unbounded, 0u64);
        loop {
            let mut range = self.scan(after, Bound::Unbounded);
            let (mut doomed, mut last) = (Vec::new(), None::<Vec<u8>>);
            for _ in 0..BATCH {
                let Some(entry) = range.next_entry()? else {
                    break;
                };
                let (k, v) = decode_entry::<K, V>(self.src(), &entry)?;
                if !keep(&k, &v) {
                    doomed.push(entry.key().to_vec());
                }
                let last = last.get_or_insert_default();
                last.clear();
                last.extend_from_slice(entry.key());
            }
            // Unshared, the nodes can be changed in place.
            drop(range);
            let Some(last) = last else {
                return Ok(removed);
            };
            for key in &doomed {
                self.delete_found(key)?;
                removed = removed.saturating_add(1);
            }
            after = Bound::Excluded(last);
        }
    }

    /// Removes and returns the entry with the smallest key.
    ///
    /// # Errors
    /// Fails if the backend does, if stored data fails its checks, or if the
    /// entry doesn't decode as `K` and `V`.
    pub fn pop_first(&mut self) -> Result<Option<(K::Owned, V::Owned)>> {
        self.pop(true)
    }

    /// Removes and returns the entry with the largest key.
    ///
    /// # Errors
    /// Fails if the backend does, if stored data fails its checks, or if the
    /// entry doesn't decode as `K` and `V`.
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
        // Unshared, the nodes can be changed in place.
        drop((entry, entries));
        self.delete_found(&key)?;
        Ok(Some(item))
    }

    /// Deletes a key a scan just found. Only keys out of order on the disk
    /// can hide from a lookup, and a retry would find them again forever.
    fn delete_found(&self, key: &[u8]) -> Result<()> {
        self.check_writable()?;
        if self.txn.delete(self.index, key)? {
            Ok(())
        } else {
            Err(Error::Corruption("key found by a scan but not by a lookup"))
        }
    }

    /// Returns a copy of the value stored under `key`, decoded.
    ///
    /// # Errors
    /// Fails if the backend does, if stored data fails its checks, or if the
    /// value doesn't decode as `V`.
    pub fn get(&self, key: impl AsValue<K>) -> Result<Option<V::Owned>> {
        with_key(key, |key| get::<V>(self.src(), self.root()?, key))
    }

    /// Returns the entry under `key`, read in place, as
    /// [`Table::get_ref`](super::Table::get_ref) does. It's a snapshot, so later
    /// changes to the table don't affect it.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn get_ref(&self, key: impl AsValue<K>) -> Result<Option<Ref<K, V>>> {
        with_key(key, |key| get_ref(self.src(), self.root()?, key))
    }

    /// Returns whether an entry exists under `key`.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks.
    pub fn contains_key(&self, key: impl AsValue<K>) -> Result<bool> {
        with_key(key, |key| {
            Ok(btree::find(self.src(), self.root()?, key, |_, _| ())?.is_some())
        })
    }

    /// Iterates over the entries with keys in `range`, in key order. Call
    /// `.rev()` for descending.
    #[must_use]
    pub fn range<KR: Borrow<K>, R: RangeBounds<KR>>(&self, range: R) -> Range<'_, K, V> {
        let (start, end) = range_bounds::<K, _>(&range);
        self.scan(start, end)
    }

    /// Iterates over every entry in key order. Call `.rev()` for descending.
    #[must_use]
    pub fn iter(&self) -> Range<'_, K, V> {
        self.scan(Bound::Unbounded, Bound::Unbounded)
    }

    /// Iterates over the entries whose encoded key starts with the encoding of
    /// `prefix`; see [`Table::prefix`](super::Table::prefix).
    #[must_use]
    pub fn prefix(&self, prefix: impl AsValue<K>) -> Range<'_, K, V> {
        let (start, end) = prefix_bounds(encode_arg(prefix));
        self.scan(start, end)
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

    /// The number of entries, this transaction's changes included.
    ///
    /// # Errors
    /// Fails with [`Error::TableNotFound`] once the table is deleted, if the
    /// backend does, or if stored data fails its checks.
    pub fn len(&self) -> Result<u64> {
        self.txn.table_len(self.index)
    }

    /// Returns whether the table has no entries.
    ///
    /// # Errors
    /// Fails as [`len`](Self::len) does.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }
}

impl<K: Key + ?Sized> TableMut<'_, K, [u8]> {
    /// Starts streaming a value of any size into `key`, through a fixed 256 KiB
    /// buffer. Nothing is stored until [`BlobWriter::finish`], and the
    /// transaction can't make other changes while the writer is open.
    ///
    /// [`Table::reader`](super::Table::reader) has an example.
    ///
    /// # Errors
    /// Fails with [`Error::KeyTooLarge`] for a key over a quarter of a page, and
    /// with [`Error::BlobWriterOpen`] if another writer is open.
    pub fn writer(&mut self, key: impl AsValue<K>) -> Result<BlobWriter<'_>> {
        let key = encode_arg(key);
        self.check_writable()?;
        self.txn.check_key(&key)?;
        let writer = self.txn.blob_start(self.index)?;
        Ok(BlobWriter {
            txn: self.txn,
            index: self.index,
            key,
            inner: Some(writer),
        })
    }

    /// Stores a value staged with [`Db::stage`](crate::Db::stage) under `key`,
    /// and returns whether a value was replaced. Its pages become the
    /// transaction's, without being copied, so they're freed again if it
    /// doesn't commit.
    ///
    /// # Errors
    /// Fails with [`Error::KeyTooLarge`] for a key over a quarter of a page,
    /// with [`Error::StagedBlobInvalid`] if `blob` was staged on another
    /// database or lost to a recovery, and with [`Error::BlobWriterOpen`] if a
    /// writer is open. On failure, `blob` is freed.
    pub fn attach(&mut self, key: impl AsValue<K>, blob: StagedBlob) -> Result<bool> {
        let key = encode_arg(key);
        self.check_writable()?;
        self.txn.check_key(&key)?;
        let stored = self.txn.attach_blob(self.index, blob)?;
        self.txn.put(self.index, &key, &stored)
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

/// Streams one value into a table through [`std::io::Write`]; see
/// [`TableMut::writer`].
///
/// Dropping it without calling [`finish`](Self::finish) discards what was
/// written.
pub struct BlobWriter<'t> {
    txn: &'t WriteTxn,
    index: usize,
    key: Vec<u8>,
    /// `None` once finished.
    inner: Option<ExtentWriter>,
}

impl BlobWriter<'_> {
    /// Stores the value under its key, and returns whether a value was replaced.
    ///
    /// # Errors
    /// Fails if the backend does.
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
