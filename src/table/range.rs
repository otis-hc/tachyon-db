//! Iterating a key range from either end.

use std::{
    borrow::Borrow,
    fmt,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
};

use super::{Ref, decode_entry, encode};
use crate::{
    Error, Key, Result, Value,
    btree::{Cursor, Entry, Source},
    pager::NodePtr,
};

/// An iterator over the entries of a key range, in key order. [`rev`] walks it
/// backwards, and the two ends can be consumed together.
///
/// An error while seeking comes out as the first item. Once a [`TableMut`] has
/// opened a range, changing the table through another handle fails iteration
/// with [`TableModified`](crate::Error::TableModified).
///
/// [`rev`]: Iterator::rev
/// [`TableMut`]: crate::TableMut
pub struct Range<'t, K: Key + ?Sized, V: Value + ?Sized> {
    src: &'t dyn Source,
    root: Option<NodePtr>,
    start: Bound<Vec<u8>>,
    end: Bound<Vec<u8>>,
    /// Each end seeks on first use; iteration stops where they meet.
    front: Option<Cursor>,
    back: Option<Cursor>,
    /// In a write transaction: the table's handle index and generation.
    watched: Option<(usize, u64)>,
    error: Option<Error>,
    done: bool,
    types: PhantomData<fn(&K, &V)>,
}

impl<'t, K: Key + ?Sized, V: Value + ?Sized> Range<'t, K, V> {
    pub(super) fn new<KR: Borrow<K>, R: RangeBounds<KR>>(
        src: &'t dyn Source,
        root: Result<Option<NodePtr>>,
        range: &R,
    ) -> Self {
        let start = range.start_bound().map(|k| encode(k.borrow()));
        let end = range.end_bound().map(|k| encode(k.borrow()));
        Self::seek(src, root, start, end)
    }

    pub(super) fn seek(
        src: &'t dyn Source,
        root: Result<Option<NodePtr>>,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
    ) -> Self {
        let (root, error) = match root {
            Ok(root) => (root, None),
            Err(e) => (None, Some(e)),
        };
        Self {
            src,
            root,
            start,
            end,
            front: None,
            back: None,
            watched: None,
            error,
            done: false,
            types: PhantomData,
        }
    }

    /// Reads entries in place instead of decoding them. Each [`Ref`] keeps its
    /// page alive, and a value too large to lie on a leaf is read only if it's
    /// asked for, except in a write transaction; see [`Ref`].
    #[must_use]
    pub const fn refs(self) -> Refs<'t, K, V> {
        Refs(self)
    }

    /// Yields only the keys, which never reads a value, so large values cost
    /// nothing here.
    ///
    /// ```
    /// use tachyon_db::{Db, Options};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// db.write(|tx| {
    ///     let mut files = tx.table::<str, [u8]>("files")?;
    ///     files.insert("a.mkv", vec![0; 1 << 20])?;
    ///     files.insert("b.mkv", vec![0; 1 << 20])?;
    ///     Ok(())
    /// })?;
    ///
    /// let rx = db.begin_read();
    /// let names = rx.table::<str, [u8]>("files")?.iter().keys();
    /// assert_eq!(names.collect::<Result<Vec<_>, _>>()?, ["a.mkv", "b.mkv"]);
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub const fn keys(self) -> Keys<'t, K, V> {
        Keys(self)
    }

    /// Fails iteration once the table's generation moves on.
    pub(super) const fn watch(mut self, index: usize, generation: u64) -> Self {
        self.watched = Some((index, generation));
        self
    }

    /// The next raw entry from the front.
    pub(super) fn next_entry(&mut self) -> Result<Option<Entry>> {
        self.step(true)
    }

    /// The next raw entry from the back.
    pub(super) fn next_back_entry(&mut self) -> Result<Option<Entry>> {
        self.step(false)
    }

    fn step(&mut self, forward: bool) -> Result<Option<Entry>> {
        if let Some(e) = self.error.take() {
            self.done = true;
            return Err(e);
        }
        if self.done {
            return Ok(None);
        }
        if let Some((index, generation)) = self.watched
            && self.src.table_generation(index) != Some(generation)
        {
            self.done = true;
            return Err(Error::TableModified);
        }
        let result = self.advance(forward);
        if !matches!(result, Ok(Some(_))) {
            self.done = true;
        }
        result
    }

    fn advance(&mut self, forward: bool) -> Result<Option<Entry>> {
        let src = self.src;
        let entry = if forward {
            let cursor = match &mut self.front {
                Some(cursor) => cursor,
                unset => unset.insert(Cursor::front(src, self.root, as_slice(&self.start))?),
            };
            cursor.next(src)?
        } else {
            let cursor = match &mut self.back {
                Some(cursor) => cursor,
                unset => unset.insert(Cursor::back(src, self.root, as_slice(&self.end))?),
            };
            cursor.prev(src)?
        };
        let within = entry.as_ref().is_some_and(|entry| {
            let key = entry.key();
            if forward {
                let back = self.back.as_ref().and_then(Cursor::last_prev);
                before_end(&self.end, key) && back.is_none_or(|b| key < b)
            } else {
                let front = self.front.as_ref().and_then(Cursor::last_next);
                after_start(&self.start, key) && front.is_none_or(|f| key > f)
            }
        });
        Ok(entry.filter(|_| within))
    }

    fn decode(&mut self, entry: Result<Option<Entry>>) -> Option<Result<(K::Owned, V::Owned)>> {
        let item = entry.and_then(|e| e.map(|e| decode_entry::<K, V>(self.src, &e)).transpose());
        if item.is_err() {
            self.done = true;
        }
        item.transpose()
    }
}

fn as_slice(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    bound.as_ref().map(Vec::as_slice)
}

fn before_end(end: &Bound<Vec<u8>>, key: &[u8]) -> bool {
    match end {
        Bound::Included(end) => key <= end.as_slice(),
        Bound::Excluded(end) => key < end.as_slice(),
        Bound::Unbounded => true,
    }
}

fn after_start(start: &Bound<Vec<u8>>, key: &[u8]) -> bool {
    match start {
        Bound::Included(start) => key >= start.as_slice(),
        Bound::Excluded(start) => key > start.as_slice(),
        Bound::Unbounded => true,
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> Iterator for Range<'_, K, V> {
    type Item = Result<(K::Owned, V::Owned)>;

    fn next(&mut self) -> Option<Self::Item> {
        let entry = self.next_entry();
        self.decode(entry)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> DoubleEndedIterator for Range<'_, K, V> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let entry = self.next_back_entry();
        self.decode(entry)
    }
}

/// A [`Range`] that yields [`Ref`]s; see [`Range::refs`].
pub struct Refs<'t, K: Key + ?Sized, V: Value + ?Sized>(Range<'t, K, V>);

impl<K: Key + ?Sized, V: Value + ?Sized> Refs<'_, K, V> {
    fn wrap(&mut self, entry: Result<Option<Entry>>) -> Option<Result<Ref<K, V>>> {
        let src = self.0.src;
        let item = entry.and_then(|e| e.map(|e| Ref::new(src, e)).transpose());
        self.0.done |= item.is_err();
        item.transpose()
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> Iterator for Refs<'_, K, V> {
    type Item = Result<Ref<K, V>>;

    fn next(&mut self) -> Option<Self::Item> {
        let entry = self.0.next_entry();
        self.wrap(entry)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> DoubleEndedIterator for Refs<'_, K, V> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let entry = self.0.next_back_entry();
        self.wrap(entry)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for Refs<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Refs").field(&self.0).finish()
    }
}

/// A [`Range`] that yields only keys; see [`Range::keys`].
pub struct Keys<'t, K: Key + ?Sized, V: Value + ?Sized>(Range<'t, K, V>);

impl<K: Key + ?Sized, V: Value + ?Sized> Keys<'_, K, V> {
    fn decode(&mut self, entry: Result<Option<Entry>>) -> Option<Result<K::Owned>> {
        let item = entry.and_then(|e| e.map(|e| K::decode(e.key())).transpose());
        self.0.done |= item.is_err();
        item.transpose()
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> Iterator for Keys<'_, K, V> {
    type Item = Result<K::Owned>;

    fn next(&mut self) -> Option<Self::Item> {
        let entry = self.0.next_entry();
        self.decode(entry)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> DoubleEndedIterator for Keys<'_, K, V> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let entry = self.0.next_back_entry();
        self.decode(entry)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for Keys<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Keys").field(&self.0).finish()
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for Range<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Range")
            .field("types", &(K::type_name(), V::type_name()))
            .finish_non_exhaustive()
    }
}
