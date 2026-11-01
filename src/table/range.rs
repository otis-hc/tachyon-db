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

/// Entries of a key range, in key order; `rev()` walks it backwards. An
/// error while seeking is returned as the first item.
pub struct Range<'t, K: Key + ?Sized, V: Value + ?Sized> {
    src: &'t dyn Source,
    root: Option<NodePtr>,
    start: Bound<Vec<u8>>,
    end: Bound<Vec<u8>>,
    /// Each end seeks on first use.
    front: Option<Cursor>,
    back: Option<Cursor>,
    /// Last entries yielded from each end; iteration stops where they meet.
    last_front: Option<Entry>,
    last_back: Option<Entry>,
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
            last_front: None,
            last_back: None,
            watched: None,
            error,
            done: false,
            types: PhantomData,
        }
    }

    /// Reads entries in place instead of decoding them: each [`Ref`] keeps
    /// its page alive, and only values large enough to be blobs allocate.
    #[must_use]
    pub const fn refs(self) -> Refs<'t, K, V> {
        Refs(self)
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
            let mut cursor = match self.front.take() {
                Some(cursor) => cursor,
                None => Cursor::front(src, self.root, self.start.as_ref().map(Vec::as_slice))?,
            };
            let entry = cursor.next(src)?;
            self.front = Some(cursor);
            entry
        } else {
            let mut cursor = match self.back.take() {
                Some(cursor) => cursor,
                None => Cursor::back(src, self.root, self.end.as_ref().map(Vec::as_slice))?,
            };
            let entry = cursor.prev(src)?;
            self.back = Some(cursor);
            entry
        };
        let Some(entry) = entry else {
            return Ok(None);
        };
        let key = entry.key();
        let within = if forward {
            before_end(&self.end, key) && self.last_back.as_ref().is_none_or(|b| key < b.key())
        } else {
            after_start(&self.start, key) && self.last_front.as_ref().is_none_or(|f| key > f.key())
        };
        if !within {
            return Ok(None);
        }
        let last = if forward {
            &mut self.last_front
        } else {
            &mut self.last_back
        };
        *last = Some(entry.clone());
        Ok(Some(entry))
    }

    fn decode(&mut self, entry: Result<Option<Entry>>) -> Option<Result<(K::Owned, V::Owned)>> {
        let item = entry.and_then(|e| e.map(|e| decode_entry::<K, V>(self.src, &e)).transpose());
        if item.is_err() {
            self.done = true;
        }
        item.transpose()
    }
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

/// A [`Range`] yielding [`Ref`]s; see [`Range::refs`].
pub struct Refs<'t, K: Key + ?Sized, V: Value + ?Sized>(Range<'t, K, V>);

impl<K: Key + ?Sized, V: Value + ?Sized> Refs<'_, K, V> {
    fn wrap(&mut self, entry: Result<Option<Entry>>) -> Option<Result<Ref<K, V>>> {
        let pager = self.0.src.pager();
        let item = entry.and_then(|e| e.map(|e| Ref::new(pager, e)).transpose());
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

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for Range<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Range")
            .field("types", &(K::type_name(), V::type_name()))
            .finish_non_exhaustive()
    }
}
