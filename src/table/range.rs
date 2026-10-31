//! Iterating a key range.

use std::{
    borrow::Borrow,
    fmt,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
};

use super::{decode_entry, encode};
use crate::{Error, Key, Result, Value, btree::Cursor, btree::Source, pager::NodePtr};

/// Entries of a key range, in key order. An error while seeking is
/// returned as the first item.
pub struct Range<'t, K: Key + ?Sized, V: Value + ?Sized> {
    src: &'t dyn Source,
    cursor: Cursor,
    error: Option<Error>,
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
        Self::seek(src, root, start.as_ref().map(Vec::as_slice), end)
    }

    pub(super) fn seek(
        src: &'t dyn Source,
        root: Result<Option<NodePtr>>,
        start: Bound<&[u8]>,
        end: Bound<Vec<u8>>,
    ) -> Self {
        let (cursor, error) = match root.and_then(|root| Cursor::seek(src, root, start, end)) {
            Ok(cursor) => (cursor, None),
            Err(e) => (Cursor::empty(), Some(e)),
        };
        Self {
            src,
            cursor,
            error,
            types: PhantomData,
        }
    }

    fn step(&mut self) -> Result<Option<(K::Owned, V::Owned)>> {
        if let Some(e) = self.error.take() {
            return Err(e);
        }
        let Some(entry) = self.cursor.next(self.src)? else {
            return Ok(None);
        };
        decode_entry::<K, V>(self.src, &entry).map(Some)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> Iterator for Range<'_, K, V> {
    type Item = Result<(K::Owned, V::Owned)>;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.step();
        if item.is_err() {
            self.cursor.stop();
        }
        item.transpose()
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for Range<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Range")
            .field("types", &(K::TYPE_NAME, V::TYPE_NAME))
            .finish_non_exhaustive()
    }
}
