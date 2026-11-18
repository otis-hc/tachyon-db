//! Queries over indexes. One index range drives the order, and every further
//! condition is a point lookup in its own index, so there's no plan to make:
//! drive by the most selective index, or by the one whose order you want.

use std::{borrow::Borrow, fmt, marker::PhantomData};

use super::{Range, Tree, decode_entry, index::part};
use crate::{
    Error, Index, Key, KeyPart, Result, Value,
    btree::{self, Entry},
    crypto::Wiped,
};

/// What a [`Query`] needs from the indexed table it came from.
pub(super) trait Indexes<'a> {
    fn rows(&'a self) -> Result<Tree<'a>>;
    /// The index called `name`, which must have keys of `key_type`.
    fn index(&'a self, name: &str, key_type: &str) -> Result<Tree<'a>>;
}

type Bounds = (std::ops::Bound<Vec<u8>>, std::ops::Bound<Vec<u8>>);

/// The rows an index lookup found, as an iterator of `(key, row)` in the
/// driving index's order. Call `.rev()` for descending, [`and`](Self::and) to
/// narrow it down, [`keys`](Self::keys) to leave rows unread, and `.take(n)`
/// for a limit.
///
/// An error while opening an index comes out as the first item. In a write
/// transaction, changing the table or its indexes through another handle fails
/// iteration with [`Error::TableModified`].
///
/// ```
/// use tachyon_db::{Db, Index, IndexedDef, Options, TableDef, record};
///
/// record! {
///     pub struct Issue => IssueRef {
///         pub author: u64,
///         pub open: bool,
///         pub updated: u64,
///         pub labels: Vec<u32>,
///     }
/// }
///
/// const BY_UPDATED: Index<Issue, u64> = Index::new("by_updated", |i| i.updated);
/// const BY_OPEN: Index<Issue, bool> = Index::new("by_open", |i| i.open);
/// const BY_LABEL: Index<Issue, u32> = Index::multi("by_label", |i| i.labels.clone());
/// const ISSUES: IndexedDef<u64, Issue> =
///     IndexedDef::new(TableDef::new("issues"), &[&BY_UPDATED, &BY_OPEN, &BY_LABEL]);
///
/// # fn main() -> tachyon_db::Result<()> {
/// let db = Db::in_memory(Options::default())?;
/// db.write(|tx| {
///     let mut issues = tx.indexed(ISSUES)?;
///     for id in 0..100_u64 {
///         let labels = if id % 3 == 0 { vec![7] } else { vec![] };
///         issues.insert(id, Issue { author: id % 5, open: id % 2 == 0, updated: 1000 - id, labels })?;
///     }
///     Ok(())
/// })?;
///
/// // is:open label:7 sort:updated-desc, first page
/// let rx = db.begin_read();
/// let issues = rx.indexed(ISSUES)?;
/// let page: Vec<u64> = issues
///     .by(&BY_UPDATED, ..)
///     .and(&BY_OPEN, true)
///     .and(&BY_LABEL, 7)
///     .rev()
///     .take(3)
///     .map(|row| row.map(|(id, _)| id))
///     .collect::<Result<_, _>>()?;
/// assert_eq!(page, [0, 6, 12]);
///
/// assert_eq!(issues.eq(&BY_LABEL, 7).and(&BY_OPEN, false).keys().count(), 17);
/// # Ok(())
/// # }
/// ```
pub struct Query<'a, K: Key + ?Sized, V: Value + ?Sized> {
    table: &'a dyn Indexes<'a>,
    /// Set unless opening the indexes failed.
    rows: Option<Tree<'a>>,
    driver: Option<(Tree<'a>, Range<'a, [u8], ()>)>,
    skip: fn(&mut &[u8]) -> Result<()>,
    /// Indexes a row must be filed in, and the key it must be filed under.
    filters: Vec<(Tree<'a>, Vec<u8>)>,
    error: Option<Error>,
    done: bool,
    /// Reused for each filter lookup.
    probe: Vec<u8>,
    types: PhantomData<fn(&K, &V)>,
}

impl<'a, K: Key + ?Sized, V: Value + ?Sized> Query<'a, K, V> {
    /// Drives by the entries of index `name` within `bounds`, or none at all.
    pub(super) fn new(
        table: &'a dyn Indexes<'a>,
        name: &str,
        key_type: &str,
        bounds: Option<Bounds>,
        skip: fn(&mut &[u8]) -> Result<()>,
    ) -> Self {
        let mut query = Self {
            table,
            rows: None,
            driver: None,
            skip,
            filters: Vec::new(),
            error: None,
            done: bounds.is_none(),
            probe: Vec::new(),
            types: PhantomData,
        };
        match table
            .rows()
            .and_then(|rows| Ok((rows, table.index(name, key_type)?)))
        {
            Ok((rows, index)) => {
                let (start, end) =
                    bounds.unwrap_or((std::ops::Bound::Unbounded, std::ops::Bound::Unbounded));
                query.rows = Some(rows);
                query.driver = Some((index, Range::seek(index.src, Ok(index.root), start, end)));
            }
            Err(e) => query.error = Some(e),
        }
        query
    }

    /// Keeps only the rows also filed under `key` in `index`. Each row the
    /// query passes costs one lookup per condition.
    #[must_use]
    pub fn and<I: KeyPart>(mut self, index: &Index<V, I>, key: impl Borrow<I>) -> Self {
        if self.error.is_none() {
            match self.table.index(index.name(), &I::type_name()) {
                Ok(tree) => self.filters.push((tree, part(key.borrow()))),
                Err(e) => self.error = Some(e),
            }
        }
        self
    }

    /// Yields only the keys, which never reads a row, so counting matches
    /// costs only the index lookups.
    #[must_use]
    pub const fn keys(self) -> QueryKeys<'a, K, V> {
        QueryKeys(self)
    }

    /// The next index entry that passes every filter, and where the row's key
    /// starts in it.
    fn next_match(&mut self, forward: bool) -> Result<Option<(Entry, usize)>> {
        if let Some(e) = self.error.take() {
            self.done = true;
            return Err(e);
        }
        if self.done {
            return Ok(None);
        }
        let result = self.advance(forward);
        if !matches!(result, Ok(Some(_))) {
            self.done = true;
        }
        result
    }

    fn advance(&mut self, forward: bool) -> Result<Option<(Entry, usize)>> {
        let Self {
            rows,
            driver: Some((index, driver)),
            skip,
            filters,
            probe,
            ..
        } = self
        else {
            return Ok(None);
        };
        loop {
            let changed = rows
                .iter()
                .chain([&*index])
                .chain(filters.iter().map(|(t, _)| t));
            if changed.into_iter().any(Tree::changed) {
                return Err(Error::TableModified);
            }
            let entry = if forward {
                driver.next_entry()?
            } else {
                driver.next_back_entry()?
            };
            let Some(entry) = entry else {
                return Ok(None);
            };
            let mut key = entry.key();
            skip(&mut key)?;
            if filed_in_all(filters, probe, key)? {
                let at = entry.key().len().saturating_sub(key.len());
                return Ok(Some((entry, at)));
            }
        }
    }

    fn row(
        &mut self,
        found: Result<Option<(Entry, usize)>>,
    ) -> Option<Result<(K::Owned, V::Owned)>> {
        let item = found.and_then(|found| {
            let Some((entry, at)) = found else {
                return Ok(None);
            };
            let rows = self
                .rows
                .ok_or(Error::Corruption("query without its table"))?;
            let key = row_key(&entry, at)?;
            let row = btree::get(rows.src, rows.root, key)?
                .ok_or(Error::Corruption("index entry without its row"))?;
            decode_entry::<K, V>(rows.src, &row).map(Some)
        });
        self.done |= item.is_err();
        item.transpose()
    }
}

fn row_key(entry: &Entry, at: usize) -> Result<&[u8]> {
    entry
        .key()
        .get(at..)
        .ok_or(Error::Corruption("index entry shorter than its key"))
}

fn filed_in_all(filters: &[(Tree<'_>, Vec<u8>)], probe: &mut Vec<u8>, key: &[u8]) -> Result<bool> {
    for (index, part) in filters {
        probe.clear();
        probe.extend_from_slice(part);
        probe.extend_from_slice(key);
        if btree::get(index.src, index.root, probe)?.is_none() {
            return Ok(false);
        }
    }
    Ok(true)
}

impl<K: Key + ?Sized, V: Value + ?Sized> Iterator for Query<'_, K, V> {
    type Item = Result<(K::Owned, V::Owned)>;

    fn next(&mut self) -> Option<Self::Item> {
        let found = self.next_match(true);
        self.row(found)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> DoubleEndedIterator for Query<'_, K, V> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let found = self.next_match(false);
        self.row(found)
    }
}

/// The keys looked up hold row data, so they're wiped like other plaintext.
impl<K: Key + ?Sized, V: Value + ?Sized> Drop for Query<'_, K, V> {
    fn drop(&mut self) {
        drop(Wiped(std::mem::take(&mut self.probe)));
        self.filters
            .iter_mut()
            .for_each(|(_, part)| drop(Wiped(std::mem::take(part))));
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for Query<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Query")
            .field("types", &(K::type_name(), V::type_name()))
            .field("filters", &self.filters.len())
            .finish_non_exhaustive()
    }
}

/// A [`Query`] that yields only keys; see [`Query::keys`].
pub struct QueryKeys<'a, K: Key + ?Sized, V: Value + ?Sized>(Query<'a, K, V>);

impl<K: Key + ?Sized, V: Value + ?Sized> QueryKeys<'_, K, V> {
    fn key(&mut self, found: Result<Option<(Entry, usize)>>) -> Option<Result<K::Owned>> {
        let item = found.and_then(|found| {
            found
                .map(|(entry, at)| K::decode(row_key(&entry, at)?))
                .transpose()
        });
        self.0.done |= item.is_err();
        item.transpose()
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> Iterator for QueryKeys<'_, K, V> {
    type Item = Result<K::Owned>;

    fn next(&mut self) -> Option<Self::Item> {
        let found = self.0.next_match(true);
        self.key(found)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> DoubleEndedIterator for QueryKeys<'_, K, V> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let found = self.0.next_match(false);
        self.key(found)
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for QueryKeys<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("QueryKeys").field(&self.0).finish()
    }
}
