//! Entries read in place.

use std::{
    fmt,
    marker::PhantomData,
    sync::{Arc, OnceLock},
};

use crate::{
    Key, Result, Value,
    blob::{self, BlobRef, Stored},
    btree::{Entry, Source},
    crypto::Wiped,
    num::to_u64,
    txn::Snapshot,
};

/// One entry, read in place.
///
/// A `Ref` holds the page its entry lies on, so reading the key and value
/// copies nothing. The page stays in memory for as long as the `Ref` lives,
/// even past the end of the transaction, and the entry stays as it was when it
/// was read.
///
/// A value too large to lie on the page is read from the disk the first time
/// it's asked for, and kept. Until the `Ref` drops it holds that value's
/// snapshot, whose pages can't be reused meanwhile, as with a
/// [`BlobReader`](crate::BlobReader). A `Ref` from a
/// [`TableMut`](crate::TableMut) reads such a value up front instead, as no
/// snapshot covers a transaction's own writes.
pub struct Ref<K: Key + ?Sized, V: Value + ?Sized> {
    entry: Entry,
    /// The value, if it was too large to lie on the page.
    blob: Option<Arc<OffPage>>,
    types: PhantomData<fn(&K, &V)>,
}

enum OffPage {
    Read(Wiped<u8>),
    Unread {
        snapshot: Snapshot,
        blob: BlobRef,
        bytes: OnceLock<Wiped<u8>>,
    },
}

impl OffPage {
    fn new(src: &dyn Source, blob: BlobRef) -> Result<Self> {
        Ok(match src.snapshot() {
            Some(snapshot) => Self::Unread {
                snapshot: snapshot.clone(),
                blob,
                bytes: OnceLock::new(),
            },
            None => Self::Read(blob::read_all(src.pager(), &blob)?),
        })
    }

    fn len(&self) -> u64 {
        match self {
            Self::Read(bytes) => to_u64(bytes.len()),
            Self::Unread { blob, .. } => blob.len,
        }
    }

    fn bytes(&self) -> Result<&[u8]> {
        let (snapshot, blob, bytes) = match self {
            Self::Read(bytes) => return Ok(bytes),
            Self::Unread {
                snapshot,
                blob,
                bytes,
            } => (snapshot, blob, bytes),
        };
        if let Some(read) = bytes.get() {
            return Ok(read);
        }
        let read = blob::read_all(&snapshot.db.pager, blob)?;
        // A thread that lost the race read the same bytes.
        Ok(bytes.get_or_init(|| read))
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> Ref<K, V> {
    pub(crate) fn new(src: &dyn Source, entry: Entry) -> Result<Self> {
        let blob = match blob::decode(entry.value())? {
            Stored::Inline(_) => None,
            Stored::Blob(blob) => Some(Arc::new(OffPage::new(src, blob)?)),
        };
        Ok(Self {
            entry,
            blob,
            types: PhantomData,
        })
    }

    /// Returns the key, borrowing from the page where its type allows.
    ///
    /// # Errors
    /// [`Error::Corruption`](crate::Error::Corruption) if it does not decode
    /// as `K`.
    pub fn key(&self) -> Result<K::View<'_>> {
        K::view(self.entry.key())
    }

    /// Returns the value, borrowing from the page where its type allows. For a
    /// [`record!`](crate::record!), this is its view.
    ///
    /// # Errors
    /// [`Error::Corruption`](crate::Error::Corruption) if it does not decode
    /// as `V`, and as [`value_bytes`](Self::value_bytes) does.
    pub fn value(&self) -> Result<V::View<'_>> {
        V::view(self.value_bytes()?)
    }

    /// Returns the value's encoded bytes, reading them if they're too large to
    /// lie on the page.
    ///
    /// # Errors
    /// Fails if the backend does, or if stored data fails its checks. A failed
    /// read isn't kept, so this can be tried again.
    pub fn value_bytes(&self) -> Result<&[u8]> {
        self.blob.as_ref().map_or_else(
            || Ok(self.entry.value().get(1..).unwrap_or_default()),
            |blob| blob.bytes(),
        )
    }

    /// The length of the value's encoded bytes, which reads nothing.
    #[must_use]
    pub fn value_len(&self) -> u64 {
        self.blob.as_ref().map_or_else(
            || to_u64(self.entry.value().len().saturating_sub(1)),
            |blob| blob.len(),
        )
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> Clone for Ref<K, V> {
    fn clone(&self) -> Self {
        Self {
            entry: self.entry.clone(),
            blob: self.blob.clone(),
            types: PhantomData,
        }
    }
}

impl<K: Key + ?Sized, V: Value + ?Sized> fmt::Debug for Ref<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ref")
            .field("types", &(K::type_name(), V::type_name()))
            .field("len", &self.value_len())
            .finish_non_exhaustive()
    }
}
