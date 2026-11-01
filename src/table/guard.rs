//! Entries read in place.

use std::{fmt, marker::PhantomData};

use crate::{Key, Result, Value, blob, btree::Entry, pager::Pager};

/// One entry, read in place: it holds the page it lies on, so reading its
/// key and value copies nothing. The page stays in memory while this lives,
/// even past the end of the transaction.
pub struct Ref<K: Key + ?Sized, V: Value + ?Sized> {
    entry: Entry,
    /// The value, if it was too large to lie on the page.
    blob: Option<Vec<u8>>,
    types: PhantomData<fn(&K, &V)>,
}

impl<K: Key + ?Sized, V: Value + ?Sized> Ref<K, V> {
    pub(crate) fn new(pager: &Pager, entry: Entry) -> Result<Self> {
        Ok(Self {
            blob: blob::load_blob(pager, entry.value())?,
            entry,
            types: PhantomData,
        })
    }

    /// The key.
    ///
    /// # Errors
    /// [`Error::Corruption`](crate::Error::Corruption) if it does not decode
    /// as `K`.
    pub fn key(&self) -> Result<K::View<'_>> {
        K::view(self.entry.key())
    }

    /// The value. For a record, this is its view.
    ///
    /// # Errors
    /// [`Error::Corruption`](crate::Error::Corruption) if it does not decode
    /// as `V`.
    pub fn value(&self) -> Result<V::View<'_>> {
        V::view(self.value_bytes())
    }

    /// The value's stored bytes.
    #[must_use]
    pub fn value_bytes(&self) -> &[u8] {
        self.blob
            .as_deref()
            .unwrap_or_else(|| self.entry.value().get(1..).unwrap_or_default())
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
            .field("len", &self.value_bytes().len())
            .finish_non_exhaustive()
    }
}
