//! Settings chosen when opening a database.

/// When a commit reaches stable storage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Durability {
    /// `commit` returns after an fsync: a crash never loses it.
    #[default]
    Immediate,
    /// `commit` skips the fsync; a crash rolls back to the last
    /// [`Db::sync`](crate::Db::sync) or later, never to a corrupt state.
    /// Freed pages are only reused after a sync, so call it periodically.
    Eventual,
}

/// Database options; only `page_size` is fixed when the file is created.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    /// Page size in bytes for new files: a power of two from 4 KiB to 64 KiB.
    pub page_size: u32,
    /// Memory budget for cached pages.
    pub cache_bytes: usize,
    /// Commit durability.
    pub durability: Durability,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            page_size: 4096,
            cache_bytes: 16 << 20,
            durability: Durability::Immediate,
        }
    }
}
