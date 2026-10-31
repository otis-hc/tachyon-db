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

/// Which file I/O backend [`Db::open`](crate::Db::open) uses.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum IoMode {
    /// `io_uring` where built in and permitted (Linux), positional I/O elsewhere.
    #[default]
    Auto,
    /// Positional reads and writes through `std` only.
    Posix,
    /// `io_uring`, failing to open if it is unavailable.
    Uring,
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
    /// File I/O backend.
    pub io: IoMode,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            page_size: 4096,
            cache_bytes: 16 << 20,
            durability: Durability::Immediate,
            io: IoMode::Auto,
        }
    }
}
