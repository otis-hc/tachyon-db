//! The settings a database is opened with.

use crate::Encryption;

/// When a commit reaches stable storage.
///
/// Neither mode can corrupt the file. The choice is between how much a crash
/// can lose and how long each commit waits for the disk.
///
/// ```
/// use tachyon_db::{Db, Durability, Options};
///
/// # fn main() -> tachyon_db::Result<()> {
/// let db = Db::in_memory(Options {
///     durability: Durability::Eventual,
///     ..Options::default()
/// })?;
/// for i in 0..100_u64 {
///     db.write(|tx| tx.table::<u64, u64>("samples")?.insert(i, i * i))?;
/// }
/// db.sync()?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Durability {
    /// [`commit`](crate::WriteTxn::commit) returns after an fsync, so no crash
    /// can lose a commit that has returned.
    #[default]
    Immediate,
    /// [`commit`](crate::WriteTxn::commit) skips the fsync. A crash can lose
    /// any commit made since the last [`Db::sync`](crate::Db::sync).
    ///
    /// Call `sync` periodically: pages freed by a commit can't be reused until
    /// it is durable, so the file keeps growing without it.
    Eventual,
}

/// How to open a database.
///
/// `page_size` and the cipher are fixed when the file is created, and are read
/// back from the file on later opens. The other options apply to one open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    /// Page size in bytes for new files, a power of two from 4 KiB to 64 KiB.
    /// Keys and values stored in a leaf are limited to a fraction of it.
    pub page_size: u32,
    /// How much memory cached pages may use, in bytes.
    pub cache_bytes: usize,
    /// When commits reach stable storage.
    pub durability: Durability,
    /// Encrypts every byte of the file, which then has no recognizable header.
    ///
    /// Set this on every open of an encrypted file, and never on a plain one.
    /// To encrypt, decrypt or change the key of an existing database, use
    /// [`Db::copy_to`](crate::Db::copy_to).
    pub encryption: Option<Encryption>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            page_size: 4096,
            cache_bytes: 16 << 20,
            durability: Durability::Immediate,
            encryption: None,
        }
    }
}
