//! The settings a database is opened with.

use crate::{Encryption, Error, Result, pager::meta::check_page_size};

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
    /// can lose a commit that has returned. Storage that damages it later can,
    /// which [`Db::recovery`](crate::Db::recovery) reports.
    ///
    /// Commits that wait at the same time share one fsync, so many threads
    /// commit much faster than one. A write transaction can see the commit
    /// before it while that still waits; readers only see durable ones.
    #[default]
    Immediate,
    /// [`commit`](crate::WriteTxn::commit) skips the fsync. A crash can lose
    /// any commit made since the last [`Db::sync`](crate::Db::sync).
    ///
    /// Call `sync` periodically: pages freed by a commit can't be reused until
    /// it is durable, so the file keeps growing without it, and only the first
    /// commit after a sync compacts the file.
    Eventual,
}

/// What a file spends on surviving storage that damages it, fixed when the file
/// is created.
///
/// Checksums always detect damage, and every file's header can repair its own,
/// whatever the mode. These modes are about repairing the rest, without losing
/// data or a commit. Reads of healthy pages cost next to nothing in any
/// mode; the price is space and the time to encode writes.
///
/// A repaired page is rewritten where it is. [`Db::stats`](crate::Db::stats)
/// counts them, so a rising count is the sign of a failing disk, and
/// [`Db::check_integrity`](crate::Db::check_integrity) repairs everything it
/// reads, which keeps damage from piling up in pages nobody reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Protection {
    /// No repair and no overhead: damage is an error.
    #[default]
    None,
    /// About 13% of each page is Reed-Solomon parity. That repairs up to 16 bad
    /// bytes in each of a page's 16 columns (at 4 KiB) and any burst of 240
    /// bytes, but not a page that can't be read at all. Losing the first 4 KiB
    /// of an encrypted file whole loses all of its data.
    Ecc,
    /// [`Ecc`](Self::Ecc), and a second copy of every page 1 MiB away (at
    /// 4 KiB), which also survives losing a whole page, the first one included,
    /// or finding a sound block where another should be. Files are about 2.3
    /// times the size of [`None`](Self::None) and every write happens twice.
    /// Both copies are on one disk, so this is no substitute for a backup.
    Mirror,
}

impl Protection {
    pub(crate) const fn id(self) -> u32 {
        match self {
            Self::None => 0,
            Self::Ecc => 1,
            Self::Mirror => 2,
        }
    }

    pub(crate) const fn from_id(id: u32) -> Option<Self> {
        match id {
            0 => Some(Self::None),
            1 => Some(Self::Ecc),
            2 => Some(Self::Mirror),
            _ => None,
        }
    }
}

/// How to open a database.
///
/// `page_size`, `protection` and the cipher are fixed when the file is created, and are read
/// back from the file on later opens. The other options apply to one open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    /// Page size in bytes for new files, a power of two from 4 KiB to 64 KiB.
    /// Keys and values stored in a leaf are limited to a fraction of what
    /// [`protection`](Self::protection) leaves of it.
    pub page_size: u32,
    /// How new files survive damage.
    pub protection: Protection,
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

impl Options {
    /// Refuses what no open can use, before anything touches the storage.
    pub(crate) fn check(&self) -> Result<()> {
        check_page_size(self.page_size)?;
        match &self.encryption {
            Some(enc) if !enc.provider.ciphers().contains(&enc.cipher) => {
                Err(Error::InvalidOptions("the provider lacks this cipher"))
            }
            _ => Ok(()),
        }
    }
}

impl Default for Options {
    fn default() -> Self {
        Self {
            page_size: 4096,
            protection: Protection::None,
            cache_bytes: 16 << 20,
            durability: Durability::Immediate,
            encryption: None,
        }
    }
}
