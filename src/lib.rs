//! An embedded key-value store in pure Rust: one file, one copy-on-write
//! B+tree, and typed tables that can be read without allocating.
//!
//! **Nobody independent has audited this code yet, and while it's on 0.x any
//! release may break the API.**
//!
//! A database holds any number of named tables. One write transaction runs at
//! a time, next to any number of readers, and each reader keeps the snapshot
//! it started on without ever blocking or being blocked. Values can be plain
//! bytes, strings, numbers, structures declared with [`record!`], or blobs far
//! larger than memory, which are streamed.
//!
//! # Example
//!
//! ```
//! use std::io::{Read, Write};
//! use tachyon_db::{Db, Options};
//!
//! # fn main() -> tachyon_db::Result<()> {
//! let db = Db::in_memory(Options::default())?;
//!
//! let tx = db.begin_write()?;
//! tx.table::<str, u64>("counters")?.insert("visits", 1)?;
//! let mut avatars = tx.table::<u64, [u8]>("avatars")?;
//! let mut w = avatars.writer(7)?;
//! w.write_all(&[0xAB; 100_000])?;
//! w.finish()?;
//! tx.commit()?;
//!
//! let rx = db.begin_read();
//! assert_eq!(rx.table::<str, u64>("counters")?.get("visits")?, Some(1));
//! let mut avatar = Vec::new();
//! rx.table::<u64, [u8]>("avatars")?.reader(7)?.unwrap().read_to_end(&mut avatar)?;
//! assert_eq!(avatar.len(), 100_000);
//! # Ok(())
//! # }
//! ```
//!
//! # Where things are
//!
//! | Need | Look at |
//! |---|---|
//! | Open a database | [`Db::open`], [`Options`] |
//! | Read | [`Db::begin_read`], [`ReadTxn`], [`Table`] |
//! | Write | [`Db::begin_write`], [`WriteTxn`], [`TableMut`] |
//! | Avoid copying what you read | [`Table::get_ref`], [`Range::refs`], [`Ref`] |
//! | Store structures | [`record!`] |
//! | Change tables in production | [`Db::migrate`], [`WriteTxn::convert`], [`record!`] versions |
//! | Stream large values | [`TableMut::writer`], [`Table::reader`] |
//! | Write large values while others commit | [`Db::stage`], [`TableMut::attach`] |
//! | List keys without reading values | [`Range::keys`] |
//! | Look rows up by something other than their key | [`IndexedDef`], [`Query`] |
//! | Encrypt the file | [`Encryption`], [`Options::encryption`] |
//! | Use it from tokio | [`AsyncDb`], with the `tokio` feature |
//! | Write from many threads at once | [`Db::open_dir`], with the `cluster` feature |
//! | Store it somewhere other than a file | [`io::IoBackend`] |
//! | Check a file or reclaim space | [`Db::check_integrity`], [`Db::compact`], [`Db::copy_to`] |
//! | See what a crash cost | [`Db::recovery`] |
//! | Survive a failing disk | [`Protection`], [`Options::protection`] |
//! | Back up and restore | [`Db::backup`], [`Db::backup_to`], [`Db::restore`] |
//!
//! # Durability
//!
//! Committed pages are never modified. A write transaction copies the pages it
//! changes, so a reader keeps seeing the pages of its snapshot, and a crash at
//! any moment leaves the previous commit intact.
//!
//! With [`Durability::Immediate`], the default, [`WriteTxn::commit`] returns
//! once one fsync has covered everything the commit wrote. With
//! [`Durability::Eventual`] it skips the fsync, so a crash can lose recent
//! commits but never corrupts the file; [`Db::sync`] makes them durable.
//!
//! A commit damaged on the disk after it was durable can't be told from one a
//! crash cut short, so that too opens at the previous commit. See
//! [`Db::recovery`]. Dropping the last handle is a clean close, which syncs
//! and spares the next open checking the last commit, whose damage then shows
//! when it's read, as with any older commit.
//!
//! If a commit or [`Db::sync`] fails, as on a full disk, the next write
//! transaction recovers the last committed state from the disk, as reopening
//! would, and fails with the storage's error for as long as that does. Once the
//! storage works again, so does the handle; there's nothing to reopen.
//!
//! Checksums detect damage to committed pages. Repairing it is opt-in: flipped
//! bits with [`Protection::Ecc`], and whole lost pages with
//! [`Protection::Mirror`].
//!
//! # Disk space
//!
//! A commit copies what it changes before it frees the old pages, so a file
//! also holds free pages worth up to its largest transaction. Later commits
//! reuse them, and [`Db::stats`] reports how many there are. Free space at the
//! end of the file goes back to the file system a couple of commits after it's
//! freed, and more than 1 MiB of it is needed for a commit to bother.
//!
//! Random inserts in many small transactions are the worst case, as each
//! commit rewrites most of the leaves. To load a lot of data compactly, insert
//! it in key order or in one transaction. While an eighth or more of the file
//! is free, commits also move a few pages from its end into the lowest free
//! ones, so a file that keeps being written stays near its live size.
//! [`Db::compact`] does that at once, and [`Db::copy_to`] writes a packed copy
//! into an empty database.
//!
//! # Cargo features
//!
//! Nothing is enabled by default. Without these features, the crate's one
//! runtime dependency is `crc-turbo-rs`, for checksums.
//!
//! | Feature | What it adds |
//! |---|---|
//! | `tokio` | [`AsyncDb`], which runs transactions on tokio's blocking pool |
//! | `cluster` | Experimental. Databases in a directory, for many concurrent writers: [`Db::open_dir`], [`Db::convert`] |
//! | `glomar` | Encryption with `glomar` |
//! | `aws-lc-rs` | Encryption with `aws-lc-rs` |
//! | `fips` | Encryption with the AWS-LC FIPS module; the build needs `CMake` and Go |
//! | `rustcrypto` | Encryption with the `RustCrypto` crates |
//!

// Items behind features that are off link to the feature table.
#![cfg_attr(not(feature = "tokio"), doc = "[`AsyncDb`]: #cargo-features")]
#![cfg_attr(not(feature = "cluster"), doc = "[`Db::open_dir`]: #cargo-features")]
#![cfg_attr(not(feature = "cluster"), doc = "[`Db::convert`]: #cargo-features")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(elided_lifetimes_in_paths, unsafe_code)]
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        reason = "tests report failure by panicking"
    )
)]

#[cfg(all(doctest, feature = "glomar"))]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

mod alloc;
#[cfg(feature = "tokio")]
mod async_db;
mod blob;
mod btree;
mod bytes;
mod catalog;
mod checksum;
#[cfg(feature = "cluster")]
mod cluster;
mod crypto;
mod db;
mod ecc;
mod error;
pub mod io;
mod migrate;
mod num;
mod options;
mod pager;
pub mod record;
mod table;
mod txn;
mod types;

#[cfg(feature = "tokio")]
pub use async_db::AsyncDb;
pub use blob::{BlobReader, BlobStager, StagedBlob};
pub use crypto::{Cipher, Encryption, EncryptionKey, Provider};
pub use db::{BackupMode, Db, Recovery, Stats};
pub use error::{Error, Result};
pub use migrate::Migration;
pub use options::{Durability, Options, Protection};
pub use record::{Field, List};
pub use table::{
    AnyIndex, BlobWriter, Index, IndexedDef, IndexedMut, IndexedTable, Keys, Query, QueryKeys,
    Range, Ref, Refs, Table, TableDef, TableMut,
};
pub use txn::{ReadTxn, WriteTxn};
pub use types::{AsValue, Key, KeyPart, Value};
