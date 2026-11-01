//! An embedded, single-file key-value store: a copy-on-write B+tree with
//! typed tables, structures read in place (see [`record!`]), snapshot
//! readers, streaming blobs of any size, and one fsync per commit.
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

mod alloc;
#[cfg(feature = "tokio")]
mod async_db;
mod blob;
mod btree;
mod bytes;
mod catalog;
mod checksum;
mod db;
mod error;
pub mod io;
mod num;
mod options;
mod pager;
pub mod record;
mod table;
mod txn;
mod types;

#[cfg(feature = "tokio")]
pub use async_db::AsyncDb;
pub use blob::BlobReader;
pub use db::{Db, Stats};
pub use error::{Error, Result};
pub use options::{Durability, Options};
pub use record::{Field, List};
pub use table::{BlobWriter, Range, Ref, Refs, Table, TableDef, TableMut};
pub use txn::{ReadTxn, WriteTxn};
pub use types::{AsValue, Key, KeyPart, Value};
