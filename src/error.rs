//! The crate-wide error type.

use std::{fmt, io};

/// Result alias used across the crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Errors returned by tachyon-db.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The storage backend failed.
    Io(io::Error),
    /// Stored data failed a checksum or structural check.
    Corruption(&'static str),
    /// An earlier commit failed part-way; reopen the database to recover.
    Poisoned,
    /// An encoded key or table name is longer than a quarter of a page.
    KeyTooLarge {
        /// Encoded length.
        len: usize,
        /// Largest accepted length.
        max: usize,
    },
    /// No table has this name.
    TableNotFound(String),
    /// The table exists with different key or value types.
    TypeMismatch {
        /// Table name.
        table: String,
        /// `key -> value` types the table was created with.
        stored: String,
        /// `key -> value` types it was opened with.
        requested: String,
    },
    /// The options cannot be used, e.g. an unsupported page size.
    InvalidOptions(&'static str),
    /// Another handle changed the table a [`Range`](crate::Range) was
    /// iterating in the same write transaction.
    TableModified,
    /// A [`BlobWriter`](crate::BlobWriter) is open; finish or drop it first.
    BlobWriterOpen,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Corruption(what) => write!(f, "database corruption: {what}"),
            Self::Poisoned => f.write_str("an earlier commit failed; reopen the database"),
            Self::KeyTooLarge { len, max } => write!(f, "key of {len} bytes exceeds {max}"),
            Self::TableNotFound(name) => write!(f, "table {name:?} does not exist"),
            Self::TypeMismatch {
                table,
                stored,
                requested,
            } => write!(f, "table {table:?} holds {stored}, not {requested}"),
            Self::InvalidOptions(what) => write!(f, "invalid options: {what}"),
            Self::TableModified => f.write_str("table changed by another handle during iteration"),
            Self::BlobWriterOpen => f.write_str("a blob writer is open in this transaction"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<Error> for io::Error {
    fn from(e: Error) -> Self {
        match e {
            Error::Io(e) => e,
            Error::Corruption(_) => Self::new(io::ErrorKind::InvalidData, e),
            other => Self::other(other),
        }
    }
}
