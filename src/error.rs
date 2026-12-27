//! The error type every fallible call returns.

use std::{fmt, io};

/// A [`Result`](std::result::Result) with this crate's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything that can go wrong in tachyon-db.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The storage backend failed. A second handle on a locked file ends up
    /// here too, as [`io::ErrorKind::WouldBlock`].
    Io(io::Error),
    /// Stored data failed a checksum or structural check. The message says
    /// which one.
    Corruption(&'static str),
    /// A change failed part-way, so this transaction can't commit and has to
    /// be dropped. The database itself is fine.
    TransactionFailed,
    /// A failed sync lost commits that readers still hold, so writing waits
    /// until they end. See [`Db::begin_write`](crate::Db::begin_write). A
    /// [`BlobStager`](crate::BlobStager) fails with this from a failed commit
    /// until a write recovers from it.
    Poisoned,
    /// An encoded key or table name is longer than a quarter of a page.
    KeyTooLarge {
        /// Encoded length.
        len: usize,
        /// Largest accepted length.
        max: usize,
    },
    /// No table has this name. Only a read transaction can get this for a
    /// table that was never created, as a write transaction creates it.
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
    /// The options can't be used, such as an unsupported page size. The
    /// message says why.
    InvalidOptions(&'static str),
    /// Another handle changed the table a [`Range`](crate::Range) was
    /// iterating in the same write transaction.
    TableModified,
    /// A [`BlobWriter`](crate::BlobWriter) is open, which rules out other
    /// changes to the transaction. Finish or drop it first.
    BlobWriterOpen,
    /// A [`StagedBlob`](crate::StagedBlob) can't be attached here: it was
    /// staged on another database, or before this one recovered from a failed
    /// commit, which drops what was staged. Stage it again.
    StagedBlobInvalid,
    /// The table has indexes, so changing it through a plain
    /// [`TableMut`](crate::TableMut) would leave them stale. Change it through
    /// [`WriteTxn::indexed`](crate::WriteTxn::indexed). An
    /// [`IndexedMut`](crate::IndexedMut) fails with this too once another
    /// opening changed the table's indexes; open it again.
    TableIndexed(String),
    /// A table or index name holds a `\0`, which separates them in the
    /// catalog, an index name is empty or declared twice, or a record has no
    /// field of this name.
    InvalidName(String),
    /// A table with this name already exists.
    TableExists(String),
    /// Under the `cluster` engine, another transaction wrote a row this one
    /// tried to write, or changed a table's indexes or record while this one
    /// wrote its rows, and this one can't see that change. Retry the
    /// transaction; [`Db::write`](crate::Db::write) does so on its own.
    WriteConflict,
    /// The engine in use can't do this yet; the text says what.
    Unsupported(&'static str),
    /// The migrations already run on this database aren't the ones
    /// [`Db::migrate`](crate::Db::migrate) was given, in that order: a step
    /// was renamed, reordered or removed, or the database is newer than the
    /// code.
    MigrationMismatch {
        /// The step, counting from 1.
        step: u32,
        /// The name the database ran it under.
        stored: String,
        /// The name it has in the list given, if the list has that many.
        declared: Option<String>,
    },
    /// The key doesn't open this file, or it isn't an encrypted database. An
    /// encrypted file has no marker, so the two can't be told apart.
    WrongKey,
    /// The encryption provider failed, or refused to run, as `aws-lc-rs` does
    /// if it can't enter FIPS mode.
    Crypto(&'static str),
}

impl Error {
    /// Damage a crash can cause, as opposed to a failing device.
    pub(crate) fn is_torn(&self) -> bool {
        match self {
            Self::Corruption(_) => true,
            Self::Io(e) => e.kind() == io::ErrorKind::UnexpectedEof,
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Corruption(what) => write!(f, "database corruption: {what}"),
            Self::TransactionFailed => {
                f.write_str("a change failed part-way; drop this transaction")
            }
            Self::Poisoned => f.write_str("a failed sync lost commits that readers still hold"),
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
            Self::StagedBlobInvalid => {
                f.write_str("staged blob belongs to another database or was lost to a recovery")
            }
            Self::TableIndexed(name) => {
                write!(
                    f,
                    "table {name:?} has indexes; change it through WriteTxn::indexed"
                )
            }
            Self::InvalidName(name) => write!(f, "invalid name {name:?}"),
            Self::TableExists(name) => write!(f, "table {name:?} already exists"),
            Self::WriteConflict => f.write_str("a concurrent transaction wrote the same row"),
            Self::Unsupported(what) => write!(f, "not supported by this engine: {what}"),
            Self::MigrationMismatch {
                step,
                stored,
                declared: Some(declared),
            } => write!(
                f,
                "migration {step} ran as {stored:?}, but is now {declared:?}"
            ),
            Self::MigrationMismatch {
                step,
                stored,
                declared: None,
            } => write!(
                f,
                "migration {step} ran as {stored:?}, but the code has no such step"
            ),
            Self::WrongKey => f.write_str("wrong key, or not an encrypted database"),
            Self::Crypto(what) => write!(f, "encryption failure: {what}"),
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
