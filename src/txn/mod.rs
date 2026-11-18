//! Transactions: any number of snapshot readers, and one writer at a time.

mod check;
mod commit;
mod compact;
mod read;
mod write;

pub(crate) use compact::Resume;
pub use read::ReadTxn;
pub(crate) use read::{Published, Snapshot};
pub use write::WriteTxn;

use std::ops::Bound;

use crate::{Error, Result, btree, btree::Source, pager::NodePtr, table::INDEX_SEP};

/// Table names in the catalog rooted at `catalog`, leaving out index tables.
fn list_tables(src: &dyn Source, catalog: Option<NodePtr>) -> Result<Vec<String>> {
    let mut cursor = btree::Cursor::front(src, catalog, Bound::Unbounded)?;
    let mut names = Vec::new();
    while let Some(entry) = cursor.next(src)? {
        let name = utf8_name(entry.key())?;
        if !name.contains(INDEX_SEP) {
            names.push(name);
        }
    }
    Ok(names)
}

/// The whole names of `table`'s index tables, which follow it in the catalog.
fn index_tables(src: &dyn Source, catalog: Option<NodePtr>, table: &str) -> Result<Vec<String>> {
    let prefix = format!("{table}{INDEX_SEP}");
    let mut cursor = btree::Cursor::front(src, catalog, Bound::Included(prefix.as_bytes()))?;
    let mut names = Vec::new();
    while let Some(entry) = cursor.next(src)? {
        if !entry.key().starts_with(prefix.as_bytes()) {
            break;
        }
        names.push(utf8_name(entry.key())?);
    }
    Ok(names)
}

fn utf8_name(bytes: &[u8]) -> Result<String> {
    String::from_utf8(bytes.to_vec()).map_err(|_| Error::Corruption("table name is not UTF-8"))
}
