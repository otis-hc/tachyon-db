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

use crate::{Error, Result, btree, btree::Source, pager::NodePtr};

/// Table names in the catalog rooted at `catalog`.
fn list_tables(src: &dyn Source, catalog: Option<NodePtr>) -> Result<Vec<String>> {
    let mut cursor = btree::Cursor::front(src, catalog, std::ops::Bound::Unbounded)?;
    let mut names = Vec::new();
    while let Some(entry) = cursor.next(src)? {
        let name = String::from_utf8(entry.key().to_vec())
            .map_err(|_| Error::Corruption("table name is not UTF-8"))?;
        names.push(name);
    }
    Ok(names)
}
