//! Transactions: snapshot readers and the single writer.

mod check;
mod commit;
mod read;
mod write;

pub use read::ReadTxn;
pub(crate) use read::Snapshot;
pub use write::WriteTxn;

use crate::{Error, Result, btree, btree::Source, pager::NodePtr};

/// Table names in the catalog rooted at `catalog`.
fn list_tables(src: &dyn Source, catalog: Option<NodePtr>) -> Result<Vec<String>> {
    let mut cursor = btree::Cursor::seek(
        src,
        catalog,
        std::ops::Bound::Unbounded,
        std::ops::Bound::Unbounded,
    )?;
    let mut names = Vec::new();
    while let Some(entry) = cursor.next(src)? {
        let name = String::from_utf8(entry.key().to_vec())
            .map_err(|_| Error::Corruption("table name is not UTF-8"))?;
        names.push(name);
    }
    Ok(names)
}
