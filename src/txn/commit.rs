//! Commit: write every dirty page and the meta in one batch, then one sync.

use std::mem;

use super::{WriteTxn, write::TxState};
use crate::{
    Durability, Error, Result,
    alloc::store,
    btree,
    db::Inner,
    io::PageWrite,
    pager::{Meta, meta::meta_page},
};

impl WriteTxn {
    /// Makes the transaction's changes visible and, with
    /// [`Durability::Immediate`], durable.
    ///
    /// # Errors
    /// I/O failures. A failure after writing begins poisons the database:
    /// reopen it to recover the last committed state.
    pub fn commit(mut self) -> Result<()> {
        let db = std::sync::Arc::clone(&self.db);
        let st = self.cell.get_mut();
        st.check_failed()?;
        if !st.ws.modified {
            return Ok(());
        }
        let result = write_commit(&db, st);
        if result.is_err() {
            db.poison();
        }
        result
    }
}

fn write_commit(db: &Inner, st: &mut TxState) -> Result<()> {
    let pager = &db.pager;
    let txn = st.ws.txn;
    let (mut writes, mut written) = (Vec::new(), Vec::new());

    for table in st.tables.iter_mut().filter(|t| t.changed && !t.deleted) {
        if let Some(root) = table.meta.root {
            table.meta.root = Some(btree::flush(
                pager,
                &mut st.ws,
                root,
                &mut writes,
                &mut written,
            )?);
        }
        let encoded = table.meta.encode()?;
        btree::insert(
            pager,
            &mut st.ws,
            &mut st.catalog,
            table.name.as_bytes(),
            &encoded,
        )?;
    }
    let catalog = st
        .catalog
        .map(|root| btree::flush(pager, &mut st.ws, root, &mut writes, &mut written))
        .transpose()?;

    let state = st.state.as_mut().ok_or(Error::Poisoned)?;
    for &page in &state.freelist_pages {
        st.ws.alloc.free_later(txn, page, 1);
    }
    let (freelist, freelist_pages) = store::store(pager, &mut st.ws.alloc, txn, &mut writes)?;

    let meta = Meta {
        txn,
        durable_txn: state.durable_txn,
        next_page: st.ws.alloc.next_page(),
        catalog,
        freelist,
    };
    let slot = !state.durable_slot;
    let meta_write = PageWrite {
        offset: pager.offset(meta_page(slot))?,
        data: meta.encode(pager.page_size()),
    };
    // Blob pages bypass the checksum chain, so they must be durable
    // before any meta can point at them.
    if st.ws.blob_written {
        pager.write(writes)?;
        pager.sync()?;
        pager.write(vec![meta_write])?;
    } else {
        writes.push(meta_write);
        pager.write(writes)?;
    }
    let durable = db.options.durability == Durability::Immediate;
    if durable {
        pager.sync()?;
    }

    for (ptr, node) in written {
        pager.cache(&ptr, node);
    }
    state.meta = meta;
    state.latest_slot = slot;
    if durable {
        state.durable_txn = txn;
        state.durable_slot = slot;
    }
    state.alloc = mem::take(&mut st.ws.alloc);
    state.freelist_pages = freelist_pages;
    db.publish(meta);
    Ok(())
}
