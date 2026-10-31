//! Commit: write every dirty page and the meta in one batch, then one sync.

use std::mem;

use super::WriteTxn;
use crate::{
    Durability, Error, Result,
    alloc::store,
    btree,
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
        self.check_failed()?;
        if !self.ws.modified {
            return Ok(());
        }
        let result = self.write_commit();
        if result.is_err() {
            self.db.poison();
        }
        result
    }

    fn write_commit(&mut self) -> Result<()> {
        let db = std::sync::Arc::clone(&self.db);
        let pager = &db.pager;
        let txn = self.ws.txn;
        let (mut writes, mut written) = (Vec::new(), Vec::new());

        for table in self.tables.iter_mut().filter(|t| t.changed) {
            if let Some(root) = table.meta.root {
                table.meta.root = Some(btree::flush(
                    pager,
                    &mut self.ws,
                    root,
                    &mut writes,
                    &mut written,
                )?);
            }
            let encoded = table.meta.encode()?;
            btree::insert(
                pager,
                &mut self.ws,
                &mut self.catalog,
                table.name.as_bytes(),
                &encoded,
            )?;
        }
        let catalog = self
            .catalog
            .map(|root| btree::flush(pager, &mut self.ws, root, &mut writes, &mut written))
            .transpose()?;

        let state = self.state.as_mut().ok_or(Error::Poisoned)?;
        for &page in &state.freelist_pages {
            self.ws.alloc.free_later(txn, page, 1);
        }
        let (freelist, freelist_pages) = store::store(pager, &mut self.ws.alloc, txn, &mut writes)?;

        let meta = Meta {
            txn,
            durable_txn: state.durable_txn,
            next_page: self.ws.alloc.next_page(),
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
        if self.ws.blob_written {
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
        state.alloc = mem::take(&mut self.ws.alloc);
        state.freelist_pages = freelist_pages;
        db.publish(meta);
        Ok(())
    }
}
