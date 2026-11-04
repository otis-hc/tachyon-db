//! Commit: every dirty page and the meta go out in one batch, followed by one
//! sync. Recovery, not write ordering, is what makes that safe; see
//! `db/recovery.rs`.
//!
//! Once a commit is durable the file gives back what lies past its last page
//! in use, as far as the meta slot it didn't write allows. While much of the
//! file is free, a commit also moves some pages off its end; see
//! `compact.rs`.

use super::{WriteTxn, compact, write::TxState};
use crate::{
    Durability, Error, Result,
    alloc::store,
    btree,
    db::Inner,
    num::to_u64,
    pager::{Meta, Pager, meta::meta_pages},
};

/// Tail a commit leaves alone: the next ones would likely regrow it, and on
/// most file systems an fsync that sees the size change costs a journal commit.
pub(super) const TRIM_SLACK: u64 = 1 << 20;

impl WriteTxn {
    /// Makes the transaction's changes visible to new readers and, with
    /// [`Durability::Immediate`], durable.
    ///
    /// # Errors
    /// Fails with [`Error::BlobWriterOpen`] if a [`BlobWriter`](crate::BlobWriter)
    /// was leaked instead of dropped, or if the backend fails, as it can on a
    /// full disk even for a transaction that only deletes, since pages are
    /// copied before they're freed. A failure after writing begins poisons the
    /// database, as does a panic, so reopen it to recover the last committed
    /// state. That may or may not be this one: once its pages are written, a
    /// failure can't tell whether they reached the disk.
    pub fn commit(mut self) -> Result<()> {
        let db = std::sync::Arc::clone(&self.db);
        let st = self.cell.get_mut();
        st.check_failed()?;
        if st.blob_open {
            return Err(Error::BlobWriterOpen);
        }
        if !st.ws.modified {
            return Ok(());
        }
        Unfinished::new(&db).finish(write_commit(&db, st, compact::NODES_PER_COMMIT))
    }

    /// Commits a round of compaction many commits' worth in size, and commits
    /// even with nothing left to move, as reclaiming pages freed earlier may
    /// have shortened the file. Returns its pages after, and whether enough
    /// was free to compact.
    pub(crate) fn compact(mut self) -> Result<(u64, bool)> {
        let db = std::sync::Arc::clone(&self.db);
        let st = self.cell.get_mut();
        st.check_failed()?;
        let due = compact::tail(st, slack_pages(&db.pager)).is_some();
        st.ws.modified = true;
        let nodes = compact::NODES_PER_COMMIT.saturating_mul(compact::ROUND_COMMITS);
        Unfinished::new(&db).finish(write_commit(&db, st, nodes))?;
        let state = st.state.as_ref().ok_or(Error::Poisoned)?;
        Ok((state.meta.next_page, due))
    }
}

/// Free pages below which compaction isn't worth it: what a trim leaves.
fn slack_pages(pager: &Pager) -> u64 {
    TRIM_SLACK
        .checked_div(to_u64(pager.page_size()))
        .unwrap_or(0)
}

/// Poisons the database if dropped before [`finish`](Self::finish) sees
/// success: what's cut short, by an error or a panic, leaves memory out of step
/// with the disk.
pub(super) struct Unfinished<'a>(Option<&'a Inner>);

impl<'a> Unfinished<'a> {
    pub(super) const fn new(db: &'a Inner) -> Self {
        Self(Some(db))
    }

    pub(super) fn finish<T>(mut self, result: Result<T>) -> Result<T> {
        if result.is_ok() {
            self.0 = None;
        }
        result
    }
}

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        if let Some(db) = self.0 {
            db.poison();
        }
    }
}

/// Writes the commit, compacting up to `nodes` nodes first if it's due.
fn write_commit(db: &Inner, st: &mut TxState, nodes: usize) -> Result<()> {
    let pager = &db.pager;
    let txn = st.ws.txn;
    let (mut writes, mut written) = (Vec::new(), Vec::new());
    let tail = compact::tail(st, slack_pages(pager));
    if let Some(above) = tail {
        compact::step(pager, st, above, nodes)?;
    }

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
    let in_tail = tail.is_some_and(|above| state.freelist_pages.iter().any(|&p| p >= above));
    let (freelist, freelist_pages) = store::store(
        pager,
        &mut st.ws.alloc,
        txn,
        (state.stored_freelist(), &state.freelist_pages),
        in_tail,
        &mut writes,
    )?;

    let meta = Meta {
        txn,
        durable_txn: state.durable_txn,
        next_page: st.ws.alloc.next_page(),
        catalog,
        freelist,
    };
    let slot = !state.durable_slot;
    for page in meta_pages(slot) {
        writes.push(pager.meta_write(meta, page)?);
    }
    pager.write(writes)?;
    let durable = db.options.durability == Durability::Immediate;
    if durable {
        pager.sync()?;
    }
    let older_pages = state.durable_pages;

    for (ptr, node) in written {
        pager.cache(&ptr, node);
    }
    state.meta = meta;
    state.latest_slot = slot;
    if durable {
        state.mark_durable();
    }
    state.freelist_pages = freelist_pages;
    db.publish(meta);
    if durable {
        pager.trim(meta.next_page.max(older_pages), TRIM_SLACK);
    }
    Ok(())
}
