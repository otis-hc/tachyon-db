//! Commit: every dirty page and the meta go out in any order, followed by one
//! sync, which commits on other threads may share; see `db/durable.rs`.
//! Recovery, not write ordering, is what makes that safe; see `db/recovery.rs`.
//!
//! Once a commit is durable the file gives back what lies past its last page
//! in use, as far as the meta slot it didn't write allows. While much of the
//! file is free, a commit also moves some pages off its end; see
//! `compact.rs`.

use super::{
    WriteTxn, compact,
    write::{Engine, TxState},
};
use crate::{
    Durability, Error, Result,
    alloc::store,
    btree,
    db::{Inner, TRIM_SLACK},
    num::{lock, to_u64},
    pager::{Meta, Pager},
};

impl WriteTxn {
    /// Makes the transaction's changes visible to new readers and, with
    /// [`Durability::Immediate`], durable.
    ///
    /// The next write transaction can start, and builds on this one, while this
    /// waits for the disk. Commits that wait at the same time share one fsync.
    ///
    /// # Errors
    /// Fails with [`Error::BlobWriterOpen`] if a [`BlobWriter`](crate::BlobWriter)
    /// was leaked instead of dropped, or if the backend fails, as it can on a
    /// full disk even for a transaction that only deletes, since pages are
    /// copied before they're freed. After a failure once writing began, or a
    /// panic, the next write transaction recovers the last committed state
    /// from the disk, as reopening would. That may or may not be this one:
    /// once its pages are written, a failure can't tell whether they reached
    /// the disk, and until a writer has looked, readers see the one before.
    pub fn commit(mut self) -> Result<()> {
        let st = self.cell.get_mut();
        st.check_failed()?;
        if st.blob_open {
            return Err(Error::BlobWriterOpen);
        }
        let db = match &self.engine {
            Engine::File(db) => std::sync::Arc::clone(db),
            #[cfg(feature = "cluster")]
            Engine::Cluster(tx) => return tx.commit(),
        };
        if st.file_ref()?.ws.modified {
            Unfinished::new(&db).finish(write_commit(&db, st, compact::NODES_PER_COMMIT))?;
        }
        self.finish(&db)
    }

    /// Hands the writer on, then waits until the last commit is durable if it
    /// has to be. Without changes of its own this transaction may still have
    /// read one that isn't.
    fn finish(self, db: &Inner) -> Result<()> {
        let (epoch, txn) = self.st()?.file_ref()?.base()?;
        drop(self);
        if db.options.durability == Durability::Immediate {
            db.make_durable(epoch, txn)?;
            db.trim_if_idle();
        }
        Ok(())
    }

    /// Commits a round of compaction many commits' worth in size, and commits
    /// even with nothing left to move, as reclaiming pages freed earlier may
    /// have shortened the file.
    pub(crate) fn compact(mut self) -> Result<Round> {
        let db = std::sync::Arc::clone(self.db()?);
        let st = self.cell.get_mut();
        st.check_failed()?;
        let file = st.file_mut()?;
        file.ws.modified = true;
        let state = file.state.as_mut().ok_or(Error::Poisoned)?;
        state.compact_from.retry();
        let nodes = compact::NODES_PER_COMMIT.saturating_mul(compact::ROUND_COMMITS);
        let passed = Unfinished::new(&db).finish(write_commit(&db, st, nodes))?;
        let state = st.file_ref()?.state.as_ref().ok_or(Error::Poisoned)?;
        let pages = state.meta.next_page;
        self.finish(&db)?;
        Ok(Round { pages, passed })
    }
}

/// What a round of [`Db::compact`](crate::Db::compact) did.
pub(crate) struct Round {
    /// The file's length in pages after it.
    pub(crate) pages: u64,
    /// Whether it finished a pass over every table; `None` if too little was
    /// free to compact.
    pub(crate) passed: Option<bool>,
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
struct Unfinished<'a>(Option<&'a Inner>);

impl<'a> Unfinished<'a> {
    const fn new(db: &'a Inner) -> Self {
        Self(Some(db))
    }

    fn finish<T>(mut self, result: Result<T>) -> Result<T> {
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
/// Returns whether compaction finished a pass, or `None` if it wasn't due.
///
/// It isn't while the last commit isn't durable: what's moved off stays
/// reserved until then, so moving more only grows the file. Commits that share
/// syncs rarely find it durable, so this sees to that first.
fn write_commit(db: &Inner, st: &mut TxState, nodes: usize) -> Result<Option<bool>> {
    let pager = &db.pager;
    let txn = st.file_ref()?.ws.txn;
    let sealer = pager.sealer(txn)?;
    let (mut writes, mut written) = (Vec::new(), Vec::new());
    let immediate = db.options.durability == Durability::Immediate;
    let mut tail = compact::tail(st, slack_pages(pager));
    if tail.is_some() && !lock(&db.slots).settled() {
        if immediate {
            let (epoch, last) = st.file_ref()?.base()?;
            db.make_durable(epoch, last)?;
            db.trim();
        } else {
            tail = None;
        }
    }
    let passed = tail
        .map(|above| compact::step(pager, st, above, nodes))
        .transpose()?;

    let TxState { file, tables, .. } = st;
    let st = file.as_mut().ok_or(Error::Poisoned)?;
    for table in tables.iter_mut().filter(|t| t.changed && !t.deleted) {
        if let Some(root) = table.meta.root {
            table.meta.root = Some(btree::flush(
                pager,
                &sealer,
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
            &mut |_, _| Ok(()),
        )?;
    }
    let catalog = st
        .catalog
        .map(|root| btree::flush(pager, &sealer, &mut st.ws, root, &mut writes, &mut written))
        .transpose()?;

    let state = st.state.as_mut().ok_or(Error::Poisoned)?;
    let in_tail = tail.is_some_and(|above| state.freelist_pages.iter().any(|&p| p >= above));
    let mut alloc = st.ws.alloc();
    let (freelist, freelist_pages) = store::store(
        pager,
        &mut alloc,
        &sealer,
        (state.stored_freelist(), &state.freelist_pages),
        in_tail,
        &mut writes,
    )?;
    let next_page = alloc.next_page();
    drop(alloc);

    let (durable_txn, slot) = lock(&db.slots).next();
    let meta = Meta {
        txn,
        durable_txn,
        next_page,
        catalog,
        freelist,
    };
    if !immediate {
        writes.extend(pager.meta_writes(meta, slot)?);
    }
    pager.write(writes)?;

    for (ptr, node) in written {
        pager.cache(&ptr, node);
    }
    state.meta = meta;
    state.freelist_pages = freelist_pages;
    lock(&db.slots).wrote(meta);
    if !immediate {
        db.publish(meta);
    }
    Ok(passed)
}
