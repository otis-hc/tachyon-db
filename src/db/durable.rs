//! Making commits durable, many with one sync.
//!
//! Under [`Durability::Immediate`] a commit writes its pages while it holds the
//! writer, then hands that on and waits here. One of those waiting writes the
//! newest commit's meta and syncs, which covers every commit before it, and
//! the commits that finish meanwhile share the next sync.
//!
//! A meta is written only between syncs. The slot a sync is making durable
//! would otherwise be overwritten by a commit whose pages may not be on the
//! disk yet, and a crash would fall back past a commit that had returned.
//!
//! Waiting never depends on the writer, which another thread may hold for as
//! long as it likes.

use std::{io, mem, sync::PoisonError};

use super::Inner;
use crate::{
    Durability, Result,
    num::{lock, try_lock},
    pager::{Meta, Pager, meta::meta_pages},
};

/// Tail a trim leaves alone: the next commits would likely regrow it, and on
/// most file systems an fsync that sees the size change costs a journal commit.
pub(crate) const TRIM_SLACK: u64 = 1 << 20;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Sync {
    Idle,
    Running,
    /// What reached the disk past `durable` is for a recovery to find out.
    Failed,
}

/// What the two meta slots hold, and the newest commit on its way to one.
pub(crate) struct Slots {
    /// The commit each recovery from a failed sync went back to. Later ones
    /// take the numbers of those it lost, so a commit is known by how many
    /// such recoveries came before it, its epoch, as well.
    kept: Vec<u64>,
    sync: Sync,
    /// The last commit written. Its meta isn't, until a sync is due, under
    /// [`Durability::Immediate`].
    newest: Meta,
    durable: Meta,
    /// Slot holding `durable`; commits write the other one.
    durable_slot: bool,
    /// Oldest commit either slot may still hold on disk. Pages freed after it
    /// stay reserved, or a fallback to that slot would find them overwritten.
    oldest_txn: u64,
    /// Pages either slot reaches, which a trim must keep.
    reach: u64,
}

impl Slots {
    pub(super) fn new(durable: Meta, durable_slot: bool, fallback: Meta) -> Self {
        Self {
            kept: Vec::new(),
            sync: Sync::Idle,
            newest: durable,
            durable,
            durable_slot,
            oldest_txn: fallback.txn,
            reach: durable.next_page.max(fallback.next_page),
        }
    }

    pub(crate) const fn oldest_txn(&self) -> u64 {
        self.oldest_txn
    }

    pub(crate) const fn synced_txn(&self) -> u64 {
        self.durable.txn
    }

    /// Whether the last commit is durable.
    pub(crate) const fn settled(&self) -> bool {
        self.newest.txn == self.durable.txn
    }

    /// The last durable commit, and the slot the next meta goes to.
    pub(crate) const fn next(&self) -> (u64, bool) {
        (self.durable.txn, !self.durable_slot)
    }

    /// Takes note of a commit whose pages are written.
    pub(crate) const fn wrote(&mut self, meta: Meta) {
        self.newest = meta;
    }

    /// Whether commit `txn` of `epoch` is durable.
    fn is_durable(&self, epoch: usize, txn: u64) -> Result<bool> {
        let ended = self.kept.get(epoch);
        if txn <= *ended.unwrap_or(&self.durable.txn) {
            return Ok(true);
        }
        if ended.is_some() || self.sync == Sync::Failed {
            return Err(io::Error::other("the sync this commit was part of failed").into());
        }
        Ok(false)
    }

    /// Records that `meta`, in the slot commits write, has reached the disk.
    fn advance(&mut self, meta: Meta) {
        // The old durable slot becomes the fallback, as synced as the other.
        self.oldest_txn = self.durable.txn;
        self.reach = meta.next_page.max(self.durable.next_page);
        self.durable = meta;
        self.durable_slot = !self.durable_slot;
        self.sync = Sync::Idle;
    }

    /// Takes over what a recovery settled, returning its epoch.
    pub(super) fn replace(&mut self, mut recovered: Self) -> usize {
        recovered.kept = mem::take(&mut self.kept);
        if self.sync == Sync::Failed {
            recovered.kept.push(recovered.durable.txn);
        }
        *self = recovered;
        self.kept.len()
    }

    /// Tells the next open that the last commit is whole, so it has nothing to
    /// check. The commit's own slot takes this, one copy per sync, so a crash
    /// always leaves a copy to open from and the older slot stays a fallback.
    pub(super) fn close(&self, pager: &Pager) -> Result<()> {
        let (last, slot) = if self.settled() {
            (self.durable, self.durable_slot)
        } else {
            (self.newest, !self.durable_slot)
        };
        let meta = Meta {
            durable_txn: last.txn,
            ..last
        };
        if meta == last {
            return Ok(());
        }
        if !self.settled() {
            pager.sync()?;
        }
        for page in meta_pages(slot) {
            pager.write(vec![pager.meta_write(meta, page)?])?;
            pager.sync()?;
        }
        Ok(())
    }
}

/// The sync this thread runs for everyone. Dropped before it's `done`, by an
/// error or a panic, it has failed: after a failed fsync the kernel may have
/// dropped dirty pages.
struct Syncing<'a> {
    db: &'a Inner,
    done: Option<Meta>,
}

impl Drop for Syncing<'_> {
    fn drop(&mut self) {
        let mut slots = lock(&self.db.slots);
        if let Some(meta) = self.done {
            slots.advance(meta);
        } else {
            slots.sync = Sync::Failed;
            self.db.poison();
        }
        drop(slots);
        self.db.synced.notify_all();
    }
}

impl Inner {
    /// Returns once commit `txn` of `epoch` is durable, syncing for every
    /// commit written by then unless another thread's sync covers it.
    pub(crate) fn make_durable(&self, epoch: usize, txn: u64) -> Result<()> {
        let mut slots = lock(&self.slots);
        while !slots.is_durable(epoch, txn)? {
            if slots.sync == Sync::Idle {
                slots.sync = Sync::Running;
                let (meta, slot) = (slots.newest, !slots.durable_slot);
                drop(slots);
                return self.sync_up_to(meta, slot);
            }
            slots = self
                .synced
                .wait(slots)
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(slots);
        Ok(())
    }

    fn sync_up_to(&self, meta: Meta, slot: bool) -> Result<()> {
        let mut syncing = Syncing {
            db: self,
            done: None,
        };
        // Otherwise the commit wrote its meta and was published itself.
        let immediate = self.options.durability == Durability::Immediate;
        if immediate {
            self.pager.write(self.pager.meta_writes(meta, slot)?)?;
        }
        self.pager.sync()?;
        if immediate {
            self.publish(meta);
        }
        syncing.done = Some(meta);
        Ok(())
    }

    /// Cuts the unused end off the file. Only for whoever holds the writer,
    /// and while the last commit is durable: another's pages may lie past it.
    pub(crate) fn trim(&self) {
        let alloc = lock(&self.alloc);
        let keep = lock(&self.slots).reach.max(alloc.next_page());
        self.pager.trim(keep.max(alloc.staged_end()), TRIM_SLACK);
    }

    /// As [`trim`](Self::trim), unless a transaction is active, whose commit
    /// will see to it. Never waits, as another thread may be recovering.
    pub(crate) fn trim_if_idle(&self) {
        if let Some(writer) = try_lock(&self.writer)
            && writer.is_some()
            && !self.is_poisoned()
            && lock(&self.slots).settled()
        {
            self.trim();
        }
    }

    /// Syncs the commits written before the one that failed, which are sound,
    /// so recovering doesn't cost them. Under [`Durability::Eventual`] the
    /// failed one may have written over their meta, and nobody waits for them.
    pub(super) fn rescue_waiting(&self) {
        let (epoch, newest) = {
            let slots = lock(&self.slots);
            (slots.kept.len(), slots.newest.txn)
        };
        if self.options.durability == Durability::Immediate {
            drop(self.make_durable(epoch, newest));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A commit whose thread looks only after a later sync failed and was
    /// recovered from still learns whether it's durable.
    #[test]
    fn a_late_waiter_learns_what_became_of_its_commit() {
        let commit = |txn| Meta {
            txn,
            ..Meta::empty()
        };
        let last = rand::random_range(1..1000);
        let mut slots = Slots::new(commit(last), false, commit(last - 1));
        slots.wrote(commit(last + 1));
        slots.sync = Sync::Failed;
        assert!(slots.is_durable(0, last).unwrap());
        assert!(slots.is_durable(0, last + 1).is_err());

        let epoch = slots.replace(Slots::new(commit(last), false, commit(last - 1)));
        // Takes the number of the lost one.
        slots.wrote(commit(last + 1));
        assert!(!slots.is_durable(epoch, last + 1).unwrap());
        slots.advance(commit(last + 1));
        assert!(slots.is_durable(epoch, last + 1).unwrap());
        assert!(slots.is_durable(0, last).unwrap());
        assert!(slots.is_durable(0, last + 1).is_err());
    }
}
