//! Leases for blobs written outside the write transaction.
//!
//! A lease is never logged as taken. Below the end of the file it stays a free
//! extent of its own on disk, and past the end it isn't on disk at all, so a
//! crash frees it either way. Memory keeps it out of `free`, so nothing else is
//! allocated there. When the file grows over a lease, the log adds it as a free
//! extent, and the meta's `next_page` then covers it.
//!
//! Rollback undoes only the transaction's changes, so leases can't depend on
//! them. Leases come out of `free`, and go back into it, only while the
//! transaction hasn't changed anything (its log is still at its base). The log
//! keeps those changes through a rollback, and they persist with the next
//! commit. Mid-transaction, leases come from past the end, and releases wait
//! until the transaction ends. Attaching a lease is a change of the
//! transaction, and is undone with it.

use std::mem;

use super::{Allocator, Change};
use crate::{Error, Result, num::add};

impl Allocator {
    /// Leases `pages` for a blob being staged, starting at `after` if that's
    /// free, so the blob's extents stay contiguous.
    pub(crate) fn stage(&mut self, pages: u64, after: Option<u64>) -> Result<u64> {
        self.settle()?;
        let floor = self.next_page.max(self.log_base);
        if let Some(at) = after {
            let end = add(at, pages)?;
            if at >= floor && !self.staged_overlaps(at, end) {
                self.staged.insert(at, pages);
                return Ok(at);
            }
            if self.at_base()
                && let Some((&s, &len)) = self.free.range(..=at).next_back()
                && add(s, len)? >= end
            {
                self.carve(s, len, at, pages)?;
                return Ok(at);
            }
        }
        if self.at_base() {
            let fits = self.by_len.range((pages, 0)..).copied();
            if let Some((len, s)) = fits.min_by_key(|&(_, start)| start) {
                self.carve(s, len, s, pages)?;
                return Ok(s);
            }
        }
        let start = floor.max(self.staged_end());
        self.staged.insert(start, pages);
        Ok(start)
    }

    /// Ends the lease at `start`, now or once the transaction ends.
    pub(crate) fn unstage(&mut self, start: u64) -> Result<()> {
        let Some(&pages) = self.staged.get(&start) else {
            return Ok(());
        };
        let past_end = start >= self.next_page.max(self.log_base);
        if !past_end && !self.at_base() {
            if !self.deferred.contains(&start) {
                self.deferred.push(start);
            }
            return Ok(());
        }
        self.staged.remove(&start);
        if past_end {
            return Ok(());
        }
        self.give_back(start, pages)
    }

    /// Takes the first `used` pages of the lease at `start` into use, as a
    /// change of the transaction. The rest of the lease ends.
    pub(crate) fn attach(&mut self, start: u64, used: u64) -> Result<()> {
        let pages = self
            .staged
            .get(&start)
            .copied()
            .filter(|&pages| (1..=pages).contains(&used))
            .ok_or(Error::Corruption("attached an unknown blob lease"))?;
        self.staged.remove(&start);
        let spare = pages.saturating_sub(used);
        let kept = start < self.next_page && spare > 0;
        if start < self.next_page {
            self.record(Change::Staged { start, len: None });
            if kept {
                let rest = add(start, used)?;
                self.record(Change::Staged {
                    start: rest,
                    len: Some(spare),
                });
                self.staged.insert(rest, spare);
                self.deferred.push(rest);
            }
        } else {
            self.grow_to(start)?;
            self.next_page = add(start, used)?;
        }
        self.record(Change::Attach {
            start,
            pages,
            used,
            kept,
        });
        Ok(())
    }

    /// The page past the last lease: a trim must leave the file at least this
    /// long.
    pub(crate) fn staged_end(&self) -> u64 {
        self.staged
            .last_key_value()
            .map_or(0, |(&s, &len)| s.saturating_add(len))
    }

    /// Leases below the end of the file, each a free extent on disk.
    pub(super) fn staged_on_disk(&self) -> impl Iterator<Item = (u64, u64)> {
        self.staged
            .range(..self.next_page)
            .map(|(&s, &len)| (s, len))
    }

    pub(super) fn staged_overlaps(&self, start: u64, end: u64) -> bool {
        self.staged
            .range(..end)
            .next_back()
            .is_some_and(|(&s, &len)| s.saturating_add(len) > start)
    }

    /// Where `pages` fit at the end of the file, which grows past any leases
    /// in the way.
    pub(super) fn tail_room(&mut self, pages: u64) -> Result<u64> {
        loop {
            let end = add(self.next_page, pages)?;
            let Some((&s, &len)) = self.staged.range(self.next_page..end).next() else {
                return Ok(self.next_page);
            };
            self.grow_to(add(s, len)?)?;
        }
    }

    /// Cuts the end of the file back to `start`, and on past the unused
    /// extents that end where it does, so none is left touching it.
    pub(super) fn cut_to(&mut self, start: u64) {
        self.next_page = start;
        loop {
            let end = self.next_page;
            let ends_here =
                move |(&s, &len): (&u64, &u64)| (s.saturating_add(len) == end).then_some(s);
            if let Some(s) = self
                .staged
                .range(..self.next_page)
                .next_back()
                .and_then(ends_here)
            {
                self.record(Change::Staged {
                    start: s,
                    len: None,
                });
                self.next_page = s;
            } else if let Some(s) = self
                .free
                .range(..self.next_page)
                .next_back()
                .and_then(ends_here)
            {
                self.set_free(s, None);
                self.next_page = s;
            } else {
                return;
            }
        }
    }

    /// Makes what the log holds so far outlive a rollback.
    pub(super) const fn mark_base(&mut self) {
        self.base = self.log.len();
        self.base_len = self.log_len;
    }

    /// Ends the leases whose release waited, once nothing stops them.
    pub(super) fn settle(&mut self) -> Result<()> {
        if !self.at_base() {
            return Ok(());
        }
        for start in mem::take(&mut self.deferred) {
            self.unstage(start)?;
        }
        Ok(())
    }

    /// After a rollback, ends the leases its attaches took: those below the
    /// end of the file are free extents on disk again.
    pub(super) fn detach(&mut self, leases: Vec<(u64, u64)>) -> Result<()> {
        for (start, pages) in leases {
            if start < self.next_page {
                self.give_back(start, pages)?;
            }
        }
        self.settle()
    }

    const fn at_base(&self) -> bool {
        self.log.len() == self.base
    }

    /// Leases `at..at + pages` out of the free extent at `s`. The splits are
    /// logged, as disk must hold the lease as an extent of its own, but taking
    /// it isn't.
    fn carve(&mut self, s: u64, len: u64, at: u64, pages: u64) -> Result<()> {
        let (end, extent_end) = (add(at, pages)?, add(s, len)?);
        if at > s {
            self.set_free(s, Some(at.saturating_sub(s)));
        }
        if (at, end) != (s, extent_end) {
            self.set_free(at, Some(pages));
        }
        if extent_end > end {
            self.set_free(end, Some(extent_end.saturating_sub(end)));
        }
        self.apply_free(at, None);
        self.staged.insert(at, pages);
        self.mark_base();
        Ok(())
    }

    /// Returns a lease that's a free extent on disk to `free`, merged with its
    /// neighbours.
    fn give_back(&mut self, start: u64, pages: u64) -> Result<()> {
        self.apply_free(start, Some(pages));
        let end = add(start, pages)?;
        let (mut first, mut last) = (start, end);
        if let Some((&s, &len)) = self.free.range(..start).next_back()
            && add(s, len)? == start
        {
            self.set_free(s, None);
            first = s;
        }
        if let Some(&len) = self.free.get(&end) {
            self.set_free(end, None);
            last = add(end, len)?;
        }
        if (first, last) != (start, end) {
            self.set_free(start, None);
            self.set_free(first, Some(last.saturating_sub(first)));
        }
        self.mark_base();
        Ok(())
    }

    /// Moves the end of the file up to `to`. Leases on the way become free
    /// extents on disk, and the pages between them free extents.
    fn grow_to(&mut self, to: u64) -> Result<()> {
        while self.next_page < to {
            let lease = self
                .staged
                .range(self.next_page..to)
                .next()
                .map(|(&s, &len)| (s, len));
            let gap_end = lease.map_or(to, |(s, _)| s);
            if gap_end > self.next_page {
                self.set_free(self.next_page, Some(gap_end.saturating_sub(self.next_page)));
            }
            self.next_page = gap_end;
            if let Some((start, len)) = lease {
                self.record(Change::Staged {
                    start,
                    len: Some(len),
                });
                self.next_page = add(start, len)?;
            }
        }
        Ok(())
    }
}
