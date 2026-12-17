//! Page allocation.
//!
//! The allocator tracks coalesced free extents, plus pending extents: those
//! freed by recent transactions, which readers or the last durable state may
//! still need.
//!
//! Every change is logged, which lets a transaction undo its changes on abort
//! and lets a commit persist only those changes (see [`store`]). The log is
//! also the on-disk encoding, as a snapshot is simply the log that rebuilds the
//! current state from empty:
//!
//! ```text
//! 0 start u64 len u64          free extent set
//! 1 start u64                  free extent removed
//! 2 txn u64 start u64 len u64  extent freed by txn, pending
//! 3 txn u64                    pending extents up to txn reclaimed
//! ```
//!
//! Blob stagers lease pages outside the log; see [`stage`].

mod stage;
pub(crate) mod store;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use crate::{
    Error, Result,
    bytes::{Put, Reader},
    num::add,
    pager::meta::FIRST_DATA_PAGE,
};

const SET: u8 = 0;
const DEL: u8 = 1;
const PENDING: u8 = 2;
const RECLAIM: u8 = 3;
const SET_LEN: usize = 17;
const DEL_LEN: usize = 9;
const PENDING_LEN: usize = 25;
const RECLAIM_LEN: usize = 9;

const fn double_free() -> Error {
    Error::Corruption("page freed twice")
}

const fn outside() -> Error {
    Error::Corruption("freed pages outside the file")
}

/// The allocator, shared by the write transaction and blob stagers.
pub(crate) type Shared = Arc<Mutex<Allocator>>;

#[derive(Debug)]
enum Change {
    /// The free extent at `start` changed length; `None` is absent.
    Free {
        start: u64,
        old: Option<u64>,
        new: Option<u64>,
    },
    Pending {
        txn: u64,
        start: u64,
        pages: u64,
    },
    /// Pending extents up to `upto` were taken and freed.
    Reclaim {
        upto: u64,
        taken: BTreeMap<u64, Vec<(u64, u64)>>,
    },
    /// A staged lease became (`Some`) or stopped being (`None`) a free extent
    /// on disk, staying out of `free` either way.
    Staged {
        start: u64,
        len: Option<u64>,
    },
    /// A staged lease was attached, `used` pages of it; its spare stayed
    /// staged if `kept`. Nothing on disk.
    Attach {
        start: u64,
        pages: u64,
        used: u64,
        kept: bool,
    },
}

impl Change {
    const fn encoded_len(&self) -> usize {
        match self {
            Self::Free { new: Some(_), .. } | Self::Staged { len: Some(_), .. } => SET_LEN,
            Self::Free { new: None, .. } | Self::Staged { len: None, .. } => DEL_LEN,
            Self::Pending { .. } => PENDING_LEN,
            Self::Reclaim { .. } => RECLAIM_LEN,
            Self::Attach { .. } => 0,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        match *self {
            Self::Free {
                start, new: len, ..
            }
            | Self::Staged { start, len } => {
                if let Some(len) = len {
                    out.put_u8(SET);
                    out.put_u64(start);
                    out.put_u64(len);
                } else {
                    out.put_u8(DEL);
                    out.put_u64(start);
                }
            }
            Self::Attach { .. } => {}
            Self::Pending { txn, start, pages } => {
                out.put_u8(PENDING);
                out.put_u64(txn);
                out.put_u64(start);
                out.put_u64(pages);
            }
            Self::Reclaim { upto, .. } => {
                out.put_u8(RECLAIM);
                out.put_u64(upto);
            }
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct Allocator {
    /// Start page to length.
    free: BTreeMap<u64, u64>,
    /// `(length, start)` of every free extent, for fitting allocations.
    by_len: BTreeSet<(u64, u64)>,
    /// Pages in `free`.
    free_pages: u64,
    /// Freeing transaction to the extents it freed.
    pending: BTreeMap<u64, Vec<(u64, u64)>>,
    next_page: u64,
    /// Changes since the last [`clear_log`](Self::clear_log).
    log: Vec<Change>,
    /// Encoded size of `log`.
    log_len: usize,
    /// `next_page` when the log started.
    log_base: u64,
    /// Entries of `log` from before the transaction changed anything, which
    /// rollback keeps.
    base: usize,
    /// Encoded size of those.
    base_len: usize,
    /// Pages leased to blob stagers: start to length.
    staged: BTreeMap<u64, u64>,
    /// Leases released mid-transaction, to go back once it ends.
    deferred: Vec<u64>,
}

impl Allocator {
    pub(crate) const fn new(next_page: u64) -> Self {
        Self {
            free: BTreeMap::new(),
            by_len: BTreeSet::new(),
            free_pages: 0,
            pending: BTreeMap::new(),
            next_page,
            log: Vec::new(),
            log_len: 0,
            log_base: next_page,
            base: 0,
            base_len: 0,
            staged: BTreeMap::new(),
            deferred: Vec::new(),
        }
    }

    pub(crate) const fn next_page(&self) -> u64 {
        self.next_page
    }

    /// The lowest-addressed extent that fits, else extends the file. Taking
    /// the lowest moves live pages to the front as they're rewritten, so the
    /// end of the file empties and can be cut off.
    pub(crate) fn alloc(&mut self, pages: u64) -> Result<u64> {
        let lowest = if pages == 1 {
            self.free.iter().next().map(|(&start, &len)| (len, start))
        } else {
            let fits = self.by_len.range((pages, 0)..).copied();
            fits.min_by_key(|&(_, start)| start)
        };
        let Some((len, start)) = lowest else {
            return self.alloc_tail(pages);
        };
        self.set_free(start, None);
        if len > pages {
            self.set_free(add(start, pages)?, Some(len.saturating_sub(pages)));
        }
        Ok(start)
    }

    /// Takes up to `pages` from the lowest free extent, if it starts below
    /// `below`, without reaching past it. Returns where they start and how
    /// many there are.
    pub(crate) fn alloc_below(&mut self, pages: u64, below: u64) -> Result<Option<(u64, u64)>> {
        let Some((&start, &len)) = self.free.iter().next() else {
            return Ok(None);
        };
        let taken = len.min(pages).min(below.saturating_sub(start));
        if taken == 0 {
            return Ok(None);
        }
        self.set_free(start, None);
        if len > taken {
            self.set_free(add(start, taken)?, Some(len.saturating_sub(taken)));
        }
        Ok(Some((start, taken)))
    }

    /// Free pages below page `below`.
    pub(crate) fn free_below(&self, below: u64) -> u64 {
        self.free
            .range(..below)
            .map(|(&start, &len)| len.min(below.saturating_sub(start)))
            .fold(0, u64::saturating_add)
    }

    /// Extends the file, past any staged leases in the way.
    pub(crate) fn alloc_tail(&mut self, pages: u64) -> Result<u64> {
        let start = self.tail_room(pages)?;
        self.next_page = add(start, pages)?;
        Ok(start)
    }

    /// Allocates exactly `start..start + pages` if all of it is free.
    pub(crate) fn alloc_at(&mut self, start: u64, pages: u64) -> Result<bool> {
        let end = add(start, pages)?;
        if start == self.next_page {
            if self.staged.range(start..end).next().is_some() {
                return Ok(false);
            }
            self.next_page = end;
            return Ok(true);
        }
        let Some((&s, &len)) = self.free.range(..=start).next_back() else {
            return Ok(false);
        };
        let e = add(s, len)?;
        if end > e {
            return Ok(false);
        }
        self.set_free(s, None);
        if s < start {
            self.set_free(s, Some(start.saturating_sub(s)));
        }
        if end < e {
            self.set_free(end, Some(e.saturating_sub(end)));
        }
        Ok(true)
    }

    /// Frees pages no committed state references, for immediate reuse.
    pub(crate) fn free_now(&mut self, start: u64, pages: u64) -> Result<()> {
        let (mut start, mut end) = (start, add(start, pages)?);
        if pages == 0 || start < FIRST_DATA_PAGE || end > self.next_page {
            return Err(outside());
        }
        if self.staged_overlaps(start, end) {
            return Err(double_free());
        }
        if let Some((&s, &len)) = self.free.range(..=start).next_back() {
            let e = add(s, len)?;
            if e > start {
                return Err(double_free());
            }
            if e == start {
                self.set_free(s, None);
                start = s;
            }
        }
        if let Some((&s, &len)) = self.free.range(start..).next() {
            if s < end {
                return Err(double_free());
            }
            if s == end {
                self.set_free(s, None);
                end = add(s, len)?;
            }
        }
        if end == self.next_page {
            self.cut_to(start);
        } else {
            self.set_free(start, Some(end.saturating_sub(start)));
        }
        Ok(())
    }

    /// Frees pages that transaction `txn` stopped referencing; they stay
    /// reserved until [`reclaim`](Self::reclaim) passes `txn`.
    pub(crate) fn free_later(&mut self, txn: u64, start: u64, pages: u64) -> Result<()> {
        if pages == 0 || start < FIRST_DATA_PAGE || add(start, pages)? > self.next_page {
            return Err(outside());
        }
        self.pending.entry(txn).or_default().push((start, pages));
        self.record(Change::Pending { txn, start, pages });
        Ok(())
    }

    /// Makes pages freed by transactions up to `txn` reusable.
    pub(crate) fn reclaim(&mut self, txn: u64) -> Result<()> {
        let later = match txn.checked_add(1) {
            Some(next) => self.pending.split_off(&next),
            None => BTreeMap::new(),
        };
        let ready = std::mem::replace(&mut self.pending, later);
        if ready.is_empty() {
            return Ok(());
        }
        let result = ready
            .values()
            .flatten()
            .try_for_each(|&(start, pages)| self.free_now(start, pages));
        self.record(Change::Reclaim {
            upto: txn,
            taken: ready,
        });
        result
    }

    /// The page a one-page [`alloc`](Self::alloc) would take, if it's free.
    pub(crate) fn first_free(&self) -> Option<u64> {
        self.free.keys().next().copied()
    }

    /// Pages free for reuse now.
    pub(crate) const fn free_pages(&self) -> u64 {
        self.free_pages
    }

    /// Every extent not in use: free, staged and pending.
    pub(crate) fn unused(&self) -> impl Iterator<Item = (u64, u64)> {
        let pending = self.pending.values().flatten().copied();
        self.free
            .iter()
            .map(|(&s, &l)| (s, l))
            .chain(self.staged_on_disk())
            .chain(pending)
    }

    /// Undoes the transaction's changes since the last
    /// [`clear_log`](Self::clear_log), keeping those of blob stagers.
    pub(crate) fn rollback(&mut self) {
        let mut detached = Vec::new();
        while self.log.len() > self.base {
            let Some(change) = self.log.pop() else {
                break;
            };
            match change {
                Change::Free { start, old, .. } => drop(self.apply_free(start, old)),
                Change::Pending { txn, .. } => {
                    if let Some(extents) = self.pending.get_mut(&txn) {
                        extents.pop();
                        if extents.is_empty() {
                            self.pending.remove(&txn);
                        }
                    }
                }
                Change::Reclaim { taken, .. } => self.pending.extend(taken),
                Change::Staged { .. } => {}
                Change::Attach {
                    start,
                    pages,
                    used,
                    kept,
                } => {
                    if kept {
                        let spare = start.saturating_add(used);
                        self.staged.remove(&spare);
                        self.deferred.retain(|&s| s != spare);
                    }
                    detached.push((start, pages));
                }
            }
        }
        self.log_len = self.base_len;
        self.next_page = self.log_base;
        // Best effort: what fails stays out of use until the database reopens.
        drop(self.detach(detached));
    }

    /// Encoded size of the changes since the last [`clear_log`](Self::clear_log).
    pub(crate) const fn log_len(&self) -> usize {
        self.log_len
    }

    pub(crate) fn encode_log(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.log_len);
        for change in &self.log {
            change.encode(&mut out);
        }
        out
    }

    /// Makes the current state the base that [`rollback`](Self::rollback)
    /// returns to.
    pub(crate) fn clear_log(&mut self) {
        self.log.clear();
        self.log_len = 0;
        self.log_base = self.next_page;
        self.mark_base();
        // Best effort, as in `rollback`.
        drop(self.settle());
    }

    /// Encoded size of [`encode_snapshot`](Self::encode_snapshot).
    pub(crate) fn snapshot_len(&self) -> usize {
        let pending: usize = self.pending.values().map(Vec::len).sum();
        let extents = self
            .free
            .len()
            .saturating_add(self.staged_on_disk().count());
        SET_LEN
            .saturating_mul(extents)
            .saturating_add(PENDING_LEN.saturating_mul(pending))
    }

    /// The log that rebuilds the current state from empty.
    pub(crate) fn encode_snapshot(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.snapshot_len());
        let free = self.free.iter().map(|(&s, &l)| (s, l));
        for (start, len) in free.chain(self.staged_on_disk()) {
            Change::Free {
                start,
                old: None,
                new: Some(len),
            }
            .encode(&mut out);
        }
        for (&txn, extents) in &self.pending {
            for &(start, pages) in extents {
                Change::Pending { txn, start, pages }.encode(&mut out);
            }
        }
        out
    }

    /// Frees every data page below `next_page` that `used` leaves out: at
    /// once if `held` leaves it out too, else pending at `txn`, as older
    /// states still reach it.
    pub(crate) fn rebuild(
        next_page: u64,
        used: &[(u64, u64)],
        held: &[(u64, u64)],
        txn: u64,
    ) -> Result<Self> {
        let now = gaps(next_page, used.iter().chain(held))?;
        let later = gaps(next_page, used.iter().chain(&now))?;
        let mut alloc = Self::new(next_page);
        for &(start, pages) in &later {
            alloc.free_later(txn, start, pages)?;
        }
        for &(start, pages) in &now {
            alloc.free_now(start, pages)?;
        }
        alloc.clear_log();
        Ok(alloc)
    }

    /// Replays a snapshot and the logs after it, then checks the result.
    pub(crate) fn decode(bytes: &[u8], next_page: u64) -> Result<Self> {
        let mut alloc = Self::new(next_page);
        let mut r = Reader::new(bytes);
        while !r.is_empty() {
            match r.u8()? {
                SET => {
                    let (start, len) = (r.u64()?, r.u64()?);
                    alloc.apply_free(start, Some(len));
                }
                DEL => {
                    alloc
                        .apply_free(r.u64()?, None)
                        .ok_or(Error::Corruption("free-list log removes a missing extent"))?;
                }
                PENDING => {
                    let (txn, start, pages) = (r.u64()?, r.u64()?, r.u64()?);
                    alloc.pending.entry(txn).or_default().push((start, pages));
                }
                RECLAIM => {
                    alloc.pending = match r.u64()?.checked_add(1) {
                        Some(next) => alloc.pending.split_off(&next),
                        None => BTreeMap::new(),
                    };
                }
                _ => return Err(Error::Corruption("bad free-list record")),
            }
        }
        alloc.validate()?;
        Ok(alloc)
    }

    /// Unused extents lie within the data pages without overlapping, and
    /// no free extent touches the end of the file.
    fn validate(&self) -> Result<()> {
        let mut extents: Vec<(u64, u64)> = self.unused().collect();
        extents.sort_unstable();
        let mut end = FIRST_DATA_PAGE;
        for (start, pages) in extents {
            if pages == 0 || start < end {
                return Err(Error::Corruption("free-list extents overlap"));
            }
            end = add(start, pages)?;
        }
        if end > self.next_page {
            return Err(outside());
        }
        if let Some((&start, &len)) = self.free.last_key_value()
            && add(start, len)? == self.next_page
        {
            return Err(Error::Corruption("free extent at the end of the file"));
        }
        Ok(())
    }

    fn set_free(&mut self, start: u64, len: Option<u64>) {
        let old = self.apply_free(start, len);
        self.record(Change::Free {
            start,
            old,
            new: len,
        });
    }

    fn apply_free(&mut self, start: u64, len: Option<u64>) -> Option<u64> {
        let old = match len {
            Some(len) => self.free.insert(start, len),
            None => self.free.remove(&start),
        };
        if let Some(old) = old {
            self.by_len.remove(&(old, start));
            self.free_pages = self.free_pages.saturating_sub(old);
        }
        if let Some(len) = len {
            self.by_len.insert((len, start));
            self.free_pages = self.free_pages.saturating_add(len);
        }
        old
    }

    fn record(&mut self, change: Change) {
        self.log_len = self.log_len.saturating_add(change.encoded_len());
        self.log.push(change);
    }
}

/// The `(start, pages)` runs of data pages below `next_page` that no extent
/// of `used`, which may overlap, covers.
fn gaps<'a>(next_page: u64, used: impl Iterator<Item = &'a (u64, u64)>) -> Result<Vec<(u64, u64)>> {
    let mut used: Vec<_> = used.copied().collect();
    used.sort_unstable();
    let (mut gaps, mut gap) = (Vec::new(), FIRST_DATA_PAGE);
    for (start, pages) in used.into_iter().chain([(next_page, 0)]) {
        let end = start.min(next_page);
        if end > gap {
            gaps.push((gap, end.saturating_sub(gap)));
        }
        gap = gap.max(add(start, pages)?);
    }
    Ok(gaps)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::num::to_u64;

    type State = (BTreeMap<u64, u64>, BTreeMap<u64, Vec<(u64, u64)>>, u64);

    fn state(alloc: &Allocator) -> State {
        let by_len: BTreeSet<_> = alloc.free.iter().map(|(&s, &l)| (l, s)).collect();
        assert_eq!(alloc.by_len, by_len);
        assert_eq!(alloc.free_pages, alloc.free.values().sum());
        (alloc.free.clone(), alloc.pending.clone(), alloc.next_page)
    }

    /// The state as persisted: leases on disk are free extents of their own.
    fn on_disk(alloc: &Allocator) -> State {
        let (mut free, pending, next) = state(alloc);
        free.extend(alloc.staged_on_disk());
        (free, pending, next)
    }

    /// Checks that `persisted` plus the pending log rebuild what's on disk, and
    /// that exactly the pages not `used` are listed unused or lie past the end.
    fn check(alloc: &Allocator, persisted: &[u8], used: &[bool]) {
        let mut all = persisted.to_vec();
        all.extend(alloc.encode_log());
        let rebuilt = Allocator::decode(&all, alloc.next_page()).unwrap();
        assert_eq!(state(&rebuilt), on_disk(alloc));
        let mut unused = vec![false; used.len()];
        for (start, len) in alloc.unused() {
            for p in start..start + len {
                let p = usize::try_from(p).unwrap();
                assert!(!unused[p], "page {p} listed twice");
                unused[p] = true;
            }
        }
        let tail = usize::try_from(alloc.next_page()).unwrap();
        for (p, &used) in used.iter().enumerate() {
            assert_eq!(unused[p] || p >= tail, !used, "page {p}");
        }
    }

    /// A rebuild frees what no state reaches at once, and what only older
    /// states reach once `txn` is reclaimed.
    #[test]
    fn rebuild_holds_what_older_states_reach() {
        let next = FIRST_DATA_PAGE + 200;
        let runs = || -> Vec<(u64, u64)> {
            (0..12)
                .map(|_| {
                    let start = rand::random_range(FIRST_DATA_PAGE..next);
                    (start, rand::random_range(1..=(next - start).min(9)))
                })
                .collect()
        };
        let (used, held, txn) = (runs(), runs(), rand::random_range(1..u64::MAX));
        let covers =
            |runs: &[(u64, u64)], p: u64| runs.iter().any(|&(s, n)| (s..s + n).contains(&p));
        let mut alloc = Allocator::rebuild(next, &used, &held, txn).unwrap();
        for p in FIRST_DATA_PAGE..next {
            let free = alloc
                .free
                .range(..=p)
                .next_back()
                .is_some_and(|(&s, &n)| p < s + n);
            let unused = free || p >= alloc.next_page();
            assert_eq!(unused, !covers(&used, p) && !covers(&held, p), "page {p}");
        }
        alloc.reclaim(txn).unwrap();
        let mut unused = vec![false; usize::try_from(next).unwrap()];
        for (start, len) in alloc.unused() {
            for p in start..start + len {
                unused[usize::try_from(p).unwrap()] = true;
            }
        }
        for p in FIRST_DATA_PAGE..next {
            let gone = unused[usize::try_from(p).unwrap()] || p >= alloc.next_page();
            assert_eq!(gone, !covers(&used, p), "page {p}");
        }
    }

    /// Random operations against a per-page model, staging included. Along the
    /// way, the persisted snapshot plus logs must rebuild the state as it is on
    /// disk, and a rollback must return to the last persisted one, but for
    /// leases, which outlive it.
    #[test]
    fn matches_page_model() {
        #[derive(Clone, Copy, PartialEq, Debug)]
        enum Page {
            Used,
            Pending(u64),
            Free,
            Staged,
        }
        /// Marks pages as `to`, after checking they were `from`.
        fn mark(model: &mut Vec<Page>, start: u64, pages: u64, to: Page, from: Option<Page>) {
            for p in start..start + pages {
                let p = usize::try_from(p).unwrap();
                if p >= model.len() {
                    model.resize(p + 1, Page::Free);
                }
                if let Some(from) = from {
                    assert_eq!(model[p], from, "page {p} taken twice");
                }
                model[p] = to;
            }
        }
        let first = usize::try_from(FIRST_DATA_PAGE).unwrap();
        let mut alloc = Allocator::new(FIRST_DATA_PAGE);
        let mut model = vec![Page::Used; first];
        let (mut persisted, mut committed) = (Vec::new(), model.clone());
        let mut leases: Vec<(u64, u64)> = Vec::new();
        let steps = 4000;
        for txn in 1..steps {
            let lease = rand::random_range(0..leases.len().max(1));
            match rand::random_range(0..16) {
                0..4 => {
                    let n = rand::random_range(1..8);
                    let start = alloc.alloc(n).unwrap();
                    mark(&mut model, start, n, Page::Used, Some(Page::Free));
                }
                4..8 => {
                    let used: Vec<usize> = (first..model.len())
                        .filter(|&p| model[p] == Page::Used)
                        .collect();
                    if let Some(&p) = used.get(rand::random_range(0..used.len().max(1))) {
                        if rand::random_bool(0.5) {
                            alloc.free_now(to_u64(p), 1).unwrap();
                            model[p] = Page::Free;
                        } else {
                            alloc.free_later(txn, to_u64(p), 1).unwrap();
                            model[p] = Page::Pending(txn);
                        }
                    }
                }
                8 => {
                    let upto = txn - rand::random_range(0..20).min(txn);
                    alloc.reclaim(upto).unwrap();
                    for page in &mut model {
                        if matches!(*page, Page::Pending(t) if t <= upto) {
                            *page = Page::Free;
                        }
                    }
                }
                9 => {
                    alloc.rollback();
                    model.clone_from(&committed);
                }
                10 | 11 => {
                    let n = rand::random_range(1..64);
                    let after = leases.last().filter(|_| rand::random_bool(0.5));
                    let start = alloc.stage(n, after.map(|&(s, len)| s + len)).unwrap();
                    mark(&mut model, start, n, Page::Staged, Some(Page::Free));
                    mark(&mut committed, start, n, Page::Staged, None);
                    leases.push((start, n));
                }
                12 if !leases.is_empty() => {
                    let (start, n) = leases.swap_remove(lease);
                    alloc.unstage(start).unwrap();
                    mark(&mut model, start, n, Page::Free, None);
                    mark(&mut committed, start, n, Page::Free, None);
                }
                13 if !leases.is_empty() => {
                    let (start, n) = leases.swap_remove(lease);
                    let used = rand::random_range(1..=n);
                    alloc.attach(start, used).unwrap();
                    mark(&mut model, start, n, Page::Free, None);
                    mark(&mut model, start, used, Page::Used, None);
                    mark(&mut committed, start, n, Page::Free, None);
                }
                _ => {
                    if rand::random_bool(0.3) {
                        persisted = alloc.encode_snapshot();
                    } else {
                        assert_eq!(alloc.encode_log().len(), alloc.log_len());
                        persisted.extend(alloc.encode_log());
                    }
                    alloc.clear_log();
                    committed.clone_from(&model);
                }
            }
            let used: Vec<_> = model.iter().map(|&page| page == Page::Used).collect();
            check(&alloc, &persisted, &used);
        }
    }
}
