//! Page allocation: coalesced free extents, plus extents freed by recent
//! transactions that readers or the last durable state may still need.

pub(crate) mod store;

use std::collections::BTreeMap;

use crate::{
    Error, Result,
    bytes::{Put, Reader},
    num::{add, overflow, to_u64},
};

const fn double_free() -> Error {
    Error::Corruption("page freed twice")
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Allocator {
    /// Start page to length.
    free: BTreeMap<u64, u64>,
    /// Freeing transaction to the extents it freed.
    pending: BTreeMap<u64, Vec<(u64, u64)>>,
    next_page: u64,
}

impl Allocator {
    pub(crate) const fn new(next_page: u64) -> Self {
        Self {
            free: BTreeMap::new(),
            pending: BTreeMap::new(),
            next_page,
        }
    }

    pub(crate) const fn next_page(&self) -> u64 {
        self.next_page
    }

    /// First fit, else extends the file.
    pub(crate) fn alloc(&mut self, pages: u64) -> Result<u64> {
        let found = self
            .free
            .iter()
            .find(|&(_, &len)| len >= pages)
            .map(|(&start, &len)| (start, len));
        let Some((start, len)) = found else {
            return self.alloc_tail(pages);
        };
        self.free.remove(&start);
        if len > pages {
            self.free
                .insert(add(start, pages)?, len.saturating_sub(pages));
        }
        Ok(start)
    }

    pub(crate) fn alloc_tail(&mut self, pages: u64) -> Result<u64> {
        let start = self.next_page;
        self.next_page = add(start, pages)?;
        Ok(start)
    }

    /// Allocates exactly `start..start + pages` if all of it is free.
    pub(crate) fn alloc_at(&mut self, start: u64, pages: u64) -> Result<bool> {
        let end = add(start, pages)?;
        if start == self.next_page {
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
        self.free.remove(&s);
        if s < start {
            self.free.insert(s, start.saturating_sub(s));
        }
        if end < e {
            self.free.insert(end, e.saturating_sub(end));
        }
        Ok(true)
    }

    /// Frees pages no committed state references, for immediate reuse.
    pub(crate) fn free_now(&mut self, start: u64, pages: u64) -> Result<()> {
        let (mut start, mut end) = (start, add(start, pages)?);
        if pages == 0 || end > self.next_page {
            return Err(Error::Corruption("freed pages outside the file"));
        }
        if let Some((&s, &len)) = self.free.range(..=start).next_back() {
            let e = add(s, len)?;
            if e > start {
                return Err(double_free());
            }
            if e == start {
                self.free.remove(&s);
                start = s;
            }
        }
        if let Some((&s, &len)) = self.free.range(start..).next() {
            if s < end {
                return Err(double_free());
            }
            if s == end {
                self.free.remove(&s);
                end = add(s, len)?;
            }
        }
        if end == self.next_page {
            self.next_page = start;
        } else {
            self.free.insert(start, end.saturating_sub(start));
        }
        Ok(())
    }

    /// Frees pages that transaction `txn` stopped referencing; they stay
    /// reserved until [`reclaim`](Self::reclaim) passes `txn`.
    pub(crate) fn free_later(&mut self, txn: u64, start: u64, pages: u64) {
        self.pending.entry(txn).or_default().push((start, pages));
    }

    /// Makes pages freed by transactions up to `txn` reusable.
    pub(crate) fn reclaim(&mut self, txn: u64) -> Result<()> {
        let later = match txn.checked_add(1) {
            Some(next) => self.pending.split_off(&next),
            None => BTreeMap::new(),
        };
        let ready = std::mem::replace(&mut self.pending, later);
        for (start, pages) in ready.into_values().flatten() {
            self.free_now(start, pages)?;
        }
        Ok(())
    }

    /// Every extent not in use: free and pending.
    pub(crate) fn unused(&self) -> impl Iterator<Item = (u64, u64)> {
        let pending = self.pending.values().flatten().copied();
        self.free.iter().map(|(&s, &l)| (s, l)).chain(pending)
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.put_u64(to_u64(self.free.len()));
        for (&start, &len) in &self.free {
            out.put_u64(start);
            out.put_u64(len);
        }
        out.put_u64(to_u64(self.pending.len()));
        for (&txn, extents) in &self.pending {
            out.put_u64(txn);
            out.put_u64(to_u64(extents.len()));
            for &(start, len) in extents {
                out.put_u64(start);
                out.put_u64(len);
            }
        }
        out
    }

    pub(crate) fn decode(bytes: &[u8], next_page: u64) -> Result<Self> {
        let mut r = Reader::new(bytes);
        let mut alloc = Self::new(next_page);
        // Counts are untrusted: loops end at the first truncated read.
        for _ in 0..r.u64()? {
            let (start, len) = (r.u64()?, r.u64()?);
            alloc.free_now(start, len)?;
        }
        if alloc.next_page != next_page {
            return Err(Error::Corruption("free extent at the end of the file"));
        }
        for _ in 0..r.u64()? {
            let txn = r.u64()?;
            for _ in 0..r.u64()? {
                let (start, len) = (r.u64()?, r.u64()?);
                if len == 0 || add(start, len)? > next_page {
                    return Err(overflow());
                }
                alloc.free_later(txn, start, len);
            }
        }
        Ok(alloc)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Random operations against a per-page model; also round-trips the
    /// encoding along the way.
    #[test]
    fn matches_page_model() {
        #[derive(Clone, Copy, PartialEq, Debug)]
        enum Page {
            Used,
            Pending(u64),
            Free,
        }
        let mut alloc = Allocator::new(0);
        let mut model: Vec<Page> = Vec::new();
        let steps = if cfg!(miri) { 150 } else { 2000 };
        for txn in 1..steps {
            match rand::random_range(0..10) {
                0..4 => {
                    let n = rand::random_range(1..8);
                    let start = alloc.alloc(n).unwrap();
                    for p in start..start + n {
                        let p = usize::try_from(p).unwrap();
                        if p >= model.len() {
                            model.resize(p + 1, Page::Free);
                        }
                        assert_eq!(model[p], Page::Free, "allocated a page in use");
                        model[p] = Page::Used;
                    }
                }
                4..8 => {
                    let used: Vec<usize> = (0..model.len())
                        .filter(|&p| model[p] == Page::Used)
                        .collect();
                    if let Some(&p) = used.get(rand::random_range(0..used.len().max(1))) {
                        if rand::random_bool(0.5) {
                            alloc.free_now(to_u64(p), 1).unwrap();
                            model[p] = Page::Free;
                        } else {
                            alloc.free_later(txn, to_u64(p), 1);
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
                _ => alloc = Allocator::decode(&alloc.encode(), alloc.next_page()).unwrap(),
            }
            let mut unused = vec![false; model.len()];
            for (start, len) in alloc.unused() {
                for p in start..start + len {
                    let p = usize::try_from(p).unwrap();
                    assert!(!unused[p], "page {p} listed twice");
                    unused[p] = true;
                }
            }
            let tail = usize::try_from(alloc.next_page()).unwrap();
            for (p, page) in model.iter().enumerate() {
                assert_eq!(
                    unused[p] || p >= tail,
                    *page != Page::Used,
                    "page {p}: {page:?}"
                );
            }
        }
    }
}
