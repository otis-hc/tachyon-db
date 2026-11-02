//! A sharded CLOCK cache of decoded nodes, under a byte budget.
//!
//! Committed pages never change, so entries need no invalidation. A page id is
//! only rewritten after being freed, and lookups also match the check from the
//! pointer, which turns a stale entry into a miss.
//!
//! Hits take a shard's lock in shared mode. Every lookup starts at a table's
//! root, so all threads read that root's shard at once.

use std::sync::{
    Arc, RwLock,
    atomic::{AtomicBool, Ordering},
};

use super::{Check, PageMap};
use crate::{
    btree::Node,
    num::{Padded, read, to_u64, write},
};

const MAX_SHARDS: usize = 16;
/// Nodes each shard must have room for, or there are fewer shards.
const MIN_SHARD_NODES: usize = 8;

pub(crate) struct Cache {
    shards: Box<[Padded<RwLock<Shard>>]>,
    /// Page id bits that pick a shard.
    mask: u64,
}

struct Shard {
    budget: usize,
    used: usize,
    map: PageMap<usize>,
    slots: Vec<Slot>,
    hand: usize,
}

struct Slot {
    page: u64,
    check: Check,
    node: Arc<Node>,
    size: usize,
    referenced: AtomicBool,
}

impl Cache {
    pub(crate) fn new(budget: usize, page_size: usize) -> Self {
        let mut count = MAX_SHARDS;
        while count > 1
            && budget.checked_div(count).unwrap_or(0) < page_size.saturating_mul(MIN_SHARD_NODES)
        {
            count >>= 1;
        }
        let per_shard = budget.checked_div(count).unwrap_or(0);
        Self {
            shards: (0..count)
                .map(|_| Padded(RwLock::new(Shard::new(per_shard))))
                .collect(),
            mask: to_u64(count.saturating_sub(1)),
        }
    }

    fn shard(&self, page: u64) -> Option<&RwLock<Shard>> {
        let shard = self.shards.get(usize::try_from(page & self.mask).ok()?)?;
        Some(&shard.0)
    }

    pub(crate) fn get(&self, page: u64, check: Check) -> Option<Arc<Node>> {
        read(self.shard(page)?).get(page, check)
    }

    pub(crate) fn insert(&self, page: u64, check: Check, node: Arc<Node>) {
        if let Some(shard) = self.shard(page) {
            write(shard).insert(page, check, node);
        }
    }
}

impl Shard {
    fn new(budget: usize) -> Self {
        Self {
            budget,
            used: 0,
            map: PageMap::default(),
            slots: Vec::new(),
            hand: 0,
        }
    }

    fn get(&self, page: u64, check: Check) -> Option<Arc<Node>> {
        let &i = self.map.get(&page)?;
        let slot = self.slots.get(i).filter(|s| s.check == check)?;
        slot.referenced.store(true, Ordering::Relaxed);
        Some(Arc::clone(&slot.node))
    }

    fn insert(&mut self, page: u64, check: Check, node: Arc<Node>) {
        let size = node.mem_size();
        if let Some(&i) = self.map.get(&page) {
            self.remove(i);
        }
        if size > self.budget {
            return;
        }
        while self.used.saturating_add(size) > self.budget && self.evict() {}
        self.map.insert(page, self.slots.len());
        self.slots.push(Slot {
            page,
            check,
            node,
            size,
            referenced: AtomicBool::new(false),
        });
        self.used = self.used.saturating_add(size);
    }

    fn remove(&mut self, i: usize) {
        if i >= self.slots.len() {
            return;
        }
        let slot = self.slots.swap_remove(i);
        self.map.remove(&slot.page);
        if let Some(moved) = self.slots.get(i) {
            self.map.insert(moved.page, i);
        }
        self.used = self.used.saturating_sub(slot.size);
    }

    /// Evicts one entry, giving referenced ones a second chance.
    fn evict(&mut self) -> bool {
        // Two sweeps clear every reference bit, so this terminates.
        for _ in 0..self.slots.len().saturating_mul(2).saturating_add(1) {
            if self.hand >= self.slots.len() {
                self.hand = 0;
            }
            let Some(slot) = self.slots.get_mut(self.hand) else {
                return false;
            };
            if std::mem::take(slot.referenced.get_mut()) {
                self.hand = self.hand.saturating_add(1);
            } else {
                self.remove(self.hand);
                return true;
            }
        }
        false
    }
}
