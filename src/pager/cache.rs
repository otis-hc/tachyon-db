//! Sharded CLOCK cache of decoded nodes under a byte budget.
//!
//! Committed pages never change, so entries need no invalidation: a page id
//! is only rewritten after being freed, and lookups also match the CRC from
//! the pointer, so a stale entry is a miss.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use crate::{btree::Node, num::lock};

const SHARDS: usize = 16;

pub(crate) struct Cache {
    shards: [Mutex<Shard>; SHARDS],
}

struct Shard {
    budget: usize,
    used: usize,
    map: HashMap<u64, usize>,
    slots: Vec<Slot>,
    hand: usize,
}

struct Slot {
    page: u64,
    crc: u32,
    node: Arc<Node>,
    size: usize,
    referenced: bool,
}

impl Cache {
    pub(crate) fn new(budget: usize) -> Self {
        let per_shard = budget.checked_div(SHARDS).unwrap_or(0);
        Self {
            shards: std::array::from_fn(|_| Mutex::new(Shard::new(per_shard))),
        }
    }

    fn shard(&self, page: u64) -> Option<&Mutex<Shard>> {
        const _: () = assert!(SHARDS == 16, "the mask below picks one of 16 shards");
        let [low, ..] = page.to_le_bytes();
        self.shards.get(usize::from(low & 0x0f))
    }

    pub(crate) fn get(&self, page: u64, crc: u32) -> Option<Arc<Node>> {
        lock(self.shard(page)?).get(page, crc)
    }

    pub(crate) fn insert(&self, page: u64, crc: u32, node: Arc<Node>) {
        if let Some(shard) = self.shard(page) {
            lock(shard).insert(page, crc, node);
        }
    }
}

impl Shard {
    fn new(budget: usize) -> Self {
        Self {
            budget,
            used: 0,
            map: HashMap::new(),
            slots: Vec::new(),
            hand: 0,
        }
    }

    fn get(&mut self, page: u64, crc: u32) -> Option<Arc<Node>> {
        let &i = self.map.get(&page)?;
        let slot = self.slots.get_mut(i).filter(|s| s.crc == crc)?;
        slot.referenced = true;
        Some(Arc::clone(&slot.node))
    }

    fn insert(&mut self, page: u64, crc: u32, node: Arc<Node>) {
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
            crc,
            node,
            size,
            referenced: false,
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
            if slot.referenced {
                slot.referenced = false;
                self.hand = self.hand.saturating_add(1);
            } else {
                self.remove(self.hand);
                return true;
            }
        }
        false
    }
}
