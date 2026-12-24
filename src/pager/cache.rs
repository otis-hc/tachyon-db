//! A sharded CLOCK cache of decoded nodes, under a byte budget.
//!
//! Committed pages never change, so entries need no invalidation. A page id is
//! only rewritten after being freed, and lookups match the whole pointer, its
//! check and transaction too, which turns a stale entry into a miss even where
//! a CRC collides.
//!
//! Hits take a shard's lock in shared mode. Every lookup starts at a table's
//! root, so all threads read that root's shard at once.

use std::sync::{
    Arc, RwLock,
    atomic::{AtomicBool, Ordering},
};

use super::{NodePtr, PageMap};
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
    ptr: NodePtr,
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

    pub(crate) fn get(&self, ptr: &NodePtr) -> Option<Arc<Node>> {
        read(self.shard(ptr.page)?).get(ptr)
    }

    pub(crate) fn insert(&self, ptr: &NodePtr, node: Arc<Node>) {
        if let Some(shard) = self.shard(ptr.page) {
            write(shard).insert(*ptr, node);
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

    fn get(&self, ptr: &NodePtr) -> Option<Arc<Node>> {
        let &i = self.map.get(&ptr.page)?;
        let slot = self.slots.get(i).filter(|s| s.ptr == *ptr)?;
        slot.referenced.store(true, Ordering::Relaxed);
        Some(Arc::clone(&slot.node))
    }

    fn insert(&mut self, ptr: NodePtr, node: Arc<Node>) {
        let size = node.mem_size();
        if let Some(&i) = self.map.get(&ptr.page) {
            self.remove(i);
        }
        if size > self.budget {
            return;
        }
        while self.used.saturating_add(size) > self.budget && self.evict() {}
        self.map.insert(ptr.page, self.slots.len());
        self.slots.push(Slot {
            ptr,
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
        self.map.remove(&slot.ptr.page);
        if let Some(moved) = self.slots.get(i) {
            self.map.insert(moved.ptr.page, i);
        }
        self.used = self.used.saturating_sub(slot.size);
    }

    /// Evicts one entry, giving referenced ones a second chance.
    fn evict(&mut self) -> bool {
        // Two sweeps clear every reference bit, so this terminates.
        for _ in 0..self.slots.len().saturating_mul(2).saturating_add(1) {
            // The last slot is the newest: it moves behind the hand when the
            // slot there is evicted, so the hand never stops on it.
            if self.hand.saturating_add(1) >= self.slots.len() {
                self.hand = 0;
            }
            let Some(slot) = self.slots.get_mut(self.hand) else {
                return false;
            };
            let at = self.hand;
            self.hand = at.saturating_add(1);
            if !std::mem::take(slot.referenced.get_mut()) {
                self.remove(at);
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{btree::node::Entries, pager::Check};

    /// A full cache keeps what was read last over what nobody read since.
    #[test]
    fn evicts_the_oldest_first() {
        let node = Arc::new(Node::Leaf(Entries::default()));
        let ptr = |page| NodePtr {
            page,
            check: Check::Crc(0),
            txn: 1,
        };
        let room = rand::random_range(8..64);
        let mut shard = Shard::new(node.mem_size() * room);
        let pages = to_u64(room);
        for page in 0..pages * 3 {
            shard.insert(ptr(page), Arc::clone(&node));
        }
        assert!((pages * 2..pages * 3).all(|page| shard.get(&ptr(page)).is_some()));
    }
}
