//! B+tree nodes and their page encoding (little-endian):
//!
//! ```text
//! leaf:   1 | 0 | count u16 | (klen u16, vlen u16) * count | (key, value) * count
//! branch: 2 | 0 | keys u16  | NodePtr * (keys + 1) | klen u16 * keys | key * keys
//! ```
//!
//! Child `i` of a branch holds keys in `[keys[i - 1], keys[i])`.

use crate::{
    Error, Result,
    bytes::{Put, Reader},
    num::{overflow, usize_from},
    pager::NodePtr,
};

const LEAF: u8 = 1;
const BRANCH: u8 = 2;
const HEADER: usize = 4;
const SLOT: usize = 4;
const KEY_LEN: usize = 2;

const fn corrupt() -> Error {
    Error::Corruption("malformed tree page")
}

#[derive(Clone, Debug)]
pub(crate) enum Node {
    Leaf(Entries),
    Branch(Branch),
}

/// Parts of an overfull node, with the separators between them.
pub(crate) type Split<T = Node> = (Vec<T>, Vec<Box<[u8]>>);

impl Node {
    pub(crate) fn decode(page: Vec<u8>) -> Result<Self> {
        let mut r = Reader::new(&page);
        let kind = r.u8()?;
        let _reserved = r.u8()?;
        let count = usize::from(r.u16()?);
        match kind {
            LEAF => Entries::decode(page, HEADER, count, true).map(Self::Leaf),
            BRANCH => Branch::decode(page, count).map(Self::Branch),
            _ => Err(corrupt()),
        }
    }

    /// Encodes into exactly one page.
    pub(crate) fn encode(&self, page_size: usize) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(page_size);
        match self {
            Self::Leaf(leaf) => leaf.encode_leaf(&mut out)?,
            Self::Branch(branch) => branch.encode(&mut out)?,
        }
        if out.len() > page_size {
            return Err(overflow());
        }
        out.resize(page_size, 0);
        Ok(out)
    }

    pub(crate) const fn encoded_size(&self) -> usize {
        match self {
            Self::Leaf(leaf) => leaf.leaf_size(),
            Self::Branch(branch) => branch.encoded_size(),
        }
    }

    pub(crate) const fn mem_size(&self) -> usize {
        let heap = match self {
            Self::Leaf(leaf) => leaf.mem_size(),
            Self::Branch(branch) => branch.keys.mem_size().saturating_add(
                branch
                    .children
                    .capacity()
                    .saturating_mul(size_of::<NodePtr>()),
            ),
        };
        heap.saturating_add(size_of::<Self>())
    }

    pub(crate) const fn is_empty(&self) -> bool {
        match self {
            Self::Leaf(leaf) => leaf.slots.is_empty(),
            Self::Branch(branch) => branch.children.is_empty(),
        }
    }

    /// Splits a node that does not fit in `cap` bytes.
    pub(crate) fn split(&self, cap: usize) -> Result<Option<Split>> {
        if self.encoded_size() <= cap {
            return Ok(None);
        }
        let split: Split = match self {
            Self::Leaf(leaf) => {
                let sizes: Vec<usize> = leaf.entries().map(|(k, v)| entry_size(k, v)).collect();
                let parts = leaf.split(&pack(&sizes, cap))?;
                let seps = parts
                    .iter()
                    .zip(parts.iter().skip(1))
                    .map(|(l, r)| separator(l.last_key(), r.key(0)))
                    .collect();
                (parts.into_iter().map(Self::Leaf).collect(), seps)
            }
            Self::Branch(branch) => {
                let sizes: Vec<usize> = branch.child_sizes().collect();
                let (parts, seps) = branch.split(&pack(&sizes, cap))?;
                (parts.into_iter().map(Self::Branch).collect(), seps)
            }
        };
        if split.0.len() < 2 {
            return Err(corrupt());
        }
        Ok(Some(split))
    }

    /// Joins two siblings and the separator between them, if they fit.
    pub(crate) fn merge(left: &Self, sep: &[u8], right: &Self, cap: usize) -> Result<Option<Self>> {
        let size = left
            .encoded_size()
            .saturating_add(right.encoded_size())
            .saturating_sub(HEADER);
        let merged = match (left, right) {
            (Self::Leaf(l), Self::Leaf(r)) => {
                if size > cap {
                    return Ok(None);
                }
                let mut leaf = l.clone();
                for (k, v) in r.entries() {
                    leaf.insert(leaf.len(), k, v)?;
                }
                Self::Leaf(leaf)
            }
            (Self::Branch(l), Self::Branch(r)) => {
                if size.saturating_add(KEY_LEN).saturating_add(sep.len()) > cap {
                    return Ok(None);
                }
                let mut branch = l.clone();
                branch.keys.insert(branch.keys.len(), sep, &[])?;
                for k in r.keys.keys() {
                    branch.keys.insert(branch.keys.len(), k, &[])?;
                }
                branch.children.extend_from_slice(&r.children);
                Self::Branch(branch)
            }
            _ => return Err(corrupt()),
        };
        Ok(Some(merged))
    }
}

const fn entry_size(key: &[u8], value: &[u8]) -> usize {
    SLOT.saturating_add(key.len()).saturating_add(value.len())
}

/// Groups items into parts of near-equal size, each within `cap` bytes
/// with its header, provided every single item fits on its own.
fn pack(sizes: &[usize], cap: usize) -> Vec<usize> {
    let total: usize = sizes.iter().sum();
    let parts = total.div_ceil(cap.saturating_sub(HEADER).max(1)).max(1);
    let target = total.div_ceil(parts);
    let mut counts = Vec::new();
    let (mut sum, mut n) = (0usize, 0usize);
    for &size in sizes {
        if n > 0 && sum.saturating_add(size) > target {
            counts.push(n);
            (sum, n) = (0, 0);
        }
        sum = sum.saturating_add(size);
        n = n.saturating_add(1);
    }
    counts.push(n);
    counts
}

/// The shortest prefix of `right` that sorts after `left`: suffix truncation
/// keeps branch keys short.
fn separator(left: &[u8], right: &[u8]) -> Box<[u8]> {
    let common = left.iter().zip(right).take_while(|(a, b)| a == b).count();
    right.get(..=common).unwrap_or(right).into()
}

#[derive(Clone, Copy, Debug)]
struct Slot {
    off: u32,
    klen: u16,
    vlen: u16,
}

/// Sorted entries whose bytes live in one arena: after a read, the page
/// buffer itself, so a cached node costs about one page. Leaves hold
/// entries; branches hold their keys here with empty values.
#[derive(Clone, Debug, Default)]
pub(crate) struct Entries {
    arena: Vec<u8>,
    slots: Vec<Slot>,
    /// Bytes of keys and values still referenced by `slots`.
    live: usize,
}

fn entry(arena: &[u8], s: Slot) -> (&[u8], &[u8]) {
    arena
        .get(usize_from(s.off)..)
        .and_then(|rest| rest.split_at_checked(usize::from(s.klen)))
        .map(|(k, rest)| (k, rest.get(..usize::from(s.vlen)).unwrap_or_default()))
        .unwrap_or_default()
}

impl Entries {
    /// Entries whose lengths are listed from `table` on, followed by their
    /// bytes; `values` says whether each length pair includes a value.
    fn decode(page: Vec<u8>, table: usize, count: usize, values: bool) -> Result<Self> {
        let width = if values { SLOT } else { KEY_LEN };
        let table_end = width
            .checked_mul(count)
            .and_then(|n| n.checked_add(table))
            .ok_or_else(corrupt)?;
        let mut r = Reader::new(page.get(table..table_end).ok_or_else(corrupt)?);
        let mut slots = Vec::with_capacity(count);
        let (mut off, mut live) = (table_end, 0usize);
        for _ in 0..count {
            let klen = r.u16()?;
            let vlen = if values { r.u16()? } else { 0 };
            slots.push(Slot {
                off: u32::try_from(off).map_err(|_| corrupt())?,
                klen,
                vlen,
            });
            let len = usize::from(klen).saturating_add(usize::from(vlen));
            off = off.checked_add(len).ok_or_else(corrupt)?;
            live = live.saturating_add(len);
        }
        if off > page.len() {
            return Err(corrupt());
        }
        let entries = Self {
            arena: page,
            slots,
            live,
        };
        if !entries
            .keys()
            .zip(entries.keys().skip(1))
            .all(|(a, b)| a < b)
        {
            return Err(corrupt());
        }
        Ok(entries)
    }

    fn encode_leaf(&self, out: &mut Vec<u8>) -> Result<()> {
        out.put_u8(LEAF);
        out.put_u8(0);
        out.put_u16(u16::try_from(self.slots.len()).map_err(|_| overflow())?);
        for s in &self.slots {
            out.put_u16(s.klen);
            out.put_u16(s.vlen);
        }
        for (k, v) in self.entries() {
            out.extend_from_slice(k);
            out.extend_from_slice(v);
        }
        Ok(())
    }

    const fn leaf_size(&self) -> usize {
        SLOT.saturating_mul(self.slots.len())
            .saturating_add(HEADER)
            .saturating_add(self.live)
    }

    const fn mem_size(&self) -> usize {
        self.arena
            .capacity()
            .saturating_add(self.slots.capacity().saturating_mul(size_of::<Slot>()))
    }

    pub(crate) const fn len(&self) -> usize {
        self.slots.len()
    }

    pub(crate) fn key(&self, i: usize) -> &[u8] {
        self.slots.get(i).map_or(&[], |&s| entry(&self.arena, s).0)
    }

    pub(crate) fn value(&self, i: usize) -> &[u8] {
        self.slots.get(i).map_or(&[], |&s| entry(&self.arena, s).1)
    }

    fn last_key(&self) -> &[u8] {
        self.key(self.len().saturating_sub(1))
    }

    pub(crate) fn entries(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.slots.iter().map(|&s| entry(&self.arena, s))
    }

    fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.entries().map(|(k, _)| k)
    }

    pub(crate) fn search(&self, key: &[u8]) -> Result<usize, usize> {
        self.slots
            .binary_search_by(|&s| entry(&self.arena, s).0.cmp(key))
    }

    pub(crate) fn insert(&mut self, at: usize, key: &[u8], value: &[u8]) -> Result<()> {
        if at > self.slots.len() {
            return Err(corrupt());
        }
        let slot = self.push(key, value)?;
        self.slots.insert(at, slot);
        Ok(())
    }

    /// Replaces the value at `at`, returning the old one.
    pub(crate) fn replace(&mut self, at: usize, value: &[u8]) -> Result<Vec<u8>> {
        let old = *self.slots.get(at).ok_or_else(corrupt)?;
        let old_value = entry(&self.arena, old).1.to_vec();
        let vlen = u16::try_from(value.len()).map_err(|_| overflow())?;
        self.reserve(usize::from(old.klen).saturating_add(value.len()));
        // Reserving may have compacted the arena, moving the key.
        let slot = self.slots.get_mut(at).ok_or_else(corrupt)?;
        let key_start = usize_from(slot.off);
        let key_end = key_start.saturating_add(usize::from(slot.klen));
        if key_end > self.arena.len() {
            return Err(corrupt());
        }
        slot.off = u32::try_from(self.arena.len()).map_err(|_| overflow())?;
        slot.vlen = vlen;
        self.arena.extend_from_within(key_start..key_end);
        self.arena.extend_from_slice(value);
        self.live = self
            .live
            .saturating_sub(old_value.len())
            .saturating_add(value.len());
        Ok(old_value)
    }

    /// Removes the entry at `at`, returning its value.
    pub(crate) fn remove(&mut self, at: usize) -> Result<Vec<u8>> {
        if at >= self.slots.len() {
            return Err(corrupt());
        }
        let slot = self.slots.remove(at);
        let (key, value) = entry(&self.arena, slot);
        self.live = self
            .live
            .saturating_sub(key.len().saturating_add(value.len()));
        Ok(value.to_vec())
    }

    fn push(&mut self, key: &[u8], value: &[u8]) -> Result<Slot> {
        let klen = u16::try_from(key.len()).map_err(|_| overflow())?;
        let vlen = u16::try_from(value.len()).map_err(|_| overflow())?;
        self.reserve(key.len().saturating_add(value.len()));
        let slot = Slot {
            off: u32::try_from(self.arena.len()).map_err(|_| overflow())?,
            klen,
            vlen,
        };
        self.arena.extend_from_slice(key);
        self.arena.extend_from_slice(value);
        self.live = self
            .live
            .saturating_add(key.len())
            .saturating_add(value.len());
        Ok(slot)
    }

    /// Makes room for `extra` bytes. A full arena is compacted rather than
    /// grown, so garbage from replaced and removed entries stays bounded.
    fn reserve(&mut self, extra: usize) {
        if self.arena.len().saturating_add(extra) > self.arena.capacity() {
            self.compact(extra);
        }
    }

    /// Copies the live bytes into a new arena with room for `extra` bytes
    /// and half as much again.
    fn compact(&mut self, extra: usize) {
        let need = self.live.saturating_add(extra);
        let mut arena = Vec::with_capacity(need.saturating_add(need >> 1));
        for slot in &mut self.slots {
            let (k, v) = entry(&self.arena, *slot);
            let off = u32::try_from(arena.len());
            arena.extend_from_slice(k);
            arena.extend_from_slice(v);
            // `arena` is no larger than the old one, whose offsets fit.
            slot.off = off.unwrap_or(u32::MAX);
        }
        self.arena = arena;
    }

    fn split(&self, counts: &[usize]) -> Result<Vec<Self>> {
        let mut entries = self.entries();
        counts
            .iter()
            .map(|&n| {
                let mut part = Self::default();
                for (k, v) in entries.by_ref().take(n) {
                    part.insert(part.len(), k, v)?;
                }
                Ok(part)
            })
            .collect()
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Branch {
    pub(crate) keys: Entries,
    pub(crate) children: Vec<NodePtr>,
}

impl Branch {
    pub(crate) fn new(seps: Vec<Box<[u8]>>, children: Vec<NodePtr>) -> Result<Self> {
        let mut keys = Entries::default();
        for sep in seps {
            keys.insert(keys.len(), &sep, &[])?;
        }
        Ok(Self { keys, children })
    }

    fn decode(page: Vec<u8>, nkeys: usize) -> Result<Self> {
        let children_end = nkeys
            .checked_add(1)
            .and_then(|n| n.checked_mul(NodePtr::LEN))
            .and_then(|n| n.checked_add(HEADER))
            .ok_or_else(corrupt)?;
        let mut r = Reader::new(page.get(HEADER..children_end).ok_or_else(corrupt)?);
        let children = (0..=nkeys)
            .map(|_| NodePtr::decode(&mut r))
            .collect::<Result<Vec<_>>>()?;
        let keys = Entries::decode(page, children_end, nkeys, false)?;
        Ok(Self { keys, children })
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.children.len() != self.keys.len().saturating_add(1) {
            return Err(corrupt());
        }
        out.put_u8(BRANCH);
        out.put_u8(0);
        out.put_u16(u16::try_from(self.keys.len()).map_err(|_| overflow())?);
        for child in &self.children {
            child.encode(out);
        }
        for s in &self.keys.slots {
            out.put_u16(s.klen);
        }
        for key in self.keys.keys() {
            out.extend_from_slice(key);
        }
        Ok(())
    }

    /// Each child's pointer plus the key to its left.
    fn child_sizes(&self) -> impl Iterator<Item = usize> {
        let left_keys = std::iter::once(None).chain(self.keys.keys().map(Some));
        left_keys.map(|k| {
            k.map_or(0, |k| k.len().saturating_add(KEY_LEN))
                .saturating_add(NodePtr::LEN)
        })
    }

    const fn encoded_size(&self) -> usize {
        NodePtr::LEN
            .saturating_mul(self.children.len())
            .saturating_add(KEY_LEN.saturating_mul(self.keys.len()))
            .saturating_add(self.keys.live)
            .saturating_add(HEADER)
    }

    pub(crate) fn child_index(&self, key: &[u8]) -> usize {
        match self.keys.search(key) {
            Ok(i) => i.saturating_add(1),
            Err(i) => i,
        }
    }

    pub(crate) fn child(&self, i: usize) -> Result<NodePtr> {
        self.children.get(i).copied().ok_or_else(corrupt)
    }

    pub(crate) fn set_child(&mut self, i: usize, ptr: NodePtr) -> Result<()> {
        *self.children.get_mut(i).ok_or_else(corrupt)? = ptr;
        Ok(())
    }

    /// Splits children into groups of `counts`; the key between two groups
    /// moves up as their separator.
    fn split(&self, counts: &[usize]) -> Result<Split<Self>> {
        let mut keys = self.keys.keys();
        let mut children = self.children.iter().copied();
        let mut parts = Vec::with_capacity(counts.len());
        let mut seps = Vec::new();
        for (i, &n) in counts.iter().enumerate() {
            if i > 0 {
                seps.extend(keys.next().map(Box::from));
            }
            let mut part = Self {
                keys: Entries::default(),
                children: children.by_ref().take(n).collect(),
            };
            for key in keys.by_ref().take(n.saturating_sub(1)) {
                part.keys.insert(part.keys.len(), key, &[])?;
            }
            parts.push(part);
        }
        Ok((parts, seps))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The separator sorts after `left`, at or before `right`, and is a
    /// prefix of `right`, including for long shared prefixes.
    #[test]
    fn separator_splits_between() {
        for _ in 0..if cfg!(miri) { 50 } else { 2000 } {
            let shared: Vec<u8> = (0..rand::random_range(0..64))
                .map(|_| rand::random_range(0..3))
                .collect();
            let tail = |n| {
                (0..n)
                    .map(|_| rand::random_range(0..3))
                    .collect::<Vec<u8>>()
            };
            let mut left = [shared.clone(), tail(rand::random_range(0..4))].concat();
            let mut right = [shared, tail(rand::random_range(0..4))].concat();
            if left == right {
                continue;
            }
            if left > right {
                std::mem::swap(&mut left, &mut right);
            }
            let sep = separator(&left, &right);
            assert!(*sep > *left && *sep <= *right && right.starts_with(&sep));
        }
    }
}
