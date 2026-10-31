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
/// Arena garbage tolerated before a leaf compacts on its next insert.
const COMPACT_SLACK: usize = 4096;

const fn corrupt() -> Error {
    Error::Corruption("malformed tree page")
}

#[derive(Clone, Debug)]
pub(crate) enum Node {
    Leaf(Leaf),
    Branch(Branch),
}

/// Parts of an overfull node, with the separators between them.
pub(crate) type Split = (Vec<Node>, Vec<Box<[u8]>>);

impl Node {
    pub(crate) fn decode(page: Vec<u8>) -> Result<Self> {
        let mut r = Reader::new(&page);
        let kind = r.u8()?;
        let _reserved = r.u8()?;
        let count = usize::from(r.u16()?);
        match kind {
            LEAF => Leaf::decode(page, count).map(Self::Leaf),
            BRANCH => Branch::decode(&mut r, count).map(Self::Branch),
            _ => Err(corrupt()),
        }
    }

    /// Encodes into exactly one page.
    pub(crate) fn encode(&self, page_size: usize) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(page_size);
        match self {
            Self::Leaf(leaf) => leaf.encode(&mut out)?,
            Self::Branch(branch) => branch.encode(&mut out)?,
        }
        if out.len() > page_size {
            return Err(overflow());
        }
        out.resize(page_size, 0);
        Ok(out)
    }

    pub(crate) fn encoded_size(&self) -> usize {
        match self {
            Self::Leaf(leaf) => leaf.encoded_size(),
            Self::Branch(branch) => branch.encoded_size(),
        }
    }

    pub(crate) fn mem_size(&self) -> usize {
        let heap = match self {
            Self::Leaf(leaf) => leaf
                .arena
                .capacity()
                .saturating_add(leaf.slots.capacity().saturating_mul(size_of::<Slot>())),
            Self::Branch(branch) => branch
                .keys
                .iter()
                .map(|k| k.len().saturating_add(size_of::<Box<[u8]>>()))
                .sum::<usize>()
                .saturating_add(branch.children.capacity().saturating_mul(NodePtr::LEN)),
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
                let (parts, seps) = branch.split(&pack(&sizes, cap));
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
        let merged = match (left, right) {
            (Self::Leaf(l), Self::Leaf(r)) => {
                let mut leaf = Leaf::default();
                leaf.append(l)?;
                leaf.append(r)?;
                Self::Leaf(leaf)
            }
            (Self::Branch(l), Self::Branch(r)) => {
                let mut branch = l.clone();
                branch.keys.push(sep.into());
                branch.keys.extend(r.keys.iter().cloned());
                branch.children.extend_from_slice(&r.children);
                Self::Branch(branch)
            }
            _ => return Err(corrupt()),
        };
        Ok((merged.encoded_size() <= cap).then_some(merged))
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
    (1..=right.len())
        .filter_map(|n| right.get(..n))
        .find(|prefix| *prefix > left)
        .unwrap_or(right)
        .into()
}

#[derive(Clone, Copy, Debug)]
struct Slot {
    off: u32,
    klen: u16,
    vlen: u16,
}

/// Sorted entries whose bytes live in one arena: after a read, the page
/// buffer itself, so a cached leaf costs about one page.
#[derive(Clone, Debug, Default)]
pub(crate) struct Leaf {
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

impl Leaf {
    fn decode(page: Vec<u8>, count: usize) -> Result<Self> {
        let table_end = SLOT
            .checked_mul(count)
            .and_then(|n| n.checked_add(HEADER))
            .ok_or_else(corrupt)?;
        let mut r = Reader::new(page.get(HEADER..table_end).ok_or_else(corrupt)?);
        let mut slots = Vec::with_capacity(count);
        let (mut off, mut live) = (table_end, 0usize);
        for _ in 0..count {
            let (klen, vlen) = (r.u16()?, r.u16()?);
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
        let leaf = Self {
            arena: page,
            slots,
            live,
        };
        if !leaf.keys().zip(leaf.keys().skip(1)).all(|(a, b)| a < b) {
            return Err(corrupt());
        }
        Ok(leaf)
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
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

    const fn encoded_size(&self) -> usize {
        SLOT.saturating_mul(self.slots.len())
            .saturating_add(HEADER)
            .saturating_add(self.live)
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
        let (key, old) = self
            .slots
            .get(at)
            .map(|&s| entry(&self.arena, s))
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .ok_or_else(corrupt)?;
        let slot = self.push(&key, value)?;
        let target = self.slots.get_mut(at).ok_or_else(corrupt)?;
        *target = slot;
        self.live = self
            .live
            .saturating_sub(key.len().saturating_add(old.len()));
        Ok(old)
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
        if self.arena.len() > self.live.saturating_mul(2).saturating_add(COMPACT_SLACK) {
            self.compact();
        }
        let slot = Slot {
            off: u32::try_from(self.arena.len()).map_err(|_| overflow())?,
            klen: u16::try_from(key.len()).map_err(|_| overflow())?,
            vlen: u16::try_from(value.len()).map_err(|_| overflow())?,
        };
        self.arena.extend_from_slice(key);
        self.arena.extend_from_slice(value);
        self.live = self
            .live
            .saturating_add(entry_size(key, value).saturating_sub(SLOT));
        Ok(slot)
    }

    fn compact(&mut self) {
        let mut arena = Vec::with_capacity(self.live);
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

    fn append(&mut self, other: &Self) -> Result<()> {
        for (k, v) in other.entries() {
            self.insert(self.len(), k, v)?;
        }
        Ok(())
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
    pub(crate) keys: Vec<Box<[u8]>>,
    pub(crate) children: Vec<NodePtr>,
}

impl Branch {
    fn decode(r: &mut Reader<'_>, nkeys: usize) -> Result<Self> {
        let children = (0..=nkeys)
            .map(|_| NodePtr::decode(r))
            .collect::<Result<Vec<_>>>()?;
        let lens = (0..nkeys).map(|_| r.u16()).collect::<Result<Vec<_>>>()?;
        let keys = lens
            .into_iter()
            .map(|len| r.take(usize::from(len)).map(Box::from))
            .collect::<Result<Vec<_>>>()?;
        if !keys.iter().zip(keys.iter().skip(1)).all(|(a, b)| a < b) {
            return Err(corrupt());
        }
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
        for key in &self.keys {
            out.put_u16(u16::try_from(key.len()).map_err(|_| overflow())?);
        }
        for key in &self.keys {
            out.extend_from_slice(key);
        }
        Ok(())
    }

    /// Each child's pointer plus the key to its left.
    fn child_sizes(&self) -> impl Iterator<Item = usize> {
        let left_keys = std::iter::once(None).chain(self.keys.iter().map(Some));
        left_keys.map(|k| {
            k.map_or(0, |k| k.len().saturating_add(2))
                .saturating_add(NodePtr::LEN)
        })
    }

    fn encoded_size(&self) -> usize {
        self.child_sizes()
            .take(self.children.len())
            .sum::<usize>()
            .saturating_add(HEADER)
    }

    pub(crate) fn child_index(&self, key: &[u8]) -> usize {
        self.keys.partition_point(|k| **k <= *key)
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
    fn split(&self, counts: &[usize]) -> (Vec<Self>, Vec<Box<[u8]>>) {
        let mut keys = self.keys.iter().cloned();
        let mut children = self.children.iter().copied();
        let mut parts = Vec::with_capacity(counts.len());
        let mut seps = Vec::new();
        for (i, &n) in counts.iter().enumerate() {
            if i > 0 {
                seps.extend(keys.next());
            }
            parts.push(Self {
                children: children.by_ref().take(n).collect(),
                keys: keys.by_ref().take(n.saturating_sub(1)).collect(),
            });
        }
        (parts, seps)
    }
}
