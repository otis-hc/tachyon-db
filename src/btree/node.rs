//! B+tree nodes and their page encoding (little-endian):
//!
//! ```text
//! leaf:   1 | 0 | count u16 | plen u16 | prefix | (klen, vlen) * count | (key, value) * count
//! branch: 2 | sealed | keys u16  | NodePtr * (keys + 1) | klen u16 * keys | key * keys
//! ```
//!
//! Child `i` of a branch holds keys in `[keys[i - 1], keys[i])`.
//!
//! A leaf stores the prefix shared by all its keys once. Its lengths are
//! LEB128: `klen` covers the key after the prefix, and `vlen` is
//! `(value length - 1) << 1 | first value byte`. The second part works because
//! every leaf value starts with a 0 or 1 tag (see [`blob`](crate::blob) and
//! [`NodePtr`]), so the page doesn't have to repeat it. Decoding expands both
//! back, and everything above this encoding sees whole keys and values.

use std::cmp::Ordering;

use crate::{
    Error, Result,
    bytes::{Put, Reader, varint_len},
    crypto::{self, Wiped},
    num::{overflow, usize_from},
    pager::NodePtr,
};

const LEAF: u8 = 1;
const BRANCH: u8 = 2;
const HEADER: usize = 4;
const LEAF_HEADER: usize = HEADER + 2;
const KEY_LEN: usize = 2;
/// How many pages' worth a leaf may take in memory. Keys sharing a long prefix
/// store it once on the page, but in full once decoded, so a leaf splits by
/// that size as well.
const MAX_EXPANSION: usize = 4;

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
    pub(crate) fn decode(page: Wiped<u8>) -> Result<Self> {
        let mut r = Reader::new(&page);
        let kind = r.u8()?;
        let _reserved = r.u8()?;
        let count = usize::from(r.u16()?);
        match kind {
            LEAF => Entries::decode_leaf(&page, count).map(Self::Leaf),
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

    pub(crate) fn encoded_size(&self) -> usize {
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
            Self::Leaf(leaf) => leaf.slots.0.is_empty(),
            Self::Branch(branch) => branch.children.is_empty(),
        }
    }

    /// Splits a node that does not fit in `cap` bytes.
    pub(crate) fn split(&self, cap: usize) -> Result<Option<Split>> {
        if self.encoded_size() <= cap {
            return Ok(None);
        }
        let split: Split = match self {
            Self::Leaf(leaf) => Self::spread(&[leaf], cap)?,
            Self::Branch(branch) => {
                let sizes: Vec<usize> = branch.child_sizes().collect();
                let (parts, seps) = branch.split(&pack(&sizes, cap.saturating_sub(HEADER)))?;
                (parts.into_iter().map(Self::Branch).collect(), seps)
            }
        };
        if split.0.len() < 2 {
            return Err(corrupt());
        }
        Ok(Some(split))
    }

    /// Splits a leaf that grew at its end: the entries before the last one,
    /// which fit before it arrived, stay full, so ascending inserts pack
    /// pages densely instead of leaving each half empty.
    pub(crate) fn split_last(&self) -> Result<Option<Split>> {
        let Self::Leaf(leaf) = self else {
            return Ok(None);
        };
        let before = leaf.len().saturating_sub(1);
        if before == 0 {
            return Ok(None);
        }
        Self::leaves(&[leaf], &[before, 1]).map(Some)
    }

    /// Spreads the entries of two sibling leaves, which don't fit in one of
    /// `cap` bytes, evenly over as few as hold them.
    pub(crate) fn share(left: &Self, right: &Self, cap: usize) -> Result<Split> {
        match (left, right) {
            (Self::Leaf(l), Self::Leaf(r)) => Self::spread(&[l, r], cap),
            _ => Err(corrupt()),
        }
    }

    fn spread(from: &[&Entries], cap: usize) -> Result<Split> {
        // Each part's prefix is at least as long as the one all keys share,
        // so sizes counted with that are upper bounds.
        let prefix = match from {
            [leaf] => leaf.prefix_len(),
            [first, .., last] => shared_prefix(first.key(0), last.last_key()),
            [] => 0,
        };
        let slots = from.iter().flat_map(|leaf| leaf.slots.iter());
        let sizes: Vec<usize> = slots.map(|slot| slot.share(prefix)).collect();
        let room = cap.saturating_sub(LEAF_HEADER.saturating_add(prefix));
        Self::leaves(from, &pack(&sizes, room))
    }

    fn leaves(from: &[&Entries], counts: &[usize]) -> Result<Split> {
        let parts = Entries::regroup(from, counts)?;
        let seps = parts
            .iter()
            .zip(parts.iter().skip(1))
            .map(|(l, r)| separator(l.last_key(), r.key(0)))
            .collect();
        Ok((parts.into_iter().map(Self::Leaf).collect(), seps))
    }

    /// Joins two siblings and the separator between them.
    pub(crate) fn join(left: &Self, sep: &[u8], right: &Self) -> Result<Self> {
        Ok(match (left, right) {
            (Self::Leaf(l), Self::Leaf(r)) => {
                let all = l.len().saturating_add(r.len());
                let leaf = Entries::regroup(&[l, r], &[all])?.pop();
                Self::Leaf(leaf.ok_or_else(corrupt)?)
            }
            (Self::Branch(l), Self::Branch(r)) => {
                let mut branch = l.clone();
                branch.keys.insert(branch.keys.len(), sep, &[])?;
                for k in r.keys.keys() {
                    branch.keys.insert(branch.keys.len(), k, &[])?;
                }
                branch.children.extend_from_slice(&r.children);
                Self::Branch(branch)
            }
            _ => return Err(corrupt()),
        })
    }

    /// The size [`join`](Self::join) would give.
    pub(crate) fn joined_size(left: &Self, sep: &[u8], right: &Self) -> usize {
        match (left, right) {
            (Self::Leaf(l), Self::Leaf(r)) => l.joined_leaf_size(r),
            _ => left
                .encoded_size()
                .saturating_add(right.encoded_size())
                .saturating_sub(HEADER)
                .saturating_add(KEY_LEN)
                .saturating_add(sep.len()),
        }
    }

    pub(crate) const fn is_leaf(&self) -> bool {
        matches!(self, Self::Leaf(_))
    }

    /// Key `i` of a leaf.
    pub(crate) fn key(&self, i: usize) -> &[u8] {
        match self {
            Self::Leaf(leaf) => leaf.key(i),
            Self::Branch(_) => &[],
        }
    }

    /// Value `i` of a leaf.
    pub(crate) fn value(&self, i: usize) -> &[u8] {
        match self {
            Self::Leaf(leaf) => leaf.value(i),
            Self::Branch(_) => &[],
        }
    }

    /// Whether this is a leaf ending in `key`.
    pub(crate) fn last_key_is(&self, key: &[u8]) -> bool {
        matches!(self, Self::Leaf(leaf) if leaf.last_key() == key)
    }
}

/// `vlen` as a leaf page stores it; see the module docs.
fn stored_vlen(value: &[u8]) -> usize {
    let tag = value.first().map_or(0, |&b| usize::from(b));
    value.len().saturating_sub(1).saturating_mul(2) | tag
}

/// Bytes of an entry's two lengths. The tag stored with the second never
/// makes it longer.
fn lens_size(klen: usize, vlen: usize) -> usize {
    varint_len(klen).saturating_add(varint_len(vlen.saturating_sub(1).saturating_mul(2)))
}

fn shared_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(a, b)| a == b).count()
}

/// Groups items into as few parts as fit, of near-equal size: each part
/// ends at the item boundary nearest its share of what is left, so rounding
/// never spills into an extra part. Parts stay within `room` bytes provided
/// every single item fits on its own.
fn pack(sizes: &[usize], room: usize) -> Vec<usize> {
    let room = room.max(1);
    let mut left: usize = sizes.iter().sum();
    let mut parts = left.div_ceil(room).max(1);
    let mut counts = Vec::with_capacity(parts);
    let mut share = left.div_ceil(parts);
    let (mut sum, mut n) = (0usize, 0usize);
    for &size in sizes {
        let full = sum.saturating_add(size) > room;
        if n > 0 && (full || (parts > 1 && sum.saturating_add(size >> 1) >= share)) {
            counts.push(n);
            left = left.saturating_sub(sum);
            parts = parts.saturating_sub(1).max(left.div_ceil(room)).max(1);
            share = left.div_ceil(parts);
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
    right
        .get(..=shared_prefix(left, right))
        .unwrap_or(right)
        .into()
}

#[derive(Clone, Copy, Debug, Default)]
struct Slot {
    off: u32,
    klen: u16,
    vlen: u16,
    /// [`head`] of the key, so searching rarely touches the arena.
    head: u64,
}

crypto::plain!(
    Slot,
    Slot {
        off: 0,
        klen: 0,
        vlen: 0,
        head: 0
    }
);

/// Key bytes in a [`head`].
const HEAD: usize = 8;

/// Bytes the heads of keys from `first` to `last` leave out: those they all
/// share, once that's enough to fill a head with nothing to tell them apart.
fn skip(first: &[u8], last: &[u8]) -> usize {
    Some(shared_prefix(first, last))
        .filter(|&shared| shared >= HEAD)
        .unwrap_or(0)
}

/// The eight key bytes after the first `skip` as a number, zero-padded: heads
/// that differ order their keys, equal ones need the full comparison.
fn head(key: &[u8], skip: usize) -> u64 {
    let rest = key.get(skip..).unwrap_or_default();
    if let Some(bytes) = rest.first_chunk() {
        return u64::from_be_bytes(*bytes);
    }
    let mut bytes = [0; HEAD];
    for (b, k) in bytes.iter_mut().zip(rest) {
        *b = *k;
    }
    u64::from_be_bytes(bytes)
}

/// Sorted entries whose bytes live in one arena: for a branch read from
/// disk, the page buffer itself; for a leaf, its keys and values expanded.
/// Leaves hold entries; branches hold their keys here with empty values.
#[derive(Debug, Default)]
pub(crate) struct Entries {
    arena: Wiped<u8>,
    slots: Wiped<Slot>,
    /// Bytes of keys and values still referenced by `slots`.
    live: usize,
    /// Sum of [`lens_size`] over the entries; only meaningful for leaves.
    lens: usize,
    /// Bytes all keys share that the heads in `slots` leave out.
    skip: usize,
}

impl Slot {
    /// Bytes of the key and the value, which lie next to each other.
    fn len(self) -> usize {
        usize::from(self.klen).saturating_add(usize::from(self.vlen))
    }

    fn lens_size(self) -> usize {
        lens_size(usize::from(self.klen), usize::from(self.vlen))
    }

    /// Bytes of a leaf this takes up if its keys share `prefix` bytes, or its
    /// share of [`MAX_EXPANSION`] pages in memory if that's more. The key's
    /// length is counted whole, which is never less than for its suffix.
    fn share(self, prefix: usize) -> usize {
        self.lens_size()
            .saturating_add(usize::from(self.klen).saturating_sub(prefix))
            .saturating_add(usize::from(self.vlen).saturating_sub(1))
            .max(self.len().div_ceil(MAX_EXPANSION))
    }
}

fn entry(arena: &[u8], s: Slot) -> (&[u8], &[u8]) {
    arena
        .get(usize_from(s.off)..)
        .and_then(|rest| rest.split_at_checked(usize::from(s.klen)))
        .map(|(k, rest)| (k, rest.get(..usize::from(s.vlen)).unwrap_or_default()))
        .unwrap_or_default()
}

impl Clone for Entries {
    /// Keeps room for a few changes, as copies are made to be changed: an
    /// exact fit would be copied again by the first one.
    fn clone(&self) -> Self {
        let mut arena = Wiped(Vec::with_capacity(with_slack(self.arena.len())));
        arena.extend_from_slice(&self.arena);
        let mut slots = Wiped(Vec::with_capacity(with_slack(self.slots.len())));
        slots.extend_from_slice(&self.slots);
        Self {
            arena,
            slots,
            ..*self
        }
    }
}

const fn with_slack(len: usize) -> usize {
    len.saturating_add(len >> 2)
}

impl Entries {
    fn with_capacity(entries: usize, bytes: usize) -> Self {
        Self {
            arena: Wiped(Vec::with_capacity(with_slack(bytes))),
            slots: Wiped(Vec::with_capacity(with_slack(entries))),
            ..Self::default()
        }
    }

    /// Keys listed by length from `table` on, followed by their bytes.
    fn decode_keys(page: Wiped<u8>, table: usize, count: usize) -> Result<Self> {
        let table_end = KEY_LEN
            .checked_mul(count)
            .and_then(|n| n.checked_add(table))
            .ok_or_else(corrupt)?;
        let mut r = Reader::new(page.get(table..table_end).ok_or_else(corrupt)?);
        let mut slots = Wiped(Vec::with_capacity(count));
        let (mut off, mut live) = (table_end, 0usize);
        for _ in 0..count {
            let klen = r.u16()?;
            let key = page
                .get(off..off.saturating_add(usize::from(klen)))
                .ok_or_else(corrupt)?;
            slots.push(Slot {
                off: u32::try_from(off).map_err(|_| corrupt())?,
                klen,
                vlen: 0,
                head: head(key, 0),
            });
            off = off.saturating_add(usize::from(klen));
            live = live.saturating_add(usize::from(klen));
        }
        let mut entries = Self {
            arena: page,
            slots,
            live,
            ..Self::default()
        };
        entries.check_sorted()?;
        entries.rehead();
        Ok(entries)
    }

    fn decode_leaf(page: &[u8], count: usize) -> Result<Self> {
        let mut r = Reader::new(page.get(HEADER..).ok_or_else(corrupt)?);
        let prefix = r.short_bytes()?;
        // Until the entries are copied below, `off` holds their values' tags.
        let mut slots = Wiped(Vec::with_capacity(count));
        let mut size = 0usize;
        for _ in 0..count {
            let (suffix, stored) = (r.varint()?, r.varint()?);
            let slot = Slot {
                off: u32::from(stored & 1 != 0),
                klen: u16::try_from(prefix.len().saturating_add(suffix)).map_err(|_| corrupt())?,
                vlen: u16::try_from((stored >> 1).saturating_add(1)).map_err(|_| corrupt())?,
                head: 0,
            };
            size = size.saturating_add(slot.len());
            slots.push(slot);
        }
        // Bounded, as a corrupt length must not reserve unbounded memory.
        // Writers keep leaves within this, but the entries below can outgrow
        // it by up to `count` copies of the prefix on a page they didn't write.
        let mut arena = Wiped(Vec::with_capacity(
            size.min(page.len().saturating_mul(MAX_EXPANSION)),
        ));
        let skip = skip(prefix, prefix);
        let mut lens = 0usize;
        for slot in slots.iter_mut() {
            let suffix = r.take(usize::from(slot.klen).saturating_sub(prefix.len()))?;
            let value = r.take(usize::from(slot.vlen).saturating_sub(1))?;
            let tag = u8::from(slot.off != 0);
            slot.off = u32::try_from(arena.len()).map_err(|_| corrupt())?;
            arena.extend_from_slice(prefix);
            arena.extend_from_slice(suffix);
            arena.push(tag);
            arena.extend_from_slice(value);
            slot.head = head(entry(&arena, *slot).0, skip);
            lens = lens.saturating_add(slot.lens_size());
        }
        let entries = Self {
            live: arena.len(),
            arena,
            slots,
            lens,
            skip,
        };
        entries.check_sorted()?;
        Ok(entries)
    }

    fn check_sorted(&self) -> Result<()> {
        let key = |s: &Slot| entry(&self.arena, *s).0;
        let ascends = |a: &Slot, b: &Slot| a.head < b.head || key(a) < key(b);
        if self.slots.is_sorted_by(ascends) {
            Ok(())
        } else {
            Err(corrupt())
        }
    }

    fn encode_leaf(&self, out: &mut Vec<u8>) -> Result<()> {
        let prefix = self.key(0).get(..self.prefix_len()).unwrap_or_default();
        out.put_u8(LEAF);
        out.put_u8(0);
        out.put_u16(u16::try_from(self.slots.len()).map_err(|_| overflow())?);
        out.put_short_bytes(prefix)?;
        for (k, v) in self.entries() {
            if !matches!(v.first(), Some(0 | 1)) {
                return Err(corrupt());
            }
            out.put_varint(k.len().saturating_sub(prefix.len()));
            out.put_varint(stored_vlen(v));
        }
        for (k, v) in self.entries() {
            out.extend_from_slice(k.get(prefix.len()..).unwrap_or_default());
            out.extend_from_slice(v.get(1..).unwrap_or_default());
        }
        Ok(())
    }

    /// Bytes shared by every key: those of the first and last, as they sort.
    fn prefix_len(&self) -> usize {
        let (Some(first), Some(last)) = (self.slots.first(), self.slots.last()) else {
            return 0;
        };
        // Heads that differ tell without reading the keys.
        let equal_bits = (first.head ^ last.head).leading_zeros();
        if equal_bits == u64::BITS {
            return shared_prefix(self.key(0), self.last_key());
        }
        self.skip
            .saturating_add(usize_from(equal_bits >> 3))
            .min(usize::from(first.klen))
            .min(usize::from(last.klen))
    }

    /// Bytes on its page, or its share of [`MAX_EXPANSION`] pages in memory
    /// if that's more.
    fn leaf_size(&self) -> usize {
        Self::size_with_prefix(self.prefix_len(), self.slots.len(), self.lens, self.live)
            .max(self.live.div_ceil(MAX_EXPANSION))
    }

    fn joined_leaf_size(&self, right: &Self) -> usize {
        let last = right.last_key();
        let prefix = if self.slots.is_empty() {
            right.prefix_len()
        } else if right.slots.is_empty() {
            self.prefix_len()
        } else {
            shared_prefix(self.key(0), last)
        };
        let live = self.live.saturating_add(right.live);
        Self::size_with_prefix(
            prefix,
            self.slots.len().saturating_add(right.slots.len()),
            self.lens.saturating_add(right.lens),
            live,
        )
        .max(live.div_ceil(MAX_EXPANSION))
    }

    /// `live` counts each key's prefix and value's tag, which pages drop.
    const fn size_with_prefix(prefix: usize, count: usize, lens: usize, live: usize) -> usize {
        LEAF_HEADER
            .saturating_add(prefix)
            .saturating_add(lens)
            .saturating_add(live)
            .saturating_sub(count.saturating_mul(prefix.saturating_add(1)))
    }

    const fn mem_size(&self) -> usize {
        self.arena
            .0
            .capacity()
            .saturating_add(self.slots.0.capacity().saturating_mul(size_of::<Slot>()))
    }

    pub(crate) const fn len(&self) -> usize {
        self.slots.0.len()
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
        if self.skip > 0 {
            let (shared, start) = (self.key(0).get(..self.skip), key.get(..self.skip));
            match Some(start.unwrap_or(key)).cmp(&shared) {
                Ordering::Less => return Err(0),
                Ordering::Greater => return Err(self.len()),
                Ordering::Equal => {}
            }
        }
        let target = head(key, self.skip);
        let headed = HEAD.saturating_add(self.skip);
        self.slots.binary_search_by(|&s| {
            s.head.cmp(&target).then_with(|| {
                if usize::from(s.klen) <= headed && key.len() <= headed {
                    // Equal but for the padding, so the shorter sorts first.
                    usize::from(s.klen).cmp(&key.len())
                } else {
                    entry(&self.arena, s).0.cmp(key)
                }
            })
        })
    }

    pub(crate) fn insert(&mut self, at: usize, key: &[u8], value: &[u8]) -> Result<()> {
        if at > self.slots.len() {
            return Err(corrupt());
        }
        let slot = self.push(key, value)?;
        self.slots.insert(at, slot);
        // A key between two others starts as they do.
        let (first, last) = (at == 0, at.saturating_add(1) == self.len());
        if first && last || (first || last) && !self.shares_skipped(key, usize::from(first)) {
            self.rehead();
        }
        Ok(())
    }

    /// Whether `key` starts with the bytes the head of key `other` leaves out.
    fn shares_skipped(&self, key: &[u8], other: usize) -> bool {
        self.skip == 0 || key.get(..self.skip) == self.key(other).get(..self.skip)
    }

    /// Has heads leave out what the first and the last key share now.
    fn rehead(&mut self) {
        let skip = skip(self.key(0), self.last_key());
        if skip == self.skip {
            return;
        }
        self.skip = skip;
        for slot in self.slots.iter_mut() {
            slot.head = head(entry(&self.arena, *slot).0, skip);
        }
    }

    /// Replaces the value at `at`.
    pub(crate) fn replace(&mut self, at: usize, value: &[u8]) -> Result<()> {
        let old = *self.slots.get(at).ok_or_else(corrupt)?;
        let vlen = u16::try_from(value.len()).map_err(|_| overflow())?;
        let fits = vlen <= old.vlen;
        if !fits {
            self.reserve(usize::from(old.klen).saturating_add(value.len()));
        }
        // Reserving may have compacted the arena, moving the key.
        let slot = self.slots.get_mut(at).ok_or_else(corrupt)?;
        let key_start = usize_from(slot.off);
        let key_end = key_start.saturating_add(usize::from(slot.klen));
        if fits {
            self.arena
                .get_mut(key_end..key_end.saturating_add(value.len()))
                .ok_or_else(corrupt)?
                .copy_from_slice(value);
        } else {
            if key_end > self.arena.len() {
                return Err(corrupt());
            }
            slot.off = u32::try_from(self.arena.len()).map_err(|_| overflow())?;
            self.arena.extend_from_within(key_start..key_end);
            self.arena.extend_from_slice(value);
        }
        slot.vlen = vlen;
        let new = *slot;
        self.discount(old);
        self.count(new);
        Ok(())
    }

    /// Removes the entry at `at`.
    pub(crate) fn remove(&mut self, at: usize) -> Result<()> {
        if at >= self.slots.len() {
            return Err(corrupt());
        }
        let slot = self.slots.remove(at);
        self.discount(slot);
        Ok(())
    }

    fn count(&mut self, slot: Slot) {
        self.live = self.live.saturating_add(slot.len());
        self.lens = self.lens.saturating_add(slot.lens_size());
    }

    fn discount(&mut self, slot: Slot) {
        self.live = self.live.saturating_sub(slot.len());
        self.lens = self.lens.saturating_sub(slot.lens_size());
    }

    fn push(&mut self, key: &[u8], value: &[u8]) -> Result<Slot> {
        let klen = u16::try_from(key.len()).map_err(|_| overflow())?;
        let vlen = u16::try_from(value.len()).map_err(|_| overflow())?;
        self.reserve(key.len().saturating_add(value.len()));
        let slot = Slot {
            off: u32::try_from(self.arena.len()).map_err(|_| overflow())?,
            klen,
            vlen,
            head: head(key, self.skip),
        };
        self.arena.extend_from_slice(key);
        self.arena.extend_from_slice(value);
        self.count(slot);
        Ok(slot)
    }

    /// Adds entries of `from`, given by their slots, which sort after these
    /// and share the bytes heads leave out here.
    fn append(&mut self, from: &Self, slots: &[Slot]) -> Result<()> {
        self.reserve(slots.iter().map(|s| s.len()).sum());
        let end = |s: &Slot| usize_from(s.off).saturating_add(s.len());
        // Entries lying next to each other, as most do, are copied together.
        for run in slots.chunk_by(|a, b| end(a) == usize_from(b.off)) {
            let (Some(first), Some(last)) = (run.first(), run.last()) else {
                continue;
            };
            let start = u32::try_from(self.arena.len()).map_err(|_| overflow())?;
            let bytes = from.arena.get(usize_from(first.off)..end(last));
            self.arena.extend_from_slice(bytes.ok_or_else(corrupt)?);
            for slot in run {
                self.count(*slot);
                let head = if from.skip == self.skip {
                    slot.head
                } else {
                    head(entry(&from.arena, *slot).0, self.skip)
                };
                self.slots.push(Slot {
                    off: start.saturating_add(slot.off.saturating_sub(first.off)),
                    head,
                    ..*slot
                });
            }
        }
        Ok(())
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
        let mut arena = Wiped(Vec::with_capacity(need.saturating_add(need >> 1)));
        for slot in self.slots.iter_mut() {
            let (k, v) = entry(&self.arena, *slot);
            let off = u32::try_from(arena.len());
            arena.extend_from_slice(k);
            arena.extend_from_slice(v);
            // `arena` is no larger than the old one, whose offsets fit.
            slot.off = off.unwrap_or(u32::MAX);
        }
        self.arena = arena;
    }

    /// Copies the entries of `from`, leaves in key order, into ones that take
    /// `counts` of them each.
    fn regroup(from: &[&Self], counts: &[usize]) -> Result<Vec<Self>> {
        let mut start = 0usize;
        counts
            .iter()
            .map(|&n| {
                let runs = || Self::runs(from, start, n);
                let bytes = runs().flat_map(|(_, slots)| slots).map(|s| s.len()).sum();
                let mut part = Self::with_capacity(n, bytes);
                let first = runs().find_map(|(leaf, slots)| Some((leaf, slots.first()?)));
                let last = runs().filter_map(|(leaf, slots)| Some((leaf, slots.last()?)));
                if let (Some((a, &first)), Some((b, &last))) = (first, last.last()) {
                    part.skip = skip(entry(&a.arena, first).0, entry(&b.arena, last).0);
                }
                for (leaf, slots) in runs() {
                    part.append(leaf, slots)?;
                }
                start = start.saturating_add(n);
                Ok(part)
            })
            .collect()
    }

    /// The part of each leaf in `from` that `n` entries from the `start`th of
    /// them all take in.
    fn runs<'a>(
        from: &'a [&'a Self],
        mut start: usize,
        mut n: usize,
    ) -> impl Iterator<Item = (&'a Self, &'a [Slot])> {
        from.iter().map(move |leaf| {
            let (_, rest) = leaf.slots.split_at(start.min(leaf.len()));
            let (taken, _) = rest.split_at(n.min(rest.len()));
            start = start.saturating_sub(leaf.len());
            n = n.saturating_sub(taken.len());
            (*leaf, taken)
        })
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

    fn decode(page: Wiped<u8>, nkeys: usize) -> Result<Self> {
        let sealed = page.get(1).is_some_and(|&flag| flag != 0);
        let ptr_len = if sealed {
            NodePtr::SEALED_LEN
        } else {
            NodePtr::LEN
        };
        let children_end = nkeys
            .checked_add(1)
            .and_then(|n| n.checked_mul(ptr_len))
            .and_then(|n| n.checked_add(HEADER))
            .ok_or_else(corrupt)?;
        let mut r = Reader::new(page.get(HEADER..children_end).ok_or_else(corrupt)?);
        let children = (0..=nkeys)
            .map(|_| NodePtr::decode(&mut r, sealed))
            .collect::<Result<Vec<_>>>()?;
        let keys = Entries::decode_keys(page, children_end, nkeys)?;
        Ok(Self { keys, children })
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.children.len() != self.keys.len().saturating_add(1) {
            return Err(corrupt());
        }
        out.put_u8(BRANCH);
        out.put_u8(u8::from(self.ptr_len() == NodePtr::SEALED_LEN));
        out.put_u16(u16::try_from(self.keys.len()).map_err(|_| overflow())?);
        for child in &self.children {
            child.encode(out);
        }
        for s in self.keys.slots.iter() {
            out.put_u16(s.klen);
        }
        for key in self.keys.keys() {
            out.extend_from_slice(key);
        }
        Ok(())
    }

    /// All pointers of a tree have one size.
    fn ptr_len(&self) -> usize {
        self.children
            .first()
            .map_or(NodePtr::LEN, NodePtr::encoded_len)
    }

    /// Each child's pointer plus the key to its left.
    fn child_sizes(&self) -> impl Iterator<Item = usize> {
        let left_keys = std::iter::once(None).chain(self.keys.keys().map(Some));
        let ptr_len = self.ptr_len();
        left_keys.map(move |k| {
            k.map_or(0, |k| k.len().saturating_add(KEY_LEN))
                .saturating_add(ptr_len)
        })
    }

    fn encoded_size(&self) -> usize {
        self.ptr_len()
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

    /// A random leaf, with keys sharing a prefix and values tagged as
    /// tables tag them.
    fn random_leaf(cap: usize) -> Entries {
        let prefix: Vec<u8> = (0..rand::random_range(0..12))
            .map(|_| rand::random())
            .collect();
        let (mut leaf, mut keys) = (Entries::default(), std::collections::BTreeSet::new());
        for _ in 0..rand::random_range(0..80) {
            let suffix: Vec<u8> = (0..rand::random_range(0..12))
                .map(|_| rand::random_range(0..4))
                .collect();
            keys.insert([prefix.as_slice(), &suffix].concat());
        }
        for key in keys {
            let tag = u8::from(rand::random_bool(0.1));
            let mut value = vec![tag; rand::random_range(1..200)];
            rand::fill(&mut value[1..]);
            leaf.insert(leaf.len(), &key, &value).unwrap();
            if leaf.leaf_size() > cap {
                leaf.remove(leaf.len() - 1).unwrap();
                break;
            }
        }
        leaf
    }

    /// Leaves survive the page encoding, and the size a leaf reports is an
    /// upper bound that lies within two bytes per entry of the truth: page
    /// space is accounted for, and only rarely wasted.
    #[test]
    fn leaves_round_trip_with_exact_sizes() {
        const PAGE: usize = 4096;
        for _ in 0..2000 {
            let leaf = Node::Leaf(random_leaf(PAGE));
            let Node::Leaf(entries) = &leaf else {
                unreachable_leaf();
            };
            let page = leaf.encode(PAGE).unwrap();
            let used = page.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
            let size = leaf.encoded_size();
            assert!(used <= size, "{used} > {size}");
            assert!(size <= PAGE);

            let Node::Leaf(decoded) = Node::decode(Wiped(page)).unwrap() else {
                unreachable_leaf();
            };
            assert_eq!(
                decoded.entries().collect::<Vec<_>>(),
                entries.entries().collect::<Vec<_>>()
            );
            assert_eq!(leaf.encoded_size(), Node::Leaf(decoded).encoded_size());
        }
    }

    /// Lookups find what a sorted map does, though heads leave out what the
    /// keys share: as keys come and go, and across splits, joins and pages.
    #[test]
    fn searches_like_a_map() {
        const PAGE: usize = 4096;
        for _ in 0..200 {
            // Mostly equal bytes, so prefixes grow long and lengths decide.
            let shared = rand::random_range(0..30);
            let key = || {
                let stray = rand::random_bool(0.02);
                let shared = if stray { shared >> 1 } else { shared };
                let mut key = vec![7; shared];
                key.extend((0..rand::random_range(0..12)).map(|_| rand::random_range(0..3_u8)));
                key
            };
            let mut leaf = Entries::default();
            let mut map = std::collections::BTreeMap::new();
            for _ in 0..rand::random_range(1..300) {
                let (key, value) = (key(), vec![0; rand::random_range(1..20)]);
                match leaf.search(&key) {
                    Ok(at) if rand::random_bool(0.5) => {
                        leaf.remove(at).unwrap();
                        map.remove(&key).unwrap();
                    }
                    Ok(at) => {
                        leaf.replace(at, &value).unwrap();
                        map.insert(key, value).unwrap();
                    }
                    Err(at) => {
                        leaf.insert(at, &key, &value).unwrap();
                        assert_eq!(map.insert(key, value), None);
                    }
                }
            }
            let check = |leaf: &Entries, model: &[(&Vec<u8>, &Vec<u8>)]| {
                let prefix = shared_prefix(leaf.key(0), leaf.last_key());
                assert_eq!(leaf.prefix_len(), prefix);
                let held: Vec<_> = leaf
                    .entries()
                    .map(|(k, v)| (k.to_vec(), v.to_vec()))
                    .collect();
                assert!(held.iter().map(|(k, v)| (k, v)).eq(model.iter().copied()));
                for key in (0..50)
                    .map(|_| key())
                    .chain(held.iter().map(|(k, _)| k.clone()))
                {
                    let expected = model.binary_search_by(|(k, _)| (*k).cmp(&key));
                    assert_eq!(leaf.search(&key), expected, "{key:?}");
                }
            };
            let model: Vec<_> = map.iter().collect();
            check(&leaf, &model);
            if model.len() < 2 {
                continue;
            }
            let at = rand::random_range(1..model.len());
            let parts = Entries::regroup(&[&leaf], &[at, model.len() - at]).unwrap();
            let [left, right] = parts.try_into().unwrap();
            check(&left, &model[..at]);
            check(&right, &model[at..]);
            let joined = Node::join(&Node::Leaf(left), &[], &Node::Leaf(right)).unwrap();
            let Node::Leaf(leaf) = &joined else {
                unreachable_leaf();
            };
            check(leaf, &model);
            if joined.encoded_size() <= PAGE {
                let page = Wiped(joined.encode(PAGE).unwrap());
                let Node::Leaf(leaf) = Node::decode(page).unwrap() else {
                    unreachable_leaf();
                };
                check(&leaf, &model);
            }
        }
    }

    fn unreachable_leaf() -> ! {
        panic!("not a leaf")
    }

    /// Items that fill two pages take two: rounding each part down used to
    /// spill the remainder into a nearly empty third, on almost every split.
    #[test]
    fn pack_uses_the_fewest_parts() {
        for _ in 0..5000 {
            let sizes: Vec<usize> = (0..rand::random_range(20..80))
                .map(|_| rand::random_range(90..110))
                .collect();
            let total: usize = sizes.iter().sum();
            let room = (total >> 1) + rand::random_range(110..400);
            let counts = pack(&sizes, room);
            assert_eq!(counts.iter().sum::<usize>(), sizes.len());
            let [first, _] = counts[..] else {
                panic!("{counts:?}");
            };
            let (left, right) = sizes.split_at(first);
            assert!(left.iter().sum::<usize>() <= room);
            assert!(right.iter().sum::<usize>() <= room);
        }
    }

    /// Whatever the entries, the parts of a split fit their pages.
    #[test]
    fn split_parts_fit() {
        const PAGE: usize = 4096;
        for _ in 0..1000 {
            let (a, b) = (random_leaf(PAGE), random_leaf(PAGE));
            let (a, b) = if a.last_key() < b.key(0) {
                (a, b)
            } else {
                continue;
            };
            if a.joined_leaf_size(&b) <= PAGE {
                continue;
            }
            let entries = [&a, &b].map(|leaf| leaf.entries().collect::<Vec<_>>());
            let (parts, seps) = Node::spread(&[&a, &b], PAGE).unwrap();
            let held = parts.iter().flat_map(|part| match part {
                Node::Leaf(leaf) => leaf.entries(),
                Node::Branch(_) => unreachable_leaf(),
            });
            assert!(held.eq(entries.concat()));
            assert_eq!(parts.len(), seps.len() + 1);
            for part in &parts {
                assert!(part.encoded_size() <= PAGE);
                part.encode(PAGE).unwrap();
            }
        }
    }

    /// Keys that differ only past a long shared prefix split by what they
    /// take in memory, which their page alone would let grow many times over.
    #[test]
    fn long_prefixes_bound_a_leaf_in_memory() {
        const PAGE: usize = 65536;
        let prefix: Vec<u8> = (0..crate::btree::max_entry(PAGE) - 2)
            .map(|_| rand::random())
            .collect();
        let mut leaf = Entries::default();
        for i in 0..rand::random_range(200..2000_u16) {
            let key = [prefix.as_slice(), &i.to_be_bytes()].concat();
            leaf.insert(leaf.len(), &key, &[0]).unwrap();
        }
        let (parts, _) = Node::Leaf(leaf).split(PAGE).unwrap().unwrap();
        for part in parts {
            let decoded = Node::decode(Wiped(part.encode(PAGE).unwrap())).unwrap();
            assert!(decoded.mem_size() <= MAX_EXPANSION * PAGE + PAGE);
        }
    }

    /// The separator sorts after `left`, at or before `right`, and is a
    /// prefix of `right`, including for long shared prefixes.
    #[test]
    fn separator_splits_between() {
        for _ in 0..2000 {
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
