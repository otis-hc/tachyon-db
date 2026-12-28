//! Pages: the buffer pool, the allocator, logging changes, and checkpoints.
//!
//! A page changes only under its frame's write lock, which is held from
//! before its record is appended until the frame holds the new node, so a
//! checkpoint that starts in between finds the change when it reads the frame.
//! Data pages reach the disk only through checkpoints, so the check of every
//! page on disk is in `meta.tachyon` or, until the checkpoint writing it
//! finishes, in `pending`.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, RwLock, RwLockWriteGuard,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

use super::{
    meta::{Control, Meta},
    mvcc::Xact,
    vacuum::DeadRows,
    wal::{Record, Wal},
};
use crate::{
    Error, Result,
    btree::Node,
    crypto::Wiped,
    io::PageWrite,
    num::{add, lock, mul, read, to_u64, to_usize, try_lock, write},
    pager::{NodePtr, PageMap, Pager},
};

pub(crate) struct FrameData {
    pub(crate) node: Arc<Node>,
    pub(crate) dirty: bool,
    /// Epoch of the last image of this page in the log.
    pub(crate) imaged: u64,
}

impl FrameData {
    /// Marks the page clean if it still holds `node`; returns whether it did.
    fn clean(&mut self, node: &Arc<Node>) -> bool {
        let clean = self.dirty && Arc::ptr_eq(&self.node, node);
        if clean {
            self.dirty = false;
        }
        clean
    }
}

pub(crate) struct Frame {
    pub(crate) data: RwLock<FrameData>,
    used: AtomicBool,
}

impl Frame {
    fn new(node: Node, dirty: bool, imaged: u64) -> Arc<Self> {
        Arc::new(Self {
            data: RwLock::new(FrameData {
                node: Arc::new(node),
                dirty,
                imaged,
            }),
            used: AtomicBool::new(true),
        })
    }
}

/// Free extents and who holds what.
#[derive(Debug, Default)]
pub(crate) struct Space {
    pub(crate) next: u64,
    pub(crate) free: BTreeMap<u64, u64>,
    /// Pages taken by running transactions, freed if they abort.
    pub(crate) owned: BTreeMap<u64, Vec<(u64, u64)>>,
    pub(crate) trees: BTreeMap<u64, u64>,
    /// Transactions with a commit record that are still running.
    pub(crate) committing: BTreeSet<u64>,
    /// Extents given back so far, and how many of those the log has made
    /// durable: pages given back are written over only after that.
    pub(crate) gave: u64,
    pub(crate) gave_durable: u64,
}

const fn bad_space() -> Error {
    Error::Corruption("page allocations disagree")
}

impl Space {
    pub(crate) fn take(&mut self, pages: u64) -> Result<u64> {
        let fit = self.free.iter().find(|&(_, &len)| len >= pages);
        let Some((&start, &len)) = fit else {
            let start = self.next;
            self.next = add(start, pages)?;
            return Ok(start);
        };
        self.free.remove(&start);
        if len > pages {
            self.free
                .insert(add(start, pages)?, len.saturating_sub(pages));
        }
        Ok(start)
    }

    /// Takes the given pages, which must be free, as replay does.
    pub(crate) fn take_at(&mut self, start: u64, pages: u64) -> Result<()> {
        let end = add(start, pages)?;
        if start >= self.next {
            if start > self.next {
                self.free.insert(self.next, start.saturating_sub(self.next));
            }
            self.next = end;
            return Ok(());
        }
        let (&at, &len) = self
            .free
            .range(..=start)
            .next_back()
            .ok_or_else(bad_space)?;
        let free_end = add(at, len)?;
        if free_end < end {
            return Err(bad_space());
        }
        self.free.remove(&at);
        if at < start {
            self.free.insert(at, start.saturating_sub(at));
        }
        if end < free_end {
            self.free.insert(end, free_end.saturating_sub(end));
        }
        Ok(())
    }

    pub(crate) fn is_free(&self, start: u64, pages: u64) -> Result<bool> {
        let end = add(start, pages)?;
        if start >= self.next {
            return Ok(true);
        }
        let Some((&at, &len)) = self.free.range(..=start).next_back() else {
            return Ok(false);
        };
        let free_end = add(at, len)?;
        Ok(free_end >= end)
    }

    pub(crate) fn give(&mut self, start: u64, pages: u64) -> Result<()> {
        let (mut start, mut end) = (start, add(start, pages)?);
        if pages == 0 || start <= super::COUNTS || end > self.next {
            return Err(bad_space());
        }
        // The last free run starting before `end` must end before this one.
        let before = self.free.range(..end).next_back();
        let mut adjacent = None;
        if let Some((&at, &len)) = before {
            let past = add(at, len)?;
            if past > start {
                return Err(bad_space());
            }
            if past == start {
                adjacent = Some(at);
            }
        }
        for extents in self.owned.values_mut() {
            cut(extents, start, end);
        }
        if let Some(at) = adjacent {
            self.free.remove(&at);
            start = at;
        }
        if let Some(len) = self.free.remove(&end) {
            end = add(end, len)?;
        }
        if end == self.next {
            self.next = start;
        } else {
            self.free.insert(start, end.saturating_sub(start));
        }
        self.gave = self.gave.saturating_add(1);
        Ok(())
    }
}

/// Takes the pages `start..end` out of `extents`.
fn cut(extents: &mut Vec<(u64, u64)>, start: u64, end: u64) {
    let overlaps = |&(s, len): &(u64, u64)| s < end && s.saturating_add(len) > start;
    if !extents.iter().any(overlaps) {
        return;
    }
    let parts = extents.iter().flat_map(|&(s, len)| {
        let (e, after) = (s.saturating_add(len), s.max(end));
        [
            (s, start.min(e).saturating_sub(s)),
            (after, e.saturating_sub(after)),
        ]
    });
    *extents = parts.filter(|&(_, len)| len > 0).collect();
}

/// Pages and their log, shared by every transaction.
pub(crate) struct Store {
    pub(crate) pager: Pager,
    pub(crate) wal: Wal,
    pub(crate) meta: Meta,
    pub(crate) xact: Arc<Xact>,
    pub(crate) space: Mutex<Space>,
    pub(crate) generation: u64,
    frames: Mutex<PageMap<Arc<Frame>>>,
    pending: Mutex<PageMap<NodePtr>>,
    latches: Mutex<PageMap<Arc<RwLock<()>>>>,
    /// By page, held while one is read into its frame. A page changes only in
    /// its frame, so no checkpoint writes it between reading its check and it.
    loading: [Mutex<()>; LOADING],
    dirty: AtomicUsize,
    max_frames: usize,
    redo: AtomicU64,
    pub(super) checkpointing: Mutex<()>,
    /// What automatic vacuum has to do.
    pub(super) dead: DeadRows,
}

const LOADING: usize = 64;

/// Log bytes past the last checkpoint's redo point that start another.
const CHECKPOINT_LOG: u64 = 64 << 20;
/// Bytes of changed pages, or of log, that start one in the middle of a
/// transaction. Many times what a commit waits for, as each page changed after
/// a checkpoint is logged whole again.
const TRANSACTION_BYTES: usize = 256 << 20;

impl Store {
    pub(crate) fn new(
        pager: Pager,
        wal: Wal,
        meta: Meta,
        xact: Arc<Xact>,
        space: Space,
        generation: u64,
        cache_bytes: usize,
    ) -> Self {
        let max_frames = cache_bytes
            .checked_div(pager.page_size())
            .unwrap_or(0)
            .max(64);
        Self {
            pager,
            wal,
            meta,
            xact,
            space: Mutex::new(space),
            generation,
            frames: Mutex::default(),
            pending: Mutex::default(),
            latches: Mutex::default(),
            loading: [const { Mutex::new(()) }; LOADING],
            dirty: AtomicUsize::new(0),
            max_frames,
            redo: AtomicU64::new(0),
            checkpointing: Mutex::new(()),
            dead: DeadRows::default(),
        }
    }

    pub(crate) const fn page_size(&self) -> usize {
        self.pager.page_size()
    }

    /// The latch over a tree's structure: shared for changes within a
    /// leaf, exclusive for splits.
    pub(crate) fn latch(&self, root: u64) -> Arc<RwLock<()>> {
        Arc::clone(lock(&self.latches).entry(root).or_default())
    }

    fn cached(&self, page: u64) -> Option<Arc<Frame>> {
        let frame = lock(&self.frames).get(&page).cloned()?;
        frame.used.store(true, Ordering::Relaxed);
        Some(frame)
    }

    pub(crate) fn frame(&self, page: u64) -> Result<Arc<Frame>> {
        if let Some(frame) = self.cached(page) {
            return Ok(frame);
        }
        let slot = to_usize(page)?.checked_rem(LOADING).unwrap_or(0);
        let _loading = self.loading.get(slot).map(lock);
        if let Some(frame) = self.cached(page) {
            return Ok(frame);
        }
        let pending = lock(&self.pending).get(&page).copied();
        let ptr = match pending {
            Some(ptr) => ptr,
            None => self
                .meta
                .check(page)?
                .ok_or(Error::Corruption("page missing from the checks"))?,
        };
        let node = Node::decode(self.pager.read_checked(&ptr)?)?;
        let mut frames = lock(&self.frames);
        let frame = Arc::clone(
            frames
                .entry(page)
                .or_insert_with(|| Frame::new(node, false, 0)),
        );
        self.evict(&mut frames);
        drop(frames);
        Ok(frame)
    }

    /// Drops clean frames nobody holds if there are too many, those used since
    /// the last sweep only in a second one. Dirty ones wait for a checkpoint.
    fn evict(&self, frames: &mut PageMap<Arc<Frame>>) {
        let clean = frames
            .len()
            .saturating_sub(self.dirty.load(Ordering::Relaxed));
        if clean <= self.max_frames {
            return;
        }
        let target = self.max_frames.saturating_sub(self.max_frames >> 3);
        let mut excess = clean.saturating_sub(target);
        for _ in 0..2 {
            frames.retain(|_, frame| {
                if excess == 0
                    || Arc::strong_count(frame) > 1
                    || frame.used.swap(false, Ordering::Relaxed)
                {
                    return true;
                }
                let clean = frame.data.try_read().is_ok_and(|d| !d.dirty);
                if clean {
                    excess = excess.saturating_sub(1);
                }
                !clean
            });
        }
    }

    fn mark_dirty(&self, data: &mut FrameData) {
        if !data.dirty {
            data.dirty = true;
            self.dirty.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Logs `change`, which `xid` has made to a leaf's node, unless it's the
    /// page's first of the epoch, which logs the whole page.
    pub(crate) fn log_leaf(
        &self,
        page: u64,
        data: &mut RwLockWriteGuard<'_, FrameData>,
        xid: u64,
        change: Record,
    ) -> Result<()> {
        let page_size = self.page_size();
        self.wal.append(|epoch| {
            let record = if data.imaged == epoch {
                change
            } else {
                Record::Image {
                    xid,
                    fresh: Vec::new(),
                    pages: vec![(page, image(&data.node, page_size)?)],
                }
            };
            data.imaged = epoch;
            self.mark_dirty(data);
            Ok((vec![record], ()))
        })?;
        Ok(())
    }

    /// Logs a change of several pages as one record: `held` are existing
    /// pages under their frames' write locks, and `build` returns the new
    /// nodes, of those and of pages it takes from the space, with any other
    /// records. Those follow the pages' in the log, so what `build` gives back
    /// it can't take again. `xid` made the change, or 0 if no transaction did.
    pub(crate) fn restructure(
        &self,
        held: &mut [(u64, RwLockWriteGuard<'_, FrameData>)],
        xid: u64,
        build: impl FnOnce(&mut Space) -> Result<(Vec<(u64, Node)>, Vec<Record>)>,
    ) -> Result<()> {
        let page_size = self.page_size();
        self.wal.append(|epoch| {
            let (nodes, extra) = build(&mut lock(&self.space))?;
            let mut fresh = Vec::new();
            let mut images = Vec::with_capacity(nodes.len());
            let mut frames = lock(&self.frames);
            for (page, node) in nodes {
                images.push((page, image(&node, page_size)?));
                let existing = held.iter_mut().find(|(p, _)| *p == page);
                if let Some((_, data)) = existing {
                    data.node = Arc::new(node);
                    data.imaged = epoch;
                    self.mark_dirty(data);
                } else {
                    fresh.push(page);
                    frames.insert(page, Frame::new(node, true, epoch));
                    self.dirty.fetch_add(1, Ordering::Relaxed);
                }
            }
            drop(frames);
            // First: a crash that cuts the log after it only leaks what
            // `extra` frees, while pages freed first would still be in use.
            let mut records = vec![Record::Image {
                xid,
                fresh,
                pages: images,
            }];
            records.extend(extra);
            Ok((records, ()))
        })?;
        Ok(())
    }

    /// Takes `pages` for `xid`'s blob, freed unless it commits: at `at` if
    /// those are free, else elsewhere, and there at least `least` of them.
    /// Returns where they start and how many there are.
    ///
    /// Blob pages are written in place, past the log, so pages given back
    /// are handed out only once the log that gave them back is durable: a
    /// crash could otherwise restore what held them, such as a version
    /// pruned for a commit the crash then lost, over the new bytes.
    pub(crate) fn alloc(
        &self,
        xid: u64,
        pages: u64,
        at: Option<u64>,
        least: u64,
    ) -> Result<(u64, u64)> {
        let (end, (start, pages, gave)) = self.wal.append(|_| {
            let mut space = lock(&self.space);
            let (start, pages) = match at {
                Some(at) if space.is_free(at, pages)? => {
                    space.take_at(at, pages)?;
                    (at, pages)
                }
                _ => {
                    let pages = pages.max(least);
                    (space.take(pages)?, pages)
                }
            };
            space.owned.entry(xid).or_default().push((start, pages));
            let gave = (space.gave > space.gave_durable).then_some(space.gave);
            drop(space);
            let record = Record::Alloc { xid, start, pages };
            Ok((vec![record], (start, pages, gave)))
        })?;
        if let Some(gave) = gave {
            self.sync_log(end, gave)?;
        }
        Ok((start, pages))
    }

    /// Makes the log durable up to `end`, before which it gave back the first
    /// `gave` extents.
    pub(crate) fn sync_log(&self, end: u64, gave: u64) -> Result<()> {
        self.wal.sync(end)?;
        let mut space = lock(&self.space);
        space.gave_durable = space.gave_durable.max(gave);
        drop(space);
        Ok(())
    }

    /// Frees a tree's `pages` and its versions' `blobs`, while no checkpoint
    /// can be writing the pages over what takes them next.
    pub(crate) fn release_tree(
        &self,
        root: u64,
        pages: &[u64],
        blobs: Vec<(u64, u64)>,
    ) -> Result<()> {
        let _no_checkpoint = lock(&self.checkpointing);
        self.wal.append(|_| {
            // Before they are free, or this drops what takes them next.
            self.forget(pages);
            let mut space = lock(&self.space);
            // First, as in `restructure`.
            let mut records = vec![Record::Untree { root }];
            for (start, n) in pages.iter().map(|&p| (p, 1)).chain(blobs) {
                space.give(start, n)?;
                records.push(Record::Free { start, pages: n });
            }
            space.trees.remove(&root);
            drop(space);
            Ok((records, ()))
        })?;
        Ok(())
    }

    pub(crate) fn free(&self, extents: &[(u64, u64)]) -> Result<()> {
        if extents.is_empty() {
            return Ok(());
        }
        self.wal.append(|_| {
            let mut space = lock(&self.space);
            for &(start, pages) in extents {
                space.give(start, pages)?;
            }
            drop(space);
            let records = extents
                .iter()
                .map(|&(start, pages)| Record::Free { start, pages })
                .collect();
            Ok((records, ()))
        })?;
        Ok(())
    }

    /// Logs `xid`'s commit; its pages are its for good. Returns what
    /// [`sync_log`](Self::sync_log) takes to make it durable, which must be
    /// done before anyone sees the commit.
    pub(crate) fn log_commit(&self, xid: u64) -> Result<(u64, u64)> {
        self.wal.append(|_| {
            let mut space = lock(&self.space);
            space.owned.remove(&xid);
            space.committing.insert(xid);
            let gave = space.gave;
            drop(space);
            let synced = Record::Synced {
                upto: self.wal.synced(),
            };
            Ok((vec![synced, Record::Commit { xid }], gave))
        })
    }

    /// Publishes `xid`'s commit. Under the space lock, so a checkpoint
    /// sees it running or committed, never neither.
    pub(crate) fn committed(&self, xid: u64) {
        let mut space = lock(&self.space);
        self.xact.end(xid, false);
        space.committing.remove(&xid);
    }

    /// Logs `xid`'s abort and frees its pages.
    pub(crate) fn abort(&self, xid: u64) -> Result<()> {
        self.wal.append(|_| {
            let mut space = lock(&self.space);
            let owned = space.owned.remove(&xid).unwrap_or_default();
            let mut records = vec![Record::Abort { xid }];
            for (start, pages) in owned {
                space.give(start, pages)?;
                records.push(Record::Free { start, pages });
            }
            drop(space);
            self.xact.end(xid, true);
            Ok((records, ()))
        })?;
        Ok(())
    }

    /// Checkpoints if more than `dirty` pages or `log` bytes of log wait for
    /// it. A failure leaves them longer; the next call tries again.
    fn checkpoint_past(&self, dirty: usize, log: u64) {
        let logged = self.wal.written();
        if self.dirty.load(Ordering::Relaxed) > dirty
            || logged.saturating_sub(self.redo.load(Ordering::Relaxed)) > log
        {
            self.checkpoint(false).ok();
        }
    }

    pub(crate) fn checkpoint_if_due(&self) {
        self.checkpoint_past(self.max_frames >> 1, CHECKPOINT_LOG);
    }

    /// [`checkpoint_if_due`](Self::checkpoint_if_due) between the changes of
    /// a transaction, so a large one doesn't stay in memory whole.
    pub(crate) fn checkpoint_if_full(&self) {
        let pages = TRANSACTION_BYTES.checked_div(self.page_size()).unwrap_or(0);
        self.checkpoint_past(pages, to_u64(TRANSACTION_BYTES));
    }

    /// Writes every dirty page and records where recovery starts. One runs
    /// at a time; with `wait` false, none runs if one already is.
    pub(crate) fn checkpoint(&self, wait: bool) -> Result<()> {
        let _one = if wait {
            lock(&self.checkpointing)
        } else {
            // One that panicked did no more than one that failed.
            let Some(guard) = try_lock(&self.checkpointing) else {
                return Ok(());
            };
            guard
        };
        self.checkpoint_as(false)
    }

    /// Writes the last checkpoint, after which the log isn't needed. Nothing
    /// may use the store any more.
    pub(crate) fn close(&self) -> Result<()> {
        let _one = lock(&self.checkpointing);
        self.checkpoint_as(true)
    }

    fn checkpoint_as(&self, closing: bool) -> Result<()> {
        let (epoch, redo, mut control) = self.wal.begin_checkpoint(|| self.control());
        control.redo = redo;
        #[expect(
            clippy::needless_collect,
            reason = "frees the map's lock before taking frame locks"
        )]
        let frames: Vec<(u64, Arc<Frame>)> = lock(&self.frames)
            .iter()
            .map(|(&page, frame)| (page, Arc::clone(frame)))
            .collect();
        let mut dirty: Vec<(u64, Arc<Frame>, Arc<Node>)> = frames
            .into_iter()
            .filter_map(|(page, frame)| {
                let node = {
                    let data = read(&frame.data);
                    data.dirty.then(|| Arc::clone(&data.node))?
                };
                Some((page, frame, node))
            })
            .collect();
        // Neighbours can be written in one call.
        dirty.sort_unstable_by_key(|&(page, ..)| page);
        self.wal.sync(self.wal.end())?;
        self.wal.check()?;
        // Unique per checkpoint, so no page is sealed twice under one txn.
        let epoch = u32::try_from(epoch).map_err(|_| crate::num::overflow())?;
        let txn = mul(self.generation, 0x1_0000_0000)? | u64::from(epoch);
        let sealer = self.pager.sealer(txn)?;
        for chunk in dirty.chunks(64) {
            let mut writes = Vec::with_capacity(chunk.len());
            let mut ptrs = Vec::with_capacity(chunk.len());
            for (page, _, node) in chunk {
                let mut data = node.encode(self.page_size())?;
                ptrs.push(sealer.seal(*page, &mut data)?);
                writes.push(PageWrite {
                    offset: self.pager.offset(*page)?,
                    data,
                });
            }
            lock(&self.pending).extend(ptrs.iter().map(|ptr| (ptr.page, *ptr)));
            self.pager.write(writes)?;
        }
        self.pager.sync()?;
        for (_, frame, node) in &dirty {
            if write(&frame.data).clean(node) {
                self.dirty.fetch_sub(1, Ordering::Relaxed);
            }
        }
        drop(dirty);
        // All of `pending`, as an earlier checkpoint whose save failed has
        // pages on disk that no frame will write again.
        let checks: Vec<NodePtr> = lock(&self.pending).values().copied().collect();
        self.wal.start_at(redo)?;
        self.meta.save(&control, &checks, closing)?;
        {
            let mut pending = lock(&self.pending);
            for ptr in &checks {
                if pending.get(&ptr.page) == Some(ptr) {
                    pending.remove(&ptr.page);
                }
            }
        }
        self.evict(&mut lock(&self.frames));
        self.redo.store(redo, Ordering::Relaxed);
        self.wal.truncate_below(redo)
    }

    /// The control record as of now, under the log's lock.
    fn control(&self) -> Control {
        // Taken first: see `committed`.
        let space = lock(&self.space);
        let (next_xid, active, aborted) = self.xact.state();
        let running = active
            .into_iter()
            .filter(|x| !space.committing.contains(x))
            .map(|x| (x, space.owned.get(&x).cloned().unwrap_or_default()));
        Control {
            generation: self.generation,
            log_generation: self.generation,
            redo: 0,
            next_xid,
            next_page: space.next,
            free: space.free.iter().map(|(&s, &l)| (s, l)).collect(),
            aborted: aborted.iter().copied().collect(),
            owned: running.collect(),
            trees: space.trees.iter().map(|(&r, &x)| (r, x)).collect(),
        }
    }

    /// Installs pages rebuilt by replay, to be written by the next
    /// checkpoint.
    pub(crate) fn install(&self, pages: PageMap<Node>) {
        self.dirty.fetch_add(pages.len(), Ordering::Relaxed);
        lock(&self.frames).extend(
            pages
                .into_iter()
                .map(|(page, node)| (page, Frame::new(node, true, 0))),
        );
    }

    /// Drops the frames of freed pages.
    pub(crate) fn forget(&self, pages: &[u64]) {
        {
            let mut pending = lock(&self.pending);
            for page in pages {
                pending.remove(page);
            }
        }
        let removed: Vec<Arc<Frame>> = {
            let mut frames = lock(&self.frames);
            pages
                .iter()
                .filter_map(|page| frames.remove(page))
                .collect()
        };
        for frame in removed {
            if std::mem::take(&mut write(&frame.data).dirty) {
                self.dirty.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }
}

/// A node as the log holds it: its page with the trailing zeros cut.
pub(crate) fn image(node: &Node, page_size: usize) -> Result<Vec<u8>> {
    let mut page = node.encode(page_size)?;
    let len = page
        .iter()
        .rposition(|&b| b != 0)
        .map_or(0, |i| i.saturating_add(1));
    page.truncate(len);
    Ok(page)
}

pub(crate) fn from_image(bytes: &[u8], page_size: usize) -> Result<Node> {
    if bytes.len() > page_size {
        return Err(Error::Corruption("page image larger than a page"));
    }
    // Sized up front, so growing it leaves no copy behind.
    let mut page = Wiped(Vec::with_capacity(page_size));
    page.extend_from_slice(bytes);
    page.resize(page_size, 0);
    Node::decode(page)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_overlapping_and_out_of_bounds_frees() {
        let mut space = Space {
            next: 20,
            ..Space::default()
        };
        space.give(10, 3).unwrap();
        for (start, pages) in [(8, 3), (11, 2), (10, 3), (13, 0), (19, 2), (0, 2)] {
            assert!(space.give(start, pages).is_err());
        }
        assert_eq!(space.next, 20);
        assert_eq!(space.free, BTreeMap::from([(10, 3)]));
    }

    /// Taking and giving back pages in random order leaves no overlap and
    /// ends with every page free.
    #[test]
    fn space_hands_out_disjoint_pages() {
        let mut space = Space {
            next: 7,
            ..Space::default()
        };
        let mut taken: Vec<(u64, u64)> = Vec::new();
        for _ in 0..500 {
            if taken.is_empty() || rand::random_bool(0.6) {
                let pages = rand::random_range(1..8);
                let start = space.take(pages).unwrap();
                assert!(
                    taken
                        .iter()
                        .all(|&(s, l)| start + pages <= s || s + l <= start)
                );
                taken.push((start, pages));
            } else {
                let (start, pages) = taken.swap_remove(rand::random_range(0..taken.len()));
                space.give(start, pages).unwrap();
            }
        }
        for (start, pages) in taken {
            space.give(start, pages).unwrap();
        }
        assert_eq!(space.next, 7);
        assert!(space.free.is_empty());
    }
}
