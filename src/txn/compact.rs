//! Compaction: while much of a file is free, commits move what lies past
//! the size its live pages need into the free pages below that size, a little
//! at a time. The end of the file empties, and commits cut it off.
//!
//! Each commit goes on from where the last stopped, table by table in name
//! order and by key within a table, and starts over once it reaches the end.
//! The catalog's leaves are done along with the tables they list.
//!
//! Blobs may not fit the free pages below, or only in more pieces than a
//! reference holds. Once a pass finds nothing it can move, commits leave
//! compaction alone until the free space changes.

use super::write::TxState;
use crate::{
    Result,
    blob::{self, Below, BlobRef, ExtentWriter, Stored, Written},
    btree::{self, WriteSet},
    catalog::TableMeta,
    error::Error,
    num::to_u64,
    pager::{NodePtr, Pager},
};

/// Nodes a commit visits while compacting.
pub(super) const NODES_PER_COMMIT: usize = 64;
/// Blob pages copied per node visited, past the first blob.
const BLOB_PAGES_PER_NODE: u64 = 4;
/// Commits' worth of compaction in a round of [`Db::compact`](crate::Db::compact).
pub(super) const ROUND_COMMITS: usize = 64;
/// Nodes visited per node of the catalog, whose leaves each list many tables.
const CATALOG_SHARE_SHIFT: u32 = 4;
/// Compaction runs while free pages are at least this share of the file.
const FREE_SHARE_SHIFT: u32 = 3;

/// Where the next commit's compaction goes on from: a table, and the lowest
/// key in it not visited yet.
#[derive(Clone, Debug, Default)]
pub(crate) struct Resume {
    table: Box<[u8]>,
    key: Box<[u8]>,
    /// Whether the pass so far has moved anything.
    moved: bool,
    /// The tail's start and the free pages when this pass began.
    began: Option<(u64, u64)>,
    /// The same for the last pass, if it moved nothing.
    stuck: Option<(u64, u64)>,
}

impl Resume {
    /// Tries again even if the last pass moved nothing.
    pub(super) const fn retry(&mut self) {
        self.stuck = None;
    }
}

/// The first page of the tail compaction empties, past which there are as
/// many pages in use as there are free ones before it. `None` while too few
/// pages are free to be worth it: under `min_free`, or under an eighth of the
/// file. Pages freed lately don't count until they can be reused.
///
/// Also `None` while the last commit isn't durable: what a commit moves off
/// stays reserved until then, so moving more only grows the file.
pub(super) fn tail(st: &TxState, min_free: u64) -> Option<u64> {
    let file = st.file.as_ref()?;
    let state = file.state.as_ref()?;
    let (next, free) = {
        let alloc = file.ws.alloc();
        (alloc.next_page(), alloc.free_pages())
    };
    let above = next.saturating_sub(free);
    // The tail can shift a lot during a pass, past what the pass has visited.
    let shifted = |(old_above, old_free): (u64, u64)| {
        above.abs_diff(old_above) >= min_free || free.abs_diff(old_free) >= min_free
    };
    let due = free >= min_free
        && free >= next >> FREE_SHARE_SHIFT
        && state.compact_from.stuck.is_none_or(shifted);
    (due && state.durable_txn == state.meta.txn).then_some(above)
}

/// Moves up to `nodes` nodes, and some blobs, from page `above` on to lower
/// pages, going on from where the last call stopped. Returns whether it
/// reached the end of the last table, so the next call starts over.
pub(super) fn step(pager: &Pager, st: &mut TxState, above: u64, nodes: usize) -> Result<bool> {
    let mut names = Vec::new();
    let file = st.file_mut()?;
    let resume = std::mem::take(&mut file.state.as_mut().ok_or(Error::Poisoned)?.compact_from);
    let began = resume
        .began
        .unwrap_or_else(|| (above, file.ws.alloc().free_pages()));
    let mut progress = resume.moved;
    let unlisted = if let Some(root) = file.catalog {
        let moved = btree::relocate(
            pager,
            &mut file.ws,
            root,
            &resume.table,
            above,
            &mut (nodes >> CATALOG_SHARE_SHIFT),
            &mut |name, _| names.push(name.to_vec()),
        )?;
        progress |= moved.root != root;
        file.catalog = Some(moved.root);
        moved.resume
    } else {
        None
    };
    let mut budget = nodes;
    let mut blob_pages = Budget(to_u64(nodes).saturating_mul(BLOB_PAGES_PER_NODE));
    let mut next = unlisted.map(|table| (table, Box::default()));
    for name in names.into_iter().filter(|name| **name >= *resume.table) {
        let from = if *name == *resume.table {
            &*resume.key
        } else {
            &[]
        };
        let (moved, key) = if budget == 0 {
            (false, Some(from.into()))
        } else {
            table(pager, st, &name, from, above, &mut budget, &mut blob_pages)?
        };
        progress |= moved;
        if let Some(key) = key {
            next = Some((name.into(), key));
            break;
        }
    }
    let finished = next.is_none();
    let resume = match next {
        Some((table, key)) => Resume {
            table,
            key,
            moved: progress,
            began: Some(began),
            stuck: None,
        },
        None => Resume {
            stuck: (!progress).then_some(began),
            ..Resume::default()
        },
    };
    st.file_mut()?
        .state
        .as_mut()
        .ok_or(Error::Poisoned)?
        .compact_from = resume;
    Ok(finished)
}

/// One table's share of a step; returns whether it moved anything, and where to
/// go on from in the table, if the budgets ran out before its end.
fn table(
    pager: &Pager,
    st: &mut TxState,
    name: &[u8],
    from: &[u8],
    above: u64,
    budget: &mut usize,
    blob_pages: &mut Budget,
) -> Result<(bool, Option<Box<[u8]>>)> {
    // Names are written as `str`; damage here is for opening it to report.
    let Ok(name) = std::str::from_utf8(name) else {
        return Ok((false, None));
    };
    let open = st.position(name);
    let meta = if let Some(i) = open {
        st.tables.get(i).map(|t| t.meta.clone())
    } else {
        let file = st.file_ref()?;
        btree::get(&file.ws.view(pager), file.catalog, name.as_bytes())
            .ok()
            .flatten()
            .and_then(|entry| TableMeta::decode(entry.value()).ok())
    };
    let Some(mut meta) = meta else {
        return Ok((false, None));
    };
    let Some(root) = meta.root else {
        return Ok((false, None));
    };
    let mut blobs = Vec::new();
    let moved = btree::relocate(
        pager,
        &mut st.file_mut()?.ws,
        root,
        from,
        above,
        budget,
        &mut |key, value| {
            if let Ok(Stored::Blob(b)) = blob::decode(value)
                && reaches(&b) > above
            {
                blobs.push((key.to_vec(), b));
            }
        },
    )?;
    let mut resume = moved.resume;
    meta.root = Some(moved.root);
    for (key, old) in blobs {
        if blob_pages.0 == 0 {
            resume = Some(key.into());
            break;
        }
        let spent = move_blob(
            pager,
            &mut st.file_mut()?.ws,
            &mut meta.root,
            &key,
            &old,
            above,
        )?;
        blob_pages.0 = blob_pages.0.saturating_sub(spent);
    }
    // Changed tables are what a commit flushes and enters in the catalog.
    let changed = meta.root != Some(root);
    if changed {
        match open {
            Some(i) => st.change(i)?.meta.root = meta.root,
            None => st.adopt(name, meta),
        }
    }
    Ok((changed, resume))
}

/// Blob pages a step may still copy.
struct Budget(u64);

/// The page past a blob's last.
fn reaches(blob: &BlobRef) -> u64 {
    blob.extents
        .iter()
        .map(|e| e.start.saturating_add(e.pages))
        .max()
        .unwrap_or(0)
}

/// Copies a blob into free pages below `above` and points `key` at the copy,
/// unless they can't hold it. Returns the pages it took from the budget.
fn move_blob(
    pager: &Pager,
    ws: &mut WriteSet,
    root: &mut Option<NodePtr>,
    key: &[u8],
    old: &BlobRef,
    above: u64,
) -> Result<u64> {
    let size = old
        .extents
        .iter()
        .fold(0u64, |sum, e| sum.saturating_add(e.pages));
    if !Below(&mut *ws, above).fits(pager, size) {
        return Ok(0);
    }
    let mut writer = ExtentWriter::new();
    let mut batches = blob::Batches::new(pager, old)?;
    loop {
        let bytes = match batches.next() {
            Ok(Some(bytes)) => bytes,
            Ok(None) => break,
            // A damaged blob stays where it is, for its reads to report.
            Err(_) => {
                writer.abort(ws)?;
                return Ok(size);
            }
        };
        if let Err(e) = writer.write(pager, &mut Below(&mut *ws, above), bytes) {
            writer.abort(ws)?;
            return Err(e);
        }
    }
    let copy = writer.finish(pager, &mut Below(&mut *ws, above))?;
    if let Written::Blob(placed) = &copy
        && reaches(placed) > above
    {
        let mut alloc = ws.alloc();
        placed
            .extents
            .iter()
            .try_for_each(|e| alloc.free_now(e.start, e.pages))?;
        return Ok(size);
    }
    let copy = copy.stored(ws.txn)?;
    if let Some(replaced) = btree::insert(pager, ws, root, key, &copy)? {
        blob::release(&mut ws.alloc(), ws.txn, &replaced)?;
    }
    Ok(size)
}
