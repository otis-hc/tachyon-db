//! Compaction: while much of a file is free, commits move what lies past
//! the size its live pages need into the free pages below that size, a little
//! at a time. The end of the file empties, and commits cut it off.
//!
//! Each commit goes on from where the last stopped, table by table in name
//! order and by key within a table, and starts over once it reaches the end.
//! The catalog, small and touched by every table, is done whole each time.

use super::write::TxState;
use crate::{
    Result,
    blob::{self, BlobRef, ExtentWriter, Stored},
    btree,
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
/// Compaction runs while free pages are at least this share of the file.
const FREE_SHARE_SHIFT: u32 = 3;

/// Where the next commit's compaction goes on from: a table, and the lowest
/// key in it not visited yet.
#[derive(Clone, Debug, Default)]
pub(crate) struct Resume {
    table: Box<[u8]>,
    key: Box<[u8]>,
}

/// The first page of the tail compaction empties, past which there are as
/// many pages in use as there are free ones before it. `None` while too few
/// pages are free to be worth it: under `min_free`, or under an eighth of the
/// file. Pages freed lately don't count until they can be reused.
pub(super) fn tail(st: &TxState, min_free: u64) -> Option<u64> {
    let alloc = &st.ws.alloc;
    let (next, free) = (alloc.next_page(), alloc.free_pages());
    (free >= min_free && free >= next >> FREE_SHARE_SHIFT).then(|| next.saturating_sub(free))
}

/// Moves up to `nodes` nodes, and some blobs, from page `above` on to lower
/// pages, going on from where the last call stopped.
pub(super) fn step(pager: &Pager, st: &mut TxState, above: u64, nodes: usize) -> Result<()> {
    let mut names = Vec::new();
    if let Some(root) = st.catalog {
        let mut unbounded = usize::MAX;
        let moved = btree::relocate(
            pager,
            &mut st.ws,
            root,
            &[],
            above,
            &mut unbounded,
            &mut |name, _| names.push(name.to_vec()),
        )?;
        st.catalog = Some(moved.root);
    }
    let resume = std::mem::take(&mut st.state.as_mut().ok_or(Error::Poisoned)?.compact_from);
    let mut budget = nodes;
    let mut blob_pages = Budget(to_u64(nodes).saturating_mul(BLOB_PAGES_PER_NODE));
    let mut next = Resume::default();
    for name in names.into_iter().filter(|name| **name >= *resume.table) {
        let from = if *name == *resume.table {
            &*resume.key
        } else {
            &[]
        };
        if budget == 0 {
            next = Resume {
                table: name.into(),
                key: from.into(),
            };
            break;
        }
        if let Some(key) = table(pager, st, &name, from, above, &mut budget, &mut blob_pages)? {
            next = Resume {
                table: name.into(),
                key,
            };
            break;
        }
    }
    st.state.as_mut().ok_or(Error::Poisoned)?.compact_from = next;
    Ok(())
}

/// One table's share of a step; returns where to go on from in it, if the
/// budgets ran out before its end.
fn table(
    pager: &Pager,
    st: &mut TxState,
    name: &[u8],
    from: &[u8],
    above: u64,
    budget: &mut usize,
    blob_pages: &mut Budget,
) -> Result<Option<Box<[u8]>>> {
    // Names are written as `str`; damage here is for opening it to report.
    let Ok(name) = std::str::from_utf8(name) else {
        return Ok(None);
    };
    let open = st.position(name);
    let meta = match open {
        Some(i) => st.tables.get(i).map(|t| t.meta.clone()),
        None => btree::get(&st.ws.view(pager), st.catalog, name.as_bytes())
            .ok()
            .flatten()
            .and_then(|entry| TableMeta::decode(entry.value()).ok()),
    };
    let Some(mut meta) = meta else {
        return Ok(None);
    };
    let Some(root) = meta.root else {
        return Ok(None);
    };
    let mut blobs = Vec::new();
    let moved = btree::relocate(
        pager,
        &mut st.ws,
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
        let spent = move_blob(pager, st, &mut meta.root, &key, &old, above)?;
        blob_pages.0 = blob_pages.0.saturating_sub(spent);
    }
    // Changed tables are what a commit flushes and enters in the catalog.
    if meta.root != Some(root) {
        match open {
            Some(i) => st.change(i)?.meta.root = meta.root,
            None => st.adopt(name, meta),
        }
    }
    Ok(resume)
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
    st: &mut TxState,
    root: &mut Option<NodePtr>,
    key: &[u8],
    old: &BlobRef,
    above: u64,
) -> Result<u64> {
    let size = old
        .extents
        .iter()
        .fold(0u64, |sum, e| sum.saturating_add(e.pages));
    if st.ws.alloc.free_below(above) < size {
        return Ok(0);
    }
    let mut writer = ExtentWriter::below(above);
    let mut failed = None;
    let read = blob::for_each_batch(pager, old, |bytes| {
        if failed.is_none() {
            failed = writer.write(pager, &mut st.ws, bytes).err();
        }
    });
    if let Some(e) = failed {
        writer.abort(&mut st.ws)?;
        return Err(e);
    }
    // A damaged blob stays where it is, for its reads to report.
    if read.is_err() {
        writer.abort(&mut st.ws)?;
        return Ok(size);
    }
    let copy = writer.finish(pager, &mut st.ws)?;
    let placed = blob::extents(&copy)?;
    if placed
        .iter()
        .any(|e| e.start.saturating_add(e.pages) > above)
    {
        placed
            .iter()
            .try_for_each(|e| st.ws.alloc.free_now(e.start, e.pages))?;
        return Ok(size);
    }
    if let Some(replaced) = btree::insert(pager, &mut st.ws, root, key, &copy)? {
        blob::release(&mut st.ws, &replaced)?;
    }
    Ok(size)
}
