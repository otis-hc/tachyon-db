//! The range cursor: a stack of positions from the root down to a leaf, which
//! steps forward with `next` and backward with `prev`.

use std::{ops::Bound, sync::Arc};

use super::{MAX_DEPTH, Node, Source, spend, too_deep};
#[cfg(feature = "cluster")]
use crate::cluster;
use crate::{Result, pager::NodePtr};

/// One entry of a leaf, kept alive by its node.
#[derive(Clone)]
pub(crate) struct Entry {
    node: Arc<Node>,
    index: usize,
    #[cfg(feature = "cluster")]
    payload: Option<std::ops::Range<usize>>,
}

impl Entry {
    pub(crate) fn new(node: &Arc<Node>, index: usize) -> Self {
        Self {
            node: Arc::clone(node),
            index,
            #[cfg(feature = "cluster")]
            payload: None,
        }
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn visible(
        node: &Arc<Node>,
        index: usize,
        snap: &cluster::Snapshot,
    ) -> Result<Option<Self>> {
        Ok(snap.payload(node.value(index))?.map(|payload| Self {
            node: Arc::clone(node),
            index,
            payload: Some(payload),
        }))
    }

    pub(crate) fn key(&self) -> &[u8] {
        self.node.key(self.index)
    }

    pub(crate) fn value(&self) -> &[u8] {
        let value = self.node.value(self.index);
        #[cfg(feature = "cluster")]
        if let Some(range) = &self.payload {
            return value.get(range.clone()).unwrap_or_default();
        }
        value
    }
}

/// For branches, the child being visited. For the leaf, the entry `next`
/// yields, or one past the entry `prev` yields.
pub(crate) struct Cursor {
    stack: Vec<(Arc<Node>, usize)>,
    /// Pages this cursor may still load (see [`spend`]): a scan meets each
    /// once, but a corrupt tree sharing subtrees would repeat them endlessly.
    budget: u64,
    #[cfg(feature = "cluster")]
    scan: Option<cluster::Batch>,
}

impl Cursor {
    fn new<S: Source + ?Sized>(src: &S) -> Self {
        Self {
            stack: Vec::new(),
            budget: src.page_limit(),
            #[cfg(feature = "cluster")]
            scan: None,
        }
    }

    /// Positioned so `next` yields the first entry within `start`.
    pub(crate) fn front<S: Source + ?Sized>(
        src: &S,
        root: Option<NodePtr>,
        start: Bound<&[u8]>,
    ) -> Result<Self> {
        let mut cursor = Self::new(src);
        #[cfg(feature = "cluster")]
        if let Some(view) = src.cluster() {
            if let Some(root) = root {
                cursor.scan = Some(view.scan(root.page, start, true)?);
            }
            return Ok(cursor);
        }
        if let Some(root) = root {
            cursor.descend(src, root, |node| match (node, start) {
                (Node::Branch(b), Bound::Included(k) | Bound::Excluded(k)) => b.child_index(k),
                (Node::Leaf(l), Bound::Included(k)) => l.search(k).unwrap_or_else(|i| i),
                (Node::Leaf(l), Bound::Excluded(k)) => {
                    l.search(k).map_or_else(|i| i, |i| i.saturating_add(1))
                }
                (_, Bound::Unbounded) => 0,
            })?;
        }
        Ok(cursor)
    }

    /// Positioned so `prev` yields the last entry within `end`.
    pub(crate) fn back<S: Source + ?Sized>(
        src: &S,
        root: Option<NodePtr>,
        end: Bound<&[u8]>,
    ) -> Result<Self> {
        let mut cursor = Self::new(src);
        #[cfg(feature = "cluster")]
        if let Some(view) = src.cluster() {
            if let Some(root) = root {
                cursor.scan = Some(view.scan(root.page, end, false)?);
            }
            return Ok(cursor);
        }
        if let Some(root) = root {
            cursor.descend(src, root, |node| match (node, end) {
                (Node::Branch(b), Bound::Included(k) | Bound::Excluded(k)) => b.child_index(k),
                (Node::Leaf(l), Bound::Included(k)) => {
                    l.search(k).map_or_else(|i| i, |i| i.saturating_add(1))
                }
                (Node::Leaf(l), Bound::Excluded(k)) => l.search(k).unwrap_or_else(|i| i),
                (node, Bound::Unbounded) => last_position(node),
            })?;
        }
        Ok(cursor)
    }

    /// The key `next` last yielded, on a cursor that has yielded one.
    pub(crate) fn last_next(&self) -> Option<&[u8]> {
        #[cfg(feature = "cluster")]
        if let Some(scan) = &self.scan {
            return scan.last_key();
        }
        let (node, index) = self.stack.last()?;
        Some(node.key(index.checked_sub(1)?))
    }

    /// The key `prev` last yielded, on a cursor that has yielded one.
    pub(crate) fn last_prev(&self) -> Option<&[u8]> {
        #[cfg(feature = "cluster")]
        if let Some(scan) = &self.scan {
            return scan.last_key();
        }
        let (node, index) = self.stack.last()?;
        Some(node.key(*index))
    }

    pub(crate) fn next<S: Source + ?Sized>(&mut self, src: &S) -> Result<Option<Entry>> {
        #[cfg(feature = "cluster")]
        if let Some(view) = src.cluster() {
            return self
                .scan
                .as_mut()
                .map_or(Ok(None), |batch| batch.step(view, true));
        }
        loop {
            let Some((node, index)) = self.stack.last_mut() else {
                return Ok(None);
            };
            let child = match &**node {
                Node::Leaf(leaf) if *index < leaf.len() => {
                    let entry = Entry::new(node, *index);
                    *index = index.saturating_add(1);
                    return Ok(Some(entry));
                }
                Node::Leaf(_) => None,
                Node::Branch(branch) => {
                    *index = index.saturating_add(1);
                    branch.children.get(*index).copied()
                }
            };
            match child {
                Some(ptr) => self.descend(src, ptr, |_| 0)?,
                None => drop(self.stack.pop()),
            }
        }
    }

    pub(crate) fn prev<S: Source + ?Sized>(&mut self, src: &S) -> Result<Option<Entry>> {
        #[cfg(feature = "cluster")]
        if let Some(view) = src.cluster() {
            return self
                .scan
                .as_mut()
                .map_or(Ok(None), |batch| batch.step(view, false));
        }
        loop {
            let Some((node, index)) = self.stack.last_mut() else {
                return Ok(None);
            };
            let Some(before) = index.checked_sub(1) else {
                drop(self.stack.pop());
                continue;
            };
            *index = before;
            match &**node {
                Node::Leaf(_) => return Ok(Some(Entry::new(node, before))),
                Node::Branch(branch) => {
                    let ptr = branch.child(before)?;
                    self.descend(src, ptr, last_position)?;
                }
            }
        }
    }

    /// Pushes nodes from `ptr` down to a leaf, at the positions `pick` chooses.
    fn descend<S: Source + ?Sized>(
        &mut self,
        src: &S,
        mut ptr: NodePtr,
        pick: impl Fn(&Node) -> usize,
    ) -> Result<()> {
        loop {
            if self.stack.len() > MAX_DEPTH {
                return Err(too_deep());
            }
            spend(&mut self.budget, 1)?;
            let node = src.node(&ptr)?;
            let index = pick(&node);
            let child = match &*node {
                Node::Branch(b) => Some(b.child(index)?),
                Node::Leaf(_) => None,
            };
            self.stack.push((node, index));
            match child {
                Some(child) => ptr = child,
                None => return Ok(()),
            }
        }
    }
}

/// The last child of a branch, or one past the last entry of a leaf.
const fn last_position(node: &Node) -> usize {
    match node {
        Node::Branch(b) => b.children.len().saturating_sub(1),
        Node::Leaf(l) => l.len(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Error, Protection,
        btree::node::{Branch, Entries},
        io::{Memory, PageWrite, Protected},
        pager::{Pager, meta::Header},
    };

    struct Forged(Pager);

    impl Source for Forged {
        fn pager(&self) -> &Pager {
            &self.0
        }

        fn node(&self, ptr: &NodePtr) -> Result<Arc<Node>> {
            Node::decode(self.0.read_checked(ptr)?).map(Arc::new)
        }

        fn page_limit(&self) -> u64 {
            16
        }
    }

    fn store(pager: &Pager, page: u64, node: &Node) -> NodePtr {
        let mut data = node.encode(pager.page_size()).unwrap();
        let ptr = pager.sealer(1).unwrap().seal(page, &mut data).unwrap();
        let offset = pager.offset(page).unwrap();
        pager.write(vec![PageWrite { offset, data }]).unwrap();
        ptr
    }

    /// Each level points twice at the one below, so a few pages hold 2^40
    /// paths, which only the budget stops.
    #[test]
    fn shared_subtrees_cannot_stall_a_scan() {
        let header = Header {
            page_size: 4096,
            protection: Protection::None,
        };
        let pager = Pager::new(
            Protected::new(Box::new(Memory::new()), header, Vec::new()),
            0,
            None,
        );
        let mut leaf = Entries::default();
        leaf.insert(0, b"a", &[0]).unwrap();
        let mut ptr = store(&pager, 5, &Node::Leaf(leaf));
        for page in 6..46 {
            let branch = Branch::new(vec![b"m".as_slice().into()], vec![ptr, ptr]).unwrap();
            ptr = store(&pager, page, &Node::Branch(branch));
        }

        let src = Forged(pager);
        let mut cursor = Cursor::front(&src, Some(ptr), Bound::Unbounded).unwrap_or_else(|e| {
            assert!(matches!(e, Error::Corruption(_)));
            Cursor::new(&src)
        });
        let mut scanned = 0;
        while let Ok(Some(_)) = cursor.next(&src) {
            scanned += 1;
        }
        assert!(scanned <= 16, "{scanned}");
    }
}
