//! The range cursor: a stack of positions from the root down to a leaf, which
//! steps forward with `next` and backward with `prev`.

use std::{ops::Bound, sync::Arc};

use super::{MAX_DEPTH, Node, Source, too_deep};
use crate::{Result, pager::NodePtr};

/// One entry of a leaf, kept alive by its node.
#[derive(Clone)]
pub(crate) struct Entry {
    node: Arc<Node>,
    index: usize,
}

impl Entry {
    pub(crate) fn new(node: &Arc<Node>, index: usize) -> Self {
        Self {
            node: Arc::clone(node),
            index,
        }
    }

    pub(crate) fn key(&self) -> &[u8] {
        self.node.key(self.index)
    }

    pub(crate) fn value(&self) -> &[u8] {
        self.node.value(self.index)
    }
}

/// For branches, the child being visited. For the leaf, the entry `next`
/// yields, or one past the entry `prev` yields.
pub(crate) struct Cursor {
    stack: Vec<(Arc<Node>, usize)>,
}

impl Cursor {
    /// Positioned so `next` yields the first entry within `start`.
    pub(crate) fn front<S: Source + ?Sized>(
        src: &S,
        root: Option<NodePtr>,
        start: Bound<&[u8]>,
    ) -> Result<Self> {
        let mut cursor = Self { stack: Vec::new() };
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
        let mut cursor = Self { stack: Vec::new() };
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
        let (node, index) = self.stack.last()?;
        Some(node.key(index.checked_sub(1)?))
    }

    /// The key `prev` last yielded, on a cursor that has yielded one.
    pub(crate) fn last_prev(&self) -> Option<&[u8]> {
        let (node, index) = self.stack.last()?;
        Some(node.key(*index))
    }

    pub(crate) fn next<S: Source + ?Sized>(&mut self, src: &S) -> Result<Option<Entry>> {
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
