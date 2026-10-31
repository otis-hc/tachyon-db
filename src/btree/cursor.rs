//! Forward range cursor: a stack of positions from the root to a leaf.

use std::{ops::Bound, sync::Arc};

use super::{MAX_DEPTH, Node, Source, too_deep};
use crate::{Result, pager::NodePtr};

/// One entry of a leaf, kept alive by its node.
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
        match &*self.node {
            Node::Leaf(leaf) => leaf.key(self.index),
            Node::Branch(_) => &[],
        }
    }

    pub(crate) fn value(&self) -> &[u8] {
        match &*self.node {
            Node::Leaf(leaf) => leaf.value(self.index),
            Node::Branch(_) => &[],
        }
    }
}

pub(crate) struct Cursor {
    /// For branches, the child being visited; for the leaf, the next entry.
    stack: Vec<(Arc<Node>, usize)>,
    end: Bound<Vec<u8>>,
}

impl Cursor {
    pub(crate) const fn empty() -> Self {
        Self {
            stack: Vec::new(),
            end: Bound::Unbounded,
        }
    }

    pub(crate) fn seek<S: Source + ?Sized>(
        src: &S,
        root: Option<NodePtr>,
        start: Bound<&[u8]>,
        end: Bound<Vec<u8>>,
    ) -> Result<Self> {
        let mut cursor = Self {
            stack: Vec::new(),
            end,
        };
        let Some(mut ptr) = root else {
            return Ok(cursor);
        };
        loop {
            if cursor.stack.len() > MAX_DEPTH {
                return Err(too_deep());
            }
            let node = src.node(&ptr)?;
            let index = match (&*node, start) {
                (Node::Branch(b), Bound::Included(k) | Bound::Excluded(k)) => b.child_index(k),
                (Node::Leaf(l), Bound::Included(k)) => l.search(k).unwrap_or_else(|i| i),
                (Node::Leaf(l), Bound::Excluded(k)) => {
                    l.search(k).map_or_else(|i| i, |i| i.saturating_add(1))
                }
                (_, Bound::Unbounded) => 0,
            };
            let child = match &*node {
                Node::Branch(b) => Some(b.child(index)?),
                Node::Leaf(_) => None,
            };
            cursor.stack.push((node, index));
            match child {
                Some(child) => ptr = child,
                None => return Ok(cursor),
            }
        }
    }

    pub(crate) fn stop(&mut self) {
        self.stack.clear();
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
                    let within = match &self.end {
                        Bound::Included(end) => entry.key() <= end.as_slice(),
                        Bound::Excluded(end) => entry.key() < end.as_slice(),
                        Bound::Unbounded => true,
                    };
                    if !within {
                        self.stop();
                        return Ok(None);
                    }
                    return Ok(Some(entry));
                }
                Node::Leaf(_) => None,
                Node::Branch(branch) => {
                    *index = index.saturating_add(1);
                    branch.children.get(*index).copied()
                }
            };
            match child {
                Some(ptr) => self.descend_leftmost(src, ptr)?,
                None => {
                    self.stack.pop();
                }
            }
        }
    }

    fn descend_leftmost<S: Source + ?Sized>(&mut self, src: &S, mut ptr: NodePtr) -> Result<()> {
        loop {
            if self.stack.len() > MAX_DEPTH {
                return Err(too_deep());
            }
            let node = src.node(&ptr)?;
            let child = match &*node {
                Node::Branch(b) => Some(b.child(0)?),
                Node::Leaf(_) => None,
            };
            self.stack.push((node, 0));
            match child {
                Some(child) => ptr = child,
                None => return Ok(()),
            }
        }
    }
}
