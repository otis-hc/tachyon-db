//! Moving a tree's nodes toward the front of the file, so its end empties.

use std::sync::Arc;

use super::{MAX_DEPTH, WriteSet, node::Node, too_deep};
use crate::{Result, pager::NodePtr, pager::Pager};

/// Where a relocation stopped: the tree's new root, and the lowest key of
/// what it didn't reach, if its budget ran out first.
pub(crate) struct Relocated {
    pub(crate) root: NodePtr,
    pub(crate) resume: Option<Box<[u8]>>,
}

/// Copies each node of the tree at `root` that sits at or past page `above`
/// to the lowest free page, while that's below `above`, starting from the leaf that would
/// hold `from`. Visits at most `budget` nodes, though always at least one leaf
/// so a walk resumed from its result advances, and hands every entry of the
/// leaves it visits to `entry`. A node that can't be read is left as it is,
/// with what's below it: damage is for reads to report, not for this to fail
/// the commit over.
pub(crate) fn relocate(
    pager: &Pager,
    ws: &mut WriteSet,
    root: NodePtr,
    from: &[u8],
    above: u64,
    budget: &mut usize,
    entry: &mut dyn FnMut(&[u8], &[u8]),
) -> Result<Relocated> {
    let mut walk = Walk {
        pager,
        ws,
        above,
        budget,
        entry,
    };
    let (root, resume) = walk.node(root, from, 0)?;
    Ok(Relocated { root, resume })
}

struct Walk<'a> {
    pager: &'a Pager,
    ws: &'a mut WriteSet,
    above: u64,
    budget: &'a mut usize,
    entry: &'a mut dyn FnMut(&[u8], &[u8]),
}

impl Walk<'_> {
    fn node(
        &mut self,
        ptr: NodePtr,
        from: &[u8],
        depth: usize,
    ) -> Result<(NodePtr, Option<Box<[u8]>>)> {
        if depth > MAX_DEPTH {
            return Err(too_deep());
        }
        *self.budget = self.budget.saturating_sub(1);
        let Ok(node) = self.ws.load(self.pager, &ptr) else {
            return Ok((ptr, None));
        };
        let (mut moved, mut resume) = (Vec::new(), None);
        match &*node {
            Node::Leaf(leaf) => {
                for (key, value) in leaf.entries() {
                    (self.entry)(key, value);
                }
            }
            Node::Branch(branch) => {
                let first = branch.child_index(from);
                for i in first..branch.children.len() {
                    let low = match i.checked_sub(1) {
                        Some(left) if i > first => branch.keys.key(left),
                        _ => from,
                    };
                    if *self.budget == 0 && i > first {
                        resume = Some(low.into());
                        break;
                    }
                    let child = branch.child(i)?;
                    let (new, stopped) = self.node(child, low, depth.saturating_add(1))?;
                    if new != child {
                        moved.push((i, new));
                    }
                    if stopped.is_some() {
                        resume = stopped;
                        break;
                    }
                }
            }
        }
        let room = self
            .ws
            .alloc()
            .first_free()
            .is_some_and(|free| free < self.above);
        if moved.is_empty() && !(ptr.page >= self.above && room) {
            return Ok((ptr, resume));
        }
        let ptr = self.ws.cow_loaded(ptr, node)?;
        if !moved.is_empty() {
            let mut node = self.ws.take(ptr.page)?;
            if let Node::Branch(branch) = Arc::make_mut(&mut node) {
                for (i, child) in moved {
                    branch.set_child(i, child)?;
                }
            }
            self.ws.put(ptr.page, node);
        }
        Ok((ptr, resume))
    }
}
