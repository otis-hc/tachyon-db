//! Reclaiming space: dead versions, aborted ids, row counts, and trees no
//! table refers to.

use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex},
};

use super::{CATALOG, COUNTS, Cluster, ClusterWrite, mvcc::Status};
use crate::{
    Result,
    btree::node::Entries,
    catalog::TableMeta,
    num::{lock, try_lock},
};

/// Dead rows, or commits that counted rows, before automatic vacuum looks at
/// a tree. Each batch pays for a sweep of as many leaves.
pub(crate) const BATCH: u16 = 256;

/// Dead rows of a tree: how many, and the keys they lie between.
#[derive(Debug, Default)]
pub(crate) struct Dead {
    rows: u64,
    first: Vec<u8>,
    last: Vec<u8>,
}

impl Dead {
    pub(crate) fn add(&mut self, key: &[u8]) {
        self.extend(1, key, key);
    }

    fn extend(&mut self, rows: u64, first: &[u8], last: &[u8]) {
        if self.rows == 0 || first < self.first.as_slice() {
            first.clone_into(&mut self.first);
        }
        if self.rows == 0 || last > self.last.as_slice() {
            last.clone_into(&mut self.last);
        }
        self.rows = self.rows.saturating_add(rows);
    }
}

/// A range being swept, once every transaction below `until` has ended and no
/// snapshot needs what they deleted.
#[derive(Debug)]
struct Sweep {
    from: Vec<u8>,
    to: Vec<u8>,
    until: u64,
}

#[derive(Debug, Default)]
struct Tree {
    /// Rows that died and no sweep has been paid with.
    credit: u64,
    /// Those since `sweep` began.
    dead: Dead,
    sweep: Option<Sweep>,
    /// Commits that counted rows since the counts were last folded.
    counts: u64,
}

impl Tree {
    fn died(&mut self, rows: u64, first: &[u8], last: &[u8]) {
        self.credit = self.credit.saturating_add(rows);
        self.dead.extend(rows, first, last);
    }

    const fn counted(&mut self) {
        self.counts = self.counts.saturating_add(1);
    }
}

/// What died since vacuum last went over it, by tree. Only in memory: after a
/// reopen, [`passed`](Self::passed) finds what slows scans down, and
/// `Db::compact` the rest.
#[derive(Debug, Default)]
pub(crate) struct DeadRows(Mutex<BTreeMap<u64, Tree>>);

impl DeadRows {
    /// Notes the `dead` rows of a commit, and the trees it `counted` rows of.
    pub(crate) fn committed(&self, dead: BTreeMap<u64, Dead>, counted: impl Iterator<Item = u64>) {
        let mut trees = lock(&self.0);
        for (root, new) in dead {
            let tree = trees.entry(root).or_default();
            tree.died(new.rows, &new.first, &new.last);
        }
        for root in counted {
            trees.entry(root).or_default().counted();
        }
    }

    /// Notes a leaf that a scan found no visible row on.
    pub(crate) fn passed(&self, root: u64, leaf: &Entries) {
        if let Some(last) = leaf.len().checked_sub(1) {
            lock(&self.0)
                .entry(root)
                .or_default()
                .died(1, leaf.key(0), leaf.key(last));
        }
    }

    fn due(&self) -> bool {
        lock(&self.0)
            .values()
            .any(|tree| tree.credit >= BATCH.into() || tree.counts >= BATCH.into())
    }

    /// The sweeps to do a step of, and the trees to fold the counts of.
    fn take(&self, status: &Status) -> (Vec<(u64, Sweep)>, Vec<u64>) {
        let (mut sweeps, mut folds) = (Vec::new(), Vec::new());
        lock(&self.0).retain(|&root, tree| {
            if tree.counts >= BATCH.into() {
                tree.counts = 0;
                folds.push(root);
            }
            if tree.credit >= BATCH.into() {
                if tree.sweep.is_none() && tree.dead.rows > 0 {
                    let dead = std::mem::take(&mut tree.dead);
                    tree.sweep = Some(Sweep {
                        from: dead.first,
                        to: dead.last,
                        until: status.next,
                    });
                }
                if let Some(sweep) = tree.sweep.take_if(|s| s.until <= status.horizon) {
                    tree.credit = tree.credit.saturating_sub(BATCH.into());
                    sweeps.push((root, sweep));
                } else if tree.sweep.is_none() {
                    tree.credit = 0;
                }
            }
            tree.credit > 0 || tree.counts > 0 || tree.dead.rows > 0 || tree.sweep.is_some()
        });
        (sweeps, folds)
    }

    fn put_back(&self, root: u64, sweep: Sweep) {
        lock(&self.0).entry(root).or_default().sweep = Some(sweep);
    }
}

impl Cluster {
    /// Automatic vacuum: a bounded step of it, after a commit. Another one
    /// running, or a checkpoint, puts it off, and if it fails, what it was at
    /// is left for [`vacuum`](Self::vacuum).
    pub(crate) fn tidy(self: &Arc<Self>) {
        if self.store.dead.due()
            && let Some(_one) = try_lock(&self.vacuuming)
        {
            self.tidy_step().ok();
        }
    }

    /// Under the `vacuuming` lock, so no tree is freed meanwhile.
    fn tidy_step(self: &Arc<Self>) -> Result<()> {
        let store = &self.store;
        let Some(no_checkpoint) = try_lock(&store.checkpointing) else {
            return Ok(());
        };
        let exists = |root| root <= COUNTS || lock(&store.space).trees.contains_key(&root);
        let status = store.xact.status();
        let (sweeps, folds) = store.dead.take(&status);
        for (root, mut sweep) in sweeps {
            if !exists(root) {
                continue;
            }
            // One that fails, as over a damaged page, holds up no other tree.
            let next = store.sweep(
                root,
                Some(&sweep.from),
                Some(&sweep.to),
                &status,
                &no_checkpoint,
            );
            if let Ok(Some(next)) = next {
                sweep.from = next;
                store.dead.put_back(root, sweep);
            }
        }
        drop(no_checkpoint);
        if folds.is_empty() {
            return Ok(());
        }
        let tx = ClusterWrite::begin(self);
        for root in folds {
            if exists(root) {
                tx.fold_counts(root, false)?;
            }
        }
        tx.commit()
    }

    /// Prunes every tree of the versions no snapshot can see, forgets the
    /// aborted ids that leaves unused, folds row counts, and frees the trees
    /// of deleted tables.
    pub(crate) fn vacuum(self: &Arc<Self>) -> Result<()> {
        let _one = lock(&self.vacuuming);
        let store = &self.store;
        let status = store.xact.status();
        let trees: Vec<(u64, u64)> = lock(&store.space)
            .trees
            .iter()
            .map(|(&r, &x)| (r, x))
            .collect();
        for root in [CATALOG, COUNTS]
            .into_iter()
            .chain(trees.iter().map(|&(r, _)| r))
        {
            store.vacuum_tree(root, &status)?;
        }
        // Every version of these is gone; a tree created since holds none.
        store.xact.forget_aborted(status.aborted_ids());

        // Asked before `tx` begins, so it sees what an ended creator committed:
        // its tree in the catalog, or, if it dropped that again, its counts.
        let ended: Vec<bool> = trees
            .iter()
            .map(|&(_, creator)| store.xact.finished(creator))
            .collect();
        let tx = ClusterWrite::begin(self);
        let referenced = self.referenced()?;
        let mut gone = Vec::new();
        for ((root, _), ended) in trees.into_iter().zip(ended) {
            let dead = ended && !referenced.contains(&root);
            tx.fold_counts(root, dead)?;
            if dead {
                gone.push(root);
            }
        }
        // Before any root is free, or the next tree there inherits its counts.
        tx.commit()?;
        for root in gone {
            store.drop_tree(root, &store.xact.status())?;
        }
        Ok(())
    }

    /// The roots of the catalog's versions, visible or not.
    fn referenced(&self) -> Result<HashSet<u64>> {
        let mut roots = HashSet::new();
        self.store.each_payload(CATALOG, &mut |payload| {
            if let Some(root) = TableMeta::decode(payload)?.root {
                roots.insert(root.page);
            }
            Ok(())
        })?;
        Ok(roots)
    }
}
