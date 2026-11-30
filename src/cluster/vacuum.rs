//! Reclaiming space: dead versions, aborted ids, row counts, and trees no
//! table refers to.

use std::{collections::HashSet, sync::Arc};

use super::{CATALOG, COUNTS, Cluster, ClusterWrite};
use crate::{Result, catalog::TableMeta, num::lock};

impl Cluster {
    /// Prunes every tree of the versions no snapshot can see, forgets the
    /// aborted ids that leaves unused, folds row counts, and frees the trees
    /// of deleted tables.
    pub(crate) fn vacuum(self: &Arc<Self>) -> Result<()> {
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

        // Begun before any tree is freed, so a tree taking a freed root later
        // has count rows this one can't see.
        let tx = ClusterWrite::begin(self);
        let referenced = self.referenced()?;
        for (root, creator) in trees {
            if store.xact.finished(creator) && !referenced.contains(&root) {
                store.drop_tree(root, &store.xact.status())?;
                tx.fold_counts(root, true)?;
            } else {
                tx.fold_counts(root, false)?;
            }
        }
        tx.commit()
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
