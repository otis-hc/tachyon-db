//! Changes to a table beyond its rows, such as building an index from them,
//! against concurrent writes to those rows.
//!
//! Row conflicts are caught key by key, which misses a row one transaction
//! adds while another reads every row to build an index. So each tree records
//! the transactions that wrote it and those that altered it, and either side
//! fails with [`Error::WriteConflict`] when the other is one its snapshot
//! doesn't see. Records last until every running writer sees them; readers
//! never alter, so they don't hold them.

use std::{
    collections::{BTreeSet, HashMap},
    sync::Mutex,
};

use super::mvcc::{Snapshot, Status};
use crate::{Error, Result, num::lock};

#[derive(Debug, Default)]
pub(crate) struct Schema(Mutex<HashMap<u64, Uses>>);

#[derive(Debug, Default)]
struct Uses {
    writers: BTreeSet<u64>,
    /// Every alteration counts: a later one aborting can't hide an earlier.
    alters: Vec<u64>,
}

impl Uses {
    fn prune(&mut self, status: &Status) {
        let horizon = status.writer_horizon();
        self.writers = self.writers.split_off(&horizon);
        self.alters.retain(|&x| x >= horizon && !status.aborted(x));
    }

    fn is_empty(&self) -> bool {
        self.writers.is_empty() && self.alters.is_empty()
    }
}

/// Whether `xid` may have changed what `snap` reads without it seeing.
fn unseen(xid: u64, snap: &Snapshot, status: &Status) -> bool {
    xid != snap.xid && !status.aborted(xid) && !snap.sees(xid)
}

impl Schema {
    /// Notes that `snap`'s transaction writes the rows of tree `root`.
    pub(crate) fn write(&self, root: u64, snap: &Snapshot, status: &Status) -> Result<()> {
        let mut map = lock(&self.0);
        let uses = map.entry(root).or_default();
        uses.prune(status);
        let raced = uses.alters.iter().any(|&x| unseen(x, snap, status));
        if !raced {
            uses.writers.insert(snap.xid);
        }
        drop(map);
        if raced {
            return Err(Error::WriteConflict);
        }
        Ok(())
    }

    /// Notes that `snap`'s transaction alters the table of tree `root`.
    pub(crate) fn alter(&self, root: u64, snap: &Snapshot, status: &Status) -> Result<()> {
        let mut map = lock(&self.0);
        map.retain(|_, uses| {
            uses.prune(status);
            !uses.is_empty()
        });
        let uses = map.entry(root).or_default();
        let mut others = uses.alters.iter().chain(&uses.writers);
        let raced = others.any(|&x| unseen(x, snap, status));
        if !raced && !uses.alters.contains(&snap.xid) {
            uses.alters.push(snap.xid);
        }
        drop(map);
        if raced {
            return Err(Error::WriteConflict);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::cluster::mvcc::Xact;

    /// An index build and a row write that can't see each other: whichever
    /// comes second fails, however they interleave.
    #[test]
    fn alter_and_write_exclude_each_other() {
        let root = rand::random();
        for write_first in [false, true] {
            let (schema, xact) = (Schema::default(), Xact::new(1, HashSet::default()));
            let (builder, writer) = (xact.begin_write(), xact.begin_write());
            let (first, second) = if write_first {
                (
                    schema.write(root, &writer, &xact.status()),
                    schema.alter(root, &builder, &xact.status()),
                )
            } else {
                (
                    schema.alter(root, &builder, &xact.status()),
                    schema.write(root, &writer, &xact.status()),
                )
            };
            first.unwrap();
            assert!(matches!(second, Err(Error::WriteConflict)));
            // A transaction that sees both is free to do either.
            xact.end(builder.xid, false);
            xact.end(writer.xid, false);
            let later = xact.begin_write();
            schema.write(root, &later, &xact.status()).unwrap();
            schema.alter(root, &later, &xact.status()).unwrap();
        }
    }

    /// A reader held open doesn't keep the writers it outlives on record, so
    /// each write costs the same however many came before.
    #[test]
    fn readers_hold_no_records() {
        let (schema, xact) = (Schema::default(), Xact::new(1, HashSet::default()));
        let root = rand::random();
        let _reader = xact.begin_read();
        for _ in 0..rand::random_range(2..64) {
            let writer = xact.begin_write();
            schema.write(root, &writer, &xact.status()).unwrap();
            xact.end(writer.xid, false);
        }
        assert_eq!(lock(&schema.0).get(&root).map(|u| u.writers.len()), Some(1));
    }
}
