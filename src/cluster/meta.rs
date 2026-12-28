//! `meta.tachyon`, a single-file database holding what a checkpoint leaves
//! for recovery: where to replay from, the allocator, the transaction table,
//! and the check of every data page, so a page rolled back, swapped or lost
//! fails its read.

use crate::{
    Db, Durability, Error, Options, Result,
    bytes::{Put, Reader},
    db::unfinished,
    io::Dir,
    pager::NodePtr,
};

pub(crate) const FILE: &str = "meta.tachyon";
const CONTROL: &str = "control";
const CHECKS: &str = "checks";
/// Set beside the control record while a restore fills the database.
const RESTORING: &str = "restoring";
/// Set beside the control record while the log is in use, to the generation of
/// its records: a segment of it holds, or starts at, `redo`.
const LOG: &str = "log";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Control {
    /// Bumped by every open, before anything else is written: what pages
    /// are sealed under, with the checkpoint's epoch.
    pub(crate) generation: u64,
    /// The generation of the log records from `redo` on.
    pub(crate) log_generation: u64,
    /// Where replay starts.
    pub(crate) redo: u64,
    pub(crate) next_xid: u64,
    pub(crate) next_page: u64,
    /// Free extents, as start and length.
    pub(crate) free: Vec<(u64, u64)>,
    pub(crate) aborted: Vec<u64>,
    /// Pages held by transactions running at the checkpoint, which are
    /// freed unless the log shows them committed.
    pub(crate) owned: Vec<(u64, Vec<(u64, u64)>)>,
    /// Every tree's root, with the transaction that created it.
    pub(crate) trees: Vec<(u64, u64)>,
}

fn put_pairs(out: &mut Vec<u8>, pairs: &[(u64, u64)]) {
    out.put_u64(crate::num::to_u64(pairs.len()));
    for &(a, b) in pairs {
        out.put_u64(a);
        out.put_u64(b);
    }
}

fn pairs(r: &mut Reader<'_>) -> Result<Vec<(u64, u64)>> {
    (0..r.u64()?).map(|_| Ok((r.u64()?, r.u64()?))).collect()
}

impl Control {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for v in [
            self.generation,
            self.log_generation,
            self.redo,
            self.next_xid,
            self.next_page,
        ] {
            out.put_u64(v);
        }
        put_pairs(&mut out, &self.free);
        out.put_u64(crate::num::to_u64(self.aborted.len()));
        for &x in &self.aborted {
            out.put_u64(x);
        }
        out.put_u64(crate::num::to_u64(self.owned.len()));
        for (xid, extents) in &self.owned {
            out.put_u64(*xid);
            put_pairs(&mut out, extents);
        }
        put_pairs(&mut out, &self.trees);
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = Reader::new(bytes);
        let mut control = Self {
            generation: r.u64()?,
            log_generation: r.u64()?,
            redo: r.u64()?,
            next_xid: r.u64()?,
            next_page: r.u64()?,
            free: pairs(&mut r)?,
            ..Self::default()
        };
        control.aborted = (0..r.u64()?).map(|_| r.u64()).collect::<Result<_>>()?;
        control.owned = (0..r.u64()?)
            .map(|_| Ok((r.u64()?, pairs(&mut r)?)))
            .collect::<Result<_>>()?;
        control.trees = pairs(&mut r)?;
        if !r.is_empty() {
            return Err(Error::Corruption("malformed control record"));
        }
        Ok(control)
    }
}

#[derive(Debug)]
pub(crate) struct Meta {
    db: Db,
    sealed: bool,
}

impl Meta {
    /// Fails if `segments` exist but `meta.tachyon` is missing or never
    /// finished creation, which only happens before the first segment.
    pub(crate) fn open(dir: &dyn Dir, options: &Options, segments: bool) -> Result<Self> {
        let options = Options {
            durability: Durability::Immediate,
            cache_bytes: options.cache_bytes >> 3,
            ..options.clone()
        };
        let sealed = options.encryption.is_some();
        let io = dir.open(FILE)?;
        if segments && unfinished(&*io, &options, sealed) {
            return Err(Error::Corruption("meta.tachyon is missing or damaged"));
        }
        let db = Db::with_backend(io, options)?;
        Ok(Self { db, sealed })
    }

    /// Checks the restore marker under the metadata lock before touching any segment.
    pub(crate) fn start(&self, restoring: bool) -> Result<Option<Control>> {
        let control = self.mark(CONTROL)?;
        let unfinished = self.mark(RESTORING)?.is_some();
        if restoring {
            // Another opener may have finished between listing and locking.
            if control.is_some() || unfinished {
                return Err(Error::InvalidOptions("restore target is not empty"));
            }
            self.set_restoring(true)?;
        } else if unfinished {
            return Err(Error::Corruption(
                "a restore into this directory never finished; delete it and restore again",
            ));
        }
        control.map(|b| Control::decode(&b)).transpose()
    }

    fn mark(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.db.read(|rx| match rx.table::<str, [u8]>(CONTROL) {
            Ok(table) => table.get(key),
            Err(Error::TableNotFound(_)) => Ok(None),
            Err(e) => Err(e),
        })
    }

    pub(crate) fn set_restoring(&self, restoring: bool) -> Result<()> {
        self.db.write(|tx| {
            let mut table = tx.table::<str, [u8]>(CONTROL)?;
            if restoring {
                table.insert(RESTORING, &[][..])?;
            } else {
                table.remove(RESTORING)?;
            }
            Ok(())
        })
    }

    /// Whether a segment must hold the log that starts at `control.redo`.
    /// Not after a clean close, nor if a version that didn't note it wrote it.
    pub(crate) fn log_in_use(&self, control: &Control) -> Result<bool> {
        Ok(self.mark(LOG)?.as_deref() == Some(&control.log_generation.to_le_bytes()))
    }

    pub(crate) fn check(&self, page: u64) -> Result<Option<NodePtr>> {
        self.db.read(|rx| {
            let Some(bytes) = rx.table::<u64, [u8]>(CHECKS)?.get(page)? else {
                return Ok(None);
            };
            NodePtr::decode(&mut Reader::new(&bytes), self.sealed).map(Some)
        })
    }

    /// Records `control` alone, durably.
    pub(crate) fn save_control(&self, control: &Control) -> Result<()> {
        self.db.write(|tx| {
            tx.table::<str, [u8]>(CONTROL)?
                .insert(CONTROL, &control.encode()[..])
                .map(drop)
        })
    }

    /// Records a checkpoint durably, the last one if `closing`.
    pub(crate) fn save(&self, control: &Control, checks: &[NodePtr], closing: bool) -> Result<()> {
        self.db.write(|tx| {
            let mut table = tx.table::<u64, [u8]>(CHECKS)?;
            for &ptr in checks {
                let mut bytes = Vec::with_capacity(NodePtr::SEALED_LEN);
                ptr.encode(&mut bytes);
                table.insert(ptr.page, &bytes[..])?;
            }
            let mut table = tx.table::<str, [u8]>(CONTROL)?;
            table.insert(CONTROL, &control.encode()[..])?;
            if closing {
                table.remove(LOG)?;
            } else {
                table.insert(LOG, &control.log_generation.to_le_bytes()[..])?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_round_trips() {
        let pairs = |n| (0..n).map(|_| (rand::random(), rand::random())).collect();
        let control = Control {
            generation: rand::random(),
            log_generation: rand::random(),
            redo: rand::random(),
            next_xid: rand::random(),
            next_page: rand::random(),
            free: pairs(5),
            aborted: (0..3).map(|_| rand::random()).collect(),
            owned: vec![(rand::random(), pairs(2))],
            trees: pairs(4),
        };
        assert_eq!(Control::decode(&control.encode()).unwrap(), control);
    }
}
