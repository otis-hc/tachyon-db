//! Blobs written outside the write transaction, into leased pages, and attached
//! by one later. See `alloc::stage` for how leases stay out of the way.

use std::{fmt, io, mem, sync::Arc};

use super::{Extent, ExtentWriter, Place, Written};
use crate::{
    Error, Result,
    alloc::{Allocator, Shared},
    db::Inner,
    num::{add, lock, read, to_u64},
    pager::Pager,
};

/// Bytes the first lease covers; each later one covers half of all before it.
const FIRST_LEASE: u64 = 1 << 20;

/// Streams a value to disk through [`std::io::Write`] without holding the
/// write transaction; see [`Db::stage`](crate::Db::stage).
///
/// Dropping it, or the [`StagedBlob`] it finishes into, without attaching
/// frees what was written.
pub struct BlobStager {
    db: Arc<Inner>,
    epoch: u64,
    /// `None` once a write failed.
    writer: Option<ExtentWriter>,
    leases: Leases,
}

/// A value written by a [`BlobStager`], ready for
/// [`TableMut::attach`](crate::TableMut::attach).
///
/// It keeps its pages, and the database open, until attached or dropped.
pub struct StagedBlob {
    db: Arc<Inner>,
    epoch: u64,
    /// `None` once attached.
    written: Option<Written>,
    leases: Leases,
}

/// The leases a blob is written into, in order. All are full but the last.
#[derive(Default)]
struct Leases {
    list: Vec<Extent>,
    /// Pages written into the last.
    filled: u64,
}

impl Leases {
    /// Each lease's start and the pages written into it.
    fn used(&self) -> impl Iterator<Item = (u64, u64)> {
        let last = self.list.len().saturating_sub(1);
        self.list.iter().enumerate().map(move |(i, l)| {
            let used = if i == last { self.filled } else { l.pages };
            (l.start, used)
        })
    }

    /// Ends every lease, unless a recovery already did.
    fn release(&mut self, db: &Inner, epoch: u64) {
        let gate = read(&db.stage_gate);
        if *gate == epoch {
            let mut alloc = lock(&db.alloc);
            for lease in mem::take(&mut self.list) {
                // Best effort: only a broken invariant fails it.
                drop(alloc.unstage(lease.start));
            }
        }
        drop(gate);
    }
}

struct LeasePlace<'a> {
    alloc: &'a Shared,
    leases: &'a mut Leases,
}

impl Place for LeasePlace<'_> {
    fn place(&mut self, pager: &Pager, _: &[Extent], run: u64) -> Result<(u64, u64)> {
        let leases = &mut *self.leases;
        if let Some(last) = leases.list.last() {
            let room = last.pages.saturating_sub(leases.filled);
            if room > 0 {
                let start = add(last.start, leases.filled)?;
                let placed = room.min(run);
                leases.filled = add(leases.filled, placed)?;
                return Ok((start, placed));
            }
        }
        let total: u64 = leases.list.iter().map(|l| l.pages).sum();
        let first = FIRST_LEASE
            .checked_div(to_u64(pager.page_size()))
            .unwrap_or(0);
        let lease = run.max(first).max(total >> 1);
        let after = leases.list.last().map(|l| l.start.saturating_add(l.pages));
        let start = lock(self.alloc).stage(lease, after)?;
        leases.list.push(Extent {
            start,
            pages: lease,
        });
        leases.filled = run;
        Ok((start, run))
    }
}

impl BlobStager {
    pub(crate) fn new(db: &Arc<Inner>) -> Self {
        Self {
            db: Arc::clone(db),
            epoch: *read(&db.stage_gate),
            writer: Some(ExtentWriter::new()),
            leases: Leases::default(),
        }
    }

    /// Flushes what's buffered and hands the value over for attaching.
    ///
    /// # Errors
    /// Fails if the backend does, if an earlier write failed, with
    /// [`Error::StagedBlobInvalid`] if a recovery ended the staging, and with
    /// [`Error::Poisoned`] while a failed commit awaits recovery.
    pub fn finish(mut self) -> Result<StagedBlob> {
        let written = self.with_writer(|writer, pager, to| writer.finish(pager, to))?;
        Ok(StagedBlob {
            db: Arc::clone(&self.db),
            epoch: self.epoch,
            written: Some(written),
            leases: mem::take(&mut self.leases),
        })
    }

    /// Runs `f` on the writer while no recovery can end the leases, failing
    /// the stager if it fails.
    fn with_writer<T>(
        &mut self,
        f: impl FnOnce(&mut ExtentWriter, &Pager, &mut LeasePlace<'_>) -> Result<T>,
    ) -> Result<T> {
        let Self {
            db,
            epoch,
            writer,
            leases,
        } = self;
        let gate = read(&db.stage_gate);
        if *gate != *epoch {
            return Err(Error::StagedBlobInvalid);
        }
        // Its recovery may hand out pages that readers of lost commits hold.
        if db.is_poisoned() {
            return Err(Error::Poisoned);
        }
        let failed = || {
            Error::Io(io::Error::other(
                "an earlier write to the blob stager failed",
            ))
        };
        let mut w = writer.take().ok_or_else(failed)?;
        let mut to = LeasePlace {
            alloc: &db.alloc,
            leases,
        };
        let result = f(&mut w, &db.pager, &mut to);
        if result.is_ok() {
            *writer = Some(w);
        }
        drop(gate);
        result
    }
}

impl io::Write for BlobStager {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.with_writer(|writer, pager, to| writer.write(pager, to, buf))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for BlobStager {
    fn drop(&mut self) {
        self.leases.release(&self.db, self.epoch);
    }
}

impl fmt::Debug for BlobStager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobStager").finish_non_exhaustive()
    }
}

impl StagedBlob {
    /// The value's length in bytes.
    #[must_use]
    pub fn len(&self) -> u64 {
        self.written.as_ref().map_or(0, Written::len)
    }

    /// Returns whether the value is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Fails unless the value can be attached to a transaction of `db`.
    pub(crate) fn check(&self, db: &Arc<Inner>) -> Result<()> {
        if Arc::ptr_eq(&self.db, db) && *read(&db.stage_gate) == self.epoch {
            Ok(())
        } else {
            Err(Error::StagedBlobInvalid)
        }
    }

    /// Makes the value's leases pages of transaction `txn`, which `alloc` is
    /// the allocator of, and returns its stored form. On failure the leases not
    /// attached end with `self`, and failing the transaction undoes the rest.
    pub(crate) fn attach(&mut self, alloc: &mut Allocator, txn: u64) -> Result<Vec<u8>> {
        self.leases
            .used()
            .try_for_each(|(start, used)| alloc.attach(start, used))?;
        self.leases.list.clear();
        self.written
            .take()
            .ok_or(Error::StagedBlobInvalid)?
            .stored(txn)
    }
}

impl Drop for StagedBlob {
    fn drop(&mut self) {
        self.leases.release(&self.db, self.epoch);
    }
}

impl fmt::Debug for StagedBlob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagedBlob")
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}
