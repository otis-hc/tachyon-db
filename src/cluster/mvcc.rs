//! Row versions: transaction ids, snapshots, visibility, and the rules for
//! writing a key.
//!
//! A leaf's value is the key's version chain: a 0, as leaves expect of an
//! inline value, then the versions newest first, each
//! `xmin u64 | xmax u64 | len u32 | payload`. A version is visible to a
//! snapshot that sees `xmin` committed and doesn't see `xmax` committed, as
//! in PostgreSQL. Aborted versions stay until pruned, so the log is redo-only.

use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex},
};

use crate::{
    Error, Result,
    bytes::{Put, Reader},
    num::{lock, to_usize},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Version<'a> {
    pub(crate) xmin: u64,
    pub(crate) xmax: u64,
    pub(crate) payload: &'a [u8],
}

pub(crate) fn decode(chain: &[u8]) -> Result<Vec<Version<'_>>> {
    let mut r = Reader::new(chain);
    if r.u8()? != 0 {
        return Err(Error::Corruption("malformed version chain"));
    }
    let mut out = Vec::new();
    while !r.is_empty() {
        let (xmin, xmax) = (r.u64()?, r.u64()?);
        let len = to_usize(u64::from(r.u32()?))?;
        out.push(Version {
            xmin,
            xmax,
            payload: r.take(len)?,
        });
    }
    Ok(out)
}

pub(crate) fn encode(versions: &[Version<'_>]) -> Result<Vec<u8>> {
    let mut out = vec![0];
    for v in versions {
        out.put_u64(v.xmin);
        out.put_u64(v.xmax);
        out.put_u32(u32::try_from(v.payload.len()).map_err(|_| crate::num::overflow())?);
        out.extend_from_slice(v.payload);
    }
    Ok(out)
}

pub(crate) type Aborted = Arc<HashSet<u64>>;

/// What one transaction sees: everything committed before it started, and
/// its own writes.
#[derive(Debug)]
pub(crate) struct Snapshot {
    /// The transaction's own id, or 0 for a reader.
    pub(crate) xid: u64,
    /// Ids from here on hadn't started.
    xmax: u64,
    /// Ids that were running, in order.
    active: Vec<u64>,
    aborted: Aborted,
    /// Oldest id this snapshot may not see committed, which holds vacuum back.
    horizon: u64,
    xact: Arc<Xact>,
}

impl Snapshot {
    pub(crate) fn committed(&self, xid: u64) -> bool {
        xid != 0
            && xid < self.xmax
            && self.active.binary_search(&xid).is_err()
            && !self.aborted.contains(&xid)
    }

    pub(crate) fn sees(&self, xid: u64) -> bool {
        xid == self.xid && xid != 0 || self.committed(xid)
    }

    /// The payload of the version this snapshot sees.
    pub(crate) fn visible<'a>(&self, chain: &'a [u8]) -> Result<Option<&'a [u8]>> {
        Ok(decode(chain)?
            .into_iter()
            .find(|v| self.sees(v.xmin) && !self.sees(v.xmax))
            .map(|v| v.payload))
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let mut st = lock(&self.xact.state);
        if let Some(count) = st.snapshots.get_mut(&self.horizon) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                st.snapshots.remove(&self.horizon);
            }
        }
    }
}

/// What a write does to a key's chain.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Change<'a> {
    Put(&'a [u8]),
    Delete,
}

/// The outcome of [`apply`].
#[derive(Debug)]
pub(crate) struct Applied {
    /// The new chain, unless nothing changed.
    pub(crate) chain: Option<Vec<u8>>,
    /// The payload the writer saw, if any.
    pub(crate) old: Option<Vec<u8>>,
    /// Payloads the change dropped: the writer's own it replaced, and those
    /// pruned as dead to every snapshot.
    pub(crate) dropped: Vec<Vec<u8>>,
}

/// Applies `change` by `snap.xid` to `chain`, pruning versions no snapshot
/// can see. Fails with [`Error::WriteConflict`] if another transaction wrote
/// the key and this one can't see that.
pub(crate) fn apply(
    snap: &Snapshot,
    status: &Status,
    chain: Option<&[u8]>,
    change: Change<'_>,
) -> Result<Applied> {
    let own = snap.xid;
    let mut versions = chain.map(decode).transpose()?.unwrap_or_default();
    versions.retain(|v| !status.aborted(v.xmin));
    let mut applied = Applied {
        chain: None,
        old: None,
        dropped: Vec::new(),
    };
    let top = versions.first_mut();
    match top {
        Some(top) if top.xmin == own => {
            if top.xmax != own {
                applied.old = Some(top.payload.to_vec());
            }
            match change {
                Change::Put(payload) => {
                    applied.dropped.push(top.payload.to_vec());
                    top.payload = payload;
                    top.xmax = 0;
                }
                Change::Delete if top.xmax == own => return Ok(applied),
                Change::Delete => top.xmax = own,
            }
        }
        Some(top) if !snap.committed(top.xmin) => return Err(Error::WriteConflict),
        Some(top) => {
            let live = top.xmax == 0 || status.aborted(top.xmax);
            if live {
                applied.old = Some(top.payload.to_vec());
            } else if top.xmax != own && !snap.committed(top.xmax) {
                return Err(Error::WriteConflict);
            }
            match change {
                Change::Put(payload) => {
                    if live {
                        top.xmax = own;
                    }
                    versions.insert(
                        0,
                        Version {
                            xmin: own,
                            xmax: 0,
                            payload,
                        },
                    );
                }
                Change::Delete if !live => return Ok(applied),
                Change::Delete => top.xmax = own,
            }
        }
        None => match change {
            Change::Put(payload) => versions.push(Version {
                xmin: own,
                xmax: 0,
                payload,
            }),
            Change::Delete => return Ok(applied),
        },
    }
    status.prune(&mut versions, &mut |dead| {
        applied.dropped.push(dead.to_vec());
    });
    applied.chain = Some(encode(&versions)?);
    Ok(applied)
}

/// The shared transaction table.
#[derive(Debug, Default)]
pub(crate) struct Xact {
    state: Mutex<XactState>,
}

#[derive(Debug, Default)]
struct XactState {
    next: u64,
    /// Running transactions, by id, with their snapshots' horizons.
    active: BTreeMap<u64, u64>,
    aborted: Aborted,
    /// Live snapshots, counted by horizon.
    snapshots: BTreeMap<u64, usize>,
}

/// A transaction's status as of now, for writes and pruning.
#[derive(Debug)]
pub(crate) struct Status {
    aborted: Aborted,
    /// Versions deleted by a committed id below this are dead to everyone.
    horizon: u64,
    /// See [`Status::writer_horizon`].
    writers: u64,
}

impl Status {
    pub(crate) fn aborted(&self, xid: u64) -> bool {
        self.aborted.contains(&xid)
    }

    /// Ids below this have ended, seen by every running writer or by none.
    /// Readers don't hold it back.
    pub(crate) const fn writer_horizon(&self) -> u64 {
        self.writers
    }

    pub(crate) fn aborted_ids(&self) -> &HashSet<u64> {
        &self.aborted
    }

    /// Drops the versions of aborted ids and those every snapshot sees
    /// deleted, handing the payloads of the latter to `dead`.
    pub(crate) fn prune(&self, versions: &mut Vec<Version<'_>>, dead: &mut dyn FnMut(&[u8])) {
        versions.retain(|v| {
            if self.aborted(v.xmin) {
                return false;
            }
            let gone = v.xmax != 0 && v.xmax < self.horizon && !self.aborted(v.xmax);
            if gone {
                dead(v.payload);
            }
            !gone
        });
        for v in versions {
            if self.aborted(v.xmax) {
                v.xmax = 0;
            }
        }
    }
}

impl Xact {
    pub(crate) fn new(next: u64, aborted: HashSet<u64>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(XactState {
                next: next.max(1),
                aborted: Arc::new(aborted),
                ..XactState::default()
            }),
        })
    }

    fn snapshot(self: &Arc<Self>, st: &mut XactState, xid: u64) -> Snapshot {
        let active: Vec<u64> = st.active.keys().copied().filter(|&x| x != xid).collect();
        let horizon = active.first().copied().unwrap_or(st.next).min(st.next);
        let count = st.snapshots.entry(horizon).or_default();
        *count = count.saturating_add(1);
        Snapshot {
            xid,
            xmax: st.next,
            active,
            aborted: Arc::clone(&st.aborted),
            horizon,
            xact: Arc::clone(self),
        }
    }

    pub(crate) fn begin_read(self: &Arc<Self>) -> Snapshot {
        let mut st = lock(&self.state);
        self.snapshot(&mut st, 0)
    }

    pub(crate) fn begin_write(self: &Arc<Self>) -> Snapshot {
        let mut st = lock(&self.state);
        let xid = st.next;
        st.next = xid.saturating_add(1);
        let snap = self.snapshot(&mut st, xid);
        st.active.insert(xid, snap.horizon);
        drop(st);
        snap
    }

    /// Ends `xid`; an aborted one's versions stay invisible.
    pub(crate) fn end(&self, xid: u64, aborted: bool) {
        let mut st = lock(&self.state);
        st.active.remove(&xid);
        if aborted {
            let mut set = (*st.aborted).clone();
            set.insert(xid);
            st.aborted = Arc::new(set);
        }
    }

    pub(crate) fn status(&self) -> Status {
        let st = lock(&self.state);
        Status {
            aborted: Arc::clone(&st.aborted),
            horizon: Self::horizon(&st),
            writers: Self::writer_horizon(&st),
        }
    }

    fn horizon(st: &XactState) -> u64 {
        let oldest_snapshot = st.snapshots.keys().next().copied().unwrap_or(u64::MAX);
        let oldest_active = st.active.keys().next().copied().unwrap_or(u64::MAX);
        oldest_snapshot.min(oldest_active).min(st.next)
    }

    /// The oldest running writer began first, so no writer's snapshot is
    /// older than its own.
    fn writer_horizon(st: &XactState) -> u64 {
        st.active
            .first_key_value()
            .map_or(st.next, |(&xid, &horizon)| xid.min(horizon))
            .min(st.next)
    }

    /// The next id, the running ones, and the aborted ones.
    pub(crate) fn state(&self) -> (u64, Vec<u64>, Aborted) {
        let st = lock(&self.state);
        (
            st.next,
            st.active.keys().copied().collect(),
            Arc::clone(&st.aborted),
        )
    }

    /// Forgets aborted ids whose versions vacuum has removed.
    pub(crate) fn forget_aborted(&self, gone: &HashSet<u64>) {
        let mut st = lock(&self.state);
        let kept = st.aborted.iter().filter(|x| !gone.contains(x)).copied();
        st.aborted = Arc::new(kept.collect());
    }

    /// Whether `xid` has ended.
    pub(crate) fn finished(&self, xid: u64) -> bool {
        let st = lock(&self.state);
        xid < st.next && !st.active.contains_key(&xid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Snapshot isolation on one key: a writer conflicts with a concurrent
    /// one, readers see what committed before they started, and aborted and
    /// dead versions are pruned.
    #[test]
    fn versions_follow_snapshot_isolation() {
        let xact = Xact::new(rand::random_range(1..1 << 40), HashSet::new());
        let (v1, v2): (Vec<u8>, Vec<u8>) = (vec![rand::random()], vec![rand::random(); 2]);

        let a = xact.begin_write();
        let chain = apply(&a, &xact.status(), None, Change::Put(&v1))
            .unwrap()
            .chain
            .unwrap();
        let before = xact.begin_read();
        xact.end(a.xid, false);
        let after = xact.begin_read();
        assert_eq!(before.visible(&chain).unwrap(), None);
        assert_eq!(after.visible(&chain).unwrap(), Some(&v1[..]));

        let b = xact.begin_write();
        let c = xact.begin_write();
        let b_chain = apply(&b, &xact.status(), Some(&chain), Change::Put(&v2)).unwrap();
        assert_eq!(b_chain.old.as_deref(), Some(&v1[..]));
        let b_chain = b_chain.chain.unwrap();
        assert!(matches!(
            apply(&c, &xact.status(), Some(&b_chain), Change::Delete),
            Err(Error::WriteConflict)
        ));
        xact.end(c.xid, true);
        xact.end(b.xid, false);
        assert_eq!(after.visible(&b_chain).unwrap(), Some(&v1[..]));
        assert_eq!(xact.begin_read().visible(&b_chain).unwrap(), Some(&v2[..]));

        drop((a, before, after, b, c));
        let d = xact.begin_write();
        let deleted = apply(&d, &xact.status(), Some(&b_chain), Change::Delete).unwrap();
        assert_eq!(decode(deleted.chain.as_deref().unwrap()).unwrap().len(), 1);
    }
}
