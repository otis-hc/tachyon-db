//! Page pointers, the links of the checksum chain: each one carries a check of
//! the page it points to.

use super::meta::FIRST_DATA_PAGE;
use crate::{
    Error, Result,
    bytes::{Put, Reader},
    crypto::{TAG_LEN, Tag},
};

const NONE: u8 = 0;
const SOME: u8 = 1;
/// In a tagged pointer's page id: the check is a tag. Leaves only store
/// values starting with 0 or 1, so this cannot be a third tag.
const SEALED: u64 = 1 << 63;

/// What a pointer knows of its target's content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Check {
    /// CRC32C, in a plain file.
    Crc(u32),
    /// The authentication tag, in an encrypted file.
    Tag(Tag),
}

/// A reference to a page, carrying a check of the page's content and the
/// transaction that wrote it.
///
/// Recovery follows only the pointers newer than the last durable transaction,
/// which verifies exactly the pages that might be torn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NodePtr {
    pub(crate) page: u64,
    pub(crate) check: Check,
    pub(crate) txn: u64,
}

impl NodePtr {
    pub(crate) const LEN: usize = 20;
    pub(crate) const SEALED_LEN: usize = 8 + TAG_LEN + 8;

    pub(crate) const fn encoded_len(&self) -> usize {
        match self.check {
            Check::Crc(_) => Self::LEN,
            Check::Tag(_) => Self::SEALED_LEN,
        }
    }

    pub(crate) fn encode(self, out: &mut Vec<u8>) {
        out.put_u64(self.page);
        match self.check {
            Check::Crc(crc) => out.put_u32(crc),
            Check::Tag(tag) => out.extend_from_slice(&tag),
        }
        out.put_u64(self.txn);
    }

    pub(crate) fn decode(r: &mut Reader<'_>, sealed: bool) -> Result<Self> {
        let page = r.u64()?;
        Self::decode_rest(r, page, sealed)
    }

    fn decode_rest(r: &mut Reader<'_>, page: u64, sealed: bool) -> Result<Self> {
        let check = if sealed {
            Check::Tag(
                r.take(TAG_LEN)?
                    .try_into()
                    .map_err(|_| Error::Corruption("truncated pointer"))?,
            )
        } else {
            Check::Crc(r.u32()?)
        };
        let ptr = Self {
            page,
            check,
            txn: r.u64()?,
        };
        if ptr.page < FIRST_DATA_PAGE {
            return Err(Error::Corruption("pointer into the file header"));
        }
        Ok(ptr)
    }

    pub(crate) fn encode_opt(ptr: Option<Self>, out: &mut Vec<u8>) {
        if let Some(ptr) = ptr {
            out.put_u8(SOME);
            match ptr.check {
                Check::Crc(crc) => {
                    out.put_u64(ptr.page);
                    out.put_u32(crc);
                }
                Check::Tag(tag) => {
                    out.put_u64(ptr.page | SEALED);
                    out.extend_from_slice(&tag);
                }
            }
            out.put_u64(ptr.txn);
        } else {
            out.put_u8(NONE);
            out.extend_from_slice(&[0; Self::LEN]);
        }
    }

    pub(crate) fn decode_opt(r: &mut Reader<'_>) -> Result<Option<Self>> {
        match r.u8()? {
            NONE => r.take(Self::LEN).map(|_| None),
            SOME => {
                let page = r.u64()?;
                Self::decode_rest(r, page & !SEALED, page & SEALED != 0).map(Some)
            }
            _ => Err(Error::Corruption("bad pointer tag")),
        }
    }
}
