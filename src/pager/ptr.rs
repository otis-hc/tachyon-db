//! Checksummed page pointers: the links of the checksum chain.

use super::meta::FIRST_DATA_PAGE;
use crate::{
    Error, Result,
    bytes::{Put, Reader},
};

/// A reference to a page, carrying the page's CRC32C and the transaction
/// that wrote it. Recovery follows only pointers newer than the last durable
/// transaction, which verifies exactly the pages that might be torn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NodePtr {
    pub(crate) page: u64,
    pub(crate) crc: u32,
    pub(crate) txn: u64,
}

impl NodePtr {
    pub(crate) const LEN: usize = 20;

    pub(crate) fn encode(self, out: &mut Vec<u8>) {
        out.put_u64(self.page);
        out.put_u32(self.crc);
        out.put_u64(self.txn);
    }

    pub(crate) fn decode(r: &mut Reader<'_>) -> Result<Self> {
        let ptr = Self {
            page: r.u64()?,
            crc: r.u32()?,
            txn: r.u64()?,
        };
        if ptr.page < FIRST_DATA_PAGE {
            return Err(Error::Corruption("pointer into the file header"));
        }
        Ok(ptr)
    }

    pub(crate) fn encode_opt(ptr: Option<Self>, out: &mut Vec<u8>) {
        if let Some(ptr) = ptr {
            out.put_u8(1);
            ptr.encode(out);
        } else {
            out.put_u8(0);
            out.extend_from_slice(&[0; Self::LEN]);
        }
    }

    pub(crate) fn decode_opt(r: &mut Reader<'_>) -> Result<Option<Self>> {
        match r.u8()? {
            0 => r.take(Self::LEN).map(|_| None),
            1 => Self::decode(r).map(Some),
            _ => Err(Error::Corruption("bad pointer tag")),
        }
    }
}
