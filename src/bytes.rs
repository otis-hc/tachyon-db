//! Little-endian decoding of bytes from disk, which reports truncation instead
//! of panicking.

use crate::{Error, Result};

const fn truncated() -> Error {
    Error::Corruption("truncated record")
}

pub(crate) struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(crate) const fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    pub(crate) const fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub(crate) const fn remaining(&self) -> usize {
        self.buf.len()
    }

    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (head, rest) = self.buf.split_at_checked(n).ok_or_else(truncated)?;
        self.buf = rest;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?.try_into().map_err(|_| truncated())
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(u8::from_le_bytes(self.array()?))
    }

    pub(crate) fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    /// Reads a LEB128 length.
    pub(crate) fn varint(&mut self) -> Result<usize> {
        let first = self.u8()?;
        // By far the most common, in the loop that decodes every leaf.
        if first < 0x80 {
            return Ok(usize::from(first));
        }
        let (mut value, mut shift) = (usize::from(first & 0x7F), 7u32);
        loop {
            let byte = self.u8()?;
            let bits = usize::from(byte & 0x7F);
            value |= bits
                .checked_shl(shift)
                .filter(|v| v.checked_shr(shift) == Some(bits))
                .ok_or_else(truncated)?;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
            shift = shift.saturating_add(7);
        }
    }

    /// Reads a `u16` length, then that many bytes.
    pub(crate) fn short_bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.u16()?;
        self.take(usize::from(len))
    }
}

/// Bytes [`Put::put_varint`] writes for `value`.
pub(crate) fn varint_len(value: usize) -> usize {
    let bits = usize::BITS.saturating_sub(value.leading_zeros()).max(1);
    crate::num::usize_from(bits.div_ceil(7))
}

pub(crate) trait Put {
    fn put_u8(&mut self, v: u8);
    fn put_u16(&mut self, v: u16);
    fn put_u32(&mut self, v: u32);
    fn put_u64(&mut self, v: u64);
    fn put_varint(&mut self, v: usize);
    /// Writes a `u16` length, then the bytes; `bytes` must fit a `u16`.
    fn put_short_bytes(&mut self, bytes: &[u8]) -> Result<()>;
}

impl Put for Vec<u8> {
    fn put_u8(&mut self, v: u8) {
        self.push(v);
    }

    fn put_u16(&mut self, v: u16) {
        self.extend_from_slice(&v.to_le_bytes());
    }

    fn put_u32(&mut self, v: u32) {
        self.extend_from_slice(&v.to_le_bytes());
    }

    fn put_u64(&mut self, v: u64) {
        self.extend_from_slice(&v.to_le_bytes());
    }

    fn put_varint(&mut self, mut v: usize) {
        loop {
            let low = u8::try_from(v & 0x7F).unwrap_or(0);
            v >>= 7;
            if v == 0 {
                return self.push(low);
            }
            self.push(low | 0x80);
        }
    }

    fn put_short_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.put_u16(u16::try_from(bytes.len()).map_err(|_| crate::num::overflow())?);
        self.extend_from_slice(bytes);
        Ok(())
    }
}
