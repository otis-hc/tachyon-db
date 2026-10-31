//! How table keys and values become bytes.

use crate::{Error, Result};

/// A type a table can store.
pub trait Value {
    /// What reads return, e.g. `String` for `str`.
    type Owned;
    /// Recorded with each table so reopening it with another type fails.
    const TYPE_NAME: &'static str;
    /// Appends the encoding of `self` to `out`.
    fn encode(&self, out: &mut Vec<u8>);
    /// Decodes bytes produced by [`encode`](Self::encode).
    ///
    /// # Errors
    /// [`Error::Corruption`] if the bytes are not a valid encoding.
    fn decode(bytes: &[u8]) -> Result<Self::Owned>;
}

/// A value whose encodings sort, as bytes, in the same order as the values.
pub trait Key: Value {}

const fn mismatch() -> Error {
    Error::Corruption("stored bytes do not decode as the table's type")
}

macro_rules! unsigned {
    ($($t:ty),*) => {$(
        impl Value for $t {
            type Owned = Self;
            const TYPE_NAME: &'static str = stringify!($t);
            fn encode(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_be_bytes());
            }
            fn decode(bytes: &[u8]) -> Result<Self> {
                bytes.try_into().map(Self::from_be_bytes).map_err(|_| mismatch())
            }
        }
        impl Key for $t {}
    )*};
}

// Big-endian with the sign bit flipped, so negatives sort first.
macro_rules! signed {
    ($($t:ty),*) => {$(
        impl Value for $t {
            type Owned = Self;
            const TYPE_NAME: &'static str = stringify!($t);
            fn encode(&self, out: &mut Vec<u8>) {
                let mut bytes = self.to_be_bytes();
                if let Some(first) = bytes.first_mut() {
                    *first ^= 0x80;
                }
                out.extend_from_slice(&bytes);
            }
            fn decode(bytes: &[u8]) -> Result<Self> {
                let mut bytes: [u8; size_of::<$t>()] = bytes.try_into().map_err(|_| mismatch())?;
                if let Some(first) = bytes.first_mut() {
                    *first ^= 0x80;
                }
                Ok(Self::from_be_bytes(bytes))
            }
        }
        impl Key for $t {}
    )*};
}

unsigned!(u8, u16, u32, u64, u128);
signed!(i8, i16, i32, i64, i128);

impl Value for bool {
    type Owned = Self;
    const TYPE_NAME: &'static str = "bool";
    fn encode(&self, out: &mut Vec<u8>) {
        out.push(u8::from(*self));
    }
    fn decode(bytes: &[u8]) -> Result<Self> {
        match bytes {
            [0] => Ok(false),
            [1] => Ok(true),
            _ => Err(mismatch()),
        }
    }
}
impl Key for bool {}

impl Value for () {
    type Owned = Self;
    const TYPE_NAME: &'static str = "()";
    fn encode(&self, _: &mut Vec<u8>) {}
    fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() {
            Ok(())
        } else {
            Err(mismatch())
        }
    }
}
impl Key for () {}

impl Value for [u8] {
    type Owned = Vec<u8>;
    const TYPE_NAME: &'static str = "[u8]";
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self);
    }
    fn decode(bytes: &[u8]) -> Result<Vec<u8>> {
        Ok(bytes.to_vec())
    }
}
impl Key for [u8] {}

impl Value for Vec<u8> {
    type Owned = Self;
    const TYPE_NAME: &'static str = <[u8]>::TYPE_NAME;
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self);
    }
    fn decode(bytes: &[u8]) -> Result<Self> {
        Ok(bytes.to_vec())
    }
}
impl Key for Vec<u8> {}

impl Value for str {
    type Owned = String;
    const TYPE_NAME: &'static Self = "str";
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.as_bytes());
    }
    fn decode(bytes: &[u8]) -> Result<String> {
        String::from_utf8(bytes.to_vec()).map_err(|_| mismatch())
    }
}
impl Key for str {}

impl Value for String {
    type Owned = Self;
    const TYPE_NAME: &'static str = str::TYPE_NAME;
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.as_bytes());
    }
    fn decode(bytes: &[u8]) -> Result<Self> {
        str::decode(bytes)
    }
}
impl Key for String {}
