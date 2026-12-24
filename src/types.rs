//! How table keys and values become bytes, and for keys, how those bytes keep
//! the order of the values they encode.

use std::borrow::Cow;

use crate::{Error, Result};

/// A type a table can store as a value.
///
/// It's implemented for numbers, `bool`, `str`, `String`, `[u8]`, `Vec<u8>`,
/// `()`, tuples of keys, and everything declared with
/// [`record!`](crate::record!). Most code should reach for `record!` rather
/// than implement this by hand.
pub trait Value {
    /// What reads return, such as `String` for `str`.
    type Owned;
    /// What [`Ref`](crate::Ref)s return: the stored bytes read in place, such
    /// as `&str` for `str`.
    type View<'a>;
    /// The name stored with each table, so that reopening it with another type
    /// fails instead of misreading the data.
    fn type_name() -> Cow<'static, str>;
    /// Appends the encoding of `self` to `out`.
    fn encode(&self, out: &mut Vec<u8>);
    /// Decodes bytes produced by [`encode`](Self::encode).
    ///
    /// # Errors
    /// Fails with [`Error::Corruption`] if the bytes aren't a valid encoding.
    fn decode(bytes: &[u8]) -> Result<Self::Owned>;
    /// Decodes a temporary buffer. Implementations can take its contents
    /// when the owned representation matches the encoding.
    ///
    /// # Errors
    /// Fails as [`decode`](Self::decode) does.
    fn decode_buffer(bytes: &mut Vec<u8>) -> Result<Self::Owned> {
        Self::decode(bytes)
    }
    /// Reads bytes produced by [`encode`](Self::encode) without copying them.
    ///
    /// # Errors
    /// Fails with [`Error::Corruption`] if the bytes aren't a valid encoding.
    fn view(bytes: &[u8]) -> Result<Self::View<'_>>;
    /// Exactly what [`encode`](Self::encode) would append, if `self` already
    /// holds it in one piece, which spares large values a copy.
    fn encoded(&self) -> Option<&[u8]> {
        None
    }
}

/// A value that can be a table's key.
///
/// Tables keep entries in the byte order of their encodings, so an
/// implementation has to encode values such that the bytes sort the way the
/// values should. If they don't, nothing breaks, but ranges come out in byte
/// order.
pub trait Key: Value {}

/// A key that can be one element of a tuple key, such as `(u64, String)`.
///
/// The encoding of a part has to keep its order with more bytes following it,
/// so variable-length types escape their bytes and end in a terminator.
pub trait KeyPart: Key + Sized {
    /// Appends the self-delimiting encoding of `self` to `out`.
    fn encode_part(&self, out: &mut Vec<u8>);
    /// Decodes one part from the front of `bytes` and advances past it.
    ///
    /// # Errors
    /// Fails with [`Error::Corruption`] if the bytes aren't a valid encoding.
    fn decode_part(bytes: &mut &[u8]) -> Result<Self::Owned>;
}

/// What table methods accept where a `T` is expected.
///
/// That's a `T` itself if it's sized, a reference to one, a `String` for `str`,
/// or a vector or array for `[u8]`, which is what lets both
/// `insert("visits", 1)` and `get(&name)` compile.
pub trait AsValue<T: ?Sized> {
    /// Appends the encoding of the `T` this stands for to `out`.
    fn encode_into(self, out: &mut Vec<u8>);
    /// The encoding, if this already holds it in one piece.
    fn encoded(&self) -> Option<&[u8]> {
        None
    }
}

impl<T: Value> AsValue<T> for T {
    fn encode_into(self, out: &mut Vec<u8>) {
        self.encode(out);
    }
    fn encoded(&self) -> Option<&[u8]> {
        Value::encoded(self)
    }
}

impl<T: Value + ?Sized> AsValue<T> for &T {
    fn encode_into(self, out: &mut Vec<u8>) {
        self.encode(out);
    }
    fn encoded(&self) -> Option<&[u8]> {
        Value::encoded(*self)
    }
}

impl<T: Value + ?Sized> AsValue<T> for &&T {
    fn encode_into(self, out: &mut Vec<u8>) {
        self.encode(out);
    }
    fn encoded(&self) -> Option<&[u8]> {
        Value::encoded(**self)
    }
}

impl AsValue<str> for String {
    fn encode_into(self, out: &mut Vec<u8>) {
        self.as_str().encode(out);
    }
    fn encoded(&self) -> Option<&[u8]> {
        Some(self.as_bytes())
    }
}

impl AsValue<str> for &String {
    fn encode_into(self, out: &mut Vec<u8>) {
        self.as_str().encode(out);
    }
    fn encoded(&self) -> Option<&[u8]> {
        Some(self.as_bytes())
    }
}

impl AsValue<[u8]> for Vec<u8> {
    fn encode_into(self, out: &mut Vec<u8>) {
        self.as_slice().encode(out);
    }
    fn encoded(&self) -> Option<&[u8]> {
        Some(self)
    }
}

impl AsValue<[u8]> for &Vec<u8> {
    fn encode_into(self, out: &mut Vec<u8>) {
        self.as_slice().encode(out);
    }
    fn encoded(&self) -> Option<&[u8]> {
        Some(self)
    }
}

impl<const N: usize> AsValue<[u8]> for [u8; N] {
    fn encode_into(self, out: &mut Vec<u8>) {
        self.as_slice().encode(out);
    }
    fn encoded(&self) -> Option<&[u8]> {
        Some(self)
    }
}

impl<const N: usize> AsValue<[u8]> for &[u8; N] {
    fn encode_into(self, out: &mut Vec<u8>) {
        self.as_slice().encode(out);
    }
    fn encoded(&self) -> Option<&[u8]> {
        Some(*self)
    }
}

pub(crate) const fn mismatch() -> Error {
    Error::Corruption("stored bytes do not decode as the table's type")
}

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (head, rest) = bytes.split_at_checked(n).ok_or_else(mismatch)?;
    *bytes = rest;
    Ok(head)
}

macro_rules! fixed_width_part {
    ($($t:ty),*) => {$(
        impl KeyPart for $t {
            fn encode_part(&self, out: &mut Vec<u8>) {
                self.encode(out);
            }
            fn decode_part(bytes: &mut &[u8]) -> Result<Self> {
                Self::decode(take(bytes, size_of::<Self>())?)
            }
        }
    )*};
}

macro_rules! unsigned {
    ($($t:ty),*) => {$(
        impl Value for $t {
            type Owned = Self;
            type View<'a> = Self;
            fn type_name() -> Cow<'static, str> {
                stringify!($t).into()
            }
            fn view(bytes: &[u8]) -> Result<Self> {
                Self::decode(bytes)
            }
            fn encode(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_be_bytes());
            }
            fn decode(bytes: &[u8]) -> Result<Self> {
                bytes.try_into().map(Self::from_be_bytes).map_err(|_| mismatch())
            }
        }
        impl Key for $t {}
        fixed_width_part!($t);
    )*};
}

// Big-endian with the sign bit flipped, so negatives sort first.
macro_rules! signed {
    ($($t:ty),*) => {$(
        impl Value for $t {
            type Owned = Self;
            type View<'a> = Self;
            fn type_name() -> Cow<'static, str> {
                stringify!($t).into()
            }
            fn view(bytes: &[u8]) -> Result<Self> {
                Self::decode(bytes)
            }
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
        fixed_width_part!($t);
    )*};
}

unsigned!(u8, u16, u32, u64, u128);
signed!(i8, i16, i32, i64, i128);

// Values only: floats have no total byte order to sort keys by.
macro_rules! float {
    ($($t:ty),*) => {$(
        impl Value for $t {
            type Owned = Self;
            type View<'a> = Self;
            fn type_name() -> Cow<'static, str> {
                stringify!($t).into()
            }
            fn encode(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
            fn decode(bytes: &[u8]) -> Result<Self> {
                bytes.try_into().map(Self::from_le_bytes).map_err(|_| mismatch())
            }
            fn view(bytes: &[u8]) -> Result<Self> {
                Self::decode(bytes)
            }
        }
    )*};
}

float!(f32, f64);

impl Value for bool {
    type Owned = Self;
    type View<'a> = Self;
    fn type_name() -> Cow<'static, str> {
        "bool".into()
    }
    fn view(bytes: &[u8]) -> Result<Self> {
        Self::decode(bytes)
    }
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
fixed_width_part!(bool, ());

impl Value for () {
    type Owned = Self;
    type View<'a> = Self;
    fn type_name() -> Cow<'static, str> {
        "()".into()
    }
    fn view(bytes: &[u8]) -> Result<Self> {
        Self::decode(bytes)
    }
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
    type View<'a> = &'a [u8];
    fn type_name() -> Cow<'static, str> {
        "[u8]".into()
    }
    fn view(bytes: &[u8]) -> Result<&[u8]> {
        Ok(bytes)
    }
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self);
    }
    fn decode(bytes: &[u8]) -> Result<Vec<u8>> {
        Ok(bytes.to_vec())
    }
    fn decode_buffer(bytes: &mut Vec<u8>) -> Result<Self::Owned> {
        Ok(std::mem::take(bytes))
    }
    fn encoded(&self) -> Option<&[u8]> {
        Some(self)
    }
}
impl Key for [u8] {}

impl Value for Vec<u8> {
    type Owned = Self;
    type View<'a> = &'a [u8];
    fn type_name() -> Cow<'static, str> {
        <[u8]>::type_name()
    }
    fn view(bytes: &[u8]) -> Result<&[u8]> {
        Ok(bytes)
    }
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self);
    }
    fn decode(bytes: &[u8]) -> Result<Self> {
        Ok(bytes.to_vec())
    }
    fn decode_buffer(bytes: &mut Vec<u8>) -> Result<Self::Owned> {
        Ok(std::mem::take(bytes))
    }
    fn encoded(&self) -> Option<&[u8]> {
        Some(self)
    }
}
impl Key for Vec<u8> {}

impl Value for str {
    type Owned = String;
    type View<'a> = &'a Self;
    fn type_name() -> Cow<'static, str> {
        "str".into()
    }
    fn view(bytes: &[u8]) -> Result<&Self> {
        std::str::from_utf8(bytes).map_err(|_| mismatch())
    }
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.as_bytes());
    }
    fn decode(bytes: &[u8]) -> Result<String> {
        String::from_utf8(bytes.to_vec()).map_err(|_| mismatch())
    }
    fn decode_buffer(bytes: &mut Vec<u8>) -> Result<Self::Owned> {
        String::from_utf8(std::mem::take(bytes)).map_err(|err| {
            *bytes = err.into_bytes();
            mismatch()
        })
    }
    fn encoded(&self) -> Option<&[u8]> {
        Some(self.as_bytes())
    }
}
impl Key for str {}

impl Value for String {
    type Owned = Self;
    type View<'a> = &'a str;
    fn type_name() -> Cow<'static, str> {
        str::type_name()
    }
    fn view(bytes: &[u8]) -> Result<&str> {
        str::view(bytes)
    }
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.as_bytes());
    }
    fn decode(bytes: &[u8]) -> Result<Self> {
        str::decode(bytes)
    }
    fn decode_buffer(bytes: &mut Vec<u8>) -> Result<Self::Owned> {
        str::decode_buffer(bytes)
    }
    fn encoded(&self) -> Option<&[u8]> {
        Some(self.as_bytes())
    }
}
impl Key for String {}

/// Bytes with `00` escaped as `00 FF`, then the terminator `00 00`, which
/// sorts below any continuation.
fn encode_escaped(bytes: &[u8], out: &mut Vec<u8>) {
    for run in bytes.split_inclusive(|&b| b == 0) {
        out.extend_from_slice(run);
        if run.ends_with(&[0]) {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0, 0]);
}

fn decode_escaped(bytes: &mut &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let zero = bytes.iter().position(|&b| b == 0).ok_or_else(mismatch)?;
        out.extend_from_slice(take(bytes, zero)?);
        match take(bytes, 2)? {
            [_, 0xFF] => out.push(0),
            [_, 0] => return Ok(out),
            _ => return Err(mismatch()),
        }
    }
}

impl KeyPart for Vec<u8> {
    fn encode_part(&self, out: &mut Vec<u8>) {
        encode_escaped(self, out);
    }
    fn decode_part(bytes: &mut &[u8]) -> Result<Self> {
        decode_escaped(bytes)
    }
}

impl KeyPart for String {
    fn encode_part(&self, out: &mut Vec<u8>) {
        encode_escaped(self.as_bytes(), out);
    }
    fn decode_part(bytes: &mut &[u8]) -> Result<Self> {
        Self::from_utf8(decode_escaped(bytes)?).map_err(|_| mismatch())
    }
}

macro_rules! tuple {
    ($($t:ident $i:tt),+) => {
        impl<$($t: KeyPart),+> Value for ($($t,)+) {
            type Owned = ($($t::Owned,)+);
            // Parts may hold escaped bytes, so they cannot be borrowed.
            type View<'a> = Self::Owned;
            fn type_name() -> Cow<'static, str> {
                format!("({})", [$($t::type_name()),+].join(",")).into()
            }
            fn view(bytes: &[u8]) -> Result<Self::Owned> {
                Self::decode(bytes)
            }
            fn encode(&self, out: &mut Vec<u8>) {
                self.encode_part(out);
            }
            fn decode(mut bytes: &[u8]) -> Result<Self::Owned> {
                let value = Self::decode_part(&mut bytes)?;
                if bytes.is_empty() { Ok(value) } else { Err(mismatch()) }
            }
        }
        impl<$($t: KeyPart),+> Key for ($($t,)+) {}
        impl<$($t: KeyPart),+> KeyPart for ($($t,)+) {
            fn encode_part(&self, out: &mut Vec<u8>) {
                $(self.$i.encode_part(out);)+
            }
            fn decode_part(bytes: &mut &[u8]) -> Result<Self::Owned> {
                Ok(($($t::decode_part(bytes)?,)+))
            }
        }
    };
}

tuple!(A 0, B 1);
tuple!(A 0, B 1, C 2);
tuple!(A 0, B 1, C 2, D 3);

#[cfg(test)]
mod tests {
    use super::*;

    fn encoded<T: Value + ?Sized>(value: &T) -> Vec<u8> {
        let mut out = Vec::new();
        value.encode(&mut out);
        out
    }

    /// Tuple encodings round-trip and sort like the tuples, including
    /// strings with embedded zero bytes and prefixes of one another.
    #[test]
    fn tuple_keys_sort_like_tuples() {
        let random = || {
            let len = rand::random_range(0..4);
            let s: String = (0..len)
                .map(|_| ['\0', 'a', 'b', '\u{ff}'][rand::random_range(0..4)])
                .collect();
            (s, rand::random_range(-2..2i32), rand::random::<bool>())
        };
        for _ in 0..5000 {
            let (a, b) = (random(), random());
            assert_eq!(encoded(&a).cmp(&encoded(&b)), a.cmp(&b), "{a:?} vs {b:?}");
            assert_eq!(<(String, i32, bool)>::decode(&encoded(&a)).unwrap(), a);
        }
    }
}
