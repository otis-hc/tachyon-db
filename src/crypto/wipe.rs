//! Wiping keys and plaintext: through `glomar`'s own `zeroize` when it's built
//! in, else the `zeroize` crate, which every other provider brings.
//!
//! Keys are always wiped. Buffers of plaintext are wiped only once this
//! process has keyed an encrypted database, so plain ones cost nothing. The
//! mark is never taken back, as such buffers can outlive their database.

use std::{
    ops::{Deref, DerefMut},
    sync::atomic::{AtomicBool, Ordering},
};

use native::Zeroize;

#[cfg(feature = "glomar")]
mod native {
    pub(crate) use glomar::zeroize::{Zeroable as Native, Zeroize};
}

#[cfg(all(
    not(feature = "glomar"),
    any(feature = "aws-lc-rs", feature = "fips", feature = "rustcrypto")
))]
mod native {
    pub(crate) use zeroize::{DefaultIsZeroes as Native, Zeroize};
}

/// Without a provider nothing is encrypted, and the only secret is a key
/// that can't be used.
#[cfg(not(any(
    feature = "glomar",
    feature = "aws-lc-rs",
    feature = "fips",
    feature = "rustcrypto"
)))]
mod native {
    pub(crate) trait Native: Copy + Default {}

    pub(crate) trait Zeroize {
        fn zeroize(&mut self);
    }

    impl<T: Native> Zeroize for [T] {
        fn zeroize(&mut self) {
            self.fill(T::default());
            std::hint::black_box(self);
        }
    }

    impl<T: Native> Zeroize for Vec<T> {
        fn zeroize(&mut self) {
            self.resize(self.capacity(), T::default());
            self.as_mut_slice().zeroize();
            self.clear();
        }
    }

    impl Native for u8 {}
}

pub(crate) use native::Native;

/// Implements [`Plain`] for `$ty`, whose all-zero value is `$zero`.
macro_rules! plain {
    ($ty:ty, $zero:expr) => {
        #[cfg(feature = "glomar")]
        impl $crate::crypto::Native for $ty {
            const ZERO: Self = $zero;
        }
        #[cfg(not(feature = "glomar"))]
        impl $crate::crypto::Native for $ty {}
        impl $crate::crypto::Plain for $ty {}
    };
}

pub(crate) use plain;

static CONFIDENTIAL: AtomicBool = AtomicBool::new(false);

/// Called before an encrypted database holds any plaintext.
pub(crate) fn mark_confidential() {
    CONFIDENTIAL.store(true, Ordering::Relaxed);
}

/// A `Copy` type whose default is all zeros, which a wipe leaves.
pub(crate) trait Plain: Native + Default {}

impl Plain for u8 {}

/// Wipes a key, or anything else secret whatever the database.
pub(crate) fn wipe<T: Plain>(secret: &mut [T]) {
    secret.zeroize();
}

/// Empties `buf`, wiping its whole capacity if it may hold plaintext of an
/// encrypted database.
pub(crate) fn wipe_plaintext<T: Plain>(buf: &mut Vec<T>) {
    if CONFIDENTIAL.load(Ordering::Relaxed) {
        buf.zeroize();
    }
    buf.clear();
}

/// A buffer of plaintext, wiped up to its capacity when dropped if it may be
/// an encrypted database's. Growing it can leave a copy in the old
/// allocation, so reserve up front where it matters.
#[derive(Debug, Default)]
pub(crate) struct Wiped<T: Plain = u8>(pub(crate) Vec<T>);

impl<T: Plain> Drop for Wiped<T> {
    fn drop(&mut self) {
        wipe_plaintext(&mut self.0);
    }
}

impl<T: Plain> Deref for Wiped<T> {
    type Target = Vec<T>;

    fn deref(&self) -> &Vec<T> {
        &self.0
    }
}

impl<T: Plain> DerefMut for Wiped<T> {
    fn deref_mut(&mut self) -> &mut Vec<T> {
        &mut self.0
    }
}
