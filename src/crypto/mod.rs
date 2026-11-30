//! Encryption at rest, over interchangeable providers.
//!
//! # Nonces
//!
//! Every cipher is an SIV construction: the 128-bit tag is computed from the
//! plaintext and doubles as the IV, so only the tag is stored. This matters
//! because a crash rolls back a transaction and reuses its id for other data.
//! With a counter nonce that would be fatal. Here it can reveal only that two
//! writes of one page in one transaction were identical.
//!
//! # Keys
//!
//! All keys come from a per-file secret through HKDF (RFC 5869):
//!
//! - each commit has one, with the page id as the nonce;
//! - each blob has one, from its random id, with the page's index as the nonce;
//! - each meta write has one, from a random salt stored beside it.
//!
//! The reason for so many is that providers cap what one key may seal
//! (`glomar` allows 2^35 blocks), and a copy-on-write file would soon pass that
//! under a single key.
//!
//! # File layout
//!
//! Page 0 is `salt | tag | sealed header | random`, with no plaintext marker.
//! Meta pages are `salt | tag | sealed meta`. Node and free-list pages are all
//! ciphertext, and their tags live in the pointers to them, so pointers form a
//! Merkle tree rooted at the meta. Blob pages each end in their tag, and the
//! blob's id, held in its authenticated reference, ties them to it.
//!
//! # Providers
//!
//! Providers produce identical bytes, so a file opens under any provider that
//! has its cipher. The header is always sealed with
//! [`Cipher::Aes256CtrHmacSha512`], which all of them have.

#[cfg(any(feature = "aws-lc-rs", feature = "fips"))]
mod aws_lc;
#[cfg(feature = "glomar")]
mod glomar;
#[cfg(any(feature = "glomar", feature = "aws-lc-rs", feature = "fips"))]
mod ring_like;
#[cfg(feature = "rustcrypto")]
mod rustcrypto;

use std::{
    fmt,
    ops::{Deref, DerefMut},
    sync::Arc,
};

use crate::{
    Error, Result,
    pager::meta::{self, Header},
};

/// Bound into every derived key.
const DOMAIN: &[u8] = b"tachyon-db encryption v1";
const SALT_LEN: usize = 32;
/// Every provider has it, so any can read which cipher a file uses.
const HEADER_CIPHER: Cipher = Cipher::Aes256CtrHmacSha512;

pub(crate) const TAG_LEN: usize = 16;
pub(crate) type Tag = [u8; TAG_LEN];
/// Bytes a meta page gives up to its salt and tag.
pub(crate) const META_OVERHEAD: usize = SALT_LEN + TAG_LEN;
const BODY_LEN: usize = meta::HEADER_LEN + 1;
/// Leading bytes of an encrypted file's first page that matter.
pub(crate) const HEADER_LEN: usize = SALT_LEN + TAG_LEN + BODY_LEN;

/// How pages are encrypted. It's fixed when the file is created, and later
/// opens use the cipher recorded in the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Cipher {
    /// AES-256-GCM-SIV (RFC 8452), the fastest with AES instructions and what
    /// [`Encryption::new`] picks wherever a provider has it.
    Aes256GcmSiv,
    /// AES-256-CTR with HMAC-SHA-512 of the page, truncated to 128 bits, as the
    /// IV. This is the generic SIV composition, about five times slower than
    /// GCM-SIV. It rests on HMAC rather than a polynomial MAC, and is built only
    /// from FIPS-approved primitives, though the composition itself isn't a
    /// validated mode.
    Aes256CtrHmacSha512,
}

impl Cipher {
    const fn id(self) -> u8 {
        match self {
            Self::Aes256GcmSiv => 1,
            Self::Aes256CtrHmacSha512 => 2,
        }
    }

    const fn from_id(id: u8) -> Option<Self> {
        match id {
            1 => Some(Self::Aes256GcmSiv),
            2 => Some(Self::Aes256CtrHmacSha512),
            _ => None,
        }
    }
}

/// A cryptography library, each enabled by the Cargo feature of its name.
/// Without any of them this type has no values, and there's no encryption.
///
/// All providers write the same bytes, so a file opens under any provider that
/// has its cipher.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Provider {
    /// The `glomar` crate, in pure Rust. Needs the `glomar` feature.
    #[cfg(feature = "glomar")]
    Glomar,
    /// The `aws-lc-rs` crate. Needs the `aws-lc-rs` feature, and is absent if
    /// `fips` is also on, as a build links only one AWS-LC.
    #[cfg(all(feature = "aws-lc-rs", not(feature = "fips")))]
    AwsLc,
    /// `aws-lc-rs` on the AWS-LC FIPS module, whose FIPS mode is checked on
    /// every open. Needs the `fips` feature, and `CMake` and Go to
    /// build.
    #[cfg(feature = "fips")]
    AwsLcFips,
    /// The `RustCrypto` crates, in pure Rust. Needs the `rustcrypto` feature.
    #[cfg(feature = "rustcrypto")]
    RustCrypto,
}

impl Provider {
    /// Every provider enabled in this build.
    pub const ALL: &'static [Self] = &[
        #[cfg(feature = "glomar")]
        Self::Glomar,
        #[cfg(all(feature = "aws-lc-rs", not(feature = "fips")))]
        Self::AwsLc,
        #[cfg(feature = "fips")]
        Self::AwsLcFips,
        #[cfg(feature = "rustcrypto")]
        Self::RustCrypto,
    ];

    /// Returns the ciphers this provider has, best first.
    #[must_use]
    pub const fn ciphers(self) -> &'static [Cipher] {
        match self {
            #[cfg(feature = "glomar")]
            Self::Glomar => &[Cipher::Aes256GcmSiv, Cipher::Aes256CtrHmacSha512],
            #[cfg(all(feature = "aws-lc-rs", not(feature = "fips")))]
            Self::AwsLc => &[Cipher::Aes256GcmSiv, Cipher::Aes256CtrHmacSha512],
            // GCM-SIV is not an approved service of the module.
            #[cfg(feature = "fips")]
            Self::AwsLcFips => &[Cipher::Aes256CtrHmacSha512],
            #[cfg(feature = "rustcrypto")]
            Self::RustCrypto => &[Cipher::Aes256GcmSiv, Cipher::Aes256CtrHmacSha512],
        }
    }

    /// The provider's implementation, if it has `cipher`.
    fn backend(self, cipher: Cipher) -> Result<&'static dyn Backend> {
        if !self.ciphers().contains(&cipher) {
            return Err(Error::InvalidOptions("the provider lacks this cipher"));
        }
        match self {
            #[cfg(feature = "glomar")]
            Self::Glomar => Ok(&glomar::Glomar),
            #[cfg(all(feature = "aws-lc-rs", not(feature = "fips")))]
            Self::AwsLc => Ok(&aws_lc::AwsLc),
            #[cfg(feature = "fips")]
            Self::AwsLcFips => {
                aws_lc_rs::try_fips_mode().map_err(Error::Crypto)?;
                Ok(&aws_lc::AwsLc)
            }
            #[cfg(feature = "rustcrypto")]
            Self::RustCrypto => Ok(&rustcrypto::RustCrypto),
        }
    }
}

/// What a provider supplies. All outputs are fixed by the standards, down to
/// the byte, which is what keeps files portable between providers.
pub(crate) trait Backend: Sync {
    fn random(&self, out: &mut [u8]) -> Result<()>;
    /// HKDF-SHA-256 extract.
    fn extract(&self, salt: &[u8], secret: &[u8]) -> Box<dyn Extracted>;
}

pub(crate) trait Extracted: Send + Sync {
    /// HKDF-SHA-256 expand into a key for `cipher`, under the concatenated
    /// `info`.
    fn key(&self, cipher: Cipher, info: &[&[u8]]) -> Result<Box<dyn PageKey>>;
}

/// A derived key, sealing buffers in place.
pub(crate) trait PageKey: Send + Sync {
    /// Encrypts `data`; `nonce` tells apart the buffers of this key.
    fn seal(&self, nonce: u64, data: &mut [u8]) -> Result<Tag>;
    /// Decrypts `data`, or zeroes it and fails if `tag` does not match.
    fn open(&self, nonce: u64, tag: &Tag, data: &mut [u8]) -> Result<()>;
}

/// The secret a file is encrypted under.
///
/// It's wiped when the last clone drops, on a best-effort basis, and its
/// `Debug` output hides it.
#[derive(Clone)]
pub struct EncryptionKey(Arc<Secret>);

struct Secret([u8; 32]);

impl EncryptionKey {
    /// Uses `key` as it is, with no stretching. It must be 32 bytes of full
    /// entropy, such as from a key store or a CSPRNG: its strength is the
    /// caller's responsibility, so a password needs a memory-hard KDF first.
    #[must_use]
    pub fn new(key: [u8; 32]) -> Self {
        Self(Arc::new(Secret(key)))
    }
}

impl Drop for Secret {
    fn drop(&mut self) {
        wipe(&mut self.0);
    }
}

impl PartialEq for EncryptionKey {
    fn eq(&self, other: &Self) -> bool {
        let pairs = self.0.0.iter().zip(&other.0.0);
        std::hint::black_box(pairs.fold(0, |diff, (a, b)| diff | (a ^ b))) == 0
    }
}

impl Eq for EncryptionKey {}

impl fmt::Debug for EncryptionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EncryptionKey(..)")
    }
}

/// How to encrypt a database, for
/// [`Options::encryption`](crate::Options::encryption).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Encryption {
    /// The file's secret.
    pub key: EncryptionKey,
    /// The library doing the work.
    pub provider: Provider,
    /// The cipher for new files, one of [`Provider::ciphers`].
    pub cipher: Cipher,
}

impl Encryption {
    /// Encrypts with `provider`'s best cipher, the first of
    /// [`Provider::ciphers`].
    ///
    /// ```
    /// use tachyon_db::{Db, Encryption, EncryptionKey, Options, Provider};
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// for &provider in Provider::ALL {
    ///     let options = Options {
    ///         encryption: Some(Encryption::new(EncryptionKey::new(rand::random()), provider)),
    ///         ..Options::default()
    ///     };
    ///     let db = Db::in_memory(options)?;
    ///     db.write(|tx| tx.table::<str, u64>("counters")?.insert("visits", 1))?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn new(key: EncryptionKey, provider: Provider) -> Self {
        Self {
            key,
            provider,
            cipher: provider
                .ciphers()
                .first()
                .copied()
                .unwrap_or(Cipher::Aes256CtrHmacSha512),
        }
    }
}

/// `black_box` keeps the fill from being optimized out as a dead store.
pub(crate) fn wipe(secret: &mut [u8]) {
    secret.fill(0);
    std::hint::black_box(secret);
}

/// A buffer of plaintext, wiped up to its capacity when dropped. Growing it can
/// leave a copy in the old allocation, so reserve up front where it matters.
#[derive(Debug, Default)]
pub(crate) struct Wiped<T: Copy + Default>(pub(crate) Vec<T>);

impl<T: Copy + Default> Drop for Wiped<T> {
    fn drop(&mut self) {
        self.0.resize(self.0.capacity(), T::default());
        self.0.fill(T::default());
        std::hint::black_box(self.0.as_mut_slice());
    }
}

impl<T: Copy + Default> Deref for Wiped<T> {
    type Target = Vec<T>;

    fn deref(&self) -> &Vec<T> {
        &self.0
    }
}

impl<T: Copy + Default> DerefMut for Wiped<T> {
    fn deref_mut(&mut self) -> &mut Vec<T> {
        &mut self.0
    }
}

#[cfg(any(
    feature = "glomar",
    feature = "aws-lc-rs",
    feature = "fips",
    feature = "rustcrypto"
))]
pub(crate) const fn refused() -> Error {
    Error::Crypto("the cipher refused the operation")
}

#[cfg(any(
    feature = "glomar",
    feature = "aws-lc-rs",
    feature = "fips",
    feature = "rustcrypto"
))]
pub(crate) const fn forged() -> Error {
    Error::Corruption("authentication failed")
}

const fn too_short() -> Error {
    Error::Corruption("sealed page is too short")
}

/// The keys of one file.
pub(crate) struct Crypt {
    backend: &'static dyn Backend,
    cipher: Cipher,
    secret: Box<dyn Extracted>,
}

fn header_key(secret: &dyn Extracted) -> Result<Box<dyn PageKey>> {
    secret.key(HEADER_CIPHER, &[DOMAIN, b"head"])
}

impl Crypt {
    /// Keys a new file, returning them with its first page.
    pub(crate) fn create(enc: &Encryption, file: Header) -> Result<(Self, Vec<u8>)> {
        let backend = enc.provider.backend(enc.cipher)?;
        let mut page = vec![0; crate::num::usize_from(file.page_size)];
        backend.random(&mut page)?;
        let (salt, rest) = page.split_at_mut(SALT_LEN);
        let secret = backend.extract(salt, &enc.key.0.0);
        let (tag_out, rest) = rest.split_at_mut(TAG_LEN);
        let body = rest.get_mut(..BODY_LEN).ok_or_else(too_short)?;
        let (header, cipher_id) = body.split_at_mut(meta::HEADER_LEN);
        header.copy_from_slice(&meta::encode_header(file));
        cipher_id.fill(enc.cipher.id());
        tag_out.copy_from_slice(&header_key(&*secret)?.seal(0, body)?);
        let crypt = Self {
            backend,
            cipher: enc.cipher,
            secret,
        };
        Ok((crypt, page))
    }

    /// Keys an existing file from the start of its first page, returning
    /// them with its header.
    pub(crate) fn open(enc: &Encryption, page: &[u8; HEADER_LEN]) -> Result<(Self, Header)> {
        let backend = enc.provider.backend(HEADER_CIPHER)?;
        let (salt, rest) = page.split_at(SALT_LEN);
        let (tag, sealed) = rest.split_at(TAG_LEN);
        let tag: Tag = tag.try_into().map_err(|_| too_short())?;
        let secret = backend.extract(salt, &enc.key.0.0);
        let mut body = [0; BODY_LEN];
        body.copy_from_slice(sealed);
        header_key(&*secret)?
            .open(0, &tag, &mut body)
            .map_err(|_| Error::WrongKey)?;
        let (header, cipher_id) = body.split_at(meta::HEADER_LEN);
        let file = meta::decode_header(header)?;
        let cipher = cipher_id
            .first()
            .and_then(|&id| Cipher::from_id(id))
            .ok_or(Error::Corruption("unknown cipher in header"))?;
        enc.provider.backend(cipher)?;
        let crypt = Self {
            backend,
            cipher,
            secret,
        };
        Ok((crypt, file))
    }

    /// The key of every node and free-list page written by `txn`.
    pub(crate) fn commit_key(&self, txn: u64) -> Result<Box<dyn PageKey>> {
        self.key(*b"page", &txn.to_le_bytes())
    }

    /// The key of the write-ahead log records of one open of a cluster.
    #[cfg(feature = "cluster")]
    pub(crate) fn wal_key(&self, generation: u64) -> Result<Box<dyn PageKey>> {
        self.key(*b"wal\0", &generation.to_le_bytes())
    }

    /// The key of one blob's pages.
    pub(crate) fn blob_key(&self, id: &Tag) -> Result<Box<dyn PageKey>> {
        self.key(*b"blob", id)
    }

    pub(crate) fn random_id(&self) -> Result<Tag> {
        let mut id = [0; TAG_LEN];
        self.backend.random(&mut id)?;
        Ok(id)
    }

    /// Seals `plain`, a page less [`META_OVERHEAD`], into a whole page.
    pub(crate) fn seal_meta(&self, page: u64, mut plain: Vec<u8>) -> Result<Vec<u8>> {
        let mut out = vec![0; META_OVERHEAD];
        let (salt, tag_out) = out.split_at_mut(SALT_LEN);
        self.backend.random(salt)?;
        tag_out.copy_from_slice(&self.key(*b"meta", salt)?.seal(page, &mut plain)?);
        out.append(&mut plain);
        Ok(out)
    }

    /// Returns the bytes [`seal_meta`](Self::seal_meta) sealed.
    pub(crate) fn open_meta<'a>(&self, page: u64, sealed: &'a mut [u8]) -> Result<&'a [u8]> {
        let (head, body) = sealed
            .split_at_mut_checked(META_OVERHEAD)
            .ok_or_else(too_short)?;
        let (salt, tag) = head.split_at(SALT_LEN);
        let tag: Tag = <[u8] as AsRef<[u8]>>::as_ref(tag)
            .try_into()
            .map_err(|_| too_short())?;
        self.key(*b"meta", salt)?.open(page, &tag, body)?;
        Ok(body)
    }

    fn key(&self, label: [u8; 4], id: &[u8]) -> Result<Box<dyn PageKey>> {
        self.secret
            .key(self.cipher, &[DOMAIN, &[self.cipher.id()], &label, id])
    }
}

/// Seals `plain`, cut into `payload`-sized pieces, into whole pages that end
/// in their tags; `first` is the first piece's index in the blob.
pub(crate) fn seal_blob_pages(
    key: &dyn PageKey,
    first: u64,
    plain: &[u8],
    payload: usize,
) -> Result<Vec<u8>> {
    let pages = plain.len().div_ceil(payload.max(1));
    let mut out = Vec::with_capacity(pages.saturating_mul(payload.saturating_add(TAG_LEN)));
    for (index, piece) in (first..).zip(plain.chunks(payload.max(1))) {
        let start = out.len();
        out.extend_from_slice(piece);
        let tag = key.seal(index, out.get_mut(start..).unwrap_or_default())?;
        out.extend_from_slice(&tag);
    }
    Ok(out)
}

/// Opens whole pages in place and closes the gaps their tags leave, shrinking
/// `pages` to the plaintext.
pub(crate) fn open_blob_pages(
    key: &dyn PageKey,
    first: u64,
    pages: &mut Vec<u8>,
    page_size: usize,
) -> Result<()> {
    let payload = page_size.saturating_sub(TAG_LEN);
    let (mut start, mut kept, mut index) = (0, 0, first);
    while start < pages.len() {
        let end = start.saturating_add(page_size);
        let page = pages.get_mut(start..end).ok_or_else(too_short)?;
        let (body, tag) = page.split_at_mut(payload);
        let tag: Tag = <[u8] as AsRef<[u8]>>::as_ref(tag)
            .try_into()
            .map_err(|_| too_short())?;
        key.open(index, &tag, body)?;
        pages.copy_within(start..start.saturating_add(payload), kept);
        kept = kept.saturating_add(payload);
        start = end;
        index = index.saturating_add(1);
    }
    pages.truncate(kept);
    Ok(())
}

/// The 12-byte nonce of every AEAD here.
#[cfg(any(
    feature = "glomar",
    feature = "aws-lc-rs",
    feature = "fips",
    feature = "rustcrypto"
))]
fn nonce_bytes(nonce: u64) -> [u8; 12] {
    let mut bytes = [0; 12];
    if let Some(head) = bytes.get_mut(..8) {
        head.copy_from_slice(&nonce.to_le_bytes());
    }
    bytes
}
