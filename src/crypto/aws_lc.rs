//! The `aws-lc-rs` provider, FIPS or not by which AWS-LC the build links.

use super::ring_like::ring_like_backend;

ring_like_backend!(aws_lc_rs, AwsLc);

fn random(out: &mut [u8]) -> Result<()> {
    rand::fill(out).map_err(no_error)
}

/// `aws-lc-rs` opens a tag in place only right after its ciphertext.
fn open_aead(
    key: &aead::LessSafeKey,
    nonce: aead::Nonce,
    tag: &Tag,
    data: &mut [u8],
) -> Result<()> {
    let mut sealed = Vec::with_capacity(data.len().saturating_add(TAG_LEN));
    sealed.extend_from_slice(data);
    sealed.extend_from_slice(tag);
    let opened = key
        .open_in_place(nonce, aead::Aad::empty(), &mut sealed)
        .map(|plain| data.copy_from_slice(plain));
    crate::crypto::wipe(&mut sealed);
    opened.map_err(|_| {
        data.fill(0);
        forged()
    })
}

impl Extracted for Prk {
    fn key(&self, cipher: Cipher, info: &[&[u8]]) -> Result<Box<dyn PageKey>> {
        match cipher {
            Cipher::Aes256GcmSiv => self.aead(&aead::AES_256_GCM_SIV, info),
            Cipher::Aes256CtrHmacSha512 => self.ctr_hmac(info),
        }
    }
}
