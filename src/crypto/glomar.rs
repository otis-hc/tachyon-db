//! The `glomar` provider.

use super::ring_like::ring_like_backend;

ring_like_backend!(glomar, Glomar);

fn random(out: &mut [u8]) -> Result<()> {
    rand::fill(out).map_err(no_error)
}

fn open_aead(
    key: &aead::LessSafeKey,
    nonce: aead::Nonce,
    tag: &Tag,
    data: &mut [u8],
) -> Result<()> {
    key.open_in_place_separate_tag(nonce, aead::Aad::empty(), aead::Tag::from(*tag), data, 0..)
        .map(|_| ())
        .map_err(|_| forged())
}

impl Extracted for Prk {
    fn key(&self, cipher: Cipher, info: &[&[u8]]) -> Result<Box<dyn PageKey>> {
        match cipher {
            Cipher::Aes256GcmSiv => self.aead(&aead::AES_256_GCM_SIV, info),
            Cipher::Aes256CtrHmacSha512 => self.ctr_hmac(info),
        }
    }
}
