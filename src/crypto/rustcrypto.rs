//! The `RustCrypto` provider.

use aes::Aes256;
use aes_gcm_siv::{AeadInOut, Aes256GcmSiv, KeyInit, Nonce, Tag as AeadTag};
use ctr::{
    Ctr128BE,
    cipher::{KeyIvInit, StreamCipher},
};
use hkdf::Hkdf;
use hmac::{Hmac, Mac};
use sha2::{Sha256, Sha512};

use super::{
    Backend, Cipher, Extracted, PageKey, TAG_LEN, Tag, forged, nonce_bytes, refused, wipe,
};
use crate::Result;

#[derive(Debug)]
pub(crate) struct RustCrypto;

impl Backend for RustCrypto {
    fn random(&self, out: &mut [u8]) -> Result<()> {
        getrandom::fill(out).map_err(|_| refused())
    }

    fn extract(&self, salt: &[u8], secret: &[u8]) -> Box<dyn Extracted> {
        Box::new(Prk(Hkdf::new(Some(salt), secret)))
    }
}

struct Prk(Hkdf<Sha256>);

impl Prk {
    fn fill(&self, info: &[&[u8]], out: &mut [u8]) -> Result<()> {
        self.0.expand_multi_info(info, out).map_err(|_| refused())
    }
}

impl Extracted for Prk {
    fn key(&self, cipher: Cipher, info: &[&[u8]]) -> Result<Box<dyn PageKey>> {
        match cipher {
            Cipher::Aes256GcmSiv => {
                let mut key = [0; 32];
                self.fill(info, &mut key)?;
                let aead = Aes256GcmSiv::new((&key).into());
                wipe(&mut key);
                Ok(Box::new(GcmSiv(aead)))
            }
            Cipher::Aes256CtrHmacSha512 => {
                let (mut enc, mut mac) = ([0; 32], [0; 64]);
                self.fill(&[info, &[b"e".as_slice()]].concat(), &mut enc)?;
                self.fill(&[info, &[b"m".as_slice()]].concat(), &mut mac)?;
                let key = CtrHmac {
                    enc,
                    mac: <Hmac<Sha512> as KeyInit>::new_from_slice(&mac).map_err(|_| refused())?,
                };
                wipe(&mut enc);
                wipe(&mut mac);
                Ok(Box::new(key))
            }
        }
    }
}

struct GcmSiv(Aes256GcmSiv);

impl PageKey for GcmSiv {
    fn seal(&self, nonce: u64, data: &mut [u8]) -> Result<Tag> {
        let nonce = Nonce::from(nonce_bytes(nonce));
        let tag = self
            .0
            .encrypt_inout_detached(&nonce, &[], data.into())
            .map_err(|_| refused())?;
        Ok(tag.into())
    }

    fn open(&self, nonce: u64, tag: &Tag, data: &mut [u8]) -> Result<()> {
        let nonce = Nonce::from(nonce_bytes(nonce));
        let tag = AeadTag::from(*tag);
        self.0
            .decrypt_inout_detached(&nonce, &[], (&mut *data).into(), &tag)
            .map_err(|_| {
                data.fill(0);
                forged()
            })
    }
}

struct CtrHmac {
    enc: [u8; 32],
    mac: Hmac<Sha512>,
}

impl Drop for CtrHmac {
    fn drop(&mut self) {
        wipe(&mut self.enc);
    }
}

impl CtrHmac {
    fn apply_ctr(&self, iv: &Tag, data: &mut [u8]) {
        Ctr128BE::<Aes256>::new((&self.enc).into(), iv.into()).apply_keystream(data);
    }

    fn mac(&self, nonce: u64, data: &[u8]) -> Hmac<Sha512> {
        let mut mac = self.mac.clone();
        mac.update(&nonce.to_le_bytes());
        mac.update(data);
        mac
    }
}

impl PageKey for CtrHmac {
    fn seal(&self, nonce: u64, data: &mut [u8]) -> Result<Tag> {
        let tag: Tag = self
            .mac(nonce, data)
            .finalize()
            .into_bytes()
            .get(..TAG_LEN)
            .and_then(|t| t.try_into().ok())
            .ok_or_else(refused)?;
        self.apply_ctr(&tag, data);
        Ok(tag)
    }

    fn open(&self, nonce: u64, tag: &Tag, data: &mut [u8]) -> Result<()> {
        self.apply_ctr(tag, data);
        self.mac(nonce, data)
            .verify_truncated_left(tag)
            .map_err(|_| {
                data.fill(0);
                forged()
            })
    }
}
