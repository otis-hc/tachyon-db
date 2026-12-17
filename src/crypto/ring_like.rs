//! The provider code shared by `glomar` and `aws-lc-rs`, which have the same
//! API.

/// Implements `Extracted` and `PageKey` for the crate named `$lib`, and the
/// `Backend` for `$backend`.
macro_rules! ring_like_backend {
    ($lib:ident, $backend:ident) => {
        use $lib::{aead, cipher, constant_time, hkdf, hmac, rand};

        use crate::{
            Result,
            crypto::{
                Backend, Cipher, Extracted, PageKey, TAG_LEN, Tag, forged, nonce_bytes, refused,
            },
        };

        const fn no_error(_: $lib::error::Unspecified) -> crate::Error {
            refused()
        }

        #[derive(Debug)]
        pub(crate) struct $backend;

        impl Backend for $backend {
            fn random(&self, out: &mut [u8]) -> Result<()> {
                random(out)
            }

            fn extract(&self, salt: &[u8], secret: &[u8]) -> Box<dyn Extracted> {
                Box::new(Prk(hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(secret)))
            }
        }

        struct Prk(hkdf::Prk);

        impl Extracted for Prk {
            fn key(&self, cipher: Cipher, info: &[&[u8]]) -> Result<Box<dyn PageKey>> {
                match cipher {
                    Cipher::Aes256GcmSiv => self.aead(&aead::AES_256_GCM_SIV, info),
                    Cipher::Aes256CtrHmacSha512 => self.ctr_hmac(info),
                }
            }
        }

        struct Aead(aead::LessSafeKey);

        struct CtrHmac {
            ctr: cipher::EncryptingKey,
            mac: hmac::Key,
        }

        impl Prk {
            fn aead(
                &self,
                algorithm: &'static aead::Algorithm,
                info: &[&[u8]],
            ) -> Result<Box<dyn PageKey>> {
                let okm = self.0.expand(info, algorithm).map_err(no_error)?;
                Ok(Box::new(Aead(aead::LessSafeKey::new(okm.into()))))
            }

            fn ctr_hmac(&self, info: &[&[u8]]) -> Result<Box<dyn PageKey>> {
                let enc_info = [info, &[b"e".as_slice()]].concat();
                let mac_info = [info, &[b"m".as_slice()]].concat();
                let enc = self
                    .0
                    .expand(&enc_info, &cipher::AES_256)
                    .map_err(no_error)?;
                let mac = self
                    .0
                    .expand(&mac_info, hmac::HMAC_SHA512)
                    .map_err(no_error)?;
                Ok(Box::new(CtrHmac {
                    ctr: cipher::EncryptingKey::ctr(enc.into()).map_err(no_error)?,
                    mac: mac.into(),
                }))
            }
        }

        fn synthetic_iv(mac: &hmac::Key, nonce: u64, data: &[u8]) -> Result<Tag> {
            let mut ctx = hmac::Context::with_key(mac);
            ctx.update(&nonce.to_le_bytes());
            ctx.update(data);
            let tag = ctx.sign();
            tag.as_ref()
                .get(..TAG_LEN)
                .and_then(|t| t.try_into().ok())
                .ok_or_else(refused)
        }

        fn apply_ctr(ctr: &cipher::EncryptingKey, iv: &Tag, data: &mut [u8]) -> Result<()> {
            let context = cipher::EncryptionContext::Iv128((*iv).into());
            ctr.less_safe_encrypt(data, context).map_err(no_error)?;
            Ok(())
        }

        impl PageKey for CtrHmac {
            fn seal(&self, nonce: u64, data: &mut [u8]) -> Result<Tag> {
                let tag = synthetic_iv(&self.mac, nonce, data)?;
                apply_ctr(&self.ctr, &tag, data)?;
                Ok(tag)
            }

            fn open(&self, nonce: u64, tag: &Tag, data: &mut [u8]) -> Result<()> {
                apply_ctr(&self.ctr, tag, data)?;
                let expected = synthetic_iv(&self.mac, nonce, data)?;
                constant_time::verify_slices_are_equal(&expected, tag).map_err(|_| {
                    data.fill(0);
                    forged()
                })
            }
        }

        impl PageKey for Aead {
            fn seal(&self, nonce: u64, data: &mut [u8]) -> Result<Tag> {
                let nonce = aead::Nonce::assume_unique_for_key(nonce_bytes(nonce));
                self.0
                    .seal_in_place_separate_tag(nonce, aead::Aad::empty(), data)
                    .map_err(no_error)?
                    .as_ref()
                    .try_into()
                    .map_err(|_| refused())
            }

            fn open(&self, nonce: u64, tag: &Tag, data: &mut [u8]) -> Result<()> {
                open_aead(
                    &self.0,
                    aead::Nonce::assume_unique_for_key(nonce_bytes(nonce)),
                    tag,
                    data,
                )
            }
        }
    };
}

pub(super) use ring_like_backend;
