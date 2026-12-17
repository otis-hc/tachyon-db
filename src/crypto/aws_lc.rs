//! The `aws-lc-rs` provider, FIPS or not by which AWS-LC the build links.

use super::ring_like::ring_like_backend;

ring_like_backend!(aws_lc_rs, AwsLc);

fn random(out: &mut [u8]) -> Result<()> {
    rand::fill(out).map_err(no_error)
}

/// A failed open leaves `data` unspecified here, unlike in `glomar`.
fn open_aead(
    key: &aead::LessSafeKey,
    nonce: aead::Nonce,
    tag: &Tag,
    data: &mut [u8],
) -> Result<()> {
    key.open_in_place_separate_tag(nonce, aead::Aad::empty(), tag, data)
        .map(drop)
        .map_err(|_| {
            data.fill(0);
            forged()
        })
}
