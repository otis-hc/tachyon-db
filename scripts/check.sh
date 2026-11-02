#!/usr/bin/env bash
# Local CI gate. Steps run sequentially to keep the machine responsive.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo fmt --all --check
# aws-lc-rs and aws-lc-rs-fips exclude each other, so --all-features misses
# the former.
for features in "" --all-features "--features glomar,aws-lc-rs,rustcrypto,tokio"; do
    cargo clippy --all-targets $features
done
# Default features too: links to feature-gated items must still resolve.
for features in "" --all-features; do
    cargo doc --no-deps $features
done
cargo doc --no-deps --all-features --document-private-items
cargo test --all-features
cargo test --features glomar,aws-lc-rs,rustcrypto,tokio

# Phones and the other desktop platforms: Android, iOS, Windows.
for target in aarch64-linux-android aarch64-apple-ios x86_64-pc-windows-msvc; do
    # AWS-LC needs a C cross toolchain, so only the pure Rust providers here.
    cargo clippy --lib --features glomar,rustcrypto,tokio --target "$target"
done

echo "check: ok"
